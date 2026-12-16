"""Remembers every Google Maps business a search has looked at, and what happened to it.

Later searches skip businesses already seen (unless the search asks to re-check them), so each search spends
its time on businesses that are new to the app. Saved leads are also protected by the leads table's own
duplicate checks; this memory also covers the businesses that were dropped (good website, too many reviews...).
"""

import hashlib
import time

from sqlalchemy import case, literal_column, select
from sqlalchemy.dialects.mysql import insert

from . import db

T = db.seen_places

# Verdicts, as stored in seen_places.verdict
VERDICT_LABELS = {
    "lead": "saved as a lead",
    "many_reviews": "over 200 reviews",
    "no_phone": "no phone number",
    "good_site": "has a good website",
    "site_blocked": "website blocks bots",
    "site_unreadable": "website could not be read",
    "bad_phone": "phone not valid",
    "not_verified": "failed the business check",
    "already_saved": "already a saved lead",
}


def place_key(place: dict) -> str | None:
    """A stable id for a Google Maps business: its cid, else a hash of its Maps link."""
    cid = str(place.get("cid") or "").strip()
    if cid:
        return f"cid:{cid}"[:80]
    link = str(place.get("link") or place.get("Maps_URL") or "").strip()
    if link:
        return "url:" + hashlib.sha1(link.encode()).hexdigest()
    return None


def known(keys: list[str]) -> set[str]:
    keys = [k for k in set(keys) if k]
    if not keys:
        return set()
    with db.engine().connect() as conn:
        found = set()
        for i in range(0, len(keys), 500):
            found.update(conn.execute(select(T.c.place_key).where(T.c.place_key.in_(keys[i:i + 500]))).scalars())
    return found


def mark(items: list[dict], verdict: str, job_id: str | None = None, niche: str = "", detail_key: str = "") -> None:
    """Records businesses (dicts with Place_Key, Business_Name, City, State) with a verdict. A later verdict
    for the same business replaces the earlier one, except that a business saved as a lead stays "lead"."""
    rows, now = [], time.time()
    for it in items:
        key = it.get("Place_Key")
        if not key:
            continue
        rows.append({"place_key": key, "business_name": str(it.get("Business_Name") or "")[:255],
                     "city": str(it.get("City") or "")[:120], "state": str(it.get("State") or "")[:60],
                     "niche": str(niche or it.get("Category") or "")[:120], "verdict": verdict,
                     "detail": str(it.get(detail_key) or "")[:255] if detail_key else None,
                     "first_seen": now, "last_seen": now, "job_id": job_id})
    if not rows:
        return
    stmt = insert(T)
    lead = literal_column("'lead'")  # written into the SQL: PyMySQL's bulk insert can't bind values in this part
    keep_lead = case((T.c.verdict == lead, lead), else_=stmt.inserted.verdict)  # a saved lead stays "lead"
    stmt = stmt.on_duplicate_key_update(verdict=keep_lead, detail=stmt.inserted.detail,
                                        last_seen=stmt.inserted.last_seen, job_id=stmt.inserted.job_id)
    with db.engine().begin() as conn:
        for i in range(0, len(rows), 500):
            conn.execute(stmt, rows[i:i + 500])


def count() -> int:
    from sqlalchemy import func
    with db.engine().connect() as conn:
        return conn.execute(select(func.count()).select_from(T)).scalar() or 0
