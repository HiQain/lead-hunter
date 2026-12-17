"""The saved leads, in the MySQL table `leads` (it replaces the Google Sheet).

A lead is never saved twice: the table has unique keys on the email, the 10-digit phone and the
business name + city + state, the same three checks the sheet dedupe used.
"""

from datetime import date, datetime

from sqlalchemy import or_, select

from . import db
from . import services as svc

T = db.leads

# Lead field (as the pipeline and the site name it) -> table column
FIELDS = {
    "Date_Added": "date_added", "Business_Name": "business_name", "Category": "category", "City": "city",
    "State": "state", "Email": "email", "Email_MX": "email_mx", "All_Emails": "all_emails", "Phone": "phone",
    "Website": "website", "Website_Status": "website_status", "Website_Quality": "website_quality",
    "Website_Issue": "website_issue", "Rating": "rating", "Reviews": "reviews", "Source": "source",
    "Maps_URL": "maps_url", "Phone_Valid": "phone_valid", "Line_Type": "line_type", "Is_VoIP": "is_voip", "Carrier": "carrier",
    "Verified": "verified", "Verify_Confidence": "verify_confidence",
    "Verify_Reason": "verify_reason", "Domain": "domain", "Domain_Registered": "domain_registered",
    "Source_URL": "source_url", "Contact_Type": "contact_type", "Address": "address",
}


def keys_of(lead: dict) -> tuple[str | None, str | None, str | None]:
    """(email, phone, business) dedupe keys; None where the lead has no usable value."""
    email = str(lead.get("Email") or "").lower().strip() or None
    phone = svc.phone_key(lead.get("Phone"))
    business = svc.business_key(lead)
    return email, (phone if len(phone) == 10 else None), (business if business != "||" else None)


def _cast(column, value):
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    py = column.type.python_type
    try:
        if py is date:
            if isinstance(value, date):
                return value
            text = str(value).strip()
            try:
                return date.fromisoformat(text[:10])
            except ValueError:
                return datetime.strptime(text, "%m/%d/%Y").date()  # as Google Sheets may show dates
        if py is int:
            return int(float(value))
        if py is float:
            return float(value)
    except (TypeError, ValueError):
        return None
    text = str(value).strip()
    length = getattr(column.type, "length", None)
    return text[:length] if length else text


def _row(lead: dict, job_id: str | None) -> dict:
    row = {col: _cast(T.c[col], lead.get(field)) for field, col in FIELDS.items()}
    row["email_key"], row["phone_key"], row["business_key"] = keys_of(lead)
    row["job_id"] = job_id
    return row


def existing_keys(batch: list[dict]) -> set[tuple[str, str]]:
    """Dedupe keys already in the table for these leads, as ("email"|"phone"|"business", key) pairs."""
    emails, phones, businesses = set(), set(), set()
    for lead in batch:
        e, p, b = keys_of(lead)
        emails.add(e), phones.add(p), businesses.add(b)
    emails.discard(None), phones.discard(None), businesses.discard(None)
    conditions = [c.in_(v) for c, v in ((T.c.email_key, emails), (T.c.phone_key, phones),
                                        (T.c.business_key, businesses)) if v]
    if not conditions:
        return set()
    with db.engine().connect() as conn:
        rows = conn.execute(select(T.c.email_key, T.c.phone_key, T.c.business_key).where(or_(*conditions))).all()
    found = set()
    for e, p, b in rows:
        found.update(k for k in (("email", e), ("phone", p), ("business", b)) if k[1])
    return found


def save(batch: list[dict], job_id: str | None = None) -> int:
    """Saves leads, skipping any whose email, phone or business is already saved. Returns how many were saved."""
    if not batch:
        return 0
    saved = 0
    with db.engine().begin() as conn:
        for lead in batch:
            saved += conn.execute(T.insert().prefix_with("IGNORE").values(**_row(lead, job_id))).rowcount
    return saved


def refresh_imported(batch: list[dict]) -> int:
    """Rewrites already-saved leads that came from the sheet import (no search job) with these values.

    Rows a search found are never touched. Returns how many rows were updated.
    """
    updated = 0
    with db.engine().begin() as conn:
        for lead in batch:
            e, p, b = keys_of(lead)
            match = [c == v for c, v in ((T.c.email_key, e), (T.c.phone_key, p), (T.c.business_key, b)) if v]
            if not match:
                continue
            values = {col: _cast(T.c[col], lead.get(field)) for field, col in FIELDS.items()}
            updated += conn.execute(T.update().where(T.c.job_id.is_(None), or_(*match)).values(**values)).rowcount
    return updated


def all_leads() -> list[dict]:
    """Every saved lead, newest first, with the field names the site uses."""
    cols = [T.c[c] for c in FIELDS.values()] + [T.c.assigned_to]
    with db.engine().connect() as conn:
        rows = conn.execute(select(*cols).order_by(T.c.id.desc())).all()
    out = []
    for r in rows:
        lead = dict(zip([*FIELDS, "Assigned_To"], r))
        for k in ("Date_Added", "Domain_Registered"):
            lead[k] = lead[k].isoformat() if lead[k] else ""
        out.append(lead)
    return out


def counts() -> dict:
    """{"count": unique emails, "rows": saved leads, "emails": the unique emails}"""
    with db.engine().connect() as conn:
        rows = conn.execute(select(T.c.email_key).order_by(T.c.id)).scalars().all()
    emails = list(dict.fromkeys(e for e in rows if e))
    return {"count": len(emails), "rows": len(rows), "emails": emails}
