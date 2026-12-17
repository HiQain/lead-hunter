"""The search queue: searches run one at a time, in the order they were submitted.

Jobs live in the MySQL table search_jobs, so the queue, progress and results survive a restart.
Run the app with a single worker process (uvicorn's default): each process runs its own queue.
"""

import logging
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import select

from . import areas, db, distribute, geo, graph
from .services import SearchCancelled

log = logging.getLogger("lead_hunter")

STEP_MESSAGES = {
    "search_places": ("places", "Found {n} businesses on Google Maps"),
    "split_places": ("candidates", "{n} have 200 reviews or fewer, {none} of them with no website"),
    "scrape_and_extract_email": ("scraped", "{n} kept after checking websites: {none} with no website, the rest with an outdated or broken site"),
    "validate_phones": ("phone_checked", "{n} have a valid US phone number"),
    "ai_verify": ("verified", "{n} passed the business check"),
    "dedupe_leads": ("new_leads", "{n} are not already saved"),
    "save_leads": (None, "Saved to the database"),
}
LIST_LIMIT = 50  # finished searches shown in the site's history; older ones stay in the database
INTERRUPTED = "Stopped because the app restarted while this search was running. Submit it again."
ACTIVE = ("queued", "running")

# One worker: searches run one after another, which also keeps them inside the scrapers' pacing.
_executor = ThreadPoolExecutor(max_workers=1)
T = db.search_jobs


def _update(job_id: str, **values) -> None:
    with db.engine().begin() as conn:
        conn.execute(T.update().where(T.c.id == job_id).values(**values))


def start() -> None:
    """Call once when the app starts: creates the tables and picks up searches left over from before a restart.

    Searches that were waiting in the queue run again, oldest first. A search that was in the middle of
    running is marked failed instead, because part of it (the Google Maps search) has already happened.
    """
    db.init_db()
    with db.engine().begin() as conn:
        conn.execute(T.update().where(T.c.status == "running").values(
            status="failed", finished=time.time(), error=INTERRUPTED, note=None))
        queued = conn.execute(select(T.c.id).where(T.c.status == "queued").order_by(T.c.created)).scalars().all()
    _executor.submit(distribute.distribute_safely)  # sends leads saved before the sheet was set up, or after a failure
    for job_id in queued:
        _executor.submit(_run, job_id)
    if queued:
        log.info("Resumed %d queued searches", len(queued))


def submit(niche: str, city: str, state: str, options: dict | None = None) -> dict:
    """Queues a search. options: area (index; omit for the next new area), depth, radius_km, zoom, include_seen."""
    job_id = uuid.uuid4().hex[:12]
    options = {k: v for k, v in (options or {}).items() if v is not None}
    with db.engine().begin() as conn:
        conn.execute(T.insert().values(
            id=job_id, niche=niche, city=city, state=state, status="queued", created=time.time(),
            steps=[], leads=[], lead_count=0, options=options or None))
    _executor.submit(_run, job_id)
    return get(job_id)


def submit_list(rows: list[dict], dry_run: bool = False) -> dict:
    """Checks an uploaded list of searches ({niche, city, state} each) and, unless dry_run, queues the good ones
    in list order with the default search options.

    A row is skipped if the state or city isn't known, or if every part of the city has already been searched
    (or is already waiting in the queue) for that business type. The same row can appear more than once: each
    copy searches the next part of the city, as long as the city has parts left.
    Returns {"ready": [{row, niche, city, state}], "skipped": [{row, niche, city, state, reason}], "queued": n}.
    """
    with db.engine().connect() as conn:
        active = conn.execute(select(T.c.niche, T.c.city, T.c.state).where(T.c.status.in_(ACTIVE))).all()
    waiting = Counter((areas.niche_key(n), geo._key(c), geo.state_code(s)) for n, c, s in active)
    in_list: Counter = Counter()
    plans: dict[tuple, dict] = {}
    ready, skipped = [], []
    for i, r in enumerate(rows, 1):
        niche = " ".join(str(r.get("niche") or "").split())[:80]
        city = " ".join(str(r.get("city") or "").split())[:80]
        state_in = str(r.get("state") or "").strip()
        code = geo.state_code(state_in)
        item = {"row": i, "niche": niche, "city": city, "state": code or state_in}
        reason = ""
        if not niche or not city:
            reason = "the business type or city is empty"
        elif not code:
            reason = f'"{state_in}" is not a US state' if state_in else "the state is empty"
        else:
            key = (areas.niche_key(niche), geo._key(city), code)
            if key not in plans:
                plans[key] = areas.plan(niche, city, code)
            plan = plans[key]
            left = sum(1 for a in plan["areas"] if not a["done"])
            if not plan["found"]:
                reason = f"{city}, {code} was not found; check the spelling"
            elif left == 0:
                reason = "every part of this city was already searched for this business type"
            elif waiting[key] + in_list[key] >= left:
                reason = ("already waiting in the queue" if waiting[key] >= left
                          else "repeated in this list more times than the city has parts left to search")
            else:
                in_list[key] += 1
        (skipped if reason else ready).append({**item, "reason": reason} if reason else item)
    queued = 0
    if not dry_run:
        for item in ready:
            submit(item["niche"], item["city"], item["state"])
            queued += 1
        if queued:
            log.info("Queued %d searches from an uploaded list (%d skipped)", queued, len(skipped))
    return {"ready": ready, "skipped": skipped, "queued": queued}


def get(job_id: str) -> dict | None:
    with db.engine().connect() as conn:
        row = conn.execute(select(T).where(T.c.id == job_id)).mappings().first()
    return dict(row) if row else None


def list_jobs() -> list[dict]:
    """The queue (every waiting or running search, oldest first), then the latest LIST_LIMIT finished ones."""
    cols = [T.c.id, T.c.niche, T.c.city, T.c.state, T.c.status, T.c.created, T.c.started, T.c.finished,
            T.c.error, T.c.lead_count, T.c.area, T.c.note, T.c.options]
    with db.engine().connect() as conn:
        queue = conn.execute(select(*cols).where(T.c.status.in_(ACTIVE)).order_by(T.c.created)).mappings().all()
        done = conn.execute(select(*cols).where(T.c.status.not_in(ACTIVE)).order_by(T.c.created.desc())
                            .limit(LIST_LIMIT)).mappings().all()
    return [dict(r) for r in queue] + [dict(r) for r in done]


def _status(job_id: str) -> str | None:
    with db.engine().connect() as conn:
        return conn.execute(select(T.c.status).where(T.c.id == job_id)).scalar()


def cancel(job_id: str) -> dict | None:
    """Removes a search from the queue. A waiting one never runs. A running one stops: right away if it is
    still waiting for its turn on a scraper (its slot is given back), else before its next step; leads are
    saved only by the last step, so a stopped search saves none."""
    with db.engine().begin() as conn:
        conn.execute(T.update().where(T.c.id == job_id, T.c.status.in_(ACTIVE)).values(
            status="cancelled", finished=time.time(), note=None))
    return get(job_id)


def delete(job_id: str) -> bool:
    """Deletes a finished search from the history. Its saved leads, the areas it searched and the businesses
    it saw are kept. Searches still in the queue can't be deleted (cancel them first)."""
    with db.engine().begin() as conn:
        return conn.execute(T.delete().where(T.c.id == job_id, T.c.status.not_in(ACTIVE))).rowcount > 0


def _run(job_id: str) -> None:
    job = get(job_id)
    if not job or job["status"] != "queued":
        return
    _update(job_id, status="running", started=time.time())
    steps: list[dict] = []
    pending: list[dict] = []

    def on_wait(message: str) -> None:
        _update(job_id, note=message)

    def cancelled() -> bool:
        return _status(job_id) == "cancelled"

    try:
        for node, update in graph.stream_lead_hunter(job["niche"], job["city"], job["state"], on_wait, job_id,
                                                     job.get("options") or {}, cancelled):
            key, message = STEP_MESSAGES.get(node, (None, node))
            items = (update.get(key) or []) if key else []
            count = len(items) if key else None
            no_site = sum(1 for x in items if isinstance(x, dict) and not x.get("Website"))
            if node == "dedupe_leads":
                pending = update.get("new_leads") or []
            message = update.get("message") or message.format(n=count, none=no_site)
            steps.append({"node": node, "message": message, "count": count})
            values = {"steps": steps, "note": None}
            if update.get("area"):
                values["area"] = update["area"]
            if node == "save_leads":
                clean = [{k: v for k, v in lead.items() if k != "Place_Key"} for lead in pending]
                values.update(leads=clean, lead_count=len(clean))
            _update(job_id, **values)
            if node != "save_leads" and cancelled():
                log.info("Search %s was cancelled after step %s", job_id, node)
                return
        _finish(job_id, status="done", finished=time.time())
    except SearchCancelled:
        log.info("Search %s was cancelled while waiting for its turn", job_id)
    except Exception as e:
        log.exception("Search %s failed", job_id)
        _finish(job_id, status="failed", finished=time.time(), error=str(e) or e.__class__.__name__, note=None)


def _finish(job_id: str, **values) -> None:
    """Final status, unless the search was cancelled meanwhile."""
    with db.engine().begin() as conn:
        conn.execute(T.update().where(T.c.id == job_id, T.c.status == "running").values(**values))
