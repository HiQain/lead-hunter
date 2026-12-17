"""Hands saved leads out to the employee tabs of a Google Sheet, one at a time in turn (round-robin).

Every tab of the sheet is an employee, in tab order, except tabs named in SHEET_SKIP_TABS; a new tab joins the
rotation from the next lead on. The rotation carries on across searches (the last tab used is kept in app_state).
A lead is sent once: the tab it went to is saved in leads.assigned_to, and only leads without one are sent.
"""

import logging
import threading
from datetime import datetime

import gspread
from sqlalchemy import select

from . import db
from .services import env

log = logging.getLogger("lead_hunter")
T, S = db.leads, db.app_state
LAST_TAB_KEY = "sheet_last_tab"

# Sheet header -> how to fill it from a leads row
COLUMNS = [
    ("Date Added", lambda r: r["date_added"].isoformat() if r["date_added"] else ""),
    ("Business", lambda r: r["business_name"]),
    ("Category", lambda r: r["category"]),
    ("Phone", lambda r: r["phone"]),
    ("Phone Type", lambda r: r["line_type"]),
    ("Email", lambda r: r["email"]),
    ("Website", lambda r: r["website"]),
    ("Website Issue", lambda r: "No website" if not r["website"] else
        str(r["website_issue"] or "Outdated site").replace("_", " ").replace("|", ", ")),
    ("Address", lambda r: r["address"]),
    ("City", lambda r: r["city"]),
    ("State", lambda r: r["state"]),
    ("Rating", lambda r: r["rating"]),
    ("Reviews", lambda r: r["reviews"]),
    ("Google Maps", lambda r: r["maps_url"]),
]

_lock = threading.Lock()


def enabled() -> bool:
    return bool(env("GOOGLE_SHEET_ID"))


def _employee_tabs(sheet: gspread.Spreadsheet) -> list[gspread.Worksheet]:
    skip = {s.strip().lower() for s in env("SHEET_SKIP_TABS").split(",") if s.strip()}
    return [ws for ws in sheet.worksheets() if ws.title.strip().lower() not in skip]


def _sheet_row(row) -> list[str]:
    return ["" if (v := fill(row)) is None else str(v) for _, fill in COLUMNS]


def _set_last_tab(title: str) -> None:
    with db.engine().begin() as conn:
        conn.execute(S.delete().where(S.c.key == LAST_TAB_KEY))
        conn.execute(S.insert().values(key=LAST_TAB_KEY, value=title))


def distribute() -> dict:
    """Sends every lead not yet assigned to the employee tabs, oldest first. Returns {tab: leads sent}.

    Each tab's leads are marked assigned right after its rows are added, so if the sheet fails midway the
    leads already written are never sent again and the rest are sent on the next run.
    """
    if not enabled():
        return {}
    with _lock:
        with db.engine().connect() as conn:
            pending = conn.execute(select(T).where(T.c.assigned_to.is_(None)).order_by(T.c.id)).mappings().all()
            last = conn.execute(select(S.c.value).where(S.c.key == LAST_TAB_KEY)).scalar()
        if not pending:
            return {}
        gc = gspread.service_account(filename=env("GOOGLE_SERVICE_ACCOUNT_FILE", "service_account.json"))
        tabs = _employee_tabs(gc.open_by_key(env("GOOGLE_SHEET_ID")))
        if not tabs:
            raise RuntimeError("the Google Sheet has no employee tabs (all are listed in SHEET_SKIP_TABS?)")
        titles = [ws.title for ws in tabs]
        start = (titles.index(last) + 1) % len(titles) if last in titles else 0
        batches: dict[str, list] = {t: [] for t in titles}
        for i, row in enumerate(pending):
            batches[titles[(start + i) % len(titles)]].append(row)

        sent: dict[str, int] = {}
        for ws in tabs:
            rows = batches[ws.title]
            if not rows:
                continue
            if not any(ws.row_values(1)):
                ws.update(range_name="A1", values=[[name for name, _ in COLUMNS]])
            ws.append_rows([_sheet_row(r) for r in rows], value_input_option="RAW",
                           insert_data_option="INSERT_ROWS", table_range="A1")
            with db.engine().begin() as conn:
                conn.execute(T.update().where(T.c.id.in_([r["id"] for r in rows]))
                             .values(assigned_to=ws.title, assigned_at=datetime.now()))
            sent[ws.title] = len(rows)
        _set_last_tab(titles[(start + len(pending) - 1) % len(titles)])
    log.info("Sent %d leads to the Google Sheet: %s", sum(sent.values()), sent)
    return sent


def distribute_safely() -> dict:
    """distribute(), but a sheet problem is only logged: the leads stay unassigned and go out on the next run."""
    try:
        return distribute()
    except Exception:
        log.exception("Could not send leads to the Google Sheet; they will be sent on the next run")
        return {}
