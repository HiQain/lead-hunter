"""Phone checks from NANPA's free number-assignment data (replaces Numverify).

NANPA (nanpa.com) publishes, updated daily, which carrier each US area code + prefix (512-866) and each
block of 1,000 numbers in a shared prefix (512-866-3xxx) was assigned to. From that:
  - a number in a prefix or block that was never assigned is invalid;
  - toll-free (8YY) and premium (900) numbers are recognised by their area code;
  - the carrier name gives the line type: mobile, landline, voip, pager, or unknown.

Limits: this is the carrier the number was ORIGINALLY assigned to. A number moved to another carrier
(for example a landline moved to RingCentral) still shows the original carrier and type. The line type
comes from the carrier's name, so carriers that sell several kinds of lines come out as "unknown".

The data is kept in MySQL (nanpa_codes, nanpa_blocks) and reloaded when older than NANPA_MAX_AGE_DAYS.
"""

import csv
import io
import logging
import os
import re
import threading
import time
import zipfile

import httpx
from sqlalchemy import select

from . import db

log = logging.getLogger("lead_hunter")

CODES_URL = "https://reports.nanpa.com/public/CoCodeAssignment_Utilized_AllStates_Public.zip"
BLOCKS_URL = "https://reports.nanpa.com/public/ThousandsBlockAssignment_All.zip"

TOLL_FREE_NPAS = {"800", "822", "833", "844", "855", "866", "877", "880", "881", "882", "883", "884", "885",
                  "886", "887", "888", "889"}
PREMIUM_NPAS = {"900"}

# Checked in order: the first rule whose pattern is in the carrier name decides the line type.
LINE_TYPE_RULES = [
    ("pager", r"\bSPOK\b|PAGING|PAGENET|ARCH WIRELESS|METROCALL|USA MOBILITY"),
    ("mobile", r"WIRELESS|CELLULAR|CELLCO|T-MOBILE|OMNIPOINT|METRO ?PCS|POWERTEL|VOICESTREAM|SUNCOM|AERIAL COMM|"
               r"SPRINT SPECTRUM|NEXTEL|STPCS|\bBOOST\b|\bPCS\b|MOBILITY|CRICKET"),
    ("voip", r"ONVOY|BANDWIDTH\.COM|LEVEL 3|TELNYX|PEERLESS NETWORK|COMMIO|IP HORIZON|TWILIO|VONAGE|IP ENABLED|"
             r"IP PHONE|\bVOIP\b|TON80|\bNUSO\b|FRACTEL|TERRA NOVA|HD CARRIER|INTELIQUENT|\bSINCH\b|\b8X8\b|"
             r"RINGCENTRAL|GOOGLE|CSC VOICE|MAGICJACK|\bYMAX\b|COMCAST|CHARTER|TIME WARNER|\bTWC\b|"
             r"COX COMMUNICATIONS"),
    ("landline", r"\bBELL\b|BELLSOUTH|VERIZON|QWEST|CENTURYLINK|CENTURYTEL|FRONTIER|WINDSTREAM|EMBARQ|"
                 r"CONSOLIDATED COMM|BRIGHTSPEED|TDS TELECOM|\bTEL CO\b|TELEPHONE|\bTELCO\b|ALASKA COMMUNICATIONS"),
]
_RULES = [(kind, re.compile(pattern, re.I)) for kind, pattern in LINE_TYPE_RULES]

_refresh_lock = threading.RLock()  # re-entrant: ensure_fresh() holds it while calling refresh()


def line_type_of(company: str) -> str:
    for kind, pattern in _RULES:
        if pattern.search(company or ""):
            return kind
    return "unknown"


# ---------- Loading the data ----------

def _download(url: str) -> bytes:
    r = httpx.get(url, headers={"User-Agent": "lead-hunter/1.0"}, timeout=300, follow_redirects=True)
    r.raise_for_status()
    return r.content


def _open_text(zip_bytes: bytes):
    zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
    name = next(n for n in zf.namelist() if n.lower().endswith((".txt", ".csv")))
    return io.TextIOWrapper(zf.open(name), encoding="latin-1", newline="")


def _clean(value: str) -> str:
    return (value or "").strip().strip('"').strip()


def _code_rows(zip_bytes: bytes):
    """Rows of the prefix file (tab-separated): State, NPA-NXX, OCN, Company, RateCenter, ..., Use, ..., In Service."""
    f = _open_text(zip_bytes)
    reader = csv.reader(f, delimiter="\t")
    header = [_clean(h) for h in next(reader)]
    file_date = next((h.split("File Updated", 1)[1].strip() for h in header if h.startswith("File Updated")), "")
    col = {h: i for i, h in enumerate(header)}
    yield file_date
    for r in reader:
        if len(r) < len(col) - 1:
            continue
        npa_nxx = _clean(r[col["NPA-NXX"]])
        if not re.fullmatch(r"\d{3}-\d{3}", npa_nxx):
            continue
        yield (npa_nxx[:3], npa_nxx[4:], _clean(r[col["State"]])[:4], _clean(r[col["OCN"]])[:8],
               _clean(r[col["Company"]])[:160], _clean(r[col["RateCenter"]])[:20], _clean(r[col["Use"]])[:4],
               _clean(r[col["In Service"]]).lower() == "yes")


def _block_rows(zip_bytes: bytes):
    """Rows of the thousands-block file (CSV): NPA, NXX, X, STATUS, ..., Assigned To, OCN, ..."""
    for r in csv.DictReader(_open_text(zip_bytes)):
        npa, nxx, x = _clean(r.get("NPA")), _clean(r.get("NXX")), _clean(r.get("X"))
        if not (len(npa) == 3 and len(nxx) == 3 and len(x) == 1 and (npa + nxx + x).isdigit()):
            continue
        yield (npa, nxx, x, _clean(r.get("STATUS"))[:4], _clean(r.get("OCN"))[:8], _clean(r.get("Assigned To"))[:160])


def _bulk_insert(conn, table: str, columns: list[str], rows, batch: int = 5000) -> int:
    sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})"
    count, chunk = 0, []
    for row in rows:
        chunk.append(row)
        if len(chunk) >= batch:
            conn.exec_driver_sql(sql, chunk)
            count += len(chunk)
            chunk = []
    if chunk:
        conn.exec_driver_sql(sql, chunk)
        count += len(chunk)
    return count


def refresh() -> dict:
    """Downloads both NANPA files and replaces the stored data in one swap, so lookups never see half a load."""
    with _refresh_lock:
        t0 = time.time()
        log.info("Downloading NANPA number-assignment data")
        codes_zip, blocks_zip = _download(CODES_URL), _download(BLOCKS_URL)
        db.init_db()
        eng = db.engine()
        with eng.begin() as conn:
            for t in ("nanpa_codes", "nanpa_blocks"):
                conn.exec_driver_sql(f"DROP TABLE IF EXISTS {t}_new, {t}_old")
                conn.exec_driver_sql(f"CREATE TABLE {t}_new LIKE {t}")
        with eng.begin() as conn:
            code_rows = _code_rows(codes_zip)
            file_date = next(code_rows)
            codes = _bulk_insert(conn, "nanpa_codes_new", ["npa", "nxx", "state", "ocn", "company", "rate_center",
                                                           "use_code", "in_service"], code_rows)
            blocks = _bulk_insert(conn, "nanpa_blocks_new", ["npa", "nxx", "x", "status", "ocn", "company"],
                                  _block_rows(blocks_zip))
        if codes < 100_000 or blocks < 500_000:  # the national files have ~200k prefixes and ~1.4M blocks
            raise RuntimeError(f"NANPA files look incomplete ({codes} prefixes, {blocks} blocks); kept the old data")
        with eng.begin() as conn:
            conn.exec_driver_sql("RENAME TABLE nanpa_codes TO nanpa_codes_old, nanpa_codes_new TO nanpa_codes, "
                                 "nanpa_blocks TO nanpa_blocks_old, nanpa_blocks_new TO nanpa_blocks")
            conn.exec_driver_sql("DROP TABLE nanpa_codes_old, nanpa_blocks_old")
            conn.execute(db.nanpa_meta.delete())
            conn.execute(db.nanpa_meta.insert().values(id=1, loaded_at=time.time(), file_date=file_date,
                                                       codes=codes, blocks=blocks))
        info = {"codes": codes, "blocks": blocks, "file_date": file_date, "seconds": round(time.time() - t0)}
        log.info("Loaded NANPA data: %s", info)
        return info


def loaded_at() -> float | None:
    with db.engine().connect() as conn:
        return conn.execute(select(db.nanpa_meta.c.loaded_at).where(db.nanpa_meta.c.id == 1)).scalar()


def needs_refresh() -> bool:
    max_age_days = float(os.environ.get("NANPA_MAX_AGE_DAYS", "").strip() or "30")
    ts = loaded_at()
    return ts is None or time.time() - ts > max_age_days * 86400


def ensure_fresh(on_wait=None) -> None:
    """Loads the data if it is missing or older than NANPA_MAX_AGE_DAYS (default 30).

    If a reload fails but older data exists, the older data is kept and used. Fails only when there is no data.
    """
    if not needs_refresh():
        return
    with _refresh_lock:
        if not needs_refresh():  # another search loaded it while this one waited
            return
        if on_wait:
            on_wait("Updating the phone number data from NANPA (about once a month; takes a few minutes)")
        try:
            refresh()
        except Exception as e:
            if loaded_at() is None:
                raise RuntimeError(f"could not load the NANPA phone data: {e}") from e
            log.warning("NANPA reload failed, using the data from the last load: %s", e)


# ---------- Checking a number ----------

def check_phone(phone: str) -> dict:
    """Checks a US phone number against the NANPA data.

    Returns {"valid": bool, "line_type": mobile|landline|voip|pager|toll_free|premium|unknown,
             "carrier": str, "state": str, "reason": str}
    """
    digits = re.sub(r"\D", "", str(phone or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    result = {"valid": False, "line_type": "unknown", "carrier": "", "state": "", "reason": ""}
    if len(digits) != 10 or digits[0] in "01" or digits[3] in "01":
        return {**result, "reason": "not a valid US phone number"}
    npa, nxx, x = digits[:3], digits[3:6], digits[6]
    if npa in TOLL_FREE_NPAS:
        return {**result, "valid": True, "line_type": "toll_free", "reason": "toll-free number"}
    if npa in PREMIUM_NPAS:
        return {**result, "valid": True, "line_type": "premium", "reason": "premium-rate number"}

    with db.engine().connect() as conn:
        code = conn.execute(select(db.nanpa_codes).where(db.nanpa_codes.c.npa == npa,
                                                         db.nanpa_codes.c.nxx == nxx)).mappings().first()
        block = conn.execute(select(db.nanpa_blocks).where(db.nanpa_blocks.c.npa == npa, db.nanpa_blocks.c.nxx == nxx,
                                                           db.nanpa_blocks.c.x == x)).mappings().first()
    if not code or code["use_code"] != "AS":
        return {**result, "reason": "prefix not assigned to any US carrier"}
    if block and block["status"] == "AV":
        return {**result, "state": code["state"], "reason": "block of numbers not assigned to any carrier"}
    company = block["company"] if block and block["status"] in ("AS", "RT") and block["company"] else code["company"]
    return {"valid": True, "line_type": line_type_of(company), "carrier": company, "state": code["state"],
            "reason": "assigned block" if block else "assigned prefix"}
