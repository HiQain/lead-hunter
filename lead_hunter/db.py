"""MySQL storage for lead-gen: the saved leads, the search jobs (queue, progress, results),
each scraper's search usage, and the NANPA phone-number data.

Connection: DATABASE_URL, for example mysql+pymysql://USER:PASSWORD@host.docker.internal:3306/lead_gen?charset=utf8mb4
"""

import os
from functools import lru_cache

from sqlalchemy import (CHAR, JSON, Boolean, Column, Date, DateTime, Double, Engine, Integer, MetaData, String, Table,
                        Text, create_engine, func, inspect)

metadata = MetaData()

search_jobs = Table(
    "search_jobs", metadata,
    Column("id", String(32), primary_key=True),
    Column("niche", String(120), nullable=False),
    Column("city", String(120), nullable=False),
    Column("state", String(60), nullable=False),
    Column("status", String(16), nullable=False, index=True),  # queued, running, done, failed
    Column("created", Double, nullable=False, index=True),  # Unix timestamps, as the site expects
    Column("started", Double),
    Column("finished", Double),
    Column("error", Text),
    Column("note", Text),  # e.g. "Waiting until 14:35 to search Google Maps"
    Column("steps", JSON, nullable=False),
    Column("leads", JSON, nullable=False),
    Column("lead_count", Integer, nullable=False, default=0),
    Column("options", JSON),  # search options from the site: area, depth, radius_km, zoom, include_seen
    Column("area", String(160)),  # the part of the city searched, e.g. "area 3 of 37: 5 km NE of the centre"
    mysql_charset="utf8mb4",
)

scraper_usage = Table(
    "scraper_usage", metadata,
    Column("url", String(255), primary_key=True),
    Column("day", String(10), nullable=False),  # server date the count belongs to, YYYY-MM-DD
    Column("count", Integer, nullable=False, default=0),
    Column("next_at", Double, nullable=False, default=0),  # earliest Unix time this scraper may search again
    Column("pages", Integer),  # Google Maps result pages fetched on `day` (the daily budget counts these)
    Column("strikes", Integer),  # searches in a row that failed or found nothing (a sign Google is limiting it)
    Column("paused_until", Double),  # after too many strikes the scraper rests until this Unix time
    mysql_charset="utf8mb4",
)


leads = Table(
    "leads", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("date_added", Date),
    Column("business_name", String(255)),
    Column("category", String(120)),
    Column("city", String(120)),
    Column("state", String(60)),
    Column("address", String(255)),  # street address from the Google Maps listing
    Column("email", String(255)),
    Column("email_mx", String(64)),
    Column("all_emails", Text),
    Column("phone", String(32)),
    Column("website", String(500)),
    Column("website_status", String(255)),  # live or none (imported sheet rows hold longer notes)
    Column("website_quality", String(64)),  # very_outdated or no_website
    Column("website_issue", String(255)),
    Column("rating", Double),
    Column("reviews", Integer),
    Column("source", String(64)),
    Column("maps_url", String(500)),
    Column("phone_valid", String(64)),
    Column("line_type", String(32)),  # mobile, landline, voip or unknown (from NANPA data)
    Column("is_voip", String(3)),  # yes / no
    Column("carrier", String(120)),
    Column("voicemail_risk", String(32)),  # no longer filled or shown; kept so existing data isn't dropped
    Column("verified", String(32)),
    Column("verify_confidence", Double),
    Column("verify_reason", Text),
    Column("domain", String(255)),  # from the old sheet (new-domain leads)
    Column("domain_registered", Date),
    Column("source_url", String(500)),
    Column("contact_type", String(32)),
    Column("job_id", String(32), index=True),  # the search that found it (empty for imported leads)
    Column("assigned_to", String(120), index=True),  # the Google Sheet tab (employee) the lead was sent to
    Column("assigned_at", DateTime),
    # Dedupe keys: a lead is never saved twice with the same email, phone or business name + city + state
    Column("email_key", String(255), unique=True),
    Column("phone_key", String(10), unique=True),
    Column("business_key", String(255), unique=True),
    Column("created_at", DateTime, nullable=False, server_default=func.now()),
    mysql_charset="utf8mb4",
)

# Every Google Maps business any search has seen, and what happened to it, so later searches skip it.
seen_places = Table(
    "seen_places", metadata,
    Column("place_key", String(80), primary_key=True),  # "cid:<Google Maps id>", or a hash of the Maps link
    Column("business_name", String(255)),
    Column("city", String(120)),
    Column("state", String(60)),
    Column("niche", String(120)),
    Column("verdict", String(32)),  # lead, good_site, many_reviews, no_phone, site_blocked, ... (see seen.py)
    Column("detail", String(255)),
    Column("first_seen", Double, nullable=False),
    Column("last_seen", Double, nullable=False),
    Column("job_id", String(32)),
    mysql_charset="utf8mb4",
)

# The parts of a city already searched for a business type, so a repeat search moves on to a new part.
searched_areas = Table(
    "searched_areas", metadata,
    Column("niche_key", String(120), primary_key=True),
    Column("city_key", String(120), primary_key=True),
    Column("state", String(4), primary_key=True),
    Column("area_index", Integer, primary_key=True),  # 0 = the city centre, then rings around it
    Column("searched_at", Double, nullable=False),
    Column("found", Integer),  # businesses Google Maps returned
    Column("job_id", String(32)),
    mysql_charset="utf8mb4",
)


# Small named values the app keeps between runs, e.g. the employee tab that got the last lead.
app_state = Table(
    "app_state", metadata,
    Column("key", String(64), primary_key=True),
    Column("value", Text),
    mysql_charset="utf8mb4",
)


# NANPA number-assignment data, used to check phone numbers (see nanpa.py). Reloaded about once a month.
nanpa_codes = Table(  # one row per area code + prefix, e.g. 512-866
    "nanpa_codes", metadata,
    Column("npa", CHAR(3), primary_key=True),
    Column("nxx", CHAR(3), primary_key=True),
    Column("state", String(4)),
    Column("ocn", String(8)),
    Column("company", String(160)),
    Column("rate_center", String(20)),
    Column("use_code", String(4)),  # AS = assigned, UA = unassigned
    Column("in_service", Boolean),
    mysql_charset="utf8mb4",
)

nanpa_blocks = Table(  # one row per block of 1,000 numbers in a shared prefix, e.g. 512-866-3xxx
    "nanpa_blocks", metadata,
    Column("npa", CHAR(3), primary_key=True),
    Column("nxx", CHAR(3), primary_key=True),
    Column("x", CHAR(1), primary_key=True),
    Column("status", String(4)),  # AS = assigned, RT = retained by the prefix holder, AV = not assigned yet
    Column("ocn", String(8)),
    Column("company", String(160)),
    mysql_charset="utf8mb4",
)

nanpa_meta = Table(  # when the NANPA data was last loaded
    "nanpa_meta", metadata,
    Column("id", Integer, primary_key=True),
    Column("loaded_at", Double, nullable=False),
    Column("file_date", String(20)),
    Column("codes", Integer),
    Column("blocks", Integer),
    mysql_charset="utf8mb4",
)


@lru_cache(maxsize=1)
def engine() -> Engine:
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("DATABASE_URL is not set; see .env.example")
    return create_engine(url, pool_pre_ping=True, pool_recycle=3600)


def init_db() -> None:
    """Creates missing tables, adds columns that newer versions of the app need to existing tables,
    and widens text columns that a newer version made longer.

    Existing data is left alone: nothing is ever dropped, renamed, shortened or changed.
    """
    eng = engine()
    metadata.create_all(eng)
    existing = inspect(eng)
    with eng.begin() as conn:
        for table in metadata.sorted_tables:
            have = {c["name"]: c for c in existing.get_columns(table.name)}
            for col in table.columns:
                if not col.nullable:
                    continue
                col_type = col.type.compile(dialect=eng.dialect)
                if col.name not in have:
                    conn.exec_driver_sql(f"ALTER TABLE `{table.name}` ADD COLUMN `{col.name}` {col_type} NULL")
                elif _wider(col.type, have[col.name]["type"]):
                    conn.exec_driver_sql(f"ALTER TABLE `{table.name}` MODIFY COLUMN `{col.name}` {col_type} NULL")


def _wider(wanted, current) -> bool:
    """True if the model's column holds longer text than the table's (VARCHAR to longer VARCHAR or TEXT)."""
    cur_len = getattr(current, "length", None)
    if not isinstance(wanted, String) or cur_len is None or not isinstance(current, String) or isinstance(current, Text):
        return False
    if isinstance(wanted, Text):
        return True
    return (wanted.length or 0) > cur_len
