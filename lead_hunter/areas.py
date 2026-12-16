"""Splits a city into search areas, and remembers which ones were searched for each business type.

Google Maps returns the same top businesses for the same keyword at the same spot, so a repeat search of
"roofer in Austin, TX" moves to the next area: area 1 is the city centre, then rings of points around it,
AREA_STEP_KM apart, out to the edge of the city (from its land area in the Census data). A small town is a
single area; a big city has dozens.
"""

import math
import os
import re
import time

from sqlalchemy import select

from . import db, geo

COMPASS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]


def step_km() -> float:
    try:
        return max(1.0, float(os.environ.get("SCRAPER_AREA_STEP_KM", "5")))
    except ValueError:
        return 5.0


def niche_key(niche: str) -> str:
    return re.sub(r"\s+", " ", (niche or "").lower()).strip()[:120]


def _offset(lat: float, lon: float, km: float, bearing_deg: float) -> tuple[float, float]:
    b = math.radians(bearing_deg)
    dlat = km * math.cos(b) / 111.32
    dlon = km * math.sin(b) / (111.32 * math.cos(math.radians(lat)))
    return round(lat + dlat, 6), round(lon + dlon, 6)


def city_areas(city: str, state: str) -> list[dict] | None:
    """The search areas of a city, centre first: [{index, lat, lon, label}], or None if the city isn't known."""
    info = geo.city_info(city, state)
    if not info:
        return None
    lat, lon, land_km2 = info
    step = step_km()
    radius = math.sqrt(max(land_km2, 1) / math.pi)  # the city as a circle of the same area
    out = [{"index": 0, "lat": round(lat, 6), "lon": round(lon, 6), "label": "city centre"}]
    ring = 1
    while ring * step <= radius + step * 0.25:
        count = 6 * ring
        for i in range(count):
            bearing = (360 / count) * i + (30 if ring % 2 == 0 else 0)
            plat, plon = _offset(lat, lon, ring * step, bearing)
            out.append({"index": len(out), "lat": plat, "lon": plon,
                        "label": f"{ring * step:g} km {COMPASS[round(bearing / 45) % 8]} of the centre"})
        ring += 1
    return out


def searched(niche: str, city: str, state: str) -> dict[int, dict]:
    """{area index: {searched_at, found, job_id}} for the areas already searched for this business type."""
    t = db.searched_areas
    with db.engine().connect() as conn:
        rows = conn.execute(select(t).where(t.c.niche_key == niche_key(niche), t.c.city_key == geo._key(city),
                                            t.c.state == geo.state_code(state))).mappings().all()
    return {r["area_index"]: {"searched_at": r["searched_at"], "found": r["found"], "job_id": r["job_id"]} for r in rows}


def plan(niche: str, city: str, state: str) -> dict:
    """Areas of the city with what was searched, and the next new one (None when every area was searched)."""
    areas = city_areas(city, state)
    if areas is None:
        return {"found": False, "areas": [], "next": None}
    done = searched(niche, city, state)
    for a in areas:
        a.update(done.get(a["index"]) or {})
        a["done"] = a["index"] in done
    nxt = next((a["index"] for a in areas if not a["done"]), None)
    return {"found": True, "areas": areas, "next": nxt, "searched": len(done)}


def mark_searched(niche: str, city: str, state: str, index: int, found: int, job_id: str | None) -> None:
    t = db.searched_areas
    key = {"niche_key": niche_key(niche), "city_key": geo._key(city), "state": geo.state_code(state), "area_index": index}
    with db.engine().begin() as conn:
        conn.execute(t.delete().where(*[t.c[k] == v for k, v in key.items()]))
        conn.execute(t.insert().values(**key, searched_at=time.time(), found=found, job_id=job_id))


def describe(area: dict, total: int) -> str:
    return f"area {area['index'] + 1} of {total}: {area['label']}"
