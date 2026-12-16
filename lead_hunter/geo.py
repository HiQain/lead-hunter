"""Offline lookup of a US city's coordinates, for the Google Maps scraper's fast mode.

Data: US Census Gazetteer places (cities, towns, villages and census-designated places),
built by scripts/build_us_places.py.
"""

import csv
import gzip
import re
from functools import lru_cache
from pathlib import Path

DATA_FILE = Path(__file__).parent / "data" / "us_places.csv.gz"

STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
    "connecticut": "CT", "delaware": "DE", "district of columbia": "DC", "washington dc": "DC", "florida": "FL",
    "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA",
    "kansas": "KS", "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD", "massachusetts": "MA",
    "michigan": "MI", "minnesota": "MN", "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE",
    "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR",
    "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN",
    "texas": "TX", "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY", "puerto rico": "PR",
}


def state_code(state: str) -> str:
    s = re.sub(r"[^a-z ]", "", (state or "").lower()).strip()
    s = re.sub(r"\s+", " ", s)
    if len(s) == 2 and s.upper() in STATES.values():
        return s.upper()
    return STATES.get(s, "")


def _key(name: str) -> str:
    n = (name or "").lower()
    n = re.sub(r"\bsaint\b", "st", n)
    n = re.sub(r"\bfort\b", "ft", n)
    n = re.sub(r"\bmount\b", "mt", n)
    return re.sub(r"[^a-z0-9]", "", n)


def _aliases(name: str) -> list[str]:
    """Other names people use: "Nashville" for "Nashville-Davidson", "Honolulu" for "Urban Honolulu".
    They are used only when no place has the exact name."""
    out = []
    first = re.split(r"[-/]", name)[0]
    if first != name:
        out.append(first)
    if name.lower().startswith("urban "):
        out.append(name[6:])
    if name.endswith(" City"):  # "Boise City" -> "Boise"
        out.append(name[:-5])
    out.append(re.sub(r"\s*\(.*\)$", "", name))  # "Fredonia (Biscoe)" -> "Fredonia"
    return [a for a in out if a and a != name]


@lru_cache(maxsize=1)
def _index() -> tuple[dict, dict]:
    exact: dict[tuple[str, str], tuple[float, float, int]] = {}
    alias: dict[tuple[str, str], tuple[float, float, int]] = {}

    def put(table, k, val):
        if k[1] and (k not in table or val[2] > table[k][2]):  # keep the larger place on a tie
            table[k] = val

    with gzip.open(DATA_FILE, "rt", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            val = (float(row["lat"]), float(row["lon"]), int(row["land_km2"]))
            put(exact, (row["state"], _key(row["name"])), val)
            for a in _aliases(row["name"]):
                put(alias, (row["state"], _key(a)), val)
    return exact, alias


def city_info(city: str, state: str) -> tuple[float, float, int] | None:
    """Returns (latitude, longitude, land area in km²) for a US city and state, or None if it isn't found."""
    st = state_code(state)
    k = (st, _key(city))
    if not st or not k[1]:
        return None
    exact, alias = _index()
    return exact.get(k) or alias.get(k)


def city_coords(city: str, state: str) -> tuple[float, float] | None:
    """Returns (latitude, longitude) for a US city and state, or None if it isn't found."""
    hit = city_info(city, state)
    return (hit[0], hit[1]) if hit else None
