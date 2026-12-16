"""Builds lead_hunter/data/us_places.csv.gz from the US Census Gazetteer place file.

The scraper's fast mode needs the city's latitude and longitude, and this file lets
lead_hunter/geo.py look them up offline.

Download the national places file (for example 2024_Gaz_place_national.zip) from
https://www.census.gov/geographies/reference-files/time-series/geo/gazetteer-files.html,
unzip it, then run:

    python scripts/build_us_places.py path/to/2024_Gaz_place_national.txt
"""

import csv
import gzip
import re
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "lead_hunter" / "data" / "us_places.csv.gz"

# The Census name ends with the kind of place: "Austin city", "Abanda CDP", "Indianapolis city (balance)".
KIND_SUFFIX = re.compile(
    r"\s+(city and borough|metropolitan government|metro government|consolidated government|unified government|"
    r"urban county|charter township|township|municipality|corporation|plantation|comunidad|zona urbana|"
    r"borough|village|town|city|CDP)$"
)


def clean_name(name: str) -> str:
    name = re.sub(r"\s*\(balance\)$", "", name.strip())
    return KIND_SUFFIX.sub("", name).strip()


def main(src: str) -> None:
    rows = []
    with open(src, encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        header = [h.strip() for h in next(reader)]
        col = {h: i for i, h in enumerate(header)}
        for r in reader:
            r = [v.strip() for v in r]
            rows.append([
                r[col["USPS"]],
                clean_name(r[col["NAME"]]),
                round(float(r[col["INTPTLAT"]]), 5),
                round(float(r[col["INTPTLONG"]]), 5),
                round(int(r[col["ALAND"]]) / 1_000_000),  # land area in km², used to pick the main place on a tie
            ])

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(OUT, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["state", "name", "lat", "lon", "land_km2"])
        w.writerows(rows)
    print(f"Wrote {len(rows)} places to {OUT}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
