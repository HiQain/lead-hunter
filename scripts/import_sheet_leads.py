"""One-time import of the leads already in the old Google Sheet into the MySQL `leads` table.

Run it once per database (local, then the VPS one), so the "never save a lead twice" check also
knows the leads found before the move to MySQL. Running it again is safe: rows already in the
table are skipped. Add --refresh to also rewrite the rows imported earlier with the sheet's
current values (rows found by searches are never touched).

    pip install gspread
    python scripts/import_sheet_leads.py --credentials service_account.json

DATABASE_URL is read from .env, as the app does.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dotenv import load_dotenv  # noqa: E402

load_dotenv()

from lead_hunter import db, leads  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--credentials", default="service_account.json", help="Google service account JSON file")
    p.add_argument("--sheet-id", default="1nGkfNOOdcwTyewgNHlb5RYRKCX3XxsdG_tp-PPHCzFg")
    p.add_argument("--tab", default="Leads_Final")
    p.add_argument("--refresh", action="store_true", help="also rewrite rows imported earlier with the sheet's values")
    args = p.parse_args()

    try:
        import gspread
    except ImportError:
        sys.exit("gspread is not installed: run  pip install gspread")

    ws = gspread.service_account(filename=args.credentials).open_by_key(args.sheet_id).worksheet(args.tab)
    rows = ws.get_all_records()
    print(f"Read {len(rows)} rows from the sheet tab {args.tab!r}")

    db.init_db()
    for row in rows:
        row.setdefault("Source", "sheet_import")
    saved = leads.save(rows)
    print(f"Saved {saved} leads; skipped {len(rows) - saved} already in the database or repeated in the sheet")
    if args.refresh:
        print(f"Refreshed {leads.refresh_imported(rows)} rows imported earlier")


if __name__ == "__main__":
    main()
