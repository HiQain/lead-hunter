Lead Hunter - No-Website Verified (All-in-One)
n8n workflow id: 1azmaXShFED6BG2C
Exported: 2026-11-12
Import: n8n > Workflows > Import from File
Webhooks: /webhook/lead-hunter-run?niche=&city=&state=  and  /webhook/lead-hunter-count
Pipeline: Google Maps scraper -> Split (no-website + very-outdated) -> Read websites + emails (curl_cffi, headless
Chromium fallback for JavaScript-only sites; no web search, so no-website leads are saved phone-only) -> Phone check (NANPA) -> AI Verify (Gemini) -> Dedupe vs saved leads -> Save to MySQL
Leads are saved in the MySQL table `leads` (DATABASE_URL). Dedupe drops any lead whose email/phone/business is already
saved, and the table's unique keys enforce it too (no repeats ever). The site's Leads tab shows them all, with search,
filters, sorting, a detail panel per lead and CSV export of what is filtered.
Leads from the old Google Sheet: run scripts/import_sheet_leads.py once per database (add --refresh to rewrite rows
imported earlier with the sheet's full values; rows found by searches are never touched).

Phone check: NANPA's free number-assignment files (nanpa.com, updated daily) are loaded into MySQL and reloaded
when older than NANPA_MAX_AGE_DAYS (default 30); load them now with  python main.py update-nanpa.
Drops numbers never assigned to a US carrier, toll-free, premium and pager numbers. Keeps mobile, landline,
voip (flagged in Is_VoIP) and unknown. The type is the ORIGINAL carrier's: numbers moved to another carrier keep it.

Google Maps source: the self-hosted google-maps-scraper (github.com/gosom/google-maps-scraper), called through its
web API in fast mode (plain HTTP, no browser). Set SCRAPER_URLS and the pacing settings; see .env.example.
Run each scraper as its own service:  docker run -e DISABLE_TELEMETRY=1 -p <private-ip>:8080:8080 gosom/google-maps-scraper -web -data-folder /webdata
(<private-ip> = the scraper VPS's private-network or Tailscale address; use 127.0.0.1 if it runs on the same server as this app.)
Its API has no login: never publish it on a public IP unless a firewall allows only this app's server.
City coordinates come from lead_hunter/data/us_places.csv.gz (US Census Gazetteer); rebuild with scripts/build_us_places.py.