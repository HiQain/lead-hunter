import csv
import io
import json
import logging
import os
import random
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from html.parser import HTMLParser
from urllib.parse import unquote, urljoin, urlparse

import httpx
from curl_cffi import requests as cffi
from sqlalchemy import select

from . import areas, db, geo, seen

HTTP = httpx.Client(timeout=60, follow_redirects=True)
log = logging.getLogger("lead_hunter")


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def host_of(url: str) -> str:
    m = re.match(r"^https?://([^/]+)", url or "", re.I)
    return m.group(1) if m else ""


def digits_of(phone) -> str:
    return re.sub(r"[^0-9]", "", str(phone or ""))


def phone_key(phone) -> str:
    return re.sub(r"^1", "", digits_of(phone))[-10:]


def norm_key(s) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s or "").lower())


def business_key(lead: dict) -> str:
    return f"{norm_key(lead.get('Business_Name'))}|{norm_key(lead.get('City'))}|{norm_key(lead.get('State'))}"


# Websites on these hosts are directory or social pages, so the business counts as having no website.
SOCIAL_HOST = re.compile(
    r"(^|\.)(yelp\.com|facebook\.com|instagram\.com|bbb\.org|angi\.com|angieslist\.com|homeadvisor\.com|"
    r"yellowpages\.com|mapquest\.com|linktr\.ee|nextdoor\.com|booksy\.com|tripadvisor\.com|google\.com|wa\.me|"
    r"twitter\.com|x\.com|tiktok\.com|fb\.me|t\.me|m\.facebook)",
    re.I,
)


# ---------- Self-hosted Google Maps scraper (github.com/gosom/google-maps-scraper) ----------

class ScraperError(Exception):
    pass


class ScraperLimitReached(ScraperError):
    pass


class SearchCancelled(Exception):
    """The search was removed from the queue while it waited for its turn on a scraper."""


csv.field_size_limit(16 * 1024 * 1024)  # scraper CSV cells can hold long JSON (hours, about, images)

# ----- Pacing: how much each scraper may ask of Google Maps -----
# Google sees one request per result page (about 20 businesses), so pacing counts pages, not searches:
# - each scraper fetches at most SCRAPER_DAILY_PAGES pages a day (server time);
# - after a search, the scraper waits SCRAPER_MINUTES_PER_PAGE minutes per page it fetched (at least
#   SCRAPER_MIN_GAP_MINUTES), plus a random 0..SCRAPER_GAP_JITTER_MINUTES so searches are not evenly spaced;
# - one search fetches at most SCRAPER_MAX_PAGES pages, since a search's pages go to Google back to back;
# - after SCRAPER_PAUSE_AFTER searches in a row that failed or found nothing (how a limited IP usually looks),
#   the scraper rests for SCRAPER_PAUSE_HOURS instead of asking Google again.
# Usage is kept in the MySQL table scraper_usage, so restarting the app does not reset it.

_usage_lock = threading.Lock()
MAX_PAGES_CEILING = 10  # the scraper's own useful limit


def _day_of(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d")


def _num_env(name: str, default: float) -> float:
    try:
        return float(env(name, str(default)))
    except ValueError:
        return default


def pacing() -> dict:
    return {"daily_pages": max(1, int(_num_env("SCRAPER_DAILY_PAGES", 50))),
            "minutes_per_page": max(0.0, _num_env("SCRAPER_MINUTES_PER_PAGE", 10)),
            "min_gap_minutes": max(0.0, _num_env("SCRAPER_MIN_GAP_MINUTES", 20)),
            "jitter_minutes": max(0.0, _num_env("SCRAPER_GAP_JITTER_MINUTES", 15)),
            "max_pages": min(MAX_PAGES_CEILING, max(1, int(_num_env("SCRAPER_MAX_PAGES", 6)))),
            "pause_after": max(1, int(_num_env("SCRAPER_PAUSE_AFTER", 2))),
            "pause_hours": max(0.0, _num_env("SCRAPER_PAUSE_HOURS", 6))}


def _usage_rows(conn, urls: list[str], lock: bool):
    t = db.scraper_usage
    for url in urls:
        conn.execute(t.insert().prefix_with("IGNORE").values(url=url, day="", count=0, next_at=0, pages=0, strikes=0))
    q = select(t).where(t.c.url.in_(urls))
    return {r["url"]: r for r in conn.execute(q.with_for_update() if lock else q).mappings().all()}


def _slot(row, now: float) -> tuple[float, int, bool]:
    """(earliest start, pages already used on that start's day, whether the scraper is resting)."""
    paused = float(row["paused_until"] or 0)
    start = max(now, float(row["next_at"] or 0), paused)
    used = int(row["pages"] or 0) if row["day"] == _day_of(start) else 0
    return start, used, paused > now


def _next_midnight(ts: float) -> float:
    d = datetime.fromtimestamp(ts)
    return datetime(d.year, d.month, d.day).timestamp() + 86400


def reserve_scraper(urls: list[str], pages: int = 1, wait: bool = True) -> tuple[str, float, str] | None:
    """Books a search of `pages` result pages on the scraper that may start it soonest within its daily budget.

    Returns (url, start time, why): the caller waits until the start time; why is "spacing", "resting" (after
    failed searches) or "budget" (today's pages are used up, so it starts after midnight, server time).
    With wait=False, returns None unless a scraper may start right now.
    Raises ScraperLimitReached only if one search asks for more pages than a whole day's budget.
    """
    cfg = pacing()
    t = db.scraper_usage
    # The thread lock covers searches in this app; the row locks (FOR UPDATE) cover several app processes.
    with _usage_lock, db.engine().begin() as conn:
        rows = _usage_rows(conn, urls, lock=True)
        now = time.time()
        if pages > cfg["daily_pages"]:
            raise ScraperLimitReached(f"this search needs {pages} Google Maps pages, more than the whole daily "
                                      f"budget of {cfg['daily_pages']} (SCRAPER_DAILY_PAGES); pick fewer result pages")
        best = None
        for url in urls:
            start, used, resting = _slot(rows[url], now)
            why = "resting" if resting else "spacing"
            if used + pages > cfg["daily_pages"]:  # not enough left that day: start after midnight
                start = _next_midnight(start) + random.uniform(0, cfg["jitter_minutes"] * 60)
                used, why = 0, "budget"
            if best is None or start < best[1]:
                best = (url, start, used, why)
        url, start, used, why = best
        if not wait and start > now:
            return None
        gap = max(cfg["min_gap_minutes"], cfg["minutes_per_page"] * pages) * 60
        conn.execute(t.update().where(t.c.url == url).values(
            day=_day_of(start), pages=used + pages,
            count=(int(rows[url]["count"] or 0) if rows[url]["day"] == _day_of(start) else 0) + 1,
            next_at=start + gap + random.uniform(0, cfg["jitter_minutes"] * 60)))
    return url, start, why


def release_scraper(url: str, start: float, pages: int) -> None:
    """Gives back a booking that was never used (the search was cancelled before it reached Google): its pages
    return to that day's budget and the scraper may search again from the booked start time."""
    t = db.scraper_usage
    with _usage_lock, db.engine().begin() as conn:
        row = _usage_rows(conn, [url], lock=True)[url]
        values = {"next_at": min(float(row["next_at"] or 0), start)}
        if row["day"] == _day_of(start):
            values.update(pages=max(0, int(row["pages"] or 0) - pages), count=max(0, int(row["count"] or 0) - 1))
        conn.execute(t.update().where(t.c.url == url).values(**values))


def report_search(url: str, ok: bool) -> bool:
    """Records how a search on a scraper went. ok=False means Google gave nothing (failed job or 0 businesses).
    Returns True if this put the scraper to rest."""
    cfg = pacing()
    t = db.scraper_usage
    with _usage_lock, db.engine().begin() as conn:
        row = _usage_rows(conn, [url], lock=True)[url]
        strikes = 0 if ok else int(row["strikes"] or 0) + 1
        values = {"strikes": strikes}
        rest = strikes >= cfg["pause_after"] and cfg["pause_hours"] > 0
        if rest:
            values.update(strikes=0, paused_until=time.time() + cfg["pause_hours"] * 3600)
        conn.execute(t.update().where(t.c.url == url).values(**values))
    if rest:
        log.warning("Scraper %s failed or found nothing %d times in a row: resting it for %g hours so Google can "
                    "settle", url, cfg["pause_after"], cfg["pause_hours"])
    return rest


def usage_status() -> dict:
    """Today's Google Maps budget across the scrapers, for the site."""
    cfg, urls = pacing(), _scraper_urls()
    if not urls:
        return {**cfg, "pages_left": 0, "next_start": None, "resting_until": None, "scrapers": 0}
    with db.engine().begin() as conn:
        rows = _usage_rows(conn, urls, lock=False)
    now = time.time()
    slots = [_slot(rows[u], now) for u in urls]
    resting = [float(rows[u]["paused_until"] or 0) for u in urls if float(rows[u]["paused_until"] or 0) > now]
    return {**cfg, "scrapers": len(urls),
            "pages_left": sum(max(0, cfg["daily_pages"] - used) for _, used, _ in slots),
            "next_start": min(start for start, _, _ in slots),
            "resting_until": min(resting) if len(resting) == len(urls) else None}


def _scraper_urls() -> list[str]:
    return [u.strip().rstrip("/") for u in env("SCRAPER_URLS").split(",") if u.strip()]


def _scraper_headers() -> dict:
    token = env("SCRAPER_TOKEN")
    return {"Authorization": f"Bearer {token}"} if token else {}


def _to_number(value, cast):
    try:
        return cast(float(value))
    except (TypeError, ValueError):
        return None


def _scraper_row_to_place(row: dict) -> dict | None:
    """Converts one scraper CSV row to the field names split_places() reads."""
    if "permanently closed" in (row.get("status") or "").lower():
        return None
    rating = _to_number(row.get("review_rating"), float)
    phone = row.get("phone") or ""
    d = digits_of(phone)
    if len(d) == 11 and d.startswith("1"):
        d = d[1:]
    if len(d) == 10:  # "+1512-866-3322" or "(512)866-3322" -> "(512) 866-3322", as earlier leads in the sheet
        phone = f"({d[:3]}) {d[3:6]}-{d[6:]}"
    return {
        "title": row.get("title") or "",
        "address": (row.get("address") or "").strip(),
        "phoneNumber": phone,
        "website": row.get("website") or "",
        "rating": round(rating, 1) if rating is not None else None,
        "ratingCount": _to_number(row.get("review_count"), int),
        "cid": row.get("cid") or "",
        "link": row.get("link") or "",
    }


def _scrape_once(base: str, job: dict, timeout: float) -> list[dict]:
    """Runs one job on one scraper: create it, wait until it finishes, download the CSV, delete the job."""
    headers = _scraper_headers()
    r = HTTP.post(f"{base}/api/v1/jobs", json=job, headers=headers, timeout=30)
    r.raise_for_status()
    job_id = (r.json() or {}).get("id")
    if not job_id:
        raise ScraperError("the scraper did not return a job id")
    try:
        deadline = time.monotonic() + timeout
        while True:
            time.sleep(2)
            r = HTTP.get(f"{base}/api/v1/jobs/{job_id}", headers=headers, timeout=30)
            r.raise_for_status()
            body = r.json() or {}
            status = body.get("Status") or body.get("status")
            if status == "ok":
                break
            if status == "failed":
                raise ScraperError("the scrape job failed")
            if time.monotonic() > deadline:
                raise ScraperError(f"the scrape job did not finish within {timeout:.0f} s")
        r = HTTP.get(f"{base}/api/v1/jobs/{job_id}/download", headers=headers, timeout=60)
        r.raise_for_status()
        rows = csv.DictReader(io.StringIO(r.content.decode("utf-8-sig")))
        return [p for p in map(_scraper_row_to_place, rows) if p]
    finally:
        try:
            HTTP.delete(f"{base}/api/v1/jobs/{job_id}", headers=headers, timeout=15)
        except httpx.HTTPError:
            pass


RADIUS_KM_RANGE = (1, 30)
ZOOM_RANGE = (12, 17)


def search_defaults() -> dict:
    """The search options used when the site doesn't choose them (from .env)."""
    def num(name, default, lo, hi, cast=int):
        try:
            return min(hi, max(lo, cast(env(name, str(default)))))
        except ValueError:
            return default
    max_pages = pacing()["max_pages"]
    return {"depth": num("SCRAPER_DEPTH", min(4, max_pages), 1, max_pages), "max_pages": max_pages,
            "radius_km": num("SCRAPER_RADIUS_M", 6000, 1000, 30000) / 1000,
            "zoom": num("SCRAPER_ZOOM", 15, *ZOOM_RANGE),
            "step_km": areas.step_km()}


def scraper_places(niche: str, city: str, us_state: str, on_wait=None, options: dict | None = None,
                   job_id: str | None = None, should_stop=None) -> tuple[list[dict], str]:
    """Searches one area of a city on Google Maps through the self-hosted scrapers in SCRAPER_URLS, within each
    one's pacing limits. Returns (places, a description of the area searched).

    options (all optional): area (an area index; default: the next area not yet searched for this business
    type), depth (result pages), radius_km, zoom.
    Waits for the scraper that may search soonest (on_wait(message) is told when). If it fails or finds no
    businesses, another scraper that may search right now gets the search. Raises ScraperError if the city is
    unknown, every area was already searched, or every scraper tried failed. If should_stop() turns True while
    the search waits for its turn, the booking is given back and SearchCancelled is raised.
    """
    opts, defaults = options or {}, search_defaults()
    urls = _scraper_urls()
    if not urls:
        raise ScraperError("SCRAPER_URLS is empty")
    plan = areas.plan(niche, city, us_state)
    if not plan["found"]:
        raise ScraperError(f"could not find coordinates for {city}, {us_state}; check the city and state spelling")
    total = len(plan["areas"])
    index = opts.get("area")
    if index is None:
        index = plan["next"]
        if index is None:
            raise ScraperError(
                f"every part of {city}, {us_state} ({total} area{'s' if total != 1 else ''}) has already been searched "
                f"for \"{niche}\". Try other wording for the business type (for example \"roofer\" instead of "
                "\"roofing contractor\"), another city, or pick an area under Search options to search it again.")
    if not 0 <= int(index) < total:
        raise ScraperError(f"{city}, {us_state} has {total} search areas; area {int(index) + 1} doesn't exist")
    area = plan["areas"][int(index)]
    area_text = areas.describe(area, total)

    depth = min(defaults["max_pages"], max(1, int(opts.get("depth") or defaults["depth"])))
    radius_km = min(RADIUS_KM_RANGE[1], max(RADIUS_KM_RANGE[0], float(opts.get("radius_km") or defaults["radius_km"])))
    zoom = min(ZOOM_RANGE[1], max(ZOOM_RANGE[0], int(opts.get("zoom") or defaults["zoom"])))
    query = f"{niche} in {city}, {us_state}"
    max_time = min(600, 60 + 30 * depth)  # seconds; the scraper's own limit for the job
    job = {
        "name": f"lead-hunter: {query} ({area_text})"[:120],
        "keywords": [query],
        "lang": "en",
        "zoom": zoom,
        "lat": str(area["lat"]),
        "lon": str(area["lon"]),
        "fast_mode": True,
        "radius": int(radius_km * 1000),
        "depth": depth,
        "max_time": max_time,
    }
    timeout = max(float(env("SCRAPER_TIMEOUT", "300")), max_time + 60)

    base, start, why = reserve_scraper(urls, depth)
    if start > time.time():
        reason = {"resting": "the scraper is resting after searches that failed or found nothing, so Google can settle",
                  "budget": "today's Google Maps page budget is used up",
                  "spacing": "searches are spaced out so Google doesn't block the scraper"}[why]
        when = datetime.fromtimestamp(start)
        day = "" if when.date() == datetime.now().date() else ("tomorrow " if (when.date() - datetime.now().date()).days == 1
                                                                 else when.strftime("%b %d "))
        message = f"Waiting until {{when}} to search Google Maps ({reason})"
        log.info(message.format(when=f"{day}{when.strftime('%H:%M')} (server time)"))
        if on_wait:
            # <t:...> is the moment as a Unix timestamp; the site shows it in the viewer's own time zone
            on_wait(message.format(when=f"<t:{int(start)}>"))
        while time.time() < start:
            if should_stop and should_stop():
                release_scraper(base, start, depth)
                raise SearchCancelled()
            time.sleep(min(3.0, max(0.0, start - time.time())))
    if should_stop and should_stop():
        release_scraper(base, start, depth)
        raise SearchCancelled()
    if on_wait:
        on_wait(f"Searching Google Maps in {area_text}…")

    tried, errors, places = [], [], []
    while True:
        tried.append(base)
        try:
            places = _scrape_once(base, job, timeout)
        except httpx.HTTPError as e:  # couldn't reach the scraper: not Google's doing, so no strike
            errors.append(f"{base}: {e}")
            log.warning("Google Maps scraper %s could not be reached: %s", base, e)
        except (ValueError, ScraperError) as e:
            errors.append(f"{base}: {e}")
            log.warning("Google Maps scraper %s failed: %s", base, e)
            report_search(base, ok=False)
        else:
            report_search(base, ok=bool(places))
            if places:
                break
            log.warning("Google Maps scraper %s found 0 businesses for %r (Google may be limiting this IP)", base, query)
        try:
            nxt = (reserve_scraper([u for u in urls if u not in tried], depth, wait=False)
                   if len(tried) < len(urls) else None)
            if nxt and nxt[1] > time.time():
                nxt = None
        except ScraperLimitReached:
            nxt = None
        if not nxt:
            break
        base = nxt[0]
    if not places and len(errors) == len(tried):
        raise ScraperError("every Google Maps scraper tried failed: " + "; ".join(errors))
    areas.mark_searched(niche, city, us_state, area["index"], len(places), job_id)
    return places, area_text


def split_places(places: list[dict], niche: str, city: str, us_state: str) -> tuple[list[dict], dict[str, list[dict]]]:
    """Keeps businesses with a phone and 200 reviews or fewer, no-website ones first.

    Returns (candidates, dropped), dropped being {"no_phone": [...], "many_reviews": [...]} for the memory of
    businesses already seen. Each business carries its Place_Key (see seen.place_key).
    """
    out, dropped = [], {"no_phone": [], "many_reviews": []}
    for p in places:
        base = {"Place_Key": seen.place_key(p), "Business_Name": p.get("title") or "", "City": city, "State": us_state}
        phone = (p.get("phoneNumber") or "").strip()
        if not phone:
            dropped["no_phone"].append(base)
            continue
        site = (p.get("website") or "").strip()
        if site and SOCIAL_HOST.search(host_of(site)):
            site = ""
        rc = p.get("ratingCount")
        rc = int(rc) if rc is not None else None
        if rc is not None and rc > 200:
            dropped["many_reviews"].append(base)
            continue
        out.append({
            **base,
            "Category": niche,
            "Address": p.get("address") or "",
            "Phone": phone,
            "Website": site,
            "Rating": p.get("rating") if p.get("rating") is not None else "",
            "Reviews": rc if rc is not None else "",
            "Maps_URL": f"https://www.google.com/maps?cid={p['cid']}" if p.get("cid") else (p.get("link") or ""),
        })
    out.sort(key=lambda b: 1e9 if b["Reviews"] == "" else b["Reviews"])
    with_site = [b for b in out if b["Website"]]
    no_site = [b for b in out if not b["Website"]]
    return no_site + with_site, dropped


# ---------- Reading business websites ----------
# Each site is fetched with curl_cffi, which looks like a real Chrome browser at the TLS/HTTP level. Only when the
# page comes back empty-looking (a JavaScript-only site), blocked or broken is it opened again in a headless Chromium
# (Playwright), one page at a time. The home page plus up to two contact/about pages on the same site are read.

SITE_TIMEOUT = 20  # seconds per page over HTTP
BROWSER_TIMEOUT_MS = 30_000
MAX_HTML_CHARS = 3_000_000
THIN_TEXT = 500  # visible characters below which a page with scripts is treated as JavaScript-only
CONTACT_LINK = re.compile(r"contact|about|get-in-touch|reach-us|location", re.I)
# A bot-check page: told by its title, or by an error status with a challenge marker. (Cloudflare adds a
# "challenge-platform" script to normal pages too, so that marker alone doesn't mean the page is blocked.)
CHALLENGE_TITLE = re.compile(r"(just a moment|attention required|access denied|verify you are human|are you a robot|"
                             r"security check|ddos-guard)", re.I)
CHALLENGE_BODY = re.compile(r"(cf-chl|challenge-platform|captcha-delivery|px-captcha|g-recaptcha|h-captcha|turnstile)", re.I)
_SKIP_TEXT_TAGS = {"script", "style", "noscript", "template", "svg", "head"}
_browser_warned = False


@dataclass
class Page:
    url: str  # final address after redirects
    status: int  # HTTP status; 0 = no response
    html: str = ""
    text: str = ""  # the visible text
    title: str = ""
    generator: str = ""  # <meta name="generator">, e.g. "WordPress 6.5"
    links: list = field(default_factory=list)  # (absolute url, link text)
    emails: list = field(default_factory=list)  # from mailto: links, Cloudflare-protected emails and JSON-LD
    via: str = "http"  # "http" or "browser"
    scripts: int = 0


class _PageParser(HTMLParser):
    def __init__(self, base: str):
        super().__init__(convert_charrefs=True)
        self.base, self.text, self.links, self.emails = base, [], [], []
        self.title, self.generator, self.scripts = "", "", 0
        self._skip, self._tag, self._a, self._ld = 0, "", None, None

    def handle_starttag(self, tag, attrs):
        a = {k: v or "" for k, v in attrs}
        self._tag = tag
        if tag == "script":
            self.scripts += 1
            if "ld+json" in a.get("type", ""):
                self._ld = []
        if tag in _SKIP_TEXT_TAGS:
            self._skip += 1
        if tag == "meta" and a.get("name", "").lower() == "generator":
            self.generator = a.get("content", "")[:120]
        if "data-cfemail" in a:  # Cloudflare's email obfuscation
            self.emails.append(_decode_cfemail(a["data-cfemail"]))
        if tag == "a":
            href = a.get("href", "").strip()
            if href.lower().startswith("mailto:"):
                self.emails.append(unquote(href[7:].split("?")[0]))
            elif href and not href.startswith(("#", "tel:", "javascript:")):
                self._a = [urljoin(self.base, href), []]
            if "/cdn-cgi/l/email-protection#" in href:
                self.emails.append(_decode_cfemail(href.rsplit("#", 1)[1]))

    def handle_endtag(self, tag):
        if tag in _SKIP_TEXT_TAGS and self._skip:
            self._skip -= 1
        if tag == "script" and self._ld is not None:
            self.emails += re.findall(r'"email"\s*:\s*"(?:mailto:)?([^"]+)"', "".join(self._ld), re.I)
            self._ld = None
        if tag == "a" and self._a:
            self.links.append((self._a[0], " ".join(self._a[1]).strip()))
            self._a = None

    def handle_data(self, data):
        if self._ld is not None:
            self._ld.append(data)
        if self._tag == "title" and not self.title:
            self.title = data.strip()[:200]
        if self._skip:
            return
        if self._a:
            self._a[1].append(data.strip())
        if data.strip():
            self.text.append(data.strip())


def _decode_cfemail(hexed: str) -> str:
    try:
        key = int(hexed[:2], 16)
        return "".join(chr(int(hexed[i:i + 2], 16) ^ key) for i in range(2, len(hexed), 2))
    except ValueError:
        return ""


def _parse(url: str, status: int, html: str, via: str) -> Page:
    html = html[:MAX_HTML_CHARS]
    parser = _PageParser(url)
    try:
        parser.feed(html)
        parser.close()
    except Exception:  # html.parser copes with almost anything; keep what was read if it doesn't
        pass
    return Page(url=url, status=status, html=html, text=re.sub(r"\s+", " ", " ".join(parser.text)).strip(),
                title=parser.title, generator=parser.generator, links=parser.links,
                emails=[e for e in parser.emails if e], via=via, scripts=parser.scripts)


def _http_get(url: str) -> Page | None:
    """The page over HTTP, looking like Chrome; None if the site didn't answer at all."""
    for attempt in range(2):
        try:
            r = cffi.get(url, impersonate="chrome", timeout=SITE_TIMEOUT, allow_redirects=True, max_redirects=6)
        except cffi.RequestsError:
            if attempt == 0:
                time.sleep(2)
                continue
            return None
        ctype = r.headers.get("content-type", "").lower()
        html = r.text if ("html" in ctype or not ctype) else ""
        return _parse(str(r.url), r.status_code, html, "http")
    return None


def _browser_get(url: str) -> Page | None:
    """The page as headless Chromium renders it; None if Playwright isn't available or the page didn't load."""
    global _browser_warned
    if env("SITE_BROWSER_FALLBACK", "1") in ("0", "false", "no"):
        return None
    try:
        from playwright.sync_api import Error as PlaywrightError
        from playwright.sync_api import sync_playwright
    except ImportError:
        if not _browser_warned:
            log.warning("Playwright is not installed: JavaScript-only sites can't be read")
            _browser_warned = True
        return None
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True)
            try:
                ctx = browser.new_context(locale="en-US", viewport={"width": 1366, "height": 900})
                ctx.route("**/*", lambda route: route.abort()
                          if route.request.resource_type in ("image", "media", "font") else route.continue_())
                page = ctx.new_page()
                resp = page.goto(url, wait_until="domcontentloaded", timeout=BROWSER_TIMEOUT_MS)
                try:
                    page.wait_for_load_state("networkidle", timeout=8000)
                except PlaywrightError:
                    pass
                return _parse(page.url, resp.status if resp else 0, page.content(), "browser")
            finally:
                browser.close()
    except PlaywrightError as e:
        log.info("Browser could not open %s: %s", url, str(e).splitlines()[0][:160])
        return None


def _is_challenge(page: Page) -> bool:
    if CHALLENGE_TITLE.search(page.title):
        return True
    return page.status in (403, 429, 503) and bool(CHALLENGE_BODY.search(page.html[:50000]))


def _looks_js_only(page: Page) -> bool:
    return len(page.text) < THIN_TEXT and page.scripts > 0


def _needs_browser(page: Page | None) -> bool:
    return page is None or page.status >= 400 or _is_challenge(page) or _looks_js_only(page)


def _better(a: Page | None, b: Page | None) -> Page | None:
    """The more useful of two reads of the same page."""
    if a is None or b is None:
        return a or b
    if (a.status < 400 and not _is_challenge(a)) != (b.status < 400 and not _is_challenge(b)):
        return a if a.status < 400 and not _is_challenge(a) else b
    return a if len(a.text) >= len(b.text) else b


def _same_site(a: str, b: str) -> bool:
    strip = lambda u: host_of(u).lower().removeprefix("www.")  # noqa: E731
    return strip(a) == strip(b)


def _contact_pages(home: Page, limit: int = 2) -> list[str]:
    seen, out = {home.url.rstrip("/")}, []
    ranked = sorted(home.links, key=lambda l: 0 if re.search("contact", l[0] + l[1], re.I) else 1)
    for url, label in ranked:
        url = url.split("#")[0]
        if (not url.lower().startswith("http") or not _same_site(url, home.url) or url.rstrip("/") in seen
                or not (CONTACT_LINK.search(urlparse(url).path) or CONTACT_LINK.search(label))):
            continue
        seen.add(url.rstrip("/"))
        out.append(url)
        if len(out) == limit:
            break
    return out


@dataclass
class SiteRead:
    outcome: str  # ok | down (no answer or an HTTP error) | blocked (bot check) | unreadable (JavaScript-only)
    pages: list = field(default_factory=list)
    status: int = 0

    @property
    def text(self) -> str:
        return " ".join(p.text for p in self.pages)

    @property
    def emails_text(self) -> str:
        return " ".join([self.text] + [e for p in self.pages for e in p.emails])

    @property
    def via(self) -> str:
        return "browser" if any(p.via == "browser" for p in self.pages) else "http"


def read_site(url: str) -> SiteRead:
    """Reads a business website: the home page, then up to two contact/about pages on the same site."""
    home = _http_get(url)
    if _needs_browser(home):
        home = _better(home, _browser_get(url))
    if home is None:
        return SiteRead("down")
    if _is_challenge(home) or home.status in (401, 403, 429):
        return SiteRead("blocked", status=home.status)
    if home.status >= 400:
        return SiteRead("down", status=home.status)
    if _looks_js_only(home) and home.via == "http":  # the browser couldn't do better
        return SiteRead("unreadable", status=home.status)

    pages = [home]
    for link in _contact_pages(home):
        page = _browser_get(link) if home.via == "browser" else _http_get(link)
        if home.via == "http" and page is not None and _looks_js_only(page):
            page = _better(page, _browser_get(link))
        if page is not None and page.status < 400 and not _is_challenge(page):
            pages.append(page)
    return SiteRead("ok", pages, home.status)


# ---------- Website quality ----------

BUILDER = re.compile(
    r"(wixsite|godaddysites|weebly|business\.site|strikingly|webnode|jimdo|wordpress\.com|yola\.com|webs\.com|"
    r"homestead|mystrikingly|site123|000webhost)",
    re.I,
)
UNDER_CONSTRUCTION = re.compile(
    r"(under construction|coming soon|site is being built|future home of|this domain is parked|"
    r"domain is for sale|website coming)",
    re.I,
)
COPYRIGHT_YEAR = re.compile(r"(?:&copy;|&#169;|©|copyright)[^0-9]{0,14}(20[0-2][0-9])", re.I)
ANY_YEAR = re.compile(r"\b(20[0-2][0-9])\b")


def assess_website(site: str, read: SiteRead) -> tuple[str, str]:
    """Returns (quality, issue): quality is 'good' or 'very_outdated'. Only call it for a site that was read
    (outcome ok) or is down; a blocked or JavaScript-only site can't be judged."""
    if read.outcome == "down":
        return "very_outdated", f"site_down_http_{read.status}" if read.status else "site_down"
    home = read.pages[0]
    text = read.text
    host = host_of(home.url) + " " + host_of(site)
    c_years = [int(y) for y in COPYRIGHT_YEAR.findall(text)]
    a_years = [int(y) for y in ANY_YEAR.findall(text) if 2005 <= int(y) <= date.today().year]
    max_year = max(c_years) if c_years else (max(a_years) if a_years else 0)
    length = len(home.text)

    reasons = []
    if BUILDER.search(host) or BUILDER.search(home.generator) or BUILDER.search(text):
        reasons.append("diy_builder")
    if not home.url.lower().startswith("https://"):
        reasons.append("no_https")
    if max_year and max_year <= 2021:
        reasons.append(f"old_copyright_{max_year}")
    if UNDER_CONSTRUCTION.search(home.title + " " + text):
        reasons.append("under_construction")
    if length < THIN_TEXT:
        reasons.append("thin_site")
    return ("very_outdated", "|".join(reasons)) if reasons else ("good", "")


# ---------- Emails ----------

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
JUNK_EMAIL = re.compile(
    r"(example\.(com|org)|sentry|wixpress\.com|\.png|\.jpg|\.jpeg|\.gif|\.webp|\.svg|@2x|@3x|godaddy\.com|"
    r"yourdomain|yourcompany|domain\.com|email\.(com|here)|placeholder|wixsite|schema\.org|w3\.org|googleapis|"
    r"gstatic|cloudflare|user@|name@|firstname|lastname|john@|jane@|abc@|xyz@|test@|no-?reply|donotreply)",
    re.I,
)
FILE_EXT = re.compile(r"\.(png|jpg|jpeg|gif|webp|svg|css|js)$", re.I)
ROLE_PREFIX = re.compile(
    r"^(info|contact|hello|office|sales|admin|service|support|team|booking|bookings|estimate|estimates|"
    r"quote|quotes|help|reception|owner)"
)
FREEMAIL = re.compile(r"(gmail|yahoo|hotmail|outlook|aol|icloud|live|msn)\.")


def _email_score(e: str) -> int:
    local, _, domain = e.partition("@")
    s = 3 if ROLE_PREFIX.search(local) else 0
    s += 1 if FREEMAIL.search(domain) else 2
    if len(local) > 30:
        s -= 2
    return s


def pick_emails(text: str) -> list[str]:
    found = [re.sub(r"[.,;:]$", "", e.lower()) for e in EMAIL_RE.findall(text)]
    found = [e for e in found if not JUNK_EMAIL.search(e) and len(e) <= 60 and not FILE_EXT.search(e)]
    unique = list(dict.fromkeys(found))
    return sorted(unique, key=_email_score, reverse=True)


def has_mx(domain: str) -> bool:
    try:
        r = HTTP.get("https://dns.google/resolve", params={"name": domain, "type": "MX"}, timeout=15)
        return bool((r.json() or {}).get("Answer"))
    except (httpx.HTTPError, ValueError):
        return False


# ---------- Gemini ----------

def gemini_verify(lead: dict):
    key = env("GEMINI_API_KEY")
    model = env("GEMINI_MODEL", "gemini-flash-lite-latest")
    prompt = (
        "You verify US local-service business sales leads for a web-design agency. The business either has NO "
        "website or only a weak/outdated one (a web-design agency prospect). Decide if this looks like a REAL, "
        "currently-operating US small business whose given email plausibly belongs to the business owner/office "
        "(not a lead-aggregator, directory, or marketing platform); the email may be missing, which is fine. "
        "Respond with ONLY compact JSON: "
        '{"legit":true|false,"confidence":0.0-1.0,"reason":"short"}. Business='
        + json.dumps({
            "name": lead.get("Business_Name"), "city": lead.get("City"), "state": lead.get("State"),
            "category": lead.get("Category"), "email": lead.get("Email"), "phone": lead.get("Phone"),
            "carrier": lead.get("Carrier"), "line_type": lead.get("Line_Type"),
        })
    )
    for _ in range(3):
        try:
            r = HTTP.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                headers={"x-goog-api-key": key},
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {"temperature": 0, "maxOutputTokens": 120},
                },
                timeout=25,
            )
        except httpx.HTTPError:
            return None
        if r.status_code in (429, 503):
            time.sleep(4)
            continue
        if r.is_error:
            return None
        try:
            text = r.json()["candidates"][0]["content"]["parts"][0]["text"] or ""
        except (KeyError, IndexError, TypeError, ValueError):
            text = ""
        m = re.search(r"\{.*\}", text, re.S)
        if not m:
            return None
        try:
            return json.loads(m.group(0))
        except json.JSONDecodeError:
            return None
    return None
