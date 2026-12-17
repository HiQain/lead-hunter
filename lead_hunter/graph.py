import logging
import re
import time
from datetime import date
from typing import TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph

from . import distribute
from . import leads as leads_db
from . import nanpa, seen
from . import services as svc

log = logging.getLogger("lead_hunter")

BAD_EMAIL_DOMAIN = re.compile(
    r"(birdeye|yext|thumbtack|angi\.|angieslist|porch\.com|networx|homeadvisor|houzz|yelp|bbb\.org|nextdoor|"
    r"mapquest|yellowpages|facebook|instagram|wixpress|godaddy|sentry|example\.|wordpress\.com|squarespace|"
    r"weebly|mailchimp|constantcontact|hubspot|salesforce|godaddysites|business\.site)",
    re.I,
)
# Phone line types (from nanpa.check_phone) whose leads are dropped. VoIP is kept and flagged in Is_VoIP.
DROPPED_LINE_TYPES = {"toll_free", "premium", "pager"}


class LeadState(TypedDict, total=False):
    niche: str
    city: str
    us_state: str
    places: list[dict]
    candidates: list[dict]
    scraped: list[dict]
    phone_checked: list[dict]
    verified: list[dict]
    new_leads: list[dict]
    area: str  # the part of the city searched
    message: str  # the step's summary for the site, when it says more than a count


def _cfg(config, key, default=None):
    return ((config or {}).get("configurable") or {}).get(key, default)


def search_places(state: LeadState, config: RunnableConfig) -> dict:
    niche, city, us_state = state.get("niche", ""), state.get("city", ""), state.get("us_state", "")
    places, area = svc.scraper_places(niche, city, us_state, _cfg(config, "on_wait"), _cfg(config, "options"),
                                      _cfg(config, "job_id"), _cfg(config, "should_stop"))
    log.info("Google Maps scraper found %d places for %r in %s, %s (%s)", len(places), niche, city, us_state, area)
    return {"places": places, "area": area, "message": f"Found {len(places)} businesses on Google Maps in {area}"}


def split_places(state: LeadState, config: RunnableConfig) -> dict:
    """Skips businesses earlier searches already looked at, then keeps those with a phone and 200 reviews or fewer."""
    niche, job_id = state.get("niche", ""), _cfg(config, "job_id")
    places = state["places"]
    keys = [seen.place_key(p) for p in places]
    known = set() if (_cfg(config, "options") or {}).get("include_seen") else seen.known(keys)
    fresh = [p for p, k in zip(places, keys) if not (k and k in known)]
    candidates, dropped = svc.split_places(fresh, niche, state.get("city", ""), state.get("us_state", ""))
    for verdict, items in dropped.items():
        seen.mark(items, verdict, job_id, niche)

    no_site = sum(1 for c in candidates if not c["Website"])
    parts = [f"{len(places) - len(fresh)} seen in earlier searches"] if len(places) != len(fresh) else []
    parts += [f"{len(v)} {seen.VERDICT_LABELS[k]}" for k, v in dropped.items() if v]
    message = (f"{len(candidates)} new businesses to check, {no_site} of them with no website"
               + (f" (skipped: {', '.join(parts)})" if parts else ""))
    log.info("Split: %s", message)
    return {"candidates": candidates, "message": message}


def scrape_and_extract_email(state: LeadState, config: RunnableConfig) -> dict:
    """Reads each candidate's website (if it has one) to judge it and find emails.

    Kept: businesses with no website, and businesses whose site is outdated or down. Dropped: good sites, and
    sites that can't be judged (behind a bot check, or JavaScript-only when the browser couldn't render them).
    A lead without an email found on its site is kept with its phone only (Contact_Type "phone_only").
    There is no web search for emails here; a separate email finder can fill them in later.
    """
    out = []
    skipped: dict[str, list[dict]] = {}
    for biz in state["candidates"]:
        phone = (biz.get("Phone") or "").strip()
        if not phone:
            skipped.setdefault("no_phone", []).append(biz)
            continue
        site = (biz.get("Website") or "").strip()
        emails: list[str] = []
        if site:
            read = svc.read_site(site)
            if read.outcome in ("blocked", "unreadable"):
                log.info("Website %s (%s): %s, skipped", site, biz["Business_Name"], read.outcome)
                skipped.setdefault(f"site_{read.outcome}", []).append(biz)
                continue
            quality, issue = svc.assess_website(site, read)
            log.info("Website %s (%s): %s via %s, %d chars -> %s %s", site, biz["Business_Name"], read.outcome,
                     read.via, len(read.text), quality, issue)
            if quality == "good":
                skipped.setdefault("good_site", []).append(biz)
                continue
            status = "live" if read.outcome == "ok" else "down"
            emails = svc.pick_emails(read.emails_text)
            time.sleep(0.25)
        else:
            status, quality, issue = "none", "no_website", "no_website"

        best = next((e for e in emails[:4] if svc.has_mx(e.split("@")[1])), "")
        out.append({
            "Place_Key": biz.get("Place_Key"),
            "Date_Added": date.today().isoformat(),
            "Business_Name": biz["Business_Name"], "Category": biz["Category"],
            "City": biz["City"], "State": biz["State"], "Address": biz.get("Address") or "",
            "Email": best, "Email_MX": "valid" if best else "", "All_Emails": ", ".join(emails[:5]),
            "Contact_Type": "email+phone" if best else "phone_only",
            "Phone": phone,
            "Website": site, "Website_Status": status, "Website_Quality": quality, "Website_Issue": issue,
            "Rating": biz["Rating"], "Reviews": biz["Reviews"],
            "Source": "gmaps_scraper+site" if site else "gmaps_scraper",
            "Maps_URL": biz["Maps_URL"],
        })
    for verdict, items in skipped.items():
        seen.mark(items, verdict, _cfg(config, "job_id"), state.get("niche", ""))
    with_email = sum(1 for l in out if l["Email"])
    no_site = sum(1 for l in out if not l["Website"])
    parts = [f"{len(v)} {seen.VERDICT_LABELS.get(k, k)}" for k, v in skipped.items()]
    message = (f"{len(out)} kept after checking websites: {no_site} with no website, {len(out) - no_site} with an "
               f"outdated or broken site; {with_email} with an email" + (f" (dropped: {', '.join(parts)})" if parts else ""))
    log.info("Website step: %s", message)
    return {"scraped": out, "message": message}


def validate_phones(state: LeadState, config: RunnableConfig) -> dict:
    """Checks each phone against NANPA's number-assignment data (see nanpa.py).

    Drops invalid numbers (never assigned to a carrier, or not US) and toll-free, premium and pager numbers.
    Keeps mobile, landline, voip and unknown, with the type in Line_Type and VoIP flagged in Is_VoIP.
    """
    nanpa.ensure_fresh(((config or {}).get("configurable") or {}).get("on_wait"))
    out = []
    seen_e, seen_p, seen_b = set(), set(), set()
    dropped: dict[str, int] = {}
    bad: list[dict] = []
    for lead in state["scraped"]:
        lead = dict(lead)
        digits = svc.digits_of(lead.get("Phone"))
        if len(digits) < 10:
            continue
        ek = (lead.get("Email") or "").lower().strip()
        pk = svc.phone_key(digits)
        bk = svc.business_key(lead)
        if (ek and ek in seen_e) or (len(pk) == 10 and pk in seen_p) or (bk != "||" and bk in seen_b):
            continue
        if ek:
            seen_e.add(ek)
        if len(pk) == 10:
            seen_p.add(pk)
        seen_b.add(bk)

        check = nanpa.check_phone(digits)
        line_type = check["line_type"]
        if not check["valid"] or line_type in DROPPED_LINE_TYPES:
            reason = line_type if check["valid"] else "invalid"
            dropped[reason] = dropped.get(reason, 0) + 1
            bad.append(lead)
            continue

        lead["Phone_Valid"] = "yes"
        lead["Line_Type"] = line_type
        lead["Is_VoIP"] = "yes" if line_type == "voip" else "no"
        lead["Carrier"] = check["carrier"]
        out.append(lead)

    out.sort(key=lambda l: 0 if l.get("Website_Status") == "none" else 1)
    seen.mark(bad, "bad_phone", _cfg(config, "job_id"), state.get("niche", ""))
    log.info("Phone validation kept %d leads; dropped %s", len(out), dropped or "none")
    return {"phone_checked": out, "message": ""}


def ai_verify(state: LeadState, config: RunnableConfig) -> dict:
    use_ai = bool(svc.env("GEMINI_API_KEY"))
    out, rejected = [], []
    for lead in state["phone_checked"]:
        lead = dict(lead)
        domain = (lead.get("Email") or "").lower().partition("@")[2]
        if BAD_EMAIL_DOMAIN.search(domain):
            rejected.append(lead)
            continue
        verified, conf, reason = "yes", "", "rule_based"
        if use_ai:
            v = svc.gemini_verify(lead)
            time.sleep(0.3)
            if v:
                conf = v.get("confidence", "") if v.get("confidence") is not None else ""
                reason = str(v.get("reason") or "")[:120]
                if v.get("legit") is False and (v.get("confidence") is None or v["confidence"] >= 0.6):
                    rejected.append(lead)
                    continue
                verified = "no" if v.get("legit") is False else "yes"
            else:
                reason = "ai_unavailable_passed"
        lead.update(Verified=verified, Verify_Confidence=conf, Verify_Reason=reason)
        out.append(lead)
    seen.mark(rejected, "not_verified", _cfg(config, "job_id"), state.get("niche", ""))
    log.info("AI verification kept %d leads", len(out))
    return {"verified": out, "message": ""}


def dedupe_leads(state: LeadState, config: RunnableConfig) -> dict:
    """Drops leads whose email, phone or business is already saved, or repeats one earlier in this batch."""
    taken = leads_db.existing_keys(state["verified"])
    out, repeats = [], []
    for lead in state["verified"]:
        e, p, b = leads_db.keys_of(lead)
        keys = {k for k in (("email", e), ("phone", p), ("business", b)) if k[1]}
        if keys & taken:
            repeats.append(lead)
            continue
        taken |= keys
        out.append(lead)
    seen.mark(repeats, "already_saved", _cfg(config, "job_id"), state.get("niche", ""))
    log.info("Dedupe against saved leads kept %d new leads", len(out))
    return {"new_leads": out, "message": ""}


def save_leads(state: LeadState, config: RunnableConfig) -> dict:
    job_id = _cfg(config, "job_id")
    saved = leads_db.save(state["new_leads"], job_id)
    seen.mark(state["new_leads"], "lead", job_id, state.get("niche", ""))
    log.info("Saved %d leads to the database", saved)
    sent = distribute.distribute_safely()
    if sent:
        return {"message": "Saved and sent to the Google Sheet: " + ", ".join(f"{t} {n}" for t, n in sent.items())}
    if distribute.enabled():
        return {"message": "Saved to the database (not sent to the Google Sheet yet; it will be retried)"}
    return {}


def _continue_if(key: str, next_node: str):
    return lambda state: next_node if state.get(key) else END


def build_graph():
    g = StateGraph(LeadState)
    g.add_node("search_places", search_places)
    g.add_node("split_places", split_places)
    g.add_node("scrape_and_extract_email", scrape_and_extract_email)
    g.add_node("validate_phones", validate_phones)
    g.add_node("ai_verify", ai_verify)
    g.add_node("dedupe_leads", dedupe_leads)
    g.add_node("save_leads", save_leads)

    g.add_edge(START, "search_places")
    g.add_edge("search_places", "split_places")
    steps = [
        ("split_places", "candidates", "scrape_and_extract_email"),
        ("scrape_and_extract_email", "scraped", "validate_phones"),
        ("validate_phones", "phone_checked", "ai_verify"),
        ("ai_verify", "verified", "dedupe_leads"),
        ("dedupe_leads", "new_leads", "save_leads"),
    ]
    for node, key, next_node in steps:
        g.add_conditional_edges(node, _continue_if(key, next_node), [next_node, END])
    g.add_edge("save_leads", END)
    return g.compile()


def stream_lead_hunter(niche: str, city: str, us_state: str, on_wait=None, job_id: str | None = None,
                       options: dict | None = None, should_stop=None):
    """Yields (node_name, state_update) as each step of the graph finishes.

    on_wait(message) is called with progress notes, e.g. while the Google Maps search waits for its turn.
    job_id is recorded on the leads this search saves. options are the search options (see
    services.scraper_places), plus include_seen to re-check businesses earlier searches already looked at.
    should_stop() is checked while the search waits for its turn on a scraper (see services.SearchCancelled).
    """
    config = {"configurable": {"on_wait": on_wait, "job_id": job_id, "options": options or {},
                               "should_stop": should_stop}}
    for chunk in build_graph().stream({"niche": niche, "city": city, "us_state": us_state}, config,
                                      stream_mode="updates"):
        for node, update in chunk.items():
            yield node, update or {}


def run_lead_hunter(niche: str, city: str, us_state: str) -> list[dict]:
    final = build_graph().invoke({"niche": niche, "city": city, "us_state": us_state})
    return final.get("new_leads", [])


def count_leads() -> dict:
    data = leads_db.counts()
    return {"count": data["count"], "nowebsite": data["count"], "rows": data["rows"], "emails": data["emails"]}
