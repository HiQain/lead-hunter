import logging
import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException  # noqa: E402
from fastapi.responses import FileResponse  # noqa: E402
from pydantic import BaseModel, ConfigDict, Field  # noqa: E402

from lead_hunter import areas, count_leads, jobs, leads, run_lead_hunter, seen  # noqa: E402
from lead_hunter import services as svc  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
INDEX_HTML = Path(__file__).parent / "static" / "index.html"


def require_token(token: str = "", x_webhook_token: str = Header(default="")):
    expected = os.environ.get("WEBHOOK_TOKEN", "")
    if expected and not secrets.compare_digest(expected, token or x_webhook_token):
        raise HTTPException(status_code=401, detail="invalid token")


class RunRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    niche: str = Field(min_length=1, max_length=80)
    city: str = Field(min_length=1, max_length=80)
    state: str = Field(min_length=2, max_length=40)
    # Search options; leave out for the defaults (next new area of the city, depth/radius/zoom from .env)
    area: int | None = Field(default=None, ge=0, le=500)
    depth: int | None = Field(default=None, ge=1, le=10)  # also capped by SCRAPER_MAX_PAGES
    radius_km: float | None = Field(default=None, ge=1, le=30)
    zoom: int | None = Field(default=None, ge=12, le=17)
    include_seen: bool = False


@asynccontextmanager
async def lifespan(_: FastAPI):
    jobs.start()  # creates the MySQL tables if needed and resumes queued searches
    yield


app = FastAPI(title="Lead Hunter", lifespan=lifespan)
api = APIRouter(dependencies=[Depends(require_token)])


@app.get("/", include_in_schema=False)
def index():
    # no-cache: browsers check for a newer page on every load, so an app update shows up straight away
    return FileResponse(INDEX_HTML, headers={"Cache-Control": "no-cache"})


@api.get("/api/check")
def check():
    return {"ok": True}


@api.get("/api/count")
def api_count():
    data = count_leads()
    return {"count": data["count"], "rows": data["rows"]}


@api.get("/api/leads")
def api_leads():
    """Every saved lead, newest first, for the site's "Download all leads" button."""
    return leads.all_leads()


@api.post("/api/runs")
def create_run(body: RunRequest):
    max_pages = svc.pacing()["max_pages"]
    if body.depth and body.depth > max_pages:
        raise HTTPException(status_code=422, detail=f"result pages can be at most {max_pages} per search")
    options = body.model_dump(include={"area", "depth", "radius_km", "zoom"}, exclude_none=True)
    if body.include_seen:
        options["include_seen"] = True
    return jobs.submit(body.niche, body.city, body.state, options)


class ListRow(BaseModel):
    niche: str = Field(default="", max_length=200)
    city: str = Field(default="", max_length=200)
    state: str = Field(default="", max_length=60)


class ListRequest(BaseModel):
    rows: list[ListRow] = Field(min_length=1, max_length=1000)
    dry_run: bool = False  # only check the rows; queue nothing


@api.post("/api/runs/list")
def create_runs_from_list(body: ListRequest):
    """Queues many searches at once (from an uploaded or pasted list), skipping rows that can't or needn't run."""
    result = jobs.submit_list([r.model_dump() for r in body.rows], dry_run=body.dry_run)
    cfg, scrapers = svc.pacing(), max(1, len(svc._scraper_urls()))
    per_day = max(1, cfg["daily_pages"] * scrapers // svc.search_defaults()["depth"])
    return {**result, "searches_per_day": per_day}


@api.get("/api/search-options")
def search_options():
    """Defaults for the site's search options, and how many businesses the app remembers."""
    return {**svc.search_defaults(), "seen_businesses": seen.count(), "budget": svc.usage_status()}


@api.get("/api/areas")
def city_areas(niche: str = "", city: str = "", state: str = ""):
    """The search areas of a city, which were already searched for this business type, and the next new one."""
    return areas.plan(niche, city, state)


@api.get("/api/runs")
def list_runs():
    return jobs.list_jobs()


@api.post("/api/runs/{job_id}/cancel")
def cancel_run(job_id: str):
    """Removes a search from the queue (a running one stops before reaching Google if it is still waiting)."""
    job = jobs.cancel(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="search not found")
    return job


@api.delete("/api/runs/{job_id}")
def delete_run(job_id: str):
    """Deletes a finished search from the history; its leads stay saved."""
    if not jobs.delete(job_id):
        if jobs.get(job_id):
            raise HTTPException(status_code=409, detail="this search is still in the queue; remove it from the queue first")
        raise HTTPException(status_code=404, detail="search not found")
    return {"ok": True}


@api.get("/api/runs/{job_id}")
def get_run(job_id: str):
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="search not found")
    return job


@api.get("/webhook/lead-hunter-run")
def lead_hunter_run(niche: str = "", city: str = "", state: str = ""):
    return run_lead_hunter(niche, city, state)


@api.get("/webhook/lead-hunter-count")
def lead_hunter_count():
    return count_leads()


app.include_router(api)
