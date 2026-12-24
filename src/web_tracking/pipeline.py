"""Local/sandbox orchestration mirroring the Databricks Job task order:
ingest -> silver_events -> silver_sessions -> dq -> gold."""

from __future__ import annotations

import uuid
from datetime import date, timedelta

from .bronze import ingest_events
from .config import SiteConfig, landing_path
from .dq import run_dq
from .gold import build_gold
from .silver_events import build_silver_events
from .silver_sessions import rebuild_sessions

OPS_TABLE = "ops.web_pipeline_runs"


def date_range(start: str, end: str) -> list[str]:
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def run_pipeline(store, site: SiteConfig, landing: dict[str, list[dict]],
                 start_date: str, end_date: str, landing_base: str = "landing") -> dict:
    """landing maps event_date -> raw GA4 events for this site."""
    run_id = uuid.uuid4().hex[:12]
    result = {"run_id": run_id, "site_id": site.site_id, "stages": {}}
    for day in date_range(start_date, end_date):
        events = landing.get(day, [])
        n = ingest_events(store, site.site_id, day, events, landing_path(landing_base, site.site_id, day))
        result["stages"][f"ingest:{day}"] = n
        store.append(OPS_TABLE, [{"run_id": run_id, "site_id": site.site_id, "event_date": day,
                                  "stage": "ingest", "status": "OK", "row_count": n,
                                  "details": f"landing lines={len(events)}"}])
        result["stages"][f"silver_events:{day}"] = build_silver_events(store, site.site_id, day)
    result["stages"]["silver_sessions"] = rebuild_sessions(store, site.site_id, site.timezone)
    dq = run_dq(store, site.site_id)
    result["dq"] = dq
    store.append(OPS_TABLE, [{"run_id": run_id, "site_id": site.site_id, "event_date": end_date,
                              "stage": "dq", "status": "PASS" if dq["passed"] else "FAIL",
                              "row_count": dq["silver_rows"], "details": str(dq)}])
    if not dq["passed"]:
        raise ValueError(f"DQ gate failed for {site.site_id}: {dq['failures']}")
    result["stages"]["gold"] = build_gold(store, site.site_id)
    return result
