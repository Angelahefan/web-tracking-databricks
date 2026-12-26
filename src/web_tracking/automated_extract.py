"""Automated BigQuery -> S3 landing extract (GitHub Actions).

One JSONL file per enabled site per day, uploaded to the same S3 key
on re-run (idempotent overwrite). Row-count mismatch fails visibly
before upload. Clients are injected so sandbox tests mock BigQuery
and S3; no real cloud call happens in tests.

Credential boundary: this module reads no secrets. The workflow
authenticates via GitHub secrets / OIDC (GCP workload identity, AWS
role) before invoking the runner script. BigQuery Sandbox cannot
provide service-account credentials for unattended API runs, so the
scheduled path needs a real GCP project (billing decision is
Angela's; Sandbox manual export remains the Phase 0 proof only).
"""

from __future__ import annotations

import hashlib
import io
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .config import SiteConfig

BUCKET = "databricks-stock-stream"


def load_sites(config_path: str | Path) -> list[SiteConfig]:
    """Load enabled sites from config/sites.json (mirrors ops.web_site_config)."""
    data = json.loads(Path(config_path).read_text(encoding="utf-8"))
    sites = []
    for row in data["sites"]:
        if not row.get("enabled", True):
            continue
        sites.append(SiteConfig(
            site_id=row["site_id"], display_name=row["display_name"],
            source_type=row["source_type"], source_dataset=row["source_dataset"],
            timezone=row["timezone"], currency=row.get("currency", "USD"),
            ga4_property_id=row.get("ga4_property_id"), enabled=True))
    if not sites:
        raise ValueError("no enabled sites in config")
    return sites


def landing_key(site_id: str, event_date: str) -> str:
    return f"asx_dev/web-tracking/landing/site_id={site_id}/event_date={event_date}/events.jsonl"


@dataclass(frozen=True)
class ExtractPlan:
    site: SiteConfig
    event_date: str  # YYYY-MM-DD

    @property
    def table(self) -> str:
        return f"{self.site.source_dataset}.events_{self.event_date.replace('-', '')}"

    @property
    def key(self) -> str:
        return landing_key(self.site.site_id, self.event_date)


def plan_scheduled(sites: list[SiteConfig], now_utc: datetime) -> list[ExtractPlan]:
    """Live-source daily plan: yesterday in site timezone, plus the day
    before it (late-data re-run of the most recent 1 day already loaded).
    Both dates overwrite their S3 keys idempotently."""
    plans = []
    for site in sites:
        today_site = now_utc.astimezone(ZoneInfo(site.timezone)).date()
        for offset in (2, 1):  # oldest first: late re-run, then new day
            plans.append(ExtractPlan(site, (today_site - timedelta(days=offset)).isoformat()))
    return plans


def plan_backfill(sites: list[SiteConfig], site_id: str | None,
                  start: str, end: str) -> list[ExtractPlan]:
    """Explicit date range (historical sample backfill 2021-01-25..27)."""
    chosen = [s for s in sites if site_id in (None, "", "all") or s.site_id == site_id]
    if not chosen:
        raise ValueError(f"site_id {site_id!r} not enabled in config")
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    if d1 < d0:
        raise ValueError("end_date before event_date")
    plans = []
    d = d0
    while d <= d1:
        plans.extend(ExtractPlan(s, d.isoformat()) for s in chosen)
        d += timedelta(days=1)
    return plans


def _validate_event(event: dict) -> list[str]:
    problems = []
    for field in ("event_params", "items", "user_properties"):
        if not isinstance(event.get(field), list):
            problems.append(f"{field} is not a list (nesting lost)")
    if not isinstance(event.get("event_timestamp"), int):
        problems.append("event_timestamp is not an int (microsecond precision lost)")
    return problems


def _to_plain(value):
    if isinstance(value, dict):
        return {k: _to_plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_plain(v) for v in value]
    if hasattr(value, "items"):
        return {k: _to_plain(v) for k, v in value.items()}
    return value


def extract_one(plan: ExtractPlan, bq_client, s3_client, bucket: str = BUCKET) -> dict:
    """Extract one site/date and upload JSONL to S3. Fails before upload
    on row-count mismatch or nesting loss. Re-run overwrites same key."""
    meta = bq_client.get_table(plan.table)
    expected = meta.num_rows
    job = bq_client.query(f"SELECT * FROM `{plan.table}`")
    buf = io.BytesIO()
    written = 0
    for row in job.result(page_size=1000):
        event = _to_plain(dict(row))
        problems = _validate_event(event)
        if problems:
            raise ValueError(f"{plan.site.site_id} {plan.event_date} event {written}: {'; '.join(problems)}")
        buf.write((json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8"))
        written += 1
    if written != expected:
        raise RuntimeError(
            f"STOP {plan.site.site_id} {plan.event_date}: exported {written} != source {expected}; not uploaded")
    body = buf.getvalue()
    s3_client.put_object(Bucket=bucket, Key=plan.key, Body=body,
                         ContentType="application/x-ndjson")
    return {"site_id": plan.site.site_id, "event_date": plan.event_date,
            "rows": written, "bytes": len(body),
            "sha256": hashlib.sha256(body).hexdigest(),
            "s3_uri": f"s3://{bucket}/{plan.key}"}


def run_plans(plans: list[ExtractPlan], bq_client, s3_client, bucket: str = BUCKET) -> list[dict]:
    """Run all plans; any failure raises (workflow fails visibly)."""
    return [extract_one(p, bq_client, s3_client, bucket) for p in plans]
