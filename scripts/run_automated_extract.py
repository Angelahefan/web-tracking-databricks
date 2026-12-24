"""GitHub Actions entrypoint: automated BigQuery -> S3 landing extract.

Modes:
  scheduled  yesterday + late re-run day per enabled site (live source)
  backfill   explicit --site-id/--event-date/--end-date (historical sample)

Auth is provided by the workflow (GCP workload identity / AWS OIDC
role via GitHub secrets). This script contains no credentials and
never enables billing.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from web_tracking.automated_extract import load_sites, plan_backfill, plan_scheduled, run_plans  # noqa: E402


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=["scheduled", "backfill"], required=True)
    p.add_argument("--config", default="config/sites.json")
    p.add_argument("--project", default=os.environ.get("GCP_PROJECT_ID", ""))
    p.add_argument("--site-id", default="")
    p.add_argument("--event-date", default="")
    p.add_argument("--end-date", default="")
    p.add_argument("--bucket", default="databricks-stock-stream")
    p.add_argument("--dry-run", action="store_true", help="print plan only, no cloud calls")
    args = p.parse_args(argv)

    sites = load_sites(args.config)
    if args.mode == "scheduled":
        plans = plan_scheduled(sites, datetime.now(timezone.utc))
    else:
        if not args.event_date:
            print("backfill mode requires --event-date", file=sys.stderr)
            return 2
        plans = plan_backfill(sites, args.site_id or None,
                              args.event_date, args.end_date or args.event_date)
    for plan in plans:
        print(f"plan: {plan.site.site_id} {plan.event_date} {plan.table} -> s3://{args.bucket}/{plan.key}")
    if args.dry_run:
        print("dry-run: no cloud calls made")
        return 0
    if not args.project:
        print("STOP: GCP_PROJECT_ID not set (GitHub variable); not extracting.", file=sys.stderr)
        return 2

    from google.cloud import bigquery
    import boto3

    bq = bigquery.Client(project=args.project)
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "ap-southeast-2"))
    results = run_plans(plans, bq, s3, args.bucket)
    for r in results:
        print(json.dumps(r))
    # Machine-readable summary for the Databricks trigger step.
    summary = {"sites": sorted({r["site_id"] for r in results}),
               "event_date": min(r["event_date"] for r in results),
               "end_date": max(r["event_date"] for r in results)}
    Path("extract-summary.json").write_text(json.dumps(summary), encoding="utf-8")
    print(f"summary: {json.dumps(summary)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
