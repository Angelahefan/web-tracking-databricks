"""Phase 0: extract one day of GA4 sample events from BigQuery to JSONL.

Cost gate: this script never enables billing and never uploads unless
--upload is passed explicitly. It refuses to run without a project id,
records the source row count first, streams every result page, and
fails if the exported line count differs from the source count.

Requires Angela's own Google account / BigQuery Sandbox project.
Not verified against BigQuery in the sandbox; only the JSONL writing
and validation helpers are unit-tested with synthetic data.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REQUIRED_PARAM_KEYS = {
    "ga_session_id",
    "ga_session_number",
    "session_engaged",
    "source",
    "medium",
    "page_location",
}


def validate_event(event: dict) -> list[str]:
    """Check one exported event preserves nesting and precision."""
    problems = []
    if not isinstance(event.get("event_params"), list):
        problems.append("event_params is not a list (nesting lost)")
    if not isinstance(event.get("items"), list):
        problems.append("items is not a list (nesting lost)")
    if not isinstance(event.get("user_properties"), list):
        problems.append("user_properties is not a list (nesting lost)")
    ts = event.get("event_timestamp")
    if not isinstance(ts, int):
        problems.append("event_timestamp is not an int (microsecond precision lost)")
    return problems


def to_plain(value):
    """Recursively convert BigQuery Row/struct values to plain types."""
    if isinstance(value, dict):
        return {k: to_plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_plain(v) for v in value]
    if hasattr(value, "items"):
        return {k: to_plain(v) for k, v in value.items()}
    return value


def write_jsonl(events, out_path: Path) -> int:
    """Write events as JSONL, validating nesting. Returns line count."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with out_path.open("w", encoding="utf-8") as fh:
        for event in events:
            problems = validate_event(event)
            if problems:
                raise ValueError(f"event {count}: {'; '.join(problems)}")
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            count += 1
    return count


def landing_key(site_id: str, event_date: str) -> str:
    """S3 landing key for one site/date, per architecture."""
    return f"asx_dev/web-tracking/landing/site_id={site_id}/event_date={event_date}/events.jsonl"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="BigQuery Sandbox project id")
    parser.add_argument("--dataset", default="bigquery-public-data.ga4_obfuscated_sample_ecommerce")
    parser.add_argument("--site-id", default="google_merchandise_store")
    parser.add_argument("--event-date", default="2021-01-25", help="YYYY-MM-DD")
    parser.add_argument("--out-dir", default="landing")
    parser.add_argument("--upload", action="store_true", help="upload to S3 after verification")
    parser.add_argument("--bucket", default="databricks-stock-stream")
    args = parser.parse_args(argv)

    try:
        from google.cloud import bigquery
    except ImportError:
        print("google-cloud-bigquery is not installed; install it first.", file=sys.stderr)
        return 2

    table = f"{args.dataset}.events_{args.event_date.replace('-', '')}"
    client = bigquery.Client(project=args.project)

    # Record schema, row count and estimated bytes before exporting.
    meta = client.get_table(table)
    print(f"source table: {table}")
    print(f"source rows: {meta.num_rows}")
    print(f"schema fields: {[f.name for f in meta.schema]}")

    query = f"SELECT * FROM `{table}`"
    dry = client.query(query, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    print(f"estimated bytes processed: {dry.total_bytes_processed}")

    # Stream every page of the result; never trust displayed rows only.
    job = client.query(query)
    rows = (to_plain(dict(row)) for row in job.result(page_size=1000))
    out_path = Path(args.out_dir) / landing_key(args.site_id, args.event_date)
    written = write_jsonl(rows, out_path)
    print(f"exported lines: {written} -> {out_path}")
    if written != meta.num_rows:
        print("STOP: exported line count != source row count; do not upload.", file=sys.stderr)
        return 1

    if args.upload:
        import boto3

        key = landing_key(args.site_id, args.event_date)
        boto3.client("s3", region_name="ap-southeast-2").upload_file(str(out_path), args.bucket, key)
        print(f"uploaded s3://{args.bucket}/{key}")
        print("Next: check AWS Cost Explorer (S3) and run the Databricks read test via el_asx_dev.")
    else:
        print("Not uploaded (pass --upload after Angela approves).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
