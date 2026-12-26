# Phase 2 — Bronze ingest

Goal: landing JSONL -> `bronze.ga4_events_raw`, idempotent by site_id + event_date.

## Steps
1. Job task `ingest` with parameters site_id, event_date (or range).
2. Read `asx_dev/web-tracking/landing/site_id=<site>/event_date=<date>/events.jsonl` via external location.
3. Add site_id, event_date, _ingested_at, _source_file. Keep nested structs/arrays nested.
4. Reload rule: atomically replace the selected site/date slice in Delta (e.g. replaceWhere — verify serverless support in this phase; fallback is a single overwrite with partition filter); no separate DELETE followed by INSERT. Re-run = same business rows.
5. Reconciliation: landing line count vs Bronze row count per site/date, written to ops.web_pipeline_runs.
6. Unit tests: reload idempotency logic, path construction from site config.

## Acceptance
- 2021-01-25..27 loaded, counts match landing.
- Re-running one date changes nothing (same count, no duplicates added).
