# Phase 6 review

Generated: `dq.py`, `pipeline.py` (local orchestration in Job task
order), Spark tasks under `src/web_tracking/tasks/`.

Checked:
- DQ hard failures: bronze/silver mismatch, null event_name, negative
  duration, sessions > events. Duplicates, empty IDs, repeated/missing
  transaction IDs reported only. Match.
- Pipeline records ingest + DQ rows in ops.web_pipeline_runs; DQ
  failure raises before Gold. Match.
- Spark tasks mirror pure-Python logic; parameters site_id/event_date/
  end_date; no schedule in bundle.

Fixed during review:
- Gold funnel SQL was a first-step scaffold; rewritten as chained
  strictly-increasing step timestamps (t1<t2<t3<t4) matching Python.

Caveats (Databricks run must verify):
- Silver/Gold Spark tasks DELETE then INSERT a slice; that is not a
  single atomic Delta overwrite. Bronze uses replaceWhere. If strict
  atomicity is required, convert Silver/Gold to replaceWhere writes
  after verifying serverless support.
- Spark SQL functions (min_if, max_if, sum_if, count_if,
  timestamp_micros, element_at) need runtime verification.
- Bundle deploy and end-to-end Databricks run not done (Angela approval).

## Update 2026-12-24 22:41 — automatic trigger
GitHub Actions extract-daily now lands files and triggers
web_tracking_daily per site via Jobs API after upload. Daily cron 04:19 Australia/Sydney (`19 4 * * *`, native timezone)
exists but gated by WEB_TRACKING_SCHEDULE_ENABLED (off for 2021
sample, on for live GA4). Dispatch backfill 2021-01-25..27 with
optional trigger. Trigger step fails visibly if Databricks
secrets/variable missing. Not yet run in GitHub (repo not pushed).
