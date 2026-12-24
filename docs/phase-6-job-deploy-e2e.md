# Phase 6 — Job wiring, deploy, end-to-end run

Goal: one Job runs the whole pipeline on 2021-01-25..27, DQ gates green.

## Steps
1. Job `web_tracking_daily`: ingest -> silver_events -> silver_sessions -> dq -> gold.
2. DQ task gates Bronze/Silver (counts, nulls, duplicate rate, empty-ID count, session sanity). DQ failure stops before Gold.
3. Parameters: site_id (or all enabled sites), event_date or range. Job has no own schedule: GitHub Actions extract-daily lands files automatically and triggers the Job per site; daily cron 04:19 Australia/Sydney gated off for historical sample, dispatch backfill for 2021-01-25..27. GitHub scheduled runs can be delayed or dropped (Angela saw this with Salesforce dbt-daily); the extract is idempotent (same S3 key overwrite) and every scheduled run re-runs the most recent 1 day for late data, so a delayed/dropped run self-heals on the next run or a manual dispatch.
4. Late-data rule exercised: re-run most recent 1 day, confirm idempotent overwrite and rebuilt sessions/Gold.
5. Bundle deploy with Angela's approval. Manual runs via Git folder Pull + new session.
6. End-to-end run on 3 days; record results in ops.web_pipeline_runs.

## Acceptance
- Full run green, DQ results recorded.
- Re-run of latest day produces identical business rows/counts in Bronze, Silver Events, Silver Sessions and all Gold tables (ignore ingestion/run timestamps).
- Confirm all affected site/date and site-window writes replace rather than append; Gold task validates before publishing.
- Schedule gated off for sample (no daily failures on non-existent tables), nothing always-on, Azure untouched.
- Automatic extract verified by mock tests; real Actions run needs Angela's GitHub secrets.
