# Phase 1 — Repo, bundle skeleton, Unity Catalog setup

Goal: empty but deployable project skeleton. No transformation logic yet.

## Steps
1. Create GitHub repo `web-tracking-databricks` (Angela confirms name).
2. Repo layout: `databricks.yml`, `resources/web_tracking.jobs.yml`, `src/web_tracking/`, `setup/`, `tests/`, `docs/architecture.md` (confirmed MD copied in).
3. Bundle target: AWS-side Databricks Free Edition workspace (ASX one), serverless only.
4. Setup SQL: create tables in existing `asx_dev` catalog/schemas:
   - `ops.web_site_config` + seed row google_merchandise_store
   - `bronze.ga4_events_raw`
   - `silver.ga4_events`, `silver.ga4_sessions`
   - `gold.agg_daily_web_traffic`, `gold.agg_funnel_daily`, `gold.agg_traffic_source_daily`
   - `ops.web_pipeline_runs`
5. CI: pytest + ruff on push; bundle deploy only with Angela's approval.
6. Local tests skeleton passes.

## Acceptance
- Bundle validates and deploys an empty/disabled job.
- Setup SQL runs once, re-run is idempotent.
- No Azure resources touched.
