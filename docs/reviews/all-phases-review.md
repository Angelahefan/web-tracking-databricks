# All-phases consistency review + whole-pipeline review

Date: 2026-12-24. Scope: Phase 0-7 deliverables as one system.

## Consistency checks
- Table names identical across architecture, setup SQL, Python modules,
  Spark tasks and bundle: bronze.ga4_events_raw, silver.ga4_events,
  silver.ga4_sessions, gold.agg_daily_web_traffic, gold.agg_funnel_daily,
  gold.agg_traffic_source_daily, ops.web_site_config,
  ops.web_pipeline_runs. Match.
- Task order ingest -> silver_events -> silver_sessions -> dq -> gold
  identical in bundle YAML, pipeline.py and architecture. Match.
- Landing path identical in extract script, config.landing_path,
  Spark ingest task and architecture. Match.
- site_id appears as a literal only in seed config, setup SQL seed and
  Job parameter default; transformation logic is site-generic and the
  sandbox run proves a second site. Match (multi-site requirement).
- Date conventions consistent: event metrics event_date, session
  metrics session-start date, in Python Gold, Spark Gold and README.
- Conversion, funnel strict-order, unknown attribution, duplicate
  reporting, consent-empty handling: same definitions in code, tests,
  README and phase MDs.

## Whole-pipeline sandbox evidence
Command: `python3 scripts/run_sandbox_e2e.py` on synthetic GA4-shaped
JSONL-equivalent data, 2 sites x 3 days (2021-01-25..27).
- google_merchandise_store: Bronze 23, Silver events 23, sessions 5,
  DQ pass, empty pseudo ID 1, suspected duplicates 1 (rate 0.043).
- fake_second_portal: Bronze 8, Silver 8, sessions 2, DQ pass.
- Gold totals: traffic 5 rows, funnel 5, traffic source 7.
- 2021-01-25 google: sessions 2, converted 1, conversion 0.5,
  revenue $50. Funnel purchase sessions 1.
- Equal-timestamp view/cart session excluded from cart step (strict
  ordering verified). Midnight-spanning session attributed to
  2021-01-26, converted, revenue $25 counted in event-date traffic
  on 2021-01-27.
- Idempotent rerun of latest 1 day (2021-01-27): business rows
  identical across Bronze/Silver/Sessions/all Gold.
- Unit tests: 9 tests pass via `python3 -m unittest discover -s tests`.
  pytest and ruff are not installed in this sandbox; tests are
  unittest-style so pytest will collect them, and CI installs both.

## Deviations / unverified
1. Phase 0 real BigQuery extract not run (needs Angela's Google
   account); script + runbook only.
2. Spark Silver/Gold tasks DELETE+INSERT slices instead of a single
   atomic Delta overwrite; Bronze uses replaceWhere. Convert after
   verifying replaceWhere on serverless.
3. Spark SQL functions and bundle deploy not runtime-verified.
4. Setup SQL schema for nested GA4 structs is a best-effort subset;
   Phase 0 schema inspection may require column additions.
5. STAR interview entry not added (waits for Databricks e2e evidence).
