# Phase 1 review

Generated: `databricks.yml`, `resources/web_tracking.jobs.yml`,
`setup/setup_unity_catalog.sql`, `pyproject.toml`, CI workflow.

Checked:
- Job task order ingest -> silver_events -> silver_sessions -> dq -> gold,
  parameters site_id/event_date/end_date, schedule commented out. Match.
- Serverless environment per task, no cluster config. Match.
- Setup SQL creates config + seed, bronze/silver/gold/ops tables in
  existing asx_dev schemas; all CREATE IF NOT EXISTS, config MERGE
  idempotent. Match.
- CI runs ruff + pytest only; bundle deploy stays manual with approval.

Fixed during review:
- `workspace_host` variable was nested under targets; moved to
  top-level bundle variables.

Not verified (needs Angela): bundle validate/deploy in her workspace,
setup SQL execution, Free Edition serverless environment version.
