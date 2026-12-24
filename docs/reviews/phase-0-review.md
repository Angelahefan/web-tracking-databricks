# Phase 0 review

Generated: `scripts/extract_bigquery.py`, `docs/phase-0-runbook.md`.

Checked against architecture section 3 and phase-0 MD:
- One day first (2021-01-25), JSONL only, no CSV. Match.
- Source row count recorded before export; exported lines compared;
  mismatch stops before upload. Match.
- Dry-run bytes estimate printed. Match.
- Landing key matches architecture exactly. Match.
- Upload is opt-in (`--upload`); no billing is enabled by the script.
- Nesting validation: event_params/items/user_properties must be lists,
  event_timestamp must stay int microseconds.

Fixed during review:
- BigQuery nested Row values would not JSON-serialise; added recursive
  `to_plain()` conversion before writing.

Not verified (needs Angela): real BigQuery Sandbox export, sandbox
export limits, S3 upload, Databricks read via `el_asx_dev`, S3 cost.

## Update 2026-12-24 22:41 — automatic landing delivery
Angela: 改成自动. Added `src/web_tracking/automated_extract.py`,
`scripts/run_automated_extract.py`, `config/sites.json`,
`.github/workflows/extract-daily.yml`. Sandbox console proof done by
Angela (41,718 rows, user_id 0). Sandbox cannot run unattended API
extract (no service accounts) — documented; real GCP project +
billing decision remain Angela's. Mock tests cover backfill plan,
scheduled date logic, idempotent overwrite, mismatch/nesting failure
before upload, multi-site. No real cloud call made.
