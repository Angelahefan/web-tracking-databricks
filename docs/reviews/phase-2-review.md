# Phase 2 review

Generated: `config.py` (SiteConfig, landing path), `store.py`
(replace-slice semantics), `bronze.py` (JSONL ingest).

Checked:
- Idempotent by site_id + event_date; rerun replaces, never appends.
  Smoke-tested: two ingests of same slice -> count stays 1.
- Nested event kept as landed; site_id/event_date/_ingested_at/
  _source_file added. Match.
- No site hard-coded in logic; seed config only. Match.

Not verified: Delta replaceWhere on serverless (Spark task uses it
with partition-filter overwrite fallback noted), S3 read via UC.
