# Phase 0 — BigQuery extract spike (cost gate)

Goal: prove a free, nesting-preserving extract of 2021-01-25 GA4 sample events, landed in S3. Landing delivery thereafter is automatic via GitHub Actions (architecture section 3); Sandbox manual export is proof only.

## Steps
1. Angela creates/opens a BigQuery Sandbox project (no billing, no credit card).
2. Inspect schema of `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_20210125`.
3. Record source row count and estimated bytes processed.
4. Verify field names: `ecommerce.purchase_revenue_in_usd`, event_params keys `ga_session_id`, `ga_session_number`, `session_engaged`, `source`, `medium`, `page_location`.
5. Export one day as JSONL (one JSON object per event, nested event_params/user_properties/items preserved). No CSV.
6. Compare exported line count to source row count. Check every page if paginated API is used.
7. Upload to `s3://databricks-stock-stream/asx_dev/web-tracking/landing/site_id=google_merchandise_store/event_date=2021-01-25/events.jsonl`.
8. Angela runs a serverless read test in Databricks through external location `el_asx_dev`.
9. Check AWS Cost Explorer (S3) after upload.

## Stop rules
- Any step needs billing/payment: stop, report exact cost, wait for Angela's approval.
- Export loses nesting or rows: stop, do not proceed to Phase 1.

## Acceptance
- Line count = source row count for 2021-01-25.
- Nested fields parse back in Databricks.
- Verify microsecond timestamp precision, numeric values (including int_value and purchase revenue), nulls versus empty arrays, and nested array integrity.
- Record actual S3 usage and available AWS credits; no guarantee of $0.

Note: site config table lives in Databricks and does not exist yet;
Phase 0 uses the agreed site_id/path manually, Phase 1 seeds the
config row to match.

## Then
Backfill 2021-01-26 and 2021-01-27 via workflow_dispatch
(automatic extract), not manual upload. Schedule stays gated off
until a live GA4 source exists.
