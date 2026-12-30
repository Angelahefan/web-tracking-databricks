# Web Tracking Pipeline (Databricks)

Multi-site GA4 web-event modelling pipeline: daily GA4 BigQuery export
events -> S3 landing JSONL -> Bronze -> Silver events -> Silver
sessions -> DQ gate -> Gold (daily traffic, ordered funnel, traffic
source). Databricks Jobs orchestration, Asset Bundle deployment,
serverless compute, AWS-side Databricks Free Edition workspace.
No Azure. Landing delivery is automatic via GitHub Actions
(BigQuery API -> JSONL -> S3 -> trigger Databricks Job); the daily
schedule is gated off while the source is the historical sample.

Architecture: [docs/architecture.md](docs/architecture.md).
Phase plan and reviews: `docs/phase-*.md`, `docs/reviews/`.

## Multi-site

No site is hard-coded. Sites live in `asx_dev.ops.web_site_config`
(site_id, source dataset, timezone, currency, enabled). Landing is
`asx_dev/web-tracking/landing/site_id=<site>/event_date=<date>/events.jsonl`
in the existing `databricks-stock-stream` bucket. Adding a portal is
a config row plus its landing prefix. Google Merchandise Store GA4
public sample (2021-01-25..27) is the first site.

## Metric definitions

- Event metrics (users, pageviews, purchases, revenue) use
  `event_date`; session metrics (sessions, converted sessions,
  conversion rate, funnel, traffic source) use session-start date in
  the site timezone.
- Conversion rate = converted sessions / sessions (NULL when zero
  sessions). A converted session has at least one purchase event.
- Funnel steps must occur in strictly increasing `event_timestamp`
  order; equal timestamps do not establish order.
- Session source/medium come from `session_start` event_params;
  missing values are `unknown`. First-touch traffic_source is not
  used as session attribution. Attribution is simplified and will not
  match the GA4 interface.
- Revenue is `ecommerce.purchase_revenue_in_usd` summed on purchase
  events, USD as landed, no FX conversion. Repeated/missing
  transaction IDs are reported in DQ, not silently deduplicated.

## Data masking

Masking is applied at Bronze ingest, so `bronze.ga4_events_raw`
never stores the original identifiers, and Silver/sessions/Gold
inherit the masked values:

- `user_pseudo_id` / `user_id`: salted SHA-256
  (`sha2(concat(salt, ':', id), 256)`), empty IDs stay NULL.
  Sessionisation and distinct-user counts are unchanged. This is
  pseudonymisation, not anonymisation.
- `page_location`: `utm_source`/`utm_medium`/`utm_campaign` are
  extracted into Bronze/Silver columns first, then the query string
  and fragment are stripped at ingest.
- `geo`: region/city nulled at ingest; Silver keeps country only.
- Salt: `WEB_TRACKING_MASK_SALT` env/secret; the code default is a
  dev-only salt for this public sample. Rotating the salt changes
  every hash and requires re-ingesting from landing/source —
  Bronze is not an exact source copy and cannot be re-masked. The
  S3 landing files still hold the original values and must stay
  access-restricted.

- Registry: `ops.data_classification` (seeded by
  `setup/setup_unity_catalog.sql`) records each classified field,
  its sensitivity and masking method. It is a governance registry
  only; enforcement stays in the masking code, and a unit test keeps
  the registry rows in sync with `masking.py`.

## Honest limitations

- Public historical sample only; not a live GA4 connection. Numbers
  cannot be reconciled to the GA4 Demo Account UI (different data).
- `user_id` is empty in the sample, so cross-device identity
  stitching cannot be demonstrated; users are `user_pseudo_id`
  (device/browser) level only.
- Consent-denied events with empty `user_pseudo_id` are counted in
  DQ and excluded from sessions. Lost events (ad blockers) cannot be
  quantified from this data.
- Sessions crossing the first/last loaded day may be incomplete.
- Item-level table is v2; items stay nested in Bronze in v1.

## Automatic landing delivery

`.github/workflows/extract-daily.yml` + `scripts/run_automated_extract.py`:
for each enabled site in `config/sites.json`, query BigQuery via API,
export one JSONL per site/day to
`s3://databricks-stock-stream/asx_dev/web-tracking/landing/site_id=<site>/event_date=<date>/events.jsonl`
(idempotent overwrite, row-count mismatch fails before upload), then
trigger Databricks Job `web_tracking_daily` per site.

- Backfill (historical sample): workflow_dispatch with
  site_id/event_date/end_date, e.g. 2021-01-25..27.
- Schedule: 04:19 Australia/Sydney nightly (cron `19 4 * * *`,
  native timezone field), gated by repository variable
  `WEB_TRACKING_SCHEDULE_ENABLED=true`. Keep it off for the 2021
  sample; turn it on only with a live GA4 export. Scheduled mode
  extracts yesterday (site timezone) plus the previous day as the
  late-data re-run. GitHub scheduled runs can be delayed or dropped (Angela saw this with Salesforce dbt-daily); the extract is idempotent (same S3 key overwrite) and every scheduled run re-runs the most recent 1 day for late data, so a delayed/dropped run self-heals on the next run or a manual dispatch.
- Secrets Angela creates in GitHub (names only, never in chat):
  `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_SERVICE_ACCOUNT`,
  `AWS_ROLE_ARN`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN`.
  Variables: `GCP_PROJECT_ID`, `AWS_REGION`, `DATABRICKS_JOB_ID`,
  `WEB_TRACKING_SCHEDULE_ENABLED`.
- Verified 2026-12-26: real GCP project `web-tracking-angela` with
  Workload Identity (no billing bound, public dataset free tier),
  AWS OIDC role `web-tracking-extract`; automatic extract landed
  2021-01-26 (42,232 rows) and 2021-01-27 (48,665 rows), Job ran
  2021-01-25..27 (Bronze 41,718/42,232/48,665), rerun idempotency
  verified. Schedule gated off for the historical sample.

## Run

Local sandbox (synthetic data): `python scripts/run_sandbox_e2e.py`
Tests: `pytest -q` (also runnable with `python -m unittest`).
Phase 0 proof extract: see `docs/phase-0-runbook.md` (Angela's
BigQuery Sandbox, 2021-01-25 verified 41,718 rows in console).
Automatic extract dry-run: `python scripts/run_automated_extract.py --mode backfill --event-date 2021-01-25 --end-date 2021-01-27 --dry-run`
Databricks: `databricks bundle deploy` only with Angela's approval.

Runtime verified 2026-12-27 (hash length 64, city NULL,
page_location query strings stripped, counts unchanged).
