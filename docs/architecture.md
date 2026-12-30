# Web Tracking Pipeline — Architecture (for Angela's confirmation)

Status: CONFIRMED 2026-12-24 evening; automatic landing delivery
added same evening at Angela's instruction. BUILT AND VERIFIED
2026-12-26: bundle deployed via GitHub Actions, Job
`web_tracking_daily` (ingest/silver_events/silver_sessions/dq/gold)
ran 2021-01-25..27 on Databricks Free Edition. 2021-01-25 was the
manual Phase 0 proof; 2021-01-26/27 landed via automatic GitHub
Actions extract (GCP Workload Identity, no billing bound; AWS OIDC
role `web-tracking-extract`, immutable sub
repo:Angelahefan@60181005/web-tracking-databricks@1510049492) to
S3 `asx_dev/web-tracking/landing/...`. Bronze rows
41,718 / 42,232 / 48,665; funnel sessions by session-start date
1,225 / 4,142 / 4,022 / 3,218; rerun of the same range left counts
unchanged (idempotency verified). 33 unit tests (incl. masking at Bronze ingest, added 2026-12-26).
Masking runtime verified 2026-12-27: Bronze `user_pseudo_id`
length 64 (salted SHA-256), `geo.city` NULL, Silver
`page_location` rows containing `?` = 0, Bronze counts unchanged
41,718 / 42,232 / 48,665; `utm_source` 0 non-null of 132,615 in
this sample (no UTM in source, not a failure). First rerun after
deploy still showed raw 18-char IDs; an ingest log version marker
(`masking-v2`) proved the new bundle was actually running before
verification passed — a green deploy alone is not runtime proof.
Schedule stays gated off while the source is the historical sample.
Decisions already made by Angela on 2026-12-24 (including later revisions):

- Source: GA4 public sample data (Google Merchandise Store).
- Platform: AWS-side Databricks Free Edition workspace (the ASX one),
  **not** Azure Databricks — so no Azure student credit is spent.
- Orchestration: Databricks Jobs (not Airflow / MWAA); landing
  delivery automatic via GitHub Actions (section 3).
- Deployment: Databricks Asset Bundles, same pattern as ASX.
- Multi-site by design (Angela, 2026-12-24): no site is hard-coded.
  A site config table lists each portal (site_id, GA4 property,
  timezone, currency); Google Merchandise Store is only the first
  site in that config. Every layer carries site_id.
- Site config lives in `asx_dev.ops.web_site_config`
  (site_id, display_name, source_type, source_dataset,
  ga4_property_id, timezone, currency, enabled). The extract step
  reads enabled sites from config; adding a portal is a config
  row plus its landing prefix, no code change. For v1 the single
  row is site_id `google_merchandise_store`, source_dataset
  `bigquery-public-data.ga4_obfuscated_sample_ecommerce`.

## 1. Why this pipeline, and where it sits

Angela's three existing pipelines cover three loading patterns:
ASX = streaming/micro-batch, medical = batch incremental from an API,
Salesforce = CDC events + batch modelling. The missing common pattern
is **web/app event tracking**: append-only event logs exported daily
from an analytics platform (GA4 / Adobe), with no updates or deletes,
where the modelling work is sessionisation and funnel building rather
than SCD or dedup of changing records. That is the most common
pipeline type in digital analytics, which is also Angela's own
9+ years of background — this build connects that background to her
data-engineering work.

In a company, this normally looks like: GA4 exports daily event tables
to BigQuery (or Adobe exports hit data to a warehouse), and the data
team models sessions, users and funnels from the raw events. Here we
reproduce the modelling half on Databricks, using Google's public
sample as the exported events.

## 2. Source data — what it actually is

- Dataset: `bigquery-public-data.ga4_obfuscated_sample_ecommerce`
  (Google Merchandise Store GA4 export, values obfuscated).
- Shape: one table per day, `events_YYYYMMDD`, 92 days from
  2020-11-01 to 2021-01-31. One row per event.
- Key fields: `event_date` (string YYYYMMDD, property timezone),
  `event_timestamp` (microseconds, UTC), `event_name`
  (page_view, session_start, view_item, add_to_cart, begin_checkout,
  purchase, …), `user_pseudo_id`, nested `device`, `geo`,
  `traffic_source`, `ecommerce` structs, and three repeated fields
  that must be exploded: `event_params` (key/value pairs — this is
  where `ga_session_id`, `page_location`, `source`, `medium` live),
  `user_properties`, and `items` (one entry per product).
- There is no session table and no user table in a GA4 export.
  A session = `user_pseudo_id` + `ga_session_id` from event_params.
  Building sessions ourselves is the core modelling exercise.
- Honest limitation: `user_id` is empty in this sample (the store did
  not send signed-in IDs), so **identity stitching across devices
  cannot be demonstrated with this data**. We model
  `user_pseudo_id` (device/browser) level users only, and say so in
  interviews. The schema keeps a `user_id` column so the design shows
  where stitching would plug in with real data.
- Scale check: January 2021 alone is about 1.21M event rows.
  Revised v1 scope: **2021-01-25 to 2021-01-27 (3 historical days)**,
  starting with **2021-01-25 only** as the Phase 0 proof. This is
  historical sample data, not events from 2026-12-25. Extend by
  changing the date parameters, not the architecture.

## 3. Phase 0 cost and extraction gate: BigQuery -> JSONL -> S3

Use a Google account and a **BigQuery Sandbox project without billing**;
Google Cloud project setup is required, but no paid BigQuery account is
approved. Query the public sample for **2021-01-25 only** first. Do not
assume that a successful query proves a complete, free bulk export.

1. Inspect schema and count source rows for `events_20210125`; record
   estimated bytes processed and the source row count.
2. Test **JSONL first**: one complete JSON object per source event,
   preserving nested `event_params`, `user_properties`, and `items`.
   If using JSON strings for nested fields, document and test parsing
   back into arrays/structs. No CSV and no lossy flattening.
3. Verify the available Sandbox query-result export or paginated API
   path. Use stable query results/pagination, check every page, and
   compare exported line count to the source count; do not assume the
   console's displayed rows represent the entire day.
4. Upload the verified file to the existing S3 bucket and test a
   Databricks serverless read through Unity Catalog. Only then repeat
   for 2021-01-26 and 2021-01-27.
5. If a nesting-faithful complete free extraction is not feasible,
   **stop** and present options and costs for explicit approval.


### Automated landing delivery (Angela, 2026-12-24 22:41: 改成自动)

Landing delivery is automatic, not manual upload:

- GitHub Actions workflow `.github/workflows/extract-daily.yml` runs
  `scripts/run_automated_extract.py`, which reads enabled sites from
  `config/sites.json` (mirrors `ops.web_site_config`; keep both in
  sync), queries BigQuery via API per site, exports one JSONL file
  per site per day, and uploads to
  `s3://databricks-stock-stream/asx_dev/web-tracking/landing/site_id=<site>/event_date=<date>/events.jsonl`.
  Re-runs overwrite the same S3 key (idempotent). Row-count mismatch
  or nesting loss fails the workflow before upload.
- After upload the workflow triggers Databricks Job
  `web_tracking_daily` once per site via the Jobs API
  (site_id/event_date/end_date parameters).
- Credentials only via GitHub secrets/OIDC, never in code or chat:
  secrets `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_SERVICE_ACCOUNT`,
  `AWS_ROLE_ARN` (least-privilege PutObject on the landing prefix),
  `DATABRICKS_HOST`, `DATABRICKS_TOKEN`; variables `GCP_PROJECT_ID`,
  `AWS_REGION`, `DATABRICKS_JOB_ID`, `WEB_TRACKING_SCHEDULE_ENABLED`.
- Schedule honesty: cron `19 4 * * *` with native
  `timezone: "Australia/Sydney"` (04:19 Sydney nightly, Angela's
  choice, same pattern as Salesforce dbt-daily) exists for a live GA4
  export (yesterday in site timezone + late re-run of the previous
  day), but scheduled runs are gated off
  (`WEB_TRACKING_SCHEDULE_ENABLED` unset) while the source is the
  historical 2021 sample — otherwise it would query non-existent
  daily tables and fail every day. Historical backfill
  2021-01-25..27 runs via workflow_dispatch inputs
  (site_id/event_date/end_date/trigger_databricks). GitHub scheduled runs can be delayed or dropped (Angela saw this with Salesforce dbt-daily); the extract is idempotent (same S3 key overwrite) and every scheduled run re-runs the most recent 1 day for late data, so a delayed/dropped run self-heals on the next run or a manual dispatch.
- Sandbox limitation, stated plainly: BigQuery Sandbox has no
  service accounts for unattended API runs. Automatic extract needs
  a real GCP project with workload-identity credentials; whether
  that project enables billing is Angela's explicit decision, with
  exact cost first. Sandbox manual export remains Phase 0 proof
  only. Nothing in the workflow enables billing.

Landing bucket: reuse the existing ASX bucket
`databricks-stock-stream` (ap-southeast-2) under prefix
`asx_dev/web-tracking/landing/`, through the already-proven external
location `el_asx_dev`. No new bucket, no new IAM role, no new
storage credential. S3 storage/requests for 3 days are metered
and expected to be cents, not guaranteed USD 0; check Cost
Explorer after Phase 0.

## 4. Target architecture

```
GA4 public sample (BigQuery)
  |  GitHub Actions automated API extract, one JSONL per site/day
  |  (dispatch backfill for 2021 sample; schedule gated for live source)
  v
S3 landing  s3://databricks-stock-stream/asx_dev/web-tracking/landing/
            site_id=<site>/event_date=YYYY-MM-DD/events.jsonl
  |  Databricks Job task 1: ingest (idempotent by site_id + event_date)
  v
Bronze  asx_dev.bronze.ga4_events_raw        (Delta, raw/replay)
  |  Job task 2: flatten event_params, type-cast, dedup guard
  v
Silver  asx_dev.silver.ga4_events            (one row per event, flat)
        asx_dev.silver.ga4_sessions          (one row per session)
  |  Job task 3: DQ gate (Bronze/Silver checks)
  |  Job task 4: aggregate (validate before write)
  v
Gold    asx_dev.gold.agg_daily_web_traffic   (users, sessions, pageviews,
                                              conversions, revenue by day)
        asx_dev.gold.agg_funnel_daily        (view_item -> add_to_cart ->
                                              begin_checkout -> purchase)
        asx_dev.gold.agg_traffic_source_daily (source/medium performance)
  |
  v
Ops     asx_dev.ops.web_pipeline_runs        (run log + DQ results)
```

Catalog choice: reuse the existing `asx_dev` catalog and its
bronze/silver/gold/ops schemas, with `ga4_` / `web_` table prefixes.
Reason: catalog, schemas and the S3 external location are already
proven by ASX. A new catalog would introduce unnecessary
permission questions. If Angela prefers a
separate `web_dev` catalog for portfolio clarity, that is a
one-line config change before code is written — her call at
confirmation.

### Bronze — `ga4_events_raw`
- Events as landed, plus `site_id`, `_ingested_at`, `_source_file`,
  `event_date` partition column — **masked at ingest** (Angela,
  2026-12-26): Bronze never stores the original identifiers.
- Events are append-originated; a controlled site/date reload
  replaces the affected site/date slice using a single atomic Delta overwrite (idempotent by site_id + event_date,
  same discipline as the
  medical landing reload and ASX backfill).
- Nested structs/arrays kept nested. Bronze is the replay source for
  Silver logic changes, within the masking limits below.

### Data classification registry
`ops.data_classification` (seeded by `setup/setup_unity_catalog.sql`,
MERGE on table+field so re-running setup refreshes it) records each
classified Bronze field, sensitivity (high/medium/low) and masking
method. Registry only: enforcement stays in `masking.py` /
`bronze_schema.py`; `DATA_CLASSIFICATION` in `masking.py` mirrors the
rows and a unit test keeps them in sync. No job task refreshes it.

### Data masking (at Bronze ingest)
Applied in the ingest alignment expressions
(`tasks/bronze_schema.py` + `web_tracking/masking.py`; sandbox mirror
in `bronze.py`), so Silver/sessions/Gold inherit masked values and
are never re-hashed:
- `user_pseudo_id` and `user_id`: salted SHA-256,
  `sha2(concat(salt, ':', id), 256)`; empty/consent-denied IDs stay
  NULL. Deterministic, so sessionisation, distinct-user counts and
  the duplicate check are unchanged. This is pseudonymisation, not
  anonymisation: anyone with the salt and a raw ID can recompute
  the hash.
- `page_location` (in `event_params`): `utm_source`/`utm_medium`/
  `utm_campaign` extracted into Bronze columns (carried to Silver
  `ga4_events`) before the query string and fragment are stripped —
  the rest can carry emails, tokens, search terms.
- `geo`: region/city nulled at ingest; Silver keeps country only.
- Salt from `WEB_TRACKING_MASK_SALT` env/secret. The code default is
  a documented dev-only salt, acceptable only for this public
  sample; a real deployment must inject a secret salt.
- Trade-offs of masking this early: Bronze is **not** an exact copy
  of the source. The raw ID, full URL and city/region cannot be
  recovered from Bronze, and changing the masking rules or rotating
  the salt cannot be done from Bronze alone — it requires
  re-ingesting from the landing files / re-extracting from source,
  and a salt rotation changes every hash (longitudinal joins break
  unless the full window is rebuilt). The S3 landing JSONL still
  contains the original values, so landing must stay
  access-restricted with short retention; masking Bronze does not
  make the landing zone safe to share.

### Silver — `ga4_events` and `ga4_sessions`
- `ga4_events`: one row per event, flattened: site_id, event_ts (timestamp
  from microseconds), event_name, user_pseudo_id, ga_session_id,
  page_location, page_title, source, medium, device_category,
  user_id (kept, empty in this sample),
  country, transaction_id, purchase_revenue. Keep one row per event;
  do **not** explode items in v1 (item-level table deferred to v2).
- Dedup guard: GA4 events have no primary key. Guard is
  (site_id, user_pseudo_id, event_timestamp, event_name) duplicate check
  reported as *suspected* duplicates in DQ, not a unique event key
  and not silent dropping — duplicates in tracking data
  are a data-quality signal, and interviewers ask about this.
- `ga4_sessions`: one row per (site_id, user_pseudo_id, ga_session_id):
  session start/end, duration, pageviews, events, engaged flag,
  landing page, source/medium, converted flag, revenue.
  Field sources to verify against the actual 2021 schema in
  Phase 0 before coding: session source/medium from event_params
  `source`/`medium` on session_start (falling back to the
  `traffic_source` struct, which is user first-touch, not session),
  engaged from event_params `session_engaged`, session number
  from `ga_session_number`. Do not assume newer GA4 fields such
  as `session_traffic_source_last_click` exist in this sample.
  Exclude null consent-denied IDs from session construction but
  report their count. Handle missing session IDs separately. Sessions
  may span midnight: use all events for affected session keys, and
  attribute each session to its start date in site timezone. In v1,
  rebuild sessions across the complete 3-day window after a reload.
  Silver Events also atomically replaces each loaded site/date slice.
  Sessions crossing the first/last day boundary may be incomplete;
  document this v1 limitation rather than fetching extra history.
  This table is the heart of the build.

### Gold
- `agg_daily_web_traffic`: per site per day — distinct device/browser
  users, sessions attributed to start date, pageviews, purchases,
  event-level purchase revenue, converted sessions and conversion
  rate = converted sessions / sessions (zero sessions -> NULL).
  Event metrics use event_date; session metrics (including converted
  sessions and conversion rate) use session start date.
  Revenue definition: sum of `ecommerce.purchase_revenue_in_usd`
  on `purchase` events only (verify exact field name in Phase 0),
  reported in USD as landed; site config currency is for display
  only, no FX conversion in v1. Purchase count = count of purchase
  event rows; revenue = sum of purchase-event revenue. Report
  repeated or missing transaction_id values in DQ, but do not
  silently deduplicate in v1. Document these simple metrics clearly.
- `agg_funnel_daily`: per site per session-start day — **ordered**
  session funnel `view_item -> add_to_cart -> begin_checkout -> purchase`.
  Require strictly increasing event_timestamp for successive steps;
  equal timestamps do not establish order. Report
  reached-step counts, adjacent-step and cumulative conversion rates.
- `agg_traffic_source_daily`: per site per day/source/medium — sessions,
  purchases, revenue. All metrics in this table use session-start
  date and session-level attribution. Note: this uses session source/medium from
  event_params; attribution is a simplified approximation. This
  obfuscated public dataset **cannot be reconciled to the GA4 Demo
  Account UI**, which uses different data. State this in the README.

### Ops / DQ
- Row-count reconciliation landing -> Bronze -> Silver per
  site_id + event_date; null checks on user_pseudo_id/event_name;
  session sanity (sessions <= events, no negative durations);
  check repeated/missing transaction IDs and funnel ordering.
  In the Gold task, validate converted sessions <= sessions and
  daily event-date purchase counts and
  revenue against Silver purchase events, and source-level totals
  against Silver Sessions by session-start date, **before** writing
  (never sum revenue after exploding items).
- Keep a minimal `ops.web_pipeline_runs` record of run/DQ outcomes;
  no additional orchestration state table. The DQ task gates
  Bronze/Silver; the Gold task checks its own aggregates before write.
  Do not claim lost events can be quantified against the GA4 Demo UI.

## 5. Orchestration and deployment

- One Databricks Job, `web_tracking_daily`, tasks:
  ingest -> silver_events -> silver_sessions -> dq -> gold.
  DQ checks Bronze/Silver first; the Gold task validates its
  computed aggregates before writing them. No extra staging tables.
  Bronze and Silver Events atomically replace site/date; Silver Sessions
  and all Gold tables replace the entire selected site window on rerun.
  Parameters: `site_id` (or all enabled sites from config) and
  `event_date` (single date or range for backfill).
- **Automatic delivery, schedule gated for the sample.** GitHub
  Actions extracts and lands files automatically and triggers the
  Job (section 3). The daily cron stays gated off while the source
  is the historical 2021 sample; dispatch backfill covers
  2021-01-25..27. With a live GA4 export, setting
  `WEB_TRACKING_SCHEDULE_ENABLED=true` turns on daily automatic
  extract (yesterday + late re-run day) -> S3 -> Job trigger, no
  code change. The Databricks Job itself has no schedule; Actions
  is the scheduler for the extract half.
- Asset Bundle (`databricks.yml` + `resources/web_tracking.jobs.yml`)
  in a new GitHub repo, deployed the same way as ASX
  (CI bundle deploy with Angela's approval; Git folder Pull only
  for manual notebook runs). Serverless compute only, no cluster
  config, per the workspace's proven pattern.
- Repo name proposal: `web-tracking-databricks`. Angela confirms.

## 6. Cost summary

- Azure: $0 — Azure is not used at all; student credit untouched.
- Databricks Free Edition compute: $0.
- Existing S3 bucket `databricks-stock-stream`, `web-tracking/`
  prefix: storage/requests metered, expected cents for 3 days,
  **not guaranteed USD 0**. Check Cost Explorer after Phase 0.
- BigQuery extract: gated in Phase 0 (section 3). Target $0 via
  sandbox; anything paid needs Angela's approval first with the
  exact figure.
- No always-on resources: no App, no SQL warehouse left running.
  GitHub Actions minutes for a daily extract are small; scheduled
  runs are gated off for the historical sample.

## 7. Build phases (each self-checked, final whole re-check)

0. Extract spike: prove a nesting-preserving, $0 extract of
   2021-01-25 as JSONL and land it in the existing S3 bucket. Check
   full row counts, nesting, access and costs; stop if payment needed.
1. Repo + bundle skeleton + Unity Catalog setup SQL (tables in
   existing catalog/schemas).
2. Bronze ingest with site/date idempotent reload + reconciliation.
3. Silver events flattening + DQ duplicate report.
4. Silver sessions.
5. Gold aggregates + funnel.
6. Job wiring, bundle deploy (Angela approves), end-to-end run on
   the 3 days (2021-01-25..27), DQ gates green.
7. README + architecture doc in repo: pattern explanation, honest
   limitations (no user_id, attribution vs GA4 UI, historical
   sample, gated schedule), and how it would change with a live
   GA4 export. STAR interview entry added to the bank only after
   the end-to-end run is verified — not before.

Local tests (pytest/ruff) cover transformation logic; Databricks
runtime behaviour is verified only by Angela's runs in the
workspace, stated plainly at each step, as with the other pipelines.

## 8. Open questions for Angela (confirmation step)

1. Scope: **decided** — 2021-01-25..27, starting with Jan 25 only.
2. Item-level table: **v2** (decided).
3. Catalog: reuse `asx_dev` with prefixes (decided).
4. Repo name: `web-tracking-databricks` (decided).

## 9. What this does not claim

- Not a live GA4 connection; public historical sample only.
- No identity stitching (no user_id in source).
- No real-time/streaming tracking; daily batch by design.
- Do not compare numbers to GA4 Demo Account UI (different sample);
  simplified attribution also differs from production GA4.
- Automatic extract is code-complete and mock-tested; it has not
  run against real BigQuery/S3/Databricks yet (needs Angela's
  GitHub secrets and GCP project decision).

## 10. Data-quality decisions (Angela, 2026-12-24 evening)

- Duplicates: DQ reports duplicate rate; never silently drop.
- Late data (Angela's decision): re-run the most recent 1 day
  each run with idempotent site/date overwrite, then rebuild
  sessions/Gold for the affected window. On the static v1 sample
  automated extract re-runs the previous day on every scheduled
  run; on the sample it is exercised via dispatch re-run.
- Consent-denied events with empty user_pseudo_id: counted
  separately, excluded from sessions.
- Lost events (ad blockers etc.): document as a tracking limitation;
  do not claim to measure the gap against the unrelated GA4 Demo UI.
- Schema change: event_params extracted by key, so new keys do
  not break existing code.
- Timezone: retain UTC microsecond event timestamp, derive UTC
  timestamp, and use per-site IANA timezone for reporting days;
  session-based Gold uses session start date in site timezone.
- Date convention: event-level traffic metrics use event_date;
  session and traffic-source metrics use session-start date.
  Reconciliation uses the same convention on both sides.
