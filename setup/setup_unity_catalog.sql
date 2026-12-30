-- Web tracking tables in the existing asx_dev catalog.
-- Idempotent: safe to re-run. Run in the AWS-side Databricks workspace.

CREATE TABLE IF NOT EXISTS asx_dev.ops.web_site_config (
  site_id STRING,
  display_name STRING,
  source_type STRING,
  source_dataset STRING,
  ga4_property_id STRING,
  timezone STRING,
  currency STRING,
  enabled BOOLEAN
) USING DELTA;

MERGE INTO asx_dev.ops.web_site_config AS t
USING (SELECT
  'google_merchandise_store' AS site_id,
  'Google Merchandise Store' AS display_name,
  'ga4_bigquery_export' AS source_type,
  'bigquery-public-data.ga4_obfuscated_sample_ecommerce' AS source_dataset,
  CAST(NULL AS STRING) AS ga4_property_id,
  'America/Los_Angeles' AS timezone,
  'USD' AS currency,
  true AS enabled
) AS s
ON t.site_id = s.site_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

CREATE TABLE IF NOT EXISTS asx_dev.bronze.ga4_events_raw (
  site_id STRING,
  event_date DATE,
  event_timestamp BIGINT,
  event_name STRING,
  user_pseudo_id STRING,
  user_id STRING,
  event_params ARRAY<STRUCT<key STRING, value STRUCT<string_value STRING, int_value BIGINT, float_value FLOAT, double_value DOUBLE>>>,
  user_properties ARRAY<STRUCT<key STRING, value STRUCT<string_value STRING, int_value BIGINT, float_value FLOAT, double_value DOUBLE, set_timestamp_micros BIGINT>>>,
  device STRUCT<category STRING, mobile_brand_name STRING, operating_system STRING, web_info STRUCT<browser STRING>>,
  geo STRUCT<continent STRING, country STRING, region STRING, city STRING>,
  traffic_source STRUCT<name STRING, medium STRING, source STRING>,
  ecommerce STRUCT<total_item_quantity BIGINT, purchase_revenue_in_usd DOUBLE, purchase_revenue DOUBLE, refund_value_in_usd DOUBLE, shipping_value_in_usd DOUBLE, tax_value_in_usd DOUBLE, unique_items BIGINT, transaction_id STRING>,
  utm_source STRING,
  utm_medium STRING,
  utm_campaign STRING,
  items ARRAY<STRUCT<item_id STRING, item_name STRING, item_brand STRING, item_variant STRING, item_category STRING, price_in_usd DOUBLE, price DOUBLE, quantity BIGINT, item_revenue_in_usd DOUBLE>>,
  _ingested_at TIMESTAMP,
  _source_file STRING
) USING DELTA
PARTITIONED BY (event_date);

CREATE TABLE IF NOT EXISTS asx_dev.silver.ga4_events (
  site_id STRING,
  event_date DATE,
  event_timestamp BIGINT,
  event_ts TIMESTAMP,
  event_name STRING,
  user_pseudo_id STRING,
  user_id STRING,
  ga_session_id BIGINT,
  ga_session_number BIGINT,
  session_engaged BIGINT,
  page_location STRING,
  page_title STRING,
  source STRING,
  medium STRING,
  utm_source STRING,
  utm_medium STRING,
  utm_campaign STRING,
  device_category STRING,
  country STRING,
  transaction_id STRING,
  purchase_revenue DOUBLE,
  has_user_pseudo_id BOOLEAN
) USING DELTA
PARTITIONED BY (event_date);

CREATE TABLE IF NOT EXISTS asx_dev.silver.ga4_sessions (
  site_id STRING,
  user_pseudo_id STRING,
  ga_session_id BIGINT,
  session_start_date DATE,
  session_start_ts TIMESTAMP,
  session_end_ts TIMESTAMP,
  duration_seconds DOUBLE,
  pageviews BIGINT,
  events BIGINT,
  engaged BOOLEAN,
  landing_page STRING,
  source STRING,
  medium STRING,
  converted BOOLEAN,
  purchases BIGINT,
  revenue DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS asx_dev.gold.agg_daily_web_traffic (
  site_id STRING,
  day DATE,
  users BIGINT,
  pageviews BIGINT,
  purchases BIGINT,
  revenue DOUBLE,
  sessions BIGINT,
  converted_sessions BIGINT,
  conversion_rate DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS asx_dev.gold.agg_funnel_daily (
  site_id STRING,
  session_start_date DATE,
  sessions BIGINT,
  view_item_sessions BIGINT,
  add_to_cart_sessions BIGINT,
  begin_checkout_sessions BIGINT,
  purchase_sessions BIGINT,
  view_to_cart_rate DOUBLE,
  cart_to_checkout_rate DOUBLE,
  checkout_to_purchase_rate DOUBLE,
  cumulative_conversion_rate DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS asx_dev.gold.agg_traffic_source_daily (
  site_id STRING,
  session_start_date DATE,
  source STRING,
  medium STRING,
  sessions BIGINT,
  purchases BIGINT,
  revenue DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS asx_dev.ops.web_pipeline_runs (
  run_id STRING,
  site_id STRING,
  event_date DATE,
  stage STRING,
  status STRING,
  row_count BIGINT,
  details STRING,
  recorded_at TIMESTAMP
) USING DELTA;

-- Existing tables (created before 2026-12-26 masking/UTM): run once.
-- ALTER TABLE asx_dev.bronze.ga4_events_raw ADD COLUMNS (utm_source STRING, utm_medium STRING, utm_campaign STRING); -- appended at end; Silver INSERT uses explicit column list
-- ALTER TABLE asx_dev.silver.ga4_events ADD COLUMNS (utm_source STRING, utm_medium STRING, utm_campaign STRING); -- appended at end; Silver INSERT uses explicit column list

-- Data classification registry (governance): one row per classified
-- field, recording sensitivity and the masking applied at Bronze
-- ingest. Registry only -- enforcement stays in masking.py /
-- bronze_schema.py. Re-running this file refreshes the rows (MERGE).
CREATE TABLE IF NOT EXISTS asx_dev.ops.data_classification (
  table_name STRING,
  field_name STRING,
  sensitivity STRING,
  masking_method STRING,
  applied_at STRING,
  notes STRING
) USING DELTA;

MERGE INTO asx_dev.ops.data_classification AS t
USING (
  SELECT * FROM VALUES
    ('bronze.ga4_events_raw', 'user_pseudo_id', 'high', 'salted_sha256', 'bronze_ingest', 'Pseudonymisation, not anonymisation; empty ID stays NULL'),
    ('bronze.ga4_events_raw', 'user_id', 'high', 'salted_sha256', 'bronze_ingest', 'Pseudonymisation, not anonymisation; empty ID stays NULL'),
    ('bronze.ga4_events_raw', 'event_params.page_location', 'medium', 'strip_query_and_fragment', 'bronze_ingest', 'UTM extracted to utm_* columns before stripping'),
    ('bronze.ga4_events_raw', 'geo.region', 'medium', 'null', 'bronze_ingest', 'Region not stored; country kept'),
    ('bronze.ga4_events_raw', 'geo.city', 'medium', 'null', 'bronze_ingest', 'City not stored; country kept'),
    ('bronze.ga4_events_raw', 'geo.country', 'low', 'keep', 'bronze_ingest', 'Country retained for reporting'),
    ('bronze.ga4_events_raw', 'utm_source', 'low', 'keep', 'bronze_ingest', 'Extracted from page_location before stripping'),
    ('bronze.ga4_events_raw', 'utm_medium', 'low', 'keep', 'bronze_ingest', 'Extracted from page_location before stripping'),
    ('bronze.ga4_events_raw', 'utm_campaign', 'low', 'keep', 'bronze_ingest', 'Extracted from page_location before stripping')
  AS v(table_name, field_name, sensitivity, masking_method, applied_at, notes)
) AS s
ON t.table_name = s.table_name AND t.field_name = s.field_name
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
