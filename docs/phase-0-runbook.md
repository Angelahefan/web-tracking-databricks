# Phase 0 runbook — BigQuery extract proof + automatic delivery

Status: Angela verified in BigQuery Sandbox console 2026-12-24:
`events_20210125` = 41,718 rows, `user_id` present on 0 rows.
Landing delivery is now automatic (GitHub Actions, see README
"Automatic landing delivery"); this runbook is the one-off Sandbox
proof path only. Nothing here enables billing.

Automatic path setup (Angela, in GitHub/GCP/AWS consoles, secrets
never in chat): create GCP workload identity + service account with
BigQuery read on the source dataset, AWS OIDC role with PutObject
only on `s3://databricks-stock-stream/asx_dev/web-tracking/landing/*`,
Databricks token; store names listed in README as GitHub
secrets/variables; then run workflow_dispatch backfill
2021-01-25..27. Sandbox cannot do this part (no service accounts);
a real GCP project is required and billing stays Angela's call.

1. Open BigQuery Sandbox with your Google account (no billing, no card).
   Note the sandbox project id.
2. Install the client in a small environment: `pip install google-cloud-bigquery boto3`
3. Dry extract one day only (2021-01-25), no upload:

   ```bash
   python scripts/extract_bigquery.py --project <sandbox-project-id> --event-date 2021-01-25
   ```

4. Check the output: source rows = exported lines, schema fields include
   `event_params`, `items`, `user_properties`, `ecommerce`.
5. Verify in the exported JSONL: `event_timestamp` is an integer
   (microseconds), `event_params` values keep `int_value`/`string_value`,
   nulls are null (not empty arrays), `ecommerce.purchase_revenue_in_usd`
   exists on purchase events, param keys include `ga_session_id`,
   `ga_session_number`, `session_engaged`, `source`, `medium`,
   `page_location`.
6. Only if all checks pass and Angela approves the S3 upload:

   ```bash
   python scripts/extract_bigquery.py --project <sandbox-project-id> --event-date 2021-01-25 --upload
   ```

7. In Databricks (AWS Free Edition workspace), read the landed file
   through external location `el_asx_dev` to prove Unity Catalog access.
8. Check AWS Cost Explorer grouped by Service (S3). Record actual usage;
   $0 is not guaranteed.
9. Repeat for 2021-01-26 and 2021-01-27.

Stop rules: any billing prompt, row-count mismatch, or nesting loss —
stop and report before spending anything.
