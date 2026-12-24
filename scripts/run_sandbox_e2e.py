"""Sandbox end-to-end run on synthetic GA4-shaped data (2 sites, 3 days).

Verifies Bronze -> Silver events -> Silver sessions -> DQ -> Gold,
idempotent rerun of the latest 1 day, funnel ordering, conversion,
consent-empty handling and duplicate reporting. No cloud access.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from synthetic_data import google_site_landing, second_site_landing  # noqa: E402
from web_tracking.config import SEED_SITES, SiteConfig  # noqa: E402
from web_tracking.pipeline import run_pipeline  # noqa: E402
from web_tracking.store import TableStore  # noqa: E402


def business_rows(store, table):
    rows = store.rows(table)
    for r in rows:
        r.pop("_ingested_at", None)
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, default=str))


def main() -> int:
    store = TableStore()
    google = SEED_SITES[0]
    second = SiteConfig(site_id="fake_second_portal", display_name="Fake Second Portal",
                        source_type="ga4_bigquery_export", source_dataset="synthetic",
                        timezone="Australia/Sydney", currency="AUD")

    r1 = run_pipeline(store, google, google_site_landing(), "2021-01-25", "2021-01-27")
    r2 = run_pipeline(store, second, second_site_landing(), "2021-01-25", "2021-01-27")
    print("google stages:", json.dumps(r1["stages"]))
    print("google DQ:", json.dumps(r1["dq"]))
    print("second stages:", json.dumps(r2["stages"]))
    print("second DQ:", json.dumps(r2["dq"]))

    for table in ["bronze.ga4_events_raw", "silver.ga4_events", "silver.ga4_sessions",
                  "gold.agg_daily_web_traffic", "gold.agg_funnel_daily",
                  "gold.agg_traffic_source_daily", "ops.web_pipeline_runs"]:
        print(table, store.count(table))
    print("gold traffic:", json.dumps(store.rows("gold.agg_daily_web_traffic"), indent=1))
    print("gold funnel:", json.dumps(store.rows("gold.agg_funnel_daily"), indent=1))
    print("gold source:", json.dumps(store.rows("gold.agg_traffic_source_daily"), indent=1))

    # Assertions on known synthetic truth.
    assert r1["dq"]["passed"] and r2["dq"]["passed"]
    assert r1["dq"]["empty_user_pseudo_id"] == 1
    assert r1["dq"]["suspected_duplicates"] == 1
    traffic = {(r["site_id"], r["day"]): r for r in store.rows("gold.agg_daily_web_traffic")}
    g25 = traffic[("google_merchandise_store", "2021-01-25")]
    assert g25["sessions"] == 2 and g25["converted_sessions"] == 1 and g25["conversion_rate"] == 0.5
    assert g25["revenue"] == 50.0 and g25["purchases"] == 1
    funnel = {(r["site_id"], r["session_start_date"]): r for r in store.rows("gold.agg_funnel_daily")}
    # Session 102 view+cart same timestamp: cart step must not count.
    assert funnel[("google_merchandise_store", "2021-01-26")]["add_to_cart_sessions"] == 1  # only session 103
    assert funnel[("google_merchandise_store", "2021-01-25")]["purchase_sessions"] == 1
    assert funnel[("fake_second_portal", "2021-01-25")]["purchase_sessions"] == 1

    # Idempotent rerun of latest 1 day (late-data rule).
    before = {t: business_rows(store, t) for t in
              ["bronze.ga4_events_raw", "silver.ga4_events", "silver.ga4_sessions",
               "gold.agg_daily_web_traffic", "gold.agg_funnel_daily", "gold.agg_traffic_source_daily"]}
    run_pipeline(store, google, google_site_landing(), "2021-01-27", "2021-01-27")
    after = {t: business_rows(store, t) for t in before}
    assert before == after, "rerun changed business rows"
    print("idempotent rerun of 2021-01-27: business rows identical")
    print("SANDBOX E2E PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
