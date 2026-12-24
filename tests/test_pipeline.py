"""Unit tests (unittest style; also run under pytest)."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from synthetic_data import google_site_landing, second_site_landing  # noqa: E402
from web_tracking.bronze import ingest_events  # noqa: E402
from web_tracking.config import SEED_SITES, SiteConfig, landing_path  # noqa: E402
from web_tracking.dq import run_dq  # noqa: E402
from web_tracking.pipeline import run_pipeline  # noqa: E402
from web_tracking.silver_events import flatten_event, param_value  # noqa: E402
from web_tracking.store import TableStore  # noqa: E402


class TestParamExtraction(unittest.TestCase):
    def test_by_key_and_new_key_safe(self):
        e = {"event_params": [
            {"key": "ga_session_id", "value": {"int_value": 7}},
            {"key": "brand_new_key", "value": {"string_value": "x"}},
        ]}
        self.assertEqual(param_value(e, "ga_session_id"), 7)
        self.assertIsNone(param_value(e, "missing"))

    def test_flatten_preserves_microseconds(self):
        row = {"site_id": "s", "event_date": "2021-01-25",
               "event_timestamp": 1611532800123456, "event_name": "page_view",
               "user_pseudo_id": "", "event_params": []}
        flat = flatten_event(row)
        self.assertEqual(flat["event_timestamp"], 1611532800123456)
        self.assertFalse(flat["has_user_pseudo_id"])
        self.assertIsNone(flat["user_pseudo_id"])


class TestBronzeReplace(unittest.TestCase):
    def test_idempotent_replace(self):
        store = TableStore()
        ev = [{"event_name": "page_view"}]
        ingest_events(store, "a", "2021-01-25", ev, "f")
        ingest_events(store, "a", "2021-01-25", ev, "f")
        self.assertEqual(store.count("bronze.ga4_events_raw"), 1)
        ingest_events(store, "b", "2021-01-25", ev, "f")
        self.assertEqual(store.count("bronze.ga4_events_raw"), 2)

    def test_landing_path(self):
        self.assertEqual(
            landing_path("s3://b/web-tracking/landing", "site_a", "2021-01-25"),
            "s3://b/web-tracking/landing/site_id=site_a/event_date=2021-01-25/events.jsonl")


class TestSessions(unittest.TestCase):
    def _events(self):
        store = TableStore()
        run_pipeline(store, SEED_SITES[0], google_site_landing(), "2021-01-25", "2021-01-27")
        return store

    def test_midnight_spanning_and_timezone(self):
        store = self._events()
        sessions = {s["ga_session_id"]: s for s in store.rows("silver.ga4_sessions")}
        # Session 103 spans UTC midnight, attributed to start date.
        self.assertEqual(sessions[103]["session_start_date"], "2021-01-26")
        self.assertTrue(sessions[103]["converted"])
        self.assertEqual(sessions[103]["revenue"], 25.0)
        # Unknown attribution, not first-touch.
        self.assertEqual(sessions[101]["source"], "unknown")

    def test_consent_empty_excluded(self):
        store = self._events()
        self.assertEqual(len(store.rows("silver.ga4_sessions")), 5)
        dq = run_dq(store, "google_merchandise_store")
        self.assertEqual(dq["empty_user_pseudo_id"], 1)
        self.assertEqual(dq["suspected_duplicates"], 1)
        self.assertTrue(dq["passed"])


class TestGold(unittest.TestCase):
    def test_funnel_strict_timestamp(self):
        store = TableStore()
        run_pipeline(store, SEED_SITES[0], google_site_landing(), "2021-01-25", "2021-01-27")
        rows = {r["session_start_date"]: r for r in store.rows("gold.agg_funnel_daily")}
        # 2021-01-26: session 102 same-timestamp cart excluded, 103 counted.
        self.assertEqual(rows["2021-01-26"]["add_to_cart_sessions"], 1)
        self.assertEqual(rows["2021-01-25"]["purchase_sessions"], 1)

    def test_conversion_rate(self):
        store = TableStore()
        run_pipeline(store, SEED_SITES[0], google_site_landing(), "2021-01-25", "2021-01-27")
        traffic = {r["day"]: r for r in store.rows("gold.agg_daily_web_traffic")}
        self.assertEqual(traffic["2021-01-25"]["conversion_rate"], 0.5)
        self.assertEqual(traffic["2021-01-27"]["revenue"], 25.0)

    def test_second_site_no_hardcoding(self):
        store = TableStore()
        site = SiteConfig(site_id="fake_second_portal", display_name="Fake",
                          source_type="ga4_bigquery_export", source_dataset="synthetic",
                          timezone="Australia/Sydney", currency="AUD")
        run_pipeline(store, site, second_site_landing(), "2021-01-25", "2021-01-27")
        self.assertEqual(store.count("silver.ga4_sessions"), 2)
        self.assertTrue(all(r["site_id"] == "fake_second_portal"
                            for r in store.rows("gold.agg_daily_web_traffic")))


if __name__ == "__main__":
    unittest.main()
