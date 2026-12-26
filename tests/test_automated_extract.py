"""Mock BigQuery/S3 tests for automated extract. No cloud calls."""

import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from web_tracking.automated_extract import (  # noqa: E402
    extract_one, load_sites, plan_backfill, plan_scheduled, run_plans)
from web_tracking.config import SiteConfig  # noqa: E402

SITE = SiteConfig(site_id="google_merchandise_store", display_name="GMS",
                  source_type="ga4_bigquery_export",
                  source_dataset="bigquery-public-data.ga4_obfuscated_sample_ecommerce",
                  timezone="America/Los_Angeles")
EVENT = {"event_timestamp": 1611532800123456, "event_name": "page_view",
         "user_pseudo_id": "u1", "event_params": [], "items": [], "user_properties": []}


class FakeTable:
    def __init__(self, n):
        self.num_rows = n


class FakeJob:
    def __init__(self, rows):
        self.rows = rows

    def result(self, page_size=1000):
        return iter(self.rows)


class FakeBQ:
    def __init__(self, rows, num_rows=None):
        self.rows = rows
        self.num_rows = len(rows) if num_rows is None else num_rows
        self.queried = []

    def get_table(self, table):
        self.queried.append(table)
        return FakeTable(self.num_rows)

    def query(self, sql):
        return FakeJob(self.rows)


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self.objects[(Bucket, Key)] = Body
        return {}


class TestAutomatedExtract(unittest.TestCase):
    def test_backfill_plan_historical(self):
        plans = plan_backfill([SITE], None, "2021-01-25", "2021-01-27")
        self.assertEqual([p.event_date for p in plans],
                         ["2021-01-25", "2021-01-26", "2021-01-27"])
        self.assertEqual(plans[0].key,
                         "asx_dev/web-tracking/landing/site_id=google_merchandise_store/"
                         "event_date=2021-01-25/events.jsonl")
        self.assertTrue(plans[0].table.endswith("events_20210125"))

    def test_scheduled_plan_yesterday_plus_late_rerun(self):
        # 2026-12-25 03:00 UTC = 2026-12-24 evening in Los Angeles.
        plans = plan_scheduled([SITE], datetime(2026, 12, 25, 3, 0, tzinfo=timezone.utc))
        self.assertEqual([p.event_date for p in plans], ["2026-12-22", "2026-12-23"])

    def test_extract_uploads_jsonl_and_overwrites_same_key(self):
        plan = plan_backfill([SITE], None, "2021-01-25", "2021-01-25")[0]
        s3 = FakeS3()
        r1 = extract_one(plan, FakeBQ([EVENT, EVENT]), s3)
        r2 = extract_one(plan, FakeBQ([EVENT, EVENT]), s3)  # idempotent re-run
        self.assertEqual(len(s3.objects), 1)
        self.assertEqual(r1["rows"], 2)
        self.assertEqual(r1["sha256"], r2["sha256"])
        lines = list(s3.objects.values())[0].decode().strip().split("\n")
        self.assertEqual(json.loads(lines[0])["event_timestamp"], 1611532800123456)

    def test_row_count_mismatch_fails_before_upload(self):
        plan = plan_backfill([SITE], None, "2021-01-25", "2021-01-25")[0]
        s3 = FakeS3()
        with self.assertRaises(RuntimeError):
            extract_one(plan, FakeBQ([EVENT], num_rows=41718), s3)
        self.assertEqual(s3.objects, {})

    def test_nesting_loss_fails_before_upload(self):
        bad = dict(EVENT, event_params="flattened")
        plan = plan_backfill([SITE], None, "2021-01-25", "2021-01-25")[0]
        s3 = FakeS3()
        with self.assertRaises(ValueError):
            extract_one(plan, FakeBQ([bad]), s3)
        self.assertEqual(s3.objects, {})

    def test_run_plans_multi_site(self):
        other = SiteConfig(site_id="fake_second_portal", display_name="Fake",
                           source_type="ga4_bigquery_export",
                           source_dataset="proj.ds", timezone="Australia/Sydney")
        plans = plan_backfill([SITE, other], "all", "2021-01-25", "2021-01-25")
        s3 = FakeS3()
        results = run_plans(plans, FakeBQ([EVENT]), s3)
        self.assertEqual(len(results), 2)
        self.assertEqual(len(s3.objects), 2)

    def test_load_sites_config(self):
        sites = load_sites(Path(__file__).resolve().parents[1] / "config/sites.json")
        self.assertEqual([s.site_id for s in sites], ["google_merchandise_store"])


if __name__ == "__main__":
    unittest.main()
