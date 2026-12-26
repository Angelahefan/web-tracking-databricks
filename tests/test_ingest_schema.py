"""Regression: BigQuery JSON encodes INT64 as strings (2026-12-26 run:
DELTA_FAILED_TO_MERGE_FIELDS event_timestamp Long vs String).

No Spark in the sandbox, so this checks the ingest expressions statically
against the setup table: every BIGINT field must be cast, and the selected
columns must match setup order.
"""
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
INGEST = (ROOT / "src/web_tracking/tasks/ingest.py").read_text()
SETUP = (ROOT / "setup/setup_unity_catalog.sql").read_text()

BIGINT_CASTS = [
    "cast(event_timestamp as bigint)",
    "cast(x.value.int_value as bigint)",          # event_params + user_properties
    "cast(x.value.set_timestamp_micros as bigint)",
    "cast(ecommerce.total_item_quantity as bigint)",
    "cast(ecommerce.unique_items as bigint)",
    "cast(x.quantity as bigint)",                  # items
]


class IngestSchemaTest(unittest.TestCase):
    def test_all_bigint_fields_cast(self):
        for cast in BIGINT_CASTS:
            self.assertIn(cast, INGEST)
        # int_value appears in both event_params and user_properties
        self.assertEqual(INGEST.count("cast(x.value.int_value as bigint)"), 2)

    def test_bronze_columns_match_setup_order(self):
        bronze = SETUP.split("ga4_events_raw (")[1].split(") USING DELTA")[0]
        setup_cols = re.findall(r"^  (\w+) ", bronze, re.M)
        expr_cols = re.findall(r'\("(\w+)",', INGEST.split("BRONZE_EXPRESSIONS")[1]
                               .split("BRONZE_COLUMNS")[0])
        selected = ["site_id", "event_date"] + expr_cols + ["_ingested_at", "_source_file"]
        self.assertEqual(selected, setup_cols)


if __name__ == "__main__":
    unittest.main()
