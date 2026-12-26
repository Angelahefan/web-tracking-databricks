"""Regression: BigQuery JSON export quirks (2026-12-26 Databricks runs).

1. INT64 encoded as strings -> DELTA_FAILED_TO_MERGE_FIELDS
   event_timestamp Long vs String. Every BIGINT field must be cast.
2. All-null fields omitted at any nesting level ->
   FIELD_NOT_FOUND refund_value_in_usd in ecommerce. Missing nested
   fields must become typed NULLs, never field references.

bronze_schema is pure Python, so these run without Spark.
"""
import pathlib
import re
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from web_tracking.tasks.bronze_schema import BRONZE_COLUMNS, bronze_expressions

SETUP = (ROOT / "setup/setup_unity_catalog.sql").read_text()

# Source schema as inferred from the real 2021-01-25 export: ecommerce
# has no refund/shipping fields, user_id/traffic_source absent, several
# nested fields missing.
REAL_SCHEMA = {
    "event_timestamp": "string",
    "event_name": "string",
    "user_pseudo_id": "string",
    "event_params": ("array", {"key": "string", "value": {
        "string_value": "string", "int_value": "string"}}),
    "user_properties": ("array", {"key": "string", "value": {
        "string_value": "string", "int_value": "string",
        "set_timestamp_micros": "string"}}),
    "device": {"category": "string", "operating_system": "string"},
    "geo": {"country": "string"},
    "ecommerce": {k: "string" for k in [
        "purchase_revenue", "purchase_revenue_in_usd", "tax_value",
        "tax_value_in_usd", "total_item_quantity", "transaction_id",
        "unique_items"]},
    "items": ("array", {"item_id": "string", "quantity": "string"}),
}


class IngestSchemaTest(unittest.TestCase):
    def setUp(self):
        self.exprs = dict(bronze_expressions(REAL_SCHEMA))

    def test_missing_nested_fields_are_typed_nulls_not_references(self):
        ecommerce = self.exprs["ecommerce"]
        self.assertIn("'refund_value_in_usd', cast(null as double)", ecommerce)
        self.assertIn("'shipping_value_in_usd', cast(null as double)", ecommerce)
        self.assertNotIn("ecommerce.refund_value_in_usd", ecommerce)
        self.assertNotIn("ecommerce.shipping_value_in_usd", ecommerce)
        # device.web_info / mobile_brand_name, geo fields, items fields,
        # event_params value float/double
        self.assertIn("'web_info', cast(null as struct<browser:string>)",
                      self.exprs["device"])
        self.assertIn("'mobile_brand_name', cast(null as string)",
                      self.exprs["device"])
        self.assertIn("'continent', cast(null as string)", self.exprs["geo"])
        self.assertIn("'item_name', cast(null as string)", self.exprs["items"])
        self.assertIn("'float_value', cast(null as float)",
                      self.exprs["event_params"])

    def test_missing_top_level_columns_are_typed_nulls(self):
        self.assertEqual(self.exprs["user_id"], "cast(null as string)")
        self.assertEqual(
            self.exprs["traffic_source"],
            "cast(null as struct<name:string,medium:string,source:string>)")

    def test_all_bigint_fields_cast(self):
        joined = " ".join(self.exprs.values())
        for cast in ["cast(event_timestamp as bigint)",
                     "cast(x.value.int_value as bigint)",
                     "cast(x.value.set_timestamp_micros as bigint)",
                     "cast(ecommerce.total_item_quantity as bigint)",
                     "cast(ecommerce.unique_items as bigint)",
                     "cast(x.quantity as bigint)"]:
            self.assertIn(cast, joined)
        # int_value in both event_params and user_properties
        self.assertEqual(joined.count("cast(x.value.int_value as bigint)"), 2)

    def test_bronze_columns_match_setup_order(self):
        bronze = SETUP.split("ga4_events_raw (")[1].split(") USING DELTA")[0]
        setup_cols = re.findall(r"^  (\w+) ", bronze, re.MULTILINE)
        self.assertEqual(BRONZE_COLUMNS, setup_cols)
        self.assertEqual([name for name, _ in bronze_expressions(REAL_SCHEMA)],
                         setup_cols[2:-2])

    def test_full_schema_references_every_field(self):
        # When nothing is missing, no typed NULLs are emitted.
        full = {
            "event_timestamp": "bigint", "event_name": "string",
            "user_pseudo_id": "string", "user_id": "string",
            "event_params": ("array", {"key": "string", "value": {
                "string_value": "string", "int_value": "bigint",
                "float_value": "float", "double_value": "double"}}),
            "user_properties": ("array", {"key": "string", "value": {
                "string_value": "string", "int_value": "bigint",
                "float_value": "float", "double_value": "double",
                "set_timestamp_micros": "bigint"}}),
            "device": {"category": "string", "mobile_brand_name": "string",
                       "operating_system": "string",
                       "web_info": {"browser": "string"}},
            "geo": {"continent": "string", "country": "string",
                    "region": "string", "city": "string"},
            "traffic_source": {"name": "string", "medium": "string",
                               "source": "string"},
            "ecommerce": {k: "double" for k in [
                "total_item_quantity", "purchase_revenue_in_usd",
                "purchase_revenue", "refund_value_in_usd",
                "shipping_value_in_usd", "tax_value_in_usd",
                "unique_items", "transaction_id"]},
            "items": ("array", {k: "string" for k in [
                "item_id", "item_name", "item_brand", "item_variant",
                "item_category", "price_in_usd", "price", "quantity",
                "item_revenue_in_usd"]}),
        }
        for name, expr in bronze_expressions(full):
            if name == "geo":
                # Masking: region/city are nulled at ingest by design.
                self.assertIn("'region', cast(null as string)", expr)
                self.assertIn("'city', cast(null as string)", expr)
                continue
            self.assertNotIn("cast(null", expr, name)


if __name__ == "__main__":
    unittest.main()
