"""Masking at Bronze ingest: raw IDs/query strings never reach Bronze."""
import hashlib
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from synthetic_data import google_site_landing

from web_tracking.bronze import ingest_events
from web_tracking.config import SEED_SITES
from web_tracking.masking import (
    DEV_DEFAULT_SALT,
    extract_utm,
    hash_identifier,
    mask_event,
    sql_hash_expr,
    strip_url_query,
)
from web_tracking.pipeline import run_pipeline
from web_tracking.store import TableStore
from web_tracking.tasks.bronze_schema import bronze_expressions

EVENT = {
    "event_name": "page_view",
    "user_pseudo_id": "123456789.987654321",
    "user_id": "customer-42",
    "event_params": [
        {"key": "page_location",
         "value": {"string_value": "https://shop.example/cart?email=a@b.com&utm_source=google&utm_medium=cpc&utm_campaign=spring%20sale#top"}},
        {"key": "page_title", "value": {"string_value": "Cart? Really"}},
    ],
    "geo": {"continent": "Oceania", "country": "Australia",
            "region": "Victoria", "city": "Melbourne"},
}


class TestMaskingPrimitives(unittest.TestCase):
    def test_hash_is_salted_sha256(self):
        expected = hashlib.sha256(
            f"{DEV_DEFAULT_SALT}:123456789.987654321".encode()).hexdigest()
        self.assertEqual(hash_identifier("123456789.987654321"), expected)
        self.assertEqual(len(expected), 64)

    def test_hash_deterministic_and_salt_sensitive(self):
        self.assertEqual(hash_identifier("u1", "s1"), hash_identifier("u1", "s1"))
        self.assertNotEqual(hash_identifier("u1", "s1"), hash_identifier("u1", "s2"))
        self.assertNotEqual(hash_identifier("u1"), hash_identifier("u2"))

    def test_empty_id_stays_none(self):
        self.assertIsNone(hash_identifier(""))
        self.assertIsNone(hash_identifier(None))

    def test_strip_url_query_and_fragment(self):
        self.assertEqual(strip_url_query("https://x.example/a?b=1#c"),
                         "https://x.example/a")
        self.assertEqual(strip_url_query("/home"), "/home")
        self.assertIsNone(strip_url_query(None))

    def test_sql_expr_matches_python_semantics(self):
        expr = sql_hash_expr("user_pseudo_id", salt="s'1")
        self.assertIn("sha2(concat('s''1', ':', user_pseudo_id), 256)", expr)
        self.assertIn("nullif(user_pseudo_id, '') IS NULL", expr)


class TestExtractUtm(unittest.TestCase):
    def test_extract_and_absent(self):
        self.assertEqual(
            extract_utm("https://x.example/?utm_source=a&utm_campaign=b&email=e"),
            {"utm_source": "a", "utm_medium": None, "utm_campaign": "b"})
        self.assertEqual(extract_utm("https://x.example/home"),
                         {"utm_source": None, "utm_medium": None,
                          "utm_campaign": None})
        self.assertEqual(extract_utm(None)["utm_source"], None)


class TestMaskEvent(unittest.TestCase):
    def test_bronze_row_has_no_raw_values(self):
        row = mask_event(EVENT)
        self.assertNotIn("123456789", str(row))
        self.assertNotIn("customer-42", str(row))
        self.assertNotIn("a@b.com", str(row))
        self.assertEqual(row["user_pseudo_id"],
                         hash_identifier("123456789.987654321"))
        page = row["event_params"][0]["value"]["string_value"]
        self.assertEqual(page, "https://shop.example/cart")
        # UTM extracted before stripping; other query values gone.
        self.assertEqual(row["utm_source"], "google")
        self.assertEqual(row["utm_medium"], "cpc")
        self.assertEqual(row["utm_campaign"], "spring sale")
        # Other params untouched, geo reduced, input not mutated.
        self.assertEqual(row["event_params"][1]["value"]["string_value"],
                         "Cart? Really")
        self.assertEqual(row["geo"]["country"], "Australia")
        self.assertIsNone(row["geo"]["region"])
        self.assertIsNone(row["geo"]["city"])
        self.assertEqual(EVENT["user_pseudo_id"], "123456789.987654321")


class TestBronzeIngestMasking(unittest.TestCase):
    def test_ingest_masks_and_silver_inherits(self):
        store = TableStore()
        run_pipeline(store, SEED_SITES[0], google_site_landing(),
                     "2021-01-25", "2021-01-27")
        bronze_ids = {r["user_pseudo_id"]
                      for r in store.rows("bronze.ga4_events_raw")}
        silver_ids = {r["user_pseudo_id"]
                      for r in store.rows("silver.ga4_events")}
        # Same hashed IDs Bronze -> Silver (no double hashing), raw gone.
        self.assertEqual(bronze_ids, silver_ids)
        self.assertNotIn("u1", bronze_ids)
        self.assertTrue(all(len(i) == 64 for i in bronze_ids if i))
        # Consent-empty ID stays empty and is still excluded from sessions.
        self.assertIn(None, bronze_ids)
        self.assertEqual(len(store.rows("silver.ga4_sessions")), 5)

    def test_ingest_events_masks_page_location(self):
        store = TableStore()
        ingest_events(store, "s", "2021-01-25", [EVENT], "f")
        row = store.rows("bronze.ga4_events_raw")[0]
        self.assertNotIn("?", row["event_params"][0]["value"]["string_value"])


class TestBronzeSchemaMasking(unittest.TestCase):
    def test_spark_expressions_mask(self):
        schema = {
            "user_pseudo_id": "string", "user_id": "string",
            "event_params": ("array", {"key": "string", "value": {
                "string_value": "string", "int_value": "string"}}),
            "geo": {"continent": "string", "country": "string",
                    "region": "string", "city": "string"},
        }
        exprs = dict(bronze_expressions(schema))
        self.assertIn("sha2(concat(", exprs["user_pseudo_id"])
        self.assertIn("sha2(concat(", exprs["user_id"])
        self.assertIn("x.key = 'page_location'", exprs["event_params"])
        self.assertIn("split_part(split_part(x.value.string_value, '?', 1), '#', 1)",
                      exprs["event_params"])
        self.assertIn("'region', cast(null as string)", exprs["geo"])
        self.assertIn("'city', cast(null as string)", exprs["geo"])
        self.assertIn("'country', cast(geo.country as string)", exprs["geo"])
        self.assertIn("try_parse_url(p.value.string_value, 'QUERY', 'utm_source')",
                      exprs["utm_source"])
        self.assertIn("'utm_campaign'", exprs["utm_campaign"])

    def test_missing_id_column_stays_typed_null(self):
        exprs = dict(bronze_expressions({"event_name": "string"}))
        self.assertEqual(exprs["user_pseudo_id"], "cast(null as string)")
        self.assertEqual(exprs["utm_source"], "cast(null as string)")


class TestClassificationRegistry(unittest.TestCase):
    def test_setup_sql_seeds_every_classified_field(self):
        from pathlib import Path

        from web_tracking.masking import DATA_CLASSIFICATION

        sql = (Path(__file__).parent.parent
               / "setup" / "setup_unity_catalog.sql").read_text()
        self.assertIn("ops.data_classification", sql)
        for field, sensitivity, method in DATA_CLASSIFICATION:
            self.assertIn(f"'{field}'", sql)
            self.assertIn(f"'{sensitivity}'", sql)
            self.assertIn(f"'{method}'", sql)


if __name__ == "__main__":
    unittest.main()
