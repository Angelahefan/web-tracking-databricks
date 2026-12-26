"""Regression: Databricks Spark SQL has no max_if/min_if/sum_if.

2026-12-26 Job run failed UNRESOLVED_ROUTINE max_if in
silver_sessions. Conditional aggregates must use standard
sum/max/min(CASE WHEN ... END) forms in every task SQL.
"""
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
TASKS = sorted((ROOT / "src/web_tracking/tasks").glob("*.py"))
IF_AGGREGATE = re.compile(r"\b(count_if|max_if|min_if|sum_if)\s*\(")


class TestNoIfAggregates(unittest.TestCase):
    def test_no_if_aggregates_in_tasks(self):
        self.assertTrue(TASKS)
        for path in TASKS:
            with self.subTest(path=path.name):
                self.assertIsNone(
                    IF_AGGREGATE.search(path.read_text()),
                    f"{path.name} uses a *_if aggregate unsupported "
                    "by Databricks Spark SQL",
                )


if __name__ == "__main__":
    unittest.main()
