"""Shared helpers for Databricks Spark tasks.

These run only in Databricks (serverless). They are not executed in
the sandbox; the pure-Python modules in web_tracking carry the tested
transformation logic and these tasks mirror them in Spark.
"""

from __future__ import annotations

import argparse

CATALOG = "asx_dev"
LANDING_BASE = "s3://databricks-stock-stream/asx_dev/web-tracking/landing"


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--site-id", required=True)
    p.add_argument("--event-date", required=True)
    p.add_argument("--end-date", required=True)
    return p.parse_args()


def spark():
    from pyspark.sql import SparkSession

    return SparkSession.active() or SparkSession.builder.getOrCreate()


def date_list(start: str, end: str) -> list[str]:
    from datetime import date, timedelta

    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def replace_where(df, table: str, condition: str) -> None:
    """Atomic Delta slice replace. Verify replaceWhere on serverless in
    Phase 2/6; fallback is overwrite with partition filter."""
    (df.write.format("delta").mode("overwrite")
     .option("replaceWhere", condition).saveAsTable(table))
