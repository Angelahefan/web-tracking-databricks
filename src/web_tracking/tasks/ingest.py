"""Task 1: landing JSONL -> bronze.ga4_events_raw (site/date replace, masked).

BigQuery JSON export encodes INT64 as strings and omits all-null
fields at any nesting level; bronze_schema builds schema-aware
expressions from df.schema (casts + typed NULLs for missing fields).
Only the setup-table columns are selected, in setup order; extra
GA4 fields are dropped. Masking (salted hash of user_pseudo_id/
user_id, page_location query stripped, geo region/city nulled) is
applied in the alignment expressions, so Bronze never stores the
original identifiers. Salt: WEB_TRACKING_MASK_SALT env/secret.
"""
import os
import sys

_d = os.getcwd()
while True:
    if os.path.isdir(os.path.join(_d, "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "src")); break
    if os.path.isdir(os.path.join(_d, "files", "src", "web_tracking")):
        sys.path.insert(0, os.path.join(_d, "files", "src")); break
    _parent = os.path.dirname(_d)
    if _parent == _d: break
    _d = _parent

from pyspark.sql import functions as F

from web_tracking.tasks.bronze_schema import bronze_expressions
from web_tracking.tasks.common import CATALOG, LANDING_BASE, date_list, parse_args, replace_where, spark


def align_bronze(df, site_id, day, path):
    """Select setup columns in order, casting BQ string INT64s to bigint
    and emitting typed NULLs for fields absent from the JSON schema."""
    cols = [F.lit(site_id).alias("site_id"),
            F.to_date(F.lit(day)).alias("event_date")]
    cols += [F.expr(expr).alias(name)
             for name, expr in bronze_expressions(df.schema)]
    cols.append(F.current_timestamp().alias("_ingested_at"))
    cols.append(F.lit(path).alias("_source_file"))
    return df.select(*cols)


def main():
    args = parse_args()
    sp = spark()
    for day in date_list(args.event_date, args.end_date):
        path = f"{LANDING_BASE}/site_id={args.site_id}/event_date={day}/events.jsonl"
        df = align_bronze(sp.read.json(path), args.site_id, day, path)
        replace_where(df, f"{CATALOG}.bronze.ga4_events_raw",
                      f"site_id = '{args.site_id}' AND event_date = DATE '{day}'")
        print("masking-v2", day, df.count())


if __name__ == "__main__":
    main()
