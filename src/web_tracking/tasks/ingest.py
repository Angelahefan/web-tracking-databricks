"""Task 1: landing JSONL -> bronze.ga4_events_raw (site/date replace)."""
import os, sys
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

from web_tracking.tasks.common import CATALOG, LANDING_BASE, date_list, parse_args, replace_where, spark


def main():
    args = parse_args()
    sp = spark()
    for day in date_list(args.event_date, args.end_date):
        path = f"{LANDING_BASE}/site_id={args.site_id}/event_date={day}/events.jsonl"
        df = (sp.read.json(path)
              .withColumn("site_id", F.lit(args.site_id))
              .withColumn("event_date", F.to_date(F.lit(day)))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.lit(path)))
        replace_where(df, f"{CATALOG}.bronze.ga4_events_raw",
                      f"site_id = '{args.site_id}' AND event_date = DATE '{day}'")
        print(day, df.count())


if __name__ == "__main__":
    main()
