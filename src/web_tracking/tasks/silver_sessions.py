"""Task 3: Silver events -> silver.ga4_sessions (site window replace)."""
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

from web_tracking.tasks.common import CATALOG, parse_args, spark


def main():
    args = parse_args()
    sp = spark()
    tz = sp.sql(f"SELECT timezone FROM {CATALOG}.ops.web_site_config "
                f"WHERE site_id = '{args.site_id}'").first()[0]
    sp.sql(f"DELETE FROM {CATALOG}.silver.ga4_sessions WHERE site_id = '{args.site_id}'")
    sp.sql(f"""
    INSERT INTO {CATALOG}.silver.ga4_sessions
    SELECT site_id, user_pseudo_id, ga_session_id,
           CAST(from_utc_timestamp(min(event_ts), '{tz}') AS DATE) AS session_start_date,
           min(event_ts), max(event_ts),
           (max(event_timestamp) - min(event_timestamp)) / 1000000.0,
           count_if(event_name = 'page_view'), count(*),
           max(session_engaged) = 1,
           min_by(page_location, event_timestamp),
           coalesce(max_if(source, event_name = 'session_start'), 'unknown'),
           coalesce(max_if(medium, event_name = 'session_start'), 'unknown'),
           count_if(event_name = 'purchase') > 0,
           count_if(event_name = 'purchase'),
           coalesce(sum_if(purchase_revenue, event_name = 'purchase'), 0.0)
    FROM {CATALOG}.silver.ga4_events
    WHERE site_id = '{args.site_id}'
      AND user_pseudo_id IS NOT NULL AND ga_session_id IS NOT NULL
    GROUP BY site_id, user_pseudo_id, ga_session_id
    """)


if __name__ == "__main__":
    main()
