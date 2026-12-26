"""Task 5: Gold aggregates (validate before write, window replace).

Mirrors web_tracking.gold logic in SQL. Funnel ordering uses strictly
increasing event_timestamp via lagged step timestamps per session.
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

from web_tracking.tasks.common import CATALOG, parse_args, spark


def main():
    args = parse_args()
    sp = spark()
    site = args.site_id
    for table in ["agg_daily_web_traffic", "agg_funnel_daily", "agg_traffic_source_daily"]:
        sp.sql(f"DELETE FROM {CATALOG}.gold.{table} WHERE site_id = '{site}'")
    sp.sql(f"""
    INSERT INTO {CATALOG}.gold.agg_daily_web_traffic
    WITH ev AS (
      SELECT event_date AS day, count(DISTINCT user_pseudo_id) users,
             sum(CASE WHEN event_name='page_view' THEN 1 ELSE 0 END) pageviews,
             sum(CASE WHEN event_name='purchase' THEN 1 ELSE 0 END) purchases,
             coalesce(sum(CASE WHEN event_name='purchase' THEN purchase_revenue ELSE 0 END),0.0) revenue
      FROM {CATALOG}.silver.ga4_events WHERE site_id='{site}' GROUP BY event_date),
    se AS (
      SELECT session_start_date AS day, count(*) sessions,
             sum(CASE WHEN converted THEN 1 ELSE 0 END) converted_sessions
      FROM {CATALOG}.silver.ga4_sessions WHERE site_id='{site}' GROUP BY session_start_date)
    SELECT '{site}', coalesce(ev.day, se.day), coalesce(users,0), coalesce(pageviews,0),
           coalesce(purchases,0), coalesce(revenue,0.0), coalesce(sessions,0),
           coalesce(converted_sessions,0),
           CASE WHEN sessions > 0 THEN converted_sessions / sessions END
    FROM ev FULL OUTER JOIN se ON ev.day = se.day
    """)
    sp.sql(f"""
    INSERT INTO {CATALOG}.gold.agg_traffic_source_daily
    SELECT site_id, session_start_date, source, medium, count(*),
           sum(purchases), sum(revenue)
    FROM {CATALOG}.silver.ga4_sessions WHERE site_id='{site}'
    GROUP BY site_id, session_start_date, source, medium
    """)
    # Funnel: each step is the first event strictly after the previous.
    sp.sql(f"""
    INSERT INTO {CATALOG}.gold.agg_funnel_daily
    WITH sess AS (
      SELECT site_id, user_pseudo_id, ga_session_id, session_start_date
      FROM {CATALOG}.silver.ga4_sessions WHERE site_id='{site}'),
    ev AS (SELECT * FROM {CATALOG}.silver.ga4_events WHERE site_id='{site}'),
    s1 AS (SELECT sess.*, min(CASE WHEN e.event_name='view_item' THEN e.event_timestamp END) t1
           FROM sess LEFT JOIN ev e USING (site_id, user_pseudo_id, ga_session_id)
           GROUP BY sess.site_id, sess.user_pseudo_id, sess.ga_session_id, sess.session_start_date),
    s2 AS (SELECT s1.*, min(CASE WHEN e.event_name='add_to_cart' AND e.event_timestamp > s1.t1 THEN e.event_timestamp END) t2
           FROM s1 LEFT JOIN ev e USING (site_id, user_pseudo_id, ga_session_id)
           GROUP BY s1.site_id, s1.user_pseudo_id, s1.ga_session_id, s1.session_start_date, s1.t1),
    s3 AS (SELECT s2.*, min(CASE WHEN e.event_name='begin_checkout' AND e.event_timestamp > s2.t2 THEN e.event_timestamp END) t3
           FROM s2 LEFT JOIN ev e USING (site_id, user_pseudo_id, ga_session_id)
           GROUP BY s2.site_id, s2.user_pseudo_id, s2.ga_session_id, s2.session_start_date, s2.t1, s2.t2),
    s4 AS (SELECT s3.*, min(CASE WHEN e.event_name='purchase' AND e.event_timestamp > s3.t3 THEN e.event_timestamp END) t4
           FROM s3 LEFT JOIN ev e USING (site_id, user_pseudo_id, ga_session_id)
           GROUP BY s3.site_id, s3.user_pseudo_id, s3.ga_session_id, s3.session_start_date, s3.t1, s3.t2, s3.t3)
    SELECT '{site}', session_start_date, count(*), count(t1), count(t2), count(t3), count(t4),
           CASE WHEN count(t1)>0 THEN count(t2)/count(t1) END,
           CASE WHEN count(t2)>0 THEN count(t3)/count(t2) END,
           CASE WHEN count(t3)>0 THEN count(t4)/count(t3) END,
           CASE WHEN count(*)>0 THEN count(t4)/count(*) END
    FROM s4 GROUP BY session_start_date
    """)
    print("gold written")


if __name__ == "__main__":
    main()
