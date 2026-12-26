"""Task 2: Bronze -> silver.ga4_events (event_params by key).

Identifiers/page_location are already masked at Bronze ingest;
no re-hashing here (that would break Bronze/Silver consistency).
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

from web_tracking.tasks.common import CATALOG, date_list, parse_args, spark


def param(key, cast="STRING"):
    return (f"CAST(get(transform(filter(event_params, p -> p.key = '{key}'), "
            f"p -> coalesce(p.value.string_value, CAST(p.value.int_value AS STRING), "
            f"CAST(p.value.double_value AS STRING))), 0) AS {cast})")


def main():
    args = parse_args()
    sp = spark()
    for day in date_list(args.event_date, args.end_date):
        sp.sql(f"DELETE FROM {CATALOG}.silver.ga4_events "
               f"WHERE site_id = '{args.site_id}' AND event_date = DATE '{day}'")
        sp.sql(f"""
        INSERT INTO {CATALOG}.silver.ga4_events
          (site_id, event_date, event_timestamp, event_ts, event_name,
           user_pseudo_id, user_id, ga_session_id, ga_session_number,
           session_engaged, page_location, page_title, source, medium,
           utm_source, utm_medium, utm_campaign, device_category,
           country, transaction_id, purchase_revenue, has_user_pseudo_id)
        SELECT site_id, event_date, event_timestamp,
               timestamp_micros(event_timestamp) AS event_ts,
               event_name, nullif(user_pseudo_id, '') AS user_pseudo_id, user_id,
               {param('ga_session_id', 'BIGINT')} AS ga_session_id,
               {param('ga_session_number', 'BIGINT')} AS ga_session_number,
               {param('session_engaged', 'BIGINT')} AS session_engaged,
               {param('page_location')} AS page_location,
               {param('page_title')} AS page_title,
               traffic_source.source AS source,
               traffic_source.medium AS medium,
               utm_source, utm_medium, utm_campaign,
               device.category AS device_category,
               geo.country AS country,
               ecommerce.transaction_id AS transaction_id,
               ecommerce.purchase_revenue_in_usd AS purchase_revenue,
               user_pseudo_id IS NOT NULL AND user_pseudo_id <> '' AS has_user_pseudo_id
        FROM {CATALOG}.bronze.ga4_events_raw
        WHERE site_id = '{args.site_id}' AND event_date = DATE '{day}'
        """)
        # Slice replace: delete then insert (atomicity caveat in
        # docs/reviews/phase-6-review.md).


if __name__ == "__main__":
    main()
