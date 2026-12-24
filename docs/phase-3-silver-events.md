# Phase 3 — Silver events

Goal: `silver.ga4_events`, one flat row per event.

## Steps
1. Flatten: event_ts from event_timestamp microseconds (UTC), event_name, user_pseudo_id, user_id (kept, empty in sample).
2. Extract event_params by key: ga_session_id, ga_session_number, session_engaged, page_location, page_title, source, medium.
3. Flatten device.category, geo.country, traffic_source, ecommerce.transaction_id, purchase revenue (USD field verified in Phase 0).
4. Do not explode items in v1.
5. Consent-empty user_pseudo_id: keep rows, flag them, count separately in DQ.
6. Suspected-duplicate report: (site_id, user_pseudo_id, event_timestamp, event_name) duplicate rate. Report only, never silently drop.
7. Tests: param extraction, timestamp conversion, null handling.

## Acceptance
- Silver row count = Bronze row count per site/date.
- Duplicate rate and empty-ID count reported.

### Rerun rule
- Atomically replace Silver Events for the selected site_id + event_date; never append on rerun. Preserve original event_timestamp microseconds for funnel ordering.
