# Phase 5 — Gold aggregates

Goal: three Gold tables, validated before write.

## Tables
1. `agg_daily_web_traffic`: per site/day — users (distinct user_pseudo_id), sessions (by start date), pageviews, purchases (purchase event rows), revenue (sum purchase_revenue_in_usd on purchase events), converted sessions = sessions with >=1 purchase event, conversion rate = converted sessions / sessions (NULL when zero); event metrics use event_date, session metrics use session-start date.
2. `agg_funnel_daily`: per site/session-start day — ordered funnel view_item -> add_to_cart -> begin_checkout -> purchase, steps in timestamp order, strictly increasing event_timestamp; equal timestamps do not establish step order; reached counts, adjacent and cumulative conversion.
3. `agg_traffic_source_daily`: per site/day/source/medium — sessions, purchases, revenue. All metrics use session-start date and Silver Sessions source/medium, purchases and revenue. Simplified attribution, stated in README.

## Rules
- Repeated/missing transaction_id reported in DQ, not silently deduplicated in v1.
- Gold task validates event-date traffic purchase counts/revenue against Silver Events; validates traffic-source purchase counts/revenue against Silver Sessions by session-start date before writing.
- Atomically replace the selected site's 3-day Gold window on rerun; do not append.
- No FX conversion; revenue in USD as landed.

## Acceptance
- Daily traffic Gold event-date revenue = Silver purchase-event revenue by event_date.
- Traffic-source Gold session-start-date revenue = Silver Sessions revenue by session-start date.
- Converted sessions <= sessions; conversion rate between 0 and 1 when defined.
- Funnel counts non-increasing step to step.
