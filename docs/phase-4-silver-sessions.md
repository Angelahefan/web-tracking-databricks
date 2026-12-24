# Phase 4 — Silver sessions

Goal: `silver.ga4_sessions`, one row per (site_id, user_pseudo_id, ga_session_id).

## Steps
1. Group Silver events by session key. Exclude empty user_pseudo_id and missing ga_session_id (counted in DQ).
2. Per session: start/end, duration, pageviews, event count, engaged flag, landing page, source/medium, converted flag, revenue.
3. Session attributed to start date in site timezone (from web_site_config).
4. Sessions may span midnight: atomically replace the site's sessions derived from the full 3-day loaded window after any reload; do not append.
5. Boundary limitation documented: sessions crossing first/last loaded day may be incomplete.
6. Tests: session aggregation, midnight-spanning session, timezone attribution.

## Acceptance
- Sessions <= events, no negative durations.
- Spot-check one session against its raw events.

### Session attribution
- Use source/medium from session_start event_params when present; otherwise `unknown`. Do not use first-touch traffic_source as session attribution.
