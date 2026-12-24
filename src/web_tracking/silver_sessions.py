"""Phase 4: Silver events -> Silver sessions (one row per session)."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

SILVER_SESSIONS_TABLE = "silver.ga4_sessions"


def build_sessions(events: list[dict], site_timezone: str) -> list[dict]:
    """Group events into sessions for one site.

    Excludes consent-empty user_pseudo_id and missing ga_session_id.
    Source/medium come from session_start event_params, else 'unknown';
    first-touch traffic_source is never used as session attribution.
    Session date is the start date in the site timezone.
    """
    tz = ZoneInfo(site_timezone)
    groups: dict[tuple, list[dict]] = {}
    for e in events:
        if not e.get("user_pseudo_id") or e.get("ga_session_id") is None:
            continue
        key = (e["site_id"], e["user_pseudo_id"], e["ga_session_id"])
        groups.setdefault(key, []).append(e)

    sessions = []
    for (site_id, pseudo, session_id), evs in sorted(groups.items()):
        evs = sorted(evs, key=lambda e: e["event_timestamp"])
        start_us, end_us = evs[0]["event_timestamp"], evs[-1]["event_timestamp"]
        start_dt = datetime.fromtimestamp(start_us / 1_000_000, tz=timezone.utc)
        end_dt = datetime.fromtimestamp(end_us / 1_000_000, tz=timezone.utc)
        start_event = next((e for e in evs if e["event_name"] == "session_start"), None)
        source = (start_event or {}).get("source") or "unknown"
        medium = (start_event or {}).get("medium") or "unknown"
        landing = next(
            (e["page_location"] for e in evs if e["event_name"] == "page_view" and e.get("page_location")),
            None,
        )
        purchases = [e for e in evs if e["event_name"] == "purchase"]
        sessions.append({
            "site_id": site_id,
            "user_pseudo_id": pseudo,
            "ga_session_id": session_id,
            "session_start_date": start_dt.astimezone(tz).date().isoformat(),
            "session_start_ts": start_dt.isoformat(),
            "session_end_ts": end_dt.isoformat(),
            "duration_seconds": (end_us - start_us) / 1_000_000,
            "pageviews": sum(1 for e in evs if e["event_name"] == "page_view"),
            "events": len(evs),
            "engaged": any(e.get("session_engaged") == 1 for e in evs),
            "landing_page": landing,
            "source": source,
            "medium": medium,
            "converted": bool(purchases),
            "purchases": len(purchases),
            "revenue": sum(e.get("purchase_revenue") or 0.0 for e in purchases),
        })
    return sessions


def rebuild_sessions(store, site_id: str, site_timezone: str) -> int:
    """Atomically replace the site's sessions from the full loaded window."""
    events = [e for e in store.rows("silver.ga4_events") if e.get("site_id") == site_id]
    sessions = build_sessions(events, site_timezone)
    store.replace_slice(SILVER_SESSIONS_TABLE, lambda r: r.get("site_id") == site_id, sessions)
    return len(sessions)
