"""Phase 3: Bronze events -> Silver flat events (one row per event).

user_pseudo_id/user_id/page_location arrive already masked from
Bronze ingest; geo is reduced to country only here.
"""

from __future__ import annotations

from datetime import UTC, datetime

SILVER_EVENTS_TABLE = "silver.ga4_events"


def param_value(event: dict, key: str):
    """Extract an event_params value by key. New keys never break this."""
    for param in event.get("event_params") or []:
        if param.get("key") == key:
            value = param.get("value") or {}
            for field in ("string_value", "int_value", "float_value", "double_value"):
                if value.get(field) is not None:
                    return value[field]
            return None
    return None


def flatten_event(row: dict) -> dict:
    ts_us = row.get("event_timestamp")
    event_ts = None
    if isinstance(ts_us, int):
        event_ts = datetime.fromtimestamp(ts_us / 1_000_000, tz=UTC).isoformat()
    device = row.get("device") or {}
    geo = row.get("geo") or {}
    ecommerce = row.get("ecommerce") or {}
    pseudo = row.get("user_pseudo_id") or None
    return {
        "site_id": row.get("site_id"),
        "event_date": row.get("event_date"),
        "event_timestamp": ts_us,
        "event_ts": event_ts,
        "event_name": row.get("event_name"),
        "user_pseudo_id": pseudo,
        "user_id": row.get("user_id") or None,
        "ga_session_id": param_value(row, "ga_session_id"),
        "ga_session_number": param_value(row, "ga_session_number"),
        "session_engaged": param_value(row, "session_engaged"),
        "page_location": param_value(row, "page_location"),
        "page_title": param_value(row, "page_title"),
        "source": (row.get("traffic_source") or {}).get("source"),
        "medium": (row.get("traffic_source") or {}).get("medium"),
        "utm_source": row.get("utm_source"),
        "utm_medium": row.get("utm_medium"),
        "utm_campaign": row.get("utm_campaign"),
        "device_category": device.get("category"),
        "country": geo.get("country"),
        "transaction_id": ecommerce.get("transaction_id"),
        "purchase_revenue": ecommerce.get("purchase_revenue_in_usd"),
        "has_user_pseudo_id": bool(pseudo),
    }


def build_silver_events(store, site_id: str, event_date: str) -> int:
    """Atomically replace the site/date Silver slice from Bronze."""
    bronze = [
        r for r in store.rows("bronze.ga4_events_raw")
        if r.get("site_id") == site_id and r.get("event_date") == event_date
    ]
    rows = [flatten_event(r) for r in bronze]
    store.replace_slice(
        SILVER_EVENTS_TABLE,
        lambda r: r.get("site_id") == site_id and r.get("event_date") == event_date,
        rows,
    )
    return len(rows)
