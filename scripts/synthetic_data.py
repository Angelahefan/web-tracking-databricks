"""Synthetic GA4-shaped events for sandbox verification (not real data)."""

from __future__ import annotations

from datetime import datetime, timezone


def _us(iso: str) -> int:
    return int(datetime.fromisoformat(iso).replace(tzinfo=timezone.utc).timestamp() * 1_000_000)


def _param(key, value):
    if isinstance(value, int):
        return {"key": key, "value": {"string_value": None, "int_value": value,
                                      "float_value": None, "double_value": None}}
    return {"key": key, "value": {"string_value": value, "int_value": None,
                                  "float_value": None, "double_value": None}}


def event(day, time, name, pseudo, session_id, source=None, medium=None,
          page=None, revenue=None, txn=None, engaged=None):
    params = []
    if session_id is not None:
        params.append(_param("ga_session_id", session_id))
        params.append(_param("ga_session_number", 1))
    if source:
        params.append(_param("source", source))
    if medium:
        params.append(_param("medium", medium))
    if page:
        params.append(_param("page_location", page))
    if engaged is not None:
        params.append(_param("session_engaged", engaged))
    return {
        "event_date": day.replace("-", ""),
        "event_timestamp": _us(f"{day}T{time}"),
        "event_name": name,
        "user_pseudo_id": pseudo,
        "user_id": None,
        "event_params": params,
        "user_properties": [],
        "device": {"category": "desktop"},
        "geo": {"country": "Australia"},
        "traffic_source": {"name": "(direct)", "medium": "(none)", "source": "(direct)"},
        "ecommerce": {"transaction_id": txn, "purchase_revenue_in_usd": revenue},
        "items": [{"item_id": "SKU1", "item_name": "Widget", "quantity": 1}] if name in
                 ("view_item", "add_to_cart", "purchase") else [],
    }


def google_site_landing() -> dict[str, list[dict]]:
    """3 days: full funnel, partial funnel, consent-empty, duplicate,
    equal-timestamp funnel break, midnight-spanning session."""
    d1 = [
        # Session 100: full ordered funnel, google/cpc, purchase $50
        event("2021-01-25", "10:00:00", "session_start", "u1", 100, "google", "cpc", engaged=1),
        event("2021-01-25", "10:00:05", "page_view", "u1", 100, page="/home"),
        event("2021-01-25", "10:01:00", "view_item", "u1", 100),
        event("2021-01-25", "10:02:00", "add_to_cart", "u1", 100),
        event("2021-01-25", "10:03:00", "begin_checkout", "u1", 100),
        event("2021-01-25", "10:04:00", "purchase", "u1", 100, revenue=50.0, txn="T1"),
        # Session 101: view only, unknown attribution
        event("2021-01-25", "11:00:00", "session_start", "u2", 101),
        event("2021-01-25", "11:00:05", "page_view", "u2", 101, page="/about"),
        event("2021-01-25", "11:01:00", "view_item", "u2", 101),
        # Consent-denied: empty pseudo id
        event("2021-01-25", "12:00:00", "page_view", None, None, page="/home"),
        # Exact duplicate of u2 page_view (suspected duplicate, reported)
        event("2021-01-25", "11:00:05", "page_view", "u2", 101, page="/about"),
    ]
    d2 = [
        # Session 102: view+cart same timestamp -> cart must NOT count in funnel
        event("2021-01-26", "09:00:00", "session_start", "u3", 102, "newsletter", "email", engaged=1),
        event("2021-01-26", "09:00:05", "page_view", "u3", 102, page="/home"),
        event("2021-01-26", "09:01:00", "view_item", "u3", 102),
        event("2021-01-26", "09:01:00", "add_to_cart", "u3", 102),
        # Session 103: starts 2021-01-26 23:50 UTC = 2021-01-26 15:50 Los Angeles;
        # purchase after UTC midnight lands in next day's event_date file.
        event("2021-01-26", "23:50:00", "session_start", "u4", 103, "google", "organic", engaged=1),
        event("2021-01-26", "23:50:05", "page_view", "u4", 103, page="/product"),
        event("2021-01-26", "23:55:00", "view_item", "u4", 103),
    ]
    d3 = [
        event("2021-01-27", "00:05:00", "add_to_cart", "u4", 103),
        event("2021-01-27", "00:06:00", "begin_checkout", "u4", 103),
        event("2021-01-27", "00:07:00", "purchase", "u4", 103, revenue=25.0, txn="T2"),
        # Session 104: plain visit
        event("2021-01-27", "08:00:00", "session_start", "u5", 104, "google", "cpc"),
        event("2021-01-27", "08:00:05", "page_view", "u5", 104, page="/home"),
    ]
    return {"2021-01-25": d1, "2021-01-26": d2, "2021-01-27": d3}


def second_site_landing() -> dict[str, list[dict]]:
    """Fake second portal (Sydney timezone) proving no hard-coding."""
    return {
        "2021-01-25": [
            event("2021-01-25", "01:00:00", "session_start", "a1", 200, "bing", "cpc", engaged=1),
            event("2021-01-25", "01:00:05", "page_view", "a1", 200, page="/"),
            event("2021-01-25", "01:02:00", "view_item", "a1", 200),
            event("2021-01-25", "01:03:00", "add_to_cart", "a1", 200),
            event("2021-01-25", "01:04:00", "begin_checkout", "a1", 200),
            event("2021-01-25", "01:05:00", "purchase", "a1", 200, revenue=10.0, txn="X1"),
        ],
        "2021-01-26": [],
        "2021-01-27": [
            event("2021-01-27", "02:00:00", "session_start", "a2", 201),
            event("2021-01-27", "02:00:05", "page_view", "a2", 201, page="/"),
        ],
    }
