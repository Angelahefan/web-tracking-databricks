"""DQ gate between Silver and Gold. Reports, never silently drops."""

from __future__ import annotations

from collections import Counter


def run_dq(store, site_id: str) -> dict:
    bronze = [r for r in store.rows("bronze.ga4_events_raw") if r.get("site_id") == site_id]
    events = [e for e in store.rows("silver.ga4_events") if e.get("site_id") == site_id]
    sessions = [s for s in store.rows("silver.ga4_sessions") if s.get("site_id") == site_id]

    keys = Counter(
        (e["site_id"], e.get("user_pseudo_id"), e.get("event_timestamp"), e.get("event_name"))
        for e in events
    )
    duplicates = sum(c - 1 for c in keys.values() if c > 1)
    purchases = [e for e in events if e["event_name"] == "purchase"]
    txn = Counter(e.get("transaction_id") for e in purchases if e.get("transaction_id"))

    report = {
        "site_id": site_id,
        "bronze_rows": len(bronze),
        "silver_rows": len(events),
        "sessions": len(sessions),
        "empty_user_pseudo_id": sum(1 for e in events if not e.get("user_pseudo_id")),
        "missing_ga_session_id": sum(1 for e in events if e.get("ga_session_id") is None),
        "null_event_name": sum(1 for e in events if not e.get("event_name")),
        "suspected_duplicates": duplicates,
        "duplicate_rate": (duplicates / len(events)) if events else 0.0,
        "repeated_transaction_ids": sum(1 for c in txn.values() if c > 1),
        "missing_transaction_id_purchases": sum(1 for e in purchases if not e.get("transaction_id")),
        "negative_durations": sum(1 for s in sessions if s["duration_seconds"] < 0),
    }
    failures = []
    if report["bronze_rows"] != report["silver_rows"]:
        failures.append("bronze/silver row count mismatch")
    if report["null_event_name"]:
        failures.append("null event_name present")
    if report["negative_durations"]:
        failures.append("negative session duration")
    if report["sessions"] > report["silver_rows"]:
        failures.append("sessions > events")
    report["failures"] = failures
    report["passed"] = not failures
    return report
