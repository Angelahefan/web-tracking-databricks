"""Phase 5: Gold aggregates. Validated before write; window replaced."""

from __future__ import annotations

from collections import defaultdict

FUNNEL_STEPS = ["view_item", "add_to_cart", "begin_checkout", "purchase"]


def daily_traffic(events: list[dict], sessions: list[dict]) -> list[dict]:
    """Event metrics by event_date; session metrics by session-start date."""
    days = sorted({e["event_date"] for e in events} | {s["session_start_date"] for s in sessions})
    rows = []
    for day in days:
        evs = [e for e in events if e["event_date"] == day]
        sess = [s for s in sessions if s["session_start_date"] == day]
        purchases = [e for e in evs if e["event_name"] == "purchase"]
        converted = sum(1 for s in sess if s["converted"])
        rows.append({
            "site_id": (evs or sess)[0]["site_id"],
            "day": day,
            "users": len({e["user_pseudo_id"] for e in evs if e.get("user_pseudo_id")}),
            "pageviews": sum(1 for e in evs if e["event_name"] == "page_view"),
            "purchases": len(purchases),
            "revenue": sum(e.get("purchase_revenue") or 0.0 for e in purchases),
            "sessions": len(sess),
            "converted_sessions": converted,
            "conversion_rate": (converted / len(sess)) if sess else None,
        })
    return rows


def funnel(events: list[dict], sessions: list[dict]) -> list[dict]:
    """Ordered session funnel; successive steps need strictly increasing
    event_timestamp (equal timestamps do not establish order)."""
    by_session: dict[tuple, list[dict]] = defaultdict(list)
    for e in events:
        if e.get("user_pseudo_id") and e.get("ga_session_id") is not None:
            by_session[(e["user_pseudo_id"], e["ga_session_id"])].append(e)

    reached: dict[str, list[int]] = defaultdict(lambda: [0] * len(FUNNEL_STEPS))
    session_count: dict[str, int] = defaultdict(int)
    for s in sessions:
        day = s["session_start_date"]
        session_count[day] += 1
        evs = sorted(
            by_session.get((s["user_pseudo_id"], s["ga_session_id"]), []),
            key=lambda e: e["event_timestamp"],
        )
        last_ts = None
        for i, step in enumerate(FUNNEL_STEPS):
            hit = next(
                (e for e in evs if e["event_name"] == step
                 and (last_ts is None or e["event_timestamp"] > last_ts)),
                None,
            )
            if hit is None:
                break
            reached[day][i] += 1
            last_ts = hit["event_timestamp"]

    rows = []
    for day in sorted(session_count):
        counts = reached[day]
        total = session_count[day]
        def rate(a, b):
            return (a / b) if b else None
        rows.append({
            "site_id": sessions[0]["site_id"] if sessions else None,
            "session_start_date": day,
            "sessions": total,
            "view_item_sessions": counts[0],
            "add_to_cart_sessions": counts[1],
            "begin_checkout_sessions": counts[2],
            "purchase_sessions": counts[3],
            "view_to_cart_rate": rate(counts[1], counts[0]),
            "cart_to_checkout_rate": rate(counts[2], counts[1]),
            "checkout_to_purchase_rate": rate(counts[3], counts[2]),
            "cumulative_conversion_rate": rate(counts[3], total),
        })
    return rows


def traffic_source(sessions: list[dict]) -> list[dict]:
    """Per session-start day/source/medium, from Silver Sessions."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for s in sessions:
        groups[(s["session_start_date"], s["source"], s["medium"])].append(s)
    return [
        {
            "site_id": sess[0]["site_id"],
            "session_start_date": day,
            "source": source,
            "medium": medium,
            "sessions": len(sess),
            "purchases": sum(s["purchases"] for s in sess),
            "revenue": sum(s["revenue"] for s in sess),
        }
        for (day, source, medium), sess in sorted(groups.items())
    ]


def validate_gold(events, sessions, traffic, source_rows) -> list[str]:
    """Pre-write validation per phase-5 MD. Returns problem list."""
    problems = []
    for row in traffic:
        if row["converted_sessions"] > row["sessions"]:
            problems.append(f"{row['day']}: converted_sessions > sessions")
        cr = row["conversion_rate"]
        if cr is not None and not (0 <= cr <= 1):
            problems.append(f"{row['day']}: conversion_rate out of [0,1]")
        silver_rev = sum(
            e.get("purchase_revenue") or 0.0
            for e in events
            if e["event_date"] == row["day"] and e["event_name"] == "purchase"
        )
        if abs(silver_rev - row["revenue"]) > 1e-9:
            problems.append(f"{row['day']}: Gold revenue != Silver purchase revenue")
    gold_src_rev = sum(r["revenue"] for r in source_rows)
    sess_rev = sum(s["revenue"] for s in sessions)
    if abs(gold_src_rev - sess_rev) > 1e-9:
        problems.append("traffic-source revenue != Silver Sessions revenue")
    return problems


def build_gold(store, site_id: str) -> dict[str, int]:
    """Replace the site's Gold window atomically after validation."""
    events = [e for e in store.rows("silver.ga4_events") if e.get("site_id") == site_id]
    sessions = [s for s in store.rows("silver.ga4_sessions") if s.get("site_id") == site_id]
    traffic = daily_traffic(events, sessions)
    funnel_rows = funnel(events, sessions)
    source_rows = traffic_source(sessions)
    problems = validate_gold(events, sessions, traffic, source_rows)
    if problems:
        raise ValueError("Gold validation failed: " + "; ".join(problems))
    for table, rows in [
        ("gold.agg_daily_web_traffic", traffic),
        ("gold.agg_funnel_daily", funnel_rows),
        ("gold.agg_traffic_source_daily", source_rows),
    ]:
        store.replace_slice(table, lambda r: r.get("site_id") == site_id, rows)
    return {"traffic": len(traffic), "funnel": len(funnel_rows), "traffic_source": len(source_rows)}
