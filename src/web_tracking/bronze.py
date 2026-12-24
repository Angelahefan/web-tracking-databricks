"""Phase 2: landing JSONL -> Bronze raw events."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

BRONZE_TABLE = "bronze.ga4_events_raw"


def parse_jsonl(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def ingest_events(store, site_id: str, event_date: str, events: list[dict], source_file: str) -> int:
    """Replace the site/date Bronze slice with landed events.

    Nested structs/arrays are kept exactly as landed (replay source).
    Returns the ingested row count for reconciliation.
    """
    now = datetime.now(timezone.utc).isoformat()
    rows = []
    for event in events:
        row = dict(event)
        row["site_id"] = site_id
        row["event_date"] = event_date
        row["_ingested_at"] = now
        row["_source_file"] = source_file
        rows.append(row)
    store.replace_slice(
        BRONZE_TABLE,
        lambda r: r.get("site_id") == site_id and r.get("event_date") == event_date,
        rows,
    )
    return len(rows)


def ingest_file(store, site_id: str, event_date: str, path: str | Path) -> int:
    text = Path(path).read_text(encoding="utf-8")
    return ingest_events(store, site_id, event_date, parse_jsonl(text), str(path))
