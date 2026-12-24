"""In-memory table store used by sandbox runs and unit tests.

Mirrors the Delta replace semantics of the Databricks tasks:
site/date slices and site windows are replaced atomically, never
appended on rerun.
"""

from __future__ import annotations

import copy


class TableStore:
    def __init__(self):
        self.tables: dict[str, list[dict]] = {}

    def rows(self, table: str) -> list[dict]:
        return copy.deepcopy(self.tables.get(table, []))

    def replace_slice(self, table: str, predicate, new_rows: list[dict]) -> None:
        """Atomically replace rows matching predicate with new_rows."""
        kept = [r for r in self.tables.get(table, []) if not predicate(r)]
        self.tables[table] = kept + copy.deepcopy(new_rows)

    def append(self, table: str, new_rows: list[dict]) -> None:
        self.tables.setdefault(table, []).extend(copy.deepcopy(new_rows))

    def count(self, table: str) -> int:
        return len(self.tables.get(table, []))
