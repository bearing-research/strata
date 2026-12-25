"""The check every driver adapter must pass: a changed source is never served from cache."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from strata.notebook.sql.adapter import DriverAdapter
from strata.notebook.sql.analyzer import analyze_sql_cell


def check_change_is_seen(
    adapter: DriverAdapter,
    spec: Any,
    query: str,
    change: Callable[[], object],
    *,
    digests_path: Path,
) -> bool:
    """Raise ``AssertionError`` if *query* could be answered from cache after *change*.

    *change* commits something that alters the query's result, from a connection of its
    own, and returns once the database reports it. Returns whether the query is cached at
    all: ``False`` is safe but slow, since the adapter (or the query) says a change to what
    it reads cannot be seen, and it runs every time.
    """
    analysis = analyze_sql_cell(f"-- @sql connection=db\n{query}", dialect=adapter.sqlglot_dialect)
    if analysis.parse_error:
        raise ValueError(f"{query!r} does not parse: {analysis.parse_error}")
    if analysis.unresolved_tables:
        return False

    def probe() -> tuple[bytes, bytes, tuple[str, ...]]:
        conn = adapter.open(spec, read_only=True)
        try:
            freshness = adapter.probe_freshness(conn, analysis.tables, digests_path=digests_path)
            schema = adapter.probe_schema(conn, analysis.tables)
        finally:
            conn.close()
        return freshness.value, schema.value, freshness.untracked

    before = probe()
    if before[2]:
        return False
    if probe() != before:
        raise AssertionError(f"{adapter.name}: the token of {query!r} moves with no change")
    change()
    if probe() == before:
        raise AssertionError(
            f"{adapter.name}: a change to what {query!r} reads left its token as it was, so "
            "its old result would be served; name the table in `untracked` if the database "
            "cannot tell"
        )
    return True
