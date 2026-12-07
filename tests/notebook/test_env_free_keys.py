"""A cell that does not run in the notebook's Python environment does not key on it.

A SQL query runs in the server's driver, a widget's value is the control's, and a
prompt's answer is the model's: a dependency install changes none of them, so it must
not make them stale (a run of one is a cache hit).
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("adbc_driver_sqlite")

from strata.notebook.models import CellStatus  # noqa: E402
from strata.notebook.parser import parse_notebook  # noqa: E402
from strata.notebook.session import NotebookSession  # noqa: E402
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell  # noqa: E402


@pytest.fixture
def notebook(tmp_path) -> Path:
    db = tmp_path / "orders.db"
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, gross REAL)")
        conn.executemany("INSERT INTO orders VALUES (?,?)", [(1, 100.0), (2, 250.0)])

    nb = create_notebook(tmp_path / "nb", "orders")
    after = None
    for cell_id, language, source in (
        ("w", "widget", "minimum = number(default=0, min=0, max=1000)\n"),
        ("q", "sql", "-- @sql connection=db\nSELECT id FROM orders WHERE gross >= :minimum\n"),
    ):
        add_cell_to_notebook(nb, cell_id, after_cell_id=after, language=language)
        write_cell(nb, cell_id, source)
        after = cell_id
    toml = nb / "notebook.toml"
    toml.write_text(toml.read_text() + f'\n[connections.db]\ndriver = "sqlite"\npath = "{db}"\n')
    return nb


def _install(nb: Path) -> None:
    """What an install leaves: a new package in the lock."""
    lock = nb / "uv.lock"
    lock.write_text(
        lock.read_text() + '\n[[package]]\nname = "pandas"\nversion = "3.0.0"\n'
        'source = { registry = "https://pypi.org/simple" }\n'
    )


def _session(nb: Path) -> Any:
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"
    return session


async def _run(session: Any, cell_id: str) -> Any:
    from strata.notebook.ws import _ensure_execution_state, execute_cell_and_broadcast

    return await execute_cell_and_broadcast(
        session, cell_id, _ensure_execution_state(session.id), session.id, mode="normal"
    )


@pytest.mark.asyncio
async def test_a_dependency_change_leaves_sql_and_widget_cells_ready(notebook):
    session = _session(notebook)
    for cell_id in ("w", "q"):
        assert (await _run(session, cell_id)).success
    _install(notebook)

    session.compute_staleness()

    states = {c.id: (c.status, c.staleness.reasons) for c in session.notebook_state.cells}
    assert states == {"w": (CellStatus.READY, []), "q": (CellStatus.READY, [])}


@pytest.mark.asyncio
async def test_after_a_dependency_change_a_reopened_sql_cell_is_ready(notebook):
    session = _session(notebook)
    for cell_id in ("w", "q"):
        assert (await _run(session, cell_id)).success
    _install(notebook)

    reopened = _session(notebook)
    reopened.compute_staleness()

    assert [c.status for c in reopened.notebook_state.cells] == [CellStatus.READY] * 2


@pytest.mark.asyncio
async def test_a_dependency_change_leaves_a_prompt_cell_ready(tmp_path):
    from unittest.mock import AsyncMock, patch

    from strata.notebook.llm import LlmCompletionResult

    nb = create_notebook(tmp_path / "nb", "ask")
    add_cell_to_notebook(nb, "p", language="prompt")
    write_cell(nb, "p", "# @name answer\nWhat is two and two?\n")
    session = _session(nb)
    session.notebook_state.env["STRATA_AI_API_KEY"] = "sk-test"
    answer = LlmCompletionResult(content="4", model="m", input_tokens=1, output_tokens=1)
    # A run from the page streams; either way no provider is called.
    with (
        patch("strata.notebook.prompt_executor.chat_completion", AsyncMock(return_value=answer)),
        patch("strata.notebook.prompt_executor._stream_completion", AsyncMock(return_value=answer)),
    ):
        result = await _run(session, "p")
        assert result.success, result.error
    _install(nb)

    session.compute_staleness()

    cell = session.notebook_state.get_cell("p")
    assert (cell.status, cell.staleness.reasons) == (CellStatus.READY, [])
