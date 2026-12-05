"""A batched cell that fails on a missing package offers its install, as a single run does."""

from __future__ import annotations

from typing import Any

import pytest

from strata.notebook.executor import CellExecutor, partition_batchable_runs
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from tests.notebook.test_cli import _build_notebook


@pytest.mark.asyncio
async def test_a_batched_cell_missing_a_package_offers_its_install(tmp_path, monkeypatch):
    from strata.notebook import ws
    from strata.notebook.ws import NotebookExecutionState, _execute_run_all

    nb = _build_notebook(
        tmp_path,
        cells=[
            ("first", "import strata_absent_pkg\nx = 1\n", None),
            ("second", "y = x + 1\n", "first"),
        ],
    )
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    cells = session.notebook_state.cells
    assert [kind for kind, _ in partition_batchable_runs(CellExecutor(session), cells)] == ["batch"]
    sent: list[dict[str, Any]] = []

    async def record(notebook_id: str, message: dict[str, Any], **kwargs: Any) -> None:
        sent.append(message)

    monkeypatch.setattr(ws, "_broadcast_message", record)

    await _execute_run_all(
        None, session, [c.id for c in cells], NotebookExecutionState(), session.id
    )

    (error,) = [
        m["payload"]
        for m in sent
        if m["type"] == "cell_error" and m["payload"]["cell_id"] == "first"
    ]
    assert error["suggest_install"] == "strata_absent_pkg"
    assert error["suggest_install_language"] == "python"
