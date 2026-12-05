"""What a cell's stored outputs record as their inputs: the upstream values it read."""

from __future__ import annotations

import json

import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from tests.notebook.test_cli import _build_notebook


def _recorded(session: NotebookSession, cell_id: str, var: str) -> set[str]:
    manager = session.get_artifact_manager()
    stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id(cell_id, var))
    assert stored is not None
    return {ref.split("_var_")[-1].split("@")[0] for ref in json.loads(stored.input_versions)}


@pytest.mark.asyncio
async def test_a_cell_records_only_the_upstream_values_it_read(tmp_path):
    """A widget's other controls are no input of a cell that reads one of them."""
    nb = _build_notebook(
        tmp_path,
        cells=[
            ("controls", "alpha = 0.5\nstart = 1995\nwho = 'co2'\n", None),
            ("label", "label = f'{who} since {start}'\n", "controls"),
            ("shout", "shout = label.upper() + str(alpha)\n", "label"),
        ],
    )
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    executor = CellExecutor(session)
    for cell in session.notebook_state.cells:
        assert (await executor.execute_cell(cell.id, cell.source)).success

    assert _recorded(session, "label", "label") == {"start", "who"}


@pytest.mark.asyncio
async def test_an_after_upstream_is_an_input_as_a_whole(tmp_path):
    """Wired by no name, an ``@after`` upstream keeps every value it stores."""
    nb = _build_notebook(
        tmp_path,
        cells=[
            ("first", "a = 1\nb = 2\n", None),
            ("second", "# @after first\nc = 3\n", "first"),
            ("third", "d = a + b + c\n", "second"),
        ],
    )
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    executor = CellExecutor(session)
    for cell in session.notebook_state.cells:
        assert (await executor.execute_cell(cell.id, cell.source)).success

    assert _recorded(session, "second", "c") == {"a", "b"}
