"""What a cell's stored outputs record as their inputs: the upstream values it read."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from strata.services.artifact import WIDGET_PARAM


async def _run_all(tmp_path: Path, *cells: tuple[str, str, str]) -> NotebookSession:
    """Run ``(cell_id, language, source)`` cells in order, each after the one before."""
    nb = create_notebook(tmp_path, "Refs", initialize_environment=False)
    after = None
    for cell_id, language, source in cells:
        add_cell_to_notebook(nb, cell_id, after, language=language)
        write_cell(nb, cell_id, source)
        after = cell_id
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    executor = CellExecutor(session)
    for cell in session.notebook_state.cells:
        assert (await executor.execute_cell(cell.id, cell.source)).success, cell.id
    return session


def _stored(session: NotebookSession, artifact_id: str):
    stored = session.get_artifact_manager().artifact_store.get_latest_version(artifact_id)
    assert stored is not None, artifact_id
    return stored


def _read_names(stored) -> set[str]:
    return {ref.split("_var_")[-1].split("@")[0] for ref in json.loads(stored.input_versions)}


def _recorded(session: NotebookSession, cell_id: str, var: str) -> set[str]:
    manager = session.get_artifact_manager()
    return _read_names(_stored(session, manager.cell_artifact_id(cell_id, var)))


@pytest.mark.asyncio
async def test_a_cell_records_only_the_widget_values_it_read(tmp_path):
    """A widget's other controls are no input of a cell that reads one of them."""
    session = await _run_all(
        tmp_path,
        (
            "controls",
            "widget",
            "alpha = slider(0, 1, step=0.1, default=0.5)\n"
            "start = slider(1950, 2020, step=5, default=1990)\n"
            "who = dropdown(['co2', 'gdp'], default='co2')\n"
            "note = text(default='hi')\n",
        ),
        ("label", "python", "label = f'{who} since {start} {note}'\n"),
        ("shout", "python", "shout = label.upper() + str(alpha)\n"),
        ("end", "python", "end = shout\n"),
    )

    assert _recorded(session, "label", "label") == {"start", "who", "note"}
    manager = session.get_artifact_manager()
    start = _stored(session, manager.cell_artifact_id("controls", "start"))
    label = _stored(session, manager.cell_artifact_id("label", "label"))
    # So a publication can tell a control's value from another cell's.
    assert start.params.get(WIDGET_PARAM) == "true"
    assert WIDGET_PARAM not in label.params
    # A text box may hold anything typed into it: shown no more than another cell's string.
    note = _stored(session, manager.cell_artifact_id("controls", "note"))
    assert WIDGET_PARAM not in note.params


@pytest.mark.asyncio
@pytest.mark.parametrize("reads_a", [False, True], ids=["after only", "after and a read"])
async def test_an_after_upstream_is_an_input_as_a_whole(tmp_path, reads_a):
    """``@after`` reaches every value the upstream left, whatever else the cell reads."""
    session = await _run_all(
        tmp_path,
        ("first", "python", "a = 1\nb = 2\n"),
        ("second", "python", "# @after first\nc = 3" + (" + a" if reads_a else "") + "\n"),
        ("third", "python", "d = c + b\n"),
    )

    stored = set(session.notebook_state.get_cell("first").artifact_uris)
    assert stored == ({"a", "b"} if reads_a else {"b"})
    assert _recorded(session, "second", "c") == stored


@pytest.mark.asyncio
async def test_an_each_instance_records_the_collection_it_iterates(tmp_path):
    """Its item came out of it: a copied chain lands the collection with the instance."""
    session = await _run_all(
        tmp_path,
        ("a", "python", 'items = {"x": 1, "y": 2}\nscale = 10\n'),
        ("e", "python", "# @each item in items\nout = item * scale\n"),
        ("w", "python", "seen = out\n"),
    )

    manager = session.get_artifact_manager()
    instances = manager.artifact_store.list_latest_by_id_prefix(
        manager.cell_artifact_id("e", "out") + "@"
    )
    assert len(instances) == 2
    assert all(_read_names(instance) == {"items", "scale"} for instance in instances)


@pytest.mark.asyncio
async def test_a_result_recorded_with_every_upstream_value_still_goes_stale(tmp_path):
    """One stored before a cell recorded only what it read: its upstream moving is seen.

    The behavior, not one check: the staleness walk's causality pass sees it too.
    """
    producer = "# @nocache\nimport time\na = time.time_ns()\nb = 2\n"
    session = await _run_all(
        tmp_path,
        ("w", "python", producer),
        ("r", "python", "c = a + 1\n"),
        ("s", "python", "d = c + b\n"),
    )
    manager = session.get_artifact_manager()
    store = manager.artifact_store
    c = _stored(session, manager.cell_artifact_id("r", "c"))
    b = _stored(session, manager.cell_artifact_id("w", "b"))
    ref = f"{b.id}@v={b.version}"
    every = {**json.loads(c.input_versions), f"strata://artifact/{ref}": ref}
    with closing(sqlite3.connect(store.artifact_dir / "artifacts.sqlite")) as conn, conn:
        conn.execute(
            "UPDATE artifact_versions SET input_versions = ? WHERE id = ? AND version = ?",
            (json.dumps(every), c.id, c.version),
        )

    assert (await CellExecutor(session).execute_cell("w", producer)).success
    # Reopened, so only the stored record can say what moved.
    nb = session.path
    reopened = NotebookSession(parse_notebook(nb), nb)
    reopened.compute_staleness()

    assert reopened.notebook_state.get_cell("r").status == "stale"
