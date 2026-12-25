"""Outputs sharing a mutable object warn the cell that reads both.

Stored as separate artifacts, two outputs that share an object reach downstream as
independent copies, which matters only to a cell that reads both. The cell that made
them records the pair (only among what it stores), and the reader is warned with a
``shared_input`` diagnostic. So ``fig, ax = plt.subplots()`` in a cell nobody reads
both from is no reason to warn, even where it is stored (a leaf under ``strata run``,
Run All's batch, a scratchpad) (#1871).
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.models import WorkerBackendType, WorkerSpec
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

# ``trainer`` holds ``params`` itself, not a copy.
SHARING = "params = [1.0, 2.0]\ntrainer = {'params': params}\n"
READERS = {
    "both": "n = len(params) + len(trainer)\n",
    "one": "n = len(trainer)\n",
    "none": "n = 1\n",
}


def _session(tmp_path: Path, reader: str, *, scratchpad: bool = False) -> NotebookSession:
    notebook_dir = create_notebook(tmp_path, "Sharing", scratchpad=scratchpad)
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", SHARING)
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", READERS[reader])
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


def _shared(warnings: list) -> list[str]:
    return [w["message"] for w in warnings if "share a mutable" in w["message"]]


def _recorded(reader: str) -> list[list[str]]:
    """What ``up`` records: both are stored only when a cell reads both."""
    return [["params", "trainer", "list"]] if reader == "both" else []


@pytest.mark.parametrize("reader", list(READERS))
async def test_a_cold_run(tmp_path, reader):
    session = _session(tmp_path, reader)
    result = await CellExecutor(session).execute_cell("up", SHARING)

    assert result.success, result.error
    assert result.execution_method == "cold"
    assert _shared(result.mutation_warnings) == []
    assert session.notebook_state.get_cell("up").shared_outputs == _recorded(reader)


@pytest.mark.integration
@pytest.mark.warm_pool
@pytest.mark.parametrize("reader", ["both", "none"])
async def test_a_warm_run(tmp_path, warm_pool, reader):
    session = _session(tmp_path, reader)
    cold = await CellExecutor(session).execute_cell("up", SHARING)
    pool = await warm_pool(session)

    # A rerun: the cold run's result would be a hit.
    result = await CellExecutor(session, pool).execute_cell_rerun("up", SHARING)

    assert result.success, result.error
    assert result.execution_method == "warm"
    assert result.shared_outputs == cold.shared_outputs == _recorded(reader)
    assert result.mutation_warnings == cold.mutation_warnings


@pytest.mark.parametrize("reader", ["both", "none"])
async def test_a_run_on_a_worker(tmp_path, notebook_executor_server, reader):
    session = _session(tmp_path, reader)
    session.notebook_state.workers = [
        WorkerSpec(
            name="remote",
            backend=WorkerBackendType.EXECUTOR,
            config={"url": notebook_executor_server["execute_url"]},
        )
    ]
    session.notebook_state.get_cell("up").worker = "remote"

    result = await CellExecutor(session).execute_cell("up", SHARING)

    assert result.success, result.error
    assert result.execution_method == "executor"
    assert result.shared_outputs == _recorded(reader)


@pytest.mark.parametrize("reader", list(READERS))
async def test_the_cell_reading_both_is_warned(tmp_path, reader):
    session = _session(tmp_path, reader)
    executor = CellExecutor(session)
    assert (await executor.execute_cell("up", SHARING)).success

    result = await executor.execute_cell("down", READERS[reader])

    assert result.success, result.error
    codes = [d.code for d in session.notebook_state.get_cell("down").run_diagnostics]
    assert codes == (["shared_input"] if reader == "both" else [])


async def test_a_fan_outs_pair_is_recorded_once(tmp_path):
    """Each instance finds it; the reader is warned once."""
    from strata.notebook.execution_result import CellExecutionResult
    from strata.notebook.immutability import SharedOutputWarning

    session = _session(tmp_path, "both")
    warning = SharedOutputWarning(
        var_name="params", message="m", suggestion="s", shared_with="trainer", shared_type="list"
    )
    cell = session.notebook_state.get_cell("up")

    session._set_run_diagnostics(
        cell, CellExecutionResult(cell_id="up", success=True, mutation_warnings=[warning] * 3)
    )

    assert cell.shared_outputs == [["params", "trainer", "list"]]


async def test_run_all_warns_a_reader_only_where_it_loads_copies(tmp_path, monkeypatch):
    """In one batch the reader gets the values themselves; once ``up`` is a hit, its
    reader in the next Run All loads each from the store."""
    from strata.notebook import ws
    from strata.notebook.ws import NotebookExecutionState, _execute_run_all

    async def quiet(*_args, **_kwargs) -> None:
        return None

    monkeypatch.setattr(ws, "_broadcast_message", quiet)
    session = _session(tmp_path, "both")
    ids = [c.id for c in session.notebook_state.cells]

    def codes() -> list[str]:
        return [d.code for d in session.notebook_state.get_cell("down").run_diagnostics]

    await _execute_run_all(None, session, ids, NotebookExecutionState(), session.id)
    assert session.notebook_state.get_cell("down").execution_method == "batch"
    assert codes() == []

    down = "n = len(params) + len(trainer) + 1\n"
    write_cell(session.path, "down", down)
    session.notebook_state.get_cell("down").source = down
    session.re_analyze_cell("down")
    await _execute_run_all(None, session, ids, NotebookExecutionState(), session.id)
    assert session.notebook_state.get_cell("up").execution_method == "cached"
    assert codes() == ["shared_input"]


async def test_a_scratchpad_keeps_what_nobody_reads_yet(tmp_path):
    """Its first reader loads the stored copies, decoupled: that cell is warned, not this
    one, which records the pair for it."""
    session = _session(tmp_path, "none", scratchpad=True)

    result = await CellExecutor(session).execute_cell("up", SHARING)

    assert result.success, result.error
    assert _shared(result.mutation_warnings) == []
    assert session.notebook_state.get_cell("up").shared_outputs == [["params", "trainer", "list"]]


async def test_a_stochastic_scratchpad_cell_keeps_nothing_unread(tmp_path):
    """Its run is kept under its own key, which no reader finds: nothing unread is stored."""
    session = _session(tmp_path, "none", scratchpad=True)
    source = "# @stochastic\n" + SHARING
    write_cell(session.path, "up", source)
    session.notebook_state.get_cell("up").source = source
    session.re_analyze_cell("up")

    result = await CellExecutor(session).execute_cell("up", source)

    assert result.success, result.error
    assert _shared(result.mutation_warnings) == []


async def test_a_loops_carry_is_stored(tmp_path):
    """Each iteration keeps the carry, so it is checked: one it shares with a stored output
    decouples, which matters to no cell here, since none reads both."""
    source = "# @loop max_iter=1 carry=state\nmodel = [0.0]\nstate = {'model': model}\n"
    notebook_dir = create_notebook(tmp_path, "Loop")
    add_cell_to_notebook(notebook_dir, "seed", None)
    write_cell(notebook_dir, "seed", "state = {}\n")
    add_cell_to_notebook(notebook_dir, "up", "seed")
    write_cell(notebook_dir, "up", source)
    add_cell_to_notebook(notebook_dir, "down", "up")
    write_cell(notebook_dir, "down", "n = len(model)\n")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    executor = CellExecutor(session)
    assert (await executor.execute_cell("seed", "state = {}\n")).success

    result = await executor.execute_cell("up", source)

    assert result.success, result.error
    assert _shared(result.mutation_warnings) == []


async def test_strata_run_keeps_a_leafs_outputs(tmp_path):
    """Both are stored, and no cell reads them, so no cell holds two copies (#1871)."""
    notebook_dir = create_notebook(tmp_path, "Leaf")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", SHARING)
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    executor = CellExecutor(session)
    executor.store_leaf_outputs = True

    result = await executor.execute_cell("up", SHARING)

    assert result.success, result.error
    assert _shared(result.mutation_warnings) == []
    assert session.notebook_state.get_cell("up").run_diagnostics == []


async def test_two_cells_each_reading_one_are_not_warned_for(tmp_path):
    """Both are stored, each for its own reader: neither reader holds two copies."""
    notebook_dir = create_notebook(tmp_path, "Apart")
    add_cell_to_notebook(notebook_dir, "up", None)
    write_cell(notebook_dir, "up", SHARING)
    add_cell_to_notebook(notebook_dir, "a", "up")
    write_cell(notebook_dir, "a", "n = len(params)\n")
    add_cell_to_notebook(notebook_dir, "b", "a")
    write_cell(notebook_dir, "b", "m = len(trainer)\n")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()

    result = await CellExecutor(session).execute_cell("up", SHARING)

    assert result.success, result.error
    assert _shared(result.mutation_warnings) == []


async def test_a_worker_refuses_stored_vars_that_are_not_names(monkeypatch):
    from strata.notebook import remote_executor
    from strata.notebook.remote_executor import create_notebook_executor_app

    async def no_harness(*_args, **_kwargs):
        raise AssertionError("the harness ran")

    monkeypatch.setattr(remote_executor, "_run_harness", no_harness)
    monkeypatch.delenv("STRATA_WORKER_TOKEN", raising=False)
    metadata = {
        "protocol_version": remote_executor.NOTEBOOK_EXECUTOR_PROTOCOL_VERSION,
        "source": "x = 1",
        "stored_vars": "x",
    }
    transport = httpx.ASGITransport(app=create_notebook_executor_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://worker") as client:
        response = await client.post(
            "/v1/notebook-execute",
            files={"metadata": ("metadata.json", json.dumps(metadata), "application/json")},
        )

    assert response.status_code == 400
    assert "stored_vars" in response.text
