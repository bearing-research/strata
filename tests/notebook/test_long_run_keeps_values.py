"""A long run keeps every variable its cell defines, so the next cell written after a
training run loads what it made instead of training again. These run real cells."""

from __future__ import annotations

from pathlib import Path

import pytest

from strata.notebook import ws
from strata.notebook.cell_paths import module_export
from strata.notebook.ops import LocalNotebookOps
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    write_cell,
)
from strata.notebook.ws import NotebookExecutionState, _execute_run_all

# The harness times the cell with the clock of its own process, which the cell can move:
# a long run in no time.
LONG = "import time\n_clock = time.perf_counter\ntime.perf_counter = lambda: _clock() + 11\n"


def _loads(log: Path) -> str:
    # The cell that made the value appends to *log* each time it runs.
    return f"with open({str(log)!r}, 'a') as f:\n    f.write('ran\\n')\nrows = list(range(5))\n"


async def _add_and_run(ops: LocalNotebookOps, source: str):
    cell = ops.add_cell(source)
    result = await ops.run_cell(cell.id)
    assert result.status == "ok", result.error
    return result


@pytest.mark.parametrize(("long_ms", "runs"), [(0.0, 1), (10_000.0, 3)])
async def test_the_next_cells_load_what_a_long_run_made(tmp_path, monkeypatch, long_ms, runs):
    monkeypatch.setattr(module_export, "LONG_RUN_MS", long_ms)
    log = tmp_path / "ran.log"
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        await _add_and_run(ops, _loads(log) + "scale = 2\ndef double(x):\n    return scale * x\n")
        first = await _add_and_run(ops, "print(sum(rows))")
        used = await _add_and_run(ops, "print(double(21))")
    assert "10" in first.stdout
    assert "42" in used.stdout
    assert log.read_text().splitlines() == ["ran"] * runs


async def test_a_value_too_big_for_its_run_is_made_again(tmp_path, monkeypatch):
    monkeypatch.setattr(module_export, "LONG_RUN_MS", 0.0)
    monkeypatch.setattr(module_export, "_KEPT_BYTES_MAX", 1_000)
    log = tmp_path / "ran.log"
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        # Not with the function that uses it either, since no cell reads that.
        source = _loads(log) + "big = 'x' * 5_000\ndef longest():\n    return big\n"
        await _add_and_run(ops, source)
        store = ops._session.get_artifact_manager().artifact_store
        assert not [v.id for v in store.list_versions_by_id_prefix("nb_") if "big" in v.id]
        await _add_and_run(ops, "print(sum(rows))")
        assert log.read_text().splitlines() == ["ran"]
        late = await _add_and_run(ops, "print(len(big))")
    assert "5000" in late.stdout
    assert log.read_text().splitlines() == ["ran", "ran"]


@pytest.mark.parametrize(("clock", "runs"), [(LONG, 1), ("", 2)])
async def test_run_all_keeps_them_too(tmp_path, monkeypatch, clock, runs):
    async def quiet(*_args, **_kwargs) -> None:
        return None

    monkeypatch.setattr(ws, "_broadcast_message", quiet)
    log = tmp_path / "ran.log"
    path = create_notebook(tmp_path, "nb")
    add_cell_to_notebook(path, "up", None)
    write_cell(
        path, "up", _loads(log) + "held = [rows]\ndef first():\n    return rows[0]\n" + clock
    )
    add_cell_to_notebook(path, "down", "up")
    write_cell(path, "down", "print(1)")
    session = NotebookSession(parse_notebook(path), path)
    session.refresh_environment_runtime()

    async def run_all() -> None:
        ids = [c.id for c in session.notebook_state.cells]
        await _execute_run_all(None, session, ids, NotebookExecutionState(), session.id)

    await run_all()
    assert session.notebook_state.get_cell("up").execution_method == "batch"
    write_cell(path, "down", "print(len(held), sum(rows), first())")
    session.notebook_state.get_cell("down").source = "print(len(held), sum(rows), first())"
    session.re_analyze_cell("down")
    await run_all()
    down = session.notebook_state.get_cell("down")
    assert "1 10 0" in down.console_stdout
    assert log.read_text().splitlines() == ["ran"] * runs
    # The two share a list, and each came back as its own copy: the reader is told.
    assert [d.code for d in down.run_diagnostics] == ["shared_input"] * (runs == 1)
