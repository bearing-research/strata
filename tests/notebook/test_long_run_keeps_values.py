"""A long run keeps every variable its cell defines, so the next cell written after a
training run loads what it made instead of training again. These run real cells."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from strata.notebook import ws
from strata.notebook.cell_paths import module_export
from strata.notebook.executor import _worth_keeping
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


async def test_a_value_too_big_to_keep_is_made_again(tmp_path, monkeypatch):
    monkeypatch.setattr(module_export, "LONG_RUN_MS", 0.0)
    disk = SimpleNamespace(free=1_000)
    monkeypatch.setattr(module_export, "shutil", SimpleNamespace(disk_usage=lambda _path: disk))
    log = tmp_path / "ran.log"
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        # Not with the function that uses it either, since no cell reads that.
        source = _loads(log) + "big = 'x' * 5_000\ndef longest():\n    return big\n"
        made = await _add_and_run(ops, source)
        # The run says so while there is time to do something about it.
        [said] = made.run_diagnostics
        assert said["code"] == "not_kept"
        assert "`big` (4.9 KiB) was not kept: no cell reads it yet" in said["message"]
        store = ops._session.get_artifact_manager().artifact_store
        assert not [v.id for v in store.list_versions_by_id_prefix("nb_") if "big" in v.id]
        await _add_and_run(ops, "print(sum(rows))")
        assert log.read_text().splitlines() == ["ran"]
        late = await _add_and_run(ops, "print(len(big))")
    assert "5000" in late.stdout
    assert log.read_text().splitlines() == ["ran", "ran"]


async def test_run_this_only_reads_the_run_the_cell_above_shows(tmp_path, monkeypatch):
    """Not a later run's value, once the cell above is put back to what it was."""
    monkeypatch.setattr(module_export, "LONG_RUN_MS", 0.0)
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        small, large = "model = ['small']\nprint(1)", "model = ['large']\nprint(2)"
        train = ops.add_cell(small)
        for source in (small, large, small):
            ops.edit_cell(train.id, source)
            made = await ops.run_cell(train.id)
        assert made.cache_hit
        reader = ops.add_cell("print(model)")
        read = await ops.run_cell(reader.id, mode="force")
        assert read.stdout == "['small']\n"


async def test_a_reader_written_after_a_reopen_is_still_ready_after_the_next(tmp_path, monkeypatch):
    """What is kept and unread is in no reader's key: each open found another set of it."""
    monkeypatch.setattr(module_export, "LONG_RUN_MS", 0.0)
    path = create_notebook(tmp_path, "nb")
    with LocalNotebookOps(path) as ops:
        ops._session.refresh_environment_runtime()
        train = ops.add_cell("model = 'small'\nloss = 1")
        await ops.run_cell(train.id)
        ops.edit_cell(train.id, "model = 'large'\nloss = 2")
    with LocalNotebookOps(path) as ops:
        ops._session.refresh_environment_runtime()
        reader = ops.add_cell("print(model)")
        assert (await ops.run_cell(reader.id)).stdout == "large\n"
        # The run before's, which nothing points at now: with one pointed at gone, the
        # notebook did not open.
        store = ops._session.get_artifact_manager().artifact_store
        [old, _] = store.list_versions_by_id_prefix(
            f"nb_{ops._session.notebook_state.id}_cell_{train.id}_var_loss"
        )
        store.delete_artifact(old.id, old.version)
        ops._session.reload()
    with LocalNotebookOps(path) as ops:
        ops._session.refresh_environment_runtime()
        ops._session.compute_staleness()
        assert ops._session.notebook_state.get_cell(reader.id).status == "ready"


async def test_run_this_only_refuses_a_value_the_last_run_did_not_keep(tmp_path, monkeypatch):
    """The one stored is an earlier run's."""
    monkeypatch.setattr(module_export, "LONG_RUN_MS", 0.0)
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        train = ops.add_cell("model = 'small'\nloss = 1")
        await ops.run_cell(train.id)
        disk = SimpleNamespace(free=100)
        monkeypatch.setattr(module_export, "shutil", SimpleNamespace(disk_usage=lambda _p: disk))
        ops.edit_cell(train.id, "model = 'large' * 100\nloss = 2")
        await ops.run_cell(train.id)
        reader = ops.add_cell("print(loss, model[:5])")
        only = await ops.run_cell(reader.id, mode="force")
        assert only.status == "error"
        assert f"The last run of cell {train.id} did not keep `model`" in only.error
        assert (await ops.run_cell(reader.id)).stdout == "2 large\n"
        # Now it is kept, since a cell reads it.
        assert (await ops.run_cell(reader.id, mode="force")).stdout == "2 large\n"


@pytest.mark.parametrize(
    "above",
    [
        "# @stochastic\nx = 7",
        "# @nocache\nx = 7",
        "# @loop max_iter=2 carry=x\nx = 7",
        "# @mount data file://{tmp}/data ro\n(data / 'new').write_text('')\nx = 7",
        "# @each row in rows\nx = 7",
    ],
    ids=["stochastic", "nocache", "loop", "moved", "each"],
)
async def test_run_this_only_reads_every_kind_of_cell(tmp_path, above):
    (tmp_path / "data").mkdir()
    with LocalNotebookOps(create_notebook(tmp_path, "nb")) as ops:
        ops._session.refresh_environment_runtime()
        ops.add_cell("x = 0\nrows = [{'a': 1}, {'a': 2}]")
        ops.add_cell(above.replace("{tmp}", str(tmp_path)))
        reader = ops.add_cell("print(x)")
        assert "7" in (await ops.run_cell(reader.id)).stdout
        only = await ops.run_cell(reader.id, mode="force")
        assert only.status == "ok", only.error
        assert "7" in only.stdout


def test_a_model_is_kept_before_the_optimizer_that_holds_it_too(tmp_path, monkeypatch):
    """Whichever pickled smaller; and a small value before either."""
    monkeypatch.setattr(module_export.shutil, "disk_usage", lambda _p: SimpleNamespace(free=1_200))
    outputs = {"model": {}, "opt": {}, "losses": {}}
    for name, size in {"model": 1_000, "opt": 990, "losses": 100}.items():
        (tmp_path / f"{name}.pickle").write_bytes(b"x" * size)
    assert _worth_keeping(tmp_path, set(outputs), 60_000, outputs) == {"model", "losses"}
    assert outputs == {"model": {}, "opt": {"not_kept": 990}, "losses": {}}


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
