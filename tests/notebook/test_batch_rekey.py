"""A batched cell is keyed on its inputs as the cells before it in the batch left them,
as a single run of it then would be."""

from __future__ import annotations

from pathlib import Path

import pytest

from strata.notebook import ws
from strata.notebook.executor import CellExecutor
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell


def _session(tmp_path: Path, cells: dict[str, str]) -> NotebookSession:
    nb = create_notebook(tmp_path, "Rekey")
    after = None
    for cell_id, source in cells.items():
        add_cell_to_notebook(nb, cell_id, after)
        write_cell(nb, cell_id, source)
        after = cell_id
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    return session


@pytest.mark.asyncio
async def test_a_mount_an_earlier_cell_wrote_to_is_keyed_on_what_it_holds_then(tmp_path):
    """The write is undeclared: only listing the mount at the reader's check sees it."""
    data = tmp_path / "data"
    data.mkdir()
    writer = f"from pathlib import Path\nPath({str(data / 'f.txt')!r}).write_text('x')\nw = 1\n"
    reader = f"# @mount data {data.as_uri()} ro\nnames = sorted(p.name for p in data.iterdir())\n"
    session = _session(tmp_path, {"w": writer, "r": reader, "c": "k = names\n"})
    executor = CellExecutor(session)
    notebook_id = session.notebook_state.id
    state = session.notebook_state

    batch = await ws._run_partition_batch(
        session=session,
        executor=executor,
        cells_in_run=[state.get_cell("w"), state.get_cell("r")],
        notebook_id=notebook_id,
        force=False,
        execution_state=ws._ensure_execution_state(notebook_id),
    )
    assert [r.status for r in batch.cell_results] == ["ok", "ok"]
    assert batch.cell_results[1].outputs["names"]["preview"] == ["f.txt"]

    # Keyed as a single run of it now is: one is served the batch's result.
    hit = await executor.execute_cell("r", reader)
    assert hit.cache_hit is True

    # The file goes: a run of the reader now lists nothing, so it is not served its
    # last result, which was keyed on a listing holding the file.
    (data / "f.txt").unlink()
    again = await executor.execute_cell("r", reader)

    assert again.success, again.error
    assert again.cache_hit is False
    assert again.outputs["names"]["preview"] == []


@pytest.mark.asyncio
async def test_a_cell_whose_mount_cannot_be_prepared_fails_where_it_runs(tmp_path, monkeypatch):
    """As a single run of it: the cells before it ran, the batch ends there for Run All to
    go on from."""
    from strata.notebook import run_all

    data = tmp_path / "data"
    data.mkdir()
    reader = f"# @mount data {data.as_uri()} ro\nnames = list(data.iterdir())\n"
    session = _session(tmp_path, {"a": "x = 1\n", "r": reader, "b": "y = 2\n"})
    executor = CellExecutor(session)

    async def unreachable(_specs, _cell_id):
        raise OSError("the share is gone")

    monkeypatch.setattr(executor, "_prepare_mounts", unreachable)
    told = []

    async def on_cell_event(result):
        told.append(result.cell_id)

    result = await run_all.run_batch(
        session,
        executor,
        [session.notebook_state.get_cell(c) for c in ("a", "r", "b")],
        use_cache=True,
        on_cell_event=on_cell_event,
    )

    statuses = {r.cell_id: r.status for r in result.cell_results}
    assert statuses == {"a": "ok", "r": "cell_error", "b": "not_run"}
    failed = next(r for r in result.cell_results if r.cell_id == "r")
    assert failed.error == "Mount preparation failed: the share is gone"
    assert (result.completed, result.failed_cell_id) == (False, "r")
    assert told == ["a", "r"]


@pytest.mark.asyncio
async def test_a_batched_hit_prepares_no_mount(tmp_path, monkeypatch):
    """As a single run: a remote mount downloads only for a run that needs it."""
    from strata.notebook import run_all

    data = tmp_path / "data"
    data.mkdir()
    (data / "f.txt").write_text("x")
    reader = f"# @mount data {data.as_uri()} ro\nnames = sorted(p.name for p in data.iterdir())\n"
    session = _session(tmp_path, {"a": "x = 1\n", "r": reader, "c": "k = names\n"})
    executor = CellExecutor(session)
    cells = [session.notebook_state.get_cell(c) for c in ("a", "r")]

    async def told(_result):
        return None

    first = await run_all.run_batch(session, executor, cells, use_cache=True, on_cell_event=told)
    prepare = executor._prepare_mounts
    prepared: list[str] = []

    async def counting(specs, cell_id):
        prepared.append(cell_id)
        return await prepare(specs, cell_id)

    monkeypatch.setattr(executor, "_prepare_mounts", counting)
    second = await run_all.run_batch(session, executor, cells, use_cache=True, on_cell_event=told)

    assert [r.status for r in first.cell_results] == ["ok", "ok"]
    assert [r.status for r in second.cell_results] == ["cache_hit", "cache_hit"]
    assert prepared == []


@pytest.mark.asyncio
async def test_a_miss_is_keyed_on_the_listing_its_mounts_were_prepared_with(tmp_path, monkeypatch):
    """A mount that moves between the cell's key and its preparation: it reads the later
    listing, and is keyed on it, as a single run is."""
    from strata.notebook import run_all

    data = tmp_path / "data"
    data.mkdir()
    reader = f"# @mount data {data.as_uri()} ro\nnames = sorted(p.name for p in data.iterdir())\n"
    session = _session(tmp_path, {"a": "x = 1\n", "r": reader, "c": "k = names\n"})
    executor = CellExecutor(session)
    prepare = executor._prepare_mounts

    async def moving(specs, cell_id):
        (data / "late.txt").write_text("x")  # after the key was taken
        return await prepare(specs, cell_id)

    monkeypatch.setattr(executor, "_prepare_mounts", moving)

    async def told(_result):
        return None

    cells = [session.notebook_state.get_cell(c) for c in ("a", "r")]
    batch = await run_all.run_batch(session, executor, cells, use_cache=True, on_cell_event=told)
    monkeypatch.setattr(executor, "_prepare_mounts", prepare)

    assert batch.cell_results[1].outputs["names"]["preview"] == ["late.txt"]
    hit = await executor.execute_cell("r", reader)
    assert hit.cache_hit is True
