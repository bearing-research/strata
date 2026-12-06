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
