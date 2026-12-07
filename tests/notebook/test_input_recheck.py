"""A page that connects, and a page left open, see a changed input without an edit.

Data lands under a mount while a personal server stays up: the notebook opened the
morning after must not show yesterday's results as ready.
"""

from __future__ import annotations

import asyncio
from typing import cast

import pytest
from fastapi import WebSocket, WebSocketDisconnect

from strata.notebook import ws
from strata.notebook.executor import CellExecutor
from strata.notebook.models import CellStatus
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from tests.notebook.e2e_fixtures import FakeNotebookWebSocket
from tests.notebook.e2e_fixtures import _reset_ws_globals as _reset


class _LiveSocket(FakeNotebookWebSocket):
    """A fake socket that stays open until the test closes it."""

    def __init__(self) -> None:
        super().__init__()
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()

    async def receive_text(self) -> str:
        item = await self._queue.get()
        if item is None:
            raise WebSocketDisconnect(code=1000)
        return item

    def close_client(self) -> None:
        self._queue.put_nowait(None)

    def told(self, cell_id: str) -> list[str]:
        return [
            f["payload"]["status"]
            for f in self.frames_of("cell_status")
            if f["payload"].get("cell_id") == cell_id
        ]


async def _until(predicate) -> None:
    for _ in range(2000):
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition never became true")


@pytest.fixture(autouse=True)
def _reset_ws_state():
    _reset()
    yield
    _reset()


@pytest.fixture
async def session(tmp_path):
    """A ready cell that reads a file under a mount."""
    from strata.notebook.routes import get_session_manager

    data = tmp_path / "data"
    data.mkdir()
    (data / "zones.csv").write_text("id,name\n1,a\n")
    notebook_dir = create_notebook(tmp_path / "nb", "Inputs")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(
        notebook_dir,
        "c1",
        f"# @mount ref {data.as_uri()} ro\nrows = (ref / 'zones.csv').read_text().count('\\n')\n",
    )
    opened = get_session_manager().open_notebook(notebook_dir)
    cell = opened.notebook_state.get_cell("c1")
    result = await CellExecutor(opened).execute_cell("c1", cell.source)
    assert result.success, result.error
    opened.compute_staleness()
    opened.mark_executed_ready("c1")
    assert cell.status == CellStatus.READY
    return opened, data


async def _connect(session) -> tuple[_LiveSocket, asyncio.Task[None]]:
    socket = _LiveSocket()
    task = asyncio.create_task(ws.notebook_websocket(cast(WebSocket, socket), session.id))
    await _until(lambda: session.id in ws._notebook_connections)
    return socket, task


async def _disconnect(socket: _LiveSocket, task: asyncio.Task[None]) -> None:
    socket.close_client()
    await task


async def test_a_page_that_connects_sees_a_file_changed_while_it_was_away(session):
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")

    socket, task = await _connect(opened)

    await _until(lambda: "stale" in socket.told("c1"))
    assert opened.notebook_state.get_cell("c1").status == CellStatus.STALE
    await _disconnect(socket, task)


async def test_a_page_left_open_sees_a_file_that_lands_later(session, monkeypatch):
    monkeypatch.setattr(ws, "_INPUT_RECHECK_SECONDS", 0.05)
    opened, data = session
    socket, task = await _connect(opened)
    await asyncio.sleep(0.2)
    assert opened.notebook_state.get_cell("c1").status == CellStatus.READY

    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")

    await _until(lambda: "stale" in socket.told("c1"))
    await _disconnect(socket, task)


async def test_the_checks_stop_when_the_last_page_leaves(session, monkeypatch):
    monkeypatch.setattr(ws, "_INPUT_RECHECK_SECONDS", 0.05)
    opened, _ = session
    first, first_task = await _connect(opened)
    second, second_task = await _connect(opened)

    await _disconnect(first, first_task)
    assert not ws._input_rechecks[opened.id].done()
    await _disconnect(second, second_task)

    assert opened.id not in ws._input_rechecks


async def test_no_check_runs_under_a_run(session, monkeypatch):
    """A run recomputes when it ends, on the loop; a walk under it would race it."""
    opened, data = session
    monkeypatch.setattr(ws, "notebook_has_active_execution", lambda notebook_id: True)
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")

    socket, task = await _connect(opened)
    await asyncio.sleep(0.2)

    assert opened.notebook_state.get_cell("c1").status == CellStatus.READY
    await _disconnect(socket, task)


async def test_pages_that_connect_together_start_one_check(session, monkeypatch):
    opened, _ = session
    checks: list[bool] = []
    recheck = ws.recheck_inputs

    async def counted(session, *, hash_mounts):
        checks.append(hash_mounts)
        await recheck(session, hash_mounts=hash_mounts)

    monkeypatch.setattr(ws, "recheck_inputs", counted)

    pages = [await _connect(opened) for _ in range(3)]
    await asyncio.sleep(0.2)

    assert checks == [True]
    for socket, task in pages:
        await _disconnect(socket, task)


async def test_the_periodic_check_starts_no_mount_hash(session, monkeypatch):
    """A mount left unhashed is a file still being written; each minute would read it whole."""
    monkeypatch.setattr(ws, "_INPUT_RECHECK_SECONDS", 0.05)
    opened, _ = session
    hashed: list[bool] = []
    compute = opened.compute_staleness_async

    async def recorded(executing=None, *, hash_mounts=True):
        hashed.append(hash_mounts)
        return await compute(executing, hash_mounts=hash_mounts)

    monkeypatch.setattr(opened, "compute_staleness_async", recorded)
    socket, task = await _connect(opened)
    await _until(lambda: len(hashed) >= 3)
    await _disconnect(socket, task)

    assert hashed[0] is True
    assert set(hashed[1:]) == {False}


async def test_no_check_runs_under_an_environment_change(session, monkeypatch):
    opened, data = session
    monkeypatch.setattr(opened, "has_active_environment_mutation", lambda **kw: True)
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")

    socket, task = await _connect(opened)
    await asyncio.sleep(0.2)

    assert opened.notebook_state.get_cell("c1").status == CellStatus.READY
    await _disconnect(socket, task)


async def test_a_run_that_starts_during_a_check_stays_running(session, monkeypatch):
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")
    compute = opened.compute_staleness_async

    async def run_starts(executing=None, *, hash_mounts=True):
        ws._notebook_execution_state[opened.id].running_cell = "c1"
        opened.mark_cell_running("c1")
        return await compute(executing, hash_mounts=hash_mounts)

    monkeypatch.setattr(opened, "compute_staleness_async", run_starts)
    socket, task = await _connect(opened)
    await _until(lambda: ws._input_checks[opened.id].done())

    assert opened.notebook_state.get_cell("c1").status == CellStatus.RUNNING
    assert "stale" not in socket.told("c1")
    ws._notebook_execution_state[opened.id].running_cell = None
    await _disconnect(socket, task)


async def test_a_run_that_begins_inside_the_walk_keeps_its_status(session, monkeypatch):
    """The walk asks which cells run as it writes its verdicts, not as it starts."""
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")
    state = ws._notebook_execution_state.setdefault(opened.id, ws.NotebookExecutionState())
    walk = opened._compute_staleness_locked

    def run_begins(*args, **kwargs):
        state.running_cell = "c1"
        opened.mark_cell_running("c1")
        return walk(*args, **kwargs)

    monkeypatch.setattr(opened, "_compute_staleness_locked", run_begins)
    await ws.recheck_inputs(opened, hash_mounts=False)
    state.running_cell = None

    assert opened.notebook_state.get_cell("c1").status == CellStatus.RUNNING


async def test_a_run_that_fails_during_a_check_stays_failed(session, monkeypatch):
    """A failed run broadcasts its error before it lets go of the cell: the check must
    not take the cell it still holds for one running."""
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")
    compute = opened.compute_staleness_async
    state = ws._notebook_execution_state.setdefault(opened.id, ws.NotebookExecutionState())

    async def run_fails(executing=None, *, hash_mounts=True):
        state.running_cell = "c1"
        opened.mark_cell_running("c1")
        opened.mark_cell_error("c1")
        return await compute(executing, hash_mounts=hash_mounts)

    monkeypatch.setattr(opened, "compute_staleness_async", run_fails)
    await ws.recheck_inputs(opened, hash_mounts=False)
    state.running_cell = None

    assert opened.notebook_state.get_cell("c1").status == CellStatus.ERROR


async def test_a_run_over_before_the_check_reports_gets_no_frame_from_it(session, monkeypatch):
    """Its verdict predates the run: the run's own frames are the last word."""
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")
    compute = opened.compute_staleness_async

    async def then_a_run(executing=None, *, hash_mounts=True):
        verdicts = await compute(executing, hash_mounts=hash_mounts)
        opened.mark_cell_running("c1")
        opened.mark_cell_error("c1")
        return verdicts

    monkeypatch.setattr(opened, "compute_staleness_async", then_a_run)
    socket, task = await _connect(opened)
    await _until(lambda: ws._input_checks[opened.id].done())

    assert "stale" not in socket.told("c1")
    await _disconnect(socket, task)


async def test_a_closed_session_stops_its_checks(session, monkeypatch):
    monkeypatch.setattr(ws, "_INPUT_RECHECK_SECONDS", 0.05)
    opened, _ = session
    socket, task = await _connect(opened)
    periodic = ws._input_rechecks[opened.id]

    ws.forget_notebook_execution_state(opened.id)
    await asyncio.sleep(0)

    assert periodic.cancelled()
    assert opened.id not in ws._input_rechecks
    await _disconnect(socket, task)


async def test_a_check_on_a_closed_session_reads_nothing(session, monkeypatch):
    opened, data = session
    (data / "zones.csv").write_text("id,name\n1,a\n2,b\n")
    opened.closed = True

    await ws.recheck_inputs(opened, hash_mounts=True)

    assert opened.notebook_state.get_cell("c1").status == CellStatus.READY


async def test_a_tick_starts_no_check_while_one_is_in_flight(session, monkeypatch):
    monkeypatch.setattr(ws, "_INPUT_RECHECK_SECONDS", 0.02)
    opened, _ = session
    release = asyncio.Event()
    walks: list[bool] = []
    compute = opened.compute_staleness_async

    async def slow(executing=None, *, hash_mounts=True):
        walks.append(hash_mounts)
        await release.wait()
        return await compute(executing, hash_mounts=hash_mounts)

    monkeypatch.setattr(opened, "compute_staleness_async", slow)
    socket, task = await _connect(opened)
    await asyncio.sleep(0.2)

    assert walks == [True]
    release.set()
    await _disconnect(socket, task)
