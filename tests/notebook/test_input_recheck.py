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
