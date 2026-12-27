"""Two people working in one notebook session keep what is their own.

``STRATA_NOTEBOOK_SHARED_SESSIONS`` gives everyone in a tenant the same session, so what a
session holds for whoever is asking (a read prompt, an inspect REPL, a widget's move) is
held per person.
"""

from __future__ import annotations

import asyncio
from typing import cast

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient

from strata.auth.principal import principal_context
from strata.notebook import ws
from strata.notebook.inspect_repl import InspectManager, InspectSession
from strata.notebook.models import CellLanguage
from strata.notebook.parser import parse_notebook
from strata.notebook.read_confirm import ReadEstimate
from strata.notebook.routes import get_session_manager, router
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook
from strata.types import Principal
from tests.notebook.e2e_fixtures import FakeNotebookWebSocket

ANA, BO = Principal(id="ana", tenant="acme"), Principal(id="bo", tenant="acme")


@pytest.fixture
def session(tmp_path):
    notebook = create_notebook(tmp_path, "Shared")
    add_cell_to_notebook(notebook, "c1")
    session = NotebookSession(parse_notebook(notebook), notebook)
    session.refresh_environment_runtime()
    session.environment_sync_state = "ready"
    yield session
    ws._notebook_connections.pop(session.id, None)
    ws.forget_notebook_execution_state(session.id)


def _socket(session: NotebookSession) -> FakeNotebookWebSocket:
    socket = FakeNotebookWebSocket()
    ws._notebook_connections.setdefault(session.id, []).append(cast(WebSocket, socket))
    return socket


async def test_one_persons_read_prompt_does_not_answer_anothers(session, monkeypatch):
    async def asks(session, cell_ids, *, force=False):
        return [ReadEstimate("c1", "local", [], "fp", 1, 0.0)]

    monkeypatch.setattr(ws, "reads_to_confirm", asks)
    state = ws._ensure_execution_state(session.id)
    ran: list[str] = []
    sockets = {who.id: _socket(session) for who in (ANA, BO)}
    for who in (ANA, BO):

        async def replay(who=who):
            ran.append(who.id)

        with principal_context(who):
            await ws._ask_before_reading(
                cast(WebSocket, sockets[who.id]), session, state, session.id, ["c1"], replay
            )

    (prompt,) = sockets["ana"].frames_of("read_confirm_prompt")
    with principal_context(ANA):
        await ws._handle_read_confirm(
            cast(WebSocket, sockets["ana"]),
            session,
            {"prompt_id": prompt["payload"]["prompt_id"]},
            state,
            session.id,
        )

    assert sockets["ana"].frames_of("error") == []
    assert ran == ["ana"]


async def test_each_person_inspects_a_cell_in_a_process_of_their_own(session, monkeypatch):
    closed: list[InspectSession] = []

    async def start(self, notebook_session):
        self.ready = True
        return "ready"

    async def close(self):
        closed.append(self)

    monkeypatch.setattr(InspectSession, "start", start)
    monkeypatch.setattr(InspectSession, "close", close)
    inspectors = InspectManager()
    anas, _ = await inspectors.open_session("ana", "c1", session)
    bos, _ = await inspectors.open_session("bo", "c1", session)

    assert closed == []
    assert await inspectors.get_session("ana", "c1") is anas
    assert await inspectors.get_session("bo", "c1") is bos


async def test_a_widget_run_takes_no_other_persons_value(session, monkeypatch):
    """The run carries its mover's rights, which the other person may not have."""
    cell = session.notebook_state.get_cell("c1")
    cell.language = CellLanguage.WIDGET
    cell.source = "alpha = slider(0, 1, default=0.5)"
    session._analyze_and_build_dag()
    started, gate = asyncio.Event(), asyncio.Event()
    applied: list[dict] = []

    async def apply(session, cell_id, values, execution_state, notebook_id):
        applied.append(dict(values))
        started.set()
        await gate.wait()

    monkeypatch.setattr(ws, "apply_widget_values", apply)
    state = ws._ensure_execution_state(session.id)
    sockets = {who.id: _socket(session) for who in (ANA, BO)}
    for who, alpha in ((ANA, 0.25), (BO, 0.75)):
        with principal_context(who):
            await ws._handle_widget_update(
                cast(WebSocket, sockets[who.id]),
                session,
                {"cell_id": "c1", "values": {"alpha": alpha}},
                state,
                session.id,
            )
        await started.wait()
    task = state.execution_task
    gate.set()
    assert task is not None
    await task

    assert applied == [{"alpha": 0.25}]
    (refused,) = sockets["bo"].frames_of("error")
    assert refused["payload"]["code"] == "notebook_busy"


def test_a_secret_one_person_saves_reaches_the_others_panel(tmp_path):
    """The panel saves the whole environment, so an old one would drop the secret."""
    app = FastAPI()
    app.include_router(router)
    notebook = create_notebook(tmp_path, "Shared env")
    manager = get_session_manager()
    session = manager.open_notebook(notebook, skip_initial_venv_sync=True)
    other = _socket(session)
    try:
        saved = TestClient(app).put(
            f"/v1/notebooks/{session.id}/env", json={"env": {"MODEL_API_KEY": "s3cret"}}
        )
    finally:
        ws._notebook_connections.pop(session.id, None)
        manager.close_session(session.id)

    assert saved.status_code == 200, saved.text
    (state,) = other.frames_of("notebook_state")
    assert list(state["payload"]["env"]) == ["MODEL_API_KEY"]
    assert "s3cret" not in str(state)
