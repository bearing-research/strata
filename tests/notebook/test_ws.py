"""Tests for WebSocket notebook execution.

Handlers (and the ``notebook_websocket`` endpoint) run in-loop against a ``FakeNotebookWebSocket``,
not ``TestClient.websocket_connect``: on macOS + Python 3.12 the TestClient portal teardown
deadlocks on session tasks created during a WS upgrade.
"""

import asyncio
import json
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from fastapi import WebSocket

from strata.notebook.parser import parse_notebook
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    write_cell,
)
from tests.conftest import hold, ran_while_held
from tests.notebook.e2e_fixtures import FakeNotebookWebSocket

_MINIMAL_PNG_LITERAL = (
    'b"\\x89PNG\\r\\n\\x1a\\n\\x00\\x00\\x00\\rIHDR\\x00\\x00\\x00\\x01\\x00\\x00\\x00\\x01'
    "\\x08\\x04\\x00\\x00\\x00\\xb5\\x1c\\x0c\\x02\\x00\\x00\\x00\\x0bIDATx\\xdac\\xfc\\xff"
    '\\x1f\\x00\\x03\\x03\\x02\\x00\\xef\\x9b\\xe0M\\x00\\x00\\x00\\x00IEND\\xaeB`\\x82"'
)
_MARKDOWN_LITERAL = '"# Title\\n\\nRendered over websocket."'

# Sentinel timestamp for protocol envelopes; no test asserts on it.
_TS = "2026-01-01T00:00:00Z"


# --- Helpers ---


def open_session(notebook_dir):
    """Open a notebook session via the route layer."""
    from strata.notebook.routes import get_session_manager

    return get_session_manager().open_notebook(notebook_dir)


def _envelope(msg_type, payload=None, *, seq=1):
    """Build a raw JSON WS protocol envelope to script ``inbound`` queues."""
    return json.dumps(
        {
            "type": msg_type,
            "seq": seq,
            "ts": _TS,
            "payload": payload if payload is not None else {},
        }
    )


def _make_fake_ws(session, *, inbound=None, headers=None):
    """Create a fake WS registered for ``session`` broadcasts; returns ``(fake, execution_state)``.

    Handlers reply both directly and through ``_broadcast_message``, so the fake must be a
    registered connection to capture every frame.
    """
    from strata.notebook.ws import _ensure_execution_state, _notebook_connections

    fake = FakeNotebookWebSocket(inbound=inbound, headers=headers)
    _notebook_connections.setdefault(session.id, []).append(cast(WebSocket, fake))
    return fake, _ensure_execution_state(session.id)


async def _wait_until(predicate, *, timeout=10.0, interval=0.005):
    """Poll until ``predicate()`` is true; fail only if it never is within ``timeout``.

    Sleeps a real interval between checks so background threads (e.g. the build server finalizing a
    cancelled build) get CPU under load. Not a timing assertion.
    """
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(
                "condition never became true while waiting on the event loop / background threads"
            )
        await asyncio.sleep(interval)


def _running_frames(fake, cell_id):
    """Return the ``cell_status: running`` frames emitted for ``cell_id``."""
    return [
        f
        for f in fake.frames_of("cell_status")
        if f["payload"].get("cell_id") == cell_id and f["payload"]["status"] == "running"
    ]


def _terminal_frames(fake, cell_id):
    """Return (output_or_error_frame, terminal_status_frame) for ``cell_id``."""
    output = next(
        (
            f
            for f in fake.sent
            if f["type"] in ("cell_output", "cell_error") and f["payload"].get("cell_id") == cell_id
        ),
        None,
    )
    terminal = next(
        (
            f
            for f in fake.sent
            if f["type"] == "cell_status"
            and f["payload"].get("cell_id") == cell_id
            and f["payload"].get("status") in ("ready", "error")
        ),
        None,
    )
    return output, terminal


# --- Fixtures ---


@pytest.fixture(autouse=True)
def _reset_ws_globals():
    """Reset per-notebook WS global state before and after every test."""
    from strata.notebook.ws import (
        _notebook_grace_tasks,
        _notebook_inspect_managers,
    )
    from tests.notebook.e2e_fixtures import _reset_ws_globals as _reset

    def _clear():
        _reset()
        _notebook_inspect_managers.clear()
        _notebook_grace_tasks.clear()

    _clear()
    yield
    _clear()


@pytest.fixture
def temp_notebook():
    """A temporary notebook with three linear cells (x, y, z)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmpdir = Path(tmpdir)
        notebook_dir = create_notebook(tmpdir, "test_notebook")

        for cell_id, source in (("root", "x = 1"), ("middle", "y = x + 1"), ("leaf", "z = y + 1")):
            add_cell_to_notebook(notebook_dir, cell_id)
            write_cell(notebook_dir, cell_id, source)

        notebook_state = parse_notebook(notebook_dir)
        yield notebook_dir, notebook_state


@pytest.fixture
def notebook_session(temp_notebook):
    """Open a session over ``temp_notebook`` and yield (notebook_dir, session)."""
    notebook_dir, _ = temp_notebook
    yield notebook_dir, open_session(notebook_dir)


# --- Sync / DAG serialization ---


@pytest.mark.asyncio
async def test_notebook_sync(notebook_session):
    from strata.notebook.ws import _handle_notebook_sync

    _, session = notebook_session
    fake, _ = _make_fake_ws(session)

    await _handle_notebook_sync(cast(WebSocket, fake), session, session.id)

    states = fake.frames_of("notebook_state")
    assert states
    state = states[-1]["payload"]
    assert {"id", "cells", "dag"} <= state.keys()


def test_serialize_dag_edges_uses_frontend_field_names(notebook_session):
    """The frontend's ``applyBackendDag`` keys off ``from_cell_id`` / ``to_cell_id``; ``from`` /
    ``to`` left the DAG view disconnected after every agent edit.
    """
    _, session = notebook_session
    edges = session.dag.serialize_edges() if session.dag else []
    assert edges, "fixture defines x->y->z, expected at least one DAG edge"
    for edge in edges:
        assert set(edge) == {"from_cell_id", "to_cell_id", "variable"}, (
            f"DAG edge field names must match the frontend contract; got {edge}"
        )


def test_broadcast_notebook_sync_emits_correct_edge_field_names(notebook_session):
    """The same contract through the full agent-broadcast path, read off the wire."""
    from strata.notebook.ws import _notebook_connections, broadcast_notebook_sync

    _, session = notebook_session
    fake = FakeNotebookWebSocket()
    _notebook_connections.setdefault(session.id, []).append(cast(WebSocket, fake))
    asyncio.run(broadcast_notebook_sync(session.id, session))

    msgs = fake.frames_of("notebook_state")
    assert msgs, "broadcast_notebook_sync did not deliver a notebook_state message"
    edges = msgs[-1]["payload"]["dag"]["edges"]
    assert edges, "fixture defines x->y->z, expected at least one DAG edge"
    for edge in edges:
        assert set(edge) == {"from_cell_id", "to_cell_id", "variable"}, (
            f"broadcast_notebook_sync emitted bad edge shape: {edge}"
        )


@pytest.mark.asyncio
async def test_notebook_sync_includes_causality_and_staleness(temp_notebook):
    """notebook_sync returns enriched cell state, not just bare DAG fields."""
    from strata.notebook.executor import CellExecutor
    from strata.notebook.ws import _handle_notebook_sync

    notebook_dir, _ = temp_notebook
    session = open_session(notebook_dir)

    executor = CellExecutor(session)
    assert (await executor.execute_cell("root", "x = 1")).success
    root = next(c for c in session.notebook_state.cells if c.id == "root")
    root.source = "x = 2"
    write_cell(notebook_dir, "root", "x = 2")
    session.re_analyze_cell("root")
    session.compute_staleness()

    fake, _ = _make_fake_ws(session)
    await _handle_notebook_sync(cast(WebSocket, fake), session, session.id)

    state = fake.frames_of("notebook_state")[-1]["payload"]
    root = next(cell for cell in state["cells"] if cell["id"] == "root")
    assert root["status"] == "stale"
    assert "staleness_reasons" in root
    assert root["causality"]["reason"] == "self"


@pytest.mark.asyncio
async def test_notebook_sync_includes_remote_execution_metadata(
    temp_notebook,
    notebook_executor_server,
    notebook_build_server,
):
    """Notebook sync keeps remote execution metadata from the live session."""
    from strata.notebook.executor import CellExecutor
    from strata.notebook.models import WorkerBackendType, WorkerSpec
    from strata.notebook.ws import _handle_notebook_sync

    notebook_dir, _ = temp_notebook
    worker_config = {
        "url": notebook_executor_server["execute_url"],
        "transport": "signed",
        "strata_url": notebook_build_server["base_url"],
    }
    notebook_build_server["config"].transforms_config["notebook_workers"] = [
        {
            "name": "gpu-http-signed",
            "backend": "executor",
            "runtime_id": "gpu-http-signed-a100",
            "config": worker_config,
        }
    ]

    session = open_session(notebook_dir)
    session.notebook_state.workers = [
        WorkerSpec(
            name="gpu-http-signed",
            backend=WorkerBackendType.EXECUTOR,
            runtime_id="gpu-http-signed-a100",
            config=worker_config,
        )
    ]
    root = next(c for c in session.notebook_state.cells if c.id == "root")
    root.worker = "gpu-http-signed"

    executor = CellExecutor(session)
    assert (await executor.execute_cell("root", "x = 1")).success

    fake, _ = _make_fake_ws(session)
    await _handle_notebook_sync(cast(WebSocket, fake), session, session.id)

    state = fake.frames_of("notebook_state")[-1]["payload"]
    root = next(cell for cell in state["cells"] if cell["id"] == "root")
    assert root["execution_method"] == "executor"
    assert root["remote_worker"] == "gpu-http-signed"
    assert root["remote_transport"] == "signed"
    assert isinstance(root["remote_build_id"], str)
    assert root["remote_build_state"] == "ready"
    assert root["remote_error_code"] is None


# --- cell_execute / display payloads ---


@pytest.mark.asyncio
async def test_cell_execute_no_cascade(notebook_session):
    from strata.notebook.ws import _handle_cell_execute

    _, session = notebook_session
    root_cell = next(
        (c for c in session.notebook_state.cells if not c.upstream_ids),
        session.notebook_state.cells[0],
    )

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": root_cell.id}, execution_state, session.id
    )
    await _drain_execution(execution_state)

    running = [
        f
        for f in fake.frames_of("cell_status")
        if f["payload"].get("status") == "running" and f["payload"]["cell_id"] == root_cell.id
    ]
    assert running
    assert fake.frames_of("cell_output") or fake.frames_of("cell_error")
    # A root cell has no upstreams, so no cascade prompt.
    assert not fake.frames_of("cascade_prompt")


async def _drain_execution(execution_state):
    """Await the background execution task scheduled by a handler, if any."""
    task = execution_state.execution_task
    if task is not None:
        await asyncio.gather(task, return_exceptions=True)


async def _run_cell_to_terminal(session, cell_id, *, msg_type="cell_execute", payload=None):
    """Drive ``cell_id`` through a handler, auto-accepting any cascade, and await its execution.

    Returns the registered fake WS so the caller can inspect emitted frames.
    """
    from strata.notebook.ws import (
        _handle_cell_execute,
        _handle_cell_execute_cascade,
        _handle_notebook_run_all,
    )

    fake, execution_state = _make_fake_ws(session)
    if msg_type == "notebook_run_all":
        await _handle_notebook_run_all(
            cast(WebSocket, fake), session, execution_state, session.id, payload or {}
        )
        await _drain_execution(execution_state)
        return fake

    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": cell_id}, execution_state, session.id
    )
    await _drain_execution(execution_state)

    prompts = fake.frames_of("cascade_prompt")
    if prompts:
        plan_id = prompts[-1]["payload"]["plan_id"]
        await _handle_cell_execute_cascade(
            cast(WebSocket, fake),
            session,
            {"cell_id": cell_id, "plan_id": plan_id},
            execution_state,
            session.id,
        )
        await _drain_execution(execution_state)
    return fake


@pytest.mark.asyncio
async def test_cell_execute_emits_explicit_display_payload(temp_notebook):
    """Image-like last-expression results go in the dedicated display payload."""
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "root",
        f"""
class Display:
    def _repr_png_(self):
        return {_MINIMAL_PNG_LITERAL}

Display()
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    assert output["type"] == "cell_output"
    assert output["payload"]["display"]["content_type"] == "image/png"
    assert output["payload"]["display"]["inline_data_url"].startswith("data:image/png;base64,")
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_cell_execute_emits_explicit_markdown_display_payload(temp_notebook):
    """Markdown last-expression results go in the dedicated display payload."""
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "root",
        f"""
class Display:
    def _repr_markdown_(self):
        return {_MARKDOWN_LITERAL}

Display()
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    assert output["type"] == "cell_output"
    assert output["payload"]["display"]["content_type"] == "text/markdown"
    assert output["payload"]["display"]["markdown_text"] == "# Title\n\nRendered over websocket."
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_cell_execute_emits_display_side_effect_payload(temp_notebook):
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "root",
        """
display(Markdown("# Side effect\\n\\nVia websocket."))
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    assert output["type"] == "cell_output"
    assert output["payload"]["display"]["content_type"] == "text/markdown"
    assert output["payload"]["display"]["markdown_text"] == "# Side effect\n\nVia websocket."
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_cell_execute_emits_multiple_display_payloads_in_order(temp_notebook):
    """Ordered visible outputs are sent together, with the last one also as display."""
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "root",
        """
display(Markdown("# First"))
42
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    payload = output["payload"]
    assert output["type"] == "cell_output"
    assert len(payload["displays"]) == 2
    assert payload["displays"][0]["content_type"] == "text/markdown"
    assert payload["displays"][0]["markdown_text"] == "# First"
    assert payload["displays"][1]["content_type"] == "json/object"
    assert payload["displays"][1]["preview"] == 42
    assert payload["display"]["content_type"] == "json/object"
    assert payload["display"]["preview"] == 42
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_cell_execute_refreshes_downstream_staleness(temp_notebook):
    """Successful execution invalidates downstream cell state immediately."""
    from strata.notebook.executor import CellExecutor

    notebook_dir, _ = temp_notebook
    session = open_session(notebook_dir)

    executor = CellExecutor(session)
    assert (await executor.execute_cell("root", "x = 1")).success
    assert (await executor.execute_cell("middle", "y = x + 1")).success
    assert (await executor.execute_cell("leaf", "z = y + 1")).success
    session.compute_staleness()

    root = next(c for c in session.notebook_state.cells if c.id == "root")
    root.source = "x = 2"
    write_cell(notebook_dir, "root", "x = 2")
    session.re_analyze_cell("root")

    fake = await _run_cell_to_terminal(session, "root")

    status_updates = [f["payload"] for f in fake.frames_of("cell_status")]
    assert any(p["cell_id"] == "root" and p["status"] == "ready" for p in status_updates)
    # After root re-runs, `middle` holds a result made from root's previous artifact
    # with its own source unchanged: stale, upstream changed, the same reason `leaf`
    # one step further down gives. Neither may stay ready.
    assert any(p["cell_id"] == "middle" and p["status"] == "stale" for p in status_updates)
    assert any(p["cell_id"] == "leaf" and p["status"] == "stale" for p in status_updates)


@pytest.mark.asyncio
async def test_cell_execute_surfaces_module_export_error(temp_notebook):
    """Unsupported cross-cell code export surfaces as a direct cell error."""
    notebook_dir, _ = temp_notebook
    # ``x`` is bound nowhere in the notebook, so it is a hard export blocker. (A
    # same-cell/upstream runtime ``x`` would be hydrated instead.)
    write_cell(notebook_dir, "root", "def add(y):\n    return x + y\n")
    write_cell(notebook_dir, "middle", "result = add(2)")
    session = open_session(notebook_dir)
    session.re_analyze_cell("root")
    session.re_analyze_cell("middle")

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    assert any(
        f["payload"].get("status") == "running" and f["payload"]["cell_id"] == "root"
        for f in fake.frames_of("cell_status")
    )
    assert output["type"] == "cell_error"
    assert "cannot be shared across cells yet" in output["payload"]["error"]
    # The slicer pinpoints the unresolved free var and the symbol that depends on it.
    assert "function `add`" in output["payload"]["error"]
    assert "x" in output["payload"]["error"]
    assert terminal["payload"]["status"] == "error"


@pytest.mark.asyncio
async def test_cell_execute_surfaces_module_export_lambda_error(temp_notebook):
    notebook_dir, _ = temp_notebook
    write_cell(notebook_dir, "root", "add = lambda y: y + 1\n")
    write_cell(notebook_dir, "middle", "result = add(2)")
    session = open_session(notebook_dir)
    session.re_analyze_cell("root")
    session.re_analyze_cell("middle")

    fake = await _run_cell_to_terminal(session, "root")
    output, terminal = _terminal_frames(fake, "root")

    assert output["type"] == "cell_error"
    assert "cannot be shared across cells yet" in output["payload"]["error"]
    assert "top-level lambdas are not shareable across cells" in output["payload"]["error"]
    assert terminal["payload"]["status"] == "error"


@pytest.mark.asyncio
async def test_cell_execute_uses_warm_pool_when_available(notebook_session, monkeypatch):
    from strata.notebook.executor import CellExecutor
    from strata.notebook.pool import PooledCellExecutor, WarmProcessPool

    _, session = notebook_session
    session.warm_pool = cast(WarmProcessPool, object())

    root_cell = next(
        (c for c in session.notebook_state.cells if not c.upstream_ids),
        session.notebook_state.cells[0],
    )

    warm_calls = 0

    async def fake_execute_with_pool(
        pool, manifest_path, notebook_dir, timeout_seconds=30, *, run_token=None, on_event=None
    ):
        nonlocal warm_calls
        warm_calls += 1
        return {
            "success": True,
            "variables": {
                "x": {
                    "content_type": "json/object",
                    "preview": 1,
                    "bytes": 1,
                    "file": "x.json",
                }
            },
            "stdout": "",
            "stderr": "",
            "mutation_warnings": [],
        }

    async def fake_store_outputs(
        self,
        cell_id,
        output_dir,
        provenance_hash,
        input_hashes,
        *,
        source_hash="",
        source="",
        env_hash="",
        variant=None,
        # Mirrors ``_stage_outputs``: a stub with an outdated signature turns any added
        # keyword into "the cell errored", far from the actual cause.
        build_env="",
        build_duration_ms=0.0,
        hardware=None,
        collected=None,
        local_run=None,
        stochastic=False,
        run_outputs=None,
        stage_records=None,
        consume_files=False,
        displayed=(),
        finalize_later=None,
        keep_run_files=False,
        hash_now=False,
        inputs=None,
        unsaved_ok=False,
    ):
        return True

    monkeypatch.setattr(
        PooledCellExecutor, "execute_with_pool", staticmethod(fake_execute_with_pool)
    )
    monkeypatch.setattr(CellExecutor, "_store_outputs", fake_store_outputs)

    fake = await _run_cell_to_terminal(session, root_cell.id)
    output, terminal = _terminal_frames(fake, root_cell.id)

    assert output["type"] == "cell_output"
    assert output["payload"]["execution_method"] == "warm"
    assert terminal["payload"]["status"] == "ready"
    assert warm_calls == 1


@pytest.mark.asyncio
async def test_notebook_run_all_emits_multiple_display_payloads_in_order(temp_notebook):
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "root",
        """
display(Markdown("# First"))
42
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "root", msg_type="notebook_run_all")
    output, terminal = _terminal_frames(fake, "root")

    payload = output["payload"]
    assert output["type"] == "cell_output"
    assert len(payload["displays"]) == 2
    assert payload["displays"][0]["content_type"] == "text/markdown"
    assert payload["displays"][0]["markdown_text"] == "# First"
    assert payload["displays"][1]["content_type"] == "json/object"
    assert payload["displays"][1]["preview"] == 42
    assert payload["display"]["content_type"] == "json/object"
    assert payload["display"]["preview"] == 42
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_run_all_on_a_host_that_refuses_says_so_on_every_cell(notebook_session, monkeypatch):
    """On a service-mode host with no harness user, the batched spawn is refused, so each cell runs
    single-cell and says why.

    The first cell reports the refusal. Its readers are not attempted, since running them would
    publish results computed from an earlier run's artifacts.
    """
    from strata.notebook.harness_user import REFUSAL

    _, session = notebook_session
    monkeypatch.setattr(
        "strata.server._state",
        SimpleNamespace(
            config=SimpleNamespace(
                deployment_mode="service", notebook_harness_user=None, auth_mode="none"
            )
        ),
    )

    fake = await _run_cell_to_terminal(session, "root", msg_type="notebook_run_all")

    errors = {f["payload"]["cell_id"]: f["payload"]["error"] for f in fake.frames_of("cell_error")}
    assert set(errors) == {"root"}
    assert all(REFUSAL in error for error in errors.values())

    blocked = {
        f["payload"]["cell_id"]: f["payload"].get("staleness_reasons")
        for f in fake.frames_of("cell_status")
        if f["payload"].get("status") == "stale"
    }
    assert {"middle", "leaf"} <= set(blocked), f"the rest of the notebook said nothing: {blocked}"
    assert all(reasons == ["upstream"] for reasons in blocked.values()), blocked


@pytest.mark.asyncio
async def test_loop_cell_keeps_its_final_iterations_display(temp_notebook):
    """The display a loop's last iteration made is saved and is still there on reopen."""
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.session import SessionManager

    notebook_dir, _ = temp_notebook
    write_cell(notebook_dir, "root", "state = 0")
    write_cell(
        notebook_dir,
        "middle",
        '# @loop max_iter=3 carry=state\nstate += 1\ndisplay(Markdown(f"step {state}"))\n',
    )
    write_cell(notebook_dir, "leaf", "z = 1")
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "middle")
    output, terminal = _terminal_frames(fake, "middle")
    assert terminal["payload"]["status"] == "ready", output
    [display] = output["payload"]["displays"]
    assert display["markdown_text"] == "step 3"
    assert display["artifact_uri"]

    [persisted] = load_runtime_state(notebook_dir).cells["middle"].display_outputs
    assert persisted["artifact_uri"] == display["artifact_uri"]

    reopened = SessionManager().open_notebook(notebook_dir)
    cell = reopened.serialize_cell(reopened.notebook_state.get_cell("middle"))
    assert [d["markdown_text"] for d in cell["display_outputs"]] == ["step 3"]
    assert cell["status"] == "ready"


@pytest.mark.asyncio
async def test_cascade_counts_only_the_cells_it_runs(temp_notebook):
    """A ready upstream is skipped: not offered in the prompt, not counted in progress."""
    notebook_dir, _ = temp_notebook
    session = open_session(notebook_dir)
    await _run_cell_to_terminal(session, "root")
    assert session.notebook_state.get_cell("root").status == "ready"

    fake = await _run_cell_to_terminal(session, "leaf")

    [prompt] = fake.frames_of("cascade_prompt")
    assert prompt["payload"]["cells_to_run"] == ["middle", "leaf"]
    progress = [
        (f["payload"]["current_cell_id"], f["payload"]["completed"], f["payload"]["total"])
        for f in fake.frames_of("cascade_progress")
    ]
    assert progress == [("middle", 0, 2), ("leaf", 1, 2), ("leaf", 2, 2)]


@pytest.mark.asyncio
async def test_cell_execute_cascade_emits_multiple_display_payloads_in_order(temp_notebook):
    notebook_dir, _ = temp_notebook
    write_cell(
        notebook_dir,
        "leaf",
        """
display(Markdown("# First"))
y + 1
""",
    )
    session = open_session(notebook_dir)

    fake = await _run_cell_to_terminal(session, "leaf")
    assert fake.frames_of("cascade_prompt"), "leaf has stale upstreams; expected a cascade prompt"
    output, terminal = _terminal_frames(fake, "leaf")

    payload = output["payload"]
    assert output["type"] == "cell_output"
    assert len(payload["displays"]) == 2
    assert payload["displays"][0]["content_type"] == "text/markdown"
    assert payload["displays"][0]["markdown_text"] == "# First"
    assert payload["displays"][1]["content_type"] == "json/object"
    assert payload["displays"][1]["preview"] == 3
    assert payload["display"]["content_type"] == "json/object"
    assert payload["display"]["preview"] == 3
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_a_cascade_blocks_only_what_reads_the_failure(temp_notebook):
    """Once a step fails the cascade skips the rest. It marked every skipped step stale,
    so an independent one lost its own error (finding 19)."""
    notebook_dir, _ = temp_notebook
    write_cell(notebook_dir, "root", "x = 1 // 0")
    write_cell(notebook_dir, "middle", "y = 1 // 0")
    write_cell(notebook_dir, "leaf", "z = x + y")
    session = open_session(notebook_dir)
    await _run_cell_to_terminal(session, "middle")

    await _run_cell_to_terminal(session, "leaf")

    status = {c.id: c.status.value for c in session.notebook_state.cells}
    assert status == {"root": "error", "middle": "error", "leaf": "stale"}


@pytest.mark.asyncio
async def test_a_cell_blocked_by_a_failure_stays_blocked_after_another_run(temp_notebook):
    """A cell skipped behind a failure is stale (it cannot run). The next run's staleness
    walk called one that never ran idle, so what a cell showed depended on what ran after
    (finding 20)."""
    notebook_dir, _ = temp_notebook
    write_cell(notebook_dir, "root", "x = 1 // 0")
    write_cell(notebook_dir, "middle", "y = x + 1")
    write_cell(notebook_dir, "leaf", "z = 3")
    session = open_session(notebook_dir)
    await _run_cell_to_terminal(session, "middle")

    await _run_cell_to_terminal(session, "leaf")

    status = {c.id: c.status.value for c in session.notebook_state.cells}
    assert status == {"root": "error", "middle": "stale", "leaf": "ready"}


@pytest.mark.asyncio
async def test_a_cascade_blocks_a_step_with_a_result_behind_a_failure(temp_notebook):
    notebook_dir, _ = temp_notebook
    session = open_session(notebook_dir)
    await _run_cell_to_terminal(session, "leaf")
    write_cell(notebook_dir, "root", "x = 1 // 0")
    session = open_session(notebook_dir)

    await _run_cell_to_terminal(session, "leaf")

    status = {c.id: c.status.value for c in session.notebook_state.cells}
    assert status == {"root": "error", "middle": "stale", "leaf": "stale"}


# --- Environment-busy / blocked ---


@pytest.mark.asyncio
async def test_cell_execute_blocked_when_environment_runtime_is_unavailable(notebook_session):
    """Execution is blocked when bootstrap left no notebook runtime."""
    from strata.notebook.ws import _handle_cell_execute

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id
    session.environment_job = None
    session.venv_python = None
    session.environment_interpreter_source = "unknown"
    session.environment_sync_state = "failed"
    session.environment_sync_error = "Failed to start notebook environment initialization: boom"
    session.environment_sync_notice = None

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": cell_id}, execution_state, session.id
    )

    errors = fake.frames_of("error")
    assert errors
    assert errors[-1]["payload"]["code"] == "ENVIRONMENT_BUSY"
    assert "environment" in errors[-1]["payload"]["error"].lower()


@pytest.mark.asyncio
async def test_cell_execute_blocked_while_environment_job_running(notebook_session):
    """Cell execution is rejected while an environment job is active."""
    from strata.notebook.session import EnvironmentJobSnapshot
    from strata.notebook.ws import _handle_cell_execute

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id
    session.environment_job = EnvironmentJobSnapshot(
        id="job-1",
        action="sync",
        command="uv sync",
        status="running",
        phase="uv_running",
        started_at=1,
    )

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": cell_id}, execution_state, session.id
    )

    errors = fake.frames_of("error")
    assert errors
    assert errors[-1]["payload"]["code"] == "ENVIRONMENT_BUSY"


def test_environment_job_submission_rejects_execution_already_accepted(monkeypatch, temp_notebook):
    """An accepted execution blocks env jobs even before its task starts."""
    from strata.notebook import ws as notebook_ws

    notebook_dir, _ = temp_notebook
    session = open_session(notebook_dir)
    execution_state = notebook_ws._ensure_execution_state(session.id)
    entered_schedule = asyncio.Event()
    release_schedule = asyncio.Event()

    async def _gated_schedule(
        websocket,
        execution_state_arg,
        notebook_id,
        requested_cell,
        operation_factory,
    ):
        del websocket, notebook_id, requested_cell, operation_factory
        assert execution_state_arg is execution_state
        entered_schedule.set()
        await release_schedule.wait()
        return True

    monkeypatch.setattr(notebook_ws, "_schedule_execution", _gated_schedule)

    async def _noop_environment_job(*_args, **_kwargs) -> None:
        return None

    monkeypatch.setattr(session.environment_jobs, "_run", _noop_environment_job)

    async def _exercise() -> None:
        fake = FakeNotebookWebSocket()
        execute_task = asyncio.create_task(
            notebook_ws._handle_cell_execute(
                cast(WebSocket, fake),
                session,
                {"cell_id": "root"},
                execution_state,
                session.id,
            )
        )
        await asyncio.wait_for(entered_schedule.wait(), timeout=1)
        try:
            with pytest.raises(RuntimeError):
                await session.environment_jobs.submit(action="sync")
        finally:
            release_schedule.set()
            await execute_task

    asyncio.run(_exercise())


# --- Worker policy reads ---


@pytest.fixture
def registry_worker(tmp_path, monkeypatch):
    """A server with an artifact store whose worker registry lists ``gpu-embedded``.

    Yields a log of ``(event, on_loop_thread)``: each registry read in the store, and
    the start (``mark_cell_running``) and result frame of each cell run.
    """

    from strata.notebook.models import WorkerBackendType, WorkerSpec
    from strata.notebook.worker_store import get_notebook_worker_store
    from strata.notebook.workers import ManagedWorkerRecord, replace_server_managed_worker_records
    from tests.conftest import run_server_with_context

    with run_server_with_context(tmp_path / "cache", tmp_path / "artifacts", "personal"):
        worker = WorkerSpec(
            name="gpu-embedded",
            backend=WorkerBackendType.EXECUTOR,
            runtime_id="a100",
            config={"url": "embedded://local"},
        )
        replace_server_managed_worker_records([ManagedWorkerRecord(worker, True)])

        log: list[tuple[str, bool]] = []
        loop_threads: set[int] = set()
        store = get_notebook_worker_store()
        real_entries = store.entries

        def _recording_entries():
            log.append(("read", threading.get_ident() in loop_threads))
            return real_entries()

        monkeypatch.setattr(store, "entries", _recording_entries)
        yield log, loop_threads


def _run_reads(log):
    """The registry reads between each run's start and its result frame."""
    runs: list[list[bool]] = []
    for event, on_loop in log:
        if event == "start":
            runs.append([])
        elif event == "result":
            runs[-1].append(None)  # closes the run
        elif event == "read" and runs and (not runs[-1] or runs[-1][-1] is not None):
            runs[-1].append(on_loop)
    return [[r for r in run if r is not None] for run in runs]


@pytest.mark.asyncio
async def test_a_cell_run_reads_the_worker_registry_once_off_the_loop(
    notebook_session, registry_worker, monkeypatch
):
    """The running frame and the run (dispatch, provenance, execution) share one read,
    made in a worker thread, and a registry change applies to the next run."""

    import strata.notebook.ws as ws_module
    from strata.notebook.workers import delete_server_managed_worker_record

    log, loop_threads = registry_worker
    loop_threads.add(threading.get_ident())
    _, session = notebook_session
    root = next(c for c in session.notebook_state.cells if c.id == "root")
    root.worker = "gpu-embedded"

    real_mark_running = session.mark_cell_running

    def _mark_running(cell_id):
        log.append(("start", False))
        return real_mark_running(cell_id)

    monkeypatch.setattr(session, "mark_cell_running", _mark_running)
    real_broadcast = ws_module._broadcast_execution_result

    async def _broadcast_result(*args, **kwargs):
        log.append(("result", False))
        return await real_broadcast(*args, **kwargs)

    monkeypatch.setattr(ws_module, "_broadcast_execution_result", _broadcast_result)

    first = await _run_cell_to_terminal(session, "root")
    (running,) = _running_frames(first, "root")
    output, _ = _terminal_frames(first, "root")

    # The frame resolved the worker from the registry, without reading it again.
    assert running["payload"]["remote_worker"] == "gpu-embedded"
    assert output["type"] == "cell_output", output
    assert _run_reads(log) == [[False]]

    delete_server_managed_worker_record("gpu-embedded")
    log.clear()
    second = await _run_cell_to_terminal(session, "root")
    output, _ = _terminal_frames(second, "root")

    assert output["type"] == "cell_error"
    assert "gpu-embedded" in output["payload"]["error"]
    assert _run_reads(log) == [[False]]


@pytest.mark.asyncio
async def test_an_executor_run_reads_the_worker_registry_once_off_the_loop(
    notebook_session, registry_worker
):
    """Without the WebSocket drive (``strata run``, MCP), the executor reads it itself."""

    from strata.notebook.executor import CellExecutor

    log, loop_threads = registry_worker
    loop_threads.add(threading.get_ident())
    _, session = notebook_session
    root = next(c for c in session.notebook_state.cells if c.id == "root")
    root.worker = "gpu-embedded"

    result = await CellExecutor(session).execute_cell("root", root.source)

    assert result.success, result.error
    assert result.remote_worker == "gpu-embedded"
    assert log == [("read", False)]


@pytest.mark.asyncio
async def test_a_nested_run_keeps_the_policy_its_enclosing_run_read(
    notebook_session, registry_worker
):
    """A local cell's run holds no policy; a remote upstream it reaches reuses the outer read."""
    from strata.notebook.workers import one_policy_read, read_worker_policy

    log, _ = registry_worker
    _, session = notebook_session
    state = session.notebook_state

    policy = await read_worker_policy(state, "gpu-embedded")
    with one_policy_read(state, policy), one_policy_read(state, None):
        assert await read_worker_policy(state, "gpu-embedded") is policy

    assert log == [("read", False)]


# --- Remote-executor consumers ---


def _http_worker_config(executor_url, *, build_url=None, transport=None):
    """Build a worker config dict for HTTP executor tests."""
    config = {"url": executor_url}
    if transport:
        config["transport"] = transport
    if build_url:
        config["strata_url"] = build_url
    return config


def _attach_worker(session, name, runtime_id, config):
    """Attach a single HTTP-executor worker to the session and return it."""
    from strata.notebook.models import WorkerBackendType, WorkerSpec

    session.notebook_state.workers = [
        WorkerSpec(
            name=name,
            backend=WorkerBackendType.EXECUTOR,
            runtime_id=runtime_id,
            config=config,
        )
    ]
    return session.notebook_state.workers[0]


@pytest.mark.asyncio
async def test_ws_execute_supports_http_executor_worker(notebook_session, notebook_executor_server):
    _, session = notebook_session
    _attach_worker(
        session,
        "gpu-http",
        "gpu-http-a100",
        _http_worker_config(notebook_executor_server["execute_url"]),
    )
    root_cell = next(c for c in session.notebook_state.cells if c.id == "root")
    root_cell.worker = "gpu-http"

    fake = await _run_cell_to_terminal(session, root_cell.id)
    output, terminal = _terminal_frames(fake, root_cell.id)

    payload = output["payload"]
    assert output["type"] == "cell_output"
    assert payload["execution_method"] == "executor"
    assert payload["remote_worker"] == "gpu-http"
    assert payload["remote_transport"] == "direct"
    assert payload["outputs"]["x"]["preview"] == 1
    assert terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_ws_execute_supports_signed_http_executor_worker(
    notebook_session,
    notebook_executor_server,
    notebook_build_server,
):
    _, session = notebook_session
    config = _http_worker_config(
        notebook_executor_server["execute_url"],
        build_url=notebook_build_server["base_url"],
        transport="signed",
    )
    notebook_build_server["config"].transforms_config["notebook_workers"] = [
        {
            "name": "gpu-http-signed",
            "backend": "executor",
            "runtime_id": "gpu-http-signed-a100",
            "config": config,
        }
    ]
    _attach_worker(session, "gpu-http-signed", "gpu-http-signed-a100", config)
    root_cell = next(c for c in session.notebook_state.cells if c.id == "root")
    root_cell.worker = "gpu-http-signed"

    fake = await _run_cell_to_terminal(session, root_cell.id)
    first_output, first_terminal = _terminal_frames(fake, root_cell.id)

    first_payload = first_output["payload"]
    assert first_output["type"] == "cell_output"
    assert first_payload["execution_method"] == "executor"
    assert first_payload["remote_worker"] == "gpu-http-signed"
    assert first_payload["remote_transport"] == "signed"
    assert isinstance(first_payload["remote_build_id"], str)
    assert first_payload["outputs"]["x"]["preview"] == 1
    assert first_terminal["payload"]["status"] == "ready"

    second = await _run_cell_to_terminal(session, root_cell.id)
    second_output, second_terminal = _terminal_frames(second, root_cell.id)

    second_payload = second_output["payload"]
    assert second_output["type"] == "cell_output"
    assert second_payload["execution_method"] == "cached"
    assert second_payload["remote_worker"] == "gpu-http-signed"
    assert second_payload["remote_transport"] == "signed"
    assert "remote_build_id" not in second_payload
    assert second_terminal["payload"]["status"] == "ready"


@pytest.mark.asyncio
async def test_ws_execute_supports_signed_http_executor_worker_with_class_instances(
    notebook_executor_server,
    notebook_build_server,
):
    """Exported class instances survive signed transport on the live WS path."""
    from strata.notebook.ws import _handle_notebook_sync

    with tempfile.TemporaryDirectory() as tmpdir:
        notebook_dir = create_notebook(Path(tmpdir), "signed_class_instances")
        add_cell_to_notebook(notebook_dir, "cell1")
        add_cell_to_notebook(notebook_dir, "cell2", "cell1")
        add_cell_to_notebook(notebook_dir, "cell3", "cell2")
        write_cell(
            notebook_dir,
            "cell1",
            """
class Person:
    name = "John"
    age = 20

    def __str__(self):
        return f"{self.name}:{self.age}"
""".strip(),
        )
        write_cell(notebook_dir, "cell2", "p = Person()")
        write_cell(notebook_dir, "cell3", "rendered = str(p)")

        config = _http_worker_config(
            notebook_executor_server["execute_url"],
            build_url=notebook_build_server["base_url"],
            transport="signed",
        )
        notebook_build_server["config"].transforms_config["notebook_workers"] = [
            {
                "name": "gpu-http-signed",
                "backend": "executor",
                "runtime_id": "gpu-http-signed-a100",
                "config": config,
            }
        ]

        session = open_session(notebook_dir)
        _attach_worker(session, "gpu-http-signed", "gpu-http-signed-a100", config)
        for cell in session.notebook_state.cells:
            cell.worker = "gpu-http-signed"

        for cell_id in ("cell1", "cell2", "cell3"):
            fake = await _run_cell_to_terminal(session, cell_id)
            output, terminal = _terminal_frames(fake, cell_id)
            payload = output["payload"]
            assert output["type"] == "cell_output"
            assert payload["execution_method"] == "executor"
            assert payload["remote_worker"] == "gpu-http-signed"
            assert payload["remote_transport"] == "signed"
            assert payload["remote_build_state"] == "ready"
            assert terminal["payload"]["status"] == "ready"

        sync_fake, _ = _make_fake_ws(session)
        await _handle_notebook_sync(cast(WebSocket, sync_fake), session, session.id)

        state = sync_fake.frames_of("notebook_state")[-1]["payload"]
        cell2 = next(cell for cell in state["cells"] if cell["id"] == "cell2")
        cell3 = next(cell for cell in state["cells"] if cell["id"] == "cell3")

        assert "p" in cell2["artifact_uris"]
        assert cell2["remote_transport"] == "signed"
        assert cell2["remote_build_state"] == "ready"
        assert cell2["status"] == "ready"
        assert cell3["remote_transport"] == "signed"
        assert cell3["remote_build_state"] == "ready"
        assert cell3["status"] == "ready"


@pytest.mark.asyncio
async def test_ws_execute_reports_unavailable_http_executor_worker(notebook_session):
    """Unreachable HTTP executor workers surface as errors on the live WS path."""
    _, session = notebook_session
    _attach_worker(
        session,
        "gpu-http-dead",
        "gpu-http-dead-a100",
        _http_worker_config("http://127.0.0.1:9/v1/execute"),
    )
    root_cell = next(c for c in session.notebook_state.cells if c.id == "root")
    root_cell.worker = "gpu-http-dead"

    fake = await _run_cell_to_terminal(session, root_cell.id)
    output, terminal = _terminal_frames(fake, root_cell.id)

    assert output["type"] == "cell_error"
    assert "Remote executor request failed" in output["payload"]["error"]
    assert terminal["payload"]["status"] == "error"


@pytest.mark.asyncio
async def test_ws_execute_reports_signed_finalize_failure(
    notebook_session,
    notebook_executor_server,
    notebook_build_server,
    monkeypatch,
):
    """Signed transport finalize failures surface as errors on the live WS path."""
    from strata.transforms.signed_urls import URLSigner

    _real_generate = URLSigner.generate_build_manifest

    _, session = notebook_session

    class _BadFinalizeManifest:
        def __init__(self, manifest):
            self._manifest = manifest

        def to_dict(self):
            data = self._manifest.to_dict()
            data["finalize_url"] = f"{data['finalize_url']}/missing-finalize"
            return data

    def fake_generate_build_manifest(self, *args, **kwargs):
        return _BadFinalizeManifest(_real_generate(self, *args, **kwargs))

    monkeypatch.setattr(URLSigner, "generate_build_manifest", fake_generate_build_manifest)

    config = _http_worker_config(
        notebook_executor_server["execute_url"],
        build_url=notebook_build_server["base_url"],
        transport="signed",
    )
    notebook_build_server["config"].transforms_config["notebook_workers"] = [
        {
            "name": "gpu-http-signed",
            "backend": "executor",
            "runtime_id": "gpu-http-signed-a100",
            "config": config,
        }
    ]
    _attach_worker(session, "gpu-http-signed", "gpu-http-signed-a100", config)
    root_cell = next(c for c in session.notebook_state.cells if c.id == "root")
    root_cell.worker = "gpu-http-signed"

    fake = await _run_cell_to_terminal(session, root_cell.id)
    output, terminal = _terminal_frames(fake, root_cell.id)

    payload = output["payload"]
    assert output["type"] == "cell_error"
    assert "Failed to finalize notebook bundle build" in payload["error"]
    assert payload["remote_worker"] == "gpu-http-signed"
    assert payload["remote_transport"] == "signed"
    assert isinstance(payload["remote_build_id"], str)
    assert payload["remote_build_state"] == "failed"
    assert payload["remote_error_code"] == "FINALIZE_FAILED"
    assert terminal["payload"]["status"] == "error"


@pytest.mark.asyncio
async def test_ws_cancelled_signed_http_executor_marks_build_failed(
    notebook_session,
    notebook_executor_server,
    notebook_build_server,
    monkeypatch,
):
    """Cancelling signed remote execution over WS fails the build cleanly."""
    from strata.notebook.ws import _handle_cell_cancel, _handle_cell_execute

    _, session = notebook_session
    started = asyncio.Event()

    async def _slow_run_harness(
        harness_path: Path,
        manifest_path: Path,
        timeout_seconds: float,
        *,
        in_flight: dict | None = None,
        build_id: str | None = None,
        log_url: str | None = None,
        checkpoint_url: str | None = None,
        env: dict[str, str] | None = None,
        interpreter: Path | None = None,
    ) -> dict[str, object]:
        del (
            harness_path,
            manifest_path,
            timeout_seconds,
            in_flight,
            build_id,
            log_url,
            checkpoint_url,
            env,
            interpreter,
        )
        started.set()
        await asyncio.sleep(60)
        return {
            "success": True,
            "variables": {"x": {"content_type": "json/object", "file": "x.json", "preview": 1}},
            "stdout": "",
            "stderr": "",
            "mutation_warnings": [],
        }

    monkeypatch.setattr("strata.notebook.remote_executor._run_harness", _slow_run_harness)

    config = _http_worker_config(
        notebook_executor_server["execute_url"],
        build_url=notebook_build_server["base_url"],
        transport="signed",
    )
    notebook_build_server["config"].transforms_config["notebook_workers"] = [
        {
            "name": "gpu-http-signed",
            "backend": "executor",
            "runtime_id": "gpu-http-signed-a100",
            "config": config,
        }
    ]
    _attach_worker(session, "gpu-http-signed", "gpu-http-signed-a100", config)
    root_cell = next(c for c in session.notebook_state.cells if c.id == "root")
    root_cell.worker = "gpu-http-signed"

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": root_cell.id}, execution_state, session.id
    )

    # Let the scheduled task broadcast ``running`` and reach the slow harness.
    await _wait_until(lambda: bool(_running_frames(fake, root_cell.id)))
    await asyncio.wait_for(started.wait(), timeout=2.0)

    await _handle_cell_cancel(session, {"cell_id": root_cell.id}, session.id)

    idle = [
        f
        for f in fake.frames_of("cell_status")
        if f["payload"].get("cell_id") == root_cell.id and f["payload"]["status"] == "idle"
    ]
    assert idle

    # The cancelled signed build must be marked failed, not left pending/building.
    # That happens on a background server thread, so wait on the build store.
    await _wait_until(
        lambda: (
            notebook_build_server["build_store"].get_stats()["building"] == 0
            and notebook_build_server["build_store"].get_stats()["pending"] == 0
        )
    )
    stats = notebook_build_server["build_store"].get_stats()
    assert stats["failed"] == 1
    assert stats["pending"] == 0
    assert stats["building"] == 0


# --- Per-socket scoping of cascade / impact responses ---


@pytest.mark.asyncio
async def test_cascade_prompt_is_sent_only_to_requesting_websocket(notebook_session):
    """A cascade prompt is a direct reply, not a broadcast to other clients."""
    from strata.notebook.ws import _handle_cell_execute, _notebook_connections

    _, session = notebook_session
    requester, execution_state = _make_fake_ws(session)
    observer = FakeNotebookWebSocket()
    _notebook_connections.setdefault(session.id, []).append(cast(WebSocket, observer))

    await _handle_cell_execute(
        cast(WebSocket, requester), session, {"cell_id": "middle"}, execution_state, session.id
    )

    prompts = requester.frames_of("cascade_prompt")
    assert prompts
    assert prompts[-1]["payload"]["cell_id"] == "middle"
    # The cascade prompt goes out via ``_send_message`` (direct), so the
    # second client must never see it.
    assert observer.frames_of("cascade_prompt") == []


@pytest.mark.asyncio
async def test_impact_preview_is_sent_only_to_requesting_websocket(notebook_session):
    """Impact preview responses stay scoped to the requesting client."""
    from strata.notebook.ws import _handle_impact_preview_request, _notebook_connections

    _, session = notebook_session
    requester, execution_state = _make_fake_ws(session)
    observer = FakeNotebookWebSocket()
    _notebook_connections.setdefault(session.id, []).append(cast(WebSocket, observer))

    await _handle_impact_preview_request(
        cast(WebSocket, requester), session, {"cell_id": "middle"}, execution_state, session.id
    )

    previews = requester.frames_of("impact_preview")
    assert previews
    assert previews[-1]["payload"]["target_cell_id"] == "middle"
    assert observer.frames_of("impact_preview") == []


# --- Inspect REPL ---


@pytest.mark.asyncio
async def test_inspect_repl_round_trip(notebook_session):
    from strata.notebook.ws import (
        _handle_inspect_close,
        _handle_inspect_eval,
        _handle_inspect_open,
    )

    _, session = notebook_session
    middle_cell = next(c for c in session.notebook_state.cells if "x" in c.references)

    fake, execution_state = _make_fake_ws(session)

    await _handle_inspect_open(
        cast(WebSocket, fake),
        session,
        {"cell_id": middle_cell.id},
        execution_state,
        session.id,
    )
    opened = fake.frames_of("inspect_result")[-1]["payload"]
    assert opened["action"] == "open"
    assert opened["ok"] is True

    await _handle_inspect_eval(
        cast(WebSocket, fake),
        session,
        {"cell_id": middle_cell.id, "expr": "x + 1"},
        execution_state,
        session.id,
    )
    evaluated = fake.frames_of("inspect_result")[-1]["payload"]
    assert evaluated["action"] == "eval"
    assert evaluated["ok"] is True
    assert evaluated["result"] == "2"
    assert evaluated["type"] == "int"

    # Every answer shape the REPL has passes the typed payload: printed output,
    # a statement, and a failure.
    async def evaluate(expr: str) -> dict:
        await _handle_inspect_eval(
            cast(WebSocket, fake),
            session,
            {"cell_id": middle_cell.id, "expr": expr},
            execution_state,
            session.id,
        )
        return fake.frames_of("inspect_result")[-1]["payload"]

    printed = await evaluate("print('hi') or x")
    assert (printed["ok"], printed["result"], printed["stdout"]) == (True, "1", "hi\n")
    statement = await evaluate("y = x")
    assert (statement["ok"], statement["type"]) == (True, "None")
    failed = await evaluate("1 / 0")
    assert failed["ok"] is False
    assert "ZeroDivisionError" in failed["error"]
    assert "result" not in failed

    # A JSON line written straight to fd 1 is not mistaken for the REPL's reply,
    # and the next answer still belongs to the next expression.
    echoed = await evaluate("__import__('os').system('echo {\"a\": 1}')")
    assert (echoed["ok"], echoed["result"]) == (True, "0")
    after = await evaluate("x + 2")
    assert (after["ok"], after["result"]) == (True, "3")

    await _handle_inspect_close(
        cast(WebSocket, fake),
        session,
        {"cell_id": middle_cell.id},
        execution_state,
        session.id,
    )
    closed = fake.frames_of("inspect_result")[-1]["payload"]
    assert closed["action"] == "close"
    assert closed["ok"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [{"a": 1}, [1, 2], None])
async def test_inspect_eval_answers_a_malformed_reply_with_an_error(
    notebook_session, monkeypatch, reply
):
    """A reply that is not an inspect answer becomes ``ok: false``, not a socket-closing raise."""
    from strata.notebook.inspect_repl import InspectManager
    from strata.notebook.ws import _handle_inspect_eval

    async def evaluate(expr):
        return reply

    async def fake_get_session(self, author, cell_id):
        return SimpleNamespace(evaluate=evaluate)

    monkeypatch.setattr(InspectManager, "get_session", fake_get_session)
    _, session = notebook_session
    fake, execution_state = _make_fake_ws(session)

    await _handle_inspect_eval(
        cast(WebSocket, fake),
        session,
        {"cell_id": "c1", "expr": "x"},
        execution_state,
        session.id,
    )

    answer = fake.frames_of("inspect_result")[-1]["payload"]
    assert (answer["cell_id"], answer["action"], answer["ok"]) == ("c1", "eval", False)
    assert "Malformed inspect reply" in answer["error"]


def _patch_inspect_manager(monkeypatch, *, close_counter):
    """Patch InspectManager.open_session / close_all and count close calls."""
    from strata.notebook.inspect_repl import InspectManager

    async def fake_open_session(self, author, cell_id, notebook_session):
        return SimpleNamespace(ready=True), "ready"

    async def fake_close_all(self):
        close_counter["count"] += 1

    monkeypatch.setattr(InspectManager, "open_session", fake_open_session)
    monkeypatch.setattr(InspectManager, "close_all", fake_close_all)


@pytest.mark.asyncio
async def test_inspect_sessions_closed_when_last_websocket_disconnects(
    notebook_session, monkeypatch
):
    """Exercises the zero-grace teardown ``_cleanup_notebook_websocket`` runs inline when the grace
    window is off or no loop is running.
    """
    from strata.notebook.ws import (
        _handle_inspect_open,
        _notebook_inspect_managers,
        _tear_down_notebook_state,
    )

    _, session = notebook_session
    close_counter = {"count": 0}
    _patch_inspect_manager(monkeypatch, close_counter=close_counter)

    middle_cell = next(c for c in session.notebook_state.cells if "x" in c.references)
    fake, execution_state = _make_fake_ws(session)

    await _handle_inspect_open(
        cast(WebSocket, fake),
        session,
        {"cell_id": middle_cell.id},
        execution_state,
        session.id,
    )
    assert fake.frames_of("inspect_result")[-1]["payload"]["ok"] is True

    # The last disconnect tears down notebook state (zero-grace path).
    await _tear_down_notebook_state(session.id, None)

    assert close_counter["count"] == 1
    assert session.id not in _notebook_inspect_managers


# --- Grace window (disconnect / reconnect) ---


@pytest.mark.asyncio
async def test_grace_window_preserves_inspect_state_on_reconnect(notebook_session, monkeypatch):
    """A reconnect within the grace window keeps inspect state, so a network blip does not drop an
    open inspect REPL.
    """
    from strata.notebook.ws import (
        _cancel_pending_grace_teardown,
        _cleanup_notebook_websocket,
        _handle_inspect_open,
        _notebook_grace_tasks,
        _notebook_inspect_managers,
    )

    _, session = notebook_session
    monkeypatch.setattr("strata.notebook.ws._GRACE_CANCEL_SECONDS", 30.0)
    close_counter = {"count": 0}
    _patch_inspect_manager(monkeypatch, close_counter=close_counter)

    cell = next(c for c in session.notebook_state.cells if "x" in c.references)
    fake, execution_state = _make_fake_ws(session)
    await _handle_inspect_open(
        cast(WebSocket, fake), session, {"cell_id": cell.id}, execution_state, session.id
    )

    # Last socket disconnects → grace task scheduled, state preserved.
    await _cleanup_notebook_websocket(session.id, cast(WebSocket, fake))
    assert session.id in _notebook_grace_tasks
    assert session.id in _notebook_inspect_managers
    assert close_counter["count"] == 0

    # Reconnect cancels the pending teardown; inspect state survives.
    _cancel_pending_grace_teardown(session.id)
    grace_task = _notebook_grace_tasks.pop(session.id, None)
    if grace_task is not None:
        await asyncio.gather(grace_task, return_exceptions=True)

    assert session.id in _notebook_inspect_managers
    assert close_counter["count"] == 0


@pytest.mark.asyncio
async def test_grace_window_expires_drops_state(notebook_session, monkeypatch):
    from strata.notebook.ws import (
        _grace_cancel_then_tear_down,
        _handle_inspect_open,
        _notebook_inspect_managers,
    )

    _, session = notebook_session
    close_counter = {"count": 0}
    _patch_inspect_manager(monkeypatch, close_counter=close_counter)

    cell = next(c for c in session.notebook_state.cells if "x" in c.references)
    fake, execution_state = _make_fake_ws(session)
    await _handle_inspect_open(
        cast(WebSocket, fake), session, {"cell_id": cell.id}, execution_state, session.id
    )
    assert session.id in _notebook_inspect_managers

    # Simulate the last socket having gone away, then run the grace-teardown body
    # directly with a zero wait.
    from strata.notebook.ws import _notebook_connections

    _notebook_connections.pop(session.id, None)
    await _grace_cancel_then_tear_down(session.id, 0.0, None)

    assert close_counter["count"] == 1
    assert session.id not in _notebook_inspect_managers


@pytest.mark.asyncio
async def test_grace_window_preserves_active_execution_on_reconnect(notebook_session, monkeypatch):
    """A running execution survives a disconnect-reconnect within the window (tmux detach mid-cell).

    Targets ``NotebookExecutionState.execution_task``, the mechanism behind cancel-on-disconnect.
    """
    from strata.notebook.ws import (
        _cancel_pending_grace_teardown,
        _cleanup_notebook_websocket,
        _ensure_execution_state,
        _notebook_execution_state,
        _notebook_grace_tasks,
    )

    _, session = notebook_session
    monkeypatch.setattr("strata.notebook.ws._GRACE_CANCEL_SECONDS", 30.0)

    async def long_sleep() -> None:
        await asyncio.sleep(60)

    fake, _ = _make_fake_ws(session)
    state = _ensure_execution_state(session.id)
    task = asyncio.create_task(long_sleep())
    state.execution_task = task
    try:
        # Last socket disconnects → grace task scheduled, execution preserved.
        await _cleanup_notebook_websocket(session.id, cast(WebSocket, fake))
        assert not task.done(), "execution task was cancelled before the grace window expired"
        assert _notebook_execution_state.get(session.id) is not None
        assert session.id in _notebook_grace_tasks

        # Reconnect cancels the pending teardown; the task stays alive.
        _cancel_pending_grace_teardown(session.id)
        grace_task = _notebook_grace_tasks.pop(session.id, None)
        if grace_task is not None:
            await asyncio.gather(grace_task, return_exceptions=True)
        assert not task.done()
        assert _notebook_execution_state.get(session.id) is not None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_grace_window_expiry_cancels_active_execution(notebook_session):
    from strata.notebook.ws import (
        _ensure_execution_state,
        _grace_cancel_then_tear_down,
        _notebook_connections,
        _notebook_execution_state,
    )

    _, session = notebook_session

    async def long_sleep() -> None:
        await asyncio.sleep(60)

    state = _ensure_execution_state(session.id)
    task = asyncio.create_task(long_sleep())
    state.execution_task = task

    # No connections remain; run the grace-teardown body directly with a
    # zero wait so the running execution task is cancelled deterministically.
    _notebook_connections.pop(session.id, None)
    await _grace_cancel_then_tear_down(session.id, 0.0, task)

    assert task.done()
    assert task.cancelled()
    # The execution is cleared; the bookkeeping object stays, because the
    # outbound sequence counter lives on it and the session is still open.
    assert _notebook_execution_state[session.id].execution_task is None
    assert _notebook_execution_state[session.id].running_cell is None


@pytest.mark.asyncio
async def test_grace_expiry_spares_a_run_started_after_the_last_disconnect(
    notebook_session, monkeypatch
):
    """A tab closed while idle must not cancel a REST/CLI/MCP run started during the window."""
    from strata.notebook.ws import (
        _cleanup_notebook_websocket,
        _notebook_execution_state,
        _notebook_grace_tasks,
        execute_cell_exclusive,
    )

    _, session = notebook_session
    grace = 4321.0
    monkeypatch.setattr("strata.notebook.ws._GRACE_CANCEL_SECONDS", grace)
    expire = asyncio.Event()
    real_sleep = asyncio.sleep

    async def gated_sleep(delay, *args, **kwargs):
        # The grace window ends when the test says so, not on a clock.
        if delay == grace:
            await expire.wait()
            return None
        return await real_sleep(delay, *args, **kwargs)

    monkeypatch.setattr(asyncio, "sleep", gated_sleep)
    cell_id = session.notebook_state.cells[0].id
    release = asyncio.Event()

    async def agent_run(_state):
        await release.wait()
        return None

    fake, _ = _make_fake_ws(session)
    await _cleanup_notebook_websocket(session.id, cast(WebSocket, fake))
    grace_task = _notebook_grace_tasks[session.id]

    run = asyncio.create_task(
        execute_cell_exclusive(session, cell_id, session.id, operation=agent_run)
    )
    await _wait_until(lambda: _notebook_execution_state[session.id].execution_task is not None)
    agent_task = _notebook_execution_state[session.id].execution_task
    assert not grace_task.done()

    expire.set()
    await asyncio.gather(grace_task, return_exceptions=True)

    assert agent_task is not None and not agent_task.done()
    assert _notebook_execution_state[session.id].execution_task is agent_task
    release.set()
    await run
    assert not agent_task.cancelled()


@pytest.mark.asyncio
async def test_grace_expiry_cancels_the_run_active_at_the_last_disconnect(
    notebook_session, monkeypatch
):
    from strata.notebook.ws import (
        _cleanup_notebook_websocket,
        _ensure_execution_state,
        _notebook_grace_tasks,
    )

    _, session = notebook_session
    monkeypatch.setattr("strata.notebook.ws._GRACE_CANCEL_SECONDS", 0.001)

    fake, _ = _make_fake_ws(session)
    state = _ensure_execution_state(session.id)
    task = asyncio.create_task(asyncio.sleep(60))
    state.execution_task = task

    await _cleanup_notebook_websocket(session.id, cast(WebSocket, fake))
    await asyncio.gather(_notebook_grace_tasks[session.id], return_exceptions=True)

    assert task.cancelled()
    assert state.execution_task is None


@pytest.mark.asyncio
async def test_last_websocket_disconnect_cancels_running_execution(notebook_session):
    from strata.notebook.ws import (
        _ensure_execution_state,
        _notebook_execution_state,
        _tear_down_notebook_state,
    )

    _, session = notebook_session
    cancelled = asyncio.Event()
    entered = asyncio.Event()

    async def long_sleep() -> None:
        entered.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    state = _ensure_execution_state(session.id)
    task = asyncio.create_task(long_sleep())
    state.execution_task = task

    # Let the task reach its sleep so the cancel unwinds through its handler.
    await _wait_until(entered.is_set)

    # Zero-grace teardown cancels the in-flight execution and drops state.
    await _tear_down_notebook_state(session.id, task)

    assert cancelled.is_set()
    assert _notebook_execution_state[session.id].execution_task is None


@pytest.mark.asyncio
async def test_a_run_outlives_the_browser_where_the_server_says_so(notebook_session, monkeypatch):
    from strata.notebook.ws import _ensure_execution_state, _tear_down_notebook_state

    _, session = notebook_session
    config = SimpleNamespace(notebook_runs_outlive_browser=True)
    monkeypatch.setattr("strata.serving.server_config", lambda: config)
    state = _ensure_execution_state(session.id)
    ends = asyncio.Event()
    state.execution_task = task = asyncio.create_task(ends.wait())

    await _tear_down_notebook_state(session.id, task)

    assert state.active_task() is task
    ends.set()
    assert await task


# --- Source update / cancel ---


@pytest.mark.asyncio
async def test_cell_source_update(notebook_session):
    """cell_source_update triggers DAG recomputation."""
    from strata.notebook.ws import _handle_cell_source_update

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_source_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": cell_id, "source": "x = 2\ny = 3"},
        execution_state,
        session.id,
    )

    dag_updates = fake.frames_of("dag_update")
    assert dag_updates
    payload = dag_updates[-1]["payload"]
    assert "edges" in payload
    assert "topological_order" in payload
    for status in fake.frames_of("cell_status"):
        assert "status" in status["payload"]


@pytest.mark.asyncio
async def test_an_edit_tells_a_live_app_view_the_cell_is_hidden(notebook_session):
    """The app view filters on ``app_hidden``, so the edit's frame must carry it."""
    from strata.notebook.ws import _handle_cell_source_update

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id
    editor, execution_state = _make_fake_ws(session)
    viewer, _ = _make_fake_ws(session)

    await _handle_cell_source_update(
        cast(WebSocket, editor),
        session,
        {"cell_id": cell_id, "source": "# @app hide\nx = 2"},
        execution_state,
        session.id,
    )

    [frame] = viewer.frames_of("dag_update")
    cells = {c["id"]: c for c in frame["payload"]["cells"]}
    assert cells[cell_id]["annotations"]["app_hidden"] is True


@pytest.mark.asyncio
async def test_typing_a_cell_whose_file_was_missing_clears_the_error(temp_notebook):
    """The edit writes the file, so the cell no longer says it is missing."""
    from strata.notebook.ws import _handle_cell_source_update

    notebook_dir, _ = temp_notebook
    (notebook_dir / "cells" / "root.py").unlink()
    session = open_session(notebook_dir)
    root = session.notebook_state.get_cell("root")
    assert [d.code for d in root.annotation_diagnostics] == ["cell_file_missing"]

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_source_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "root", "source": "x = 1"},
        execution_state,
        session.id,
    )

    assert (notebook_dir / "cells" / "root.py").read_text() == "x = 1"
    assert session.notebook_state.get_cell("root").annotation_diagnostics == []


@pytest.mark.asyncio
async def test_cell_source_update_carries_the_text_to_other_tabs(notebook_session):
    """A second tab on the session gets the edited text; the editing tab does not.

    Without it the second tab keeps the old text and its next edit overwrites the first
    tab's. Echoing it to the sender could revert keystrokes typed since the flush.
    """
    from strata.notebook.ws import _handle_cell_source_update

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id
    editor, execution_state = _make_fake_ws(session)
    other, _ = _make_fake_ws(session)

    await _handle_cell_source_update(
        cast(WebSocket, editor),
        session,
        {"cell_id": cell_id, "source": "x = 2  # tab 1"},
        execution_state,
        session.id,
    )

    [own] = editor.frames_of("dag_update")
    [theirs] = other.frames_of("dag_update")
    assert own["seq"] == theirs["seq"]

    def sources(frame):
        return {c["id"]: c.get("source") for c in frame["payload"]["cells"]}

    assert sources(theirs)[cell_id] == "x = 2  # tab 1"
    assert all(src is None for cid, src in sources(theirs).items() if cid != cell_id)
    assert all(src is None for src in sources(own).values())


@pytest.mark.asyncio
async def test_cell_cancel(notebook_session):
    """cell_cancel with no running execution marks the cell idle."""
    from strata.notebook.ws import _handle_cell_cancel

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_cancel(session, {"cell_id": cell_id}, session.id)

    statuses = fake.frames_of("cell_status")
    assert statuses
    assert statuses[-1]["payload"]["status"] == "idle"


@pytest.mark.asyncio
async def test_cell_cancel_interrupts_running_execution(notebook_session, monkeypatch):
    from strata.notebook.executor import CellExecutor
    from strata.notebook.ws import _handle_cell_cancel, _handle_cell_execute

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id
    cancelled = asyncio.Event()

    async def fake_execute_cell(
        self, cell_id: str, source: str, timeout_seconds: float = 30, *, init=None
    ):
        del self, cell_id, source, timeout_seconds
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    monkeypatch.setattr(CellExecutor, "execute_cell", fake_execute_cell)

    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(
        cast(WebSocket, fake), session, {"cell_id": cell_id}, execution_state, session.id
    )

    # Let the scheduled background task broadcast ``running`` and reach its
    # long sleep before we cancel it.
    await _wait_until(lambda: bool(_running_frames(fake, cell_id)))

    await _handle_cell_cancel(session, {"cell_id": cell_id}, session.id)

    idle = [
        f
        for f in fake.frames_of("cell_status")
        if f["payload"].get("cell_id") == cell_id and f["payload"]["status"] == "idle"
    ]
    assert idle
    assert cancelled.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("msg_type", ["notebook_run_all", "notebook_rerun_all"])
async def test_cancelling_a_queued_cell_of_a_batch_stops_the_run(
    temp_notebook, monkeypatch, msg_type
):
    """A batch reports only finished cells, so the stop must not depend on which one ran last.

    The batch is faked: a real harness outlives a cancelled batch until #1269 lands.
    """
    from strata.notebook.executor import BatchCellResult, BatchExecutionResult, CellExecutor
    from strata.notebook.models import CellStatus
    from strata.notebook.ws import (
        _handle_cell_cancel,
        _handle_notebook_rerun_all,
        _handle_notebook_run_all,
    )

    notebook_dir, _ = temp_notebook
    write_cell(notebook_dir, "middle", "import time\ntime.sleep(60)\ny = x + 1")
    session = open_session(notebook_dir)
    sleeping = asyncio.Event()
    cancelled = asyncio.Event()
    emitted: list[str] = []

    async def fake_execute_batch(self, cell_specs, *, on_cell_event=None, **kwargs):
        del self, kwargs
        assert on_cell_event is not None
        for spec in cell_specs:
            if spec["cell_id"] == "middle":
                sleeping.set()
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    cancelled.set()
                    raise
            await on_cell_event(BatchCellResult(cell_id=spec["cell_id"], status="ok"))
            emitted.append(spec["cell_id"])
        return BatchExecutionResult(cell_results=[], completed=True)

    monkeypatch.setattr(CellExecutor, "execute_batch", fake_execute_batch)

    handler = (
        _handle_notebook_run_all if msg_type == "notebook_run_all" else _handle_notebook_rerun_all
    )
    fake, execution_state = _make_fake_ws(session)
    await handler(cast(WebSocket, fake), session, execution_state, session.id, {})
    run = execution_state.execution_task
    assert run is not None
    try:
        await _wait_until(sleeping.is_set)
        assert emitted == ["root"]

        await _handle_cell_cancel(session, {"cell_id": "middle"}, session.id)

        assert cancelled.is_set()
        assert run.done()
        assert emitted == ["root"]
        assert session.notebook_state.get_cell("middle").status != CellStatus.READY
        assert session.notebook_state.get_cell("leaf").status != CellStatus.READY
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)


@pytest.mark.asyncio
async def test_stale_cell_cancel_does_not_clobber_ready_state(notebook_session):
    """A late cancel does not rewrite a completed cell back to idle."""
    from strata.notebook.ws import _handle_cell_cancel

    _, session = notebook_session
    cell_id = session.notebook_state.cells[0].id

    fake = await _run_cell_to_terminal(session, cell_id)
    _, terminal = _terminal_frames(fake, cell_id)
    assert terminal["payload"]["status"] == "ready"

    cancel_fake, execution_state = _make_fake_ws(session)
    await _handle_cell_cancel(session, {"cell_id": cell_id}, session.id)

    idle = [
        f
        for f in cancel_fake.frames_of("cell_status")
        if f["payload"].get("cell_id") == cell_id and f["payload"].get("status") == "idle"
    ]
    assert idle == []
    cell = session.notebook_state.get_cell(cell_id)
    assert cell.status.value == "ready"


# --- Malformed dispatch / variant add ---


@pytest.mark.asyncio
async def test_malformed_cell_execute_missing_cell_id(notebook_session):
    """cell_execute with no cell_id produces a generic error frame."""
    from strata.notebook.ws import _handle_cell_execute

    _, session = notebook_session
    fake, execution_state = _make_fake_ws(session)
    await _handle_cell_execute(cast(WebSocket, fake), session, {}, execution_state, session.id)

    errors = fake.frames_of("error")
    assert errors
    assert "error" in errors[-1]["payload"]


@pytest.mark.asyncio
async def test_variant_add_broadcasts_new_cell():
    """variant_add broadcasts notebook_state with the new cell's payload; dag_update alone makes the
    frontend skip the cell.
    """
    from strata.notebook.ws import _handle_variant_add

    with tempfile.TemporaryDirectory() as tmpdir:
        notebook_dir = create_notebook(Path(tmpdir), "variant_ws", initialize_environment=False)
        add_cell_to_notebook(notebook_dir, "model_a")
        write_cell(notebook_dir, "model_a", "# @variant g a\npreds = 1\n")

        session = open_session(notebook_dir)
        fake, execution_state = _make_fake_ws(session)
        await _handle_variant_add(
            cast(WebSocket, fake), session, {"group": "g"}, execution_state, session.id
        )

    states = fake.frames_of("notebook_state")
    assert states
    cells = states[-1]["payload"]["cells"]
    new_cells = [c for c in cells if c.get("variant_name") == "a_copy"]
    assert len(new_cells) == 1
    assert "# @variant g a_copy" in new_cells[0]["source"]
    assert "preds = 1" in new_cells[0]["source"]
    # New variant is active; old becomes inactive.
    assert new_cells[0]["variant_active"] is True
    old = next(c for c in cells if c.get("variant_name") == "a")
    assert old["variant_active"] is False


# --- notebook_websocket upgrade ---


@pytest.mark.asyncio
async def test_unknown_notebook_closes_upgrade(monkeypatch):
    """A non-existent notebook closes the upgrade instead of accepting it."""
    from strata.notebook import ws as notebook_ws

    monkeypatch.setattr(
        notebook_ws, "_get_session_manager", lambda: SimpleNamespace(get_session=lambda _id: None)
    )

    fake = FakeNotebookWebSocket()
    await notebook_ws.notebook_websocket(cast(WebSocket, fake), "nonexistent")

    assert fake.accepted is False
    assert fake.closed == (1008, "Notebook not found")


@pytest.mark.asyncio
async def test_endpoint_dispatch_handles_malformed_message(notebook_session):
    """A scripted malformed message through the endpoint returns an error frame."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(inbound=[_envelope("cell_execute")])  # missing cell_id

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.accepted is True
    assert fake.frames_of("error")
    assert "error" in fake.frames_of("error")[-1]["payload"]


@pytest.mark.asyncio
async def test_endpoint_dispatch_unknown_message_type(notebook_session):
    """An unknown message type yields an 'Unknown message type' error frame."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(inbound=[_envelope("not_a_real_type")])

    await notebook_websocket(cast(WebSocket, fake), session.id)

    errors = fake.frames_of("error")
    assert errors
    assert "Unknown message type" in errors[-1]["payload"]["error"]


class TestRunningPayloadHelper:
    """``_running_payload`` decorates ``cell_status: running`` with remote worker metadata.

    Local cells keep the minimal payload; remote cells add ``remote_worker`` and
    ``remote_transport`` for the UI's live dispatch badge.
    """

    @staticmethod
    def _build_session(tmp_path, cells):
        """Build a NotebookSession with the given (cell_id, source) pairs.

        Two HTTP-executor workers are registered: a DataFusion cluster on 9000 and a GPU worker on
        9001.
        """
        from strata.notebook.models import WorkerBackendType, WorkerSpec
        from strata.notebook.session import NotebookSession

        notebook_dir = create_notebook(tmp_path, "RunningPayloadTest", initialize_environment=False)
        prev_id = None
        for cell_id, source in cells:
            add_cell_to_notebook(notebook_dir, cell_id, prev_id)
            write_cell(notebook_dir, cell_id, source)
            prev_id = cell_id

        state = parse_notebook(notebook_dir)
        state.workers = [
            WorkerSpec(
                name="df-cluster",
                backend=WorkerBackendType.EXECUTOR,
                runtime_id="df-cluster",
                config={"url": "http://127.0.0.1:9000/v1/execute"},
            ),
            WorkerSpec(
                name="gpu-fly",
                backend=WorkerBackendType.EXECUTOR,
                runtime_id="gpu-fly",
                config={"url": "http://127.0.0.1:9001/v1/execute"},
            ),
        ]
        return NotebookSession(state, notebook_dir)

    def test_local_cell_returns_minimal_payload(self, tmp_path):
        from strata.notebook.ws import _running_payload

        session = self._build_session(tmp_path, [("c1", "x = 1")])
        payload = _running_payload(session, "c1", "x = 1")
        assert payload == {"cell_id": "c1", "status": "running"}

    def test_remote_cell_annotation_adds_worker_metadata(self, tmp_path):
        from strata.notebook.ws import _running_payload

        source = "# @worker gpu-fly\ny = 2"
        session = self._build_session(tmp_path, [("c1", source)])
        payload = _running_payload(session, "c1", source)
        assert payload["cell_id"] == "c1"
        assert payload["status"] == "running"
        assert payload["remote_worker"] == "gpu-fly"
        assert payload["remote_transport"] == "direct"

    def test_df_cluster_annotation_routes_to_df_cluster(self, tmp_path):
        from strata.notebook.ws import _running_payload

        source = "# @worker df-cluster\nz = 3"
        session = self._build_session(tmp_path, [("c1", source)])
        payload = _running_payload(session, "c1", source)
        assert payload["remote_worker"] == "df-cluster"

    def test_unknown_worker_falls_back_to_minimal_payload(self, tmp_path):
        from strata.notebook.ws import _running_payload

        source = "# @worker nonexistent-worker\nw = 4"
        session = self._build_session(tmp_path, [("c1", source)])
        payload = _running_payload(session, "c1", source)
        # Unknown worker name resolves to None → we drop the remote fields
        # rather than broadcasting a lie.
        assert "remote_worker" not in payload
        assert payload == {"cell_id": "c1", "status": "running"}

    def test_cell_level_worker_override_is_respected(self, tmp_path):
        from strata.notebook.ws import _running_payload

        session = self._build_session(tmp_path, [("c1", "q = 5")])
        # No annotation, but the cell has a persisted worker override
        cell = next(c for c in session.notebook_state.cells if c.id == "c1")
        cell.worker = "df-cluster"

        payload = _running_payload(session, "c1", "q = 5")
        assert payload["remote_worker"] == "df-cluster"


# --- Prompt-cell streaming broadcast wiring ---


@pytest.mark.asyncio
async def test_make_executor_with_progress_wires_prompt_delta_broadcast(
    notebook_session, monkeypatch
):
    """``on_prompt_delta`` is wired to a ``cell_output_delta`` broadcast, tested through the
    callback.
    """
    from strata.notebook import ws as ws_module
    from strata.notebook.ws import _make_executor_with_progress

    _, session = notebook_session
    broadcasts: list[tuple[str, dict]] = []

    async def fake_broadcast(notebook_id, message):
        broadcasts.append((notebook_id, message))

    monkeypatch.setattr(ws_module, "_broadcast_message", fake_broadcast)

    executor = _make_executor_with_progress(session, "nb-stream-test")
    assert executor.on_prompt_delta is not None
    assert executor.on_iteration_complete is not None

    payload = {"cell_id": "p1", "attempt": 1, "kind": "delta", "text": "chunk"}
    await executor.on_prompt_delta(payload)

    assert len(broadcasts) == 1
    notebook_id, message = broadcasts[0]
    assert notebook_id == "nb-stream-test"
    assert message["type"] == "cell_output_delta"
    assert message["payload"] == payload
    assert isinstance(message["seq"], int)


@pytest.mark.asyncio
async def test_final_output_seq_is_newer_than_streamed_deltas(notebook_session, monkeypatch):
    """Deltas share the per-notebook seq counter, so the final ``cell_output`` must carry a later
    seq than every delta or seq-ordering clients treat it as stale.
    """
    from strata.notebook import ws as ws_module
    from strata.notebook.executor import CellExecutionResult
    from strata.notebook.ws import _ensure_execution_state, execute_cell_and_broadcast

    _, session = notebook_session
    broadcasts: list[dict] = []

    async def fake_broadcast(notebook_id, message):
        broadcasts.append(message)

    monkeypatch.setattr(ws_module, "_broadcast_message", fake_broadcast)

    class _StreamingStubExecutor:
        """Emits two prompt deltas mid-execution, then returns success."""

        def __init__(self, session, warm_pool=None):
            self.on_iteration_complete = None
            self.on_prompt_delta = None
            self.upstream_results = {}

        async def execute_cell(self, cell_id, source, *, init=None):
            assert self.on_prompt_delta is not None
            for chunk in ("hel", "lo"):
                await self.on_prompt_delta(
                    {"cell_id": cell_id, "attempt": 1, "kind": "delta", "text": chunk}
                )
            return CellExecutionResult(cell_id=cell_id, success=True)

    monkeypatch.setattr(ws_module, "CellExecutor", _StreamingStubExecutor)

    # The registry-backed state is what the WS handler passes, and
    # ``next_notebook_sequence`` draws delta seqs from the same counter.
    execution_state = _ensure_execution_state("nb-seq-test")
    try:
        await execute_cell_and_broadcast(
            session,
            "root",
            execution_state,
            "nb-seq-test",
        )
    finally:
        ws_module._notebook_execution_state.pop("nb-seq-test", None)

    running = next(
        m for m in broadcasts if m["type"] == "cell_status" and m["payload"]["status"] == "running"
    )
    deltas = [m for m in broadcasts if m["type"] == "cell_output_delta"]
    output = next(m for m in broadcasts if m["type"] == "cell_output")

    assert len(deltas) == 2
    assert all(d["seq"] > running["seq"] for d in deltas)
    assert output["seq"] > max(d["seq"] for d in deltas)


@pytest.mark.asyncio
async def test_widget_update_persists_value_and_stales_downstream(tmp_path):
    """widget_update persists the value, re-materializes the widget artifact, and marks the
    downstream consumer STALE.
    """
    from strata.notebook.models import CellLanguage, CellStatus
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Widget WS")
    add_cell_to_notebook(nb, "controls", None)
    add_cell_to_notebook(nb, "consume", "controls")
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell("controls").source = "alpha = slider(0, 1, default=0.5)"
    session.notebook_state.get_cell("consume").source = "beta = alpha * 2\nbeta"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"  # unblock the WS execute gate

    # Run the consumer to READY; this cascades the widget cell (alpha=0.5) first.
    await _run_cell_to_terminal(session, "consume")
    assert session.notebook_state.get_cell("consume").status == CellStatus.READY

    # Drag alpha to 0.25.
    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.25}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)

    # Value persisted to runtime.json (not notebook.toml).
    assert load_runtime_state(session.path).cells["controls"].widget_values == {"alpha": 0.25}

    # The widget's value artifact now holds 0.25.
    mgr = session.get_artifact_manager()
    art = mgr.artifact_store.get_latest_version(
        f"nb_{session.notebook_state.id}_cell_controls_var_alpha"
    )
    assert json.loads(mgr.load_artifact_data(art.id, art.version)) == 0.25

    # Downstream consumer flipped STALE (its input changed).
    assert session.notebook_state.get_cell("consume").status == CellStatus.STALE


@pytest.mark.asyncio
async def test_widget_update_rejects_non_widget_cell(tmp_path):
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Not Widget")
    add_cell_to_notebook(nb, "py", None)
    session = NotebookSession(parse_notebook(nb), nb)
    session.notebook_state.get_cell("py").source = "x = 1"
    session._analyze_and_build_dag()

    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "py", "values": {"x": 1}},
        execution_state,
        session.id,
    )
    assert fake.frames_of("error")


@pytest.mark.asyncio
async def test_live_widget_auto_cascades_cheap_downstream(tmp_path):
    """A `# @live` widget cell auto-runs cheap downstream cells on a value change."""
    from strata.notebook.models import CellLanguage, CellStatus
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Live Widget")
    add_cell_to_notebook(nb, "controls", None)
    add_cell_to_notebook(nb, "consume", "controls")
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell(
        "controls"
    ).source = "# @live\nalpha = slider(0, 1, default=0.5)"
    session.notebook_state.get_cell("consume").source = "beta = alpha * 2\nbeta"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    from strata.notebook.session import ExecutionSample

    await _run_cell_to_terminal(session, "consume")
    assert session.notebook_state.get_cell("consume").status == CellStatus.READY
    # Pin the recorded duration below the auto-run cost gate so the result doesn't
    # depend on the harness's real speed, which can exceed it under load.
    session.execution_history["consume"] = [ExecutionSample(duration_ms=1.0, cache_hit=False)]

    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.25}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)

    # Live mode re-ran the downstream cell: READY again, not left STALE.
    assert session.notebook_state.get_cell("consume").status == CellStatus.READY


@pytest.mark.asyncio
async def test_live_cost_gate_leaves_expensive_downstream_stale(tmp_path):
    """A downstream cell whose last run was expensive stays STALE under live mode."""
    from strata.notebook.models import CellLanguage, CellStatus
    from strata.notebook.session import ExecutionSample, NotebookSession
    from strata.notebook.ws import _LIVE_COST_THRESHOLD_MS, _handle_widget_update

    nb = create_notebook(tmp_path, "Live Cost Gate")
    add_cell_to_notebook(nb, "controls", None)
    add_cell_to_notebook(nb, "consume", "controls")
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell(
        "controls"
    ).source = "# @live\nalpha = slider(0, 1, default=0.5)"
    session.notebook_state.get_cell("consume").source = "beta = alpha * 2\nbeta"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    await _run_cell_to_terminal(session, "consume")
    # Pretend the consumer's last run was very slow, over the auto-run gate.
    session.execution_history["consume"] = [
        ExecutionSample(duration_ms=_LIVE_COST_THRESHOLD_MS + 1000, cache_hit=False)
    ]

    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.25}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)

    # The expensive cell was NOT auto-run; it stays STALE for a manual run.
    assert session.notebook_state.get_cell("consume").status == CellStatus.STALE


@pytest.mark.asyncio
async def test_live_widget_reruns_all_downstream_leaves(tmp_path):
    """A `# @live` change reruns every cheap downstream cell, not just the first.

    Running one sibling recomputes staleness and demotes the other from STALE to IDLE, so the
    cascade snapshots its targets up front.
    """
    from strata.notebook.models import CellLanguage, CellStatus
    from strata.notebook.session import ExecutionSample, NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Live Two Leaves")
    add_cell_to_notebook(nb, "controls", None)
    add_cell_to_notebook(nb, "leaf_a", "controls")
    add_cell_to_notebook(nb, "leaf_b", "leaf_a")
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell(
        "controls"
    ).source = "# @live\nalpha = slider(0, 1, default=0.5)"
    # Both leaves read the control and produce a display output, with no edge between
    # them, like the example's table + plot cells.
    session.notebook_state.get_cell("leaf_a").source = "a = alpha * 2\na"
    session.notebook_state.get_cell("leaf_b").source = "b = alpha * 3\nb"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    await _run_cell_to_terminal(session, "leaf_a")
    await _run_cell_to_terminal(session, "leaf_b")
    for cid in ("leaf_a", "leaf_b"):
        assert session.notebook_state.get_cell(cid).status == CellStatus.READY
        # Pin durations below the cost gate so neither is skipped as expensive.
        session.execution_history[cid] = [ExecutionSample(duration_ms=1.0, cache_hit=False)]

    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.25}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)

    # BOTH downstream leaves re-ran; neither was skipped and left stale/idle.
    assert session.notebook_state.get_cell("leaf_a").status == CellStatus.READY
    assert session.notebook_state.get_cell("leaf_b").status == CellStatus.READY


@pytest.mark.asyncio
async def test_read_only_viewer_rejects_mutations_but_allows_widget_update(tmp_path):
    """A `?role=viewer` (app-mode) connection can drive widgets and sync; every mutation frame gets
    a `read_only` error.
    """
    from strata.notebook.ws import notebook_websocket

    notebook_dir = create_notebook(tmp_path, "App View")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    session = open_session(notebook_dir)

    # Viewer sends a source edit (mutation) then a widget_update.
    viewer = FakeNotebookWebSocket(
        inbound=[
            _envelope("cell_source_update", {"cell_id": "c1", "source": "y = 2"}),
            _envelope("widget_update", {"cell_id": "c1", "values": {"a": 1}}),
        ],
        query_params={"role": "viewer"},
    )
    await notebook_websocket(cast(WebSocket, viewer), session.id)

    errors = [f for f in viewer.sent if f["type"] == "error"]
    codes = [f["payload"].get("code") for f in errors]
    # The mutation was rejected read-only …
    assert "read_only" in codes
    # … but widget_update passed the gate (it errors only because c1 isn't a widget
    # cell, not as a read_only rejection).
    assert any(
        e["payload"].get("code") != "read_only" and "widget" in e["payload"].get("error", "")
        for e in errors
    )


@pytest.mark.asyncio
async def test_editor_connection_allows_mutations(tmp_path):
    """A connection with no role is not read-only; mutations pass the gate."""
    from strata.notebook.ws import notebook_websocket

    notebook_dir = create_notebook(tmp_path, "Editor")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    session = open_session(notebook_dir)

    editor = FakeNotebookWebSocket(
        inbound=[_envelope("cell_source_update", {"cell_id": "c1", "source": "x = 2"})],
    )
    await notebook_websocket(cast(WebSocket, editor), session.id)

    codes = [f["payload"].get("code") for f in editor.sent if f["type"] == "error"]
    assert "read_only" not in codes


# --- execute_cell_exclusive: the REST/MCP drive's reservation ---


class _GatedStubExecutor:
    """Executor stub whose execute blocks on an event, holding a run in flight."""

    started: asyncio.Event
    release: asyncio.Event

    def __init__(self, session, warm_pool=None):
        self.on_iteration_complete = None
        self.on_prompt_delta = None
        # The real executor records the upstreams a run settled; the caller
        # reads them to tell a client about those cells.
        self.upstream_results = {}

    async def execute_cell(self, cell_id, source, *, init=None):
        from strata.notebook.executor import CellExecutionResult

        type(self).started.set()
        await type(self).release.wait()
        return CellExecutionResult(cell_id=cell_id, success=True)


@pytest.mark.asyncio
async def test_exclusive_run_rejects_concurrent_run(notebook_session, monkeypatch):
    """A second REST/MCP run while one is in flight raises NotebookBusyError."""
    from strata.notebook import ws as ws_module
    from strata.notebook.ws import NotebookBusyError, execute_cell_exclusive

    _, session = notebook_session
    _GatedStubExecutor.started = asyncio.Event()
    _GatedStubExecutor.release = asyncio.Event()
    monkeypatch.setattr(ws_module, "CellExecutor", _GatedStubExecutor)

    first = asyncio.create_task(execute_cell_exclusive(session, "root", session.id))
    await _GatedStubExecutor.started.wait()

    with pytest.raises(NotebookBusyError, match="already executing"):
        await execute_cell_exclusive(session, "middle", session.id)

    _GatedStubExecutor.release.set()
    result = await first
    assert result is not None and result.success

    # Reservation fully released: a follow-up run is admitted again.
    _GatedStubExecutor.started = asyncio.Event()
    _GatedStubExecutor.release = asyncio.Event()
    _GatedStubExecutor.release.set()
    result2 = await execute_cell_exclusive(session, "middle", session.id)
    assert result2 is not None and result2.success


@pytest.mark.asyncio
async def test_exclusive_run_blocks_ws_reservation(notebook_session, monkeypatch):
    """While a REST/MCP run is in flight, the WS reservation path sees the notebook as busy."""
    from strata.notebook import ws as ws_module
    from strata.notebook.ws import (
        _ensure_execution_state,
        _reserve_execution_request,
        execute_cell_exclusive,
    )

    _, session = notebook_session
    _GatedStubExecutor.started = asyncio.Event()
    _GatedStubExecutor.release = asyncio.Event()
    monkeypatch.setattr(ws_module, "CellExecutor", _GatedStubExecutor)

    task = asyncio.create_task(execute_cell_exclusive(session, "root", session.id))
    await _GatedStubExecutor.started.wait()

    state = _ensure_execution_state(session.id)
    busy = await _reserve_execution_request(state, "middle")
    assert busy == "root"

    _GatedStubExecutor.release.set()
    await task


@pytest.mark.asyncio
async def test_exclusive_run_is_cancellable(notebook_session, monkeypatch):
    """The REST/MCP run registers as the execution task, so cell_cancel and grace teardown can
    cancel it.
    """
    from strata.notebook import ws as ws_module
    from strata.notebook.ws import _ensure_execution_state, execute_cell_exclusive

    _, session = notebook_session
    _GatedStubExecutor.started = asyncio.Event()
    _GatedStubExecutor.release = asyncio.Event()
    monkeypatch.setattr(ws_module, "CellExecutor", _GatedStubExecutor)

    caller = asyncio.create_task(execute_cell_exclusive(session, "root", session.id))
    await _GatedStubExecutor.started.wait()

    state = _ensure_execution_state(session.id)
    active = state.active_task()
    assert active is not None  # visible to cell_cancel

    active.cancel()
    result = await caller  # a cancelled run surfaces as such, not as a crash or a failure
    assert result is not None
    assert not result.success and result.error_code == "cancelled"
    assert state.active_task() is None  # state fully reset


# --- WS lifecycle hardening ---


@pytest.mark.asyncio
async def test_reservation_released_when_plan_raises(notebook_session, monkeypatch):
    """An exception between reserve and schedule (e.g. CascadePlanner.plan) releases the
    reservation.

    Otherwise, with a second tab keeping execution state alive, every later run is refused as busy.
    """
    from strata.notebook import ws as ws_module
    from strata.notebook.ws import (
        _handle_cell_execute,
        _release_execution_request,
        _reserve_execution_request,
    )

    _, session = notebook_session
    fake, execution_state = _make_fake_ws(session)

    class _BoomPlanner:
        def __init__(self, session):
            pass

        def plan(self, cell_id):
            raise RuntimeError("planner exploded")

    monkeypatch.setattr(ws_module, "CascadePlanner", _BoomPlanner)

    with pytest.raises(RuntimeError, match="planner exploded"):
        await _handle_cell_execute(
            cast(WebSocket, fake), session, {"cell_id": "root"}, execution_state, session.id
        )

    # The reservation is free again: a fresh reserve succeeds.
    assert await _reserve_execution_request(execution_state, "middle") is None
    await _release_execution_request(execution_state, "middle")


@pytest.mark.asyncio
async def test_busy_run_refusal_names_the_refused_cell(notebook_session):
    """A run refused because another holds the notebook says so with a code and the cell.

    The browser shows the cell running as soon as Run is clicked; without these it cannot
    tell which cell to roll back, and the cell spins until a reload.
    """
    from strata.notebook.ws import (
        _handle_cell_execute,
        _release_execution_request,
        _reserve_execution_request,
    )

    _, session = notebook_session
    fake, execution_state = _make_fake_ws(session)
    assert await _reserve_execution_request(execution_state, "root") is None
    try:
        await _handle_cell_execute(
            cast(WebSocket, fake), session, {"cell_id": "middle"}, execution_state, session.id
        )
    finally:
        await _release_execution_request(execution_state, "root")

    [error] = fake.frames_of("error")
    assert error["payload"] == {
        "error": "Notebook is already executing cell root",
        "code": "notebook_busy",
        "cell_id": "middle",
    }


@pytest.mark.asyncio
async def test_broadcast_survives_mid_iteration_removal(notebook_session):
    """A client removed during a broadcast's send await must not make the next client miss the
    frame.
    """
    from strata.notebook.ws import _broadcast_message, _notebook_connections

    _, session = notebook_session
    connections = _notebook_connections.setdefault(session.id, [])

    received: list[str] = []

    class _SelfRemovingWs:
        async def send_text(self, text):
            # Simulates a concurrent cleanup landing mid-broadcast.
            connections.remove(self)
            received.append("first")

    class _HealthyWs:
        async def send_text(self, text):
            received.append("second")

    connections.extend([cast(WebSocket, _SelfRemovingWs()), cast(WebSocket, _HealthyWs())])

    await _broadcast_message(session.id, {"type": "cell_status", "payload": {}})

    assert received == ["first", "second"]  # nobody skipped


# --- WS authentication + notebook scopes ---


@pytest.fixture
def _server_state(monkeypatch, tmp_path):
    """Install a ServerState so the WS auth gate has a config to read (not autouse)."""
    import strata.server as server_module
    from strata.config import StrataConfig
    from strata.server import ServerState

    config = StrataConfig(artifact_dir=str(tmp_path / "artifacts"))
    monkeypatch.setattr(server_module, "_state", ServerState(config), raising=False)
    return config


@pytest.fixture
def personal_mode(_server_state):
    """Default no-auth deployment (personal mode)."""
    _server_state.auth_mode = "none"
    return _server_state


@pytest.fixture
def trusted_proxy_mode(_server_state):
    """Put the server in service/trusted-proxy mode for the test."""
    _server_state.auth_mode = "trusted_proxy"
    _server_state.proxy_token = "sekrit"
    return _server_state


def _auth_headers(scopes: str, *, token: str = "sekrit", principal: str = "alice") -> dict:
    return {
        "x-strata-proxy-token": token,
        "x-strata-principal": principal,
        "x-strata-scopes": scopes,
    }


@pytest.mark.asyncio
async def test_ws_upgrade_rejected_without_proxy_token(notebook_session, trusted_proxy_mode):
    """No HTTP middleware runs for a WS upgrade, so the endpoint checks the proxy token itself."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(inbound=[_envelope("notebook_sync")])

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.closed == (1008, "Unauthorized")
    assert fake.accepted is False  # closed before the upgrade completed


@pytest.mark.asyncio
async def test_ws_upgrade_rejected_with_wrong_proxy_token(notebook_session, trusted_proxy_mode):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers=_auth_headers("notebook:read", token="wrong"),
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)
    assert fake.closed == (1008, "Unauthorized")


@pytest.mark.asyncio
async def test_ws_upgrade_rejected_without_principal(notebook_session, trusted_proxy_mode):
    """A valid proxy token without a principal header must not authenticate."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers={"x-strata-proxy-token": "sekrit"},
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)
    assert fake.closed == (1008, "Unauthorized")


@pytest.fixture
def api_key_mode(_server_state, tmp_path):
    """Put the server in api_key mode with a fresh key store; yields the store."""
    from strata.auth.api_keys import get_api_key_store, reset_api_key_store

    _server_state.auth_mode = "api_key"
    reset_api_key_store()
    yield get_api_key_store(tmp_path / "keys.sqlite")
    reset_api_key_store()


@pytest.mark.asyncio
async def test_ws_revoked_key_stops_changing_the_notebook(notebook_session, api_key_mode):
    """The upgrade verifies the key once; a socket opened before revocation must not outlive it."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    key, record = api_key_mode.create_key(
        principal_id="alice", scopes=frozenset({"notebook:read", "notebook:write"})
    )

    class _RevokedMidSession(FakeNotebookWebSocket):
        async def receive_text(self) -> str:
            text = await super().receive_text()
            if json.loads(text)["payload"].get("source") == "x = 20":
                api_key_mode.revoke(record.key_id)
            return text

    fake = _RevokedMidSession(
        inbound=[
            _envelope("cell_source_update", {"cell_id": "root", "source": "x = 10"}),
            _envelope("cell_source_update", {"cell_id": "root", "source": "x = 20"}),
        ],
        headers={"authorization": f"Bearer {key}"},
    )
    await notebook_websocket(cast(WebSocket, fake), session.id)

    root = next(c for c in session.notebook_state.cells if c.id == "root")
    assert root.source == "x = 10"
    assert fake.closed == (1008, "Unauthorized")


@pytest.mark.asyncio
async def test_ws_revoked_key_stops_receiving_broadcasts(
    notebook_session, api_key_mode, monkeypatch
):
    """A socket that only listens must stop getting frames once its key is revoked."""
    import strata.notebook.ws as ws_module

    monkeypatch.setattr(ws_module, "_API_KEY_RECHECK_SECONDS", 0.0)
    _, session = notebook_session
    scopes = frozenset({"notebook:read"})
    revoked_key, revoked_record = api_key_mode.create_key(principal_id="alice", scopes=scopes)
    kept_key, _ = api_key_mode.create_key(principal_id="bob", scopes=scopes)
    listener = FakeNotebookWebSocket(headers={"authorization": f"Bearer {revoked_key}"})
    other = FakeNotebookWebSocket(headers={"authorization": f"Bearer {kept_key}"})
    connections = ws_module._notebook_connections.setdefault(session.id, [])
    connections.extend([cast(WebSocket, listener), cast(WebSocket, other)])
    try:
        await ws_module._broadcast_message(session.id, {"type": "cell_output", "payload": {}})
        api_key_mode.revoke(revoked_record.key_id)
        await ws_module._broadcast_message(session.id, {"type": "cell_output", "payload": {}})

        assert len(listener.frames_of("cell_output")) == 1
        assert listener.closed == (1008, "Unauthorized")
        assert listener not in connections
        assert len(other.frames_of("cell_output")) == 2
        assert other.closed is None
    finally:
        ws_module._notebook_connections.pop(session.id, None)


@pytest.mark.asyncio
async def test_ws_revoked_key_read_frame_closes_the_socket(
    notebook_session, api_key_mode, monkeypatch
):
    """A read frame after revocation gets no reply: the notebook state could carry outputs."""
    import strata.notebook.ws as ws_module
    from strata.notebook.ws import notebook_websocket

    monkeypatch.setattr(ws_module, "_API_KEY_RECHECK_SECONDS", 0.0)
    _, session = notebook_session
    key, record = api_key_mode.create_key(principal_id="alice", scopes=frozenset({"notebook:read"}))

    class _RevokedBeforeSync(FakeNotebookWebSocket):
        async def receive_text(self) -> str:
            api_key_mode.revoke(record.key_id)
            return await super().receive_text()

    fake = _RevokedBeforeSync(
        inbound=[_envelope("notebook_sync")], headers={"authorization": f"Bearer {key}"}
    )
    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.frames_of("notebook_state") == []
    assert fake.closed == (1008, "Unauthorized")


@pytest.mark.asyncio
async def test_ws_broadcast_key_check_is_not_a_query_per_frame(notebook_session, api_key_mode):
    """Within the recheck window a broadcast reuses the last verification."""
    import strata.notebook.ws as ws_module

    _, session = notebook_session
    key, _ = api_key_mode.create_key(principal_id="alice", scopes=frozenset({"notebook:read"}))
    calls: list[str] = []
    verify = api_key_mode.verify

    def _counting_verify(presented: str):
        calls.append(presented)
        return verify(presented)

    api_key_mode.verify = _counting_verify
    listener = FakeNotebookWebSocket(headers={"authorization": f"Bearer {key}"})
    ws_module._notebook_connections.setdefault(session.id, []).append(cast(WebSocket, listener))
    try:
        for _ in range(3):
            await ws_module._broadcast_message(session.id, {"type": "cell_output", "payload": {}})
    finally:
        ws_module._notebook_connections.pop(session.id, None)

    assert len(listener.frames_of("cell_output")) == 3
    assert calls == [key]


@pytest.mark.asyncio
async def test_ws_upgrade_key_lookup_does_not_block_the_loop(
    notebook_session, api_key_mode, monkeypatch
):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    key, _ = api_key_mode.create_key(principal_id="alice", scopes=frozenset({"notebook:read"}))
    gate = hold(monkeypatch, api_key_mode, "verify")
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")], headers={"authorization": f"Bearer {key}"}
    )

    ran, _ = await ran_while_held(gate, notebook_websocket(cast(WebSocket, fake), session.id))
    assert ran
    assert fake.frames_of("notebook_state"), "the socket was refused after the lookup"


@pytest.mark.asyncio
async def test_ws_broadcast_key_recheck_does_not_block_the_loop(
    notebook_session, api_key_mode, monkeypatch
):
    import strata.notebook.ws as ws_module

    _, session = notebook_session
    key, _ = api_key_mode.create_key(principal_id="alice", scopes=frozenset({"notebook:read"}))
    gate = hold(monkeypatch, api_key_mode, "verify")
    listener = FakeNotebookWebSocket(headers={"authorization": f"Bearer {key}"})
    ws_module._notebook_connections.setdefault(session.id, []).append(cast(WebSocket, listener))
    try:
        broadcast = ws_module._broadcast_message(session.id, {"type": "cell_output", "payload": {}})
        ran, _ = await ran_while_held(gate, broadcast)
        assert ran
    finally:
        ws_module._notebook_connections.pop(session.id, None)

    assert len(listener.frames_of("cell_output")) == 1


@pytest.mark.asyncio
async def test_ws_read_scope_cannot_execute(notebook_session, trusted_proxy_mode):
    """The notebook:read/write/execute scopes gate frames: a read-only principal cannot run code."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("cell_execute", {"cell_id": "root"})],
        headers=_auth_headers("notebook:read"),
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)

    errors = [f for f in fake.sent if f["type"] == "error"]
    assert errors, "expected the execute frame to be refused"
    assert errors[0]["payload"]["code"] == "insufficient_scope"
    assert "notebook:execute" in errors[0]["payload"]["error"]
    # No cell ever transitioned to running.
    assert not _running_frames(fake, "root")


@pytest.mark.asyncio
async def test_ws_read_scope_allows_sync(notebook_session, trusted_proxy_mode):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers=_auth_headers("notebook:read"),
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.accepted is True
    assert fake.frames_of("notebook_state"), "read scope must still observe state"
    assert not [f for f in fake.sent if f["type"] == "error"]


@pytest.mark.asyncio
async def test_ws_write_scope_cannot_execute_but_can_edit(notebook_session, trusted_proxy_mode):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[
            _envelope("cell_source_update", {"cell_id": "root", "source": "x = 99"}),
            _envelope("cell_execute", {"cell_id": "root"}),
        ],
        headers=_auth_headers("notebook:read notebook:write"),
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)

    codes = [f["payload"].get("code") for f in fake.sent if f["type"] == "error"]
    assert codes == ["insufficient_scope"]  # only the execute frame was refused


@pytest.mark.asyncio
async def test_ws_admin_wildcard_grants_every_frame(notebook_session, trusted_proxy_mode):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers=_auth_headers("admin:*"),
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)
    assert not [f for f in fake.sent if f["type"] == "error"]


@pytest.mark.asyncio
async def test_ws_personal_mode_unchanged(notebook_session, personal_mode):
    """auth_mode='none' deployments keep connecting with no headers."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    fake = FakeNotebookWebSocket(inbound=[_envelope("notebook_sync")])

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.accepted is True
    assert fake.closed is None
    assert fake.frames_of("notebook_state")


@pytest.mark.asyncio
async def test_ws_upgrade_to_another_tenants_session_is_refused(
    notebook_session, trusted_proxy_mode
):
    """Another tenant's session looks missing, so its code and state stay out of reach."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    session.opened_by = ("ana", "acme")
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("cell_execute", {"cell_id": "root"})],
        headers={**_auth_headers("notebook:read notebook:execute"), "x-tenant-id": "globex"},
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.accepted is False
    assert fake.closed == (1008, "Notebook not found")
    assert fake.sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scopes", "tenant"),
    [("notebook:read", "acme"), ("admin:*", "ops")],
    ids=["same-tenant", "admin"],
)
async def test_ws_upgrade_to_a_visible_tenants_session_is_accepted(
    notebook_session, trusted_proxy_mode, scopes, tenant
):
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    session.opened_by = ("ana", "acme")
    fake = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers={**_auth_headers(scopes, principal="bea"), "x-tenant-id": tenant},
    )

    await notebook_websocket(cast(WebSocket, fake), session.id)

    assert fake.accepted is True
    assert fake.frames_of("notebook_state")


@pytest.mark.asyncio
async def test_ws_upgrade_to_a_tenantless_openers_session_is_the_default_tenants(
    notebook_session, trusted_proxy_mode
):
    """A member the proxy sends without a tenant is the default tenant, as for its
    notebooks; its session is not open to every other tenant."""
    from strata.notebook.ws import notebook_websocket

    _, session = notebook_session
    session.opened_by = ("ana", None)
    outsider = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers={**_auth_headers("notebook:read"), "x-tenant-id": "globex"},
    )
    tenantless = FakeNotebookWebSocket(
        inbound=[_envelope("notebook_sync")],
        headers=_auth_headers("notebook:read", principal="bea"),
    )

    await notebook_websocket(cast(WebSocket, outsider), session.id)
    await notebook_websocket(cast(WebSocket, tenantless), session.id)

    assert outsider.accepted is False
    assert outsider.closed == (1008, "Notebook not found")
    assert tenantless.accepted is True
    assert tenantless.frames_of("notebook_state")


def test_unknown_frames_default_to_execute_scope():
    """Fail closed: a newly added frame is privileged until classified."""
    from strata.notebook.ws import required_scope_for_frame

    assert required_scope_for_frame("some_new_frame_nobody_classified") == "notebook:execute"
    assert required_scope_for_frame("notebook_sync") == "notebook:read"
    assert required_scope_for_frame("cell_source_update") == "notebook:write"
    assert required_scope_for_frame("inspect_eval") == "notebook:execute"


@pytest.mark.asyncio
async def test_a_failed_run_still_relabels_what_its_upstreams_changed(tmp_path):
    """A failing target that re-ran a ``@nocache`` upstream must still refresh staleness.

    ``avg`` holds a result from the producer's previous read, so it must stop reporting ready.
    """
    from strata.notebook.models import CellStatus

    counter = tmp_path / "count.txt"
    producer = (
        "# @nocache\n"
        "from pathlib import Path as _P\n"
        f"_c = _P({str(counter)!r})\n"
        "_c.write_text(str(int(_c.read_text()) + 1) if _c.exists() else '1')\n"
        "run_count = int(_c.read_text())\n"
    )
    notebook_dir = create_notebook(tmp_path, "failure_staleness")
    for cell_id, source, after in (
        ("p", producer, None),
        ("avg", "avg_seen = run_count\n", "p"),
        ("sink", "avg_seen\n", "avg"),
        ("diag", "print(run_count)\n1 / 0\n", "sink"),
    ):
        add_cell_to_notebook(notebook_dir, cell_id, after)
        write_cell(notebook_dir, cell_id, source)
    session = open_session(notebook_dir)

    # Everything up to the sink runs and reads ready.
    await _run_cell_to_terminal(session, "sink")
    assert session.notebook_state.get_cell("avg").status == CellStatus.READY

    fake = await _run_cell_to_terminal(session, "diag")

    assert session.notebook_state.get_cell("diag").status == CellStatus.ERROR
    assert counter.read_text() == "2"  # diag's attempt re-read the producer
    avg = session.notebook_state.get_cell("avg")
    assert avg.status == CellStatus.STALE
    assert avg.staleness.reasons  # "upstream changed", not a bare label
    frames = [f["payload"] for f in fake.frames_of("cell_status")]
    assert any(f["cell_id"] == "avg" and f["status"] == "stale" for f in frames)
    assert any(f["cell_id"] == "diag" and f["status"] == "error" for f in frames)


@pytest.mark.asyncio
async def test_busy_widget_update_leaves_the_stored_value_alone(tmp_path):
    """A widget_update refused as busy must not change what the next run computes.

    Persisting before the reservation would leave the refused value on disk for the next run.
    """
    from strata.notebook.models import CellLanguage
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Busy Widget")
    add_cell_to_notebook(nb, "controls", None)
    add_cell_to_notebook(nb, "consume", "controls")
    session = NotebookSession(parse_notebook(nb), nb)
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell("controls").source = "alpha = slider(0, 1, default=0.5)"
    session.notebook_state.get_cell("consume").source = "beta = alpha * 2\nbeta"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    # Settle at 0.25 so the stored value is something other than the default.
    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.25}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)
    assert load_runtime_state(session.path).cells["controls"].widget_values == {"alpha": 0.25}

    # Now hold the notebook busy and send a second update.
    async def _never_finishes() -> None:
        await asyncio.Event().wait()

    blocker = asyncio.create_task(_never_finishes())
    async with execution_state.control_lock:
        execution_state.execution_task = blocker
        execution_state.running_cell = "consume"
    try:
        busy_fake, _ = _make_fake_ws(session)
        await _handle_widget_update(
            cast(WebSocket, busy_fake),
            session,
            {"cell_id": "controls", "values": {"alpha": 0.75}},
            execution_state,
            session.id,
        )
        (refusal,) = busy_fake.frames_of("error")
        # With the values kept, so the client puts its controls back.
        assert refusal["payload"]["widget_values"] == {"alpha": 0.25}
    finally:
        blocker.cancel()
        async with execution_state.control_lock:
            execution_state.reset_execution()

    # The refused value is nowhere: not on disk, not on the live cell.
    assert load_runtime_state(session.path).cells["controls"].widget_values == {"alpha": 0.25}
    assert session.notebook_state.get_cell("controls").widget_values == {"alpha": 0.25}


@pytest.mark.asyncio
async def test_a_widget_moved_while_its_update_runs_ends_at_the_newest_value(tmp_path, monkeypatch):
    """Moves made while the widget's own update runs wait, and only the newest is applied
    once it ends: nothing is refused, and the stored value is the control's."""
    from strata.notebook import ws
    from strata.notebook.models import CellLanguage
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Moving Widget")
    add_cell_to_notebook(nb, "controls", None)
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    controls = session.notebook_state.get_cell("controls")
    controls.language = CellLanguage.WIDGET
    controls.source = "alpha = slider(0, 1, default=0.5)\nbeta = slider(0, 1, default=0.5)"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    applied: list[dict] = []
    gate = asyncio.Event()
    real_apply = ws.apply_widget_values

    async def gated_apply(session, cell_id, coerced, execution_state, notebook_id):
        applied.append(dict(coerced))
        if len(applied) == 1:
            await gate.wait()  # the first update is still running
        return await real_apply(session, cell_id, coerced, execution_state, notebook_id)

    monkeypatch.setattr(ws, "apply_widget_values", gated_apply)

    fake, execution_state = _make_fake_ws(session)
    for values in ({"alpha": 0.25}, {"alpha": 0.5, "beta": 0.1}, {"alpha": 0.75}):
        await _handle_widget_update(
            cast(WebSocket, fake),
            session,
            {"cell_id": "controls", "values": values},
            execution_state,
            session.id,
        )
        await asyncio.sleep(0)
    gate.set()
    await _drain_execution(execution_state)

    assert fake.frames_of("error") == []
    # One run for the first move, one for the newest of the rest.
    assert applied == [{"alpha": 0.25}, {"alpha": 0.75, "beta": 0.1}]
    stored = {"alpha": 0.75, "beta": 0.1}
    assert load_runtime_state(session.path).cells["controls"].widget_values == stored
    mgr = session.get_artifact_manager()
    art = mgr.artifact_store.get_latest_version(
        f"nb_{session.notebook_state.id}_cell_controls_var_alpha"
    )
    assert json.loads(mgr.load_artifact_data(art.id, art.version)) == 0.75
    # The notebook is free again, and a later move runs at once.
    assert execution_state.widget_cell is None
    assert execution_state.widget_pending == {}


@pytest.mark.asyncio
async def test_a_move_waiting_when_the_widgets_run_stops_puts_every_control_back(
    tmp_path, monkeypatch
):
    """Stopping the run drops the waiting move, and every client hears the kept values,
    so no control shows a value the notebook never applied."""
    from strata.notebook import ws
    from strata.notebook.models import CellLanguage
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update, cancel_cell_run

    nb = create_notebook(tmp_path, "Stopped Widget")
    add_cell_to_notebook(nb, "controls", None)
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    controls = session.notebook_state.get_cell("controls")
    controls.language = CellLanguage.WIDGET
    controls.source = "alpha = slider(0, 1, default=0.5)"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    started = asyncio.Event()

    async def never_ends(session, cell_id, coerced, execution_state, notebook_id):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(ws, "apply_widget_values", never_ends)
    mover, execution_state = _make_fake_ws(session)
    watcher, _ = _make_fake_ws(session)
    for values in ({"alpha": 0.25}, {"alpha": 0.75}):
        await _handle_widget_update(
            cast(WebSocket, mover),
            session,
            {"cell_id": "controls", "values": values},
            execution_state,
            session.id,
        )
        await started.wait()

    assert await cancel_cell_run(session, "controls", session.id)

    for fake in (mover, watcher):
        (dropped,) = fake.frames_of("error")
        assert dropped["payload"]["code"] == "widget_not_applied"
        assert dropped["payload"]["cell_id"] == "controls"
        assert dropped["payload"]["widget_values"] == {}
    assert load_runtime_state(session.path).cells.get("controls") is None
    assert execution_state.widget_pending == {}


@pytest.mark.asyncio
async def test_widget_update_shows_the_new_value_in_the_session_payload(tmp_path):
    """The serialized session reports the control's current value.

    Otherwise a reconnecting client cannot tell the selection from the declared default.
    """
    from strata.notebook.models import CellLanguage
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws import _handle_widget_update

    nb = create_notebook(tmp_path, "Widget Payload")
    add_cell_to_notebook(nb, "controls", None)
    session = NotebookSession(parse_notebook(nb), nb)
    session.notebook_state.get_cell("controls").language = CellLanguage.WIDGET
    session.notebook_state.get_cell("controls").source = "alpha = slider(0, 1, default=0.5)"
    session._analyze_and_build_dag()
    session.environment_sync_state = "ready"

    fake, execution_state = _make_fake_ws(session)
    await _handle_widget_update(
        cast(WebSocket, fake),
        session,
        {"cell_id": "controls", "values": {"alpha": 0.9}},
        execution_state,
        session.id,
    )
    await _drain_execution(execution_state)

    payload = session.serialize_notebook_state()
    controls = next(c for c in payload["cells"] if c["id"] == "controls")
    assert controls["widget"]["values"] == {"alpha": 0.9}
    assert controls["widget"]["descriptors"][0]["default"] == 0.5
