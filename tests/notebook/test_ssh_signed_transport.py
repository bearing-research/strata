"""An SSH worker on the signed transport: it reaches the server through the socket its
tunnel forwards back, which ends at a listener serving only the signed routes."""

from __future__ import annotations

import re
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

from strata.api.signed_listener import (
    _GUARDED,
    SIGNED_PATHS,
    running_listener_port,
    signed_app,
    signed_listener_port,
    ssh_worker_server_port_from,
    stop_signed_listener,
)
from strata.notebook.executor import CellExecutor
from strata.notebook.models import WorkerBackendType, WorkerSpec
from strata.notebook.parser import parse_notebook
from strata.notebook.remote_executor import SERVER_PING_PATH, SERVER_VIA_SOCKET
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="no Unix sockets")

UPSTREAM = "x = [1, 2, 3]\n"
REMOTE = (
    "# @worker remote\n# @output_dir ckpt\n"
    "print('epoch 0')\n"
    "(ckpt / 'e0.bin').write_bytes(b'0' * 9)\n"
    "total = sum(x)\n"
    "strata.checkpoint(total=total)\n"
)


def _manifest_paths(manifest: object, base_url: str) -> set[str]:
    """Each Strata route a manifest's URLs name, as a route template."""
    found: set[str] = set()
    if isinstance(manifest, dict):
        for value in manifest.values():
            found |= _manifest_paths(value, base_url)
    elif isinstance(manifest, list):
        for value in manifest:
            found |= _manifest_paths(value, base_url)
    elif isinstance(manifest, str) and manifest.startswith(base_url):
        path = httpx.URL(manifest).path
        found.add(re.sub(r"^/v1/builds/[^/]+/", "/v1/builds/{build_id}/", path))
    return found


def test_the_listener_serves_the_routes_a_manifest_names(notebook_personal_server):
    from strata.server import get_state

    manifest = get_state().url_signer.generate_build_manifest(
        base_url=SERVER_VIA_SOCKET,
        build_id="b1",
        metadata={"artifact_id": "a", "version": 1},
        input_artifacts=[("in", 1)],
        max_output_bytes=1024,
    )
    named = _manifest_paths(manifest.to_dict(), SERVER_VIA_SOCKET)

    served = {route.path for route in signed_app().router.routes} - {SERVER_PING_PATH}

    assert named == SIGNED_PATHS == served
    assert all(path.startswith(_GUARDED) for path in SIGNED_PATHS)  # none goes unsigned


async def test_the_listener_answers_signed_routes_only(notebook_personal_server):
    import asyncio
    import signal

    from strata.api import signed_listener

    handler = signal.getsignal(signal.SIGINT)
    port = signed_listener_port()
    try:
        assert signed_listener_port() == port  # one per server
        listener = signed_listener._running[0]
        while not listener.started:
            await asyncio.sleep(0.01)
        assert signal.getsignal(signal.SIGINT) is handler  # Ctrl-C stays the server's
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            forged = await client.get(
                "/v1/artifacts/download",
                params={
                    "artifact_id": "a",
                    "version": "1",
                    "build_id": "b",
                    "expires_at": str(time.time() + 60),
                    "signature": "forged",
                },
            )
            api = await client.get("/v1/notebooks/sessions")
            health = await client.get("/health")
    finally:
        await stop_signed_listener()

    assert forged.status_code == 403
    assert (api.status_code, health.status_code) == (404, 404)


@pytest.fixture
def server_socket(notebook_personal_server, notebook_executor_server, monkeypatch):
    """The signed listener's app on a Unix socket, as the box's end of the forward; the
    paths it was asked for. The worker may reach no local host: only the socket."""
    asked: list[str] = []
    app = signed_app()

    async def recording(scope, receive, send):
        if scope["type"] == "http":
            asked.append(scope["path"])
        await app(scope, receive, send)

    folder = tempfile.mkdtemp(prefix="ss")  # a socket path is capped near 100 bytes
    path = str(Path(folder) / "s.sock")
    server = uvicorn.Server(
        uvicorn.Config(recording, uds=path, lifespan="off", log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        assert time.monotonic() < deadline, "the socket's server did not start"
        time.sleep(0.02)
    monkeypatch.setenv("STRATA_WORKER_SERVER_SOCKET", path)
    monkeypatch.delenv("STRATA_WORKER_ALLOW_LOCAL_HOSTS")
    try:
        yield asked
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        shutil.rmtree(folder, ignore_errors=True)


def _remote_worker(notebook_executor_server) -> WorkerSpec:
    return WorkerSpec(
        name="remote",
        backend=WorkerBackendType.EXECUTOR,
        runtime_id="r",
        config={
            "url": notebook_executor_server["execute_url"],
            "transport": "signed",
            "strata_url": SERVER_VIA_SOCKET,
        },
    )


async def test_a_cell_runs_through_the_socket(tmp_path, notebook_executor_server, server_socket):
    nb = create_notebook(tmp_path, "Through the socket")
    add_cell_to_notebook(nb, "u", None)
    write_cell(nb, "u", UPSTREAM)
    add_cell_to_notebook(nb, "w", "u")
    write_cell(nb, "w", REMOTE)
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.workers = [_remote_worker(notebook_executor_server)]
    executor = CellExecutor(session)
    assert (await executor.execute_cell("u", UPSTREAM)).success

    result = await executor.execute_cell("w", REMOTE)

    assert result.success, result.error
    assert result.outputs["total"]["preview"] == 6
    assert "epoch 0" in result.stdout
    asked = {re.sub(r"^/v1/builds/[^/]+/", "/v1/builds/{build_id}/", p) for p in server_socket}
    assert asked - {SERVER_PING_PATH} == SIGNED_PATHS


async def test_a_cell_run_again_does_not_download_its_input_again(
    tmp_path, notebook_executor_server, server_socket, monkeypatch
):
    # The cache keeps nothing when this machine's own disk is nearly full.
    usage = shutil.disk_usage(tmp_path)
    monkeypatch.setattr(shutil, "disk_usage", lambda path: usage._replace(free=usage.total))
    nb = create_notebook(tmp_path, "Inputs once")
    add_cell_to_notebook(nb, "u", None)
    write_cell(nb, "u", UPSTREAM)
    add_cell_to_notebook(nb, "w", "u")
    write_cell(nb, "w", REMOTE)
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.workers = [_remote_worker(notebook_executor_server)]
    executor = CellExecutor(session)
    assert (await executor.execute_cell("u", UPSTREAM)).success

    for _ in range(2):
        result = await executor.execute_cell_rerun("w", REMOTE)
        assert result.success, result.error
        assert result.outputs["total"]["preview"] == 6

    assert len([path for path in server_socket if path.endswith("/finalize")]) == 2
    assert server_socket.count("/v1/artifacts/download") == 1


async def test_the_listener_refuses_an_unsigned_request_and_answers_a_ping(
    notebook_personal_server,
):
    """Finalize takes an unsigned call from a principal on the main port; none here."""
    port = signed_listener_port()
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            unsigned = await client.post("/v1/builds/b1/finalize")
            ping = await client.get(SERVER_PING_PATH)
    finally:
        await stop_signed_listener()

    assert unsigned.status_code == 403
    assert unsigned.json()["detail"] == "only signed requests are served here"
    assert ping.status_code == 204


async def test_a_restarted_listener_keeps_its_port(notebook_personal_server):
    """The tunnels already open forward to it."""
    port = signed_listener_port()
    await stop_signed_listener()
    try:
        assert signed_listener_port() == port
    finally:
        await stop_signed_listener()


async def test_the_reconcile_starts_a_stopped_listener_again(notebook_personal_server, monkeypatch):
    """Only one that ran: the tunnels forward to it. None ran: none is started."""
    from strata.api import signed_listener

    monkeypatch.setattr(signed_listener, "_last_port", None)
    assert running_listener_port() is None
    assert signed_listener._running is None

    port = signed_listener_port()
    await stop_signed_listener()
    try:
        assert running_listener_port() == port
        assert signed_listener._running is not None
    finally:
        await stop_signed_listener()


async def test_a_listener_that_cannot_start_leaves_the_worker_direct(monkeypatch):
    """A connect goes on without it, as on a server that runs no signed builds."""
    import asyncio

    from strata.api import signed_listener

    def unbindable() -> int | None:
        raise OSError("no ports left")

    monkeypatch.setattr(signed_listener, "ssh_worker_server_port", unbindable)
    port = ssh_worker_server_port_from(asyncio.get_running_loop())

    assert await asyncio.to_thread(port) is None


async def test_a_failed_listener_does_not_stop_the_servers_shutdown(notebook_personal_server):
    import asyncio
    import socket

    from strata.api import signed_listener

    async def failed() -> None:
        raise OSError("gone")

    task = asyncio.get_running_loop().create_task(failed())
    await asyncio.sleep(0)
    signed_listener._running = (
        signed_listener._Server(uvicorn.Config(signed_app())),
        task,
        socket.socket(),
    )

    await stop_signed_listener()  # does not raise

    assert signed_listener._running is None


def test_the_worker_says_whether_the_server_answers_through_its_socket(
    notebook_executor_server, server_socket
):
    health = httpx.get(f"{notebook_executor_server['base_url']}/health").json()

    assert health["capabilities"]["features"]["server_socket"] is True
    assert health["server_reachable"] is True
    assert server_socket == [SERVER_PING_PATH]


def test_a_socket_that_answers_something_else_does_not_reach_the_server(
    notebook_executor_server, monkeypatch
):
    async def other(scope, receive, send):
        if scope["type"] == "http":
            await send({"type": "http.response.start", "status": 404, "headers": []})
            await send({"type": "http.response.body", "body": b""})

    folder = tempfile.mkdtemp(prefix="ss")
    path = str(Path(folder) / "s.sock")
    server = uvicorn.Server(uvicorn.Config(other, uds=path, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            assert time.monotonic() < deadline
            time.sleep(0.02)
        monkeypatch.setenv("STRATA_WORKER_SERVER_SOCKET", path)

        health = httpx.get(f"{notebook_executor_server['base_url']}/health").json()
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        shutil.rmtree(folder, ignore_errors=True)

    assert health["server_reachable"] is False


async def test_a_worker_whose_forward_was_refused_runs_direct(
    tmp_path, notebook_executor_server, notebook_personal_server
):
    """Registered signed, its box no longer forwards back: its cells still run."""
    from strata.notebook.worker_secrets import clear_runtime_worker_token, set_runtime_worker_direct

    nb = create_notebook(tmp_path, "Refused")
    add_cell_to_notebook(nb, "w", None)
    write_cell(nb, "w", "# @worker remote\ntotal = 6\n")
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.workers = [
        WorkerSpec(
            name="remote",
            backend=WorkerBackendType.EXECUTOR,
            runtime_id="r",
            config={
                "url": notebook_executor_server["execute_url"],
                "transport": "signed",
                "strata_url": SERVER_VIA_SOCKET,  # nothing answers it
            },
        )
    ]
    set_runtime_worker_direct("remote", notebook_executor_server["execute_url"])
    try:
        result = await CellExecutor(session).execute_cell("w", "# @worker remote\ntotal = 6\n")
    finally:
        clear_runtime_worker_token("remote")

    assert result.success, result.error


async def test_a_cancelled_stop_is_cancelled():
    """Stopping waits on the listener; a cancel of that wait is the caller's, not swallowed."""
    import asyncio
    import socket

    from strata.api import signed_listener

    forever = asyncio.get_running_loop().create_task(asyncio.Event().wait())
    signed_listener._running = (
        signed_listener._Server(uvicorn.Config(signed_app())),
        forever,
        socket.socket(),
    )
    stopping = asyncio.ensure_future(stop_signed_listener())
    await asyncio.sleep(0)
    stopping.cancel()
    try:
        with pytest.raises(asyncio.CancelledError):
            await stopping
    finally:
        forever.cancel()
