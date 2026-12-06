"""A loopback listener serving only the routes a signed build manifest names.

An SSH worker reaches the server through a reverse forward from a socket on its box. The
forward ends here, not at the server's own port, so whatever can reach that socket reaches
the HMAC-checked data plane (inputs, output upload, console, folder files, finalize) and
nothing else. Started by the first SSH worker that asks, stopped with the server.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Generator

import uvicorn
from fastapi import FastAPI
from fastapi.routing import APIRoute

# The paths ``signed_urls`` mints; each route checks its own signature.
SIGNED_PATHS = frozenset(
    {
        "/v1/artifacts/download",
        "/v1/artifacts/upload",
        "/v1/builds/{build_id}/log",
        "/v1/builds/{build_id}/output-file",
        "/v1/builds/{build_id}/finalize",
    }
)
# An upload in flight when the server stops is not waited on for longer.
_SHUTDOWN_GRACE_SECONDS = 5


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        yield  # the main server's to handle


def signed_app() -> FastAPI:
    """An app with the signed routes and nothing else."""
    from strata.api.routers.builds import router

    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)
    app.router.routes.extend(
        route
        for route in router.routes
        if isinstance(route, APIRoute) and route.path in SIGNED_PATHS
    )
    return app


_running: tuple[_Server, asyncio.Task[None], socket.socket] | None = None


def signed_listener_port() -> int:
    """The listener's port on ``127.0.0.1``, started on this event loop if it is not running.

    No await between the check and the start, so two callers on the loop share one.
    """
    global _running
    loop = asyncio.get_running_loop()
    if _running is not None:
        _, task, sock = _running
        if not task.done() and task.get_loop() is loop:
            return int(sock.getsockname()[1])
        sock.close()  # its server exited, or ran on a loop that is gone
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
    except OSError:
        sock.close()
        raise
    config = uvicorn.Config(
        signed_app(),
        lifespan="off",
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=_SHUTDOWN_GRACE_SECONDS,
    )
    server = _Server(config)
    task = loop.create_task(server.serve(sockets=[sock]), name="strata-signed-listener")
    _running = (server, task, sock)
    return int(sock.getsockname()[1])


async def stop_signed_listener() -> None:
    """Stop the listener this loop started, if any."""
    global _running
    if _running is None:
        return
    server, task, sock = _running
    _running = None
    if task.get_loop() is not asyncio.get_running_loop():
        sock.close()  # a dead loop's, from an earlier lifespan
        return
    server.should_exit = True
    with contextlib.suppress(asyncio.CancelledError):
        await task


def ssh_worker_server_port() -> int | None:
    """Where an SSH worker's reverse forward goes, or ``None`` when this server runs no
    signed builds (then the worker is reached on the direct transport)."""
    from strata.api.dependencies import build_transport_available
    from strata.server import get_state

    try:
        signed = build_transport_available() and get_state().config.artifact_dir is not None
    except RuntimeError:
        return None  # no server state: nothing to serve the routes
    return signed_listener_port() if signed else None
