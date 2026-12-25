"""A loopback listener serving only the routes a signed build manifest names.

An SSH worker reaches the server through a reverse forward from a socket on its box. The
forward ends here, not at the server's own port, so whatever can reach that socket reaches
the HMAC-checked data plane (inputs, output upload, console, folder files,
checkpoints, finalize) and
nothing else. Started by the first SSH worker that asks, stopped with the server.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
from collections.abc import Callable, Generator
from typing import Any
from urllib.parse import parse_qs

import uvicorn
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

logger = logging.getLogger(__name__)

# The paths ``signed_urls`` mints; each route checks its own signature.
SIGNED_PATHS = frozenset(
    {
        "/v1/artifacts/download",
        "/v1/artifacts/upload",
        "/v1/builds/{build_id}/log",
        "/v1/builds/{build_id}/output-file",
        "/v1/builds/{build_id}/checkpoint",
        "/v1/builds/{build_id}/finalize",
    }
)
# An upload in flight when the server stops is not waited on for longer.
_SHUTDOWN_GRACE_SECONDS = 5
# A connect waits no longer for the loop to start the listener.
_START_SECONDS = 10.0


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        yield  # the main server's to handle


# The prefixes of ``SIGNED_PATHS``: what is not under one is not served (404).
_GUARDED = ("/v1/artifacts/", "/v1/builds/")


class _SignedOnly:
    """Refuse a request that carries no signature. Finalize takes an unsigned call from a
    principal on the main port, which has none here (and no origin check either)."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http" and scope["path"].startswith(_GUARDED):
            query = parse_qs(scope.get("query_string", b"").decode("latin-1"))
            if "signature" not in query or "expires_at" not in query:
                refused = JSONResponse(
                    {"detail": "only signed requests are served here"}, status_code=403
                )
                await refused(scope, receive, send)
                return
        await self.app(scope, receive, send)


def signed_app() -> FastAPI:
    """An app with the signed routes, a ping, and nothing else."""
    from strata.api.routers.builds import router
    from strata.notebook.remote_executor import SERVER_PING_PATH

    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)
    app.router.routes.extend(
        route
        for route in router.routes
        if isinstance(route, APIRoute) and route.path in SIGNED_PATHS
    )

    @app.get(SERVER_PING_PATH, status_code=204)
    def ping() -> Response:
        """A worker's check that its path back reaches this server."""
        return Response(status_code=204)

    app.add_middleware(_SignedOnly)
    return app


_running: tuple[_Server, asyncio.Task[None], socket.socket] | None = None
# Bound again on a restart: the tunnels already open forward to it.
_last_port: int | None = None


def signed_listener_port() -> int:
    """The listener's port on ``127.0.0.1``, started on this event loop if it is not running.

    No await between the check and the start, so two callers on the loop share one.
    """
    global _running, _last_port
    loop = asyncio.get_running_loop()
    if _running is not None:
        _, task, sock = _running
        if not task.done() and task.get_loop() is loop:
            return int(sock.getsockname()[1])
        if task.done() and not task.cancelled() and task.exception() is not None:
            logger.warning("signed listener stopped, starting it again: %s", task.exception())
        sock.close()  # its server exited, or ran on a loop that is gone
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        try:
            sock.bind(("127.0.0.1", _last_port or 0))
        except OSError:
            if not _last_port:
                raise
            sock.bind(("127.0.0.1", 0))  # another process took it meanwhile
    except OSError:
        sock.close()
        raise
    _last_port = int(sock.getsockname()[1])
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
    try:
        await task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise  # this stop was cancelled, not only the listener
    except Exception:
        # The rest of the server's shutdown still runs.
        logger.exception("signed listener failed")
    finally:
        sock.close()  # uvicorn closes its own server, not a socket it was handed


def ssh_worker_server_port_from(loop: asyncio.AbstractEventLoop) -> Callable[[], int | None]:
    """:func:`ssh_worker_server_port` for a thread to call, started on *loop*: so a connect
    refused before it provisions anything starts no listener."""

    async def start() -> int | None:
        return ssh_worker_server_port()

    def port() -> int | None:
        future = asyncio.run_coroutine_threadsafe(start(), loop)
        try:
            return future.result(timeout=_START_SECONDS)
        except (OSError, TimeoutError) as exc:
            future.cancel()
            logger.warning("signed listener not started, the SSH worker runs direct: %r", exc)
            return None

    return port


def running_listener_port() -> int | None:
    """The listener's port, for the tunnels already forwarding to it: started again if its
    server stopped. ``None`` when none was ever started, or it cannot start."""
    if _last_port is None:
        return None
    try:
        return signed_listener_port()
    except OSError as exc:
        logger.warning("signed listener not started again: %r", exc)
        return None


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
