"""A server for a run that has none, so a cell's ambient ``strata`` client has one (#1725).

``strata run`` and a local ``strata cell run`` execute cells in a process with no server.
A cell that calls ``strata`` (a ``scan@v1``, an artifact read) would find nothing at the
configured URL. For such a run this process serves the app on a loopback port of its own,
and the cell's client points there, as under ``strata-notebook``.
"""

from __future__ import annotations

import contextlib
import logging
import socket
import threading
from collections.abc import AsyncGenerator, Iterable
from typing import Any

import anyio

logger = logging.getLogger(__name__)

# How long the app may take to start: its warmup opens the stores.
_START_SECONDS = 60.0


def uses_client(cells: Iterable[Any]) -> bool:
    """Whether a cell reads the ambient client: ``strata`` among its free names."""
    return any("strata" in (getattr(cell, "references", None) or ()) for cell in cells)


@contextlib.asynccontextmanager
async def serving(cells: Iterable[Any]) -> AsyncGenerator[str | None]:
    """Serve the app for the block when one of *cells* uses the client and nothing serves
    this process. Yields the URL, or ``None`` when none was started.

    Only in personal mode: a service's routes need its proxy's identity, which a CLI
    run has none of. The cell then fails with the sentence ``CellExecutor._unserved``
    gives, as before.
    """
    from strata.serving import server_config

    if server_config() is not None or not uses_client(cells):
        yield None
        return
    from strata.config import StrataConfig

    config = StrataConfig.load()
    if config.deployment_mode != "personal":
        yield None
        return
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    config = config.model_copy(update={"host": "127.0.0.1", "port": port})
    server, thread = _start(config, sock)
    quiet = _QuietServer()
    handlers = _strata_handlers()
    for handler in handlers:
        handler.addFilter(quiet)
    try:
        started = await _started(server, thread)
        if not started:
            # Stopped before the cells run: they get the sentence they got before, not
            # a server state that says one serves them.
            await _stop(server, thread, sock)
        yield config.server_url if started else None
    finally:
        await _stop(server, thread, sock)
        for handler in handlers:
            handler.removeFilter(quiet)


async def _stop(server: Any, thread: threading.Thread, sock: socket.socket) -> None:
    import strata.server as server_module

    server.should_exit = True
    await anyio.to_thread.run_sync(thread.join)
    sock.close()
    # The lifespan's shutdown clears it; a start that failed may not have.
    server_module._state = None


async def _started(server: Any, thread: threading.Thread) -> bool:
    with anyio.move_on_after(_START_SECONDS):
        while not server.started:
            if not thread.is_alive():
                break
            await anyio.sleep(0.05)
    if not server.started:
        logger.warning("This run's Strata server did not start; cells have no `strata` client")
    return server.started


_THREAD = "strata-run-server"


class _QuietServer(logging.Filter):
    """Drops what the run's server says below a warning: its start and stop are not the
    run's to report."""

    def filter(self, record: logging.LogRecord) -> bool:
        return record.levelno >= logging.WARNING or record.threadName != _THREAD


def _strata_handlers() -> list[logging.Handler]:
    # A logger's own filter misses its children's records; a handler's sees them all.
    return [
        handler for name in ("strata", "vestigo") for handler in logging.getLogger(name).handlers
    ]


def _start(config: Any, sock: socket.socket) -> tuple[Any, threading.Thread]:
    import uvicorn

    import strata.server as server_module

    # The lifespan takes a state set before it starts, and with it this config.
    state = server_module.ServerState(config)
    # Its events are JSON lines on stdout, where the run's report goes.
    state.metrics.enabled = False
    server_module._state = state
    server = uvicorn.Server(
        uvicorn.Config(
            server_module.app,
            log_level="warning",
            # As server.main: the legacy protocol breaks on CPython 3.14.
            ws="websockets-sansio",
        )
    )
    thread = threading.Thread(
        target=server.run, kwargs={"sockets": [sock]}, name=_THREAD, daemon=True
    )
    thread.start()
    return server, thread
