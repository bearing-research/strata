"""A server for a run that has none, so a cell's ambient ``strata`` client has one (#1725).

``strata run`` and a local ``strata cell run`` execute cells in a process with no server.
A cell that calls ``strata`` (a ``scan@v1``, an artifact read) would find nothing at the
configured URL. For such a run a server is started as a child process on a loopback port
of its own, and the cell's client points there, as under ``strata-notebook``.

A child, not this process: a server here would make this process one (``server_config``),
which changes who a cell runs as and on which workers, and would run the server's loops
(idle exit, sweeps) inside the run.
"""

from __future__ import annotations

import contextlib
import logging
import os
import socket
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from collections.abc import AsyncGenerator, Iterable
from dataclasses import dataclass
from typing import IO, Any

import anyio

logger = logging.getLogger(__name__)

# How long the server may take to start: it imports every route and opens the stores.
_START_SECONDS = 60.0
# How long it may take to stop before it is killed.
_STOP_SECONDS = 10.0


@dataclass(frozen=True)
class Served:
    """What serves a run's ambient client: its URL, or why there is none."""

    url: str | None = None
    why_not: str = ""


def uses_client(cells: Iterable[Any]) -> bool:
    """Whether a cell reads the ambient client: ``strata`` among its free names."""
    return any("strata" in (getattr(cell, "references", None) or ()) for cell in cells)


@contextlib.asynccontextmanager
async def serving(cells: Iterable[Any]) -> AsyncGenerator[Served | None]:
    """Serve the ambient client for the block when one of *cells* uses it.

    ``None`` when nothing is needed: no such cell, this process is the server, or the
    configured server answers (a ``strata-notebook`` already running), which the
    client then uses as before. Only in personal mode: a service's routes need its
    proxy's identity, which a run here has none of.
    """
    from strata.serving import server_config

    if server_config() is not None or not uses_client(cells):
        yield None
        return
    from strata.config import StrataConfig

    config = StrataConfig.load()
    if config.deployment_mode != "personal":
        yield Served(why_not=_SERVICE)
        return
    if await anyio.to_thread.run_sync(_answers, config.server_url, 1.0):
        yield None
        return
    with tempfile.TemporaryFile("w+") as log:
        process, url = _start(log)
        try:
            started = await _started(process, url)
            if not started:
                log.seek(0)
                logger.warning("This run's Strata server did not start:\n%s", log.read()[-2000:])
            yield Served(url=url) if started else Served(why_not=_DID_NOT_START)
        finally:
            await anyio.to_thread.run_sync(_stop, process)


_SERVICE = (
    "a run outside a server serves the client itself only in personal mode, and this "
    "one is configured as a service"
)
_DID_NOT_START = "the server this run starts for it did not start (its log is above)"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _start(log: IO[str]) -> tuple[subprocess.Popen[bytes], str]:
    port = _free_port()
    env = {
        **os.environ,
        "STRATA_HOST": "127.0.0.1",
        "STRATA_PORT": str(port),
        # It lives as long as the run: no idle exit, no sweeps of the stores.
        "STRATA_IDLE_EXIT_MINUTES": "0",
        "STRATA_ARTIFACT_GC_INTERVAL_SECONDS": "0",
        # Its events and logs are not the run's to report.
        "STRATA_METRICS_ENABLED": "false",
        "STRATA_LOG_LEVEL": "WARNING",
    }
    # A scratchpad's daemon sets it; this server is no scratchpad's.
    env.pop("STRATA_SCRATCH_ANCHOR", None)
    process = subprocess.Popen(
        [sys.executable, "-m", "strata"],
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return process, f"http://127.0.0.1:{port}"


def _answers(url: str, timeout: float) -> bool:
    try:
        with urllib.request.urlopen(f"{url}/health", timeout=timeout) as response:
            return response.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


async def _started(process: subprocess.Popen[bytes], url: str) -> bool:
    with anyio.move_on_after(_START_SECONDS):
        while process.poll() is None:
            if await anyio.to_thread.run_sync(_answers, url, 1.0):
                return True
            await anyio.sleep(0.1)
    return False


def _stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=_STOP_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
