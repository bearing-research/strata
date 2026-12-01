"""A server for a run that has none, so a cell's ambient ``strata`` client has one (#1725).

``strata run`` and a local ``strata cell run`` execute cells in a process with no server.
A cell that calls ``strata`` (a ``scan@v1``, an artifact read) would find nothing at the
configured URL. For such a run a server is started, the first time a cell that calls it
is about to run, as a child process on a loopback port of its own, and the cell's client
points there, as under ``strata-notebook``.

A child, not this process: a server here would make this process one (``server_config``),
which changes who a cell runs as and on which workers, and would run the server's loops
(idle exit, sweeps) inside the run. A cost: the run token's read meter is this process's,
so a scan's bytes through the child are not in the reads index, as with any other server.
"""

from __future__ import annotations

import contextlib
import logging
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import AsyncGenerator
from typing import IO, Any

import anyio

logger = logging.getLogger(__name__)

# How long the server may take to start: it imports every route and opens the stores.
_START_SECONDS = 60.0
# How long it may take to stop before it is killed.
_STOP_SECONDS = 10.0

_SERVICE = (
    "a run outside a server serves the client itself only in personal mode, and this "
    "one is configured as a service"
)
_DID_NOT_START = "the server this run starts for it did not start (its log is above)"
# Windows keeps no lifeline: there a run killed outright leaves its server, which then
# goes once idle this long. One that went is started again when a cell needs it.
_WINDOWS_IDLE_EXIT_MINUTES = "10"


def is_python(cell: Any) -> bool:
    language = getattr(cell, "language", "python")
    return getattr(language, "value", language) == "python"


def uses_client(cell: Any) -> bool:
    """Whether *cell* calls the ambient client: a Python cell with ``strata`` among its
    free names (another language's ``strata``, R's ``survival::strata``, is not it)."""
    return is_python(cell) and "strata" in (getattr(cell, "references", None) or ())


def needs_client(cell: Any, cells: Any) -> bool:
    """Whether *cell*, about to run, may need the client: a Python cell of a notebook
    whose *cells* call it. Not only those that do: a cell reading what one of them kept
    (a ``strata.put`` handle) fetches it through the client too."""
    return is_python(cell) and any(uses_client(other) for other in cells)


class RunServer:
    """What serves a run's ambient client, decided the first time a cell needs it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._decided = False
        self._process: subprocess.Popen[bytes] | None = None
        self._log: IO[bytes] | None = None
        self.url: str | None = None
        self.why_not = ""

    def url_for_run(self) -> str | None:
        """The URL to point a cell's client at, starting the server if this is the first
        cell to need one. Blocks while it starts: call it off the event loop.

        ``None`` when the configured server answers (a ``strata-notebook`` running),
        which the client then uses as before, and when there is none (``why_not``).
        """
        with self._lock:
            if self._process is not None and self._process.poll() is not None:
                # It ended (a crash, an idle exit on Windows): start another.
                logger.warning("This run's Strata server ended; starting it again")
                self._close()
                self._decided = False
                self.url = None
            if not self._decided:
                self._decided = True
                try:
                    self._decide()
                except Exception as exc:
                    # A config that does not load, a spawn refused: the cell says why.
                    logger.warning("This run's Strata server could not start", exc_info=True)
                    self._close()
                    self.url = None
                    self.why_not = f"the server this run starts for it could not start: {exc}"
            return self.url

    def _decide(self) -> None:
        from strata.config import StrataConfig

        config = StrataConfig.load()
        if config.deployment_mode != "personal":
            self.why_not = _SERVICE
            return
        if _answers(config.server_url, 1.0) is not None:
            return
        self._log = tempfile.TemporaryFile()
        self._process, url = _start(self._log)
        if _started(self._process, url):
            self.url = url
            return
        self._log.seek(0)
        text = self._log.read()[-4000:].decode("utf-8", errors="replace")
        logger.warning("This run's Strata server did not start:\n%s", text)
        self._close()
        self.why_not = _DID_NOT_START

    def _close(self) -> None:
        if self._process is not None:
            _stop(self._process)
            self._process = None
        if self._log is not None:
            self._log.close()
            self._log = None

    def stop(self) -> None:
        with self._lock:
            self._close()


@contextlib.asynccontextmanager
async def serving(executor: Any) -> AsyncGenerator[None]:
    """Let *executor*'s cells start a server for the block, and stop it after.

    Nothing where this process is the server, which its cells already reach.
    """
    from strata.serving import server_config

    if server_config() is not None:
        yield
        return
    server = RunServer()
    executor.served = server
    try:
        yield
    finally:
        executor.served = None
        await anyio.to_thread.run_sync(server.stop)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _start(log: IO[bytes]) -> tuple[subprocess.Popen[bytes], str]:
    from strata.notebook.lifeline import lifeline_handoff
    from strata.scratch import _as_itself

    port = _free_port()
    # It ends when this process does, however that comes: it watches the lifeline
    # (``server.main``). Windows keeps none; there a run killed outright leaves it.
    fds, lifeline_env = lifeline_handoff()
    env = {
        **os.environ,
        **lifeline_env,
        "STRATA_HOST": "127.0.0.1",
        "STRATA_PORT": str(port),
        # It lives as long as the run: no idle exit (but on Windows), no timed GC. Its
        # start's own passes over the stores (stale builds, cache entries) still run.
        "STRATA_IDLE_EXIT_MINUTES": _WINDOWS_IDLE_EXIT_MINUTES if sys.platform == "win32" else "0",
        "STRATA_ARTIFACT_GC_INTERVAL_SECONDS": "0",
        # Its events and logs are not the run's to report.
        "STRATA_METRICS_ENABLED": "false",
        "STRATA_LOG_LEVEL": "WARNING",
    }
    # A scratchpad's daemon sets it; this server is no scratchpad's.
    env.pop("STRATA_SCRATCH_ANCHOR", None)
    # Windows: the interpreter itself, so a stop stops the server, not a venv launcher.
    command, venv = _as_itself([sys.executable, "-m", "strata"])
    if venv:
        env["__PYVENV_LAUNCHER__"] = venv
    process = subprocess.Popen(
        command,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        pass_fds=fds,
        # The lifeline ends its process group: its own, not this run's (POSIX only).
        start_new_session=True,
    )
    return process, f"http://127.0.0.1:{port}"


def _answers(url: str, timeout: float) -> int | None:
    """The pid of the server answering at *url*, or ``None`` if none does."""
    import http.client
    import json

    try:
        with urllib.request.urlopen(f"{url}/health", timeout=timeout) as response:
            if response.status != 200:
                return None
            return int(json.loads(response.read()).get("pid") or 0)
    except (urllib.error.URLError, OSError, ValueError, http.client.HTTPException):
        return None  # nothing there, or something that is no Strata server
    except AttributeError:
        return None  # an answer that is not a JSON object


def _started(process: subprocess.Popen[bytes], url: str) -> bool:
    """Whether *process* came to answer at *url*: it, not another process that took the
    port between its choice and the child's bind."""
    deadline = time.monotonic() + _START_SECONDS
    while process.poll() is None and time.monotonic() < deadline:
        if _answers(url, 1.0) == process.pid:
            return True
        time.sleep(0.1)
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
