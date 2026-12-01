"""A server for a run that has none, so a cell's ambient ``strata`` client has one (#1725).

``strata run`` and a local ``strata cell run`` execute cells in a process with no server.
A cell that calls ``strata`` (a ``scan@v1``, an artifact read) would find nothing at the
configured URL. In a notebook whose cells call it, the run starts a server before any cell
runs, as a child process on a loopback port of its own, and the cells' client points there,
as under ``strata-notebook``.

A child, not this process: a server here would make this process one (``server_config``),
which changes who a cell runs as and on which workers, and would run the server's loops
(idle exit, sweeps) inside the run. Before the cells, not when one first needs it: started
mid-run it would race the run's end and count against a batch's deadline. A run of cache
hits pays for the start.

What it shares with any other server on the store: its build runner may take a build
another server queued; a run that ends stops it, and a run killed outright leaves the build
to be taken again once its lease lapses. A scan through it is not in the reads index: the
run token's read meter is this process's.
"""

from __future__ import annotations

import contextlib
import json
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
from collections.abc import AsyncGenerator, Iterable
from typing import IO, Any

logger = logging.getLogger(__name__)

# How long the server may take to start: it imports every route and opens the stores.
_START_SECONDS = 60.0
# How long it may take to stop before it is killed.
_STOP_SECONDS = 10.0
# How long the configured server may take to say it is there.
_PROBE_SECONDS = 3.0
# Windows keeps no lifeline: there a run killed outright leaves its server, which then
# goes once idle this long. While the run lives it asks after it more often than that.
_WINDOWS_IDLE_EXIT_MINUTES = "10"
_KEEPALIVE_SECONDS = 60.0

_SERVICE = (
    "a run outside a server serves the client itself only in personal mode, and this "
    "one is configured as a service"
)


def is_python(cell: Any) -> bool:
    language = getattr(cell, "language", "python")
    return getattr(language, "value", language) == "python"


def uses_client(cells: Iterable[Any]) -> bool:
    """Whether a Python cell of *cells* calls the ambient client: ``strata`` among its
    free names, and no cell defining it (``import strata``, the client package)."""
    cells = list(cells)
    if any("strata" in (getattr(cell, "defines", None) or ()) for cell in cells):
        return False
    return any(
        is_python(cell) and "strata" in (getattr(cell, "references", None) or ()) for cell in cells
    )


class RunServer:
    """The server a run started for its cells, or why there is none."""

    def __init__(self) -> None:
        self._process: subprocess.Popen[bytes] | None = None
        self._log: IO[bytes] | None = None
        self._stopping = threading.Event()
        self.url: str | None = None
        self.why_not = ""

    def start(self) -> None:
        """Start the server, or leave the configured one, or say why there is none.

        Blocks while it starts: call it off the event loop.
        """
        from strata.config import StrataConfig

        try:
            config = StrataConfig.load()
            if config.deployment_mode != "personal":
                self.why_not = _SERVICE
                return
            # A strata-notebook running: the cells' client uses it, as before.
            if _answers(config.server_url, _PROBE_SECONDS) is not None:
                return
            # Appended to by the child, so reading it back moves no write of its.
            self._log = tempfile.TemporaryFile("a+b")
            self._process, url = _start(self._log)
            if not _started(self._process, url):
                logger.warning("This run's Strata server did not start%s", self._tail())
                self.why_not = "the server this run starts for it did not start (its log is above)"
                self.stop()
                return
        except Exception as exc:
            # A config that does not load, a spawn refused: the cells say why.
            logger.warning("This run's Strata server could not start", exc_info=True)
            self.why_not = f"the server this run starts for it could not start: {exc}"
            self.stop()
            return
        self.url = url
        if sys.platform == "win32":
            _keep_alive(self._process, url, self._stopping)

    def serving_url(self) -> str | None:
        """Where the cells' client points, while the server lives. One that ended mid-run
        (a crash) is not started again; the cells after it say so."""
        process = self._process
        if self.url is not None and process is not None and process.poll() is not None:
            logger.warning("This run's Strata server ended%s", self._tail())
            self.url = None
            self.why_not = "the server this run started for it ended (its log is above)"
        return self.url

    def _tail(self) -> str:
        """The end of the server's log, to show with why it is gone."""
        if self._log is None:
            return ""
        self._log.seek(0, os.SEEK_END)
        self._log.seek(max(0, self._log.tell() - 4000))
        return ":\n" + self._log.read().decode("utf-8", errors="replace")

    def stop(self) -> None:
        self._stopping.set()
        if self._process is not None:
            _stop(self._process)
            self._process = None
        if self._log is not None:
            self._log.close()
            self._log = None


@contextlib.asynccontextmanager
async def serving(executor: Any, cells: Iterable[Any]) -> AsyncGenerator[None]:
    """A server for *executor*'s cells for the block, when its notebook's *cells* call the
    client and nothing serves this process; stopped after, however the block ends.

    A cancel while it starts (Ctrl-C) takes effect once the start ends, within its limit.
    """
    from strata.notebook.run_scope import in_thread
    from strata.serving import server_config

    if server_config() is not None or not uses_client(cells):
        yield
        return
    server = RunServer()
    try:
        await in_thread(server.start)
        executor.served = server
        yield
    finally:
        executor.served = None
        await in_thread(server.stop)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _start(log: IO[bytes]) -> tuple[subprocess.Popen[bytes], str]:
    from strata.notebook.lifeline import lifeline_handoff
    from strata.scratch import _as_itself

    port = _free_port()
    # It ends when this process does, however that comes: it watches the lifeline
    # (``server.main``). Windows keeps none (see the idle exit below).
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
        # Its access log, a line a request; what goes wrong is on stderr.
        stdout=subprocess.DEVNULL,
        stderr=log,
        pass_fds=fds,
        # The lifeline ends its process group: its own, not this run's (POSIX only).
        start_new_session=True,
    )
    return process, f"http://127.0.0.1:{port}"


def _answers(url: str, timeout: float) -> int | None:
    """The pid of the Strata server answering at *url*, or ``None`` if none does."""
    import http.client

    try:
        with urllib.request.urlopen(f"{url}/health", timeout=timeout) as response:
            if response.status != 200:
                return None
            pid = json.loads(response.read()).get("pid")
            # A Strata server names its pid; another service's health check does not.
            return pid if isinstance(pid, int) and pid > 0 else None
    except urllib.error.HTTPError as exc:
        exc.close()  # it holds the response open
        return None  # a server that has no /health of ours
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


def _keep_alive(process: subprocess.Popen[bytes], url: str, stopping: threading.Event) -> None:
    """Ask after the server while the run lives, so its idle exit, there for a run killed
    outright, does not take it from a cell computing between calls."""

    def ping() -> None:
        while not stopping.wait(_KEEPALIVE_SECONDS) and process.poll() is None:
            _answers(url, _PROBE_SECONDS)

    threading.Thread(target=ping, name="strata-run-server-keepalive", daemon=True).start()


def _stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=_STOP_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
