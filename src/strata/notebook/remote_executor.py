"""HTTP executor app for notebook cell execution."""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import ctypes
import functools
import getpass
import hmac
import json
import logging
import math
import os
import re
import shutil
import sys
import tempfile
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel
from starlette.background import BackgroundTask
from vestigo.blob_store import BLOB_STREAM_CHUNK_BYTES

from strata._uv_runtime import resolve_uv
from strata.notebook import output_dirs, remote_channel
from strata.notebook.annotations import parse_annotations
from strata.notebook.credentials import CredentialError, CredentialResolver
from strata.notebook.executor_protocol import (
    NOTEBOOK_EXECUTOR_PROTOCOL_VERSION,
    NOTEBOOK_EXECUTOR_TRANSFORM_REF,
)
from strata.notebook.hardware import hardware_report
from strata.notebook.harness_user import UnsafeRunFile, open_tree_file
from strata.notebook.layout import WORK_DIR
from strata.notebook.models import CellLanguage, MountSpec
from strata.notebook.mount_cache import (
    DEFAULT_MAX_BYTES,
    DEFAULT_MAX_IDLE_DAYS,
    MountCache,
    default_root,
)
from strata.notebook.mounts import MountResolver, cached_share, parse_mount_uri
from strata.notebook.provenance import input_file_name
from strata.notebook.remote_bundle import pack_notebook_output_bundle
from strata.notebook.run_channel import EVENTS_FD_ENV
from strata.notebook.run_dirs import HeldRun, dead_run, make_own_directory, run_names
from strata.notebook.worker_inputs import is_sha256, open_input_cache
from strata.observability.tracing import trace_span_from
from strata.types import EXECUTOR_PROTOCOL_HEADER, EXECUTOR_PROTOCOL_VERSION
from strata.url_safety import guarded_async_transport, host_is_allowlisted, url_safety_problem

logger = logging.getLogger(__name__)

# Small enough that a chatty cell surfaces promptly, large enough that
# per-line printing isn't one HTTP request per line.
_LOG_READ_CHUNK_BYTES = 8192

NOTEBOOK_EXECUTOR_MANIFEST_VERSION = "notebook-build-manifest@v1"

# --- Signed-URL manifest defenses ---
#
# The worker can't verify a signed URL's signature, so a compromised or buggy
# orchestrator could point it at internal services (SSRF) or unbounded streams
# (OOM). These checks don't depend on the orchestrator behaving.

# Per-input download cap. Override via STRATA_WORKER_MAX_INPUT_BYTES.
_DEFAULT_MAX_INPUT_BYTES = 2 * 1024 * 1024 * 1024
# Matches the server's streamed reads and writes.
_INPUT_CHUNK_BYTES = 1024 * 1024


def _input_path(output_dir: Path, file_name: str) -> Path:
    """Path for a request-named input, refused unless directly in the run directory.

    The name is already reduced to its last component, and ``..`` is one.
    """
    # normpath + startswith rather than Path.resolve: the form static analysis
    # recognises as a path check.
    root = os.path.realpath(output_dir)
    target = os.path.normpath(os.path.join(root, file_name))
    if not target.startswith(root + os.sep) or os.path.dirname(target) != root:
        raise HTTPException(
            status_code=400, detail=f"Input file name {file_name!r} is not a plain file name"
        )
    return Path(target)


def _max_input_bytes() -> int:
    raw = os.environ.get("STRATA_WORKER_MAX_INPUT_BYTES")
    if not raw:
        return _DEFAULT_MAX_INPUT_BYTES
    try:
        parsed = int(raw)
    except ValueError:
        return _DEFAULT_MAX_INPUT_BYTES
    return parsed if parsed > 0 else _DEFAULT_MAX_INPUT_BYTES


def _allow_local_hosts() -> bool:
    """Whether to bypass the host-IP SSRF check (``STRATA_WORKER_ALLOW_LOCAL_HOSTS=1``).

    For tests and local development only; production workers leave it unset.
    """
    return os.environ.get("STRATA_WORKER_ALLOW_LOCAL_HOSTS", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


def _allowed_hosts() -> tuple[str, ...]:
    """Hostnames and suffixes that pass regardless of the address they resolve to.

    ``STRATA_WORKER_ALLOWED_HOSTS``, comma-separated. A leading dot is a suffix
    (``.internal`` matches ``build.internal``); anything else must match exactly.
    """
    raw = os.environ.get("STRATA_WORKER_ALLOWED_HOSTS", "")
    return tuple(entry.strip().lower() for entry in raw.split(",") if entry.strip())


def _host_is_allowlisted(host: str) -> bool:
    """Whether *host* is named in ``STRATA_WORKER_ALLOWED_HOSTS``."""
    return host_is_allowlisted(host, _allowed_hosts())


# The server, for a worker whose server is reached through a socket (an SSH worker's
# reverse forward, ``STRATA_WORKER_SERVER_SOCKET``): a URL at this origin goes over the
# socket. The name resolves nowhere, so nothing else is reached by it.
SERVER_VIA_SOCKET = "http://strata.invalid"
# What the listener behind the socket answers 204 to, unsigned: the path back works.
SERVER_PING_PATH = "/v1/signed/ping"
# Well under the supervisor's /health probe, which waits on this ping.
_SERVER_PING_SECONDS = 1.5


def _server_socket() -> str | None:
    return os.environ.get("STRATA_WORKER_SERVER_SOCKET") or None


async def _server_reachable() -> bool | None:
    """Whether the server answers through the socket; ``None`` with no socket."""
    socket_path = _server_socket()
    if socket_path is None:
        return None
    try:
        # One bound for the whole answer: the supervisor's probe of /health waits on it.
        async with asyncio.timeout(_SERVER_PING_SECONDS):
            async with httpx.AsyncClient(
                transport=httpx.AsyncHTTPTransport(uds=socket_path)
            ) as client:
                response = await client.get(f"{SERVER_VIA_SOCKET}{SERVER_PING_PATH}")
    except (httpx.HTTPError, TimeoutError):
        return False
    return response.status_code == 204


def _via_socket(url: str) -> bool:
    return _server_socket() is not None and url.startswith(f"{SERVER_VIA_SOCKET}/")


def _assert_url_safe(url: str, field: str) -> None:
    """Reject manifest URLs that are scheme- or host-unsafe (see ``url_safety``)."""
    if _via_socket(url):
        return  # the server's own socket, not a host
    problem = url_safety_problem(
        url, f"Manifest {field}", allowed_hosts=_allowed_hosts(), allow_local=_allow_local_hosts()
    )
    if problem is not None:
        raise HTTPException(status_code=400, detail=problem)


def _guarded_transport() -> httpx.AsyncHTTPTransport | None:
    """A transport that connects manifest URLs only to addresses the guard passed.

    ``_assert_url_safe`` checks a URL when the manifest arrives; this holds the
    later connection to the same rule (see ``url_safety``).
    """
    return guarded_async_transport(allowed_hosts=_allowed_hosts(), allow_local=_allow_local_hosts())


def _manifest_client(**kwargs: Any) -> httpx.AsyncClient:
    """A client for manifest URLs: the server's over its socket, when it has one, and any
    other through the guard."""
    socket_path = _server_socket()
    mounts = {SERVER_VIA_SOCKET: httpx.AsyncHTTPTransport(uds=socket_path)} if socket_path else None
    return httpx.AsyncClient(transport=_guarded_transport(), mounts=mounts, **kwargs)


# Console is advisory: a cell that outruns the link keeps its own speed.
_LOG_QUEUE_CHUNKS = 64


async def _post_log_chunk(
    client: httpx.AsyncClient, log_url: str, stream: str, seq: int, text: str
) -> None:
    """Forward console chunk *seq* of *stream*; never let doing so slow or fail the cell.

    Console is advisory and the bundle is the record, so this has a short timeout
    and swallows everything.
    """
    separator = "&" if "?" in log_url else "?"
    try:
        await client.post(
            f"{log_url}{separator}stream={stream}&seq={seq}",
            content=text.encode("utf-8"),
        )
    except Exception:
        logger.debug("Could not forward %s chunk for the running cell", stream, exc_info=True)


async def _drain(proc: Any, log_url: str | None) -> tuple[bytes, bytes]:
    """Read both pipes to completion, forwarding chunks as they arrive when asked to.

    Used instead of ``communicate()``, which returns only at exit. Both pipes are
    read concurrently so a full buffer on one cannot block the process. Chunks per
    stream are numbered and posted in order from their own task over one
    connection with a bounded queue, so a cell that prints faster than the link
    runs at its own speed and the newest chunks are dropped.
    """
    queue: asyncio.Queue[tuple[str, int, str]] | None = None
    forwarder: asyncio.Task[None] | None = None

    async def _forward() -> None:
        assert queue is not None and log_url is not None
        async with _manifest_client(timeout=5.0) as client:
            while True:
                item = await queue.get()
                try:
                    stream, seq, text = item
                    await _post_log_chunk(client, log_url, stream, seq, text)
                finally:
                    queue.task_done()

    async def _pump(reader: Any, stream: str) -> bytes:
        collected: list[bytes] = []
        # One decoder per stream: a multibyte character split across reads is decoded
        # whole, so the posted text is the bundle's decode and the server's count of
        # what it showed is exact.
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        seq = 0

        def _offer(text: str) -> None:
            nonlocal seq
            if not text:
                return
            if queue is not None and not queue.full():
                queue.put_nowait((stream, seq, text))
            # A dropped chunk leaves a gap in seq, so the server shows nothing after it
            # and what was shown stays a prefix the final report can complete.
            seq += 1

        while True:
            chunk = await reader.read(_LOG_READ_CHUNK_BYTES)
            if not chunk:
                break
            collected.append(chunk)
            if queue is not None:
                _offer(decoder.decode(chunk))
        if queue is not None:
            _offer(decoder.decode(b"", final=True))
        return b"".join(collected)

    if log_url:
        queue = asyncio.Queue(maxsize=_LOG_QUEUE_CHUNKS)
        forwarder = asyncio.create_task(_forward())
    try:
        stdout, stderr = await asyncio.gather(
            _pump(proc.stdout, "stdout"),
            _pump(proc.stderr, "stderr"),
        )
        await proc.wait()
        if queue is not None:
            # Give what is still queued a moment to land.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(queue.join(), timeout=10.0)
    finally:
        if forwarder is not None:
            forwarder.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await forwarder
    return stdout, stderr


_DEFAULT_OUTPUT_DIR_POLL_SECONDS = 5.0


def _output_dir_poll_seconds() -> float:
    """How often a run's ``# @output_dir`` folders are checked for settled files."""
    try:
        value = float(os.environ.get("STRATA_WORKER_OUTPUT_DIR_POLL_SECONDS") or 0)
    except ValueError:
        return _DEFAULT_OUTPUT_DIR_POLL_SECONDS
    return value if math.isfinite(value) and value > 0 else _DEFAULT_OUTPUT_DIR_POLL_SECONDS


class _OutputDirStreamer:
    """Upload a run's ``# @output_dir`` files to the server as they settle.

    A file is settled when its size and mtime held from one poll to the next; it is sent
    again if it changes later. What the server stored survives a worker lost afterwards.
    An upload that fails on the network or a 5xx is tried at the next poll; one the server
    refuses (another node, too large) is not sent again. A file never stored goes in the
    bundle. Nothing here fails the run: the bundle is the fallback.
    """

    # Per operation, not in total: a multi-GB upload takes as long as it takes, but a
    # stalled one must not keep the result from going back.
    _TIMEOUT = httpx.Timeout(connect=10.0, read=300.0, write=300.0, pool=10.0)

    def __init__(self, root: Path, url: str):
        self._root = root
        self._url = url
        self._seen: dict[tuple[str, str], tuple[int, int]] = {}
        self._sent: dict[tuple[str, str], tuple[int, int]] = {}
        self._refused: set[tuple[str, str]] = set()

    def _folders(self) -> list[Path]:
        if not self._root.is_dir():
            return []
        return [f for f in self._root.iterdir() if f.is_dir() and not f.is_symlink()]

    def _states(self) -> dict[tuple[str, str], tuple[int, int]]:
        states: dict[tuple[str, str], tuple[int, int]] = {}
        for folder in self._folders():
            for rel in output_dirs.regular_files(folder):
                try:
                    st = (folder / rel).lstat()
                except FileNotFoundError:
                    continue  # renamed or removed by the running cell
                states[(folder.name, rel)] = (st.st_size, st.st_mtime_ns)
        return states

    async def _upload(
        self, client: httpx.AsyncClient, key: tuple[str, str], state: tuple[int, int]
    ) -> None:
        folder, rel = key
        try:
            f = open_tree_file(self._root / folder, rel)
        except (UnsafeRunFile, OSError):
            return

        async def body() -> AsyncIterator[bytes]:
            while chunk := await asyncio.to_thread(f.read, BLOB_STREAM_CHUNK_BYTES):
                yield chunk

        separator = "&" if "?" in self._url else "?"
        target = f"{self._url}{separator}{urlencode({'folder': folder, 'path': rel})}"
        try:
            with f:
                response = await client.post(target, content=body())
        except httpx.HTTPError:
            logger.warning("Could not upload output file %s/%s; will retry", folder, rel)
            return
        if response.status_code == 201:
            self._sent[key] = state
            return
        if response.status_code < 500:
            # The server will not take it (another node, too large): the bundle carries it.
            self._refused.add(key)
        logger.warning(
            "Output file %s/%s not stored (%s); it goes in the result",
            folder,
            rel,
            response.status_code,
        )

    def _due(self, key: tuple[str, str], state: tuple[int, int]) -> bool:
        return key not in self._refused and self._sent.get(key) != state

    async def run(self, stop: asyncio.Event) -> None:
        """Upload settled files until *stop* is set."""
        async with _manifest_client(timeout=self._TIMEOUT) as client:
            while not stop.is_set():
                try:
                    states = await asyncio.to_thread(self._states)
                    for key, state in states.items():
                        if self._seen.get(key) == state and self._due(key, state):
                            await self._upload(client, key, state)
                    self._seen = states
                except Exception:
                    logger.warning("Checking output folders failed; trying again", exc_info=True)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=_output_dir_poll_seconds())

    async def finish(self) -> dict[str, set[str]]:
        """Send what changed since its last upload; return what the server holds now.

        Every folder is in the answer, an empty set for one the server holds none of.
        """
        states = await asyncio.to_thread(self._states)
        async with _manifest_client(timeout=self._TIMEOUT) as client:
            for key, state in states.items():
                if self._due(key, state):
                    await self._upload(client, key, state)
        held: dict[str, set[str]] = {folder.name: set() for folder in self._folders()}
        for (folder, rel), state in states.items():
            if self._sent.get((folder, rel)) == state:
                held.setdefault(folder, set()).add(rel)
        return held


class _PendingRun:
    """An admitted execution whose harness has not started; a cancel only flags it."""

    __slots__ = ("cancelled",)

    def __init__(self) -> None:
        self.cancelled = False


async def _run_harness(
    harness_path: Path,
    manifest_path: Path,
    timeout_seconds: float,
    *,
    in_flight: dict[str, Any] | None = None,
    build_id: str | None = None,
    log_url: str | None = None,
    checkpoint_url: str | None = None,
    env: dict[str, str] | None = None,
    interpreter: Path | None = None,
) -> dict[str, Any]:
    """Run the notebook harness with one manifest file.

    With *interpreter*, the harness runs under it rather than the worker's own
    Python: the notebook's locked environment (``worker_env``), or ``Rscript`` for
    ``harness.R``. With *build_id* and *in_flight*, the process is registered so the
    cancel route can reach it. With *log_url*, output is also forwarded live to the
    dispatching server; the bundle is the same either way. With *checkpoint_url*, the
    cell gets a checkpoint channel, whose events go there (``remote_channel``).
    """
    from strata.notebook.lifeline import child_returncode, lifeline_command, lifeline_handoff
    from strata.notebook.process_tree import (
        HARNESS_DIED,
        died_result,
        subprocess_kwargs_for_new_group,
        terminate_subprocess_tree,
    )

    argv = [
        str(interpreter) if interpreter is not None else sys.executable,
        # -P: this package's directory stays off sys.path, where its datasets.py and
        # tables.py would shadow the cell's own packages. Rscript has no such flag.
        *(() if harness_path.suffix == ".R" else ("-P",)),
        str(harness_path),
        str(manifest_path),
    ]
    if harness_path.suffix == ".R":
        argv = lifeline_command(argv)  # Rscript cannot watch the lifeline itself
    lifeline_fds, lifeline_vars = lifeline_handoff()
    events_fds: tuple[int, ...] = ()
    events_vars: dict[str, str] = {}
    events_read = -1
    if checkpoint_url:
        events_read, events_write = os.pipe()
        events_fds, events_vars = (events_write,), {EVENTS_FD_ENV: str(events_write)}
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={**(os.environ if env is None else env), **lifeline_vars, **events_vars},
            pass_fds=(*lifeline_fds, *events_fds),
            **subprocess_kwargs_for_new_group(),
        )
    except BaseException:
        if events_read >= 0:
            os.close(events_read)
        raise
    finally:
        for fd in events_fds:
            os.close(fd)
    if in_flight is not None and build_id:
        admitted = in_flight.get(build_id)
        in_flight[build_id] = proc
        if isinstance(admitted, _PendingRun) and admitted.cancelled:
            # Cancelled while the process was starting.
            await terminate_subprocess_tree(proc)
    sender: remote_channel.Sender | None = None
    channel_tasks: list[asyncio.Task[Any]] = []
    if checkpoint_url:
        from strata.notebook.local_runs import EVENTS_DRAIN_SECONDS, relay_events

        sender = remote_channel.Sender(manifest_path.parent, checkpoint_url, _manifest_client)
        channel_tasks = [
            asyncio.create_task(relay_events(events_read, sender.on_event, proc)),
            asyncio.create_task(sender.run(lambda: terminate_subprocess_tree(proc))),
        ]
    try:
        try:
            stdout, stderr = await asyncio.wait_for(
                _drain(proc, log_url),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            await terminate_subprocess_tree(proc)
            raise TimeoutError()
        if sender is not None:
            # Every line is in the pipe once the harness exits, and its EOF follows; what
            # the cell published last is still sent, before the result ends the run.
            reading, sending = channel_tasks
            await asyncio.wait({reading}, timeout=EVENTS_DRAIN_SECONDS)
            sender.end()
            await sending
    finally:
        for task in channel_tasks:
            task.cancel()
        await asyncio.gather(*channel_tasks, return_exceptions=True)
        if in_flight is not None and build_id:
            in_flight.pop(build_id, None)

    if sender is not None and sender.fenced is not None:
        return {
            "success": False,
            "error": sender.fenced,
            "stdout": "",
            "stderr": "",
            "variables": {},
        }
    result_path = manifest_path.parent / "harness-result.json"
    if not result_path.exists():
        # The cell's own failure (it ran out of memory, say), in its words, as on the server:
        # an error of this worker's would read as the machine having failed.
        wrapped = harness_path.suffix == ".R"
        returncode = child_returncode(proc.returncode) if wrapped else proc.returncode
        if wrapped:  # harness.R keeps what the cell prints in files
            from strata.notebook.cell_paths.r import console_so_far

            printed = console_so_far(manifest_path.parent)
            stdout, stderr = printed["stdout"] + stdout, printed["stderr"] + stderr
        result = died_result(returncode, stdout, stderr, holds_console=True)
        del result[HARNESS_DIED]
    else:
        with open(result_path, encoding="utf-8") as f:
            result = json.load(f)
    if sender is not None and sender.notices:
        result["stderr"] = (result.get("stderr") or "") + "".join(sender.notices)
    return result


# A cell holds a slot while it runs, so this is a polling interval, not a promise.
RETRY_AFTER_SECONDS = 5


def _positive_env[T: (int, float)](name: str, parse: Callable[[str], T]) -> T | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    value = parse(raw)
    if not value > 0:
        raise ValueError(f"{name} must be a positive number, got {raw!r}")
    return value


# strata-pool's contract: an /execute answer that streamed before it knew its status.
STATUS_IN_BODY_HEADER = "X-Strata-Status-In-Body"


async def _with_heartbeat(
    work: Awaitable[Response], interval: float, orphans: set[asyncio.Task]
) -> Response:
    """*work*'s response if it is ready within *interval*; otherwise a 200 that sends a space
    every *interval*, then ``{"status_code", "content"}`` holding the response it became.

    For a proxy that ends a request sending nothing (RunPod's, at 125 s). An answer ready
    in time, a quick refusal included, keeps its own status. A caller leaving mid-stream
    leaves *work* running in *orphans*, as a disconnect would without the stream.
    """
    task = asyncio.ensure_future(work)
    try:
        done, _ = await asyncio.wait({task}, timeout=interval)
    except asyncio.CancelledError:
        # Without the heartbeat the work is this coroutine, so it would stop too.
        task.cancel()
        raise
    if done:
        return task.result()

    async def body() -> AsyncIterator[bytes]:
        try:
            while not (await asyncio.wait({task}, timeout=interval))[0]:
                yield b" "
        except (asyncio.CancelledError, GeneratorExit):
            orphans.add(task)
            task.add_done_callback(lambda finished: _orphan_finished(finished, orphans))
            raise
        status, content = _response_parts(task)
        yield json.dumps({"status_code": status, "content": content}).encode()

    return StreamingResponse(
        body(), media_type="application/json", headers={STATUS_IN_BODY_HEADER: "1"}
    )


def _orphan_finished(task: asyncio.Task, orphans: set[asyncio.Task]) -> None:
    """Drop *task*, logging a failure nobody is left to receive."""
    orphans.discard(task)
    if not task.cancelled() and (error := task.exception()) is not None:
        logger.error("Pool execution failed after its caller left", exc_info=error)


def _response_parts(task: asyncio.Task) -> tuple[int, str]:
    """The status and body FastAPI would have sent for *task*'s outcome."""
    try:
        response = task.result()
    except HTTPException as exc:
        return exc.status_code, json.dumps({"detail": exc.detail})
    except Exception:
        logger.exception("Pool execution failed after its answer started streaming")
        return 500, json.dumps({"detail": "Internal Server Error"})
    return response.status_code, bytes(response.body).decode()


# Never handed to a cell: the bearer token (a cell holding it could dispatch
# as the server) and the credentials mounts and connections resolve against.
_WORKER_SECRETS = (
    "STRATA_WORKER_TOKEN",
    "STRATA_WORKER_CONNECT_TOKEN",
    "STRATA_NOTEBOOK_CREDENTIALS",
    "STRATA_NOTEBOOK_MOUNT_CREDENTIALS",
    "STRATA_PROXY_TOKEN",
    "STRATA_NOTEBOOK_REMOTE_STORE_HEADERS",
    "STRATA_WORKER_PACKAGE_LOGINS",
)


_CAPTURED_SECRETS: dict[str, str] = {}


def _scrub_environ_value(name: str) -> None:
    """Zero the bytes of ``name``'s value in libc's environment block.

    ``/proc/<pid>/environ`` reads the process's original environment from memory,
    and unsetting a variable leaves those bytes in place.
    """
    if sys.platform == "win32":
        return
    try:
        getenv = ctypes.CDLL(None).getenv
    except (OSError, AttributeError) as exc:
        logger.warning("Could not scrub worker secrets from the environment block: %s", exc)
        return
    getenv.argtypes = [ctypes.c_char_p]
    getenv.restype = ctypes.c_void_p
    address = getenv(name.encode())
    if address:
        ctypes.memset(address, 0, len(ctypes.string_at(address)))


def capture_worker_secrets() -> None:
    """Take the worker's secrets out of the process environment, into memory.

    A cell runs as a child under the same uid and could read them from
    ``/proc/<ppid>/environ``, so each value is zeroed in the environment block
    before it is unset. Called by the app factory, so a host that mounts the app
    itself (Modal, a custom ASGI server) is covered too; a second call is a no-op.
    """
    # With the variables the credentials' ``${VAR}`` values name: those hold the keys.
    for name in (*_WORKER_SECRETS, *_credential_references()):
        value = os.environ.get(name)
        if value is None:
            continue
        _CAPTURED_SECRETS[name] = value
        _scrub_environ_value(name)
        os.environ.pop(name)


def _credential_references() -> list[str]:
    """The variables ``STRATA_NOTEBOOK_CREDENTIALS``' ``${VAR}`` values name."""
    try:
        registry = json.loads(worker_secret("STRATA_NOTEBOOK_CREDENTIALS") or "{}")
    except ValueError:
        # Resolving any name raises on it later; there is nothing to capture.
        return []
    if not isinstance(registry, dict):
        return []
    names = []
    for fields in registry.values():
        if not isinstance(fields, dict):
            continue
        for value in map(str, fields.values()):
            name = value[2:-1]
            if value.startswith("${") and value.endswith("}") and not name.startswith("file:"):
                names.append(name)
    return names


def parent_still_holds_secret(name: str, proc: Path = Path("/proc")) -> bool:
    """Whether the parent's environment block still carries this secret.

    A launcher such as ``uv run`` stays alive as the parent with the secret in its
    environment, where a cell can read it from ``/proc/<ppid>/environ``. Linux only.
    """
    value = _CAPTURED_SECRETS.get(name)
    if not value:
        return False
    try:
        environ = (proc / str(os.getppid()) / "environ").read_bytes()
    except OSError:
        return False
    return f"{name}={value}".encode() in environ.split(b"\0")


def worker_secret(name: str) -> str:
    """One of the worker's secrets, wherever it is now."""
    return _CAPTURED_SECRETS.get(name) or os.environ.get(name, "") or ""


def _cell_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """The environment a cell's harness runs with on a worker.

    ``STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST`` narrows it as on the server, and the
    worker's own secrets are dropped whatever it says.
    """
    from strata.notebook.harness_env import harness_env

    allowlist = _configured_allowlist()
    env = harness_env(allowlist, extra) if allowlist else {**os.environ, **(extra or {})}
    for name in _WORKER_SECRETS:
        env.pop(name, None)
    return env


def _configured_allowlist() -> list[str]:
    """``STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST``, in either form the server takes.

    A comma-separated list or a JSON array; reading only one form would silently
    narrow a cell's environment to nothing.
    """
    raw = (os.environ.get("STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST") or "").strip()
    if not raw:
        return []
    if raw.startswith("["):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return []
        return [str(entry).strip() for entry in parsed if str(entry).strip()]
    return [entry.strip() for entry in raw.split(",") if entry.strip()]


def _worker_credentials() -> CredentialResolver:
    """Named credentials from the worker's environment.

    Read from ``STRATA_NOTEBOOK_CREDENTIALS`` and ``STRATA_NOTEBOOK_MOUNT_CREDENTIALS``
    directly: a worker is not a Strata server and has no server config. A mount's own
    options are always held to the service-mode allowlist: these credentials are the
    worker's operator's, whatever mode the dispatching server runs in.
    """
    return CredentialResolver(
        json.loads(worker_secret("STRATA_NOTEBOOK_CREDENTIALS") or "{}"),
        scheme_defaults=json.loads(worker_secret("STRATA_NOTEBOOK_MOUNT_CREDENTIALS") or "{}"),
        restrict_options=True,
        # The ``${VAR}`` values were captured out of the environment with the rest.
        env=_CAPTURED_SECRETS,
    )


class ProbedMount(BaseModel):
    """One mount a server asks about: its spec and the listing it made."""

    spec: MountSpec
    entries: list[dict[str, Any]]


class MountCacheProbe(BaseModel):
    """``POST /v1/mount-cache/cached``: the mounts, as ``listing_entries`` made them."""

    mounts: list[ProbedMount]


def _worker_mount_cache() -> MountCache:
    """The machine's read-only mount cache, kept across jobs while the worker is warm.

    The server's ``STRATA_NOTEBOOK_MOUNT_CACHE_*`` variables, read directly like the
    credentials; an unparsable number falls back to its default.
    """

    def number(name: str, default: float) -> float:
        try:
            value = float(os.environ.get(name) or default)
        except ValueError:
            return default
        return value if math.isfinite(value) and value >= 0 else default

    return MountCache(
        Path(os.environ.get("STRATA_NOTEBOOK_MOUNT_CACHE_DIR") or default_root()),
        max_bytes=int(number("STRATA_NOTEBOOK_MOUNT_CACHE_MAX_BYTES", DEFAULT_MAX_BYTES)),
        max_idle_days=number("STRATA_NOTEBOOK_MOUNT_CACHE_MAX_IDLE_DAYS", DEFAULT_MAX_IDLE_DAYS),
    )


# In a run's directory: whose run it was, for the server that collects a lost one.
RUN_INFO = "run.json"
_RUN_ID = re.compile(r"[0-9a-f]{32}")
# A left run no server has collected by then is removed: its worker's disk is not a store.
_LEFT_RUN_SECONDS = 7 * 24 * 3600.0


def runs_root() -> Path:
    """Where this machine's runs keep their directories (``STRATA_WORKER_RUNS_DIR``, or one
    of this user's own in the temp directory). A run whose result reached no one leaves its
    folders' files here for the server to collect (``GET /v1/left-runs``).

    Per machine, not under a home an NFS cluster may share: a run is live while it holds
    its lock, which another machine's worker could not be relied on to see.
    """
    configured = os.environ.get("STRATA_WORKER_RUNS_DIR")
    if configured:
        root = Path(configured)
    else:
        owner = os.getuid() if hasattr(os, "getuid") else getpass.getuser()
        root = Path(tempfile.gettempdir()) / f"strata-worker-runs-{owner}"
    make_own_directory(root)
    return root


def _folder_files(run_dir: Path) -> dict[str, list[dict[str, Any]]]:
    """Each ``# @output_dir`` folder of a run that holds files: its files and their sizes."""
    root = run_dir / output_dirs.OUTPUT_DIRS
    if not root.is_dir():
        return {}
    folders: dict[str, list[dict[str, Any]]] = {}
    for folder in sorted(root.iterdir()):
        if folder.is_symlink() or not folder.is_dir():
            continue
        files = [
            {"path": rel, "size": os.lstat(folder / rel).st_size}
            for rel in output_dirs.regular_files(folder)
        ]
        if files:
            folders[folder.name] = files
    return folders


def _end_unreturned(run: HeldRun) -> None:
    """End a run whose result reached no one: its folders' files stay for the server to
    collect, and nothing else, as another cell could read its inputs there. A run with
    none is removed."""
    if not _folder_files(run.path):
        run.remove()
        return
    for entry in run.path.iterdir():
        if entry.name in (RUN_INFO, output_dirs.OUTPUT_DIRS):
            continue
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry, ignore_errors=True)
        else:
            with contextlib.suppress(OSError):  # still open, on Windows
                entry.unlink()
    run.leave()


def _run_info(run_dir: Path) -> dict[str, str | None] | None:
    try:
        raw = json.loads((run_dir / RUN_INFO).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    return {
        key: raw[key] if isinstance(raw.get(key), str) else None
        for key in ("build_id", "notebook_id", "cell_id")
    }


def _collectable(run_dir: Path) -> bool:
    """Whether a server could still collect what the run in *run_dir* left: its files, its
    notebook, and a last write within ``_LEFT_RUN_SECONDS``."""
    info = _run_info(run_dir)
    if info is None or not info["notebook_id"] or not _folder_files(run_dir):
        return False
    return _last_written(run_dir) >= time.time() - _LEFT_RUN_SECONDS


def _last_written(run_dir: Path) -> float:
    """When the run last wrote: its start, or its folders' newest file."""
    times = [0.0]
    for path in (run_dir / RUN_INFO, *(run_dir / output_dirs.OUTPUT_DIRS).rglob("*")):
        try:
            times.append(path.lstat().st_mtime)
        except OSError:
            continue  # removed meanwhile
    return max(times)


def left_runs(root: Path) -> tuple[list[dict[str, Any]], set[str]]:
    """Each run under *root* whose result reached no one, with its folders' files; and the
    builds of the runs still live (a result being packed or sent is not yet left).

    One no server can collect (:func:`_collectable`) is removed.
    """
    found: list[dict[str, Any]] = []
    live: set[str] = set()
    for name in run_names(root):
        with dead_run(root, name) as path:
            if path is None:
                info = _run_info(root / name)
                if info is not None and info["build_id"]:
                    live.add(info["build_id"])
                continue
            if not _collectable(path):
                shutil.rmtree(path, ignore_errors=True)
                continue
            info = _run_info(path)
            assert info is not None  # collectable
            found.append({"id": name, **info, "folders": _folder_files(path)})
    return found, live


def _sweep_left_runs(root: Path) -> None:
    """Remove the left runs no server can collect, as a run starts. Only those are locked,
    so a server fetching another run's files is not kept from it."""
    for name in run_names(root):
        if _collectable(root / name):
            continue  # one a server may be reading; a live one is skipped below
        with dead_run(root, name) as path:
            if path is not None:
                shutil.rmtree(path, ignore_errors=True)


def _open_left_file(root: Path, run_id: str, folder: str, rel: str) -> Any:
    """A left run's file, opened; ``None`` for a live run's or one that is not there."""
    with dead_run(root, run_id) as path:
        if path is None:
            return None
        # Each part is checked to be a plain name, and no link is followed.
        try:
            return open_tree_file(path, f"{output_dirs.OUTPUT_DIRS}/{folder}/{rel}")
        except (OSError, UnsafeRunFile):
            return None


def _remove_left_run(root: Path, run_id: str) -> bool:
    with dead_run(root, run_id) as path:
        if path is None:
            return False
        shutil.rmtree(path, ignore_errors=True)
        return True


def create_notebook_executor_app(
    max_concurrent: int | None = None,
    gpu_slots: int | None = None,
) -> FastAPI:
    """Create a standalone notebook executor HTTP app.

    With ``STRATA_WORKER_TOKEN`` set, the ``/v1/*`` endpoints require
    ``Authorization: Bearer <token>``; ``/health`` stays open for platform probes.
    Unset means no auth.

    Args:
        max_concurrent: Executions run at once; one more gets 503 with
            ``Retry-After``. ``None`` is unlimited. Enforced here so a caller that
            skips the dispatcher cannot overcommit the machine. Falls back to
            ``STRATA_WORKER_MAX_CONCURRENT``.
        gpu_slots: GPUs handed out one per execution via ``CUDA_VISIBLE_DEVICES``,
            overriding the caller's value so concurrent cells never share a GPU.
            Falls back to ``STRATA_WORKER_GPU_SLOTS``.
    """
    # Before any cell can spawn, whoever hosts the app.
    capture_worker_secrets()
    started_at = time.time()
    # Set by the SSH supervisor so it can tell this worker from another listener on its port.
    launch_id = os.environ.get("STRATA_WORKER_LAUNCH_ID") or None
    active_executions = 0
    if max_concurrent is None:
        max_concurrent = _positive_env("STRATA_WORKER_MAX_CONCURRENT", int)
    if gpu_slots is None:
        gpu_slots = _positive_env("STRATA_WORKER_GPU_SLOTS", int)
    # Set by a pool backend whose proxy ends a silent request; see _with_heartbeat.
    heartbeat_seconds = _positive_env("STRATA_WORKER_HEARTBEAT_SECONDS", float)
    # Per app, like in_flight: executions whose caller left mid-stream, still running.
    orphaned_executions: set[asyncio.Task] = set()
    # Opened by the first input that has a digest, and once: opening looks at every entry.
    input_cache = functools.cache(open_input_cache)
    free_gpus: list[int] = list(range(gpu_slots or 0))

    def _admit() -> int | None:
        """Reserve a slot for one execution, or refuse; returns its GPU, if any.

        No ``await`` between the check and the reservation, so two requests arriving
        together cannot both take the last slot.
        """
        nonlocal active_executions
        if max_concurrent is not None and active_executions >= max_concurrent:
            raise HTTPException(
                status_code=503,
                detail=f"Worker is running {active_executions} of {max_concurrent} executions",
                headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
            )
        gpu: int | None = None
        if gpu_slots:
            if not free_gpus:
                raise HTTPException(
                    status_code=503,
                    detail=f"All {gpu_slots} GPU slots are in use",
                    headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
                )
            gpu = free_gpus.pop(0)
        active_executions += 1
        return gpu

    def _release(gpu: int | None) -> None:
        nonlocal active_executions
        active_executions -= 1
        if gpu is not None:
            free_gpus.append(gpu)
            free_gpus.sort()

    # build_id -> harness process (or a _PendingRun before it spawns), for cancel.
    # Per app so two workers in one test process can't cancel each other's runs.
    in_flight: dict[str, Any] = {}

    # ---- Bearer-token gate ----
    expected_token = worker_secret("STRATA_WORKER_TOKEN").strip() or None

    async def require_worker_token(http_request: Request) -> None:
        if expected_token is None:
            return
        header = http_request.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            raise HTTPException(
                status_code=401,
                detail="Missing or malformed Authorization header (expected Bearer token)",
            )
        presented = header[len("Bearer ") :]
        # Constant-time, so timing doesn't leak token length. Bytes, because
        # ``compare_digest`` raises TypeError on non-ASCII str.
        if not hmac.compare_digest(presented.encode(), expected_token.encode()):
            raise HTTPException(status_code=401, detail="Invalid worker token")

    def _input_extension(content_type: str) -> str:
        return {
            "arrow/ipc": ".arrow",
            "json/object": ".json",
            "pickle/object": ".pickle",
            "module/import": ".module.json",
            "module/cell": ".cell_module.json",
            "module/cell-instance": ".cell_instance.pickle",
            # The harness unpacks ``<var>.dir.tar`` to ``<var>.dir``.
            "dir/tar": ".dir.tar",
        }.get(content_type, ".bin")

    def _response_error_detail(response: httpx.Response) -> str:
        try:
            payload = response.json()
        except Exception:
            payload = None

        if isinstance(payload, dict):
            detail = payload.get("detail") or payload.get("error")
            if detail:
                return str(detail)

        text = response.text.strip()
        return text or f"HTTP {response.status_code}"

    async def _execute_to_bundle(
        *,
        source: str,
        timeout_seconds: float,
        raw_inputs: dict[str, dict[str, Any]],
        raw_mounts: list[dict[str, Any]],
        runtime_env: dict[str, str],
        write_input: Any,
        build_id: str | None = None,
        log_url: str | None = None,
        output_file_url: str | None = None,
        checkpoint_url: str | None = None,
        restore: dict[str, Any] | None = None,
        trace_carrier: dict[str, Any] | None = None,
        notebook_id: str | None = None,
        cell_id: str | None = None,
        environment: Any = None,
        language: str = "python",
        mutation_defines: list[str] | None = None,
        stored_vars: list[str] | None = None,
        tables: dict[str, dict[str, Any]] | None = None,
    ) -> tuple[Path, HeldRun] | JSONResponse:
        """Execute a cell and pack outputs into a bundle file.

        On success returns ``(bundle_path, run)``: the caller removes the run once the
        bundle is delivered, or ends it with :func:`_end_unreturned`. On failure returns a
        ``JSONResponse``, the run already ended.
        """
        if not isinstance(raw_inputs, dict):
            raise HTTPException(status_code=400, detail="inputs must be an object")
        if not isinstance(raw_mounts, list):
            raise HTTPException(status_code=400, detail="mounts must be a list")
        if stored_vars is not None and not (
            isinstance(stored_vars, list) and all(isinstance(n, str) for n in stored_vars)
        ):
            raise HTTPException(status_code=400, detail="stored_vars must be a list of names")

        mount_specs = [MountSpec(**mount) for mount in raw_mounts]
        credentials = _worker_credentials()
        for mount in mount_specs:
            scheme, _path = parse_mount_uri(mount.uri)
            if scheme == "file":
                raise HTTPException(
                    status_code=400,
                    detail=(f"Remote execution does not support file:// mount '{mount.name}'"),
                )
            try:
                credentials.ensure_options_allowed(scheme, mount.options)
            except CredentialError as exc:
                raise HTTPException(
                    status_code=400, detail=f"mount '{mount.name}': {exc}"
                ) from None

        # Before any download, so a refused request costs nothing; held until the harness exits.
        gpu = _admit()
        # Registered now, so a cancel during input download or env build stops the run.
        if build_id:
            in_flight[build_id] = _PendingRun()
        try:
            # Parented to the dispatcher's span (the server's, or a pool's) when it sent context.
            with trace_span_from(
                "worker.execute",
                trace_carrier,
                build_id=build_id,
                notebook_id=notebook_id,
                cell_id=cell_id,
            ):
                return await _stage_and_run(
                    cell_id=cell_id,
                    notebook_id=notebook_id,
                    source=source,
                    timeout_seconds=timeout_seconds,
                    raw_inputs=raw_inputs,
                    mount_specs=mount_specs,
                    runtime_env=runtime_env,
                    write_input=write_input,
                    build_id=build_id,
                    log_url=log_url,
                    output_file_url=output_file_url,
                    checkpoint_url=checkpoint_url,
                    restore=restore,
                    gpu=gpu,
                    environment=environment,
                    language=language,
                    mutation_defines=mutation_defines,
                    stored_vars=stored_vars,
                    tables=tables,
                )
        finally:
            _release(gpu)
            if build_id and isinstance(in_flight.get(build_id), _PendingRun):
                in_flight.pop(build_id, None)

    async def _stage_and_run(
        *,
        source: str,
        timeout_seconds: float,
        raw_inputs: dict[str, dict[str, Any]],
        mount_specs: list[MountSpec],
        runtime_env: dict[str, str],
        write_input: Any,
        build_id: str | None,
        log_url: str | None,
        gpu: int | None,
        output_file_url: str | None = None,
        checkpoint_url: str | None = None,
        restore: dict[str, Any] | None = None,
        environment: Any = None,
        language: str = "python",
        mutation_defines: list[str] | None = None,
        stored_vars: list[str] | None = None,
        tables: dict[str, dict[str, Any]] | None = None,
        cell_id: str | None = None,
        notebook_id: str | None = None,
    ) -> tuple[Path, HeldRun] | JSONResponse:
        if gpu is not None:
            # Set in both: the manifest env reaches the cell's own CUDA init, the process
            # env covers what the harness imports first.
            runtime_env = {**runtime_env, "CUDA_VISIBLE_DEVICES": str(gpu)}
        root = runs_root()
        # What no server will collect goes as runs start, as well as when one lists them.
        await asyncio.to_thread(_sweep_left_runs, root)
        run = HeldRun(root)
        try:
            output_dir = run.path
            (output_dir / RUN_INFO).write_text(
                json.dumps({"build_id": build_id, "notebook_id": notebook_id, "cell_id": cell_id}),
                encoding="utf-8",
            )

            async def _write_injected(
                spec: dict[str, Any],
                resolved: dict[str, Any],
                stem: str,
                written: dict[str, dict[str, Any]],
            ) -> None:
                """Write the values a module/cell export's defs close over, and what those
                that are exports themselves do; the harness hydrates them. *written* is what
                this input has by the client's name: an upload can be read only once."""
                injected_map = spec.get("injected")
                if not isinstance(injected_map, dict):
                    return
                for inj_key, inj_spec in injected_map.items():
                    if not isinstance(inj_spec, dict):
                        continue
                    inj_name = str(inj_key)
                    # The client's name is only a lookup key; the on-disk name is built locally
                    # so no request value reaches a filesystem path.
                    inj_lookup = Path(str(inj_spec.get("file", ""))).name
                    source = str(inj_spec.get("uri") or inj_lookup or inj_name)
                    if source not in written:
                        inj_ct = str(inj_spec.get("content_type", "pickle/object"))
                        safe_file = f"{stem}_{len(written)}{_input_extension(inj_ct)}"
                        await write_input(inj_name, inj_lookup, inj_spec, output_dir / safe_file)
                        written[source] = {"content_type": inj_ct, "file": safe_file}
                        await _write_injected(inj_spec, written[source], stem, written)
                    resolved.setdefault("injected", {})[inj_name] = written[source]

            inputs: dict[str, dict[str, Any]] = {}
            for var_name, spec in raw_inputs.items():
                if not isinstance(spec, dict):
                    raise HTTPException(
                        status_code=400,
                        detail=f"Input spec for {var_name} must be an object",
                    )
                content_type = str(spec.get("content_type", "pickle/object"))
                # The client's name is a lookup key. On disk an input is named here, never
                # where the output of its name is written (#1718). A file keeps its name, as a
                # cell may go by its extension, and so does a folder, which is the path the
                # cell is handed; nothing maps either.
                requested_file_name = Path(str(spec.get("file", ""))).name
                if content_type == "file/path" and requested_file_name:
                    file_name = requested_file_name
                elif content_type == output_dirs.TAR_CONTENT_TYPE:
                    file_name = requested_file_name or f"{var_name}{output_dirs.TAR_EXTENSION}"
                else:
                    file_name = input_file_name(var_name, _input_extension(content_type))
                await write_input(
                    var_name,
                    requested_file_name or file_name,
                    spec,
                    _input_path(output_dir, file_name),
                )
                inputs[var_name] = {
                    "content_type": content_type,
                    "file": file_name,
                }
                await _write_injected(spec, inputs[var_name], f"__inj_{len(inputs)}", {})

            if checkpoint_url and restore is not None:
                try:
                    await remote_channel.fetch_restore(
                        restore, output_dir, checkpoint_url, _manifest_client
                    )
                except (remote_channel.ChannelRefused, KeyError, TypeError) as exc:
                    raise HTTPException(
                        status_code=502,
                        detail=f"Failed to fetch the checkpoint the run continues from: {exc}",
                    ) from exc

            mount_resolver = MountResolver(
                cache_dir=output_dir / "mount_cache",
                # Resolved against the worker's own config; only the name travels.
                credential_resolver=_worker_credentials(),
                mount_cache=_worker_mount_cache(),
            )
            resolved_mounts = await mount_resolver.prepare_mounts(mount_specs)
            manifest_mounts = {
                name: {
                    "uri": rm.spec.uri,
                    "mode": rm.spec.mode.value,
                    "local_path": str(rm.local_path),
                }
                for name, rm in resolved_mounts.items()
            }
            # An ``@each`` item is mounted under its own name: the cell gets the file.
            each = parse_annotations(source, CellLanguage.PYTHON).each
            if each is not None and each["name"] in manifest_mounts:
                item = manifest_mounts[each["name"]]
                (file,) = Path(item["local_path"]).iterdir()
                item["local_path"] = str(file)
            manifest_mounts.update(output_dirs.mount_entries(source, output_dir))
            # As on a server: the cell runs in a work/ of its own, gone with the run.
            work_dir = output_dir / WORK_DIR
            work_dir.mkdir()

            manifest = {
                "source": source,
                "inputs": inputs,
                "output_dir": str(output_dir),
                "work_dir": str(work_dir),
                "mounts": manifest_mounts,
                "env": runtime_env,
                # Same as a local harness manifest: without them the worker skipped mutation
                # recapture and left @table names undefined.
                "mutation_defines": list(mutation_defines or []),
                # What the server stores; older servers do not say, and every output is
                # checked for sharing an object.
                **({} if stored_vars is None else {"stored_vars": stored_vars}),
                "tables": tables or {},
                "strata_cell_id": cell_id,
                # For a reader at log_url, and for what a killed harness printed, which its
                # own capture takes with it.
                "stream_console": True,
                **({"events": True, "restore": restore} if checkpoint_url else {}),
            }
            manifest_path = output_dir / "manifest.json"
            with open(manifest_path, "w", encoding="utf-8") as f:
                json.dump(manifest, f)

            harness_path = Path(__file__).parent / "harness.py"
            interpreter: Path | None = None
            harness_extra = {"CUDA_VISIBLE_DEVICES": str(gpu)} if gpu is not None else {}
            # What the bundle reports about the environment the cell ran in.
            prepared_env: dict[str, Any] | None = None
            from strata.notebook.worker_env import (
                WorkerEnvironmentError,
                ensure_environment,
                ensure_r_library,
            )

            if language == "r":
                rscript = shutil.which("Rscript")
                if rscript is None:
                    _end_unreturned(run)
                    return JSONResponse(
                        status_code=500,
                        content={
                            "success": False,
                            "error": "Rscript is not installed on this worker",
                        },
                    )
                harness_path = Path(__file__).parent / "languages" / "r" / "harness.R"
                interpreter = Path(rscript)
                if environment is not None:
                    try:
                        library = await ensure_r_library(environment, rscript)
                    except WorkerEnvironmentError as exc:
                        _end_unreturned(run)
                        return JSONResponse(
                            status_code=500,
                            content={"success": False, "error": f"locked environment: {exc}"},
                        )
                    # First on the path; the image's libraries still serve what the lock lacks.
                    harness_extra["R_LIBS"] = str(library.library)
                    prepared_env = {"key": library.key, "installed": library.installed}
            elif language != "python":
                _end_unreturned(run)
                return JSONResponse(
                    status_code=400,
                    content={"success": False, "error": f"unsupported cell language {language!r}"},
                )
            elif environment is not None:
                try:
                    prepared = await ensure_environment(environment)
                except WorkerEnvironmentError as exc:
                    _end_unreturned(run)
                    return JSONResponse(
                        status_code=500,
                        content={"success": False, "error": f"locked environment: {exc}"},
                    )
                interpreter = prepared.python
                prepared_env = {"key": prepared.key, "installed": prepared.installed}
            pending = in_flight.get(build_id) if build_id else None
            if isinstance(pending, _PendingRun) and pending.cancelled:
                _end_unreturned(run)
                return JSONResponse(
                    status_code=409,
                    content={"success": False, "error": "execution was cancelled"},
                )
            # With a URL to send them to, folder files go to the server as they settle, so a
            # lost worker still leaves them; the bundle then names them instead of carrying them.
            streamer = (
                _OutputDirStreamer(output_dir / output_dirs.OUTPUT_DIRS, output_file_url)
                if output_file_url and parse_annotations(source, CellLanguage.PYTHON).output_dirs
                else None
            )
            stop_streaming = asyncio.Event()
            streaming = (
                asyncio.create_task(streamer.run(stop_streaming)) if streamer is not None else None
            )
            streamed: dict[str, set[str]] | None = None
            try:
                try:
                    result = await _run_harness(
                        harness_path,
                        manifest_path,
                        timeout_seconds,
                        in_flight=in_flight,
                        build_id=build_id,
                        log_url=log_url,
                        checkpoint_url=checkpoint_url,
                        env=_cell_env(harness_extra or None),
                        interpreter=interpreter,
                    )
                finally:
                    if streaming is not None:
                        stop_streaming.set()
                        await streaming
                if streamer is not None:
                    try:
                        streamed = await streamer.finish()
                    except Exception:
                        # Without a list the server keeps every file it received, and the
                        # bundle carries them all.
                        logger.warning("Sending output folders failed", exc_info=True)
                if result.get("success", False):
                    # What each read-only mount downloaded here, for the reads index.
                    result["mount_bytes"] = {
                        name: rm.bytes_moved
                        for name, rm in resolved_mounts.items()
                        if rm.bytes_moved is not None
                    }
                    # The server records these; it never sees this machine's staging copy.
                    result["mount_writes"] = [
                        write.model_dump()
                        for write in await mount_resolver.sync_back(resolved_mounts)
                    ]
            except Exception as exc:
                _end_unreturned(run)
                from strata.notebook.process_tree import is_a_deadline

                # The OS's ETIMEDOUT (a mount on NFS) is a TimeoutError too, and an error.
                if isinstance(exc, TimeoutError) and is_a_deadline(exc):
                    # Lazy: keeps the heavy executor module out of worker load on a rare path.
                    from strata.notebook.executor import cell_timeout_message

                    return JSONResponse(
                        status_code=408,
                        content={
                            "success": False,
                            "error": cell_timeout_message(timeout_seconds),
                        },
                    )
                return JSONResponse(
                    status_code=500,
                    content={"success": False, "error": str(exc)},
                )

            bundle_path = output_dir / "notebook-output-bundle.tar"
            # Records the machine that computed it, not only what was asked for.
            result = {**result, "hardware": await asyncio.to_thread(hardware_report)}
            if prepared_env is not None:
                result["environment"] = prepared_env
            pack_notebook_output_bundle(bundle_path, result, output_dir, streamed)
            return bundle_path, run
        except BaseException:
            _end_unreturned(run)
            raise

    async def _run_notebook_execution(
        *,
        source: str,
        timeout_seconds: float,
        raw_inputs: dict[str, dict[str, Any]],
        raw_mounts: list[dict[str, Any]],
        runtime_env: dict[str, str],
        form: Any,
        http_request: Request,
        build_id: str | None = None,
        log_url: str | None = None,
        trace_carrier: dict[str, Any] | None = None,
        environment: Any = None,
        language: str = "python",
        mutation_defines: list[str] | None = None,
        stored_vars: list[str] | None = None,
        tables: dict[str, dict[str, Any]] | None = None,
        cell_id: str | None = None,
        notebook_id: str | None = None,
    ) -> Response:
        async def _write_uploaded_input(
            var_name: str,
            requested_file_name: str,
            _spec: dict[str, Any],
            target: Path,
        ) -> None:
            upload = form.get(var_name) or form.get(requested_file_name)
            if upload is None or isinstance(upload, str):
                raise HTTPException(
                    status_code=400,
                    detail=f"Missing uploaded input file: {var_name}",
                )
            # Chunked: the form parser already spooled the part to disk.
            with open(target, "wb") as out:
                while chunk := await upload.read(_INPUT_CHUNK_BYTES):
                    out.write(chunk)

        result = await _execute_to_bundle(
            source=source,
            timeout_seconds=timeout_seconds,
            raw_inputs=raw_inputs,
            raw_mounts=raw_mounts,
            runtime_env=runtime_env,
            write_input=_write_uploaded_input,
            build_id=build_id,
            log_url=log_url,
            trace_carrier=trace_carrier,
            environment=environment,
            language=language,
            mutation_defines=mutation_defines,
            stored_vars=stored_vars,
            tables=tables,
            cell_id=cell_id,
            notebook_id=notebook_id,
        )
        if isinstance(result, JSONResponse):
            return result
        bundle_path, run = result
        # A caller gone while the cell ran (a dropped tunnel) would be sent the bundle and
        # nothing would fail here. A drop during the send is not seen.
        if await http_request.is_disconnected():
            _end_unreturned(run)
            return JSONResponse(
                status_code=503, content={"success": False, "error": "the caller is gone"}
            )
        return FileResponse(
            path=bundle_path,
            media_type="application/x-tar",
            headers={
                "X-Strata-Notebook-Executor-Protocol": NOTEBOOK_EXECUTOR_PROTOCOL_VERSION,
                EXECUTOR_PROTOCOL_HEADER: EXECUTOR_PROTOCOL_VERSION,
            },
            background=BackgroundTask(run.remove),
        )

    app = FastAPI(
        title="Strata Notebook Executor",
        description="Reference notebook executor for remote notebook workers",
        version="1.0.0",
    )
    # Exposed for the cancel route's end-to-end tests and for operators.
    app.state.in_flight = in_flight

    @app.get("/health")
    async def health() -> dict[str, Any]:
        from strata.notebook.worker_env import renv_available

        rscript = shutil.which("Rscript")
        return {
            "status": "healthy",
            "capabilities": {
                "protocol_versions": [EXECUTOR_PROTOCOL_VERSION],
                "transform_refs": [NOTEBOOK_EXECUTOR_TRANSFORM_REF],
                "features": {
                    "notebook_protocol_version": NOTEBOOK_EXECUTOR_PROTOCOL_VERSION,
                    "output_format": "notebook-output-bundle@v1",
                    "pull_model": True,
                    "cancel": True,
                    # ``# @output_dir`` folders come back in the bundle, in parts.
                    "output_dirs": True,
                    # A cell's ``strata.checkpoint`` / ``restore`` on the signed transport.
                    "checkpoints": sys.platform != "win32",
                    # An upstream ``# @output_dir`` folder arrives as a tar the harness unpacks.
                    "folder_inputs": True,
                    "each_files": True,
                    # Building the locked env is ``uv sync --frozen``, so probe for uv: claimed
                    # without one (a broken install), every Python cell would fail with 500.
                    "locked_environments": resolve_uv() is not None,
                    # R needs Rscript with jsonlite and arrow in its library.
                    "languages": ["python", "r"] if rscript else ["python"],
                    # Restoring an renv.lock needs renv, so probe for it as for uv.
                    "locked_r_environments": rscript is not None
                    and await asyncio.to_thread(renv_available, rscript),
                    # ``POST /v1/mount-cache/cached`` answers what this machine holds.
                    "mount_cache_probe": True,
                    # ``GET /v1/left-runs``: what a run whose result reached no one left.
                    "left_runs": True,
                    # Reaches its server through the socket an SSH reverse forward makes.
                    "server_socket": _server_socket() is not None,
                },
            },
            "version": "1.0.0",
            "uptime_seconds": max(0.0, time.time() - started_at),
            "launch_id": launch_id,
            # Whether the server answers through that socket now; ``None`` with none.
            "server_reachable": await _server_reachable(),
            "active_executions": active_executions,
            # So a caller can plan rather than discover the limit by 503. ``None`` = unlimited.
            "max_concurrent": max_concurrent,
            "gpu_slots": gpu_slots,
            "free_gpu_slots": len(free_gpus) if gpu_slots else None,
            # Lets a caller check a machine against its sold class without a job.
            # Missing fields mean unknown.
            "hardware": await asyncio.to_thread(hardware_report),
        }

    @app.post("/v1/mount-cache/cached", dependencies=[Depends(require_worker_token)])
    async def mount_cache_cached(probe: MountCacheProbe) -> dict[str, Any]:
        """How many bytes of each listed read-only mount this machine's cache holds.

        The server lists the mount (Amber item 89); the object keys hash this machine's
        own storage options, so it computes them. ``null`` is a share it cannot tell: a
        credential it does not have, or a mount not read through a view.
        """
        credentials = _worker_credentials()
        cache = _worker_mount_cache()

        def share(mount: ProbedMount) -> int | None:
            scheme, _ = parse_mount_uri(mount.spec.uri)
            try:
                options = credentials.storage_options(
                    scheme, mount.spec.credential, mount.spec.options
                )
            except CredentialError:
                return None
            return cached_share(mount.spec, options, mount.entries, cache)

        return {"cached_bytes": [await asyncio.to_thread(share, mount) for mount in probe.mounts]}

    @app.post("/v1/executions/{build_id}/cancel", dependencies=[Depends(require_worker_token)])
    async def cancel_execution(build_id: str) -> dict[str, Any]:
        """Stop the harness running *build_id*, if it is still running.

        A cancelled build's result would be refused anyway, so this frees the machine.
        ``cancelled: false`` is a normal answer: the execution may have just finished,
        and a caller treating it as a failure would retire a healthy worker.
        """
        proc = in_flight.get(build_id)
        if proc is None:
            return {"build_id": build_id, "cancelled": False}
        if isinstance(proc, _PendingRun):
            proc.cancelled = True
            return {"build_id": build_id, "cancelled": True}

        from strata.notebook.process_tree import terminate_subprocess_tree

        # The tree: spawned DataLoader workers or pools would otherwise hold the GPU.
        await terminate_subprocess_tree(proc)
        return {"build_id": build_id, "cancelled": True}

    @app.get("/v1/left-runs", dependencies=[Depends(require_worker_token)])
    async def list_left_runs() -> dict[str, Any]:
        """Runs whose result reached no one, kept with their folders' files, and the
        builds still running here."""
        runs, live = await asyncio.to_thread(left_runs, runs_root())
        return {"runs": runs, "running": sorted(live | set(in_flight))}

    @app.get(
        "/v1/left-runs/{run_id}/files/{folder}/{rel:path}",
        dependencies=[Depends(require_worker_token)],
    )
    async def left_run_file(run_id: str, folder: str, rel: str) -> Response:
        """One file of a left run's ``# @output_dir`` folder; none of a run still live."""
        if not _RUN_ID.fullmatch(run_id) or not folder.isidentifier():
            raise HTTPException(status_code=404, detail="no such file")
        opened = await asyncio.to_thread(_open_left_file, runs_root(), run_id, folder, rel)
        if opened is None:
            raise HTTPException(status_code=404, detail="no such file")
        size = os.fstat(opened.fileno()).st_size

        def chunks() -> Iterator[bytes]:
            with opened:
                while chunk := opened.read(BLOB_STREAM_CHUNK_BYTES):
                    yield chunk

        return StreamingResponse(
            chunks(),
            media_type="application/octet-stream",
            headers={"Content-Length": str(size)},
        )

    @app.delete("/v1/left-runs/{run_id}", dependencies=[Depends(require_worker_token)])
    async def remove_left_run(run_id: str) -> dict[str, Any]:
        """Remove a left run, once the server has kept its files (or has no use for them)."""
        if not _RUN_ID.fullmatch(run_id):
            raise HTTPException(status_code=404, detail="no such run")
        return {"removed": await asyncio.to_thread(_remove_left_run, runs_root(), run_id)}

    @app.post("/v1/notebook-execute", dependencies=[Depends(require_worker_token)])
    async def execute(http_request: Request) -> Response:
        async with http_request.form() as form:
            metadata_file = form.get("metadata")
            if metadata_file is None or isinstance(metadata_file, str):
                raise HTTPException(status_code=400, detail="Missing metadata")

            try:
                metadata = json.loads((await metadata_file.read()).decode("utf-8"))
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"Invalid metadata: {exc}")

            protocol_version = metadata.get("protocol_version")
            if protocol_version != NOTEBOOK_EXECUTOR_PROTOCOL_VERSION:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Unsupported protocol version: {protocol_version}. "
                        f"Expected: {NOTEBOOK_EXECUTOR_PROTOCOL_VERSION}"
                    ),
                )

            source = str(metadata.get("source", ""))
            timeout_seconds = float(metadata.get("timeout_seconds", 30.0))
            raw_inputs = metadata.get("inputs", {})
            raw_mounts = metadata.get("mounts", [])
            runtime_env = metadata.get("env", {})

            return await _run_notebook_execution(
                source=source,
                timeout_seconds=timeout_seconds,
                raw_inputs=raw_inputs,
                raw_mounts=raw_mounts,
                runtime_env=runtime_env,
                form=form,
                http_request=http_request,
                build_id=str(metadata.get("build_id") or "") or None,
                cell_id=str(metadata.get("cell_id") or "") or None,
                notebook_id=str(metadata.get("notebook_id") or "") or None,
                trace_carrier=dict(http_request.headers),
                mutation_defines=metadata.get("mutation_defines"),
                stored_vars=metadata.get("stored_vars"),
                tables=metadata.get("tables"),
                environment=metadata.get("environment"),
                language=str(metadata.get("language") or "python"),
            )

    @app.post("/v1/execute", dependencies=[Depends(require_worker_token)])
    async def execute_protocol_v1(http_request: Request) -> Response:
        """Execute notebook cells using the standard executor v1 metadata envelope."""
        async with http_request.form() as form:
            metadata_file = form.get("metadata")
            if metadata_file is None or isinstance(metadata_file, str):
                raise HTTPException(status_code=400, detail="Missing metadata")

            try:
                metadata = json.loads((await metadata_file.read()).decode("utf-8"))
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"Invalid metadata: {exc}")

            protocol_version = metadata.get("protocol_version", EXECUTOR_PROTOCOL_VERSION)
            if protocol_version != EXECUTOR_PROTOCOL_VERSION:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Unsupported protocol version: {protocol_version}. "
                        f"Expected: {EXECUTOR_PROTOCOL_VERSION}"
                    ),
                )

            transform = metadata.get("transform", {})
            transform_ref = str(transform.get("ref", ""))
            if transform_ref != NOTEBOOK_EXECUTOR_TRANSFORM_REF:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Unsupported transform: {transform_ref}. "
                        f"Expected: {NOTEBOOK_EXECUTOR_TRANSFORM_REF}"
                    ),
                )

            params = transform.get("params", {})
            source = str(params.get("source", ""))
            timeout_seconds = float(params.get("timeout_seconds", 30.0))
            raw_mounts = params.get("mounts", [])
            runtime_env = params.get("env", {})
            input_descriptors = metadata.get("inputs", [])

            if not isinstance(input_descriptors, list):
                raise HTTPException(status_code=400, detail="inputs must be a list")

            raw_inputs: dict[str, dict[str, Any]] = {}
            for descriptor in input_descriptors:
                if not isinstance(descriptor, dict):
                    raise HTTPException(
                        status_code=400, detail="input descriptor must be an object"
                    )
                name = str(descriptor.get("name", "")).strip()
                if not name:
                    raise HTTPException(status_code=400, detail="input descriptor missing name")
                content_type = str(descriptor.get("format", "pickle/object"))
                # The recorded filename is case-safe (uppercase names get a hash suffix).
                # Older clients omit it, and their {name}{ext} matched the upload name.
                recorded_file = str(descriptor.get("file", "")).strip()
                raw_inputs[name] = {
                    "content_type": content_type,
                    "file": recorded_file or f"{name}{_input_extension(content_type)}",
                }
                if isinstance(descriptor.get("injected"), dict):
                    raw_inputs[name]["injected"] = descriptor["injected"]

            return await _run_notebook_execution(
                source=source,
                timeout_seconds=timeout_seconds,
                raw_inputs=raw_inputs,
                raw_mounts=raw_mounts,
                runtime_env=runtime_env,
                form=form,
                http_request=http_request,
                build_id=str(metadata.get("build_id") or "") or None,
                cell_id=str(metadata.get("cell_id") or "") or None,
                notebook_id=str(metadata.get("notebook_id") or "") or None,
                trace_carrier=dict(http_request.headers),
                environment=params.get("environment"),
                language=str(params.get("language") or "python"),
                mutation_defines=params.get("mutation_defines"),
                stored_vars=metadata.get("stored_vars"),
                tables=params.get("tables"),
            )

    @app.post("/v1/execute-manifest", dependencies=[Depends(require_worker_token)])
    async def execute_manifest(http_request: Request) -> Response:
        """Execute a notebook build from a signed manifest."""
        try:
            manifest = await http_request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid manifest payload: {exc}")

        if not isinstance(manifest, dict):
            raise HTTPException(status_code=400, detail="Manifest payload must be an object")

        metadata = manifest.get("metadata", {})
        if not isinstance(metadata, dict):
            raise HTTPException(status_code=400, detail="Manifest metadata must be an object")

        executor_ref = str(metadata.get("executor_ref", ""))
        if executor_ref != NOTEBOOK_EXECUTOR_TRANSFORM_REF:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Unsupported executor ref: {executor_ref}. "
                    f"Expected: {NOTEBOOK_EXECUTOR_TRANSFORM_REF}"
                ),
            )

        params = metadata.get("params", {})
        if not isinstance(params, dict):
            raise HTTPException(status_code=400, detail="Manifest params must be an object")

        raw_inputs = params.get("input_specs", {})
        raw_mounts = params.get("mounts", [])
        runtime_env = params.get("env", {})
        source = str(params.get("source", ""))
        timeout_seconds = float(params.get("timeout_seconds", 30.0))

        input_urls = manifest.get("inputs", [])
        if not isinstance(input_urls, list):
            raise HTTPException(status_code=400, detail="Manifest inputs must be a list")

        input_url_by_uri: dict[str, str] = {}
        sha256_by_uri: dict[str, str] = {}
        for item in input_urls:
            if not isinstance(item, dict):
                raise HTTPException(
                    status_code=400,
                    detail="Manifest input entry must be an object",
                )
            artifact_id = str(item.get("artifact_id", "")).strip()
            version = item.get("version")
            url = str(item.get("url", "")).strip()
            if not artifact_id or not url or not isinstance(version, int):
                raise HTTPException(status_code=400, detail="Manifest input entry is incomplete")
            _assert_url_safe(url, f"input[{artifact_id}@v={version}]")
            input_url_by_uri[f"strata://artifact/{artifact_id}@v={version}"] = url
            # Optional (older servers omit it).
            if is_sha256(sha256 := item.get("sha256")):
                sha256_by_uri[f"strata://artifact/{artifact_id}@v={version}"] = sha256

        output = manifest.get("output", {})
        if not isinstance(output, dict):
            raise HTTPException(status_code=400, detail="Manifest output must be an object")
        upload_url = str(output.get("url", "")).strip()
        finalize_url = str(manifest.get("finalize_url", "")).strip()
        if not upload_url or not finalize_url:
            raise HTTPException(status_code=400, detail="Manifest is missing upload/finalize URLs")
        _assert_url_safe(upload_url, "output.url")
        _assert_url_safe(finalize_url, "finalize_url")

        # Optional (older servers omit it). SSRF-checked like every manifest URL,
        # since the worker POSTs to it.
        log_url = str(manifest.get("log_url", "")).strip() or None
        if log_url:
            _assert_url_safe(log_url, "log_url")
        output_file_url = str(manifest.get("output_file_url", "")).strip() or None
        if output_file_url:
            _assert_url_safe(output_file_url, "output_file_url")
        # Only a run that takes them (``remote_channel``): a loop's or an older server's
        # does not. No Windows: the harness's pipe is a descriptor passed to it.
        checkpoint_url = None
        restore = metadata.get("restore")
        if metadata.get("checkpoints") is True and sys.platform != "win32":
            checkpoint_url = str(manifest.get("checkpoint_url", "")).strip() or None
        if checkpoint_url:
            _assert_url_safe(checkpoint_url, "checkpoint_url")
        if restore is not None and not isinstance(restore, dict):
            raise HTTPException(status_code=400, detail="Manifest restore must be an object")

        async def _download_input(
            var_name: str,
            _requested_file_name: str,
            spec: dict[str, Any],
            target: Path,
        ) -> None:
            input_uri = str(spec.get("uri", "")).strip()
            if not input_uri:
                raise HTTPException(
                    status_code=400,
                    detail=f"Manifest input spec for {var_name} is missing uri",
                )
            download_url = input_url_by_uri.get(input_uri)
            if download_url is None:
                raise HTTPException(
                    status_code=400,
                    detail=f"Manifest does not include a signed URL for {input_uri}",
                )
            # Streamed with the cap checked as bytes land, so inputs are bounded by disk,
            # not memory. Content-Length, when present, rejects up front.
            max_bytes = _max_input_bytes()
            sha256 = sha256_by_uri.get(input_uri, "")
            cache = await asyncio.to_thread(input_cache) if sha256 else None
            if cache is not None and await asyncio.to_thread(
                cache.fetch, sha256, target, max_bytes
            ):
                return
            async with _manifest_client(timeout=max(timeout_seconds, 30.0)) as client:
                async with client.stream("GET", download_url) as response:
                    if response.status_code != 200:
                        raise HTTPException(
                            status_code=502,
                            detail=(
                                f"Failed to download notebook input {input_uri}: "
                                f"{response.status_code}"
                            ),
                        )
                    declared = response.headers.get("content-length")
                    if declared is not None:
                        try:
                            declared_bytes = int(declared)
                        except ValueError:
                            declared_bytes = -1
                        if declared_bytes > max_bytes:
                            raise HTTPException(
                                status_code=413,
                                detail=(
                                    f"Notebook input {input_uri} declared "
                                    f"{declared_bytes} bytes, exceeds {max_bytes}-byte cap"
                                ),
                            )
                    written = 0
                    with open(target, "wb") as out:
                        async for chunk in response.aiter_bytes(_INPUT_CHUNK_BYTES):
                            written += len(chunk)
                            if written > max_bytes:
                                raise HTTPException(
                                    status_code=413,
                                    detail=(
                                        f"Notebook input {input_uri} exceeds "
                                        f"{max_bytes}-byte cap during download"
                                    ),
                                )
                            out.write(chunk)
            if cache is not None:
                await asyncio.to_thread(cache.add, sha256, target)

        bundle_result = await _execute_to_bundle(
            source=source,
            timeout_seconds=timeout_seconds,
            raw_inputs=raw_inputs,
            raw_mounts=raw_mounts,
            runtime_env=runtime_env,
            write_input=_download_input,
            build_id=str(metadata.get("build_id") or "") or None,
            log_url=log_url,
            output_file_url=output_file_url,
            checkpoint_url=checkpoint_url,
            restore=restore,
            # Headers first: a pool in between forwards its own, nearer span. The
            # manifest's copy is the server's, for dispatchers that send only the body.
            trace_carrier=(
                dict(http_request.headers) if "traceparent" in http_request.headers else metadata
            ),
            notebook_id=str(metadata.get("notebook_id") or "") or None,
            cell_id=str(metadata.get("cell_id") or "") or None,
            environment=params.get("environment"),
            language=str(params.get("language") or "python"),
            mutation_defines=params.get("mutation_defines"),
            stored_vars=metadata.get("stored_vars"),
            tables=params.get("tables"),
        )
        if isinstance(bundle_result, JSONResponse):
            return bundle_result

        bundle_path, run = bundle_result
        delivered = False
        try:
            byte_size = bundle_path.stat().st_size

            async def _stream_bundle_body() -> AsyncIterator[bytes]:
                with open(bundle_path, "rb") as f:
                    while chunk := f.read(BLOB_STREAM_CHUNK_BYTES):
                        yield chunk

            upload_fields = output.get("fields")
            try:
                async with _manifest_client(timeout=max(timeout_seconds, 30.0)) as client:
                    if isinstance(upload_fields, dict):
                        # Presigned upload straight to the object store, bypassing the server.
                        with open(bundle_path, "rb") as bundle_file:
                            upload_response = await client.post(
                                upload_url,
                                data={str(k): str(v) for k, v in upload_fields.items()},
                                files={"file": ("bundle.tar", bundle_file, "application/x-tar")},
                            )
                    elif output.get("method") == "PUT":
                        put_headers = output.get("headers") or {}
                        upload_response = await client.put(
                            upload_url,
                            content=_stream_bundle_body(),
                            headers={
                                **{str(k): str(v) for k, v in put_headers.items()},
                                "Content-Type": "application/x-tar",
                                "Content-Length": str(byte_size),
                            },
                        )
                    else:
                        upload_response = await client.post(
                            upload_url,
                            content=_stream_bundle_body(),
                            headers={
                                "Content-Type": "application/x-tar",
                                "Content-Length": str(byte_size),
                            },
                        )
                    if upload_response.status_code not in (200, 201, 204):
                        raise HTTPException(
                            status_code=502,
                            detail=(
                                "Failed to upload notebook bundle output: "
                                f"{upload_response.status_code} "
                                f"({_response_error_detail(upload_response)})"
                            ),
                        )

                    finalize_response = await client.post(
                        finalize_url,
                        json={"output_format": "notebook-output-bundle@v1"},
                    )
            except httpx.TimeoutException as exc:
                raise HTTPException(
                    status_code=502,
                    detail=f"Notebook bundle transfer timed out: {exc}",
                ) from exc
            except httpx.HTTPError as exc:
                raise HTTPException(
                    status_code=502,
                    detail=f"Notebook bundle transfer failed: {exc}",
                ) from exc

            if finalize_response.status_code != 200:
                raise HTTPException(
                    status_code=502,
                    detail=(
                        "Failed to finalize notebook bundle build: "
                        f"{finalize_response.status_code} "
                        f"({_response_error_detail(finalize_response)})"
                    ),
                )

            delivered = True
            return JSONResponse(
                status_code=200,
                content={
                    "success": True,
                    "build_id": manifest.get("build_id"),
                    "byte_size": byte_size,
                    "protocol_version": NOTEBOOK_EXECUTOR_MANIFEST_VERSION,
                    "finalize": finalize_response.json(),
                },
            )
        finally:
            if delivered:
                run.remove()
            else:
                _end_unreturned(run)

    @app.post("/execute", dependencies=[Depends(require_worker_token)])
    async def execute_pool_contract(http_request: Request) -> Response:
        """The worker-pool contract path: an alias of ``/v1/execute-manifest``.

        ``strata-pool`` posts the job payload verbatim with no content type, which rules
        out the multipart ``/v1/*`` endpoints. Sharing one handler keeps a pooled
        manifest and a pushed one from diverging in what they accept.
        """
        if heartbeat_seconds is None:
            return await execute_manifest(http_request)
        # Read before a stream can start; the handler parses it from the request's cache.
        await http_request.body()
        return await _with_heartbeat(
            execute_manifest(http_request), heartbeat_seconds, orphaned_executions
        )

    return app


def main(argv: list[str] | None = None) -> int:
    """Standalone entry point: run the notebook executor HTTP app.

    Used by ``python -m strata.notebook.remote_executor --port 9000`` and by
    single-process deployment images.
    """
    import argparse

    import uvicorn

    parser = argparse.ArgumentParser(
        prog="strata-worker",
        description=(
            "Run a Strata notebook worker: an HTTP endpoint that accepts "
            "cells and returns their outputs. With uv on PATH, a cell from a "
            "notebook with a uv.lock runs in that locked environment, built "
            "once per lock; with renv in R's library, an R cell's renv.lock is "
            "restored the same way. Otherwise cells run in the Python environment "
            "this process was started in, so install your workload "
            "dependencies (pandas, torch, datafusion, ...) before launching."
        ),
    )
    parser.add_argument(
        "--host",
        default=None,
        help=(
            "Bind host (default: 0.0.0.0 when STRATA_WORKER_TOKEN is set, else 127.0.0.1, "
            "since a worker runs code for anyone who reaches it)"
        ),
    )
    parser.add_argument("--port", type=int, default=9000, help="Bind port (default: 9000)")
    parser.add_argument(
        "--connect",
        metavar="URL",
        default=None,
        help=(
            "Bind no port: dial out to the relay at this ws:// or wss:// URL and serve "
            "the requests it forwards, reconnecting with backoff. The relay token is "
            "read from STRATA_WORKER_CONNECT_TOKEN, never from the command line, which "
            "cells can read. --host and --port are ignored"
        ),
    )
    parser.add_argument(
        "--log-level",
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Log level",
    )
    parser.add_argument(
        "--max-concurrent",
        type=int,
        default=None,
        help=(
            "Executions to run at once; more are refused with 503 and Retry-After "
            "(default: unlimited, or STRATA_WORKER_MAX_CONCURRENT)"
        ),
    )
    parser.add_argument(
        "--gpu-slots",
        type=int,
        default=None,
        help=(
            "GPUs to hand out one per execution, via CUDA_VISIBLE_DEVICES set by the "
            "worker (default: none, or STRATA_WORKER_GPU_SLOTS)"
        ),
    )
    args = parser.parse_args(argv)
    for flag, value in (("--max-concurrent", args.max_concurrent), ("--gpu-slots", args.gpu_slots)):
        if value is not None and value < 1:
            parser.error(f"{flag} must be a positive integer")
    if args.connect is not None and not args.connect.startswith(("ws://", "wss://")):
        parser.error("--connect takes a ws:// or wss:// URL")

    # Before any cell can spawn: a harness under this uid can read
    # /proc/<ppid>/environ, so secrets move from the environment into memory.
    capture_worker_secrets()
    for variable in (
        "STRATA_WORKER_TOKEN",
        "STRATA_WORKER_CONNECT_TOKEN",
        "STRATA_WORKER_PACKAGE_LOGINS",
    ):
        if parent_still_holds_secret(variable):
            logger.warning(
                "strata-worker's parent process (pid %d) still holds %s in "
                "its environment, where a cell can read it. Run the installed strata-worker "
                "directly rather than through `uv run`.",
                os.getppid(),
                variable,
            )

    if args.connect is not None:
        from strata.notebook.worker_connect import RelayRefusedError, run_connect

        logging.basicConfig(level=args.log_level.upper())
        if not worker_secret("STRATA_WORKER_TOKEN").strip():
            logger.warning(
                "strata-worker is connecting to %s WITHOUT authentication - anyone who "
                "can reach this worker through the relay can execute code on this "
                "machine. Set STRATA_WORKER_TOKEN (see docs/notebook/workers.md).",
                args.connect,
            )
        app = create_notebook_executor_app(
            max_concurrent=args.max_concurrent, gpu_slots=args.gpu_slots
        )
        token = worker_secret("STRATA_WORKER_CONNECT_TOKEN").strip() or None
        try:
            asyncio.run(run_connect(args.connect, app, token=token))
        except RelayRefusedError as exc:
            logger.error("%s", exc)
            return 1
        return 0

    has_token = bool(worker_secret("STRATA_WORKER_TOKEN").strip())
    host = args.host or ("0.0.0.0" if has_token else "127.0.0.1")
    if args.host is None and not has_token:
        # Warning, not info: nothing has configured logging yet, and a remote
        # server that cannot connect needs this line to say why.
        logger.warning(
            "strata-worker is listening on 127.0.0.1 only, since no STRATA_WORKER_TOKEN is "
            "set. To accept other machines, set the token (the default bind is then "
            "0.0.0.0) or pass --host."
        )
    # Cells run arbitrary code, so a non-loopback bind without a token lets
    # anyone who reaches the port run code as this user. Make that loud.
    if host not in ("127.0.0.1", "localhost", "::1") and not has_token:
        logger.warning(
            "strata-worker is binding %s WITHOUT authentication - anyone who can "
            "reach port %d can execute code on this machine. Set "
            "STRATA_WORKER_TOKEN (see docs/notebook/workers.md) or bind "
            "--host 127.0.0.1.",
            host,
            args.port,
        )

    app = create_notebook_executor_app(max_concurrent=args.max_concurrent, gpu_slots=args.gpu_slots)
    uvicorn.run(app, host=host, port=args.port, log_level=args.log_level)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
