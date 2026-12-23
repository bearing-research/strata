"""The checkpoint channel of a cell on a signed worker, both ends of it (#1779).

The cell writes the same event lines as a local one (``run_channel``), on a pipe its worker
reads. The worker (:class:`Sender`) sends each event's files to the build's signed
checkpoint URL, then the event, in the cell's order. The server that dispatched the run
(:class:`Receiver`) puts the files where a local cell leaves them, in the run directory,
and applies the event as a local run's is applied (``local_runs``). What a run starts from
goes the other way: the worker reads the ``restore/`` files of the run directory from the
same URL before the cell starts. Only the node that dispatched the build has its receiver.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import threading
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlencode

import anyio
import httpx
from vestigo.blob_store import BLOB_STREAM_CHUNK_BYTES

from strata.notebook.harness_user import open_tree_file
from strata.notebook.run_channel import CHECKPOINTS_DIR, RESTORE_DIR

logger = logging.getLogger(__name__)

# The run lost its build: nothing it publishes counts, so its worker stops the cell.
FENCED_STATUS = 410
# Before each further try of a request that failed on the network or with a 5xx.
_RETRY_DELAYS_SECONDS = (1.0, 2.0, 4.0, 8.0, 16.0)
# Per operation, not in total: a multi-GB checkpoint takes as long as it takes.
_TIMEOUT = httpx.Timeout(connect=10.0, read=300.0, write=300.0, pool=10.0)


def channel_path(path: str, under: str) -> str | None:
    """*path* as a plain relative POSIX path below the *under* folder, or None."""
    parts = path.split("/")
    if "\\" in path or "\x00" in path or any(part in ("", ".", "..") for part in parts):
        return None
    return path if len(parts) > 1 and parts[0] == under else None


# --- The server's end ---


@dataclass
class Receiver:
    """One dispatched run: its directory here, and what applies its events."""

    run_dir: Path
    # Blocking; raises ``RunFenced`` when the run no longer holds its build.
    handle: Callable[[dict[str, Any]], None]
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _applied: set[int] = field(default_factory=set)
    _closed: bool = False

    def apply(self, event: dict[str, Any]) -> bool:
        """Apply one event; False once the dispatch ended. A checkpoint sent again, its
        reply lost, is applied once. Blocking."""
        with self._lock:
            if self._closed:
                return False
            if event["event"] != "checkpoint":
                self.handle(event)
                return True
            sequence = int(event["sequence"])
            if sequence not in self._applied:
                self.handle(event)
                self._applied.add(sequence)
                # In the ledger now: a long run's would fill this disk.
                shutil.rmtree(self.run_dir / CHECKPOINTS_DIR / str(sequence), ignore_errors=True)
            return True

    def close(self) -> None:
        """Apply nothing more, after the event being applied: one applied once the run has
        let go of its build would take the lease again, for no run."""
        with self._lock:
            self._closed = True


_receivers: dict[str, Receiver] = {}


@asynccontextmanager
async def receiving(build_id: str, receiver: Receiver) -> AsyncGenerator[None]:
    """Take *build_id*'s events for as long as its dispatch runs."""
    _receivers[build_id] = receiver
    try:
        yield
    finally:
        _receivers.pop(build_id, None)
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(receiver.close)


def receiver_for(build_id: str) -> Receiver | None:
    return _receivers.get(build_id)


# --- The worker's end ---


def _url(url: str, **query: str) -> str:
    return f"{url}{'&' if '?' in url else '?'}{urlencode(query)}"


class ChannelRefused(Exception):
    """The server did not take a checkpoint, or could not be reached for long enough."""


class Sender:
    """Sends a running cell's events, with their files, to the server that dispatched it."""

    def __init__(self, run_dir: Path, url: str, client: Callable[..., httpx.AsyncClient]) -> None:
        self._run_dir = run_dir
        self._url = url
        self._client = client
        self._events: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        # What the cell's console says of checkpoints that were not stored.
        self.notices: list[str] = []
        self.fenced: str | None = None

    async def on_event(self, event: dict[str, Any]) -> None:
        self._events.put_nowait(event)

    def end(self) -> None:
        """No more events: :meth:`run` returns once those it has are sent."""
        self._events.put_nowait(None)

    async def run(self, stop_cell: Callable[[], Awaitable[None]]) -> None:
        """Send each event in order until :meth:`end`; stop the cell if the run is fenced."""
        async with self._client(timeout=_TIMEOUT) as client:
            while (event := await self._events.get()) is not None:
                try:
                    await self._send(client, event)
                except (ChannelRefused, OSError, ValueError, KeyError, TypeError) as exc:
                    # As a local one that cannot be stored: the cell goes on.
                    what = f"{event.get('event')} {event.get('name') or event.get('sequence')}"
                    logger.warning("%s of the running cell was not stored: %s", what, exc)
                    self.notices.append(f"strata: {what} was not stored: {exc}\n")
                if self.fenced is not None:
                    await stop_cell()
                    return

    async def _send(self, client: httpx.AsyncClient, event: dict[str, Any]) -> None:
        folder = f"{CHECKPOINTS_DIR}/{event['sequence']}"
        files = [str(spec["file"]) for spec in event.get("parts", {}).values()]
        files += [f"{folder}/{rel}" for rel in event.get("files", [])]
        for path in files:
            await self._request(client, "PUT", _url(self._url, path=path), path)
            if self.fenced is not None:
                return
        await self._request(client, "POST", self._url, None, json.dumps(event).encode())
        if files:
            await asyncio.to_thread(shutil.rmtree, self._run_dir / folder, ignore_errors=True)

    async def _request(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        path: str | None,
        content: bytes = b"",
    ) -> None:
        for delay in (*_RETRY_DELAYS_SECONDS, None):
            try:
                if path is None:
                    response = await client.request(method, url, content=content)
                else:
                    with open_tree_file(self._run_dir, path) as f:
                        response = await client.request(method, url, content=_chunks(f))
            except httpx.HTTPError as exc:
                why = f"the server could not be reached ({type(exc).__name__})"
            else:
                if response.status_code < 300:
                    return
                why = _detail(response)
                if response.status_code == FENCED_STATUS:
                    self.fenced = why
                    return
                if response.status_code < 500:
                    raise ChannelRefused(why)
            if delay is None:
                raise ChannelRefused(why)
            await asyncio.sleep(delay)


async def _chunks(f: Any) -> AsyncIterator[bytes]:
    while chunk := await asyncio.to_thread(f.read, BLOB_STREAM_CHUNK_BYTES):
        yield chunk


def _detail(response: httpx.Response) -> str:
    try:
        return str(response.json()["detail"])
    except (ValueError, KeyError, TypeError):
        return f"HTTP {response.status_code}"


async def fetch_restore(
    restore: dict[str, Any],
    run_dir: Path,
    url: str,
    client: Callable[..., httpx.AsyncClient],
) -> None:
    """Write the files *restore* (the manifest's entry) names under *run_dir*.

    Raises:
        ChannelRefused: one could not be had. The run must not start without it: the cell
            would take a run that continues for one that starts from nothing.
    """
    files = [str(spec["file"]) for spec in restore.get("parts", {}).values()]
    files += [f"{restore['folder']}/{rel}" for rel in restore.get("files", [])]
    async with client(timeout=_TIMEOUT) as http:
        for path in files:
            if channel_path(path, RESTORE_DIR) is None:
                raise ChannelRefused(f"{path!r} is not a file to restore")
            target = run_dir / PurePosixPath(path)
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                async with http.stream("GET", _url(url, path=path)) as response:
                    if response.status_code != 200:
                        await response.aread()
                        raise ChannelRefused(_detail(response))
                    with open(target, "wb") as out:
                        async for chunk in response.aiter_bytes(BLOB_STREAM_CHUNK_BYTES):
                            await asyncio.to_thread(out.write, chunk)
            except httpx.HTTPError as exc:
                raise ChannelRefused(
                    f"the server could not be reached ({type(exc).__name__})"
                ) from exc
