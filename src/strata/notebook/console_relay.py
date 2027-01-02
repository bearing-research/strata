"""Route console chunks from a running build to the notebook watching it.

The worker posts numbered chunks to a signed log URL; the dispatching executor
registers which session and cell a build belongs to, and the log route asks here.
The session's sockets live on the node that dispatched the build, so a chunk that
lands on another node goes through the shared build store, which the dispatching
node polls (multi-node only). A chunk for a build no node is running is dropped:
the bundle stays the record, and a wrong cell's console is worse than none.

A cell run by this server sends its chunks over the harness's own pipe, in order, ahead
of its checkpoints and its result: a task shows them (:func:`feed`), so a browser that
stopped reading never holds up the run.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import AsyncGenerator, Generator
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio.to_thread

if TYPE_CHECKING:
    from vestigo.build_store import BuildStore

logger = logging.getLogger(__name__)

# The end of each stream kept for a viewer who opens the notebook mid-run.
_TAIL_CHARS = 64 * 1024
# Chunks held behind a missing one. A lost chunk never arrives, so past this the
# rest waits for the final report, which sends whatever was not shown.
_MAX_PENDING_CHUNKS = 64
# Where a lost run's console skips output that never arrived.
_GAP = "\n[some output did not arrive]\n"
# How often the dispatching node looks for chunks another node received.
_SHARED_POLL_SECONDS = 0.5


@dataclass
class _Stream:
    next_seq: int = 0
    pending: dict[int, str] = field(default_factory=dict)
    tail: str = ""
    # What :func:`feed` got and has not shown yet.
    queued: list[str] = field(default_factory=list)


@dataclass
class _Run:
    notebook_id: str
    cell_id: str
    streams: dict[str, _Stream] = field(default_factory=dict)
    shower: asyncio.Task[None] | None = None
    # This instance's part of the cell's own console.
    part: Part | None = None

    def shown(self) -> dict[str, str]:
        """The last part of each stream shown so far; a stream that showed nothing is absent."""
        return {name: s.tail for name, s in list(self.streams.items()) if s.next_seq > 0}

    def received(self) -> dict[str, str]:
        """What a lost run keeps: each stream's shown tail and what waited to be shown, then
        the chunks held behind a missing one, which no final report will fill in, after a
        line saying so."""
        kept = {}
        for name, s in self.streams.items():
            text = s.tail + "".join(s.queued)
            if s.pending:
                text += _GAP + "".join(s.pending[seq] for seq in sorted(s.pending))
            if text:
                kept[name] = text[-_TAIL_CHARS:]
        return kept


@dataclass
class Part:
    """One instance's part of a cell's console, under a heading that says whose it is."""

    console: Parts
    heading: str
    # What it has printed so far, by stream.
    _printed: dict[str, list[str]] = field(default_factory=dict)
    # What it printed before its turn to be shown.
    _held: list[tuple[str, str]] = field(default_factory=list)
    _headed: set[str] = field(default_factory=set)
    # The whole of each stream, once its result has it.
    _whole: dict[str, str] = field(default_factory=dict)
    ended: bool = False

    @property
    def printed(self) -> bool:
        return bool(self._printed)

    @contextlib.contextmanager
    def printing(self) -> Generator[None]:
        """Make every run the block registers this part's."""
        token = _part.set(self)
        try:
            yield
        finally:
            _part.reset(token)

    def say(self, stream: str, text: str) -> None:
        """Take what the instance just printed, to show in its turn."""
        if not text:
            return
        if not self._printed:
            self.console.shown.append(self)
        self._printed.setdefault(stream, []).append(text)
        self._held.append((stream, text))
        self.console.show()

    def flush(self) -> None:
        for stream, text in self._held:
            if stream not in self._headed:
                heading = f"{self.heading}\n"
                begun = self.console.begun
                feed(self.console.relay_id, stream, f"\n{heading}" if stream in begun else heading)
                begun.add(stream)
                self._headed.add(stream)
            feed(self.console.relay_id, stream, text)
        self._held.clear()

    def finish(self, stream: str, text: str) -> None:
        """Take what is left of the instance's console, which is *text* in its result."""
        printed = "".join(self._printed.get(stream, []))
        if not text.startswith(printed) and text.startswith(printed[-_TAIL_CHARS:]):
            # A lost run's result starts at the end it kept (:meth:`_Run.received`).
            text = printed + text[_TAIL_CHARS:]
        self.say(stream, text[len(printed) :])
        self._whole[stream] = text

    def end(self) -> None:
        self.ended = True
        self.console.show()


class Parts:
    """The console of a cell that runs once per item or variant: each instance's part, in
    the order they began to print. Of those that print at once, one is shown as it prints
    and the others' wait for it to end, so the cell's result starts with what was shown."""

    def __init__(self, relay_id: str, headings: list[str]) -> None:
        self.relay_id = relay_id
        self.parts = [Part(self, heading) for heading in headings]
        self.shown: list[Part] = []
        # Streams that have a part already.
        self.begun: set[str] = set()
        self._turn = 0

    def show(self) -> None:
        while self._turn < len(self.shown):
            self.shown[self._turn].flush()
            if not self.shown[self._turn].ended:
                return
            self._turn += 1

    def whole(self, stream: str) -> str:
        """All of a stream, once every instance has ended."""
        printed = [(part.heading, part._whole.get(stream)) for part in self.shown]
        return "\n".join(f"{heading}\n{text}" for heading, text in printed if text)


# build_id -> the run it belongs to
_runs: dict[str, _Run] = {}

# The instance this task runs, whose part of the cell's console its runs print.
_part: ContextVar[Part | None] = ContextVar("console_part", default=None)

# (notebook_id, cell_id) -> chars of each stream already shown while running.
# The final report sends only the rest: the frontend appends, so resending all
# would duplicate, and sending none would lose a dropped chunk.
_streamed: dict[tuple[str, str], dict[str, int]] = {}


def register(build_id: str, notebook_id: str, cell_id: str) -> _Run:
    """Say where a build's console output should be delivered (*notebook_id* is the session id)."""
    unregister(build_id)
    part = _part.get()
    run = _runs[build_id] = _Run(notebook_id, cell_id, part=part)
    if part is None:
        # What a run before it showed, one stopped or lost, is no part of this one's.
        clear_streamed(notebook_id, cell_id)
    return run


def unregister(build_id: str) -> None:
    """Forget a build, and show no more of it. Safe to call for one never registered."""
    run = _runs.pop(build_id, None)
    if run is not None and run.shower is not None:
        run.shower.cancel()


def streamed(notebook_id: str, cell_id: str) -> dict[str, int] | None:
    """How much of each stream this cell showed while it ran, or None.

    None means nothing was streamed and the whole console is still to be sent.
    """
    return _streamed.get((notebook_id, cell_id))


def clear_streamed(notebook_id: str, cell_id: str) -> None:
    """Forget that a cell streamed, once its run is fully reported."""
    _streamed.pop((notebook_id, cell_id), None)


def live_console(notebook_id: str, cell_id: str) -> dict[str, str]:
    """The last part of each stream a running cell has shown, by stream name.

    Empty when the cell is not streaming. A stream that has shown nothing yet is
    absent. A tool reads it from a thread, hence the copies.
    """
    for run in list(_runs.values()):
        # A cell's own comes ahead of its instances', which are registered under it.
        if run.notebook_id == notebook_id and run.cell_id == cell_id:
            return run.shown()
    return {}


async def deliver(build_id: str, stream: str, seq: int, text: str) -> bool:
    """Broadcast one numbered console chunk to the notebook running *build_id*.

    Chunks are shown in ``seq`` order, each once: a repeat is ignored and one that
    arrives early waits for the gap, so what was shown stays a prefix of the stream.
    Returns False when this process is not running that build (a stale worker, or
    a node that did not dispatch it).
    """
    run = _runs.get(build_id)
    if run is None:
        return False
    stream = "stderr" if stream == "stderr" else "stdout"
    state = run.streams.setdefault(stream, _Stream())
    if seq < state.next_seq or seq in state.pending:
        return True
    if seq > state.next_seq:
        if len(state.pending) < _MAX_PENDING_CHUNKS:
            state.pending[seq] = text
        return True

    ready = [(seq, text)]
    state.next_seq += 1
    while state.next_seq in state.pending:
        ready.append((state.next_seq, state.pending.pop(state.next_seq)))
        state.next_seq += 1

    if run.part is not None:
        for _, chunk in ready:
            state.tail = (state.tail + chunk)[-_TAIL_CHARS:]
            run.part.say(stream, chunk)
        return True

    from strata.notebook.protocol import MessageType
    from strata.notebook.ws import (
        _broadcast_message,
        _make_message,
        next_notebook_sequence,
    )
    from strata.notebook.ws_payloads import CellConsolePayload

    delivered = _streamed.setdefault((run.notebook_id, run.cell_id), {})
    for chunk_seq, chunk in ready:
        delivered[stream] = delivered.get(stream, 0) + len(chunk)
        state.tail = (state.tail + chunk)[-_TAIL_CHARS:]
        await _broadcast_message(
            run.notebook_id,
            _make_message(
                MessageType.CELL_CONSOLE,
                next_notebook_sequence(run.notebook_id),
                CellConsolePayload(
                    cell_id=run.cell_id,
                    stream=stream,
                    text=chunk,
                    chunk_seq=chunk_seq,
                ).model_dump(mode="json"),
            ),
        )
    return True


def feed(build_id: str, stream: str, text: str) -> None:
    """Have a chunk that came in order off this machine's pipe shown, without waiting for it."""
    run = _runs.get(build_id)
    if run is None:
        return
    state = run.streams.setdefault(stream, _Stream())
    if run.part is not None:
        # Queued there, behind the instances before it.
        state.next_seq += 1
        state.tail = (state.tail + text)[-_TAIL_CHARS:]
        run.part.say(stream, text)
        return
    state.queued.append(text)
    if run.shower is None or run.shower.done():
        run.shower = asyncio.create_task(_show_queued(build_id, run))


async def _show_queued(build_id: str, run: _Run) -> None:
    while waiting := [(name, s) for name, s in run.streams.items() if s.queued]:
        for name, state in waiting:
            text = "".join(state.queued)
            state.queued.clear()
            await deliver(build_id, name, state.next_seq, text)


async def deliver_shared(build_id: str, store: BuildStore) -> None:
    """Deliver the chunks of *build_id* that other nodes left in the shared store."""
    try:
        chunks = await anyio.to_thread.run_sync(store.take_console_chunks, build_id)
    except Exception:
        # Console is advisory: a failed read costs live lines, never the cell.
        logger.warning("Could not read relayed console for build %s", build_id, exc_info=True)
        return
    for stream, seq, text in chunks:
        await deliver(build_id, stream, seq, text)


@contextlib.asynccontextmanager
async def relaying(
    build_id: str,
    notebook_id: str,
    cell_id: str,
    shared_store: BuildStore | None = None,
    poll_seconds: float = _SHARED_POLL_SECONDS,
) -> AsyncGenerator[_Run]:
    """Deliver a build's console to a cell for the duration of the block.

    Yields the run, whose :meth:`_Run.received` stays readable after the block: a run
    lost before its bundle came back has nothing else of its console.
    With *shared_store* (a multi-node deployment) also poll it for chunks that
    reached another node, and clear what is left at the end.
    """
    run = register(build_id, notebook_id, cell_id)

    async def _follow(store: BuildStore) -> None:
        while True:
            await asyncio.sleep(poll_seconds)
            await deliver_shared(build_id, store)

    follower = asyncio.create_task(_follow(shared_store)) if shared_store is not None else None
    try:
        yield run
    finally:
        if follower is not None and shared_store is not None:
            follower.cancel()
            await asyncio.gather(follower, return_exceptions=True)
            # What landed on another node since the last poll: a lost run's last lines.
            await deliver_shared(build_id, shared_store)
        unregister(build_id)
        if shared_store is not None:
            try:
                await anyio.to_thread.run_sync(shared_store.delete_console_chunks, build_id)
            except Exception:
                logger.warning(
                    "Could not clear relayed console for build %s", build_id, exc_info=True
                )


@contextlib.asynccontextmanager
async def in_parts(notebook_id: str, cell_id: str, headings: list[str]) -> AsyncGenerator[Parts]:
    """One console for a cell that runs once per heading; each run prints to its part."""
    console = Parts(uuid.uuid4().hex, headings)
    async with relaying(console.relay_id, notebook_id, cell_id):
        yield console
