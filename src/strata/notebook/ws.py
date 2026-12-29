"""WebSocket handler for real-time notebook execution updates.

Manages connections per notebook, dispatches client frames and streams server
updates (cell status, console output, execution results).
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
import uuid
import weakref
from collections.abc import Awaitable, Callable, Collection, Coroutine, Iterable, Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from functools import cache
from typing import TYPE_CHECKING, Any, Literal

import anyio.to_thread
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from strata.notebook import console_relay, prewarm, run_all
from strata.notebook.annotations import parse_annotations
from strata.notebook.authorship import resolve_author
from strata.notebook.cascade import CascadePlanner
from strata.notebook.executor import (
    BatchCellResult,
    CellExecutionResult,
    CellExecutor,
    effective_worker_name,
)
from strata.notebook.impact import ImpactAnalyzer
from strata.notebook.inspect_repl import InspectManager
from strata.notebook.models import (
    CellLanguage,
    CellStaleness,
    CellStatus,
    StalenessReason,
    WorkerBackendType,
)
from strata.notebook.presence import lock_window_seconds
from strata.notebook.protocol import MessageType
from strata.notebook.read_confirm import ReadEstimate, over_threshold
from strata.notebook.read_confirm import asks as read_confirm_asks
from strata.notebook.scopes import (
    NOTEBOOK_SCOPE_READ,
    required_scope_for_frame,
    session_visible_to_caller,
)
from strata.notebook.session import CellStateSnapshot, SessionManager
from strata.notebook.staleness_explanations import skip_none
from strata.notebook.workers import (
    WorkerPolicy,
    one_policy_read,
    read_worker_policy,
    resolve_worker_spec,
    worker_transport,
)
from strata.notebook.writer import write_cell, write_cell_tests
from strata.notebook.ws_payloads import (
    CascadeProgressPayload,
    CascadePromptPayload,
    CellConsolePayload,
    CellIterationProgressPayload,
    CellMountProgressPayload,
    CellOutputDeltaPayload,
    CellTestResultsPayload,
    CellTestStatusPayload,
    CellVariantProgressPayload,
    PresencePayload,
    ReadConfirmCell,
    ReadConfirmPromptPayload,
    cell_error_payload,
    cell_result_payload,
    cell_status_payload,
    dag_update_payload,
    error_payload,
    impact_preview_payload,
    inspect_result_payload,
    notebook_state_payload,
    profiling_summary_payload,
    session_closed_payload,
)

if TYPE_CHECKING:
    from strata.notebook.cascade import CascadePlan
    from strata.notebook.session import NotebookSession
    from strata.notebook.ws_payloads import SessionClosedReason

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1/notebooks", tags=["notebooks_ws"])

_notebook_connections: dict[str, list[WebSocket]] = {}


@dataclass
class _PendingReads:
    """A ``read_confirm_prompt``: what it asked about, and the request to send again on Run."""

    prompt_id: str
    reads: list[ReadEstimate]
    replay: Callable[[], Awaitable[None]]


@dataclass
class NotebookExecutionState:
    """Per-notebook WebSocket execution bookkeeping.

    ``requested_cell`` is reserved before execution starts and ``running_cell`` once
    it runs; ``control_lock`` serializes start / stop / requeue transitions.
    """

    sequence: int = 0
    running_cell: str | None = None
    requested_cell: str | None = None
    # Every cell a Run All was asked for: a batch cannot say which of them is running, so
    # a stop on any of them stops the run.
    run_all_cells: frozenset[str] = frozenset()
    cascade_plan: CascadePlan | None = None
    # Each person's read_confirm_prompt waiting for its answer. Not cleared with the
    # execution: a run that ends meanwhile does not answer it.
    read_confirms: dict[str, _PendingReads] = field(default_factory=dict)
    # WS runs resolve to None; REST/MCP exclusive runs to a CellExecutionResult.
    execution_task: asyncio.Task[Any] | None = None
    # A run whose caller may leave it going, so the last browser leaving does not stop it.
    unwatched_task: asyncio.Task[Any] | None = None
    control_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # The widget whose update holds the notebook: a newer value for it waits in
    # ``widget_pending`` and is applied when the update (and its live cascade) ends.
    widget_cell: str | None = None
    # Who moved it: the update runs as them, so nobody else's value may join it.
    widget_author: str | None = None
    widget_pending: dict[str, Any] = field(default_factory=dict)
    # Batch cells started and not yet reported: a cell's result comes once its outputs are
    # final, so the next one may have started meanwhile.
    in_flight: list[str] = field(default_factory=list)

    def executing(self) -> set[str]:
        """The cells a staleness recompute leaves running."""
        return {cell for cell in (self.running_cell, *self.in_flight) if cell is not None}

    def next_sequence(self) -> int:
        """Increment and return the outbound message sequence number."""
        self.sequence += 1
        return self.sequence

    def active_task(self) -> asyncio.Task[Any] | None:
        """Return the live execution task, clearing fields if it's already done."""
        task = self.execution_task
        if task is not None and task.done():
            self.execution_task = None
            self.requested_cell = None
            self.running_cell = None
            self.widget_cell = None
            self.widget_pending = {}
            return None
        return task

    def reset_execution(self) -> None:
        """Clear all fields tracking the in-flight execution and cascade."""
        self.execution_task = None
        self.unwatched_task = None
        self.requested_cell = None
        self.running_cell = None
        self.cascade_plan = None
        self.widget_cell = None
        self.widget_pending = {}


_notebook_execution_state: dict[str, NotebookExecutionState] = {}


def runs_in_flight() -> bool:
    """Whether any notebook has a run in flight, reserved or started."""
    return any(notebook_has_active_execution(nid) for nid in list(_notebook_execution_state))


async def cells_under_run(notebook_id: str) -> tuple[set[str], set[str]]:
    """The notebook's running cells (:meth:`NotebookExecutionState.executing`), and the
    cells an edit must refuse: the running cell and the requested.

    What ``cell_source_update`` checks, for the edits that arrive another way (REST, MCP).
    """
    state = _notebook_execution_state.get(notebook_id)
    if state is None:
        return set(), set()
    async with state.control_lock:
        running, requested = state.running_cell, state.requested_cell
        executing = state.executing()
    return executing, {cell for cell in (running, requested) if cell is not None}


_notebook_inspect_managers: dict[str, InspectManager] = {}

# Deferred teardowns after the last WS disconnects, so a refresh or VPN blip
# doesn't cancel a long-running cell. A reconnect cancels the pending task.
_notebook_grace_tasks: dict[str, asyncio.Task[None]] = {}
_GRACE_CANCEL_SECONDS = 60.0

# Outbound frames and read frames recheck an API key at most this often: each check is a
# key-store query, and a revoked key keeps receiving for at most this long.
_API_KEY_RECHECK_SECONDS = 5.0
_api_key_checked_at: weakref.WeakKeyDictionary[WebSocket, float] = weakref.WeakKeyDictionary()


def _get_session_manager() -> SessionManager:
    """Get the session manager from routes module."""
    from strata.notebook.routes import get_session_manager

    return get_session_manager()


# --- Message envelope ---


def _utc_timestamp() -> str:
    """Return an ISO-8601 ``...Z`` timestamp for the current UTC moment."""
    return datetime.now(tz=UTC).isoformat().replace("+00:00", "Z")


def _make_message(
    msg_type: MessageType | str,
    seq: int,
    payload: Any,
    *,
    ts: str | None = None,
) -> dict[str, Any]:
    """Build a ``{type, seq, ts, payload}`` protocol message envelope.

    ``ts`` defaults to now; pass one to make several messages share a timestamp.
    """
    return {
        "type": msg_type,
        "seq": seq,
        "ts": ts if ts is not None else _utc_timestamp(),
        "payload": payload,
    }


# --- Message Serialization ---


def _serialize_datetime(obj: Any) -> str:
    """Serialize datetime to ISO 8601 string."""
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj)} is not JSON serializable")


def _json_encode(obj: Any) -> str:
    """Encode object to JSON, handling datetime and Path objects."""
    return json.dumps(
        obj,
        default=_serialize_datetime,
        ensure_ascii=False,
    )


def _json_decode(text: str) -> Any:
    """Decode JSON from string."""
    return json.loads(text)


def _ensure_execution_state(notebook_id: str) -> NotebookExecutionState:
    """Get or create per-notebook execution bookkeeping."""
    return _notebook_execution_state.setdefault(notebook_id, NotebookExecutionState())


def forget_notebook_execution_state(notebook_id: str) -> None:
    """Drop a closed session's bookkeeping, including its sequence counter.

    The counter outlives a disconnect on purpose; this is the one place it may go,
    since the session id is never reused. Connections are left alone: an open socket
    has to reach its own cleanup, which closes the inspect sessions behind it.
    """
    _notebook_execution_state.pop(notebook_id, None)
    _stop_input_rechecks(notebook_id)


def end_session_clients(notebook_id: str, reason: SessionClosedReason) -> asyncio.Task | None:
    """Send ``session_closed`` to a closing session's sockets, then close them.

    Builds the frame now, so it takes the sequence before the session's state is
    forgotten. ``None`` when nobody is connected or there is no loop to send on.
    """
    sockets = list(_notebook_connections.get(notebook_id, ()))
    if not sockets:
        return None
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return None
    text = _json_encode(
        _make_message(
            MessageType.SESSION_CLOSED,
            next_notebook_sequence(notebook_id),
            session_closed_payload(reason),
        )
    )

    async def _send_and_close() -> None:
        for websocket in sockets:
            try:
                await websocket.send_text(text)
                await websocket.close(code=1000, reason="Session closed")
            except Exception as exc:
                # A socket already gone has nothing left to tell.
                logger.debug("Could not tell a client its session closed: %s", exc)

    return loop.create_task(_send_and_close())


async def announce_shutdown() -> None:
    """Tell every connected client that its session ends with the server.

    Sessions live in memory, so a restart loses them all and a reconnect is refused.
    """
    notices = [
        end_session_clients(notebook_id, "shutdown") for notebook_id in _notebook_connections
    ]
    await asyncio.gather(*(n for n in notices if n is not None), return_exceptions=True)


def next_notebook_sequence(notebook_id: str) -> int:
    """Increment and return the next outbound sequence for a notebook."""
    return _ensure_execution_state(notebook_id).next_sequence()


def notebook_has_active_execution(notebook_id: str) -> bool:
    """Return whether a notebook currently has an active execution task."""
    execution_state = _notebook_execution_state.get(notebook_id)
    if execution_state is None:
        return False
    return (
        execution_state.active_task() is not None
        or execution_state.running_cell is not None
        or execution_state.requested_cell is not None
    )


async def cancel_notebook_execution(notebook_id: str) -> list[str]:
    """Cancel whatever a notebook is running; return the cells that were.

    For a quiesce whose timeout ran out: the hold cannot start while a cell is still
    writing.
    """
    execution_state = _notebook_execution_state.get(notebook_id)
    if execution_state is None:
        return []
    async with execution_state.control_lock:
        task = execution_state.active_task()
        cells = {c for c in (execution_state.running_cell, execution_state.requested_cell) if c}
        if task is not None:
            task.cancel()
    if task is not None:
        await asyncio.gather(task, return_exceptions=True)
    return sorted(cells)


async def broadcast_notebook_message(notebook_id: str, message: dict[str, Any]) -> None:
    """Public wrapper for broadcasting notebook protocol messages."""
    await _broadcast_message(notebook_id, message)


async def _send_message(websocket: WebSocket, message: dict[str, Any]) -> None:
    """Send one protocol message to a single WebSocket client."""
    await websocket.send_text(_json_encode(message))


async def _send_error_message(
    websocket: WebSocket,
    seq: int,
    error: str,
) -> None:
    """Send a protocol error to one WebSocket client."""
    await websocket.send_text(
        _json_encode(_make_message(MessageType.ERROR, seq, error_payload(error)))
    )


async def _send_busy_refusal(
    websocket: WebSocket,
    seq: int,
    busy_cell: str | None,
    refused_cell: str | None,
    widget_values: dict[str, Any] | None = None,
) -> None:
    """Refuse a run because another one holds the notebook.

    Names the refused cell so a client already showing it as running can roll it back,
    and for a refused widget update the values it keeps, to put its controls back.
    """
    await websocket.send_text(
        _json_encode(
            _make_message(
                MessageType.ERROR,
                seq,
                error_payload(
                    str(NotebookBusyError(busy_cell)),
                    code="notebook_busy",
                    cell_id=refused_cell,
                    widget_values=widget_values,
                ),
            )
        )
    )


async def _set_cell_idle(
    session: NotebookSession,
    notebook_id: str,
    seq: int,
    cell_id: str,
) -> None:
    """Mark a cell idle in backend state and broadcast the update."""
    cell = session.notebook_state.get_cell(cell_id)
    if cell is not None:
        cell.status = CellStatus.IDLE

    await _broadcast_message(
        notebook_id,
        _make_message(MessageType.CELL_STATUS, seq, cell_status_payload(cell_id, "idle")),
    )


async def _broadcast_downstream_stale(notebook_id: str, affected_cell_ids: list[str]) -> None:
    """Broadcast STALE status for the cells ``mark_cell_error`` flipped from READY.

    Each frame takes its own sequence: a client deduping on ``seq``, as the protocol
    reference says to, would drop all but the first of a shared one.
    """
    for cell_id in affected_cell_ids:
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_STATUS,
                next_notebook_sequence(notebook_id),
                cell_status_payload(cell_id, CellStatus.STALE),
            ),
        )


async def _broadcast_staleness_updates(
    session: NotebookSession,
    notebook_id: str,
    staleness_map: dict[str, CellStaleness],
) -> None:
    """Broadcast backend staleness state to all notebook clients.

    Each cell's frame takes its own sequence, since a client deduping on ``seq``
    would otherwise drop all but the first. Status only: the failure details belong
    to whoever saw the cell fail, which holds the result. A verdict its cell no longer
    has is not sent: a run began since the walk, and tells its own.
    """
    for cell_id, staleness in staleness_map.items():
        cell = session.notebook_state.get_cell(cell_id)
        if cell is None or cell.status != staleness.status:
            continue
        causality = session.causality_map.get(cell_id)
        payload = cell_status_payload(
            cell_id,
            staleness.status,
            staleness_reasons=(
                [reason.value for reason in staleness.reasons] if staleness.reasons else []
            ),
            causality=asdict(causality, dict_factory=skip_none) if causality else None,
            changed_reads=staleness.changed_reads or None,
        )
        await _broadcast_message(
            notebook_id,
            _make_message(MessageType.CELL_STATUS, next_notebook_sequence(notebook_id), payload),
        )


async def broadcast_mount_progress(notebook_id: str, progress: dict[str, Any]) -> None:
    """Send one ``cell_mount_progress`` frame to every client of *notebook_id*."""
    payload = CellMountProgressPayload(**progress).model_dump(mode="json")
    seq = next_notebook_sequence(notebook_id)
    await _broadcast_message(
        notebook_id, _make_message(MessageType.CELL_MOUNT_PROGRESS, seq, payload)
    )


async def refresh_staleness(session: NotebookSession) -> None:
    """Recompute *session*'s staleness and broadcast the cells that changed.

    For a background job that finished (``NotebookSession._hash_mount``). Not while a run
    is active, which recomputes when it ends; one that starts during the walk is left
    running.
    """
    if notebook_has_active_execution(session.id):
        return
    previous = session.capture_cell_state_snapshot()
    # Starts no job: one still unhashed after its own retries is a file still changing.
    staleness_map = await session.compute_staleness_async(RunningNow(session.id), hash_mounts=False)
    await _broadcast_changed_staleness(session, session.id, previous, staleness_map)


# How often a notebook with a page open reads its cells' declared inputs again (mounts,
# ``@fetch``, ``@table``, ``@dataset``): data lands under a mount with nothing edited.
_INPUT_RECHECK_SECONDS = 60.0
# A page that connects within this long of the last check starts none: a reconnect
# loop, or many viewers loading at once, would each start a walk.
_CONNECT_CHECK_SPACING_SECONDS = 10.0
# The periodic task, one per notebook with a page connected, until the last one leaves.
_input_rechecks: dict[str, asyncio.Task[None]] = {}
# The check in flight per notebook, and when the last one started (monotonic).
_input_checks: dict[str, asyncio.Task[None]] = {}
_input_checked_at: dict[str, float] = {}


async def recheck_inputs(session: NotebookSession, *, hash_mounts: bool) -> None:
    """Read *session*'s declared inputs again and broadcast the cells whose staleness
    changed; with *hash_mounts*, a large mount starts its background hash.

    Not under a run, which recomputes when it ends, nor under an environment change,
    whose end recomputes too. A run that starts during the walk is its own to announce.
    """
    if (
        session.closed
        or notebook_has_active_execution(session.id)
        or session.has_active_environment_mutation()
    ):
        return
    previous = session.capture_cell_state_snapshot()
    marks = session.running_marks()
    staleness_map = await session.compute_staleness_async(
        RunningNow(session.id), hash_mounts=hash_mounts
    )
    if session.closed:
        return
    for cell_id, count in session.running_marks().items():
        if marks.get(cell_id) != count:
            # Its run began during the walk, so the verdict may predate it; the run
            # broadcasts its own status and recomputes when it ends.
            staleness_map.pop(cell_id, None)
    await _broadcast_changed_staleness(session, session.id, previous, staleness_map)


class RunningNow(Collection[str]):
    """The notebook's running cells when asked, not when made: a walk off the loop asks
    as it writes its verdicts, so a run that began meanwhile keeps its status."""

    def __init__(self, notebook_id: str) -> None:
        self._notebook_id = notebook_id

    def _now(self) -> set[str]:
        state = _notebook_execution_state.get(self._notebook_id)
        return state.executing() if state is not None else set()

    def __contains__(self, cell_id: object) -> bool:
        return cell_id in self._now()

    def __iter__(self) -> Iterator[str]:
        return iter(self._now())

    def __len__(self) -> int:
        return len(self._now())


async def _checked_inputs(session: NotebookSession, *, hash_mounts: bool) -> None:
    try:
        await recheck_inputs(session, hash_mounts=hash_mounts)
    except Exception:
        logger.exception("Could not check the inputs of notebook %s again", session.id)


def _check_inputs(session: NotebookSession, *, hash_mounts: bool) -> asyncio.Task[None] | None:
    """Start a check of *session*'s inputs, unless one is in flight."""
    running = _input_checks.get(session.id)
    if running is not None and not running.done():
        return None
    _input_checked_at[session.id] = time.monotonic()
    task = asyncio.create_task(_checked_inputs(session, hash_mounts=hash_mounts))
    _input_checks[session.id] = task
    return task


async def _recheck_inputs_while_open(session: NotebookSession) -> None:
    while True:
        await asyncio.sleep(_INPUT_RECHECK_SECONDS)
        # A mount still unhashed after its own hash is a file still being written:
        # hashed again each minute, it would be read whole each minute.
        task = _check_inputs(session, hash_mounts=False)
        if task is not None:
            await task


def _start_input_rechecks(session: NotebookSession) -> None:
    """Check the inputs for the page that just connected (a reload, or the morning
    after), and every ``_INPUT_RECHECK_SECONDS`` while any page stays."""
    last = _input_checked_at.get(session.id)
    if last is None or time.monotonic() - last >= _CONNECT_CHECK_SPACING_SECONDS:
        _check_inputs(session, hash_mounts=True)
    running = _input_rechecks.get(session.id)
    if running is None or running.done():
        _input_rechecks[session.id] = asyncio.create_task(_recheck_inputs_while_open(session))


def _stop_input_rechecks(notebook_id: str) -> None:
    """Stop the notebook's checks: its last page left, or its session closed."""
    _input_checked_at.pop(notebook_id, None)
    for tasks in (_input_rechecks, _input_checks):
        task = tasks.pop(notebook_id, None)
        if task is not None and not task.done() and not task.get_loop().is_closed():
            task.cancel()


async def _refresh_and_broadcast_changed_staleness(
    session: NotebookSession,
    notebook_id: str,
    previous_snapshot: dict[str, CellStateSnapshot],
    *,
    preserve_ready_cell_id: str | None = None,
    mark_error_cell_id: str | None = None,
    running: Collection[str] = (),
) -> dict[str, CellStaleness]:
    """Recompute notebook staleness and broadcast only changed cells.

    *running* stay running and are left out (``compute_staleness``'s ``executing``).

    *mark_error_cell_id* is the failure counterpart of *preserve_ready_cell_id*:
    after the recompute, that cell is error and its readers stop claiming ready.
    Recomputing first matters because a failed attempt may have re-run upstreams.
    """
    # Deliberately on-loop: this runs between a cell's result and its frames,
    # and an await here would let other frames interleave out of order. The changed
    # reads' stats may hang on a network mount, so a task checks them after.
    staleness_map = session.compute_staleness(running, check_reads=False)
    if preserve_ready_cell_id is not None:
        # Ready even if the walk says idle (an uncached leaf still ran), unless
        # an upstream changed during the run: then it read the old value.
        ran = session.notebook_state.get_cell(preserve_ready_cell_id)
        if ran is not None and any(
            staleness_map[upstream_id].status != CellStatus.READY
            for upstream_id in ran.upstream_ids
            if upstream_id in staleness_map
        ):
            ran.status = CellStatus.STALE
            ran.staleness = CellStaleness(
                status=CellStatus.STALE, reasons=[StalenessReason.UPSTREAM]
            )
            staleness_map[preserve_ready_cell_id] = ran.staleness
        elif ran is not None and staleness_map[preserve_ready_cell_id].status == CellStatus.STALE:
            # Its own key moved during the run (a Run All cell edited while it waited
            # runs the source the batch froze): the walk's verdict stands.
            pass
        else:
            session.mark_executed_ready(preserve_ready_cell_id)
            staleness_map[preserve_ready_cell_id] = (
                ran.staleness
                if ran is not None and ran.staleness is not None
                else CellStaleness(status=CellStatus.READY, reasons=[])
            )
    if mark_error_cell_id is not None:
        for stale_id in session.mark_cell_error(mark_error_cell_id):
            staleness_map[stale_id] = CellStaleness(status=CellStatus.STALE, reasons=[])
        staleness_map[mark_error_cell_id] = CellStaleness(status=CellStatus.ERROR, reasons=[])
    await _broadcast_changed_staleness(session, notebook_id, previous_snapshot, staleness_map)
    task = asyncio.create_task(refresh_changed_reads(session, notebook_id))
    _changed_reads_tasks.add(task)
    task.add_done_callback(_changed_reads_tasks.discard)
    return staleness_map


# Held so a refresh is not collected while it runs.
_changed_reads_tasks: set[asyncio.Task[None]] = set()


async def refresh_changed_reads(session: NotebookSession, notebook_id: str) -> None:
    """Check the ready cells' undeclared reads off the loop; broadcast the cells whose
    changed reads changed."""
    told = await anyio.to_thread.run_sync(session.refresh_changed_reads)
    cells = [session.notebook_state.get_cell(cell_id) for cell_id in told]
    changed = {cell.id: cell.staleness for cell in cells if cell and cell.staleness}
    if changed:
        await _broadcast_staleness_updates(session, notebook_id, changed)


async def _broadcast_changed_staleness(
    session: NotebookSession,
    notebook_id: str,
    previous_snapshot: dict[str, CellStateSnapshot],
    staleness_map: dict[str, CellStaleness],
) -> None:
    changed: dict[str, CellStaleness] = {}

    for cell in session.notebook_state.cells:
        staleness = staleness_map.get(cell.id)
        if staleness is None:
            continue

        causality = session.causality_map.get(cell.id)
        current = CellStateSnapshot(
            status=staleness.status.value,
            reasons=tuple(reason.value for reason in staleness.reasons),
            causality=asdict(causality, dict_factory=skip_none) if causality else None,
            changed_reads=tuple(staleness.changed_reads),
        )
        if previous_snapshot.get(cell.id) != current:
            changed[cell.id] = staleness

    if changed:
        await _broadcast_staleness_updates(session, notebook_id, changed)


async def _run_execution_task(
    execution_state: NotebookExecutionState,
    requested_cell: str,
    notebook_id: str,
    operation: Any,
) -> None:
    """Run one notebook execution in the background and clean up state."""
    try:
        await operation
    except asyncio.CancelledError:
        logger.info(
            "Notebook execution cancelled for notebook %s requested_cell=%s",
            notebook_id,
            requested_cell,
        )
        raise
    except Exception:
        logger.exception(
            "Unhandled notebook execution error for notebook %s requested_cell=%s",
            notebook_id,
            requested_cell,
        )
    finally:
        if execution_state.execution_task is asyncio.current_task():
            execution_state.reset_execution()


async def _schedule_execution(
    websocket: WebSocket,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    requested_cell: str,
    operation_factory: Any,
) -> bool:
    """Schedule notebook execution so the WebSocket can keep receiving messages.

    Draws a sequence only when it sends the busy refusal; an unused number would be
    a gap that tells the client to resync.
    """
    busy_cell: str | None = None
    operation: Any | None = None

    async with execution_state.control_lock:
        task = execution_state.active_task()
        active_request = execution_state.running_cell or execution_state.requested_cell
        if task is not None:
            busy_cell = execution_state.running_cell or execution_state.requested_cell
        elif active_request not in {None, requested_cell}:
            busy_cell = active_request
        else:
            execution_state.requested_cell = requested_cell
            try:
                operation = operation_factory()
                execution_state.execution_task = asyncio.create_task(
                    _run_execution_task(
                        execution_state,
                        requested_cell,
                        notebook_id,
                        operation,
                    ),
                    name=f"notebook-exec-{notebook_id}-{requested_cell}",
                )
            except Exception:
                execution_state.requested_cell = None
                raise

    if busy_cell is not None:
        await _send_busy_refusal(
            websocket, next_notebook_sequence(notebook_id), busy_cell, requested_cell
        )
        return False

    return True


async def _reserve_execution_request(
    execution_state: NotebookExecutionState,
    requested_cell: str,
) -> str | None:
    """Reserve execution for a cell before validation/scheduling."""
    async with execution_state.control_lock:
        task = execution_state.active_task()
        busy_cell = execution_state.running_cell or execution_state.requested_cell
        if task is not None or busy_cell is not None:
            return busy_cell
        execution_state.requested_cell = requested_cell
        return None


async def _release_execution_request(
    execution_state: NotebookExecutionState,
    requested_cell: str,
) -> None:
    """Release a pre-scheduling execution reservation when execution did not start."""
    async with execution_state.control_lock:
        task = execution_state.active_task()
        if task is None and execution_state.requested_cell == requested_cell:
            execution_state.requested_cell = None


async def _tear_down_notebook_state(
    notebook_id: str, departed_task: asyncio.Task[Any] | None
) -> None:
    """Cancel *departed_task* if still running and drop inspect/exec state. Idempotent.

    *departed_task* is the run that was active when the last socket left; a run
    another surface (REST, CLI, MCP) started since is left alone, and so is one that
    goes on without its caller (``unwatched_task``), or any with
    ``notebook_runs_outlive_browser`` set.
    """
    from strata.serving import server_config

    execution_state = _notebook_execution_state.get(notebook_id)
    if execution_state is not None:
        task = execution_state.active_task()
        if (task is not None and task is execution_state.unwatched_task) or getattr(
            server_config(), "notebook_runs_outlive_browser", False
        ):
            departed_task = None
        if task is not None and task is departed_task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if task is None or task is departed_task:
            # Keep the object: its outbound sequence belongs to the still-open
            # session, and restarting at 1 reads as already-seen frames to a client.
            execution_state.reset_execution()

    inspect_manager = _notebook_inspect_managers.pop(notebook_id, None)
    if inspect_manager is not None:
        try:
            await inspect_manager.close_all()
        except Exception:
            logger.exception(
                "Failed to close inspect sessions during cleanup for notebook %s",
                notebook_id,
            )


async def _grace_cancel_then_tear_down(
    notebook_id: str, grace_seconds: float, departed_task: asyncio.Task[Any] | None
) -> None:
    """Wait the grace window, then drop notebook state if nobody reconnected.

    A reconnect during the window cancels this task; otherwise *departed_task* (the
    run active at the last disconnect) is cancelled and execution and inspect state
    are dropped.
    """
    try:
        await asyncio.sleep(grace_seconds)
    except asyncio.CancelledError:
        # A client reconnected during the grace window.
        raise
    if _notebook_connections.get(notebook_id):
        # A reconnect whose cancel lost the race; connections are the truth.
        return
    try:
        await _tear_down_notebook_state(notebook_id, departed_task)
    finally:
        _notebook_grace_tasks.pop(notebook_id, None)


async def _cleanup_notebook_websocket(
    notebook_id: str,
    websocket: WebSocket,
) -> None:
    """Remove a WebSocket and schedule notebook teardown if it was the last one."""
    connections = _notebook_connections.get(notebook_id)
    if connections is None:
        return

    try:
        connections.remove(websocket)
    except ValueError:
        # Already removed by a concurrent cleanup path.
        pass

    session = _get_session_manager().get_session(notebook_id)
    if session is not None and session.presence.leave(websocket):
        await broadcast_presence(notebook_id, session)

    if connections:
        return

    del _notebook_connections[notebook_id]
    _stop_input_rechecks(notebook_id)

    execution_state = _notebook_execution_state.get(notebook_id)
    departed_task = execution_state.active_task() if execution_state is not None else None

    existing = _notebook_grace_tasks.pop(notebook_id, None)
    if existing is not None and not existing.done():
        existing.cancel()

    if _GRACE_CANCEL_SECONDS <= 0:
        # Tests zero the window; shutdown paths would leak if deferred.
        await _tear_down_notebook_state(notebook_id, departed_task)
        return

    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop (e.g. at shutdown): tear down inline.
        await _tear_down_notebook_state(notebook_id, departed_task)
        return
    _notebook_grace_tasks[notebook_id] = loop.create_task(
        _grace_cancel_then_tear_down(notebook_id, _GRACE_CANCEL_SECONDS, departed_task)
    )


def _cancel_pending_grace_teardown(notebook_id: str) -> None:
    """Abort a pending teardown for *notebook_id* when a client reconnects in grace."""
    task = _notebook_grace_tasks.pop(notebook_id, None)
    if task is not None and not task.done():
        task.cancel()


# --- WebSocket Handler ---


# A ``?role=viewer`` (app mode) connection may only drive widgets and request
# state; every other C->S frame is rejected.
_VIEWER_ALLOWED_FRAMES = frozenset(
    {
        MessageType.WIDGET_UPDATE,
        MessageType.NOTEBOOK_SYNC,
    }
)


def _configured_auth_mode() -> str:
    """The server's configured auth mode, or ``"none"`` with no ``ServerState``.

    A process without server state is not a running server and has nothing to
    enforce, as ``routes._get_notebook_storage_root`` also assumes.
    """
    from strata.server import get_state

    try:
        return get_state().config.auth_mode
    except RuntimeError:
        return "none"


def _frame_scope_error(msg_type: str) -> str | None:
    """Return an error message when the caller lacks the frame's scope.

    ``None`` means allowed, including every no-auth deployment.
    """
    from strata.auth.principal import get_principal

    if _configured_auth_mode() not in ("trusted_proxy", "api_key"):
        return None
    required = required_scope_for_frame(msg_type)
    principal = get_principal()
    if principal is not None and principal.has_scope(required):
        return None
    return f"'{msg_type}' requires the {required} scope"


async def _api_key_no_longer_valid(websocket: WebSocket, *, max_age: float = 0.0) -> bool:
    """Whether the socket's API key has been revoked or has expired since the upgrade.

    The upgrade verifies the key once; without this an open socket outlives its revocation.
    A key verified within ``max_age`` seconds is not looked up again.
    """
    from strata.auth.principal import AuthError, parse_api_key_principal
    from strata.server import get_state

    if _configured_auth_mode() != "api_key":
        return False
    now = time.monotonic()
    checked_at = _api_key_checked_at.get(websocket)
    if checked_at is not None and now - checked_at < max_age:
        return False
    try:
        # The key lookup is a store query.
        await anyio.to_thread.run_sync(
            parse_api_key_principal, dict(websocket.headers), get_state().config
        )
    except AuthError:
        return True
    _api_key_checked_at[websocket] = now
    return False


async def _authenticate_websocket(websocket: WebSocket) -> bool:
    """Authenticate a WS upgrade; False means the socket is already closed.

    No HTTP middleware runs for a WebSocket upgrade (``BaseHTTPMiddleware`` passes
    non-http scopes through), so this establishes the principal itself; otherwise
    anything that could open a socket could run code in service mode. Handles both
    ``trusted_proxy`` and ``api_key``, like the HTTP middleware. With
    ``auth_mode="none"`` there is no principal and the socket stays open.
    """
    from strata.auth.principal import (
        AuthError,
        parse_api_key_principal,
        parse_principal,
        set_principal,
        verify_proxy_token,
    )
    from strata.server import get_state

    mode = _configured_auth_mode()
    if mode not in ("trusted_proxy", "api_key"):
        return True
    config = get_state().config

    headers = dict(websocket.headers)
    if mode == "trusted_proxy":
        header_name = config.proxy_token_header
        token = headers.get(header_name) or headers.get(header_name.lower())
        if not verify_proxy_token(token, config.proxy_token):
            logger.warning("ws_auth_failed reason=invalid_proxy_token")
            await websocket.close(code=1008, reason="Unauthorized")
            return False

    try:
        if mode == "api_key":
            # The key lookup is a store query; the principal is set here, in this context.
            set_principal(await anyio.to_thread.run_sync(parse_api_key_principal, headers, config))
        else:
            set_principal(parse_principal(headers, config))
    except AuthError:
        logger.warning("ws_auth_failed reason=missing_principal")
        await websocket.close(code=1008, reason="Unauthorized")
        return False
    return True


def _ws_origin_allowed(websocket: WebSocket) -> bool:
    """Same rule as the HTTP origin guard; browsers apply no CORS to WebSockets.

    Non-browser clients (the TUI, the SDK) send no ``Origin`` and pass.
    """
    from strata.server import _origin_is_allowed

    origin = websocket.headers.get("origin")
    return origin is None or _origin_is_allowed(websocket, origin)


def _is_user_activity(msg_type: str) -> bool:
    """An edit, a run or a focus keeps a session open; reads and syncs do not.

    A tab left open can sync or poll forever, so those would never let it go idle.
    """
    return (
        msg_type == MessageType.CELL_FOCUS
        or required_scope_for_frame(msg_type) != NOTEBOOK_SCOPE_READ
    )


@router.websocket("/ws/{notebook_id}")
async def notebook_websocket(websocket: WebSocket, notebook_id: str):
    """WebSocket endpoint for real-time notebook updates.

    Frame types are the ``MessageType`` enum in ``protocol.py``;
    ``docs/reference/notebook-protocol.md`` is the client reference.
    """
    # Otherwise any page the user visits can open this socket and run cells.
    if not _ws_origin_allowed(websocket):
        await websocket.close(code=1008, reason="Origin not allowed")
        return

    # No HTTP middleware runs for a WS upgrade. First, so an unauthenticated
    # caller can't learn whether a notebook_id exists.
    if not await _authenticate_websocket(websocket):
        return

    session_manager = _get_session_manager()
    session = session_manager.get_session(notebook_id)
    # Another tenant's session looks missing, as over REST and MCP.
    if not session or not session_visible_to_caller(session):
        await websocket.close(code=1008, reason="Notebook not found")
        return

    # Before the accept await: a grace task expiring during it would see no
    # connections (not registered yet) and cancel the running cell.
    _cancel_pending_grace_teardown(notebook_id)

    await websocket.accept()

    # Enforced per frame in the dispatch loop below.
    read_only = websocket.query_params.get("role") == "viewer"

    if notebook_id not in _notebook_connections:
        _notebook_connections[notebook_id] = []
    _notebook_connections[notebook_id].append(websocket)
    session.presence.join(websocket, resolve_author())
    await broadcast_presence(notebook_id, session)
    _start_input_rechecks(session)

    execution_state = _ensure_execution_state(notebook_id)

    try:
        while True:
            data = await websocket.receive_text()
            msg = _json_decode(data)

            msg_type = msg.get("type")
            payload = msg.get("payload", {})

            handler = _C2S_HANDLERS.get(msg_type) if isinstance(msg_type, str) else None
            if handler is not None and _is_user_activity(msg_type):
                session.touch()
            if handler is None:
                await websocket.send_text(
                    _json_encode(
                        _make_message(
                            MessageType.ERROR,
                            execution_state.next_sequence(),
                            error_payload(f"Unknown message type: {msg_type}"),
                        )
                    )
                )
                continue
            # A frame that changes or runs something rechecks the key every time, so a
            # revoked key stops writing at once; read frames recheck on the outbound cadence.
            is_write = required_scope_for_frame(msg_type) != NOTEBOOK_SCOPE_READ
            if await _api_key_no_longer_valid(
                websocket, max_age=0.0 if is_write else _API_KEY_RECHECK_SECONDS
            ):
                logger.warning("ws_auth_failed reason=api_key_no_longer_valid")
                await _cleanup_notebook_websocket(notebook_id, websocket)
                await websocket.close(code=1008, reason="Unauthorized")
                return
            # Under trusted-proxy auth each frame needs its notebook scope.
            scope_error = _frame_scope_error(msg_type)
            if scope_error is not None:
                await websocket.send_text(
                    _json_encode(
                        _make_message(
                            MessageType.ERROR,
                            execution_state.next_sequence(),
                            error_payload(scope_error, code="insufficient_scope"),
                        )
                    )
                )
                continue
            if read_only and msg_type not in _VIEWER_ALLOWED_FRAMES:
                await websocket.send_text(
                    _json_encode(
                        _make_message(
                            MessageType.ERROR,
                            execution_state.next_sequence(),
                            error_payload(
                                f"'{msg_type}' is not allowed in read-only app view",
                                code="read_only",
                            ),
                        )
                    )
                )
                continue
            dispatch_ctx = {
                "websocket": websocket,
                "session": session,
                "payload": payload,
                "execution_state": execution_state,
                "notebook_id": notebook_id,
            }
            await handler(**{name: dispatch_ctx[name] for name in _handler_args(handler)})

    except WebSocketDisconnect:
        await _cleanup_notebook_websocket(notebook_id, websocket)
    except Exception as e:
        logger.exception("WebSocket error: %s", e)
        await _cleanup_notebook_websocket(notebook_id, websocket)
        try:
            await websocket.close(code=1011, reason="Internal error")
        except Exception:
            pass


# --- Message Handlers ---


async def reads_to_confirm(
    session: NotebookSession, cell_ids: Iterable[str], *, force: bool = False
) -> list[ReadEstimate]:
    """The cells about to run that read past a threshold with no yes kept for them.

    Empty with no threshold set. A ready cell is left out unless *force*, since its run
    is a cache hit, but not once its stored result was collected. A cell that cannot be
    weighed runs unasked, and its reads index entry says so.
    """
    executor = CellExecutor(session)
    config = executor._lake_config()
    if not read_confirm_asks(config):
        return []
    asking: list[ReadEstimate] = []
    for cell_id in dict.fromkeys(cell_ids):
        cell = session.notebook_state.get_cell(cell_id)
        if cell is None:
            continue
        if (
            not force
            and cell.status == CellStatus.READY
            and not await anyio.to_thread.run_sync(session.stored_result_gone, cell)
        ):
            continue
        try:
            read = await executor.estimate_reads(cell_id, cell.source)
        except Exception:
            logger.warning("Could not weigh the reads of cell %s", cell_id, exc_info=True)
            continue
        if over_threshold(read, config) and not session.reads_approved(
            cell_id, read.machine, read.fingerprint
        ):
            asking.append(read)
    return asking


def run_cells(
    session: NotebookSession, cell_id: str, mode: Literal["normal", "force", "rerun"]
) -> list[str]:
    """The cells a single-cell run in *mode* runs: stale upstreams first, unless forced."""
    if mode == "force":
        return [cell_id]
    plan = CascadePlanner(session).plan(cell_id)
    upstream = [step.cell_id for step in plan.steps if not step.skip] if plan else []
    return [*upstream, cell_id]


def large_read_message(session: NotebookSession) -> str:
    """The host's sentence for a large read, or a plain one."""
    message = CellExecutor(session)._lake_config().notebook_confirm_read_message
    return message or "This run reads more than this server runs without asking."


async def _ask_before_reading(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    cell_ids: Iterable[str],
    replay: Callable[[], Awaitable[None]],
    *,
    force: bool = False,
) -> bool:
    """Send a ``read_confirm_prompt`` when a cell about to run reads past a threshold.

    True when sent: the caller then starts nothing (``reads_to_confirm``).
    """
    asking = await reads_to_confirm(session, cell_ids, force=force)
    if not asking:
        return False
    prompt_id = uuid.uuid4().hex
    execution_state.read_confirms[resolve_author()] = _PendingReads(prompt_id, asking, replay)
    await _send_message(
        websocket,
        _make_message(
            MessageType.READ_CONFIRM_PROMPT,
            next_notebook_sequence(notebook_id),
            ReadConfirmPromptPayload(
                prompt_id=prompt_id,
                cells=[ReadConfirmCell.model_validate(read.payload()) for read in asking],
                message=CellExecutor(session)._lake_config().notebook_confirm_read_message,
            ).model_dump(mode="json", exclude_none=True),
        ),
    )
    return True


async def _handle_read_confirm(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle read_confirm: keep each yes, then send the asking request again."""
    asked = resolve_author()
    pending = execution_state.read_confirms.get(asked)
    if pending is None or payload.get("prompt_id") != pending.prompt_id:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload("Read confirmation not found or expired"),
                )
            )
        )
        return
    del execution_state.read_confirms[asked]
    for read in pending.reads:
        session.approve_reads(read.cell_id, read.machine, read.fingerprint)
    await pending.replay()


async def _handle_cell_execute(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_execute: send a cascade_prompt if upstreams need running, else run.

    With ``init``, an accepted release of this notebook, the run is a branch from it.
    """
    cell_id = payload.get("cell_id")
    init = payload.get("init")
    # An empty id would key a branch that restores nothing.
    if not cell_id or not (init is None or (isinstance(init, str) and init)):
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload(
                        "Missing cell_id" if not cell_id else "init must be a release id"
                    ),
                )
            )
        )
        return

    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, cell_id)
        return

    # Any raise before scheduling must release the reservation: the dispatch
    # loop tears state down only for the last connection, so with another tab
    # open every later run would be refused as busy.
    try:
        await _handle_cell_execute_reserved(
            websocket, session, execution_state, notebook_id, cell_id, init
        )
    except BaseException:
        await _release_execution_request(execution_state, cell_id)
        raise


async def _handle_cell_execute_reserved(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    cell_id: str,
    init: str | None = None,
) -> None:
    """The post-reservation body of ``_handle_cell_execute``."""
    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    cell = session.notebook_state.get_cell(cell_id)
    if not cell:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(f"Cell {cell_id} not found"),
                )
            )
        )
        return

    # A branch asks no cascade: the executor brings its upstreams up to date, as it
    # does for the REST route's ``init``, and their results go out after the cell's.
    plan = CascadePlanner(session).plan(cell_id) if init is None else None

    if plan:
        # Downstream staleness goes out via cell_status, not impact_preview.
        logger.info(
            "Cascade needed for cell %s; upstream statuses: %s",
            cell_id,
            {
                uid: next(
                    (c.status for c in session.notebook_state.cells if c.id == uid),
                    "?",
                )
                for uid in (session.dag.cell_upstream.get(cell_id, []) if session.dag else [])
            },
        )
        execution_state.cascade_plan = plan
        await _send_message(
            websocket,
            _make_message(
                MessageType.CASCADE_PROMPT,
                next_notebook_sequence(notebook_id),
                CascadePromptPayload(
                    cell_id=cell_id,
                    plan_id=plan.plan_id,
                    cells_to_run=[s.cell_id for s in plan.steps if not s.skip],
                    estimated_duration_ms=plan.estimated_duration_ms,
                ).model_dump(mode="json"),
            ),
        )
        await _release_execution_request(execution_state, cell_id)
    else:
        if await _ask_before_reading(
            websocket,
            session,
            execution_state,
            notebook_id,
            [cell_id] if init is None else run_cells(session, cell_id, "normal"),
            lambda: _handle_cell_execute(
                websocket,
                session,
                {"cell_id": cell_id, "init": init},
                execution_state,
                notebook_id,
            ),
            # A branch of a ready cell is no cache hit: it reads what the cell reads.
            force=init is not None,
        ):
            await _release_execution_request(execution_state, cell_id)
            return
        scheduled = await _schedule_execution(
            websocket,
            execution_state,
            notebook_id,
            cell_id,
            lambda: execute_cell_and_broadcast(
                session, cell_id, execution_state, notebook_id, init=init
            ),
        )
        if not scheduled:
            await _release_execution_request(execution_state, cell_id)


async def _handle_notebook_run_all(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    payload: dict[str, Any],
) -> None:
    """Handle notebook_run_all: run every non-empty cell in notebook order.

    ``continue_on_error`` (default True) keeps the run going past a failed cell.
    """
    continue_on_error = bool(payload.get("continue_on_error", True))

    # Inactive variants aren't in the DAG, so their references don't resolve.
    runnable_cells = [
        cell.id
        for cell in session.notebook_state.cells
        if cell.source.strip() and cell.variant_active
    ]
    if not runnable_cells:
        return

    requested_cell = runnable_cells[0]
    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, requested_cell)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, None)
        return

    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, requested_cell)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        runnable_cells,
        lambda: _handle_notebook_run_all(websocket, session, execution_state, notebook_id, payload),
    ):
        await _release_execution_request(execution_state, requested_cell)
        return

    scheduled = await _schedule_execution(
        websocket,
        execution_state,
        notebook_id,
        requested_cell,
        lambda: _execute_run_all(
            websocket,
            session,
            runnable_cells,
            execution_state,
            notebook_id,
            continue_on_error=continue_on_error,
        ),
    )
    if not scheduled:
        await _release_execution_request(execution_state, requested_cell)


async def _handle_notebook_rerun_all(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    payload: dict[str, Any],
) -> None:
    """Handle notebook_rerun_all: like run_all, but every cell bypasses its own cache."""
    continue_on_error = bool(payload.get("continue_on_error", True))

    runnable_cells = [
        cell.id
        for cell in session.notebook_state.cells
        if cell.source.strip() and cell.variant_active
    ]
    if not runnable_cells:
        return

    requested_cell = runnable_cells[0]
    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, requested_cell)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, None)
        return

    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, requested_cell)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        runnable_cells,
        lambda: _handle_notebook_rerun_all(
            websocket, session, execution_state, notebook_id, payload
        ),
        force=True,
    ):
        await _release_execution_request(execution_state, requested_cell)
        return

    scheduled = await _schedule_execution(
        websocket,
        execution_state,
        notebook_id,
        requested_cell,
        lambda: _execute_run_all(
            websocket,
            session,
            runnable_cells,
            execution_state,
            notebook_id,
            force=True,
            continue_on_error=continue_on_error,
        ),
    )
    if not scheduled:
        await _release_execution_request(execution_state, requested_cell)


async def _handle_cell_execute_cascade(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_execute_cascade: the user confirmed, so run every cell in the plan."""
    cell_id = payload.get("cell_id")
    plan_id = payload.get("plan_id")

    if not cell_id or not plan_id:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing cell_id or plan_id"),
                )
            )
        )
        return

    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, cell_id)
        return

    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    plan = execution_state.cascade_plan
    if not plan or plan.plan_id != plan_id:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload("Cascade plan not found or expired"),
                )
            )
        )
        return

    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        [step.cell_id for step in plan.steps if not step.skip],
        lambda: _handle_cell_execute_cascade(
            websocket, session, payload, execution_state, notebook_id
        ),
    ):
        await _release_execution_request(execution_state, cell_id)
        return

    # In the background so this socket can still receive cancel.
    scheduled = await _schedule_execution(
        websocket,
        execution_state,
        notebook_id,
        cell_id,
        lambda: _execute_cascade(websocket, session, plan, execution_state, notebook_id),
    )
    if not scheduled:
        await _release_execution_request(execution_state, cell_id)


async def _handle_cell_execute_force(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_execute_force: run the cell with stale inputs ("Run this only")."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing cell_id"),
                )
            )
        )
        return

    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, cell_id)
        return

    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        [cell_id],
        lambda: _handle_cell_execute_force(
            websocket, session, payload, execution_state, notebook_id
        ),
        force=True,
    ):
        await _release_execution_request(execution_state, cell_id)
        return

    scheduled = await _schedule_execution(
        websocket,
        execution_state,
        notebook_id,
        cell_id,
        lambda: execute_cell_and_broadcast(
            session, cell_id, execution_state, notebook_id, mode="force"
        ),
    )
    if not scheduled:
        await _release_execution_request(execution_state, cell_id)


async def _handle_cell_execute_rerun(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_execute_rerun: bypass the target's cache, materialize upstreams."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing cell_id"),
                )
            )
        )
        return

    await session.sync_a_moved_lock()
    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, next_notebook_sequence(notebook_id), busy_cell, cell_id)
        return

    # Release on exception, as in _handle_cell_execute.
    try:
        await _handle_cell_execute_rerun_reserved(
            websocket, session, execution_state, notebook_id, cell_id
        )
    except BaseException:
        await _release_execution_request(execution_state, cell_id)
        raise


async def _handle_cell_execute_rerun_reserved(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    cell_id: str,
) -> None:
    """The post-reservation body of ``_handle_cell_execute_rerun``."""
    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await _release_execution_request(execution_state, cell_id)
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    next_notebook_sequence(notebook_id),
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    # Stale upstreams go through the cascade so every step broadcasts frames.
    planner = CascadePlanner(session)
    plan = planner.plan(cell_id)

    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        run_cells(session, cell_id, "rerun"),
        lambda: _handle_cell_execute_rerun(
            websocket, session, {"cell_id": cell_id}, execution_state, notebook_id
        ),
        force=True,
    ):
        await _release_execution_request(execution_state, cell_id)
        return

    if plan is not None:
        scheduled = await _schedule_execution(
            websocket,
            execution_state,
            notebook_id,
            cell_id,
            lambda: _execute_cascade(
                websocket,
                session,
                plan,
                execution_state,
                notebook_id,
                target_force=True,
            ),
        )
    else:
        scheduled = await _schedule_execution(
            websocket,
            execution_state,
            notebook_id,
            cell_id,
            lambda: execute_cell_and_broadcast(
                session, cell_id, execution_state, notebook_id, mode="rerun"
            ),
        )
    if not scheduled:
        await _release_execution_request(execution_state, cell_id)


async def _handle_cell_run_tests(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_run_tests: persist the test source, run it, broadcast results.

    Takes the cell-execution reservation, since a test run materializes upstreams.
    Emits CELL_TEST_STATUS around a CELL_TEST_RESULTS frame. Python cells only.
    """
    cell_id = payload.get("cell_id")
    test_source = payload.get("test_source", "")
    seq = execution_state.next_sequence()

    if not cell_id:
        await _send_error_message(websocket, seq, "Missing cell_id")
        return

    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        await _send_error_message(websocket, seq, f"Cell {cell_id} not found")
        return
    if cell.language != CellLanguage.PYTHON:
        await _send_error_message(websocket, seq, "Cell tests are only supported for Python cells")
        return
    # Tests run the cell's code, so they wait for the environment too.
    await session.sync_a_moved_lock()
    environment_block_reason = session.environment_execution_block_message()
    if environment_block_reason:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    seq,
                    error_payload(environment_block_reason, code="ENVIRONMENT_BUSY"),
                )
            )
        )
        return

    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        await _send_busy_refusal(websocket, seq, busy_cell, cell_id)
        return

    # Tests read the cell's inputs whether or not it is ready, after its stale upstreams.
    if await _ask_before_reading(
        websocket,
        session,
        execution_state,
        notebook_id,
        run_cells(session, cell_id, "normal"),
        lambda: _handle_cell_run_tests(websocket, session, payload, execution_state, notebook_id),
        force=True,
    ):
        await _release_execution_request(execution_state, cell_id)
        return

    try:
        write_cell_tests(session.path, cell_id, test_source)
        cell.test_source = test_source

        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_TEST_STATUS,
                seq,
                CellTestStatusPayload(cell_id=cell_id, status="running").model_dump(mode="json"),
            ),
        )

        executor = _make_executor_with_progress(session, notebook_id)
        result = await executor.run_cell_tests(cell_id, test_source)

        seq = execution_state.next_sequence()
        results_payload = CellTestResultsPayload(
            cell_id=cell_id,
            passed=result.passed,
            failed=result.failed,
            errored=result.errored,
            skipped=result.skipped,
            tests=result.tests,
            stale=False,
            pytest_unavailable=result.pytest_unavailable,
            ran_at=result.ran_at,
            auto_installed=result.auto_installed,
        ).model_dump(mode="json")
        await _broadcast_message(
            notebook_id,
            _make_message(MessageType.CELL_TEST_RESULTS, seq, results_payload),
        )
        status = "error" if (result.failed or result.errored) else "ready"
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_TEST_STATUS,
                seq,
                CellTestStatusPayload(cell_id=cell_id, status=status).model_dump(mode="json"),
            ),
        )
    except Exception as e:
        logger.exception("Cell test run failed for %s: %s", cell_id, e)
        seq = execution_state.next_sequence()
        await _send_error_message(websocket, seq, str(e))
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_TEST_STATUS,
                seq,
                CellTestStatusPayload(cell_id=cell_id, status="error").model_dump(mode="json"),
            ),
        )
    finally:
        await _release_execution_request(execution_state, cell_id)


async def _handle_cell_cancel(
    session: NotebookSession,
    payload: dict[str, Any],
    notebook_id: str,
) -> None:
    """Handle cell_cancel without clobbering completed cell state."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        return
    await cancel_cell_run(session, cell_id, notebook_id)


async def cancel_cell_run(session: NotebookSession, cell_id: str, notebook_id: str) -> bool:
    """Cancel the run executing or queued for *cell_id*; shared by WS, REST and MCP.

    Returns whether a run was cancelled. With none in flight, a cell left
    ``running`` or ``idle`` is re-announced idle, but a completed cell's state is
    never rewritten.
    """
    execution_state = _ensure_execution_state(notebook_id)
    async with execution_state.control_lock:
        running_cell = execution_state.running_cell
        requested_cell = execution_state.requested_cell
        task = execution_state.active_task()

        should_cancel = task is not None and (
            cell_id in {running_cell, requested_cell} or cell_id in execution_state.run_all_cells
        )
        if should_cancel and task is not None:
            task.cancel()

    if should_cancel and task is not None:
        await asyncio.gather(task, return_exceptions=True)
        if requested_cell and requested_cell != running_cell and requested_cell == cell_id:
            await _set_cell_idle(
                session, notebook_id, next_notebook_sequence(notebook_id), requested_cell
            )
        return True

    cell = session.notebook_state.get_cell(cell_id)
    if cell is not None and cell.status in {CellStatus.IDLE, CellStatus.RUNNING}:
        await _set_cell_idle(session, notebook_id, next_notebook_sequence(notebook_id), cell_id)
    return False


def _weighed_inputs(source: str, language: CellLanguage) -> tuple[Any, ...]:
    """The annotations a cell's input weights come from."""
    annotations = parse_annotations(source, language)
    return annotations.worker, annotations.mounts, annotations.tables, annotations.fetches


async def _reweigh_inputs(session: NotebookSession, cell_id: str) -> None:
    """Weigh a cell's inputs again after an edit changed them, so its badge is not stale."""
    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        return
    executor = CellExecutor(session)
    try:
        read = await executor.estimate_reads(cell_id, cell.source)
    except Exception:
        logger.warning("Could not weigh the inputs of cell %s", cell_id, exc_info=True)
        return
    if session.record_cell_inputs(cell_id, read.machine, read.inputs):
        await executor._broadcast_cell_inputs(cell_id, read.machine, read.inputs)


async def _handle_cell_source_update(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle cell_source_update: re-analyze the cell and update the DAG."""
    cell_id = payload.get("cell_id")
    source = payload.get("source")
    # Agents send their own name, keeping their edits distinguishable on a
    # server that authenticates nobody; the browser sends none.
    author = resolve_author(payload.get("author"))

    if not cell_id or source is None:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing cell_id or source"),
                )
            )
        )
        return

    if len(source) > 1_000_000:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Cell source exceeds 1MB limit"),
                )
            )
        )
        return

    # Reject edits to the running cell, or its artifact is stored under a
    # source hash the saved source no longer matches (stale forever).
    # control_lock covers scheduling only, so this never waits on the run;
    # the frontend retries on the next cell_status.
    async with execution_state.control_lock:
        running = execution_state.running_cell
        requested = execution_state.requested_cell
    if cell_id in {running, requested}:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload(
                        f"Cannot update cell {cell_id} while it is executing; "
                        "retry after cell finishes",
                        code="cell_busy",
                        cell_id=cell_id,
                    ),
                )
            )
        )
        return

    # Someone else just edited this cell; don't overwrite unless forced.
    held_by = session.presence.holder(cell_id, author, lock_window_seconds())
    if held_by is not None and not payload.get("force"):
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload(
                        f"{held_by} changed cell {cell_id} moments ago; "
                        "resend with force to take it over",
                        code="cell_locked",
                        cell_id=cell_id,
                        held_by=held_by,
                    ),
                )
            )
        )
        return

    try:
        write_cell(session.path, cell_id, source, author=author)
        session.presence.record_edit(cell_id, author)
        if session.presence.focus(websocket, author, cell_id):
            await broadcast_presence(notebook_id, session)

        # Must happen before re-analysis
        cell_in_session = session.notebook_state.get_cell(cell_id)
        reads_changed = False
        if cell_in_session:
            reads_changed = _weighed_inputs(
                cell_in_session.source, cell_in_session.language
            ) != _weighed_inputs(source, cell_in_session.language)
            cell_in_session.source = source
            cell_in_session.file_missing = None  # written just now
            # Else broadcasts name the previous author until the next reload.
            cell_in_session.updated_by = author

        session.re_analyze_cell(cell_id)
        session._run_annotation_validation()

        # Leave a running cell as running
        staleness_map = await session.compute_staleness_async(executing=RunningNow(notebook_id))

        dag_edges = session.dag.serialize_edges() if session.dag else []

        # Per-cell analysis, so the frontend needs no REST round-trip.
        from strata.notebook.module_export import build_module_export_plan

        cells_analysis = []
        for cell in session.notebook_state.cells:
            entry: dict[str, Any] = {
                "id": cell.id,
                "defines": cell.defines,
                "references": cell.references,
                "upstream_ids": cell.upstream_ids,
                "downstream_ids": cell.downstream_ids,
                "is_leaf": cell.is_leaf,
                "annotation_diagnostics": [d.model_dump() for d in cell.annotation_diagnostics],
                "variant_group": cell.variant_group,
                "variant_name": cell.variant_name,
                "variant_active": cell.variant_active,
                "created_by": cell.created_by,
                "updated_by": cell.updated_by,
                # As a cell's payload carries them; the app view reads ``app_hidden``.
                "annotations": parse_annotations(cell.source, cell.language).to_wire_payload(),
            }
            if cell.language == CellLanguage.PYTHON:
                plan = build_module_export_plan(cell.source)
                has_code_export = any(
                    s.kind in ("function", "async function", "class")
                    for s in plan.exported_symbols.values()
                )
                entry["is_module_cell"] = plan.is_exportable and has_code_export
                if entry["is_module_cell"]:
                    entry["module_exports"] = [
                        {"name": name, "kind": sym.kind}
                        for name, sym in sorted(plan.exported_symbols.items())
                    ]
            cells_analysis.append(entry)

        dag_payload = {
            "edges": dag_edges,
            "roots": list(session.dag.roots) if session.dag else [],
            "leaves": list(session.dag.leaves) if session.dag else [],
            "topological_order": (session.dag.topological_order if session.dag else []),
            "cells": cells_analysis,
            "variant_groups": [vg.model_dump() for vg in session.notebook_state.variant_groups],
        }
        dag_seq = next_notebook_sequence(notebook_id)
        own = _make_message(MessageType.DAG_UPDATE, dag_seq, dag_update_payload(dag_payload))
        for entry in cells_analysis:
            if entry["id"] == cell_id:
                entry["source"] = source
        others = _make_message(MessageType.DAG_UPDATE, dag_seq, dag_update_payload(dag_payload))
        # Same sequence number: each connection receives exactly one of the two.
        await _broadcast_message(notebook_id, own, sender=websocket, to_others=others)

        await _broadcast_staleness_updates(session, notebook_id, staleness_map)
        if reads_changed:
            await _reweigh_inputs(session, cell_id)

    except Exception as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, next_notebook_sequence(notebook_id), error_payload(str(e))
                )
            )
        )


async def _handle_variant_set_active(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Switch the active variant for a group, then broadcast a dag_update.

    The DAG effect matches a source update: a different cell produces the group's
    defines, and downstream cells go stale.
    """
    group = payload.get("group")
    variant_name = payload.get("name")

    if not isinstance(group, str) or not isinstance(variant_name, str):
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing group or name"),
                )
            )
        )
        return

    # Sweep mode ignores the active pointer: no-op rather than churn
    # notebook.toml or restale downstream.
    if session.notebook_state.variant_modes.get(group) == "sweep":
        return

    try:
        session.set_variant_active(group, variant_name)
        staleness_map = await session.compute_staleness_async(executing=RunningNow(notebook_id))

        dag_edges = session.dag.serialize_edges() if session.dag else []
        from strata.notebook.module_export import build_module_export_plan

        cells_analysis = []
        for cell in session.notebook_state.cells:
            entry: dict[str, Any] = {
                "id": cell.id,
                "defines": cell.defines,
                "references": cell.references,
                "upstream_ids": cell.upstream_ids,
                "downstream_ids": cell.downstream_ids,
                "is_leaf": cell.is_leaf,
                "annotation_diagnostics": [d.model_dump() for d in cell.annotation_diagnostics],
                "variant_group": cell.variant_group,
                "variant_name": cell.variant_name,
                "variant_active": cell.variant_active,
                "created_by": cell.created_by,
                "updated_by": cell.updated_by,
                # As a cell's payload carries them; the app view reads ``app_hidden``.
                "annotations": parse_annotations(cell.source, cell.language).to_wire_payload(),
            }
            if cell.language == CellLanguage.PYTHON:
                plan = build_module_export_plan(cell.source)
                has_code_export = any(
                    s.kind in ("function", "async function", "class")
                    for s in plan.exported_symbols.values()
                )
                entry["is_module_cell"] = plan.is_exportable and has_code_export
                if entry["is_module_cell"]:
                    entry["module_exports"] = [
                        {"name": name, "kind": sym.kind}
                        for name, sym in sorted(plan.exported_symbols.items())
                    ]
            cells_analysis.append(entry)

        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.DAG_UPDATE,
                next_notebook_sequence(notebook_id),
                dag_update_payload(
                    {
                        "edges": dag_edges,
                        "roots": list(session.dag.roots) if session.dag else [],
                        "leaves": list(session.dag.leaves) if session.dag else [],
                        "topological_order": (session.dag.topological_order if session.dag else []),
                        "cells": cells_analysis,
                        "variant_groups": [
                            vg.model_dump() for vg in session.notebook_state.variant_groups
                        ],
                    }
                ),
            ),
        )

        await _broadcast_staleness_updates(session, notebook_id, staleness_map)

    except Exception as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, next_notebook_sequence(notebook_id), error_payload(str(e))
                )
            )
        )


async def _handle_variant_add(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Add a sibling variant to a group, then broadcast a dag_update.

    The new variant becomes active, so the producer of the group's defines moves.
    """
    group = payload.get("group")
    if not isinstance(group, str):
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing group"),
                )
            )
        )
        return

    try:
        session.add_variant(group, author=resolve_author(payload.get("author")))
        staleness_map = await session.compute_staleness_async(executing=RunningNow(notebook_id))

        # A new cell: dag_update only updates existing cells and would drop
        # it, so send the full notebook_state.
        state_payload = session.serialize_notebook_state()
        state_payload["dag"] = {
            "edges": session.dag.serialize_edges() if session.dag else [],
            "roots": list(session.dag.roots) if session.dag else [],
            "leaves": list(session.dag.leaves) if session.dag else [],
            "topological_order": session.dag.topological_order if session.dag else [],
            "variant_groups": [vg.model_dump() for vg in session.notebook_state.variant_groups],
        }

        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.NOTEBOOK_STATE,
                next_notebook_sequence(notebook_id),
                notebook_state_payload(state_payload),
            ),
        )

        await _broadcast_staleness_updates(session, notebook_id, staleness_map)

    except ValueError as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, next_notebook_sequence(notebook_id), error_payload(str(e))
                )
            )
        )
    except Exception as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, next_notebook_sequence(notebook_id), error_payload(str(e))
                )
            )
        )


async def _handle_notebook_sync(
    websocket: WebSocket,
    session: NotebookSession,
    notebook_id: str,
) -> None:
    """Handle notebook_sync: return the full notebook state (for reconnection)."""
    dag_edges = session.dag.serialize_edges() if session.dag else []

    state = session.serialize_notebook_state()
    state["dag"] = {
        "edges": dag_edges,
        "roots": list(session.dag.roots) if session.dag else [],
        "leaves": list(session.dag.leaves) if session.dag else [],
        "topological_order": (session.dag.topological_order if session.dag else []),
    }

    # A real sequence: 0 reads as a gap to the client.
    await websocket.send_text(
        _json_encode(
            _make_message(
                MessageType.NOTEBOOK_STATE,
                next_notebook_sequence(notebook_id),
                notebook_state_payload(state),
            )
        )
    )


# --- Execution Helpers ---


def _make_executor_with_progress(
    session: NotebookSession,
    notebook_id: str,
) -> CellExecutor:
    """Build a CellExecutor that broadcasts ``cell_iteration_progress`` per loop iteration."""
    executor = CellExecutor(session, session.warm_pool)

    async def _broadcast_iteration_progress(progress: dict[str, Any]) -> None:
        seq = next_notebook_sequence(notebook_id)
        payload = CellIterationProgressPayload(**progress).model_dump(mode="json")
        await _broadcast_message(
            notebook_id,
            _make_message(MessageType.CELL_ITERATION_PROGRESS, seq, payload),
        )

    async def _broadcast_prompt_delta(payload: dict[str, Any]) -> None:
        seq = next_notebook_sequence(notebook_id)
        typed = CellOutputDeltaPayload(**payload).model_dump(mode="json")
        await _broadcast_message(
            notebook_id,
            _make_message(MessageType.CELL_OUTPUT_DELTA, seq, typed),
        )

    async def _broadcast_variant_progress(progress: dict[str, Any]) -> None:
        seq = next_notebook_sequence(notebook_id)
        payload = CellVariantProgressPayload(**progress).model_dump(mode="json")
        session.record_variant_progress(payload["cell_id"], payload)
        await _broadcast_message(
            notebook_id,
            _make_message(MessageType.CELL_VARIANT_PROGRESS, seq, payload),
        )

    async def _broadcast_mount_progress(progress: dict[str, Any]) -> None:
        await broadcast_mount_progress(notebook_id, progress)

    executor.on_iteration_complete = _broadcast_iteration_progress
    executor.on_mount_progress = _broadcast_mount_progress
    executor.on_prompt_delta = _broadcast_prompt_delta
    executor.on_variant_complete = _broadcast_variant_progress
    return executor


class NotebookBusyError(RuntimeError):
    """The notebook is already executing a cell (raised on the REST/MCP drive)."""

    def __init__(self, busy_cell: str | None) -> None:
        self.busy_cell = busy_cell
        super().__init__(
            f"Notebook is already executing cell {busy_cell}"
            if busy_cell
            else "Notebook is already executing another cell"
        )


class RunGoesOn(Exception):
    """A run outlasted the wait its caller asked for, and is still going."""

    def __init__(self, cell_id: str, task: asyncio.Task[CellExecutionResult | None]) -> None:
        super().__init__(f"Cell {cell_id} is still running")
        self.cell_id = cell_id
        self.task = task


async def finished_run(
    cell_id: str, task: asyncio.Task[CellExecutionResult | None]
) -> CellExecutionResult | None:
    """The result of a run's *task*; of one that was cancelled (cell_cancel, grace teardown),
    a failed one with ``error_code`` ``cancelled``."""
    try:
        return await task
    except asyncio.CancelledError:
        if not task.cancelled():
            # The caller was cancelled, and its run with it.
            raise
        return CellExecutionResult(
            cell_id=cell_id,
            success=False,
            error="Cancelled before it finished",
            error_code="cancelled",
        )


def _release_execution(execution_state: NotebookExecutionState, done: asyncio.Task[Any]) -> None:
    if execution_state.execution_task is done:
        execution_state.reset_execution()


async def wait_for_cell(notebook_id: str, cell_id: str, wait_seconds: float) -> None:
    """Return once *cell_id* is neither running nor requested, or after *wait_seconds*."""
    state = _notebook_execution_state.get(notebook_id)
    if state is None:
        return
    deadline = time.monotonic() + wait_seconds
    while (left := deadline - time.monotonic()) > 0:
        async with state.control_lock:
            task = state.active_task()
            under_run = state.executing() | {state.requested_cell}
        if task is None or cell_id not in under_run:
            return
        # In steps: in a Run All the task goes on to other cells.
        await asyncio.wait({task}, timeout=min(left, 0.5))


async def execute_cell_exclusive(
    session: NotebookSession,
    cell_id: str,
    notebook_id: str,
    mode: Literal["normal", "force", "rerun"] = "normal",
    operation: Callable[[NotebookExecutionState], Coroutine[Any, Any, CellExecutionResult | None]]
    | None = None,
    init: str | None = None,
    wait_seconds: float | None = None,
) -> CellExecutionResult | None:
    """Reserve, execute and release for the non-WS drivers (REST, MCP).

    Takes the same reservation as the WS handlers and registers the run as the
    execution task, so an agent run and a browser run cannot execute concurrently
    and ``cell_cancel`` and grace teardown can reach it. Raises
    :class:`NotebookBusyError` when a run is already active. A cancelled run
    returns a failed result with ``error_code`` ``cancelled``. After *wait_seconds*,
    raises :class:`RunGoesOn` and leaves the run to finish on its own.
    """
    execution_state = _ensure_execution_state(notebook_id)
    busy_cell = await _reserve_execution_request(execution_state, cell_id)
    if busy_cell is not None:
        raise NotebookBusyError(busy_cell)

    # ``operation`` runs inside the reservation (e.g. a widget writing its
    # values): written outside, a busy refusal would still change the next run.
    task = asyncio.create_task(
        operation(execution_state)
        if operation is not None
        else execute_cell_and_broadcast(
            session, cell_id, execution_state, notebook_id, mode=mode, init=init
        ),
        name=f"notebook-exec-{notebook_id}-{cell_id}",
    )
    async with execution_state.control_lock:
        execution_state.execution_task = task
        if wait_seconds is not None:
            execution_state.unwatched_task = task
    # Not the caller's to do: it may be gone before the run has ended.
    task.add_done_callback(lambda done: _release_execution(execution_state, done))
    if wait_seconds is not None:
        try:
            await asyncio.wait({task}, timeout=wait_seconds)
        except asyncio.CancelledError:
            task.cancel()  # As awaiting it does.
            raise
        if not task.done():
            raise RunGoesOn(cell_id, task)
    return await finished_run(cell_id, task)


async def execute_cell_and_broadcast(
    session: NotebookSession,
    cell_id: str,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    mode: Literal["normal", "force", "rerun"] = "normal",
    init: str | None = None,
) -> CellExecutionResult | None:
    """Execute a cell and broadcast the live frames to every spectator.

    Shared by the WS and REST drives, so WS spectators see the same frame sequence
    whichever transport triggered the run. Returns the execution result, or ``None``
    when the cell is missing or the executor raised unexpectedly. *mode* is
    ``normal`` (cache on), ``force`` (cache off, no upstream materialization) or
    ``rerun`` (cache off, upstreams materialized).
    """
    seq = execution_state.next_sequence()

    cell = session.notebook_state.get_cell(cell_id)
    if not cell:
        return None

    execution_state.running_cell = cell_id
    executor = _make_executor_with_progress(session, notebook_id)
    try:
        # Inside the try: the announce marks the cell running and then awaits, so a cancel
        # landing there must reach the handler that sets it idle again.
        policy = await _announce_running(session, notebook_id, cell_id, cell.source, seq)
        with one_policy_read(session.notebook_state, policy):
            if mode == "force":
                result = await executor.execute_cell_force(cell_id, cell.source)
            elif mode == "rerun":
                result = await executor.execute_cell_rerun(cell_id, cell.source)
            else:
                result = await executor.execute_cell(cell_id, cell.source, init=init)

        # Before broadcasting, so the payload carries this run's metadata.
        session.record_execution(
            cell_id,
            result.duration_ms,
            result.cache_hit,
            from_team=result.from_team_cache,
            team_principal=result.team_cache_principal,
            team_promotion=result.team_cache_promotion,
            team_saved_ms=result.team_cache_saved_ms,
            hit_run_ms=result.hit_run_ms,
        )
        session.apply_execution_result_metadata(cell_id, result)

        await _broadcast_execution_result(notebook_id, cell_id, result)

        # After the cell's own frame so sequence matches send order; innermost
        # first so the root cause is announced first.
        await _broadcast_upstream_results(notebook_id, executor)

        if result.success:
            previous_snapshot = session.capture_cell_state_snapshot()
            await _refresh_and_broadcast_changed_staleness(
                session,
                notebook_id,
                previous_snapshot,
                preserve_ready_cell_id=cell_id,
            )
        else:
            # Re-classify first: the attempt may have re-run upstreams, so
            # their readers' old "ready" labels may no longer hold.
            previous_snapshot = session.capture_cell_state_snapshot()
            await _refresh_and_broadcast_changed_staleness(
                session,
                notebook_id,
                previous_snapshot,
                mark_error_cell_id=cell_id,
            )

        return result

    except asyncio.CancelledError:
        await _set_cell_idle(session, notebook_id, execution_state.next_sequence(), cell_id)
        raise
    except Exception as e:
        downstream_stale = session.mark_cell_error(cell_id)
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_ERROR,
                next_notebook_sequence(notebook_id),
                cell_error_payload(cell_id, str(e)),
            ),
        )
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_STATUS,
                next_notebook_sequence(notebook_id),
                cell_status_payload(cell_id, "error"),
            ),
        )
        await _broadcast_downstream_stale(notebook_id, downstream_stale)
        return None
    finally:
        execution_state.running_cell = None


async def _execute_cascade(
    websocket: WebSocket,
    session: NotebookSession,
    plan: CascadePlan,
    execution_state: NotebookExecutionState,
    notebook_id: str,
    target_force: bool = False,
) -> None:
    """Execute all cells in a cascade plan.

    With *target_force*, the final (requested) cell runs ``execute_cell_rerun`` and
    bypasses its own cache; upstream steps use normal cached execution.
    """
    del websocket

    executor = _make_executor_with_progress(session, notebook_id)

    logger.info(
        "Cascade %s: executing %d steps: %s",
        plan.plan_id,
        len(plan.steps),
        [(s.cell_id, s.reason, s.skip) for s in plan.steps],
    )

    cascade_failed = False
    failed: set[str] = set()
    # Under target_force the cached-ready target must still rerun.
    steps_to_run = [
        s for s in plan.steps if not s.skip or (target_force and s.cell_id == plan.target_cell_id)
    ]
    completed = 0
    prewarm.hint_in_background(
        session, _step_workers(session, (s.cell_id for s in steps_to_run)), "cascade"
    )

    async def _progress(current_cell_id: str) -> None:
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CASCADE_PROGRESS,
                next_notebook_sequence(notebook_id),
                CascadeProgressPayload(
                    plan_id=plan.plan_id,
                    current_cell_id=current_cell_id,
                    completed=completed,
                    total=len(steps_to_run),
                ).model_dump(mode="json"),
            ),
        )

    # So a @nocache step isn't re-executed by each later step's upstreams.
    with executor.one_run():
        try:
            for step in steps_to_run:
                cell_id = step.cell_id
                cell = session.notebook_state.get_cell(cell_id)
                if not cell:
                    continue

                if cascade_failed:
                    logger.warning(
                        "Cascade %s: skipping cell %s (earlier step failed)",
                        plan.plan_id,
                        cell_id,
                    )
                    # Only a step that reads the failure is blocked, as in Run All; one
                    # skipped just because the target cannot run keeps its status.
                    if session.dag is not None and session.dag.upstream_reachable(cell_id) & failed:
                        run_all.mark_blocked(session, cell_id)
                        await _broadcast_blocked_by_failure(notebook_id, cell_id)
                    continue

                execution_state.running_cell = cell_id
                await _progress(cell_id)

                try:
                    # Inside the try, as in execute_cell_and_broadcast.
                    policy = await _announce_running(session, notebook_id, cell_id, cell.source)
                    with one_policy_read(session.notebook_state, policy):
                        if target_force and cell_id == plan.target_cell_id:
                            result = await executor.execute_cell_rerun(cell_id, cell.source)
                        else:
                            result = await executor.execute_cell(cell_id, cell.source)
                    session.record_execution(
                        cell_id,
                        result.duration_ms,
                        result.cache_hit,
                        from_team=result.from_team_cache,
                        team_principal=result.team_cache_principal,
                        team_promotion=result.team_cache_promotion,
                        team_saved_ms=result.team_cache_saved_ms,
                        hit_run_ms=result.hit_run_ms,
                    )
                    session.apply_execution_result_metadata(cell_id, result)

                    # Shared with the direct-execute path so frames match.
                    await _broadcast_execution_result(notebook_id, cell_id, result)

                    status = CellStatus.READY if result.success else CellStatus.ERROR
                    cascade_cell = session.notebook_state.get_cell(cell_id)
                    if cascade_cell:
                        cascade_cell.status = status
                    await _broadcast_message(
                        notebook_id,
                        _make_message(
                            MessageType.CELL_STATUS,
                            next_notebook_sequence(notebook_id),
                            cell_status_payload(cell_id, status),
                        ),
                    )

                    logger.info(
                        "Cascade %s: cell %s finished status=%s artifact_uri=%s cache_hit=%s",
                        plan.plan_id,
                        cell_id,
                        status,
                        getattr(cascade_cell, "artifact_uri", None) if cascade_cell else None,
                        result.cache_hit,
                    )

                    if not result.success:
                        cascade_failed = True
                        failed.add(cell_id)

                except asyncio.CancelledError:
                    await _set_cell_idle(
                        session, notebook_id, execution_state.next_sequence(), cell_id
                    )
                    raise
                except Exception as e:
                    downstream_stale = session.mark_cell_error(cell_id)
                    await _broadcast_message(
                        notebook_id,
                        _make_message(
                            MessageType.CELL_ERROR,
                            next_notebook_sequence(notebook_id),
                            cell_error_payload(cell_id, str(e)),
                        ),
                    )
                    await _broadcast_message(
                        notebook_id,
                        _make_message(
                            MessageType.CELL_STATUS,
                            next_notebook_sequence(notebook_id),
                            cell_status_payload(cell_id, "error"),
                        ),
                    )
                    await _broadcast_downstream_stale(notebook_id, downstream_stale)
                    cascade_failed = True
                    failed.add(cell_id)
                completed += 1
            if not cascade_failed:
                if steps_to_run:
                    await _progress(steps_to_run[-1].cell_id)
                previous_snapshot = session.capture_cell_state_snapshot()
                await _refresh_and_broadcast_changed_staleness(
                    session,
                    notebook_id,
                    previous_snapshot,
                    preserve_ready_cell_id=plan.target_cell_id,
                )
        finally:
            execution_state.running_cell = None


async def _execute_run_all(
    websocket: WebSocket,
    session: NotebookSession,
    cell_ids: list[str],
    execution_state: NotebookExecutionState,
    notebook_id: str,
    force: bool = False,
    continue_on_error: bool = True,
) -> None:
    """Execute all requested notebook cells in notebook order, broadcasting each.

    *force* means rerun-all: every cell bypasses its own cache. The plan and the
    failure policy are :func:`strata.notebook.run_all.run_all`'s; this supplies the
    steps that run a batch or a cell and tell clients about it.
    """
    del websocket

    executor = _make_executor_with_progress(session, notebook_id)
    runnable = run_all.runnable_cells(session, cell_ids)
    prewarm.hint_in_background(session, _step_workers(session, (c.id for c in runnable)), "run_all")
    logger.info(
        "Run all for notebook %s: %d cells (force=%s, continue_on_error=%s)",
        notebook_id,
        len(runnable),
        force,
        continue_on_error,
    )

    class _Steps:
        async def run_batch(self, cells: list[Any]) -> Any:
            return await _run_partition_batch(
                session=session,
                executor=executor,
                cells_in_run=cells,
                notebook_id=notebook_id,
                force=force,
                execution_state=execution_state,
            )

        async def run_one(self, cell: Any) -> bool:
            return await _run_partition_single_cell(
                session=session,
                executor=executor,
                cell=cell,
                notebook_id=notebook_id,
                force=force,
                execution_state=execution_state,
            )

        async def blocked(self, cell_id: str) -> None:
            run_all.mark_blocked(session, cell_id)
            await _broadcast_blocked_by_failure(notebook_id, cell_id)

    execution_state.run_all_cells = frozenset(c.id for c in runnable)
    try:
        await run_all.run_all(
            session,
            executor,
            runnable,
            _Steps(),
            continue_on_error=continue_on_error,
            batching=run_all.batching_allowed(),
        )
    finally:
        execution_state.running_cell = None
        execution_state.run_all_cells = frozenset()


async def _run_partition_batch(
    *,
    session: NotebookSession,
    executor: CellExecutor,
    cells_in_run: list,
    notebook_id: str,
    force: bool,
    execution_state: NotebookExecutionState,
):
    """Execute a partition run via ``execute_batch``, streaming per-cell broadcasts.

    Returns the raw ``BatchExecutionResult`` so the caller can send ``not_run``
    cells through single-cell continuation.
    """
    cells_by_id = {c.id: c for c in cells_in_run}
    # Announced running by the harness's cell_start, its result not yet in.
    in_flight = execution_state.in_flight
    in_flight.clear()

    async def _start(cell_id: str) -> None:
        cell = cells_by_id.get(cell_id)
        if cell is None:
            return
        in_flight.append(cell_id)
        execution_state.running_cell = cell_id
        await _announce_running(session, notebook_id, cell_id, cell.source)

    async def _emit(result: BatchCellResult) -> None:
        cell = cells_by_id.get(result.cell_id)
        if cell is None:
            return

        if result.cell_id in in_flight:
            in_flight.remove(result.cell_id)
        else:
            # Never started (its spec refused before the batch): so the frontend sees idle,
            # running, ready in order.
            execution_state.running_cell = result.cell_id
            session.mark_cell_running(result.cell_id)
            await _broadcast_message(
                notebook_id,
                _make_message(
                    MessageType.CELL_STATUS,
                    next_notebook_sequence(notebook_id),
                    _running_payload(session, result.cell_id, cell.source),
                ),
            )

        synthetic = run_all.as_execution_result(result)

        session.record_execution(
            result.cell_id,
            result.duration_ms,
            result.cache_hit,
            from_team=synthetic.from_team_cache,
            team_principal=synthetic.team_cache_principal,
            team_promotion=synthetic.team_cache_promotion,
            team_saved_ms=synthetic.team_cache_saved_ms,
            hit_run_ms=synthetic.hit_run_ms,
        )
        session.apply_execution_result_metadata(result.cell_id, synthetic)
        await _broadcast_execution_result(notebook_id, result.cell_id, synthetic)
        # Its end is told below, and the next cell's start may be a while: until then a
        # delete of it would be refused as of a running cell.
        if execution_state.running_cell == result.cell_id:
            execution_state.running_cell = None

        if synthetic.success:
            previous_snapshot = session.capture_cell_state_snapshot()
            await _refresh_and_broadcast_changed_staleness(
                session,
                notebook_id,
                previous_snapshot,
                preserve_ready_cell_id=result.cell_id,
                # Started while this one's outputs were made final.
                running=in_flight,
            )
        else:
            downstream_stale = session.mark_cell_error(result.cell_id)
            await _broadcast_message(
                notebook_id,
                _make_message(
                    MessageType.CELL_STATUS,
                    next_notebook_sequence(notebook_id),
                    cell_status_payload(result.cell_id, CellStatus.ERROR),
                ),
            )
            await _broadcast_downstream_stale(notebook_id, downstream_stale)

    try:
        batch_result = await run_all.run_batch(
            session,
            executor,
            cells_in_run,
            use_cache=not force,
            on_cell_event=_emit,
            on_cell_start=_start,
        )
    except asyncio.CancelledError:
        for cell_id in list(in_flight):
            await _set_cell_idle(session, notebook_id, execution_state.next_sequence(), cell_id)
        raise
    finally:
        # Or every later recompute leaves them running.
        cells_left = list(in_flight)
        in_flight.clear()
    # A harness that died mid-cell sent no result for it, nor a batch for a cell that ran on
    # outputs never kept: they did not run.
    for cell_id in cells_left:
        await _set_cell_idle(session, notebook_id, next_notebook_sequence(notebook_id), cell_id)
    return batch_result


async def _broadcast_blocked_by_failure(notebook_id: str, cell_id: str) -> None:
    """Tell clients a cell did not run because what it reads from failed.

    ``run_all.mark_blocked`` has already marked it stale.
    """
    await _broadcast_message(
        notebook_id,
        _make_message(
            MessageType.CELL_STATUS,
            next_notebook_sequence(notebook_id),
            # With the reason, so a client can say why it did not run.
            cell_status_payload(
                cell_id, CellStatus.STALE, staleness_reasons=[StalenessReason.UPSTREAM.value]
            ),
        ),
    )


async def _run_partition_single_cell(
    *,
    session: NotebookSession,
    executor: CellExecutor,
    cell,
    notebook_id: str,
    force: bool,
    execution_state: NotebookExecutionState,
) -> bool:
    """Run one cell through the per-cell broadcast flow; True on success.

    The caller blocks any cell with a failed producer behind it, so upstream
    materialization here is always safe; a consumer cannot publish a success built
    on artifacts from before the failure.
    """
    cell_id = cell.id
    execution_state.running_cell = cell_id

    try:
        # Inside the try, as in execute_cell_and_broadcast.
        policy = await _announce_running(session, notebook_id, cell_id, cell.source)
        with one_policy_read(session.notebook_state, policy):
            if force:
                result = await executor.execute_cell_rerun(cell_id, cell.source)
            else:
                result = await executor.execute_cell(cell_id, cell.source)

        session.record_execution(
            cell_id,
            result.duration_ms,
            result.cache_hit,
            from_team=result.from_team_cache,
            team_principal=result.team_cache_principal,
            team_promotion=result.team_cache_promotion,
            team_saved_ms=result.team_cache_saved_ms,
            hit_run_ms=result.hit_run_ms,
        )
        session.apply_execution_result_metadata(cell_id, result)
        await _broadcast_execution_result(notebook_id, cell_id, result)

        if result.success:
            previous_snapshot = session.capture_cell_state_snapshot()
            await _refresh_and_broadcast_changed_staleness(
                session,
                notebook_id,
                previous_snapshot,
                preserve_ready_cell_id=cell_id,
            )
            return True

        downstream_stale = session.mark_cell_error(cell_id)
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_STATUS,
                next_notebook_sequence(notebook_id),
                cell_status_payload(cell_id, CellStatus.ERROR),
            ),
        )
        await _broadcast_downstream_stale(notebook_id, downstream_stale)
        return False

    except asyncio.CancelledError:
        await _set_cell_idle(session, notebook_id, execution_state.next_sequence(), cell_id)
        raise
    except Exception as exc:
        downstream_stale = session.mark_cell_error(cell_id)
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_ERROR,
                next_notebook_sequence(notebook_id),
                cell_error_payload(cell_id, str(exc)),
            ),
        )
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_STATUS,
                next_notebook_sequence(notebook_id),
                cell_status_payload(cell_id, CellStatus.ERROR),
            ),
        )
        await _broadcast_downstream_stale(notebook_id, downstream_stale)
        return False


def _get_inspect_manager(notebook_id: str) -> InspectManager:
    """Get or create an InspectManager for a notebook."""
    if notebook_id not in _notebook_inspect_managers:
        _notebook_inspect_managers[notebook_id] = InspectManager()
    return _notebook_inspect_managers[notebook_id]


async def _handle_inspect_open(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle inspect_open: spawn REPL with cell's inputs loaded."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        return

    seq = execution_state.next_sequence()

    mgr = _get_inspect_manager(notebook_id)
    inspect_session, status = await mgr.open_session(resolve_author(), cell_id, session)

    await websocket.send_text(
        _json_encode(
            _make_message(
                MessageType.INSPECT_RESULT,
                seq,
                inspect_result_payload(
                    {
                        "cell_id": cell_id,
                        "action": "open",
                        "ok": inspect_session.ready,
                        "result": status,
                        "type": "str",
                    }
                ),
            )
        )
    )


async def _handle_inspect_eval(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle inspect_eval: evaluate expression in REPL."""
    cell_id = payload.get("cell_id")
    expr = payload.get("expr", "")
    if not cell_id or not expr:
        return

    seq = execution_state.next_sequence()

    mgr = _get_inspect_manager(notebook_id)
    inspect_session = await mgr.get_session(resolve_author(), cell_id)

    if inspect_session is None:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.INSPECT_RESULT,
                    seq,
                    inspect_result_payload(
                        {
                            "cell_id": cell_id,
                            "action": "eval",
                            "ok": False,
                            "error": "No inspect session open for this cell",
                        }
                    ),
                )
            )
        )
        return

    result = await inspect_session.evaluate(expr)
    answer = {"cell_id": cell_id, "action": "eval", "expr": expr}
    try:
        reply = inspect_result_payload({**result, **answer})
    except (TypeError, ValidationError) as exc:
        # Raising here would close the socket; the REPL's line was not an answer.
        reply = inspect_result_payload(
            {**answer, "ok": False, "error": f"Malformed inspect reply: {exc}"}
        )

    await websocket.send_text(_json_encode(_make_message(MessageType.INSPECT_RESULT, seq, reply)))


async def _handle_inspect_close(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle inspect_close: shut down REPL."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        return

    seq = execution_state.next_sequence()

    mgr = _get_inspect_manager(notebook_id)
    await mgr.close_session(resolve_author(), cell_id)

    await websocket.send_text(
        _json_encode(
            _make_message(
                MessageType.INSPECT_RESULT,
                seq,
                inspect_result_payload(
                    {
                        "cell_id": cell_id,
                        "action": "close",
                        "ok": True,
                        "result": "closed",
                    }
                ),
            )
        )
    )


async def _handle_impact_preview_request(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle impact_preview_request: the user wants to see impact before running."""
    cell_id = payload.get("cell_id")
    if not cell_id:
        return

    seq = execution_state.next_sequence()

    analyzer = ImpactAnalyzer(session)
    impact = analyzer.preview(cell_id)

    await _send_message(
        websocket,
        _make_message(MessageType.IMPACT_PREVIEW, seq, impact_preview_payload(asdict(impact))),
    )


async def _handle_profiling_request(
    websocket: WebSocket,
    session: NotebookSession,
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle profiling_request: return notebook profiling summary."""
    seq = execution_state.next_sequence()

    summary = session.get_profiling_summary()

    await websocket.send_text(
        _json_encode(
            _make_message(MessageType.PROFILING_SUMMARY, seq, profiling_summary_payload(summary))
        )
    )


async def _handle_dependency_add(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle dependency_add: submit an async env job for ``uv add``."""
    from strata.notebook.routes import validate_package_name

    package = payload.get("package", "")
    if not package:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing 'package' in payload"),
                )
            )
        )
        return

    try:
        package = validate_package_name(package)
    except ValueError as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, execution_state.next_sequence(), error_payload(str(e))
                )
            )
        )
        return

    try:
        await session.environment_jobs.submit(action="add", package=package)
    except RuntimeError as exc:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload(str(exc), code="ENVIRONMENT_BUSY"),
                )
            )
        )


async def _handle_dependency_remove(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle dependency_remove: submit an async env job for ``uv remove``."""
    from strata.notebook.routes import validate_package_name

    package = payload.get("package", "")
    if not package:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload("Missing 'package' in payload"),
                )
            )
        )
        return

    try:
        package = validate_package_name(package)
    except ValueError as e:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR, execution_state.next_sequence(), error_payload(str(e))
                )
            )
        )
        return

    try:
        await session.environment_jobs.submit(action="remove", package=package)
    except RuntimeError as exc:
        await websocket.send_text(
            _json_encode(
                _make_message(
                    MessageType.ERROR,
                    execution_state.next_sequence(),
                    error_payload(str(exc), code="ENVIRONMENT_BUSY"),
                )
            )
        )


async def broadcast_notebook_sync(notebook_id: str, session: Any) -> None:
    """Broadcast full notebook state to all WS clients.

    For REST and MCP changes made outside a WebSocket.
    """
    dag_edges = session.dag.serialize_edges() if session.dag else []

    state = session.serialize_notebook_state()
    state["dag"] = {
        "edges": dag_edges,
        "roots": list(session.dag.roots) if session.dag else [],
        "leaves": list(session.dag.leaves) if session.dag else [],
        "topological_order": (session.dag.topological_order if session.dag else []),
    }

    await _broadcast_message(
        notebook_id,
        _make_message(
            MessageType.NOTEBOOK_STATE,
            next_notebook_sequence(notebook_id),
            notebook_state_payload(state),
        ),
    )


def _effective_worker_name(session, cell_id: str, source: str) -> str | None:
    """The worker a run of the cell targets; ``None`` if the source does not parse."""
    try:
        cell = session.notebook_state.get_cell(cell_id)
        annotations = parse_annotations(source, cell.language if cell else CellLanguage.PYTHON)
    except Exception:
        return None
    return effective_worker_name(session.notebook_state, cell_id, annotations.worker)


def _step_workers(session, cell_ids: Iterable[str]) -> list[str | None]:
    """The worker each of *cell_ids* would run on, for pre-warm hints."""
    workers: list[str | None] = []
    for cell_id in cell_ids:
        cell = session.notebook_state.get_cell(cell_id)
        if cell is not None:
            workers.append(_effective_worker_name(session, cell_id, cell.source))
    return workers


async def _read_run_policy(session, cell_id: str, source: str) -> WorkerPolicy | None:
    """Read the worker policy once, off the loop, for a cell's running frame and its run.

    ``None`` for a local cell, or if the read fails: the run then reads it again and
    reports the failure as the cell's error.
    """
    try:
        return await read_worker_policy(
            session.notebook_state, _effective_worker_name(session, cell_id, source)
        )
    except Exception:
        logger.warning("Worker policy read failed for cell %s", cell_id, exc_info=True)
        return None


async def _announce_running(
    session, notebook_id: str, cell_id: str, source: str, seq: int | None = None
) -> WorkerPolicy | None:
    """Mark the cell running and broadcast it; return the run's worker policy, read once.

    ``seq`` is the frame's sequence if the caller holds one; otherwise one is allocated
    after the read, so the frame still goes out in sequence order.
    """
    session.mark_cell_running(cell_id)
    policy = await _read_run_policy(session, cell_id, source)
    await _broadcast_message(
        notebook_id,
        _make_message(
            MessageType.CELL_STATUS,
            seq if seq is not None else next_notebook_sequence(notebook_id),
            _running_payload(session, cell_id, source, policy),
        ),
    )
    return policy


def _running_payload(
    session, cell_id: str, source: str, policy: WorkerPolicy | None = None
) -> dict[str, Any]:
    """Build the payload for a ``cell_status: running`` broadcast.

    A cell bound for a remote worker adds ``remote_worker`` and ``remote_transport``
    for the UI's dispatching badge, resolved as the executor resolves the run's worker.
    ``policy`` is the run's, from :func:`_read_run_policy`, so the frame reads no store.
    """
    effective_name = _effective_worker_name(session, cell_id, source)
    if effective_name is None:
        return cell_status_payload(cell_id, "running")

    try:
        with one_policy_read(session.notebook_state, policy):
            worker_spec = resolve_worker_spec(session.notebook_state, effective_name)
    except Exception:
        return cell_status_payload(cell_id, "running")

    if worker_spec is None or worker_spec.backend == WorkerBackendType.LOCAL:
        return cell_status_payload(cell_id, "running")

    return cell_status_payload(
        cell_id,
        "running",
        remote_worker=worker_spec.name,
        remote_transport=worker_transport(worker_spec),
    )


def _execution_result_payload(cell_id: str, result: CellExecutionResult) -> dict[str, Any]:
    """Build the payload for ``cell_output`` (success) or ``cell_error`` (failure).

    The one place this shape is built. Remote fields (worker, transport, build_id,
    build_state, error_code) appear on both, so the UI shows where a cell ran either
    way.
    """
    # Both frames carry the run's whole console, which replaces the client's.
    payload: dict[str, Any] = {
        "cell_id": cell_id,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "run_diagnostics": result.run_diagnostics,
    }
    if result.success:
        payload.update(
            {
                "outputs": result.outputs,
                "cache_hit": result.cache_hit,
                "duration_ms": int(result.duration_ms),
                "artifact_uri": result.artifact_uri,
                "execution_method": result.execution_method,
                # The frame's shape: a shared output's pair is the session's.
                "mutation_warnings": [
                    {
                        "var_name": w["var_name"],
                        "message": w["message"],
                        "suggestion": w.get("suggestion"),
                    }
                    for w in result.mutation_warnings
                ],
            }
        )
        if result.display_outputs:
            payload["displays"] = result.display_outputs
        if result.display_output:
            payload["display"] = result.display_output
    else:
        payload["error"] = result.error
        if result.traceback:
            payload["traceback"] = result.traceback
        if result.traceback_full:
            payload["traceback_full"] = result.traceback_full
        if result.error_code:
            payload["error_code"] = result.error_code
        if result.suggest_install:
            payload["suggest_install"] = result.suggest_install
            # Picks the install endpoint (uv vs install.packages).
            payload["suggest_install_language"] = result.suggest_install_language or "python"

    for field_name in (
        "remote_worker",
        "remote_transport",
        "remote_build_id",
        "remote_build_state",
        "remote_error_code",
    ):
        value = getattr(result, field_name, None)
        if value:
            payload[field_name] = value

    return payload


async def _broadcast_upstream_results(notebook_id: str, executor: Any) -> None:
    """Announce every cell this run settled on the way to the one asked for.

    A client needs each result, not just a status: a broken cell needs its error,
    and a cell that ran clean again needs the output that clears it. Every cell kind
    turns a broken upstream into a failed result, so every driving path reaches here.
    """
    for upstream_id, upstream_result in getattr(executor, "upstream_results", {}).items():
        await _broadcast_execution_result(notebook_id, upstream_id, upstream_result)


async def _broadcast_execution_result(
    notebook_id: str,
    cell_id: str,
    result: CellExecutionResult,
) -> None:
    """Broadcast stdout and stderr ``cell_console`` frames, then the result.

    The result is ``cell_output`` on success or ``cell_error`` on failure. Each
    frame draws its own sequence as it is sent; a shared one would make a client
    deduping on ``seq`` keep the console and drop the result.
    """
    ts = datetime.now(tz=UTC).isoformat().replace("+00:00", "Z")

    # The frontend appends, so send only what streaming has not shown
    # (including any chunk that was dropped).
    delivered = console_relay.streamed(notebook_id, cell_id)
    if delivered is not None:
        console_relay.clear_streamed(notebook_id, cell_id)
        for stream, text in (("stdout", result.stdout), ("stderr", result.stderr)):
            tail = (text or "")[delivered.get(stream, 0) :]
            if tail:
                await _broadcast_message(
                    notebook_id,
                    _make_message(
                        MessageType.CELL_CONSOLE,
                        next_notebook_sequence(notebook_id),
                        CellConsolePayload(cell_id=cell_id, stream=stream, text=tail).model_dump(
                            mode="json"
                        ),
                        ts=ts,
                    ),
                )
        await _broadcast_output_or_error(notebook_id, cell_id, result, ts)
        return

    if result.stdout:
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_CONSOLE,
                next_notebook_sequence(notebook_id),
                CellConsolePayload(cell_id=cell_id, stream="stdout", text=result.stdout).model_dump(
                    mode="json"
                ),
                ts=ts,
            ),
        )

    if result.stderr:
        await _broadcast_message(
            notebook_id,
            _make_message(
                MessageType.CELL_CONSOLE,
                next_notebook_sequence(notebook_id),
                CellConsolePayload(cell_id=cell_id, stream="stderr", text=result.stderr).model_dump(
                    mode="json"
                ),
                ts=ts,
            ),
        )

    await _broadcast_output_or_error(notebook_id, cell_id, result, ts)


async def _broadcast_output_or_error(
    notebook_id: str,
    cell_id: str,
    result: CellExecutionResult,
    ts: str,
) -> None:
    """Emit the terminal ``cell_output`` / ``cell_error`` for one execution."""
    payload = _execution_result_payload(cell_id, result)
    if result.success:
        # Every stored variable, not just ``artifact_uri``: each may be promoted.
        session = _get_session_manager().get_session(notebook_id)
        cell = session.notebook_state.get_cell(cell_id) if session else None
        if cell is not None:
            payload["artifact_uris"] = dict(cell.artifact_uris)
            if result.cache_hit and session is not None:
                payload["saved_ms"] = session.last_hit_saved_ms(cell_id)
            # A hit with no console on record may keep the cell's last one, so the
            # frame says what a resync or reopen shows.
            if result.cache_hit and not (result.stdout or result.stderr):
                payload["stdout"] = cell.console_stdout
                payload["stderr"] = cell.console_stderr
    await _broadcast_message(
        notebook_id,
        _make_message(
            MessageType.CELL_OUTPUT if result.success else MessageType.CELL_ERROR,
            next_notebook_sequence(notebook_id),
            cell_result_payload(result.success, payload),
            ts=ts,
        ),
    )


async def broadcast_presence(notebook_id: str, session: NotebookSession) -> None:
    """Send every connection on the session who is on it.

    Per connection, because each frame names the receiver's own identity in ``you``.
    """
    connections = _notebook_connections.get(notebook_id, [])
    if not connections:
        return
    principals = session.presence.snapshot()
    # A fresh sequence (clients dedupe on `seq`), allocated once: per-recipient
    # numbers would leave each client a gap the size of the audience.
    seq = next_notebook_sequence(notebook_id)
    for ws in list(connections):
        if await _closed_if_revoked(connections, ws):
            continue
        you = session.presence.principal_of(ws) or resolve_author()
        message = _make_message(
            MessageType.PRESENCE,
            seq,
            PresencePayload.model_validate({"principals": principals, "you": you}).model_dump(
                mode="json"
            ),
        )
        try:
            await ws.send_text(_json_encode(message))
        except Exception:
            logger.debug("Presence frame not delivered to a closing connection")


async def _handle_cell_focus(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    notebook_id: str,
) -> None:
    """Handle cell_focus: the cell this connection is on, or null."""
    cell_id = payload.get("cell_id")
    if cell_id is not None and session.notebook_state.get_cell(str(cell_id)) is None:
        return
    author = resolve_author(payload.get("author"))
    if session.presence.focus(websocket, author, cell_id):
        await broadcast_presence(notebook_id, session)
    cell = session.notebook_state.get_cell(str(cell_id)) if cell_id is not None else None
    if cell is not None:
        # A cell on a remote worker is likely to run soon: a pool can boot its machine now.
        prewarm.hint_in_background(
            session, [_effective_worker_name(session, cell.id, cell.source)], "focus"
        )


async def _closed_if_revoked(connections: list[WebSocket], websocket: WebSocket) -> bool:
    """Whether the socket's API key no longer validates; if so, stop sending to it and close it.

    Its receive loop then ends and runs the usual cleanup.
    """
    if not await _api_key_no_longer_valid(websocket, max_age=_API_KEY_RECHECK_SECONDS):
        return False
    logger.warning("ws_auth_failed reason=api_key_no_longer_valid")
    if websocket in connections:
        connections.remove(websocket)
    try:
        await websocket.close(code=1008, reason="Unauthorized")
    except Exception as exc:
        logger.debug("Could not close a socket whose key was revoked: %s", exc)
    return True


async def _broadcast_message(
    notebook_id: str,
    message: dict[str, Any],
    *,
    sender: WebSocket | None = None,
    to_others: dict[str, Any] | None = None,
) -> None:
    """Broadcast a message to all connected clients for a notebook.

    With ``to_others``, every connection but ``sender`` gets that message instead.
    """
    connections = _notebook_connections.get(notebook_id, [])
    if not connections:
        return

    message_text = _json_encode(message)
    others_text = message_text if to_others is None else _json_encode(to_others)
    disconnected = []

    # Copy: another coroutine can remove from the list during a send await,
    # which would skip the next client.
    for ws in list(connections):
        # A socket that only listens never hits the per-frame check in the receive loop.
        if await _closed_if_revoked(connections, ws):
            continue
        try:
            await ws.send_text(message_text if ws is sender else others_text)
        except Exception:
            disconnected.append(ws)

    for ws in disconnected:
        if ws in connections:
            connections.remove(ws)


# Live-mode cost gate: a downstream cell whose last run took longer stays
# STALE instead of auto-running on every control change. High enough that only
# batch-sized cells (long queries, training) are gated.
_LIVE_COST_THRESHOLD_MS = 30_000.0


async def _run_live_cascade(
    session: NotebookSession,
    widget_cell_id: str,
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Auto-run the cheap downstream cells after a @live widget change.

    Runs each stale transitive downstream cell in topological order in force mode
    (no upstream re-materialization). A cell over the cost threshold, or downstream
    of a skipped or failed one, stays STALE so an expensive tail does not re-run on
    every drag.
    """
    dag = session.dag
    if dag is None:
        return

    reachable: set[str] = set()
    queue = list(dag.cell_downstream.get(widget_cell_id, []))
    while queue:
        cid = queue.pop()
        if cid in reachable:
            continue
        reachable.add(cid)
        queue.extend(dag.cell_downstream.get(cid, []))

    # Decide targets before running any: each run's staleness recompute can
    # demote a not-yet-run sibling from STALE to IDLE, and it would be skipped.
    stale_targets = {
        cid
        for cid in reachable
        if (c := session.notebook_state.get_cell(cid)) is not None and c.status == CellStatus.STALE
    }

    blocked: set[str] = set()
    for cid in dag.topological_order:
        if cid not in stale_targets:
            continue
        if any(up in blocked for up in dag.cell_upstream.get(cid, [])):
            blocked.add(cid)  # a stale input can't be produced
            continue
        samples = session.execution_history.get(cid) or []
        if samples and (samples[-1].duration_ms or 0) > _LIVE_COST_THRESHOLD_MS:
            blocked.add(cid)  # too expensive to auto-run; leave it stale
            continue
        result = await execute_cell_and_broadcast(
            session, cid, execution_state, notebook_id, mode="force"
        )
        if result is None or not result.success:
            blocked.add(cid)


async def apply_widget_values(
    session: NotebookSession,
    cell_id: str,
    coerced: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> CellExecutionResult | None:
    """Set a widget's controls and re-materialize it, chaining the live cascade.

    Shared by the WebSocket handler and the MCP tool so both get the ``# @live``
    cascade. The caller must hold the execution reservation; values are written
    inside it, so an update refused as busy leaves the stored values unchanged.
    """
    from strata.notebook.annotations import parse_annotations
    from strata.notebook.runtime_state import persist_cell_widget_values

    cell = session.notebook_state.get_cell(cell_id)
    if cell is None:
        return None
    cell.widget_values = persist_cell_widget_values(session.path, cell_id, coerced)
    # force: cache-off, no upstream materialization (widgets have none).
    result = await execute_cell_and_broadcast(
        session, cell_id, execution_state, notebook_id, mode="force"
    )
    if parse_annotations(cell.source, cell.language).live:
        await _run_live_cascade(session, cell_id, execution_state, notebook_id)
    return result


async def _handle_widget_update(
    websocket: WebSocket,
    session: NotebookSession,
    payload: dict[str, Any],
    execution_state: NotebookExecutionState,
    notebook_id: str,
) -> None:
    """Handle widget_update: persist values, re-run the widget cell, flag downstream.

    A value change is an upstream artifact change: the widget cell re-runs in force
    mode and downstream cells go stale for the user to run.
    """
    cell_id = payload.get("cell_id")
    values = payload.get("values")
    if not cell_id or not isinstance(values, dict):
        await _send_error_message(
            websocket, execution_state.next_sequence(), "Missing cell_id or values"
        )
        return

    cell = session.notebook_state.get_cell(cell_id)
    if cell is None or cell.language != CellLanguage.WIDGET:
        await _send_error_message(
            websocket, execution_state.next_sequence(), f"Cell {cell_id} is not a widget cell"
        )
        return

    from strata.notebook.widget_analyzer import analyze_widget_cell, coerce_widget_values

    coerced = coerce_widget_values(analyze_widget_cell(cell.source).descriptors, values)
    if not coerced:
        await _send_error_message(
            websocket, execution_state.next_sequence(), "No valid widget values in update"
        )
        return

    author = resolve_author()
    async with execution_state.control_lock:
        busy_cell = None
        if execution_state.widget_cell == cell_id and execution_state.widget_author == author:
            # This widget's own update is running: the newest value wins once it ends.
            execution_state.widget_pending.update(coerced)
            return
        if execution_state.active_task() is not None or (
            execution_state.running_cell or execution_state.requested_cell
        ):
            busy_cell = execution_state.running_cell or execution_state.requested_cell
        else:
            execution_state.requested_cell = cell_id
            execution_state.widget_cell = cell_id
            execution_state.widget_author = author
    if busy_cell is not None:
        await _send_busy_refusal(
            websocket,
            next_notebook_sequence(notebook_id),
            busy_cell,
            cell_id,
            widget_values=dict(cell.widget_values),
        )
        return

    async def _operation() -> None:
        values = coerced
        try:
            while values:
                await apply_widget_values(session, cell_id, values, execution_state, notebook_id)
                async with execution_state.control_lock:
                    values, execution_state.widget_pending = execution_state.widget_pending, {}
                    if not values:
                        execution_state.widget_cell = None
        finally:
            # Stopped with a move still waiting: no lock, a cancelled task must not wait.
            dropped, execution_state.widget_pending = execution_state.widget_pending, {}
            execution_state.widget_cell = None
            if dropped:
                await _broadcast_widget_not_applied(session, cell_id, notebook_id)

    scheduled = await _schedule_execution(
        websocket,
        execution_state,
        notebook_id,
        cell_id,
        _operation,
    )
    if not scheduled:
        async with execution_state.control_lock:
            dropped, execution_state.widget_pending = execution_state.widget_pending, {}
            execution_state.widget_cell = None
        if dropped:
            await _broadcast_widget_not_applied(session, cell_id, notebook_id)
        await _release_execution_request(execution_state, cell_id)


async def _broadcast_widget_not_applied(
    session: NotebookSession, cell_id: str, notebook_id: str
) -> None:
    """Tell every client a widget's waiting move was dropped, with the values it keeps."""
    cell = session.notebook_state.get_cell(cell_id)
    await _broadcast_message(
        notebook_id,
        _make_message(
            MessageType.ERROR,
            next_notebook_sequence(notebook_id),
            error_payload(
                "The widget's newest value was not applied: its run stopped first.",
                code="widget_not_applied",
                cell_id=cell_id,
                widget_values=dict(cell.widget_values) if cell is not None else {},
            ),
        ),
    )


# --- C->S dispatch registry ---
# Handlers declare only the dispatch args they consume; the loop passes those
# as kwargs (as FastAPI does). At module bottom so every handler exists.

_DISPATCH_FIELDS = frozenset({"websocket", "session", "payload", "execution_state", "notebook_id"})

_C2SHandler = Callable[..., Awaitable[None]]

_C2S_HANDLERS: dict[str, _C2SHandler] = {
    MessageType.CELL_EXECUTE: _handle_cell_execute,
    MessageType.CELL_EXECUTE_CASCADE: _handle_cell_execute_cascade,
    MessageType.CELL_EXECUTE_FORCE: _handle_cell_execute_force,
    MessageType.CELL_EXECUTE_RERUN: _handle_cell_execute_rerun,
    MessageType.CELL_CANCEL: _handle_cell_cancel,
    MessageType.NOTEBOOK_RUN_ALL: _handle_notebook_run_all,
    MessageType.NOTEBOOK_RERUN_ALL: _handle_notebook_rerun_all,
    MessageType.CELL_SOURCE_UPDATE: _handle_cell_source_update,
    MessageType.CELL_FOCUS: _handle_cell_focus,
    MessageType.READ_CONFIRM: _handle_read_confirm,
    MessageType.CELL_RUN_TESTS: _handle_cell_run_tests,
    MessageType.NOTEBOOK_SYNC: _handle_notebook_sync,
    MessageType.IMPACT_PREVIEW_REQUEST: _handle_impact_preview_request,
    MessageType.PROFILING_REQUEST: _handle_profiling_request,
    MessageType.INSPECT_OPEN: _handle_inspect_open,
    MessageType.INSPECT_EVAL: _handle_inspect_eval,
    MessageType.INSPECT_CLOSE: _handle_inspect_close,
    MessageType.DEPENDENCY_ADD: _handle_dependency_add,
    MessageType.DEPENDENCY_REMOVE: _handle_dependency_remove,
    MessageType.VARIANT_SET_ACTIVE: _handle_variant_set_active,
    MessageType.VARIANT_ADD: _handle_variant_add,
    MessageType.WIDGET_UPDATE: _handle_widget_update,
}


@cache
def _handler_args(handler: _C2SHandler) -> tuple[str, ...]:
    """Return the dispatch arg names this handler declares (cached per handler)."""
    return tuple(inspect.signature(handler).parameters)


# An unknown param name is a typo: fail at import, not at request time.
for _msg_type, _handler in _C2S_HANDLERS.items():
    _unknown = set(_handler_args(_handler)) - _DISPATCH_FIELDS
    if _unknown:
        _name = getattr(_handler, "__name__", repr(_handler))
        raise RuntimeError(
            f"Handler {_name} for {_msg_type!r} declares unknown "
            f"dispatch arg(s): {sorted(_unknown)}. "
            f"Available: {sorted(_DISPATCH_FIELDS)}"
        )
del _msg_type, _handler, _unknown
