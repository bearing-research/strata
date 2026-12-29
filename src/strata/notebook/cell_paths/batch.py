"""Run All's batch path: a sequence of cells in one harness subprocess."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import anyio

from strata.auth.run_tokens import extend_run_token
from strata.notebook import console_relay, runs
from strata.notebook.cell_paths.context import (
    _ARTIFACT_EXT_BY_CONTENT_TYPE,
    STORE_FAILED,
    OutputNotSaved,
    cell_timeout_message,
)
from strata.notebook.cell_paths.context import artifact_content_type as _artifact_content_type
from strata.notebook.cell_paths.context import no_interpreter_message as _no_interpreter_message
from strata.notebook.cell_paths.module_export import write_module_export_outputs
from strata.notebook.dag import upstream_that_failed
from strata.notebook.env import moved_input
from strata.notebook.execution_result import hit_console
from strata.notebook.graph import analysis_with
from strata.notebook.harness_env import in_environment
from strata.notebook.harness_user import (
    LocalExecutionRefused,
    UnsafeRunFile,
    hand_over,
    identity_env,
    resolve_harness_user,
    spawn_kwargs,
    write_run_file,
)
from strata.notebook.immutability import MutationWarning
from strata.notebook.lifeline import lifeline_handoff
from strata.notebook.models import CellOutput
from strata.notebook.mounts import moved_key, moved_line, moved_parts
from strata.notebook.process_tree import (
    SUBPROCESS_LINE_LIMIT,
    ended_early_message,
    is_a_deadline,
    subprocess_kwargs_for_new_group,
    terminate_subprocess_tree,
)
from strata.notebook.provenance import injected_stem, safe_filename_stem
from strata.notebook.read_audit import ReadFinding
from strata.notebook.run_dirs import run_directory
from strata.notebook.run_scope import RunScope, in_thread
from strata.notebook.table_writes import TableWriteError
from strata.notebook.team_store import TeamPull

if TYPE_CHECKING:
    from strata.notebook.artifact_integration import PendingFinal
    from strata.notebook.executor import _CellProvenance
    from strata.notebook.executor_host import ExecutorHost

logger = logging.getLogger(__name__)

# How long a harness whose pipe broke is given to be reaped, so its end can be named.
_DIED_WAIT_SECONDS = 5.0


REWIRED = (
    "A cell this one reads from was deleted or changed while Run All was running, so it "
    "did not run. Run it again."
)


@dataclass(kw_only=True)
class BatchCellResult:
    """Per-cell outcome inside a batched run-all execution."""

    cell_id: str
    status: str  # "ok" | "cache_hit" | "cell_error" | "persist_failed" | "not_run"
    error: str | None = None
    traceback: str | None = None
    traceback_full: str | None = None
    stdout: str = ""
    stderr: str = ""
    # Enough payload for ws._execute_run_all to fan out cell_output frames without going
    # back to the harness or the store.
    outputs: dict[str, Any] = field(default_factory=dict)
    display_outputs: list[dict[str, Any]] = field(default_factory=list)
    cache_hit: bool = False
    mutation_warnings: list[MutationWarning] = field(default_factory=list)
    read_audit: list[ReadFinding] = field(default_factory=list)
    # None when the cell's time is unknown (it never started, or was killed): not 0,
    # which would price its later cache hits at nothing.
    duration_ms: float | None = None
    # Set on a hit the team store served; ws prices the hit from it.
    team_pull: TeamPull | None = None
    replaces_console: bool = False
    hit_run_ms: int = 0
    # The harness it ran in (``run_all.run_batch``): a reader in the same one got the
    # values themselves.
    batch: str | None = None


@dataclass(kw_only=True)
class BatchExecutionResult:
    """Outcome of one ``CellExecutor.execute_batch``: which cells still need single-cell runs."""

    cell_results: list[BatchCellResult]
    completed: bool  # True if batch_end with reason=complete
    failed_cell_id: str | None = None
    end_reason: str = "complete"  # "complete" | "cell_error" | "persist_failed" | "subprocess_died"


@dataclass(frozen=True)
class BatchKeyed:
    """A batched cell keyed at its cache check: its key, and the table snapshots it is
    keyed on and reads."""

    provenance: _CellProvenance
    table_manifest: dict[str, dict[str, Any]]


@dataclass(kw_only=True)
class BatchInputs:
    """The inputs a batch's harness holds, staged as a cell that runs first reads them:
    a hit no running cell reads after costs its key check alone."""

    # Server-owned: a harness user can read it, never write it.
    directory: Path
    # Read by a harness user, which never owns it: made readable whatever the umask, each
    # file a link to the session's one read-only copy (``shared_blob``).
    other_user: bool
    # Links to the store's files where a single run's inputs are (``load_input_blobs``).
    link: bool
    # Batch cells whose code ran: the harness holds what they bound.
    ran: set[str] = field(default_factory=set)
    # (cell, variable) the harness was sent.
    staged: set[tuple[str, str]] = field(default_factory=set)
    # Each cell's inputs by the cell that gives them, as the batch started: what the
    # harness binds, whatever the notebook is edited to meanwhile.
    wired: dict[str, dict[str, set[str]]] = field(default_factory=dict)


@dataclass(frozen=True)
class BatchContext:
    """What a batch's run asks of the executor, and nothing else."""

    harness_path: Path
    harness_env: Callable[..., dict[str, str] | None]
    harness_fields: Callable[..., dict[str, Any]]
    run_token: Callable[..., Any]
    key_cell: Callable[[str, str], Awaitable[BatchKeyed | str]]
    mount_cell: Callable[
        [_CellProvenance], Awaitable[tuple[_CellProvenance, dict[str, dict[str, str]]] | str]
    ]
    canonical_output: Callable[..., Any]
    input_refs: Callable[[str], dict[str, str]]
    moved: Callable[[str], tuple[dict[str, int | None], dict[str, int]]]
    promote_reverted_outputs: Callable[..., int | None]
    restore_gone_tables: Callable[[str, str], Awaitable[str | None]]
    promote_reverted_leaf: Callable[..., Any]
    pull_from_team_store: Callable[..., Awaitable[Any]]
    push_to_team_store: Callable[..., Awaitable[None]]
    store_outputs: Callable[..., Awaitable[bool]]
    # Where a run whose files the store takes keeps them (``run_dir_parent``).
    run_dir_parent: Callable[[], Path]
    store_console_outputs: Callable[..., Any]
    store_display_outputs: Callable[..., Any]
    write_input_file: Callable[..., Path | None]


async def _drain_stream(stream: asyncio.StreamReader) -> bytes:
    """Read ``stream`` until EOF, so chatty native code cannot fill the pipe, and return its end."""
    tail = b""
    while True:
        chunk = await stream.read(4096)
        if not chunk:
            return tail
        tail = (tail + chunk)[-4096:]


def _died_mid_cell(
    proc: Any, cell_results: dict[str, BatchCellResult], watchdog_state: dict[str, Any]
) -> tuple[str, str | None]:
    """A harness that died on its own: the cell it was on, if its result is not in, stays
    ``not_run`` as ``failed_cell_id``, for Run All to run alone: most likely the OOM
    killer ended it, over the batch's whole namespace, which that cell alone may fit in."""
    cell_id = watchdog_state["active_cell_id"]
    if cell_id is None or cell_results[cell_id].status != "not_run":
        cell_id = None
    logger.warning(
        "A batch's harness ended during cell %s: %s",
        cell_id,
        ended_early_message(proc.returncode),
    )
    return "subprocess_died", cell_id


def _refused_batch(cell_specs: list[dict[str, Any]], error: str) -> BatchExecutionResult:
    """A batch result for cells this session would not start, each with *error*."""
    return BatchExecutionResult(
        cell_results=[
            BatchCellResult(cell_id=spec["cell_id"], status="cell_error", error=error)
            for spec in cell_specs
        ],
        completed=False,
        failed_cell_id=cell_specs[0]["cell_id"] if cell_specs else None,
        end_reason="cell_error",
    )


def _shown(watchdog_state: dict[str, Any]) -> tuple[str, str]:
    """The active cell's stdout and stderr as far as they were shown."""
    console = watchdog_state["console"]
    shown = console.received() if console is not None else {}
    return shown.get("stdout", ""), shown.get("stderr", "")


async def _served_with_an_error(
    proc: Any,
    exc: Exception,
    cell_results: dict[str, BatchCellResult],
    watchdog_state: dict[str, Any],
    on_cell_event: Callable[[BatchCellResult], Awaitable[None]] | None,
) -> tuple[str, str | None]:
    """Stop a batch whose serving raised, and fail the cell it was on with *exc*.

    Returned as a failed batch, so Run All's policy runs the cells after it; raised, it
    would leave that cell running and end Run All. A harness that is gone fails no cell:
    the batch ends as one that died (``_died_mid_cell``).
    """
    watchdog_state["stopped"] = True
    if isinstance(exc, (BrokenPipeError, ConnectionResetError)):
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), _DIED_WAIT_SECONDS)
        await terminate_subprocess_tree(proc)
        return _died_mid_cell(proc, cell_results, watchdog_state)
    logger.exception("Serving a batch failed; stopping its harness")
    error = f"Execution failed: {exc}"
    await terminate_subprocess_tree(proc)
    cell_id = watchdog_state["active_cell_id"]
    if cell_id is None or cell_results[cell_id].status != "not_run":
        # Between cells, or after the cell's result was recorded (its outputs may be
        # stored): the batch ends as a harness that died.
        return "subprocess_died", None
    stdout, stderr = _shown(watchdog_state)
    failed = BatchCellResult(
        cell_id=cell_id, status="cell_error", error=error, stdout=stdout, stderr=stderr
    )
    cell_results[cell_id] = failed
    if on_cell_event is not None:
        try:
            await on_cell_event(failed)
        except Exception:
            # What failed may be this callback; the batch's result still says it.
            logger.exception("Could not report cell %s failed", cell_id)
    return "cell_error", cell_id


async def run_batch(
    host: ExecutorHost,
    context: BatchContext,
    cell_specs: list[dict[str, Any]],
    *,
    use_cache: bool,
    batch_timeout_seconds: float,
    cell_timeout_seconds: float,
    on_cell_event: Callable[[BatchCellResult], Awaitable[None]] | None = None,
    on_cell_start: Callable[[str], Awaitable[None]] | None = None,
) -> BatchExecutionResult:
    """Run a sequence of cells in one harness subprocess (see ``execute_batch``)."""
    # As in single-cell: no interpreter, no run.
    venv_python = host.venv_python
    if venv_python is None:
        return _refused_batch(cell_specs, _no_interpreter_message(host))

    try:
        harness_user = resolve_harness_user()
    except LocalExecutionRefused as exc:
        # The run-all dispatcher doesn't batch on a refusing host (single-cell still serves
        # cache hits), so only a direct batch call gets here.
        return _refused_batch(cell_specs, str(exc))

    # Outputs are renamed into the store only when cells run as this server's user, as in
    # single-cell; then the batch's files sit beside the store's blobs.
    consume_files = harness_user is None
    dir_scope = ExitStack()
    batch_tmpdir = (
        dir_scope.enter_context(run_directory(context.run_dir_parent()))
        if consume_files
        else Path(
            tempfile.mkdtemp(
                prefix=f"strata_batch_{uuid.uuid4().hex[:8]}_",
                dir=str(host.path / ".strata"),
            )
        )
    )
    manifest_path = batch_tmpdir / "batch_manifest.json"
    if consume_files:
        inputs_dir = batch_tmpdir / "__inputs__"
        inputs_dir.mkdir()
    else:
        # Not handed over: a cell could change an input in its own directory, or plant a
        # link the server would write through.
        inputs_dir = Path(tempfile.mkdtemp(prefix="strata_inputs_", dir=str(host.path / ".strata")))
        dir_scope.callback(shutil.rmtree, inputs_dir, True)
        inputs_dir.chmod(0o755)
    inputs = BatchInputs(
        directory=inputs_dir,
        other_user=not consume_files,
        link=consume_files and os.name != "nt",
    )

    # Pipe pairs: frame_r/w (harness -> parent), resp_r/w (parent -> harness), made in the
    # try below, whose finally removes the directory.
    frame_r = frame_w = resp_r = resp_w = -1

    cell_results: dict[str, BatchCellResult] = {}
    for spec in cell_specs:
        cell_results[spec["cell_id"]] = BatchCellResult(
            cell_id=spec["cell_id"],
            status="not_run",
        )

    completed = False
    failed_cell_id: str | None = None

    with ExitStack() as token_scope:
        try:
            frame_r, frame_w = os.pipe()
            resp_r, resp_w = os.pipe()
            # Leaving the scope by any exception, cancellation included, stops the
            # harness's process tree and its drains before the files below go: none may
            # leave the user's code running, unreaped.
            async with RunScope("Batch execution") as scope:
                # One token for the batch: Run All acts as whoever started it, and each
                # cell's scans count under it by cell id.
                run_token = token_scope.enter_context(context.run_token(batch_timeout_seconds))
                inputs.wired = {
                    spec["cell_id"]: batch_cell_wiring(host, spec["cell_id"], spec["source"])
                    for spec in cell_specs
                }
                manifest = {
                    "cells": [
                        {**spec, "inputs": sorted(set().union(*wired.values()))}
                        for spec, wired in zip(cell_specs, inputs.wired.values(), strict=True)
                    ],
                    **await in_thread(context.harness_fields),
                }
                manifest["run_token_on_stdin"] = True
                manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

                lifeline_fds, lifeline_vars = lifeline_handoff()
                env = in_environment(
                    identity_env(
                        context.harness_env(
                            {
                                "STRATA_BATCH_FRAME_FD": str(frame_w),
                                "STRATA_BATCH_RESP_FD": str(resp_r),
                                "STRATA_BATCH_OUTPUT_DIR": str(batch_tmpdir),
                                **lifeline_vars,
                            }
                        ),
                        harness_user,
                        host.path,
                    ),
                    venv_python,
                )
                await in_thread(hand_over, batch_tmpdir, harness_user)

                # New process group so a timeout SIGKILL reaches every descendant. Mirrors
                # _run_harness.
                proc = scope.own(
                    await asyncio.create_subprocess_exec(
                        str(venv_python),
                        "-P",  # as run_harness: no shadowing by this package's modules
                        str(context.harness_path),
                        "--batch",
                        str(manifest_path),
                        env=env,
                        pass_fds=(frame_w, resp_r, *lifeline_fds),
                        stdin=asyncio.subprocess.PIPE if run_token is not None else None,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                        cwd=str(host.path),
                        **spawn_kwargs(harness_user),
                        **subprocess_kwargs_for_new_group(),
                    )
                )

                if run_token is not None:
                    assert proc.stdin is not None
                    proc.stdin.write(f"{run_token}\n".encode())
                    proc.stdin.close()

                # Close the parent's copies of harness-side fds so EOF detection works on exit.
                os.close(frame_w)
                os.close(resp_r)
                frame_w = -1  # mark already-closed for finally
                resp_r = -1

                # Drain stdout/stderr concurrently to prevent pipe-buffer deadlock (no per-cell
                # attribution).
                assert proc.stdout is not None
                assert proc.stderr is not None
                stdout_task = scope.start(_drain_stream(proc.stdout))
                stderr_task = scope.start(_drain_stream(proc.stderr))

                # The default 64 KiB limit would make readline() raise on any frame embedding a big
                # stdout capture or display payload, aborting the batch.
                loop = asyncio.get_running_loop()
                frame_reader = asyncio.StreamReader(limit=SUBPROCESS_LINE_LIMIT, loop=loop)
                frame_protocol = asyncio.StreamReaderProtocol(frame_reader, loop=loop)
                frame_file = os.fdopen(frame_r, "rb")
                frame_r = -1  # ownership transferred to file
                await loop.connect_read_pipe(lambda: frame_protocol, frame_file)

                # Sync os.write: the kernel pipe buffer absorbs our small JSON responses.
                resp_w_fd = resp_w
                resp_w = -1  # ownership transferred

                def send_response(payload: dict) -> None:
                    line = (json.dumps(payload) + "\n").encode("utf-8")
                    os.write(resp_w_fd, line)

                # Per-cell watchdog, integrated into the service loop's readline via wait_for (no
                # separate task). On timeout the loop records the cell and SIGKILLs the harness;
                # readline then returns "" and the loop exits. Cells with explicit timeouts aren't
                # batchable, so the default applies to every cell.
                watchdog_state: dict[str, Any] = {
                    "active_cell_id": None,
                    "active_started_at": None,
                    "active_timeout": cell_timeout_seconds,
                    "timed_out": False,
                    "timeout_cell_id": None,
                    # What the active cell printed so far: all there is if it is killed.
                    "console": None,
                    "proc": proc,
                }

                try:
                    async with asyncio.timeout(batch_timeout_seconds) as deadline:

                        def hold() -> Callable[[], None]:
                            """Stop the deadline; the call returned starts it again."""
                            when = deadline.when()
                            began = loop.time()
                            deadline.reschedule(None)

                            def release() -> None:
                                held = loop.time() - began
                                if when is not None:
                                    deadline.reschedule(when + held)
                                if run_token is not None:
                                    extend_run_token(run_token, held)

                            return release

                        # The parent's time (a cell's mounts downloading, say) is not the
                        # cells': ``_serviced`` holds the deadline through it.
                        watchdog_state["hold_deadline"] = hold
                        end_reason, failed_cell_id = await batch_service_loop(
                            host,
                            context,
                            frame_reader,
                            send_response,
                            cell_results,
                            batch_tmpdir,
                            # Sources frozen at partition time: ``cell.source`` can change under a
                            # running batch, and hashing it would file outputs under the edit's key.
                            executed_sources={
                                str(spec.get("cell_id", "")): str(spec.get("source", ""))
                                for spec in cell_specs
                            },
                            # Each cell's key, as its cache check prepared it, for its persist.
                            provenance={},
                            use_cache=use_cache,
                            inputs=inputs,
                            on_cell_event=on_cell_event,
                            on_cell_start=on_cell_start,
                            watchdog_state=watchdog_state,
                            consume_files=consume_files,
                        )
                    completed = end_reason == "complete"
                except Exception as exc:
                    completed = False
                    if isinstance(exc, TimeoutError) and is_a_deadline(exc):
                        # SIGTERM the whole tree; proc.kill() alone would leak user-spawned
                        # children.
                        watchdog_state["stopped"] = True
                        await terminate_subprocess_tree(proc)
                        end_reason = "subprocess_died"
                    else:
                        # The OS's ETIMEDOUT (a store on NFS) among them.
                        end_reason, failed_cell_id = await _served_with_an_error(
                            proc, exc, cell_results, watchdog_state, on_cell_event
                        )
                finally:
                    # Close the response fd so a still-live harness sees EOF.
                    try:
                        os.close(resp_w_fd)
                    except OSError:
                        pass

                # A watchdog kill ends the loop as "subprocess_died"; override with the timeout
                # details so the dispatcher sees which cell hung.
                if watchdog_state["timed_out"] and watchdog_state["timeout_cell_id"]:
                    timed_out_id = watchdog_state["timeout_cell_id"]
                    stdout, stderr = _shown(watchdog_state)
                    timed_out_result = BatchCellResult(
                        cell_id=timed_out_id,
                        status="cell_error",
                        error=cell_timeout_message(watchdog_state["active_timeout"]),
                        stdout=stdout,
                        stderr=stderr,
                    )
                    cell_results[timed_out_id] = timed_out_result
                    if on_cell_event is not None:
                        await on_cell_event(timed_out_result)
                    end_reason = "cell_timeout"
                    failed_cell_id = timed_out_id
                    completed = False
                elif end_reason == "subprocess_died" and not watchdog_state.get("stopped"):
                    await proc.wait()
                    end_reason, failed_cell_id = _died_mid_cell(proc, cell_results, watchdog_state)

                await proc.wait()
                _, stderr_end = await asyncio.gather(
                    stdout_task, stderr_task, return_exceptions=True
                )
                if end_reason == "subprocess_died" and isinstance(stderr_end, bytes) and stderr_end:
                    logger.warning(
                        "That harness's stderr ended with:\n%s",
                        stderr_end.decode("utf-8", errors="replace"),
                    )
        finally:
            for fd in (frame_w, resp_r, frame_r, resp_w):
                if fd >= 0:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            shutil.rmtree(batch_tmpdir, ignore_errors=True)
            dir_scope.close()

    return BatchExecutionResult(
        cell_results=list(cell_results.values()),
        completed=completed,
        failed_cell_id=failed_cell_id,
        end_reason=end_reason,
    )


async def _discard(finals: list[PendingFinal]) -> None:
    """Fail staged outputs, all of them whatever cancels arrive meanwhile."""
    if finals:
        await in_thread(lambda: [pending.discard() for pending in finals])


async def _through_cancels(task: asyncio.Future[None]) -> None:
    """Wait for *task* to end, through cancels too; one that came is raised after."""
    cancel: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.wait([task])
        except asyncio.CancelledError as exc:
            cancel = exc
    if cancel is not None:
        raise cancel


async def batch_service_loop(
    host: ExecutorHost,
    context: BatchContext,
    frame_reader: asyncio.StreamReader,
    send_response: Callable[[dict], None],
    cell_results: dict[str, BatchCellResult],
    batch_tmpdir: Path,
    *,
    executed_sources: dict[str, str],
    provenance: dict[str, _CellProvenance],
    use_cache: bool,
    inputs: BatchInputs,
    on_cell_event: Callable[[BatchCellResult], Awaitable[None]] | None = None,
    on_cell_start: Callable[[str], Awaitable[None]] | None = None,
    watchdog_state: dict[str, Any] | None = None,
    consume_files: bool = False,
) -> tuple[str, str | None]:
    """Read frames and service requests until ``batch_end``.

    Returns ``(end_reason, failed_cell_id)``. ``on_cell_event`` is awaited
    after each ``BatchCellResult`` is recorded, ``on_cell_start`` on each
    ``cell_start``.

    A persisted cell's outputs are finalized off the harness's path (#1717): it goes on
    to the next cell while they are hashed and made durable, in order, and each cell's
    result is recorded once its outputs are current. When a cell's cannot be finalized,
    the cells that read it, which ran on a value never kept, keep nothing and stay
    ``not_run`` (Run All blocks them); the others are kept, as they ran once.
    """
    active_cell_id: str | None = None
    end_reason = "subprocess_died"
    failed_cell_id: str | None = None
    team_pulls: dict[str, TeamPull] = {}
    # Parent-side fields of a hit's console record, by cell: what the harness does not echo.
    hit_consoles: dict[str, dict[str, Any]] = {}

    # Cells whose code started (a cache miss) and has not ended (``runs``).
    running: set[str] = set()

    # Each cell's result, recorded in batch order once the outputs before it are final.
    settled: asyncio.Task[None] | None = None
    # The cells whose outputs could not be finalized, in order.
    unsettled: list[str] = []
    # Those and the cells that read them: what the store does not keep.
    lost: set[str] = set()
    # The wiring the batch runs: an edit meanwhile builds another DAG.
    dag = host.dag
    # Stopped: the settles left are not offered to the team (a push may be slow).
    stopping = False
    # One harness runs one cell at a time, so its console has one address.
    relay_id = f"batch-{uuid.uuid4().hex}"

    async def _settle(
        cell_id: str,
        result: BatchCellResult,
        finals: list[PendingFinal] | None,
        kept: Callable[[bool], Awaitable[None]] | None,
    ) -> None:
        if finals is not None and upstream_that_failed(dag, cell_id, lost) is not None:
            # It ran on a value never kept: none of its outputs is.
            await _discard(finals)
            lost.add(cell_id)
            return
        for pending in finals or []:
            if not await anyio.to_thread.run_sync(pending.finish):
                unsettled.append(cell_id)
                lost.add(cell_id)
                result = BatchCellResult(
                    cell_id=cell_id,
                    status="persist_failed",
                    error=STORE_FAILED,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    mutation_warnings=result.mutation_warnings,
                    read_audit=result.read_audit,
                    duration_ms=result.duration_ms,
                )
                break
        else:
            if kept is not None:
                try:
                    await kept(not stopping)
                except Exception:
                    # Its outputs are final: it ran, whatever its records say.
                    logger.exception("Could not record the run of cell %s", cell_id)
        cell_results[cell_id] = result
        if on_cell_event is not None:
            await on_cell_event(result)

    def _then(
        cell_id: str,
        result: BatchCellResult,
        finals: list[PendingFinal] | None,
        kept: Callable[[bool], Awaitable[None]] | None = None,
    ) -> None:
        nonlocal settled
        before = settled

        async def step() -> None:
            if before is not None:
                await before
            try:
                await _settle(cell_id, result, finals, kept)
            except Exception:
                # The cells after it still settle.
                logger.exception("Could not settle the outputs of cell %s", cell_id)

        settled = asyncio.ensure_future(step())

    async def _record(
        cell_id: str,
        result: BatchCellResult,
        finals: list[PendingFinal] | None = None,
        kept: Callable[[bool], Awaitable[None]] | None = None,
    ) -> None:
        """*finals*: a persisted run's outputs (it may store none), not a hit or a failure;
        *kept*: what it records once they are final."""
        if cell_id in running:
            running.discard(cell_id)
            # The result has the whole console: nothing of it is shown after that.
            console_relay.unregister(relay_id)
            # Before the result is applied: a cell after this one keys on the run's end.
            await runs.mint_after(host.path, cell_id)
        _then(cell_id, result, finals, kept)

    async def _serviced[T](request: Awaitable[T]) -> T:
        """Await the parent's answer to a harness request off the cell's clock.

        The time is the parent's (cache lookup, a cell's mounts, store write), so the
        window start moves forward by it and the batch's deadline waits it out;
        otherwise a slow cache check under load times out a cell whose code has not
        started.
        """
        began = time.time()
        hold = watchdog_state.get("hold_deadline") if watchdog_state is not None else None
        release = hold() if hold is not None else None
        try:
            return await request
        finally:
            if release is not None:
                release()
            if watchdog_state is not None and watchdog_state.get("active_started_at"):
                watchdog_state["active_started_at"] += time.time() - began

    async def _abort_oversized_frame() -> None:
        # A frame exceeded even SUBPROCESS_LINE_LIMIT. Terminate the harness tree (or it
        # leaks) and let the loop exit as subprocess_died.
        logger.error(
            "Batch harness emitted a frame over the %d-byte line limit; aborting the batch",
            SUBPROCESS_LINE_LIMIT,
        )
        if watchdog_state is not None:
            watchdog_state["stopped"] = True
            try:
                await terminate_subprocess_tree(watchdog_state["proc"])
            except Exception:
                logger.exception("Failed terminating batch harness after oversized frame")

    try:
        while True:
            # Cap readline at the active cell's remaining timeout; on expiry, SIGKILL the
            # harness, record cell_error and exit.
            if watchdog_state is not None and watchdog_state.get("active_started_at"):
                # Set whenever active_started_at is; cast for the type checker.
                started = cast(float, watchdog_state["active_started_at"])
                timeout = cast(float, watchdog_state["active_timeout"])
                remaining = timeout - (time.time() - started)
                if remaining <= 0:
                    watchdog_state["timed_out"] = True
                    watchdog_state["timeout_cell_id"] = watchdog_state["active_cell_id"]
                    try:
                        await terminate_subprocess_tree(watchdog_state["proc"])
                    except Exception:
                        logger.exception("Failed terminating batch harness after a timeout")
                    break
                try:
                    line = await asyncio.wait_for(frame_reader.readline(), timeout=remaining)
                except TimeoutError:
                    watchdog_state["timed_out"] = True
                    watchdog_state["timeout_cell_id"] = watchdog_state["active_cell_id"]
                    try:
                        await terminate_subprocess_tree(watchdog_state["proc"])
                    except Exception:
                        logger.exception("Failed terminating batch harness after a timeout")
                    break
                except ValueError:
                    await _abort_oversized_frame()
                    break
            else:
                try:
                    line = await frame_reader.readline()
                except ValueError:
                    await _abort_oversized_frame()
                    break
            if not line:
                # Pipe closed without batch_end: the subprocess died.
                break
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                logger.warning("Batch harness emitted unparseable frame: %r", line[:200])
                continue

            ftype = frame.get("type")
            payload = frame.get("payload") or {}

            if ftype == "cell_start":
                active_cell_id = payload.get("cell_id")
                if watchdog_state is not None:
                    watchdog_state["console"] = None
                # Before the watchdog window opens: the announcement is the parent's time.
                if on_cell_start is not None and active_cell_id:
                    await on_cell_start(active_cell_id)
                # Watchdog window: from cell_start until a completion frame (cache_hit output,
                # cell_error, or persist).
                if watchdog_state is not None and active_cell_id:
                    watchdog_state["active_cell_id"] = active_cell_id
                    watchdog_state["active_started_at"] = time.time()
            elif ftype == "cache_check":
                response = await _serviced(
                    batch_service_cache_check(
                        host,
                        context,
                        payload.get("cell_id", ""),
                        batch_tmpdir,
                        executed_sources=executed_sources,
                        provenance=provenance,
                        use_cache=use_cache,
                        inputs=inputs,
                    )
                )
                cell_id_check = payload.get("cell_id", "")
                if cell_id_check and not response.get("cache_hit") and "error" not in response:
                    # A miss: its code starts now. A hit or a refusal runs none (``runs``).
                    await _serviced(runs.mint(host.path, cell_id_check))
                    running.add(cell_id_check)
                    inputs.ran.add(cell_id_check)
                    console = console_relay.register(relay_id, host.id, cell_id_check)
                    if watchdog_state is not None:
                        watchdog_state["console"] = console
                # Parent-side only: the harness has no use for it and it isn't JSON.
                team_pull = response.pop("team_pull", None)
                if team_pull is not None:
                    team_pulls[payload.get("cell_id", "")] = team_pull
                hit_consoles[payload.get("cell_id", "")] = {
                    "replaces_console": response.pop("replaces_console", False),
                    "hit_run_ms": response.pop("hit_run_ms", 0),
                    "read_audit": response.pop("read_audit", []),
                    "mutation_warnings": response.pop("mutation_warnings", []),
                }
                # Answered once here instead of at each cache-check return; the cell's ambient
                # client needs it to name what it promotes.
                response["input_uris"] = upstream_artifact_uris(
                    host, context, payload.get("cell_id", "")
                )
                send_response(response)
            elif ftype == "console":
                console_relay.feed(relay_id, payload["stream"], payload["text"])
            elif ftype == "persist":
                finals: list[PendingFinal] = []
                try:
                    response = await _serviced(
                        batch_service_persist(
                            host,
                            context,
                            payload,
                            batch_tmpdir,
                            executed_sources=executed_sources,
                            provenance=provenance,
                            consume_files=consume_files,
                            finals=finals,
                        )
                    )
                except BaseException:
                    # Staged and not recorded: nothing else would finish or fail them.
                    await _discard(finals)
                    raise
                cell_id_pl = payload["cell_id"]
                # Parent-side only: not for the harness.
                kept = response.pop("kept", None)
                if response.get("ok"):
                    # What was stored, as single-cell does: the harness's metadata names files
                    # with no artifact behind them, and a failed display store is an empty list.
                    display_outputs = response["display_outputs"]
                    await _record(
                        cell_id_pl,
                        BatchCellResult(
                            cell_id=cell_id_pl,
                            status="ok",
                            stdout=payload.get("stdout", ""),
                            stderr=payload.get("stderr", ""),
                            outputs=payload.get("outputs") or {},
                            display_outputs=display_outputs,
                            mutation_warnings=payload.get("mutation_warnings") or [],
                            read_audit=payload.get("read_audit") or [],
                            duration_ms=payload.get("duration_ms"),
                        ),
                        finals,
                        kept,
                    )
                else:
                    # Persist rejected: the harness sees persist_err and ends with
                    # reason="persist_failed". Record it so the dispatcher doesn't report "not_run".
                    await _record(
                        cell_id_pl,
                        BatchCellResult(
                            cell_id=cell_id_pl,
                            status="persist_failed",
                            error=response.get("error"),
                            stdout=payload.get("stdout", ""),
                            stderr=payload.get("stderr", ""),
                            mutation_warnings=payload.get("mutation_warnings") or [],
                            read_audit=payload.get("read_audit") or [],
                            duration_ms=payload.get("duration_ms"),
                        ),
                    )
                send_response(response)
                # Close the watchdog window so idle time between cells doesn't trip it.
                if watchdog_state is not None:
                    watchdog_state["active_cell_id"] = None
                    watchdog_state["active_started_at"] = None
            elif ftype == "cell_output":
                if payload.get("cache_hit") and active_cell_id:
                    await _record(
                        active_cell_id,
                        BatchCellResult(
                            cell_id=active_cell_id,
                            status="cache_hit",
                            cache_hit=True,
                            stdout=payload.get("stdout", ""),
                            stderr=payload.get("stderr", ""),
                            outputs=payload.get("outputs") or {},
                            display_outputs=payload.get("display_outputs") or [],
                            duration_ms=payload.get("duration_ms"),
                            team_pull=team_pulls.get(active_cell_id),
                            **hit_consoles[active_cell_id],
                        ),
                    )
                if watchdog_state is not None:
                    watchdog_state["active_cell_id"] = None
                    watchdog_state["active_started_at"] = None
            elif ftype == "cell_error":
                cell_id = payload.get("cell_id", "")
                await _record(
                    cell_id,
                    BatchCellResult(
                        cell_id=cell_id,
                        status="cell_error",
                        error=payload.get("error"),
                        traceback=payload.get("traceback"),
                        traceback_full=payload.get("traceback_full"),
                        stdout=payload.get("stdout", ""),
                        stderr=payload.get("stderr", ""),
                        duration_ms=payload.get("duration_ms"),
                    ),
                )
                if watchdog_state is not None:
                    watchdog_state["active_cell_id"] = None
                    watchdog_state["active_started_at"] = None
            elif ftype == "batch_end":
                end_reason = payload.get("reason", "complete")
                failed_cell_id = payload.get("failed_cell_id")
                break
        if settled is not None:
            # The parent's time, as a persist's: not the cells'. Shielded: a stop now
            # still finishes or fails every output staged (the finally waits).
            await _serviced(asyncio.shield(settled))
    except BaseException:
        stopping = True
        if settled is not None and not settled.done() and watchdog_state is not None:
            # The user's code stops now, not once the outputs before it are final.
            with anyio.CancelScope(shield=True):
                await terminate_subprocess_tree(watchdog_state["proc"])
        raise
    finally:
        console_relay.unregister(relay_id)
        # A cell whose harness died, timed out or was stopped mid-run ended too.
        with anyio.CancelScope(shield=True):
            for cell_id in sorted(running):
                await runs.mint_after(host.path, cell_id)
            # What ran before it is kept, as when each was final before the next ran.
            if settled is not None:
                await _through_cancels(settled)

    if unsettled:
        # Before any failure the harness saw: it ran on.
        return "persist_failed", unsettled[0]
    return end_reason, failed_cell_id


def batch_cell_wiring(host: ExecutorHost, cell_id: str, source: str) -> dict[str, set[str]]:
    """The names *source* is given as *cell_id*, by the cell that gives them, in the notebook
    as it is now; none while it has no graph, as nothing is keyed upstream then."""
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return {}
    analysis = analysis_with(
        cell.model_copy(update={"source": source}), host.notebook_state, host.analysis
    )
    if analysis.structural_errors:
        return {}
    wired = analysis.graph.wired_inputs.get(cell_id, {})
    return {giver: set(names) for giver, names in wired.items() if names}


def unheld_inputs(
    host: ExecutorHost, cell_id: str, inputs: BatchInputs
) -> list[tuple[str, str, str]]:
    """``(upstream, variable, uri)`` of each input of *cell_id* the harness does not hold:
    one from a cell before the batch, or from a hit in it, not yet sent."""
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return []
    unheld: list[tuple[str, str, str]] = []
    named: set[str] = set()
    for upstream_id in cell.upstream_ids:
        if upstream_id in inputs.ran:
            continue
        upstream = host.notebook_state.get_cell(upstream_id)
        if upstream is None:
            continue
        wired = host.wired_variables(cell_id, upstream_id)
        for var_name, uri in upstream.artifact_uris.items():
            if var_name in named or var_name not in wired:
                continue
            named.add(var_name)
            if (upstream_id, var_name) not in inputs.staged:
                unheld.append((upstream_id, var_name, uri))
    return unheld


def stage_inputs(
    host: ExecutorHost,
    context: BatchContext,
    unheld: list[tuple[str, str, str]],
    inputs: BatchInputs,
) -> dict[str, dict[str, Any]] | str:
    """Stage *unheld* in ``inputs.directory``, one folder per upstream; their specs, files
    relative to it, or why one cannot be read. Blocking: a copy may be gigabytes."""
    staged: dict[str, dict[str, Any]] = {}
    for upstream_id, var_name, uri in unheld:
        folder = inputs.directory / upstream_id
        folder.mkdir(exist_ok=True)
        spec = materialize_artifact_to_dir(
            host, context, uri, folder, var_name, link=inputs.link, share=inputs.other_user
        )
        if spec is None:
            return f"Blob data not found for {uri}"
        attach_injected(
            host, context, spec, folder, var_name, link=inputs.link, share=inputs.other_user
        )
        if inputs.other_user:
            _readable(folder)
        staged[var_name] = _under(spec, upstream_id)
    return staged


def _readable(folder: Path) -> None:
    """Let another user read *folder*: the store's files are private, and copies and
    clones keep that, or take the server's umask. A link is to a shared copy, readable
    already, and chmod would follow it."""
    folder.chmod(0o755)
    for root, dirs, files in os.walk(folder):
        for name in dirs:
            (Path(root) / name).chmod(0o755)
        for name in files:
            if not (Path(root) / name).is_symlink():
                (Path(root) / name).chmod(0o644)


def _under(spec: dict[str, Any], folder: str) -> dict[str, Any]:
    """*spec* with its files, and its injected values' files, under *folder*."""
    moved: dict[str, Any] = {
        "content_type": spec["content_type"],
        "file": f"{folder}/{spec['file']}",
    }
    if "injected" in spec:
        moved["injected"] = {n: _under(sub, folder) for n, sub in spec["injected"].items()}
    return moved


def attach_injected(
    host: ExecutorHost,
    context: BatchContext,
    spec: dict[str, Any],
    target_dir: Path,
    var_name: str,
    *,
    link: bool = False,
    share: bool = False,
    loaded: dict[str, dict[str, Any]] | None = None,
) -> None:
    """Give a stored function's spec the upstream values it reads, as a single run's
    inputs carry them, and so on for each that is a function; without them, calling it
    raises NameError. *loaded* is what *var_name* has by URI."""
    if spec["content_type"] != "module/cell":
        return
    # *target_dir* is the server's, so the file there is the one it wrote or linked.
    descriptor = json.loads((target_dir / spec["file"]).read_text(encoding="utf-8"))
    loaded = {} if loaded is None else loaded
    injected: dict[str, dict[str, Any]] = {}
    for name, uri in (descriptor.get("injected") or {}).items():
        if uri in loaded:
            injected[name] = loaded[uri]
            continue
        sub = materialize_artifact_to_dir(
            host, context, uri, target_dir, injected_stem(var_name, uri), link=link, share=share
        )
        if sub is None:
            # As a single run logs it: calling the function will raise NameError.
            logger.error(
                "Injected value '%s' for module export '%s' could not be resolved (%s).",
                name,
                var_name,
                uri,
            )
            continue
        injected[name] = loaded[uri] = sub
        attach_injected(
            host, context, sub, target_dir, var_name, link=link, share=share, loaded=loaded
        )
    if injected:
        spec["injected"] = injected


def materialize_artifact_to_dir(
    host: ExecutorHost,
    context: BatchContext,
    uri: str,
    target_dir: Path,
    var_name: str,
    *,
    link: bool = False,
    share: bool = False,
) -> dict[str, Any] | None:
    """Write an artifact's blob to ``target_dir/<var><ext>`` (*link* and *share*:
    ``write_input_file``'s); return the spec or None."""
    artifact_id, version = host.parse_artifact_uri(uri)
    artifact_mgr = host.get_artifact_manager()
    art = artifact_mgr.artifact_store.get_artifact(artifact_id, version)
    if art is None:
        return None
    content_type = _artifact_content_type(art)
    ext = _ARTIFACT_EXT_BY_CONTENT_TYPE.get(content_type, ".bin")
    file_name = f"{safe_filename_stem(var_name)}{ext}"
    if (
        context.write_input_file(
            target_dir / file_name, artifact_id, version, content_type, link=link, share=share
        )
        is None
    ):
        return None
    return {"content_type": content_type, "file": file_name}


def upstream_artifact_uris(
    host: ExecutorHost, context: BatchContext, cell_id: str
) -> dict[str, dict[str, str]]:
    """The inputs this cell reads, as the manifest's ``{variable: {"uri": ...}}``.

    ``strata.promote`` needs inputs named as the cell names them. A batch has
    no per-cell manifest, but in-batch upstreams have persisted by the time a
    cell checks its cache, so the map is built here.
    """
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return {}
    inputs: dict[str, dict[str, str]] = {}
    for upstream_id in cell.upstream_ids:
        upstream = host.notebook_state.get_cell(upstream_id)
        if upstream is None:
            continue
        wired = host.wired_variables(cell_id, upstream_id)
        for var_name, uri in upstream.artifact_uris.items():
            if var_name in wired:
                inputs.setdefault(var_name, {"uri": uri})
    return inputs


def materialize_batch_cache_hit(
    host: ExecutorHost,
    context: BatchContext,
    cell: Any,
    cell_id: str,
    provenance_hash: str,
    consumed_vars: set[str] | list[str],
) -> dict[str, dict[str, str]] | None:
    """Every consumed variable's cached version, as the cell's outputs: staged only when a
    cell that runs reads it (``stage_inputs``).

    ``None`` as soon as one is missing, does not match this cell's hash, or has lost its
    bytes: a partial hit is a miss. Separate so it can be retried after a team pull.
    """
    store = host.get_artifact_manager().artifact_store
    cached_outputs: dict[str, dict[str, str]] = {}
    found: dict[str, str] = {}
    for var_name in consumed_vars:
        canonical_art = context.canonical_output(cell_id, var_name, provenance_hash)
        if canonical_art is None or not store.blob_exists(canonical_art.id, canonical_art.version):
            return None
        content_type = _artifact_content_type(canonical_art)
        ext = _ARTIFACT_EXT_BY_CONTENT_TYPE.get(content_type, ".bin")
        cached_outputs[var_name] = {
            "content_type": content_type,
            "file": f"{safe_filename_stem(var_name)}{ext}",
        }
        found[var_name] = f"strata://artifact/{canonical_art.id}@v={canonical_art.version}"
    # As single-cell does, so later batch cells key on them.
    for var_name, uri in found.items():
        cell.artifact_uris[var_name] = uri
        cell.artifact_uri = uri
    return cached_outputs


async def batch_service_cache_check(
    host: ExecutorHost,
    context: BatchContext,
    cell_id: str,
    batch_tmpdir: Path,
    *,
    executed_sources: dict[str, str],
    provenance: dict[str, _CellProvenance],
    use_cache: bool,
    inputs: BatchInputs,
) -> dict[str, Any]:
    """Service a ``cache_check`` request from the batch harness.

    The cell is keyed now (``BatchContext.key_cell``), over its inputs as the cells before
    it left them, and on a miss its mounts are prepared and it is keyed again over the
    listing it reads (``mount_cell``), in a single run's order; the key goes in
    *provenance* for its persist. A miss is sent the inputs the harness does not hold
    (``stage_inputs``); a hit sets ``cell.artifact_uris`` and ``display_outputs`` as
    single-cell does, and stages nothing.
    """
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return {"cache_hit": False, "provenance_hash": "", "error": f"No cell {cell_id}"}

    # The partition's source, not the session's: a mid-batch edit must not decide whether
    # this run is a hit.
    source = executed_sources.get(cell_id, cell.source)

    def rewired() -> bool:
        # The harness binds what the batch wired, and the key and the inputs sent are over
        # the notebook as it is now: a cell this one reads was deleted meanwhile, or gives
        # another name. Asked after each wait an edit may land in.
        wired = inputs.wired.get(cell_id)
        return wired is not None and batch_cell_wiring(host, cell_id, source) != wired

    keyed = await context.key_cell(cell_id, source)
    if isinstance(keyed, str):
        # As a single run: a cell whose inputs cannot be had does not run.
        return {"cache_hit": False, "provenance_hash": "", "error": keyed}
    prov = keyed.provenance
    if rewired():
        return {"cache_hit": False, "provenance_hash": "", "error": REWIRED}
    provenance[cell_id] = prov

    async def miss() -> dict[str, Any]:
        mounted = await context.mount_cell(prov)
        if isinstance(mounted, str):
            return {"cache_hit": False, "provenance_hash": "", "error": mounted}
        if rewired():
            return {"cache_hit": False, "provenance_hash": "", "error": REWIRED}
        provenance[cell_id], mounts = mounted
        unheld = unheld_inputs(host, cell_id, inputs)
        staged = await in_thread(lambda: stage_inputs(host, context, unheld, inputs))
        if isinstance(staged, str):
            return {"cache_hit": False, "provenance_hash": "", "error": staged}
        inputs.staged.update((upstream_id, var_name) for upstream_id, var_name, _ in unheld)
        return {
            "cache_hit": False,
            "provenance_hash": provenance[cell_id].provenance_hash,
            "mount_manifest": mounts,
            "table_manifest": keyed.table_manifest,
            "inputs": staged,
            "inputs_dir": str(inputs.directory),
        }

    provenance_hash = prov.provenance_hash
    # ``# @nocache`` marks an effect the artifact doesn't capture (a write, a POST, a
    # clock read); Run All must not serve it from cache either.
    if not use_cache or prov.annotations.nocache:
        return await miss()

    cell_output_dir = batch_tmpdir / cell_id
    cell_output_dir.mkdir(parents=True, exist_ok=True)
    artifact_mgr = host.get_artifact_manager()
    consumed_vars = (
        host.dag.consumed_variables.get(cell_id, set()) if host.dag is not None else set()
    )

    # Hydrate cached displays the way single-cell does
    # (session.resolve_cached_display_outputs): rich models when every artifact exists
    # with matching provenance, else []. Their blobs then go to the per-cell tmpdir.
    existing_display_outputs = cell.display_outputs or (
        [cell.display_output] if cell.display_output is not None else []
    )
    # A revert finds its outputs under an older version, as a single run does; promoted
    # first so everything below reads them as latest.
    if consumed_vars:
        context.promote_reverted_outputs(
            cell_id,
            provenance_hash,
            consumed_vars,
            prov.annotations.table_writes,
            len(existing_display_outputs),
        )
    elif host.resolve_cached_console(cell_id, provenance_hash) is None:
        context.promote_reverted_leaf(cell_id, provenance_hash, len(existing_display_outputs))
    # Team cache tier, in single-run order: only after a local miss. A pull lands the values
    # and the run's displays and console under their canonical local ids, so what follows
    # reads them as it reads a local hit.
    team_pull: TeamPull | None = None

    async def pull() -> TeamPull | None:
        return await context.pull_from_team_store(
            cell_id=cell_id,
            provenance_hash=provenance_hash,
            consumed_vars=set(consumed_vars),
            source_hash=prov.source_hash,
            source=source,
            env_hash=prov.env_hash,
            input_versions=context.input_refs(cell_id),
        )

    local_hit = (
        all(context.canonical_output(cell_id, var, provenance_hash) for var in consumed_vars)
        if consumed_vars
        else host.resolve_cached_console(cell_id, provenance_hash) is not None
        or bool(
            host.resolve_cached_display_outputs(cell_id, provenance_hash, existing_display_outputs)
        )
    )
    if not local_hit:
        team_pull = await pull()
    cached_display_models = host.resolve_cached_display_outputs(
        cell_id, provenance_hash, existing_display_outputs
    )
    cached_displays: list[dict[str, Any]] = []
    for index, cached in enumerate(cached_display_models):
        display_artifact_id = artifact_mgr.cell_artifact_id(cell_id, f"__display__{index}")
        display_art = artifact_mgr.artifact_store.get_latest_version(display_artifact_id)
        if display_art is None:
            continue  # Should not happen: the helper validated existence.
        blob = artifact_mgr.artifact_store.read_blob(display_art.id, display_art.version)
        if blob is None:
            continue
        content_type = _artifact_content_type(display_art)
        ext = _ARTIFACT_EXT_BY_CONTENT_TYPE.get(content_type, ".bin")
        file_name = f"__display__{index}{ext}"
        write_run_file(cell_output_dir, file_name, blob)
        meta = cached.model_dump()
        meta["file"] = file_name
        cached_displays.append(meta)

    # A leaf's record is its console (empty when it printed nothing), as in single-cell;
    # without one, or any cached display, there is nothing to serve, so run it.
    cached_console = host.resolve_cached_console(cell_id, provenance_hash)
    if not consumed_vars and not cached_displays and cached_console is None:
        return await miss()

    cached_outputs = materialize_batch_cache_hit(
        host, context, cell, cell_id, provenance_hash, consumed_vars
    )
    if cached_outputs is None and consumed_vars and local_hit:
        # Its rows are here but cannot be served (a blob gone): the team may have them.
        team_pull = await pull()
        if team_pull is not None:
            cached_outputs = materialize_batch_cache_hit(
                host, context, cell, cell_id, provenance_hash, consumed_vars
            )
    if cached_outputs is None:
        return await miss()
    refusal = await context.restore_gone_tables(cell_id, source)
    if refusal is not None:
        # The harness fails the cell: running it would append to a table still there.
        return {"cache_hit": False, "provenance_hash": provenance_hash, "error": refusal}

    cell.cache_hit = True
    if cached_display_models:
        cell.display_outputs = list(cached_display_models)
        cell.display_output = cached_display_models[-1]
    # Before the record below moves the cell's last key on to this one.
    console = hit_console(
        cached_console, shows_this_key=cell.last_provenance_hash == provenance_hash
    )
    # As a single-cell hit does, so the table index names the reads behind these outputs.
    host.record_successful_execution_provenance(
        cell_id,
        provenance_hash,
        prov.source_hash,
        prov.env_hash,
        table_reads=prov.table_reads,
        reads=prov.reads(*context.moved(cell_id)),
        key_parts=prov.key_parts,
    )

    return {
        "cache_hit": True,
        "provenance_hash": provenance_hash,
        "cached_outputs": cached_outputs,
        "cached_displays": cached_displays,
        "stdout": console.get("stdout", ""),
        "stderr": console.get("stderr", ""),
        "replaces_console": console["replaces_console"],
        "hit_run_ms": console.get("hit_run_ms", 0),
        "read_audit": console.get("read_audit", []),
        "mutation_warnings": console.get("mutation_warnings", []),
        "team_pull": team_pull,
    }


async def batch_service_persist(
    host: ExecutorHost,
    context: BatchContext,
    payload: dict[str, Any],
    batch_tmpdir: Path,
    *,
    executed_sources: dict[str, str],
    provenance: dict[str, _CellProvenance],
    consume_files: bool = False,
    finals: list[PendingFinal] | None = None,
) -> dict[str, Any]:
    """Service a ``persist`` request from the batch harness.

    Uses the single-cell chain (``write_module_export_outputs``,
    ``_store_outputs``, ``_store_display_outputs``). With *consume_files*, its output
    files are renamed into the store. With *finals*, the outputs' finalize is put there
    (``PendingFinal``), and what a run records once its outputs are stored (the team
    push, its provenance and displays) is the answer's ``kept``, for the caller to await
    once they are final.
    """
    cell_id = payload.get("cell_id", "")
    cell = host.notebook_state.get_cell(cell_id)
    if cell is None:
        return {"ok": False, "error": f"cell {cell_id} not found"}

    cell_output_dir = batch_tmpdir / cell_id
    if not cell_output_dir.exists():
        return {"ok": False, "error": f"output dir missing for {cell_id}"}

    # Everything recorded describes the run, so read the source that ran: hashing an edit
    # made mid-batch would file outputs under the wrong key (green on reopen, wrong bytes).
    executed_source = executed_sources.get(cell_id, cell.source)
    # The key the cache check looked up: resolving again could see a table that moved
    # since the run's snapshot was pinned.
    prov = provenance.get(cell_id)
    if prov is None:
        return {"ok": False, "error": f"no cache check for {cell_id}"}

    provenance_hash = prov.provenance_hash
    source_hash = prov.source_hash
    env_hash = prov.env_hash
    input_hashes = prov.input_hashes

    ran_ms = float(payload.get("duration_ms") or 0.0)

    # Module export writes synthetic .cell_module.json / .cell_instance.pickle for
    # top-level defs/classes; _store_outputs picks them up. An error string means a
    # consumed def/class can't be exported safely: refuse to persist and signal the
    # harness so the cell errors, as single-cell does.
    try:
        module_export_error = write_module_export_outputs(
            host,
            cell_id,
            executed_source,
            cell_output_dir,
            provenance_hash,
            dict(payload.get("outputs") or {}),
            ran_ms=ran_ms,
        )
    except Exception as exc:
        return {"ok": False, "error": f"module export raised: {exc}"}
    if module_export_error:
        return {"ok": False, "error": f"module export rejected: {module_export_error}"}

    # A mount or local package that moved while the cell ran: its outputs are kept for
    # this run only.
    moved = await asyncio.to_thread(moved_input, prov.prepared, prov.local_packages)
    if moved is not None:
        # The cell's result reads its console from this payload.
        payload["stderr"] = payload.get("stderr", "") + moved_line(moved)
    # Under a key no check makes: the cell stays stale and no hit replays its displays.
    kept_hash = provenance_hash if moved is None else moved_key(provenance_hash)
    try:
        stored_ok = await context.store_outputs(
            cell_id,
            cell_output_dir,
            provenance_hash,
            input_hashes,
            source_hash=source_hash,
            source=executed_source,
            env_hash=env_hash,
            stochastic=prov.annotations.stochastic or moved is not None,
            run_outputs=payload.get("outputs"),
            build_duration_ms=ran_ms,
            consume_files=consume_files,
            keep_run_files=consume_files,
            # Stored after the outputs, from the same files a display can reuse.
            displayed={
                str(output.get("file") or "") for output in payload.get("display_outputs") or []
            },
            finalize_later=finals.append if finals is not None else None,
            # A by-content upstream (``@nocache``): the next key reads its digest. Not
            # when finalized now: that hashes it, off the loop.
            hash_now=prov.annotations.nocache and finals is not None,
        )
    except (UnsafeRunFile, TableWriteError, OutputNotSaved) as exc:
        return {"ok": False, "error": str(exc)}

    if not stored_ok:
        return {"ok": False, "error": STORE_FAILED}

    # Carry the post-persist metadata (with artifact_uri) in the ack so the dispatcher
    # broadcasts the URI-bearing version, as single-cell does.
    display_outputs_meta = payload.get("display_outputs") or []
    persisted_displays: list[dict[str, Any]] = []
    if display_outputs_meta:
        try:
            persisted_displays = context.store_display_outputs(
                cell_id,
                cell_output_dir,
                kept_hash,
                input_hashes,
                display_outputs_meta,
                source_hash=source_hash,
                source=executed_source,
                env_hash=env_hash,
            )
        except Exception as exc:
            logger.warning("Batch display persist failed for %s: %s", cell_id, exc)

    # Stored as in single-cell. Rerun All stores it too, or the next Run All replays an
    # older run's; only ``# @nocache`` stores none.
    if not prov.annotations.nocache and moved is None:
        context.store_console_outputs(
            cell_id,
            provenance_hash,
            payload.get("stdout", ""),
            payload.get("stderr", ""),
            input_hashes,
            source_hash=source_hash,
            source=executed_source,
            env_hash=env_hash,
            display_count=len(persisted_displays),
            duration_ms=float(payload.get("duration_ms") or 0.0),
            read_audit=payload.get("read_audit") or [],
            mutation_warnings=payload.get("mutation_warnings") or [],
        )

    records_key = provenance_hash if not prov.annotations.nocache and moved is None else None
    reads = prov.reads(*context.moved(cell_id))

    async def kept(push: bool = True) -> None:
        """What a single run records of a run whose outputs are stored: none of it for
        outputs the store does not keep. Without *push*, nothing is offered the team."""
        # Offer it to the team, as a single run does. Inert unless configured, and it
        # swallows its own failures: a shared-cache problem must not fail a finished cell.
        if push:
            await context.push_to_team_store(
                cell_id=cell_id, source=executed_source, records_key=records_key
            )
        try:
            host.record_successful_execution_provenance(
                cell_id,
                kept_hash,
                source_hash,
                env_hash,
                table_reads=prov.table_reads,
                reads=reads,
                key_parts=prov.key_parts if moved is None else moved_parts(prov.key_parts, moved),
            )
        except Exception:
            logger.exception("Batch could not record the run of cell %s", cell_id)
        # So a later cache check finds rich CellOutput objects. The dispatcher does this
        # too, but direct execute_batch calls (tests, REPL) need it here.
        if persisted_displays:
            cell.display_outputs = [CellOutput(**d) for d in persisted_displays]
            cell.display_output = cell.display_outputs[-1]
        # Persist to runtime.json, as single-cell does, or the display is lost on reopen.
        host.persist_display_outputs(cell_id, persisted_displays or None)

    if finals is None:
        await kept()
    uri = cell.artifact_uri or ""
    answer: dict[str, Any] = {"ok": True, "uri": uri, "display_outputs": persisted_displays}
    if finals is not None:
        answer["kept"] = kept
    return answer
