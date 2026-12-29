"""Run All, as a plan and a failure policy, with no socket.

Which cells run together in one batch and which alone, which a failure blocks, and when
a failure stops the rest, decided here. How a batch or a single cell is run and told
about is the caller's: :class:`RunAllSteps`. The WebSocket's Run All
(``ws._execute_run_all``) supplies steps that broadcast; another frontend can supply its
own and keep the same policy.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Protocol

from strata.notebook.annotations import parse_annotations
from strata.notebook.cell_paths.module_export import closed_over, kept_unread, unshared_code
from strata.notebook.dag import upstream_that_failed
from strata.notebook.executor import (
    DEFAULT_CELL_TIMEOUT_SECONDS,
    BatchCellResult,
    BatchExecutionResult,
    CellExecutionResult,
    detect_missing_module,
    partition_batchable_runs,
)
from strata.notebook.harness_user import LocalExecutionRefused, resolve_harness_user
from strata.notebook.immutability import LONG_RUN_MS
from strata.notebook.models import CellStaleness, CellStatus, StalenessReason

if TYPE_CHECKING:
    from strata.notebook.executor import CellExecutor
    from strata.notebook.session import NotebookSession

logger = logging.getLogger(__name__)

# A batch result's statuses that are neither a failure nor a cell the batch left.
_CLEAN = ("ok", "cache_hit", "not_run")


class RunAllSteps(Protocol):
    """How one Run All runs its cells and says what happened to each."""

    async def run_batch(self, cells: list[Any]) -> BatchExecutionResult:
        """Run *cells* in one harness."""
        ...

    async def run_one(self, cell: Any) -> bool:
        """Run *cell* alone; whether it succeeded."""
        ...

    async def blocked(self, cell_id: str) -> None:
        """Say *cell_id* did not run because what it reads from failed; a frontend that
        shows why marks it (:func:`mark_blocked`)."""
        ...


def mark_blocked(session: NotebookSession, cell_id: str) -> None:
    """Mark a cell that did not run because what it reads from failed.

    Stale rather than error: nothing went wrong in this cell, and its last result is
    still the last thing it computed.
    """
    cell = session.notebook_state.get_cell(cell_id)
    if cell is not None:
        cell.status = CellStatus.STALE
        cell.staleness = CellStaleness(status=CellStatus.STALE, reasons=[StalenessReason.UPSTREAM])


def runnable_cells(session: NotebookSession, cell_ids: list[str]) -> list[Any]:
    """The requested cells that have source, in notebook order."""
    requested = set(cell_ids)
    return [c for c in session.notebook_state.cells if c.id in requested and c.source.strip()]


def batching_allowed() -> bool:
    """Whether this host runs cell code at all; a refused batch would leave the rest idle."""
    try:
        resolve_harness_user()
    except LocalExecutionRefused:
        return False
    return True


async def run_all(
    session: NotebookSession,
    executor: CellExecutor,
    runnable: list[Any],
    steps: RunAllSteps,
    *,
    continue_on_error: bool = True,
    batching: bool = True,
) -> None:
    """Run *runnable* in notebook order: consecutive batchable cells together, the rest
    (workers, loops, explicit timeouts, read-write mounts) one at a time.

    After a failure, cells that read from the failed one are blocked, or the run stops
    when *continue_on_error* is False. Single-cell for size-1 batches (nothing to
    amortize) and when *batching* is off.
    """
    had_failure = False
    # Failed cells and their dependents; a dependent must not run on the
    # pre-failure artifacts and report success.
    failed: set[str] = set()

    async def blocked(cell_id: str) -> bool:
        if upstream_that_failed(session.dag, cell_id, failed) is None:
            return False
        await steps.blocked(cell_id)
        failed.add(cell_id)
        return True

    # Each cell executes at most once: in display order a consumer above its
    # producer would materialise it, then the producer's row would run again.
    with executor.one_run():
        partition = partition_batchable_runs(executor, runnable)
        logger.info("Run All: %d cells in %d partitioned runs", len(runnable), len(partition))
        for kind, cells_in_run in partition:
            if had_failure and not continue_on_error:
                break
            # A batch never checks for a failed producer, so take those cells out first.
            cells_in_run = [cell for cell in cells_in_run if not await blocked(cell.id)]

            if kind == "batch" and len(cells_in_run) >= 2 and batching:
                result = await steps.run_batch(cells_in_run)
                if result.completed:
                    continue
                failures = [r.cell_id for r in result.cell_results if r.status not in _CLEAN]
                # A harness that died mid-cell failed no cell yet: that cell runs alone,
                # out of the batch's namespace, before it counts.
                died = result.end_reason == "subprocess_died" and result.failed_cell_id
                if failures or not died:
                    had_failure = True
                # Cells after the failure are not_run. With continue_on_error, run
                # them single-cell; any with a failed upstream is marked blocked.
                not_run = {r.cell_id for r in result.cell_results if r.status == "not_run"}
                failed.update(failures)
                for cell in cells_in_run:
                    if cell.id not in not_run:
                        continue
                    if had_failure and not continue_on_error:
                        break
                    if await blocked(cell.id):
                        continue
                    if not await steps.run_one(cell):
                        had_failure = True
                        failed.add(cell.id)
                continue

            for cell in cells_in_run:
                if had_failure and not continue_on_error:
                    break
                if await blocked(cell.id):
                    continue
                if not await steps.run_one(cell):
                    had_failure = True
                    failed.add(cell.id)


async def run_batch(
    session: NotebookSession,
    executor: CellExecutor,
    cells: list[Any],
    *,
    use_cache: bool,
    cell_timeout_seconds: float = DEFAULT_CELL_TIMEOUT_SECONDS,
    on_cell_event: Callable[[BatchCellResult], Awaitable[None]],
    on_cell_start: Callable[[str], Awaitable[None]] | None = None,
) -> BatchExecutionResult:
    """Run *cells* in one harness (``CellExecutor.execute_batch``), each told to
    *on_cell_event* as its result is recorded.

    Each cell's mounts, tables and key are prepared at its cache check, once the cells
    before it ran, as a single run of it then would be. A cell whose spec cannot be made
    is not sent: it is told as a ``cell_error`` after the batch, and the result counts it
    a failure. A cell that reads it is not sent either, but left ``not_run``, so
    :func:`run_all` blocks it rather than the harness running it on the refused cell's
    last value.
    """
    specs: list[dict[str, Any]] = []
    refused: list[tuple[str, str]] = []
    held: list[str] = []
    for cell in cells:
        if upstream_that_failed(session.dag, cell.id, {cell_id for cell_id, _ in refused}):
            held.append(cell.id)
            continue
        try:
            specs.append(_batch_spec(executor, cell))
        except Exception as exc:
            # One cell's failure, as a single run reports it, not the batch's.
            refused.append((cell.id, f"{type(exc).__name__}: {exc}"))

    if specs:
        batch = uuid.uuid4().hex

        async def ended(ran: BatchCellResult) -> None:
            ran.batch = batch
            await on_cell_event(ran)

        result = await executor.execute_batch(
            specs,
            use_cache=use_cache,
            # Each cell has its own watchdog; the batch's bound is theirs together.
            batch_timeout_seconds=cell_timeout_seconds * len(specs),
            cell_timeout_seconds=cell_timeout_seconds,
            on_cell_event=ended,
            on_cell_start=on_cell_start,
        )
    else:
        result = BatchExecutionResult(cell_results=[], completed=True)

    for cell_id, error in refused:
        failed = BatchCellResult(cell_id=cell_id, status="cell_error", error=error, traceback=None)
        await on_cell_event(failed)
        result.cell_results.append(failed)
    result.cell_results.extend(
        BatchCellResult(cell_id=cell_id, status="not_run") for cell_id in held
    )
    if refused:
        result.completed = False
        if result.end_reason == "complete":
            result.end_reason = "cell_error"
        if result.failed_cell_id is None:
            result.failed_cell_id = refused[0][0]
    return result


def _batch_spec(executor: CellExecutor, cell: Any) -> dict[str, Any]:
    """*cell*'s spec for a batch: what does not change while the cells before it run."""
    annotations = parse_annotations(cell.source, cell.language)
    effective_env = executor._resolve_effective_runtime_env(cell.id, annotations.env)

    # What a single run of it stores: a leaf's defines too, under ``store_leaf_outputs``,
    # and what its shared code closes over.
    stored = {
        *executor._stored_vars(
            cell.id, cell.source, variant=None, stochastic=annotations.stochastic
        ),
        *closed_over(executor.session, cell.id, cell.source),
    }
    # And if it runs long.
    unread: set[str] = set()
    if not annotations.stochastic:
        unread = kept_unread(executor.session, cell.id, LONG_RUN_MS)
        unread -= stored | unshared_code(cell.source)

    return {
        "cell_id": cell.id,
        "source": cell.source,
        "consumed_vars": sorted(stored),
        "unread_vars": sorted(unread),
        # Read-set for runtime mutation detection (forms the static analyzer can't see).
        "references": sorted(cell.references or []),
        # Inputs the cell changes in place and passes on, as single-cell has them.
        "mutation_defines": sorted(cell.mutation_defines or []),
        "env": effective_env,
        # Same url as single-cell; not ``_ambient_strata_url()``, which may be the team store.
        "strata_url": executor._cell_strata_url(),
        "strata_unserved": executor._unserved(),
        # Needed for ``strata.promote(...)`` inside Run All.
        "strata_promote_url": executor._ambient_promote_url(),
        "source_hash": "",
        "env_hash": "",
    }


def as_execution_result(result: BatchCellResult) -> CellExecutionResult:
    """A batched cell's result as a single-cell run's, for the session and its frontends."""
    execution = CellExecutionResult(
        cell_id=result.cell_id,
        success=result.status in ("ok", "cache_hit"),
        stdout=result.stdout,
        stderr=result.stderr,
        outputs=dict(result.outputs),
        display_outputs=list(result.display_outputs),
        # Only failures can lack a time, and their frame carries none.
        duration_ms=result.duration_ms or 0.0,
        cache_hit=result.cache_hit,
        error=result.error,
        traceback=result.traceback,
        traceback_full=result.traceback_full,
        execution_method="batch" if not result.cache_hit else "cached",
        # A hit's values were loaded from the store: its readers got copies.
        batch=result.batch if not result.cache_hit else None,
        mutation_warnings=result.mutation_warnings,
        read_audit=result.read_audit,
        replaces_console=result.replaces_console,
        hit_run_ms=result.hit_run_ms,
    )
    if not execution.success:
        # As a single run's failure does: the cell offers the missing package's install.
        missing = detect_missing_module(result.error or "", result.stderr)
        if missing is not None:
            execution.suggest_install_language, execution.suggest_install = missing
    team_pull = result.team_pull
    if team_pull is not None:
        execution.from_team_cache = True
        execution.team_cache_principal = team_pull.principal
        execution.team_cache_build_env = team_pull.build_env
        execution.team_cache_saved_ms = team_pull.saved_ms
        execution.team_cache_promotion = team_pull.promotion
    return execution
