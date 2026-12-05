"""Run All, as a plan and a failure policy, with no socket.

Which cells run together in one batch and which alone, which a failure blocks, and when
a failure stops the rest, decided here. How a batch or a single cell is run and told
about is the caller's: :class:`RunAllSteps`. The WebSocket's Run All
(``ws._execute_run_all``) supplies steps that broadcast; another frontend can supply its
own and keep the same policy.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Protocol

from strata.notebook.annotations import parse_annotations
from strata.notebook.executor import (
    DEFAULT_CELL_TIMEOUT_SECONDS,
    BatchCellResult,
    BatchExecutionResult,
    CellExecutionResult,
    detect_missing_module,
    partition_batchable_runs,
)
from strata.notebook.harness_user import LocalExecutionRefused, resolve_harness_user
from strata.notebook.models import CellStaleness, CellStatus, StalenessReason

if TYPE_CHECKING:
    from strata.notebook.dag import NotebookDag
    from strata.notebook.executor import CellExecutor, _CellProvenance
    from strata.notebook.mounts import ResolvedMount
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


def upstream_that_failed(dag: NotebookDag | None, cell_id: str, failed: set[str]) -> str | None:
    """The failed cell this one reads from, directly or through others.

    Run All walks display order, not topological order, so a consumer can precede
    its producer.
    """
    if dag is None or not failed:
        return None
    seen: set[str] = set()
    queue = list(dag.cell_upstream.get(cell_id, []))
    while queue:
        upstream_id = queue.pop()
        if upstream_id in seen:
            continue
        seen.add(upstream_id)
        if upstream_id in failed:
            return upstream_id
        queue.extend(dag.cell_upstream.get(upstream_id, []))
    return None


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
                had_failure = True
                # Cells after the failure are not_run. With continue_on_error, run
                # them single-cell; any with a failed upstream is marked blocked.
                not_run = {r.cell_id for r in result.cell_results if r.status == "not_run"}
                failed.update(r.cell_id for r in result.cell_results if r.status not in _CLEAN)
                for cell in cells_in_run:
                    if cell.id not in not_run:
                        continue
                    if not continue_on_error:
                        break
                    if await blocked(cell.id):
                        continue
                    if not await steps.run_one(cell):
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

    A cell whose mounts, tables or provenance cannot be prepared is not sent: it is told
    as a ``cell_error`` after the batch, and the result counts it a failure. A cell that
    reads it is not sent either, but left ``not_run``, so :func:`run_all` blocks it rather
    than the harness running it on the refused cell's last value.
    """
    specs: list[dict[str, Any]] = []
    provenance: dict[str, _CellProvenance] = {}
    # A failed mount becomes a per-cell error (as in single-cell), not an abort of the batch.
    refused: list[tuple[str, str]] = []
    held: list[str] = []
    for cell in cells:
        if upstream_that_failed(session.dag, cell.id, {cell_id for cell_id, _ in refused}):
            held.append(cell.id)
            continue
        try:
            spec = await _batch_spec(executor, cell, provenance)
        except Exception as exc:
            # One cell's failure to prepare, as a single run reports it, not the batch's.
            spec = f"{type(exc).__name__}: {exc}"
        if isinstance(spec, str):
            refused.append((cell.id, spec))
        else:
            specs.append(spec)

    if specs:
        result = await executor.execute_batch(
            specs,
            use_cache=use_cache,
            # Each cell has its own watchdog; the batch's bound is theirs together.
            batch_timeout_seconds=cell_timeout_seconds * len(specs),
            cell_timeout_seconds=cell_timeout_seconds,
            on_cell_event=on_cell_event,
            on_cell_start=on_cell_start,
            provenance=provenance,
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


async def _batch_spec(
    executor: CellExecutor,
    cell: Any,
    provenance: dict[str, _CellProvenance],
) -> dict[str, Any] | str:
    """*cell*'s spec for a batch, its provenance put in *provenance*; or why it cannot
    run in one."""
    annotations = parse_annotations(cell.source, cell.language)
    effective_env = executor._resolve_effective_runtime_env(cell.id, annotations.env)

    # Batched cells may have RO mounts (never RW); materialize them.
    mount_specs = executor._resolve_cell_mount_specs(cell.id, cell.source)
    mount_manifest: dict[str, dict[str, str]] = {}
    resolved_mounts: dict[str, ResolvedMount] = {}
    executor.forget_moved(cell.id)
    if mount_specs:
        try:
            # Not the resolver directly: ``_prepare_mounts`` loads credentials first.
            resolved_mounts = await executor._prepare_mounts(mount_specs, cell.id)
        except Exception as exc:
            return f"Mount preparation failed: {exc}"
        mount_manifest = {
            name: {"local_path": str(rm.local_path), "mode": rm.spec.mode.value}
            for name, rm in resolved_mounts.items()
        }

    # Resolved once, so the snapshots pinned for the run are the ones its outputs are
    # keyed and recorded on. Its input hashes are taken at its cache check, once the
    # cells before it have persisted.
    prov = await executor._compute_cell_provenance(
        cell.id, cell.source, annotations=annotations, mount_specs=mount_specs
    )
    # On the mounts as prepared above, the listing the run reads.
    prov = prov.over_mounts(resolved_mounts)
    provenance[cell.id] = prov

    # Pin declared lake tables to snapshots, as single-cell does.
    table_manifest: dict[str, dict[str, Any]] = {}
    if annotations.tables:
        try:
            table_manifest = executor._manifest_tables(annotations.tables, prov.table_snapshots)
        except RuntimeError as exc:
            return f"Mount preparation failed: {exc}"

    return {
        "cell_id": cell.id,
        "source": cell.source,
        # What a single run of it stores: a leaf's defines too, under ``store_leaf_outputs``.
        "consumed_vars": executor._stored_vars(
            cell.id, cell.source, variant=None, stochastic=annotations.stochastic
        ),
        # Read-set for runtime mutation detection (forms the static analyzer can't see).
        "references": sorted(cell.references or []),
        # Inputs the cell changes in place and passes on, as single-cell has them.
        "mutation_defines": sorted(cell.mutation_defines or []),
        "env": effective_env,
        "mount_manifest": mount_manifest,
        "table_manifest": table_manifest,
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
