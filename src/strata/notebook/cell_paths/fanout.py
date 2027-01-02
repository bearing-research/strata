"""``# @per_variant`` and ``# @each``: one Python run per instance, then the cell's result."""

from __future__ import annotations

import asyncio
import functools
import heapq
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import anyio
from vestigo.provenance import derive_subkey
from vestigo.store import StagedVersion

from strata.notebook import console_relay, each, output_dirs, runs
from strata.notebook.annotations import parse_annotations
from strata.notebook.cell_paths.context import _writes_entry
from strata.notebook.execution_result import CellExecutionResult, hit_console
from strata.notebook.models import CellLanguage, MountMode, MountSpec, TableWriteSpec
from strata.notebook.mounts import MountWrite, moved_key, moved_parts, parse_mount_uri
from strata.notebook.read_audit import merge
from strata.notebook.serializer import json_beside_rds
from strata.notebook.table_writes import StagedOutput, TableWriteError, write_back_failed
from strata.notebook.workers import is_http_executor_worker, resolve_worker_spec

if TYPE_CHECKING:
    from strata.notebook.executor import _CellProvenance
    from strata.notebook.executor_host import ExecutorHost
    from strata.notebook.mounts import ResolvedMount

logger = logging.getLogger(__name__)

# What a run ends with when its worker was not there for it, or would not take it. Any
# other code is of this instance: it ran too long, or its result was too large.
_NOT_TAKEN = frozenset(
    {"REQUEST_FAILED", "WORKER_REFUSED", "JOB_STATUS_FAILED", "PROVISIONING_TIMEOUT"}
)
# Of those, the ones that say the cell never began there.
_NEVER_BEGAN = frozenset({"WORKER_REFUSED", "PROVISIONING_TIMEOUT"})
# The most of a cell's items sent at once: each is a request this server holds open.
MAX_PARALLEL = 64
# This many instances in a row end the run: one can have taken the machine down itself, and
# the next says whether the worker is there.
_LOST_IN_A_ROW = 2


@dataclass(frozen=True)
class FanoutContext:
    """What running a cell's instances asks of the executor, and nothing else."""

    materialize_upstreams: Callable[[str], Awaitable[None]]
    compute_provenance: Callable[..., Awaitable[_CellProvenance]]
    # An instance is a Python run under the cell's base key.
    execute_python_cell: Callable[..., Awaitable[CellExecutionResult]]
    # Ends the local run an instance left open, before the next one opens its own.
    close_open_run: Callable[[str], Awaitable[None]]
    moved: Callable[[str], tuple[dict[str, int | None], dict[str, int]]]
    promote_reverted_outputs: Callable[..., int | None]
    gone_tables: Callable[[str], Awaitable[list[TableWriteSpec]]]
    # (cell id, specs, variant): a hit's stored outputs into those tables.
    write_back: Callable[..., None]
    store_console_outputs: Callable[..., None]
    prepare_mounts: Callable[..., Awaitable[dict[str, ResolvedMount]]]
    # (cell id, mount, glob): a remote mount's fingerprint, and the address and version of
    # each file the glob names.
    mount_files: Callable[[str, MountSpec, str | None], tuple[str, dict[str, tuple[str, str]]]]
    input_refs: Callable[[str], dict[str, str]]
    fetch_params: Callable[[str], dict[str, str]]
    write_cell_tables: Callable[..., None]
    # Cross-path state the Python path reads or adds to while an instance runs, by cell id.
    variant_writes: dict[str, list[MountWrite]]
    each_items: dict[str, dict[str, each.EachItem]]
    each_listed: dict[str, dict[str, ResolvedMount]]
    branch_inits: dict[str, str]
    # This many of this context, for instances that run beside one another.
    side_by_side: Callable[[int], list[FanoutContext]]
    # Read as the run starts; the WebSocket handler and the CLI set it before they run a cell.
    on_variant_complete: Callable[[dict[str, Any]], Awaitable[None]] | None


def _each_files(spec: dict[str, str] | None) -> dict[str, str] | None:
    """What of its mount an ``@each`` reads, as ``only``: the source's glob by its name."""
    if spec is None or not spec.get("glob"):
        return None
    return {spec["source"]: spec["glob"]}


def _merge_variant_writes(writes: list[MountWrite]) -> list[MountWrite]:
    """A fan-out's writes, one per mount; a path two variants wrote keeps the later's record."""
    merged: dict[str, MountWrite] = {}
    for write in writes:
        seen = merged.setdefault(
            write.mount, MountWrite(mount=write.mount, uri=write.uri, files=[])
        )
        files = {f.path: f for f in [*seen.files, *write.files]}
        seen.files = sorted(files.values(), key=lambda f: f.path)
    return list(merged.values())


async def run_fanout_cell(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    source: str,
    timeout_seconds: float,
    start_time: float,
    *,
    materialize_upstreams: bool,
    use_cache: bool,
    variant_names: tuple[str, ...],
) -> CellExecutionResult:
    """Run a ``# @per_variant`` cell once per variant of its fan-out group.

    Each instance binds that variant's scalar and stores ``@variant={name}``
    artifacts, which a downstream consumer collapses back to a
    ``{variant: value}`` dict. Succeeds iff every variant succeeds.
    Upstreams are materialised once, not per variant.
    """
    # Each variant writes the same table: an overwrite or sync would keep only the last's.
    replacing = [
        spec
        for spec in parse_annotations(source, CellLanguage.PYTHON).table_writes
        if spec.mode in ("overwrite", "sync")
    ]
    if replacing:
        return CellExecutionResult(
            cell_id=cell_id,
            success=False,
            error=(
                f"@write_table {replacing[0].table} {replacing[0].mode} is not supported on "
                "a @per_variant cell: each variant would remove the rows of the one before "
                "it. Append, merge on a column that tells the variants apart, or write from "
                "a cell that reads the {variant: value} dict"
            ),
            execution_method="fanout",
        )
    if materialize_upstreams:
        await context.materialize_upstreams(cell_id)
    # Mounts, tables, fetches and the env are the cell's, not a variant's: resolved once,
    # so every instance sees the same snapshot and a mount is listed once.
    base = await context.compute_provenance(cell_id, source)
    # Before any variant runs: the first to run brings the table back for the rest.
    gone = await context.gone_tables(source) if use_cache else []
    ran = runs.read(host.path).get(cell_id)

    results, console = await _run_fanout_instances(
        host,
        context,
        cell_id,
        source,
        timeout_seconds,
        start_time,
        use_cache=use_cache,
        base=base,
        instances=[(name, name) for name in variant_names],
    )
    # A variant that ran wrote its rows. One that hit writes its stored ones, even when
    # another failed: the next run finds the table there and would never write them.
    error = None
    if gone:
        wrote = False
        try:
            for name, result in results:
                if result.success and result.cache_hit:
                    wrote = True
                    await anyio.to_thread.run_sync(context.write_back, cell_id, gone, name)
        except TableWriteError as exc:
            error = write_back_failed(exc)
        finally:
            # Beside a variant that ran, they land after its end token; alone, it is a hit.
            if wrote and runs.read(host.path).get(cell_id) != ran:
                with anyio.CancelScope(shield=True):
                    await runs.mint_after(host.path, cell_id)
    return _finish_fanout(
        host,
        context,
        cell_id,
        results,
        console,
        base,
        start_time,
        error=error,
        not_run=len(variant_names) - len(results),
        shows_displays=True,
    )


async def _run_fanout_instances(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    source: str,
    timeout_seconds: float,
    start_time: float,
    *,
    use_cache: bool,
    base: _CellProvenance,
    instances: list[tuple[str, str]],
    noun: str = "variant",
    at_once: int = 1,
) -> tuple[list[tuple[str, CellExecutionResult]], console_relay.Parts]:
    """Run each ``(instance name, what to call it)``, *at_once* of them together; report as
    each completes. *noun* names one in the console, ``[noun=…]``. A worker that takes none
    of ``_LOST_IN_A_ROW`` is not asked for the rest, which are then not in the results. One
    that takes some and refuses others is sent as many together as it takes."""
    results: dict[int, CellExecutionResult] = {}
    context.variant_writes[cell_id] = []
    total = len(instances)
    waiting = list(range(total))  # a heap: one put back goes before those after it
    at_once = max(1, min(at_once, total))
    under_way = 0
    lost_in_a_row = 0
    one_ended = asyncio.Event()  # a new one each time
    telling = asyncio.Lock()  # the first one told begins the run on the page

    async def run_in_turn(context: FanoutContext) -> None:
        nonlocal under_way, lost_in_a_row, one_ended
        patience = 1
        while waiting and lost_in_a_row < _LOST_IN_A_ROW:
            index = heapq.heappop(waiting)
            ended_before, lost_before = len(results), lost_in_a_row
            under_way += 1
            name, label = instances[index]
            part = console.parts[index]
            variant_start = time.time()
            try:
                with part.printing():
                    res = await context.execute_python_cell(
                        cell_id,
                        source,
                        timeout_seconds,
                        start_time,
                        materialize_upstreams=False,
                        use_cache=use_cache,
                        fanout_variant=name,
                        cell_provenance=base,
                    )
            finally:
                # A failed instance leaves its run open, and runs are kept by cell id: the
                # next instance's replaced it, still renewing a lease that refused reruns.
                # Shielded, or a cancel would skip settling the build.
                with anyio.CancelScope(shield=True):
                    await context.close_open_run(cell_id)
                under_way -= 1
                one_ended.set()
                one_ended = asyncio.Event()
            if (
                res.remote_error_code in _NEVER_BEGAN
                and not part.printed
                and (under_way or len(results) > ended_before)
            ):
                # The others may have all the machines it gives: ask again as they end,
                # less and less often.
                heapq.heappush(waiting, index)
                while under_way and len(results) < ended_before + patience:
                    await one_ended.wait()
                patience *= 2
                continue
            patience = 1
            results[index] = res
            part.finish("stdout", res.stdout)
            part.finish("stderr", res.stderr)
            part.end()
            if context.on_variant_complete is not None:
                frame = {
                    "cell_id": cell_id,
                    "variant": label,
                    # How many ended before it, whatever its place.
                    "index": len(results) - 1,
                    "total": total,
                    "success": res.success,
                    "duration_ms": int((time.time() - variant_start) * 1000),
                    "error": res.error,
                }
                try:
                    async with telling:
                        await context.on_variant_complete(frame)
                except Exception:
                    logger.exception(
                        "on_variant_complete callback failed for cell %s variant %s",
                        cell_id,
                        label,
                    )
            if res.remote_error_code in _NOT_TAKEN:
                # Those already sent when one was lost went with it.
                lost_in_a_row += lost_in_a_row == lost_before
            elif not res.cache_hit:  # a hit asked no worker
                lost_in_a_row = 0

    headings = [f"[{noun}={label}]" for _, label in instances]
    async with console_relay.in_parts(host.id, cell_id, headings) as console:
        if at_once == 1:
            await run_in_turn(context)
        else:
            tasks = [
                asyncio.create_task(run_in_turn(lane)) for lane in context.side_by_side(at_once)
            ]
            try:
                await asyncio.gather(*tasks)
            finally:
                # One that raised, or a cancel, ends them all; each stops its own job.
                for task in tasks:
                    task.cancel()
                with anyio.CancelScope(shield=True):
                    await asyncio.gather(*tasks, return_exceptions=True)
    return [(instances[index][1], results[index]) for index in sorted(results)], console


def _moved(results: list[tuple[str, CellExecutionResult]]) -> str | None:
    """The first input an instance read that moved while it ran, if any did."""
    return next((r.moved_input for _, r in results if r.moved_input), None)


def _kept(base: _CellProvenance, moved: str | None) -> _CellProvenance:
    """*base*, or under :func:`moved_key` when an input moved while an instance ran."""
    if moved is not None:
        return replace(
            base,
            provenance_hash=moved_key(base.provenance_hash),
            key_parts=moved_parts(base.key_parts, moved),
        )
    return base


def _finish_fanout(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    results: list[tuple[str, CellExecutionResult]],
    console: console_relay.Parts,
    base: _CellProvenance,
    start_time: float,
    *,
    error: str | None = None,
    not_run: int = 0,
    instance_noun: str = "Fan-out variant",
    label: str = "variant",
    shows_displays: bool = False,
) -> CellExecutionResult:
    """The cell's result from its instances' (or *error*); record a good run's base key.

    With *shows_displays*, a good run shows every instance's displays in turn, each
    saying which it is. *label* names an instance on its displays: an ``@each`` item is an
    ``item``, not a variant (#1875).
    """
    writes = _merge_variant_writes(context.variant_writes.pop(cell_id, []))
    moved = _moved(results)
    duration_ms = (time.time() - start_time) * 1000
    failures = [(name, r) for name, r in results if not r.success]
    # Each instance reads its own files; the cell's result depends on all of them.
    read_audit = merge([r.read_audit for _, r in results])
    mutation_warnings = [w for _, r in results for w in r.mutation_warnings]
    stdout, stderr = console.whole("stdout"), console.whole("stderr")
    failure_traceback = None
    failure_traceback_full = None
    if failures:
        first_name, first = failures[0]
        error = f"{instance_noun} '{first_name}' failed: {first.error}"
        # What a reader sees in place of ``error``, so it says which too.
        if first.traceback:
            failure_traceback = f"{instance_noun} '{first_name}' failed:\n{first.traceback}"
        failure_traceback_full = first.traceback_full
        if not_run:
            stopped = f"The worker did not take two in a row, so {not_run} more did not run."
            error = f"{error}\n{stopped}"
    if error is not None:
        aggregate = CellExecutionResult(
            cell_id=cell_id,
            success=False,
            stdout=stdout,
            stderr=stderr,
            duration_ms=duration_ms,
            error=error,
            traceback=failure_traceback,
            traceback_full=failure_traceback_full,
            execution_method="fanout",
            read_audit=read_audit,
            mutation_warnings=mutation_warnings,
        )
    else:
        # Cached only when no instance ran: one recompute makes the cell a run.
        cache_hit = bool(results) and all(r.cache_hit for _, r in results)
        cell = host.notebook_state.get_cell(cell_id)
        displays = (
            [{**output, label: name} for name, r in results for output in r.display_outputs]
            if shows_displays
            else []
        )
        aggregate = CellExecutionResult(
            cell_id=cell_id,
            success=True,
            stdout=stdout,
            stderr=stderr,
            duration_ms=duration_ms,
            display_outputs=displays,
            display_output=displays[-1] if displays else None,
            cache_hit=cache_hit,
            moved_input=moved,
            execution_method="fanout",
            read_audit=read_audit,
            mutation_warnings=mutation_warnings,
            # Before the record below moves the cell's last key on to this one.
            replaces_console=cache_hit
            and (
                all(r.replaces_console for _, r in results)
                or cell is None
                or cell.last_provenance_hash != base.provenance_hash
            ),
            # What the instances cost adds up. One unpriced leaves the sum unknown.
            hit_run_ms=(
                sum(r.hit_run_ms for _, r in results)
                if cache_hit and all(r.hit_run_ms for _, r in results)
                else 0
            ),
        )
        # Record the BASE provenance: compute_staleness recomputes the base hash, so a
        # variant-scoped value would leave the fan-out cell perpetually stale on re-open.
        kept = _kept(base, moved)
        try:
            host.record_successful_execution_provenance(
                cell_id,
                kept.provenance_hash,
                base.source_hash,
                base.env_hash,
                table_reads=base.table_reads,
                reads=base.reads(*context.moved(cell_id)),
                key_parts=kept.key_parts,
                writes=_writes_entry(writes),
            )
        except Exception:
            logger.exception("Failed to record fan-out base provenance for cell %s", cell_id)
    if results:
        # What the last one found of the worker, which the cell's header says.
        last = results[-1][1]
        aggregate.remote_worker = last.remote_worker
        aggregate.remote_transport = last.remote_transport
        aggregate.remote_build_id = last.remote_build_id
        aggregate.remote_build_state = last.remote_build_state
        aggregate.remote_error_code = last.remote_error_code
    # After every instance's, which each showed only its own.
    host.persist_display_outputs(cell_id, aggregate.display_outputs if aggregate.success else None)
    host.apply_execution_result_metadata(cell_id, aggregate)
    return aggregate


async def run_each_cell(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    source: str,
    timeout_seconds: float,
    start_time: float,
    *,
    materialize_upstreams: bool,
    use_cache: bool,
) -> CellExecutionResult:
    """Run a ``# @each`` cell once per item, then store one manifest per output.

    Nothing changed is one probe of the cell's key: no item is listed. Otherwise each
    item keys on itself, so only changed and new ones run, and a removed one leaves
    by not being in the manifest. A failed instance stores no manifest.
    """

    def refused(error: str) -> CellExecutionResult:
        return CellExecutionResult(
            cell_id=cell_id, success=False, error=error, execution_method="fanout"
        )

    if materialize_upstreams:
        await context.materialize_upstreams(cell_id)
    # A release is one instance's, and the manifest's key does not carry a branch.
    if cell_id in context.branch_inits:
        return refused("Branching an @each cell from a release is not supported yet")
    annotations = parse_annotations(source, CellLanguage.PYTHON)
    assert annotations.each is not None  # the cell is in the DAG's each_cells
    base = await context.compute_provenance(cell_id, source)
    at_once = min(annotations.parallel or 1, MAX_PARALLEL)
    worker = resolve_worker_spec(host.notebook_state, base.effective_worker)
    if worker is None or not is_http_executor_worker(worker):
        at_once = 1  # this machine's cores and memory are the notebook's own
    if at_once > 1 and base.has_rw_mount:
        return refused(
            "@parallel does not run with a read-write mount: items that run at once would "
            "write it over one another. Write to an @output_dir folder, or drop @parallel"
        )
    if base.has_rw_mount or annotations.nocache:
        use_cache = False

    assert host.dag is not None
    consumed = host.dag.consumed_variables.get(cell_id, set())
    if (
        use_cache
        and consumed
        and context.promote_reverted_outputs(
            cell_id, base.provenance_hash, consumed, annotations.table_writes, 0
        )
        is not None
    ):
        gone = await context.gone_tables(source)
        if gone:
            try:
                await anyio.to_thread.run_sync(_each_write_back, host, context, cell_id, gone)
            except (TableWriteError, each.EachError) as exc:
                return refused(write_back_failed(exc))
        return _each_cached(host, context, cell_id, consumed, base, start_time)

    # Each instance names itself the cell's output; a run with no manifest puts them back.
    cell = host.notebook_state.get_cell(cell_id)
    last_good = (dict(cell.artifact_uris), cell.artifact_uri) if cell is not None else None
    with output_dirs.assembling(host.get_artifact_manager().artifact_dir):
        try:
            try:
                items, base = await _list_each_items(host, context, cell_id, annotations.each, base)
            except each.EachError as exc:
                return refused(str(exc))
            if not items and any(w.mode == "sync" for w in annotations.table_writes):
                return refused(
                    f"@each over `{annotations.each['source']}` found no items, and syncing "
                    "that would delete every row; nothing was written"
                )
            context.each_items[cell_id] = {each.instance_name(item.key): item for item in items}
            results, console = await _run_fanout_instances(
                host,
                context,
                cell_id,
                source,
                timeout_seconds,
                start_time,
                use_cache=use_cache,
                base=base,
                instances=[(each.instance_name(item.key), item.key) for item in items],
                noun="item",
                at_once=at_once,
            )
        finally:
            context.each_items.pop(cell_id, None)
            context.each_listed.pop(cell_id, None)
        error = None
        if all(result.success for _, result in results):
            displays = [
                (key, *host.parse_artifact_uri(output["artifact_uri"]))
                for key, result in results
                for output in result.display_outputs
                if output.get("artifact_uri")
            ]
            try:
                await anyio.to_thread.run_sync(
                    _store_each_manifests,
                    host,
                    context,
                    cell_id,
                    source,
                    items,
                    # An item that moved while it ran keeps the manifest out of reach too.
                    _kept(base, _moved(results)),
                    sorted(consumed),
                    annotations.table_writes,
                    displays,
                )
            except (TableWriteError, each.EachError) as exc:
                error = str(exc)
        else:
            error = "an item failed"
    if error is not None and cell is not None and last_good is not None:
        cell.artifact_uris, cell.artifact_uri = last_good
    finished = _finish_fanout(
        host,
        context,
        cell_id,
        results,
        console,
        base,
        start_time,
        error=error,
        not_run=len(items) - len(results),
        instance_noun="Item",
        label="item",
        shows_displays=True,
    )
    # The one probe that serves a later hit runs no instance, so it reads their console here.
    if (
        finished.success
        and not finished.cache_hit
        and consumed
        and not annotations.nocache
        and finished.moved_input is None
    ):
        context.store_console_outputs(
            cell_id,
            base.provenance_hash,
            finished.stdout,
            finished.stderr,
            base.input_hashes,
            source_hash=base.source_hash,
            source=source,
            env_hash=base.env_hash,
            duration_ms=finished.duration_ms,
            read_audit=finished.read_audit,
            mutation_warnings=finished.mutation_warnings,
        )
    return finished


def _each_write_back(
    host: ExecutorHost, context: FanoutContext, cell_id: str, specs: list[TableWriteSpec]
) -> None:
    """Write every item's stored rows, as its manifest names them, into *specs*' tables.

    Raises:
        TableWriteError: as for a run's write.
        each.EachError: a manifest or an item's value is not what a write needs.
    """
    manager = host.get_artifact_manager()
    store = manager.artifact_store
    outputs: dict[str, StagedOutput] = {}
    for spec in specs:
        manifest = store.get_latest_version(manager.cell_artifact_id(cell_id, spec.variable))
        if manifest is None:
            continue  # The write names it as not produced.
        versions = []
        for key, artifact_id, version in each.manifest_refs(
            manifest.id, manager.load_artifact_data(manifest.id, manifest.version)
        ):
            item = store.get_artifact(artifact_id, version)
            if item is None:
                raise each.EachError(f"item {key!r} is {artifact_id}@v={version}, which is gone")
            versions.append(item)
        outputs[spec.variable] = StagedOutput(
            artifact_id=manifest.id,
            version=manifest.version,
            blob=each.rows_of(manager, spec.variable, versions),
            content_type="arrow/ipc",
            provenance_hash=manifest.provenance_hash,
        )
    context.write_cell_tables(specs, outputs)


def _each_cached(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    consumed: set[str],
    base: _CellProvenance,
    start_time: float,
) -> CellExecutionResult:
    """A ``# @each`` cell whose key found its manifests: nothing to do."""
    manager = host.get_artifact_manager()
    cell = host.notebook_state.get_cell(cell_id)
    console = hit_console(
        host.resolve_cached_console(cell_id, base.provenance_hash),
        shows_this_key=cell is not None and cell.last_provenance_hash == base.provenance_hash,
    )
    manifests = []
    for var_name in sorted(consumed):
        manifest = manager.artifact_store.get_latest_version(
            manager.cell_artifact_id(cell_id, var_name)
        )
        if manifest is not None:
            manifests.append(manifest)
            if cell is not None:
                uri = f"strata://artifact/{manifest.id}@v={manifest.version}"
                cell.artifact_uris[var_name] = uri
                cell.artifact_uri = uri
    if cell is not None:
        cell.cache_hit = True
    # Every manifest names the same displays.
    displays = (
        [shown.model_dump() for shown in host.each_displays(manifests[0])] if manifests else []
    )
    host.record_successful_execution_provenance(
        cell_id,
        base.provenance_hash,
        base.source_hash,
        base.env_hash,
        table_reads=base.table_reads,
        reads=base.reads(*context.moved(cell_id)),
        key_parts=base.key_parts,
    )
    result = CellExecutionResult(
        cell_id=cell_id,
        success=True,
        **console,
        display_outputs=displays,
        display_output=displays[-1] if displays else None,
        duration_ms=(time.time() - start_time) * 1000,
        cache_hit=True,
        execution_method="cached",
    )
    host.persist_display_outputs(cell_id, displays)
    host.apply_execution_result_metadata(cell_id, result)
    return result


async def _list_each_items(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    spec: dict[str, str],
    base: _CellProvenance,
) -> tuple[list[each.EachItem], _CellProvenance]:
    """The items of *spec*'s source now, and *base* over the listing they came from.

    Raises:
        each.EachError: the source cannot be iterated.
    """
    source = spec["source"]
    mount = next((m for m in base.mount_specs if m.name == source), None)
    if mount is not None:
        if "key" in spec:
            raise each.EachError(f"@each over the mount `{source}` takes glob=, not key=")
        if mount.mode != MountMode.READ_ONLY:
            raise each.EachError(f"@each over `{source}`: the mount must be read-only")
        worker = resolve_worker_spec(host.notebook_state, base.effective_worker)
        if worker is not None and is_http_executor_worker(worker):
            if parse_mount_uri(mount.uri)[0] == "file":
                raise each.EachError(
                    f"@each over `{source}`: it is a folder on this machine, which the worker "
                    f"{worker.name!r} cannot read; use a bucket, or a cell before this one that "
                    "reads the files into a dict"
                )
            try:
                fingerprint, files = await anyio.to_thread.run_sync(
                    context.mount_files, cell_id, mount, spec.get("glob")
                )
            except ValueError as exc:
                raise each.EachError(f"@each over `{source}`: {exc}") from exc
            return each.items_of_files(files), base.over_listing(mount, fingerprint)
        prepared = await context.prepare_mounts(base.mount_specs, cell_id, only=_each_files(spec))
        # A read-write mount gets its own staging per instance.
        context.each_listed[cell_id] = {
            m.name: prepared[m.name] for m in base.mount_specs if m.mode == MountMode.READ_ONLY
        }
        items = await anyio.to_thread.run_sync(
            functools.partial(
                each.items_of_mount,
                prepared[source].local_path,
                spec.get("glob"),
                versions=prepared[source].file_versions,
                digests_path=prepared[source].digests_path,
            )
        )
        return items, base.over_mounts(prepared)

    if "glob" in spec:
        raise each.EachError(f"@each over the variable `{source}` takes key=, not glob=")
    assert host.dag is not None
    producer = host.dag.read_producer(cell_id, source)
    if not isinstance(producer, str):
        raise each.EachError(f"@each over `{source}`: it is not a mount or a variable")
    items = await anyio.to_thread.run_sync(_each_items_of_variable, host, producer, spec)
    return items, base


def _each_items_of_variable(
    host: ExecutorHost, producer: str, spec: dict[str, str]
) -> list[each.EachItem]:
    """The items of the variable *producer* stored, without unpickling anything."""
    source = spec["source"]
    manager = host.get_artifact_manager()
    artifact = manager.artifact_store.get_latest_version(manager.cell_artifact_id(producer, source))
    if artifact is None:
        raise each.EachError(f"@each over `{source}`: its cell has not stored it")
    blob = manager.load_artifact_data(artifact.id, artifact.version)
    content_type = artifact.params.get("content_type")
    if content_type == "application/x-r-rds" and (beside := json_beside_rds(blob)) is not None:
        blob, content_type = beside, "json/object"
    if content_type == "json/object":
        return each.items_of_json(json.loads(blob), source)
    if content_type == "arrow/ipc":
        from strata.artifact.table_export import arrow_table_from_ipc

        try:
            table = arrow_table_from_ipc(blob, f"{artifact.id}@v={artifact.version}")
        except ValueError as exc:
            raise each.EachError(f"@each over `{source}`: {exc}") from exc
        return each.items_of_table(table, spec.get("key"), source)
    raise each.EachError(
        f"@each over `{source}`: it is {content_type}; expected a dict, a list or a table"
    )


def _store_each_manifests(
    host: ExecutorHost,
    context: FanoutContext,
    cell_id: str,
    source: str,
    items: list[each.EachItem],
    base: _CellProvenance,
    variables: list[str],
    table_writes: list[TableWriteSpec],
    displays: list[tuple[str, str, int]],
) -> None:
    """One manifest per output naming each item's version and *displays*, then the table
    writes, then all of them current: a write that fails keeps none, as for any other run."""
    manager = host.get_artifact_manager()
    store = manager.artifact_store
    input_versions = context.input_refs(cell_id)
    written = {write.variable for write in table_writes}
    staged: list[StagedVersion] = []
    outputs: dict[str, StagedOutput] = {}
    try:
        for var_name in variables:
            versions = []
            for item in items:
                version = store.get_latest_version(
                    manager.cell_artifact_id(
                        cell_id, var_name, variant=each.instance_name(item.key)
                    )
                )
                if version is None:
                    raise each.EachError(f"@each item {item.key!r} did not produce `{var_name}`")
                versions.append((item.key, version))
            provenance = derive_subkey(base.provenance_hash, var_name)
            staged.append(
                manager.stage_cell_output(
                    cell_id=cell_id,
                    variable_name=var_name,
                    blob_data=each.encode_manifest(
                        manager.cell_artifact_id(cell_id, var_name),
                        [(k, v.id, v.version) for k, v in versions],
                        displays,
                    ),
                    content_type=each.CONTENT_TYPE,
                    provenance_hash=provenance,
                    input_versions=input_versions,
                    source_hash=base.source_hash,
                    source=source,
                    env_hash=base.env_hash,
                    extra_params=context.fetch_params(cell_id),
                    computation_key=base.provenance_hash,
                )
            )
            if var_name in written:
                # One commit over every item's rows, cached items' too.
                outputs[var_name] = StagedOutput(
                    artifact_id=staged[-1].artifact_id,
                    version=staged[-1].version,
                    blob=each.rows_of(manager, var_name, [v for _, v in versions]),
                    content_type="arrow/ipc",
                    provenance_hash=provenance,
                )
        if table_writes:
            try:
                context.write_cell_tables(table_writes, outputs)
            finally:
                # The writes land after the instances' end tokens, a failed one's partway too.
                # With none run, a sync still drops the rows of an item that is gone.
                runs.ended(host.path, cell_id)
        stored = manager.finalize_cell_outputs(staged)
    except Exception:
        manager.discard_cell_outputs(staged)
        raise
    cell = host.notebook_state.get_cell(cell_id)
    if cell is not None:
        for version in stored:
            uri = f"strata://artifact/{version.id}@v={version.version}"
            cell.artifact_uris[version.params["variable_name"]] = uri
            cell.artifact_uri = uri
