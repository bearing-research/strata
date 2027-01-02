"""Python cells: provenance, upstreams, cache check, the harness or a worker, persist."""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import json
import logging
import os
import re
import shutil
import sys
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio.to_thread
from vestigo import checkpoint_files
from vestigo.provenance import derive_subkey

from strata.notebook import console_relay, each, runs
from strata.notebook.annotations import parse_annotations
from strata.notebook.cell_paths.context import (
    _ARTIFACT_EXT_BY_CONTENT_TYPE,
    OutputNotSaved,
    RemoteExecutionError,
    _mount_sync_failure_result,
    _refused_result,
    _store_failure_result,
    _worker_mount_writes,
    refused_run,
)
from strata.notebook.cell_paths.context import no_interpreter_message as _no_interpreter_message
from strata.notebook.cell_paths.module_export import (
    export_refusal,
    write_module_export_outputs,
)
from strata.notebook.code_keys import code_key
from strata.notebook.env import moved_input
from strata.notebook.execution_result import CellExecutionResult, hit_console
from strata.notebook.harness_env import in_environment
from strata.notebook.harness_user import (
    LocalExecutionRefused,
    UnsafeRunFile,
    hand_over,
    identity_env,
    read_run_file,
    resolve_harness_user,
    spawn_kwargs,
)
from strata.notebook.lifeline import lifeline_handoff
from strata.notebook.local_runs import (
    EVENTS_DRAIN_SECONDS,
    LocalRun,
    LocalRuns,
    RunFenced,
    RunRefused,
    relay_events,
)
from strata.notebook.models import CellLanguage, MountMode, MountSpec, WorkerBackendType
from strata.notebook.mounts import (
    LOCAL_PACKAGE,
    MountWrite,
    ResolvedMount,
    moved_key,
    moved_line,
    moved_parts,
)
from strata.notebook.process_tree import HARNESS_DIED, ended_early_message, is_a_deadline
from strata.notebook.provenance import safe_filename_stem
from strata.notebook.quiesce import NotebookQuiesced
from strata.notebook.read_audit import UNDECLARED_IMPORT, UNDECLARED_LISTING, UNDECLARED_READ
from strata.notebook.run_channel import (
    CHECKPOINTS_DIR,
    CONSOLE_EVENT,
    EVENT_KEY,
    EVENTS_FD_ENV,
    RESTORE_DIR,
)
from strata.notebook.run_dirs import run_directory
from strata.notebook.run_scope import RunScope, in_thread
from strata.notebook.runtime_state import persist_cell_unsaved
from strata.notebook.serializer import ContentType
from strata.notebook.table_writes import TableWriteError
from strata.notebook.team_store import TeamPull
from strata.notebook.workers import (
    is_embedded_executor_worker,
    is_http_executor_worker,
    resolve_worker_spec,
    worker_transport,
)

if TYPE_CHECKING:
    from vestigo.store import StagedVersion

    from strata.notebook.executor import _CellProvenance
    from strata.notebook.executor_host import ExecutorHost

logger = logging.getLogger(__name__)

# What a run keyed on its reads (``code_keys``) is keyed on, so the audit need not warn.
_KEYED_READS = frozenset({UNDECLARED_IMPORT, UNDECLARED_READ, UNDECLARED_LISTING})

_OUTPUT_VARIABLE = re.compile(r"_var_([^@]+)")
# A killed run's error ends with this many of the last lines it wrote to stderr.
_STDERR_LINES_IN_ERROR = 20


def _short_component(component: str) -> str:
    """An upstream component for a log line: its last value (a hash or a run id), shortened.

    A component is a tagged list such as ``["provenance", hash]``; its tag says little.
    """
    try:
        value: Any = json.loads(component)
    except ValueError:
        return component[:12]
    while isinstance(value, list) and value:
        value = value[-1]
    return str(value)[:12]


@dataclass(frozen=True)
class PythonContext:
    """What a Python cell's run asks of the executor, and nothing else."""

    execute_each_cell: Callable[..., Awaitable[CellExecutionResult]]
    execute_fanout_cell: Callable[..., Awaitable[CellExecutionResult]]
    fanout_variants: Callable[[str], Any]
    materialize_upstreams: Callable[[str], Awaitable[None]]
    compute_provenance: Callable[[str, str], Awaitable[_CellProvenance]]
    remote_execution_metadata: Callable[..., dict[str, str]]
    manifest_tables: Callable[..., dict[str, dict[str, Any]]]
    find_or_pull_outputs: Callable[..., Awaitable[tuple[Any, TeamPull | None]]]
    validate_output_hit: Callable[..., tuple[Any, list[Any]]]
    promote_reverted_leaf: Callable[..., Any]
    moved: Callable[[str], tuple[dict[str, int | None], dict[str, int]]]
    table_write_refusal: Callable[[str], str | None]
    restore_gone_tables: Callable[[str, str], Awaitable[str | None]]
    load_input_blobs: Callable[..., Any]
    add_dataset_inputs: Callable[..., None]
    prepare_mounts: Callable[..., Awaitable[dict[str, ResolvedMount]]]
    local_runs: Callable[[], LocalRuns]
    input_refs: Callable[..., dict[str, str]]
    restore_manifest: Callable[[LocalRun, Path], dict[str, Any] | None]
    dispatch_execution: Callable[
        ..., Awaitable[tuple[dict[str, Any], Path, str, dict[str, ResolvedMount]]]
    ]
    parse_result: Callable[..., CellExecutionResult]
    collect_output_dirs_off_loop: Callable[..., Awaitable[Any]]
    keep_failed_output_dirs: Callable[..., None]
    tracking_remote_run: Callable[..., AbstractAsyncContextManager[None]]
    store_outputs: Callable[..., Awaitable[bool]]
    # What a run stores, as known before it runs (``CellExecutor._stored_vars``).
    stored_vars: Callable[..., list[str]]
    close_open_run: Callable[[str], Awaitable[None]]
    push_to_team_store: Callable[..., Awaitable[None]]
    stage_run_records: Callable[..., list[StagedVersion]]
    show_run_records: Callable[[CellExecutionResult, list[StagedVersion]], None]
    store_mount_writes: Callable[..., None]
    record_good_run: Callable[..., None]
    timeout_message: Callable[[str, float], str]
    sync_back_mounts: Callable[..., Awaitable[list[MountWrite]]]
    # Cross-path state, the same dicts the executor holds, by cell id.
    received_output_files: dict[str, Any]
    folder_listings: dict[str, Any]
    each_items: dict[str, dict[str, Any]]
    each_listed: dict[str, dict[str, ResolvedMount]]
    branch_inits: dict[str, str]
    open_runs: dict[str, tuple[LocalRun, asyncio.Task[None]]]
    variant_writes: dict[str, list[MountWrite]]


@dataclass(frozen=True)
class LocalDispatchContext:
    """What a run on this machine asks of the executor."""

    prepare_mounts: Callable[..., Awaitable[dict[str, ResolvedMount]]]
    local_runs: Callable[[], LocalRuns]
    run_token: Callable[[float], Any]
    write_manifest: Callable[..., Path]
    run_harness: Callable[..., Awaitable[dict[str, Any]]]
    pool: Any


def _add_fetch_inputs(
    input_specs: dict[str, dict[str, Any]], fetched: dict[str, Path], output_dir: Path
) -> None:
    """Put each ``@fetch``'s bytes in *output_dir* as an input a worker receives.

    It rides every transport like an upstream value; ``file/path`` tells the
    harness to inject the path rather than load it. Files keep the URL's file
    name behind an index, since two fetch names can differ only in case.
    """
    for index, (name, path) in enumerate(sorted(fetched.items())):
        file_name = f"__fetch_{index}_{path.name}"
        target = output_dir / file_name
        try:
            os.link(path, target)
        except OSError:
            shutil.copyfile(path, target)
        input_specs[name] = {"content_type": ContentType.FILE_PATH.value, "file": file_name}


def _fenced_result(exc: RunFenced) -> dict[str, Any]:
    """A harness result for a run whose attempt lost its build mid-cell."""
    return {"success": False, "error": str(exc), "stderr": "", "stdout": "", "variables": {}}


def restore_manifest(
    host: ExecutorHost,
    write_ready_input_file: Callable[..., Any],
    run: LocalRun,
    output_dir: Path,
) -> dict[str, Any] | None:
    """The manifest's ``restore`` entry: the release's parts, written as input files.

    A checkpoint of files (``vestigo.checkpoint_files``, whoever wrote it) is written
    out as a folder under its own paths. A resumed run continues its build's
    checkpoint sequence; a branch starts its own.
    """
    release_id = run.restores_from
    if release_id is None:
        return None
    artifact_mgr = host.get_artifact_manager()
    bundle = artifact_mgr.release_store.bundle(release_id)
    if bundle is None or bundle.release.state != "accepted":
        raise RuntimeError(f"Release {release_id} is not an accepted release of this notebook")
    (output_dir / RESTORE_DIR).mkdir(exist_ok=True)
    sequence = 0
    if run.resumed_from:
        # Past every row the build has: a checkpoint the dead attempt began but never
        # accepted still holds its sequence.
        sequence = max(
            r.sequence or 0
            for r in artifact_mgr.release_store.releases_of(run.build_id, "checkpoint")
        )
    restore: dict[str, Any] = {"release_id": release_id, "sequence": sequence}
    files = checkpoint_files.files_of(bundle.outputs)
    if files:
        folder = f"{RESTORE_DIR}/{CHECKPOINTS_DIR}"
        for rel, version in files.items():
            target = output_dir / folder / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            artifact_mgr.copy_ready_blob(version.id, version.version, target)
        restore["folder"] = folder
        # What a worker fetches (``remote_channel``); a local run finds the folder written.
        restore["files"] = list(files)
    parts: dict[str, dict[str, str]] = {}
    for version in bundle.outputs:
        if checkpoint_files.FILE in version.params or version.params.get(checkpoint_files.MANIFEST):
            continue
        match = _OUTPUT_VARIABLE.search(version.id)
        if match is None:
            continue
        name = match.group(1)
        content_type = version.params.get("content_type") or "pickle/object"
        ext = _ARTIFACT_EXT_BY_CONTENT_TYPE.get(content_type, ".pickle")
        file_name = f"{RESTORE_DIR}/{safe_filename_stem(name)}{ext}"
        write_ready_input_file(output_dir / file_name, version.id, version.version, content_type)
        parts[name] = {
            "content_type": content_type,
            "file": file_name,
            "uri": f"strata://artifact/{version.id}@v={version.version}",
        }
    return {**restore, "parts": parts}


async def run_python_cell(
    host: ExecutorHost,
    context: PythonContext,
    cell_id: str,
    source: str,
    timeout_seconds: float,
    start_time: float,
    *,
    materialize_upstreams: bool,
    use_cache: bool,
    fanout_variant: str | None = None,
    cell_provenance: _CellProvenance | None = None,
) -> CellExecutionResult:
    """Python cell pipeline: provenance, upstreams, cache check, harness, persist.

    A top-level call on a ``# @per_variant`` cell redirects to
    :meth:`_execute_fanout_cell`, which calls back once per variant with
    ``fanout_variant`` set; provenance, cache, inputs and artifacts are then
    scoped to that variant.
    """
    remote_metadata: dict[str, str] = {}
    exec_result: CellExecutionResult | None = None
    local_run: LocalRun | None = None
    # Unset in the frame that dispatches a fan-out: each instance keeps what its worker
    # uploaded under its own key, so that frame has nothing to keep.
    provenance_hash: str | None = None
    env_hash = ""
    # Nothing a worker uploaded for an earlier run belongs to this one.
    context.received_output_files.pop(cell_id, None)
    context.folder_listings.pop(cell_id, None)
    # Its tables or synced-back mounts may have landed, with no token after them yet.
    landing = False
    try:
        # Re-fetch the cell: the dispatch wrapper already reset ``cache_hit``, but the rest of
        # the pipeline needs ``cell`` in scope.
        cell = host.notebook_state.get_cell(cell_id)

        # A @per_variant cell fans out: the orchestrator re-enters this pipeline once per
        # variant with fanout_variant set.
        if fanout_variant is None:
            if host.dag is not None and cell_id in host.dag.each_cells:
                return await context.execute_each_cell(
                    cell_id,
                    source,
                    timeout_seconds,
                    start_time,
                    materialize_upstreams=materialize_upstreams,
                    use_cache=use_cache,
                )
            variant_names = context.fanout_variants(cell_id)
            if variant_names is not None:
                return await context.execute_fanout_cell(
                    cell_id,
                    source,
                    timeout_seconds,
                    start_time,
                    materialize_upstreams=materialize_upstreams,
                    use_cache=use_cache,
                    variant_names=variant_names,
                )

        # ① Materialize every upstream whose artifact is missing (recursive; each upstream
        # miss executes its own upstreams).
        if materialize_upstreams:
            await context.materialize_upstreams(cell_id)

        # ② Provenance. Every cell-kind path uses the same helper so the hash agrees with
        # ``compute_staleness`` on re-open.
        # A fan-out computes the cell's provenance once (``cell_provenance``); each
        # instance keys on the inputs it reads.
        prov = cell_provenance or await context.compute_provenance(cell_id, source)
        each_item = context.each_items.get(cell_id, {}).get(fanout_variant or "")
        if fanout_variant is not None:
            prov = prov.for_instance(each_item.instance if each_item else fanout_variant)
        source_hash = prov.source_hash
        runtime_env = prov.runtime_env
        effective_worker = prov.effective_worker
        env_hash = prov.env_hash
        input_hashes = prov.input_hashes
        mount_specs = prov.mount_specs
        mount_fingerprints = prov.mount_fingerprints
        init = context.branch_inits.get(cell_id)

        def run_key(prov: _CellProvenance) -> str:
            # An instance's key is scoped to its variant, so each caches independently.
            key = prov.provenance_hash
            # A branch is a new computation: its initial state is bound, never defined.
            if init is not None:
                key = derive_subkey(key, f"init={init}")
            return key

        provenance_hash = run_key(prov)

        # RW mounts have side effects: not cacheable. A rerun bypasses the cache but still
        # records a cacheable cell's console, or the next plain run replays an older one.
        cacheable = not prov.has_rw_mount and not prov.annotations.nocache
        if not cacheable:
            use_cache = False

        worker_spec = resolve_worker_spec(
            host.notebook_state,
            effective_worker,
        )
        remote_metadata = context.remote_execution_metadata(worker_spec)

        logger.info(
            "execute_cell %s: source_hash=%s env_hash=%s "
            "input_hashes=%s mount_fps=%s table_fps=%s provenance=%s",
            cell_id,
            source_hash[:12],
            env_hash[:12],
            [_short_component(h) for h in input_hashes],
            [fp[:20] for fp in mount_fingerprints],
            [fp[:40] for fp in prov.table_fingerprints],
            provenance_hash[:12],
        )

        # A fetch that could not be checked, or whose bytes differ from its pin, fails the
        # cell before it runs: a cache hit would claim unverified bytes had not moved.
        if prov.fetch_error is not None:
            return refused_run(
                host,
                CellExecutionResult(
                    cell_id=cell_id,
                    success=False,
                    error=prov.fetch_error,
                    error_code=prov.fetch_error_code,
                    execution_method="error",
                ),
            )
        # Likewise a dataset the registry could not resolve or hand over.
        if prov.dataset_error is not None:
            return refused_run(
                host,
                CellExecutionResult(
                    cell_id=cell_id,
                    success=False,
                    error=prov.dataset_error,
                    execution_method="error",
                ),
            )
        # Locally each fetch is a read-only mount of its cached bytes. A remote worker can't
        # see this machine's paths, so there the bytes travel as inputs (``_add_fetch_inputs``).
        fetches_as_inputs = bool(prov.fetched) and is_http_executor_worker(worker_spec)
        if not fetches_as_inputs:
            mount_specs = [
                *mount_specs,
                *(
                    MountSpec(name=name, uri=path.resolve().as_uri(), mode=MountMode.READ_ONLY)
                    for name, path in prov.fetched.items()
                ),
            ]

        # Declared lake tables must resolve to snapshots before the cell runs (injection
        # needs them).
        try:
            manifest_tables = context.manifest_tables(prov.annotations.tables, prov.table_snapshots)
        except RuntimeError as e:
            return refused_run(
                host,
                CellExecutionResult(
                    cell_id=cell_id,
                    success=False,
                    error=str(e),
                    execution_method="error",
                ),
            )

        # ③ Cache check for THIS cell. A scratchpad cell's result is under its key over what
        # its runs read (``code_keys``), as those files are now.
        lookup_hash = provenance_hash
        on_reads = cell is not None and host.keys_on_reads(cell, worker_spec)
        if use_cache and on_reads:
            if worker_spec is not None and worker_spec.backend == WorkerBackendType.LOCAL:
                # Its run is a build of the lookup key, which a revert under the key over
                # its reads would not see running.
                try:
                    await anyio.to_thread.run_sync(
                        context.local_runs().refuse_if_running, cell_id, lookup_hash
                    )
                except RunRefused as exc:
                    return refused_run(
                        host,
                        CellExecutionResult(
                            cell_id=cell_id,
                            success=False,
                            error=str(exc),
                            execution_method="error",
                        ),
                    )
            resolved = await anyio.to_thread.run_sync(
                host.resolve_code_key, cell_id, provenance_hash
            )
            provenance_hash = resolved.key
        artifact_mgr = host.get_artifact_manager()
        consumed_vars = host.stored_variables(cell_id, provenance_hash)

        cached_artifact = None
        if cell is not None:
            current_display_outputs = cell.display_outputs or (
                [cell.display_output] if cell.display_output is not None else []
            )
        else:
            current_display_outputs = []
        # Gated on ``use_cache`` like the artifact lookup: replaying a leaf's display is a
        # cache hit, so ``# @nocache``, rw mounts, force and rerun would otherwise skip the
        # effect they exist to re-trigger.
        cached_display_outputs = (
            host.resolve_cached_display_outputs(
                cell_id,
                provenance_hash,
                current_display_outputs,
                fanout_variant,
            )
            if (cell is not None and use_cache)
            else []
        )
        # A leaf cell has no artifact, but its stdout/stderr are stored by provenance; replay
        # them so an unchanged re-run is instant.
        cached_console = (
            host.resolve_cached_console(cell_id, provenance_hash, variant=fanout_variant)
            if (cell is not None and use_cache)
            else None
        )
        team_pull: TeamPull | None = None
        if use_cache:
            cached_artifact, team_pull = await context.find_or_pull_outputs(
                cell_id,
                provenance_hash,
                consumed_vars,
                source_hash=source_hash,
                source=source,
                env_hash=env_hash,
                variant=fanout_variant,
            )
        if team_pull is not None and cell is not None:
            # The pull may have brought the run's displays and console.
            cached_display_outputs = host.resolve_cached_display_outputs(
                cell_id, provenance_hash, current_display_outputs, fanout_variant
            )
            cached_console = host.resolve_cached_console(
                cell_id, provenance_hash, variant=fanout_variant
            )

        if use_cache and cached_artifact is not None and consumed_vars:
            cached_artifact, cached_display_outputs = context.validate_output_hit(
                cell,
                cell_id,
                provenance_hash,
                consumed_vars,
                # An @each instance writes no table: its cell writes once, over them all.
                [] if each_item else prov.annotations.table_writes,
                cached_artifact,
                current_display_outputs,
                cached_display_outputs,
                fanout_variant,
            )
            # The hit may have just promoted it.
            cached_console = host.resolve_cached_console(
                cell_id, provenance_hash, variant=fanout_variant
            )

        # A leaf's record is its console and displays; a revert finds them under an older
        # version, promoted like a consumed variable's above. Its displays alone may match:
        # the run it reverts over could have made none.
        if (
            use_cache
            and cell is not None
            and not consumed_vars
            and cached_console is None
            and context.promote_reverted_leaf(
                cell_id, provenance_hash, len(current_display_outputs)
            )
        ):
            cached_display_outputs = host.resolve_cached_display_outputs(
                cell_id, provenance_hash, current_display_outputs
            )
            cached_console = host.resolve_cached_console(cell_id, provenance_hash)

        logger.info(
            "execute_cell %s: consumed_vars=%s use_cache=%s cache_hit=%s",
            cell_id,
            consumed_vars,
            use_cache,
            cached_artifact is not None
            or bool(cached_display_outputs)
            or cached_console is not None,
        )

        if cached_artifact is not None or (
            not consumed_vars and (cached_display_outputs or cached_console)
        ):
            if cell is not None:
                cell.drop_unsaved_uris(provenance_hash)
            # A fan-out writes back for its instances, once they all have run.
            if cached_artifact is not None and fanout_variant is None:
                refusal = await context.restore_gone_tables(cell_id, source)
                if refusal is not None:
                    return refused_run(
                        host,
                        CellExecutionResult(
                            cell_id=cell_id,
                            success=False,
                            error=refusal,
                            execution_method="error",
                        ),
                    )
            if remote_metadata.get("remote_transport") == "signed":
                remote_metadata.setdefault("remote_build_state", "ready")
            duration_ms = (time.time() - start_time) * 1000
            if cell:
                cell.cache_hit = True
                cell.display_outputs = list(cached_display_outputs)
                cell.display_output = cached_display_outputs[-1] if cached_display_outputs else None
                for var_name in consumed_vars:
                    canonical_id = artifact_mgr.cell_artifact_id(
                        cell_id, var_name, variant=fanout_variant
                    )
                    canonical_art = artifact_mgr.artifact_store.get_latest_version(
                        canonical_id,
                    )
                    if canonical_art:
                        uri = f"strata://artifact/{canonical_art.id}@v={canonical_art.version}"
                        cell.artifact_uris[var_name] = uri
                        cell.artifact_uri = uri  # backward compat
            cached_result = CellExecutionResult(
                cell_id=cell_id,
                success=True,
                outputs={},
                # A fan-out says this of the cell, once it has every instance's.
                **hit_console(
                    cached_console,
                    shows_this_key=fanout_variant is not None
                    or (cell is not None and cell.last_provenance_hash == provenance_hash),
                ),
                display_outputs=[output.model_dump() for output in cached_display_outputs],
                display_output=(
                    cached_display_outputs[-1].model_dump() if cached_display_outputs else None
                ),
                duration_ms=duration_ms,
                cache_hit=True,
                artifact_uri=(
                    (f"strata://artifact/{cached_artifact.id}@v={cached_artifact.version}")
                    if cached_artifact is not None
                    else (
                        cached_display_outputs[-1].artifact_uri if cached_display_outputs else None
                    )
                ),
                execution_method="cached",
                team_cache_principal=team_pull.principal if team_pull else None,
                team_cache_build_env=team_pull.build_env if team_pull else "",
                team_cache_saved_ms=team_pull.saved_ms if team_pull else 0,
                team_cache_promotion=team_pull.promotion if team_pull else None,
                from_team_cache=team_pull is not None,
            ).apply_remote_metadata(**remote_metadata)
            # A variant's hit is recorded by its fan-out, once every variant succeeded.
            if fanout_variant is None:
                host.record_successful_execution_provenance(
                    cell_id,
                    provenance_hash,
                    source_hash,
                    env_hash,
                    table_reads=prov.table_reads,
                    reads=prov.reads(*context.moved(cell_id)),
                    key_parts=prov.key_parts,
                )
            host.apply_execution_result_metadata(
                cell_id, cached_result, instance=fanout_variant is not None
            )
            return cached_result

        # ④ Cache miss: execute the cell, keyed as it stands (its reads complete the key).
        provenance_hash = lookup_hash
        refusal = context.table_write_refusal(source) or export_refusal(host, cell_id, source)
        if refusal is not None:
            return refused_run(
                host,
                CellExecutionResult(
                    cell_id=cell_id, success=False, error=refusal, execution_method="error"
                ),
            )
        # Outputs are renamed into the store from the run directory only when cells run as
        # this server's user; a harness user's are copied out first (it owns its run
        # directory and could still change a file in it).
        try:
            harness_user = resolve_harness_user()
        except LocalExecutionRefused:
            consume_files = share_inputs = False
        else:
            consume_files = harness_user is None
            share_inputs = not consume_files
        # Then the run's files sit beside the store's blobs, so the rename moves no bytes.
        run_parent = artifact_mgr.run_dir_parent() if consume_files else None
        with (
            run_directory(run_parent) as tmpdir,
            run_directory(run_parent) as result_tmpdir,
        ):
            output_dir = Path(tmpdir)
            # Every remote run is named: a signed one's build, and on any worker the run
            # recorded until its result arrives (``left_runs``).
            remote_build_id = (
                f"nbbuild-{uuid.uuid4().hex[:12]}"
                if worker_spec is not None and is_http_executor_worker(worker_spec)
                else None
            )
            remote_metadata = context.remote_execution_metadata(
                worker_spec,
                # Shown where it names a build row: a signed run's.
                remote_build_id=remote_build_id
                if worker_spec is not None and worker_transport(worker_spec) == "signed"
                else None,
            )

            # Force may skip upstream materialization, so missing inputs are allowed to surface
            # at execution time. Off the loop: an input folder can hold gigabytes.
            input_specs = await anyio.to_thread.run_sync(
                functools.partial(
                    context.load_input_blobs,
                    cell_id,
                    output_dir,
                    fanout_variant=fanout_variant,
                    # Inputs are links to the store's files, beside it, as no one else writes
                    # here. Not on Windows: an open link keeps the store from deleting its file.
                    link=consume_files and os.name != "nt",
                    # A harness user's: links to the session's one read-only copy of each.
                    share=share_inputs,
                )
            )
            if fetches_as_inputs:
                _add_fetch_inputs(input_specs, prov.fetched, output_dir)
            await anyio.to_thread.run_sync(
                context.add_dataset_inputs, input_specs, prov.datasets, output_dir
            )

            venv_path = host.venv_python

            # Mounts this server prepares are prepared before the run is keyed: it reads
            # this listing, which the one its key came from may have moved past.
            prepared_mounts: dict[str, ResolvedMount] | None = None
            listed: dict[str, ResolvedMount] = {}
            each_source: str | None = None
            if worker_spec is not None and (
                worker_spec.backend == WorkerBackendType.LOCAL
                or is_embedded_executor_worker(worker_spec)
            ):
                # An item's mount was listed for the run, not again per instance.
                listed = context.each_listed.get(cell_id, {}) if each_item else {}
                prepared_mounts = {
                    **listed,
                    **await context.prepare_mounts(
                        [m for m in mount_specs if m.name not in listed], cell_id
                    ),
                }
                if each_item is not None and each_item.path is not None:
                    # A file binds as a one-file mount: a Path, read-only, in every harness.
                    each_spec = parse_annotations(source, CellLanguage.PYTHON).each
                    assert each_spec is not None  # it has an item
                    each_source = each_spec["source"]
                    # A local item is keyed by its sha256, as a local mount's file is.
                    digests_path = listed[each_source].digests_path
                    prepared_mounts[each_spec["name"]] = ResolvedMount(
                        spec=MountSpec(name=each_spec["name"], uri=each_item.path.as_uri()),
                        local_path=each_item.path,
                        fingerprint=each_item.digest,
                        file_versions=(
                            {each_item.path.name: each_item.digest} if digests_path else None
                        ),
                        digests_path=digests_path,
                    )
                # Keyed over the cell's mounts only; an item's binding is not one of them.
                prov = prov.over_mounts(prepared_mounts)
                provenance_hash = run_key(prov)

            dispatched_mounts = mount_specs
            if each_item is not None and each_item.uri is not None:
                each_spec = parse_annotations(source, CellLanguage.PYTHON).each
                assert each_spec is not None  # it has an item
                dispatched_mounts = each.mounts_of_item(mount_specs, each_spec, each_item)

            # A run here or on an HTTP worker is an execution of the notebook's ledger: a
            # build with an attempt whose lease this process renews, open until its outputs
            # are stored. A remote one's transport build is another row, in the server's store.
            on_this_machine = (
                worker_spec is not None and worker_spec.backend == WorkerBackendType.LOCAL
            )
            if on_this_machine or remote_build_id is not None:
                try:
                    local_run = await anyio.to_thread.run_sync(
                        functools.partial(
                            context.local_runs().open,
                            cell_id=cell_id,
                            computation_key=provenance_hash,
                            variant=fanout_variant,
                            input_versions=context.input_refs(cell_id, fanout_variant),
                            timeout_seconds=timeout_seconds,
                            remote=not on_this_machine,
                            # A dead run's reads are unknown, so a scratchpad's is not
                            # resumed: its checkpoint may be of other code.
                            resume=use_cache and not host.notebook_state.scratchpad,
                            init=init,
                        )
                    )
                except RunRefused as exc:
                    return refused_run(
                        host,
                        CellExecutionResult(
                            cell_id=cell_id,
                            success=False,
                            error=str(exc),
                            execution_method="error",
                        ),
                    )
                context.open_runs[cell_id] = (
                    local_run,
                    context.local_runs().start_renewing(local_run),
                )
                restore = await anyio.to_thread.run_sync(
                    context.restore_manifest, local_run, output_dir
                )
            else:
                restore = None

            # Around its code: a cell after it reads whatever this run leaves.
            async with (
                runs.running(host.path, cell_id),
                context.tracking_remote_run(
                    worker_spec,
                    remote_build_id,
                    cell_id=cell_id,
                    source=source,
                    provenance_hash=provenance_hash,
                    env_hash=env_hash,
                    variant=fanout_variant,
                ),
            ):
                (
                    result,
                    result_output_dir,
                    execution_method,
                    resolved_mounts,
                ) = await context.dispatch_execution(
                    worker_spec,
                    source,
                    input_specs,
                    dispatched_mounts,
                    output_dir,
                    Path(result_tmpdir),
                    venv_path,
                    runtime_env,
                    timeout_seconds,
                    remote_build_id=remote_build_id,
                    mutation_defines=list(getattr(cell, "mutation_defines", []) or []),
                    stored_vars=context.stored_vars(
                        cell_id,
                        source,
                        variant=fanout_variant,
                        stochastic=prov.annotations.stochastic,
                    ),
                    tables=manifest_tables,
                    cell_id=cell_id,
                    cell_provenance_hash=provenance_hash,
                    local_run=local_run,
                    restore=restore,
                    resolved_mounts=prepared_mounts,
                )
            if remote_build_id and remote_metadata.get("remote_transport") == "signed":
                remote_metadata["remote_build_state"] = "ready"

            duration_ms = (time.time() - start_time) * 1000
            exec_result = context.parse_result(
                cell_id,
                result,
                duration_ms,
                execution_method,
            ).apply_remote_metadata(**remote_metadata)
            collected = await context.collect_output_dirs_off_loop(
                cell_id, source, result_output_dir
            )
            if not exec_result.success:
                context.keep_failed_output_dirs(
                    cell_id,
                    source,
                    result_output_dir,
                    provenance_hash,
                    env_hash,
                    collected,
                    variant=fanout_variant,
                )

            # The instance is keyed on its item, not on the folder the items are listed from.
            moved = (
                await asyncio.to_thread(
                    functools.partial(
                        moved_input,
                        prov.prepared,
                        prov.local_packages,
                        skip=(each_source,) if each_source else (),
                    )
                )
                if exec_result.success
                else None
            )
            if moved is not None and each_source is not None and each_item is not None:
                # The item's binding is no mount: name the file in the mount it came from.
                if not moved.startswith(LOCAL_PACKAGE) and moved.partition("/")[0] not in listed:
                    moved = f"{each_source}/{each_item.key}"
            if moved is not None:
                # Kept for this run only, as a ``# @stochastic`` run's outputs are.
                exec_result = dataclasses.replace(
                    exec_result, stderr=exec_result.stderr + moved_line(moved), moved_input=moved
                )

            # A scratchpad run is stored under its key over what it read, the key a
            # downstream cell then reads; one that cannot be keyed so is kept for itself.
            lookup_hash = provenance_hash
            code = result.get("code_reads") if exec_result.success and moved is None else None
            code_reads: dict[str, str] = {}
            code_stat: dict[str, list[int]] = {}
            recorded_code = False
            if code is not None:
                unkept = code["unstable"]
                if unkept is None and fanout_variant is not None and code["reads"]:
                    unkept = "an instance is not keyed on the files it read"
                if unkept is not None:
                    moved = unkept
                    exec_result = dataclasses.replace(
                        exec_result,
                        stderr=f"{exec_result.stderr}cache: skipped, {unkept}; its outputs "
                        "are kept for this run only.\n",
                        moved_input=moved,
                    )
                elif on_reads:
                    code_reads, code_stat = code["reads"], code["stat"]
                    provenance_hash = code_key(lookup_hash, code_reads)
                    recorded_code = True
                    # Keyed on what it imported, opened and listed: "its cached result will
                    # not change when that does" is no longer so.
                    exec_result = dataclasses.replace(
                        exec_result,
                        read_audit=[
                            f for f in exec_result.read_audit if f["code"] not in _KEYED_READS
                        ],
                    )

            # ⑤ Store artifacts for consumed variables.
            if exec_result.success:
                module_export_error = write_module_export_outputs(
                    host,
                    cell_id,
                    source,
                    result_output_dir,
                    # A value an exported def closes over is stored now: a run kept for
                    # itself stores it where no later run finds it either.
                    provenance_hash
                    if not prov.annotations.stochastic and moved is None
                    else derive_subkey(provenance_hash, f"run={uuid.uuid4().hex}"),
                    exec_result.outputs,
                    ran_ms=exec_result.duration_ms if fanout_variant is None else 0.0,
                )
                if module_export_error is not None:
                    exec_result = CellExecutionResult(
                        cell_id=cell_id,
                        success=False,
                        stdout=exec_result.stdout,
                        stderr=exec_result.stderr,
                        outputs=exec_result.outputs,
                        duration_ms=exec_result.duration_ms,
                        error=module_export_error,
                        execution_method=exec_result.execution_method,
                        mutation_warnings=exec_result.mutation_warnings,
                    ).apply_remote_metadata(**remote_metadata)

            if exec_result.success:
                store_error: str | None = None
                records: list[StagedVersion] = []

                def stage_records() -> list[StagedVersion]:
                    # Released with the variables, so the displays and console a hit
                    # replays or a reopen shows are never another run's.
                    records[:] = context.stage_run_records(
                        exec_result,
                        result_output_dir,
                        provenance_hash if moved is None else moved_key(provenance_hash),
                        # Kept by provenance so a hit replays this run's console.
                        provenance_hash if cacheable and moved is None else None,
                        source_hash=source_hash,
                        source=source,
                        env_hash=env_hash,
                        variant=fanout_variant,
                        computation_key=provenance_hash,
                    )
                    return records

                # What lands after its code ends: the tables, the mounts synced back.
                landing = bool(
                    (prov.annotations.table_writes and not each_item)
                    or any(spec.mode == MountMode.READ_WRITE for spec in mount_specs)
                )
                # A scratchpad's own run keeps a value it could not serialize, recorded on
                # the cell; a variant's or an item's would have nowhere to be recorded.
                unsaved_ok = (
                    host.notebook_state.scratchpad and fanout_variant is None and each_item is None
                )
                try:
                    stored_ok = await context.store_outputs(
                        cell_id,
                        result_output_dir,
                        provenance_hash,
                        input_hashes,
                        source_hash=source_hash,
                        source=source,
                        env_hash=env_hash,
                        variant=fanout_variant,
                        # Reported by whatever ran the cell (venv or remote worker); this
                        # process may not be on that machine.
                        build_env=str(result.get("build_env") or ""),
                        hardware=result.get("hardware") or {},
                        # What a teammate is told they saved; they never ran the cell, so it
                        # travels with the bytes.
                        build_duration_ms=exec_result.duration_ms,
                        collected=collected,
                        local_run=local_run,
                        stochastic=prov.annotations.stochastic or moved is not None,
                        run_outputs=exec_result.outputs,
                        unsaved_ok=unsaved_ok,
                        stage_records=stage_records,
                        consume_files=consume_files,
                        inputs=input_specs,
                        # Staged after the outputs, from the same files a display can reuse.
                        displayed={
                            str(output.get("file") or "") for output in exec_result.display_outputs
                        },
                    )
                except (UnsafeRunFile, TableWriteError, OutputNotSaved) as exc:
                    stored_ok, store_error = False, str(exc)
                await context.close_open_run(cell_id)
                if stored_ok:
                    context.show_run_records(exec_result, records)
                    if recorded_code:
                        await anyio.to_thread.run_sync(
                            host.record_code_reads, lookup_hash, code_reads, code_stat
                        )
                else:
                    logger.error(
                        "Cell %s executed OK but artifact storage failed.",
                        cell_id,
                    )
                    exec_result = _store_failure_result(
                        exec_result, store_error
                    ).apply_remote_metadata(**remote_metadata)

                if stored_ok:
                    # Only once artifacts are on disk: the publish reads them back, so a pull
                    # reproduces exactly what a local run stored.
                    await context.push_to_team_store(
                        cell_id=cell_id,
                        source=source,
                        # Its console was kept under its key only then (stage_records).
                        records_key=provenance_hash if cacheable and moved is None else None,
                        variant=fanout_variant,
                    )

                # ⑥ Sync back read-write mounts. A worker syncs its own and reports what
                # was written in its result.
                mount_writes = _worker_mount_writes(result, mount_specs)
                if exec_result.success and resolved_mounts:
                    try:
                        mount_writes = await context.sync_back_mounts(resolved_mounts)
                    except Exception as exc:
                        logger.exception(
                            "Failed to sync-back RW mounts for cell %s",
                            cell_id,
                        )
                        exec_result = _mount_sync_failure_result(
                            exec_result, exc
                        ).apply_remote_metadata(**remote_metadata)
                # A failed write's partway too: what was keyed meanwhile is stale once
                # they have landed.
                if landing:
                    with anyio.CancelScope(shield=True):
                        await runs.mint_after(host.path, cell_id)
                    landing = False
                if exec_result.success:
                    context.store_mount_writes(
                        cell_id,
                        provenance_hash,
                        mount_writes,
                        source_hash=source_hash,
                        source=source,
                        env_hash=env_hash,
                    )
                    if fanout_variant is not None:
                        # Recorded by the fan-out, once every variant has succeeded.
                        context.variant_writes.setdefault(cell_id, []).extend(mount_writes)
                    else:
                        good_key = provenance_hash if moved is None else moved_key(provenance_hash)
                        context.record_good_run(
                            cell_id,
                            # Under a key no check makes: the cell stays stale.
                            good_key,
                            source_hash,
                            env_hash,
                            prov
                            if moved is None
                            else dataclasses.replace(
                                prov, key_parts=moved_parts(prov.key_parts, moved)
                            ),
                            mount_writes,
                        )
                        if cell is not None and unsaved_ok:
                            _record_unsaved(host.path, cell, good_key, exec_result.outputs)

            host.persist_display_outputs(
                cell_id,
                exec_result.display_outputs if exec_result.success else None,
            )
            host.apply_execution_result_metadata(
                cell_id, exec_result, instance=fanout_variant is not None
            )
            return exec_result

    except asyncio.CancelledError:
        if provenance_hash is not None and context.received_output_files.get(cell_id):
            # Cancelled mid-run: keep what the worker already uploaded, as on a loss.
            context.keep_failed_output_dirs(
                cell_id, source, None, provenance_hash, env_hash, variant=fanout_variant
            )
        raise
    except RemoteExecutionError as e:
        duration_ms = (time.time() - start_time) * 1000
        if provenance_hash is not None and context.received_output_files.get(cell_id):
            # No result came back, so what the worker uploaded is all there is.
            context.keep_failed_output_dirs(
                cell_id, source, None, provenance_hash, env_hash, variant=fanout_variant
            )
        error_result = CellExecutionResult(
            cell_id=cell_id,
            success=False,
            duration_ms=duration_ms,
            error=str(e),
            stdout=e.stdout,
            stderr=e.stderr,
        ).apply_remote_metadata(
            **remote_metadata,
            remote_build_state=e.remote_build_state,
            remote_error_code=e.remote_error_code,
        )
        host.persist_display_outputs(cell_id, None)
        host.apply_execution_result_metadata(cell_id, error_result)
        return error_result
    except Exception as e:
        duration_ms = (time.time() - start_time) * 1000
        if provenance_hash is not None and context.received_output_files.get(cell_id):
            # No result came back, so what the worker uploaded is all there is.
            context.keep_failed_output_dirs(
                cell_id, source, None, provenance_hash, env_hash, variant=fanout_variant
            )
        shown = local_run.console if local_run is not None else {}
        if isinstance(e, TimeoutError) and is_a_deadline(e):
            timeout_result = CellExecutionResult(
                cell_id=cell_id,
                success=False,
                stdout=shown.get("stdout", ""),
                stderr=shown.get("stderr", ""),
                duration_ms=duration_ms,
                error=context.timeout_message(cell_id, timeout_seconds),
            ).apply_remote_metadata(**remote_metadata)
            host.persist_display_outputs(cell_id, None)
            host.apply_execution_result_metadata(cell_id, timeout_result)
            return timeout_result
        # A step after the run failed: what the run printed still stands.
        error_result = CellExecutionResult(
            cell_id=cell_id,
            success=False,
            stdout=exec_result.stdout if exec_result is not None else shown.get("stdout", ""),
            stderr=exec_result.stderr if exec_result is not None else shown.get("stderr", ""),
            duration_ms=duration_ms,
            error=f"Execution failed: {e}",
            mutation_warnings=exec_result.mutation_warnings if exec_result is not None else [],
        ).apply_remote_metadata(**remote_metadata)
        host.persist_display_outputs(cell_id, None)
        host.apply_execution_result_metadata(cell_id, error_result)
        return error_result
    finally:
        # Stopped, or failed, between those effects and the token after them.
        if landing:
            with anyio.CancelScope(shield=True):
                await runs.mint_after(host.path, cell_id)


@asynccontextmanager
async def _showing(
    host: ExecutorHost, cell_id: str, local_run: LocalRun | None
) -> AsyncGenerator[None]:
    """Show what the run prints while its harness runs, and keep the end of it on the run."""
    if local_run is None:
        yield
        return
    async with console_relay.relaying(local_run.build_id, host.id, cell_id) as shown:
        try:
            yield
        finally:
            local_run.console = shown.received()


async def dispatch_local(
    host: ExecutorHost,
    context: LocalDispatchContext,
    source: str,
    input_specs: dict[str, dict[str, str]],
    mount_specs: list[MountSpec],
    output_dir: Path,
    venv_path: Path | None,
    runtime_env: dict[str, str],
    timeout_seconds: float,
    mutation_defines: list[str] | None = None,
    stored_vars: list[str] | None = None,
    tables: dict[str, dict[str, Any]] | None = None,
    cell_id: str | None = None,
    local_run: LocalRun | None = None,
    restore: dict[str, Any] | None = None,
    resolved_mounts: dict[str, ResolvedMount] | None = None,
) -> tuple[dict[str, Any], Path, str, dict[str, ResolvedMount]]:
    """Run the direct local execution path, on *resolved_mounts* if already prepared."""
    result = None
    execution_method = "cold"
    if resolved_mounts is None:
        resolved_mounts = await context.prepare_mounts(mount_specs, cell_id)
    on_event = None
    if local_run is not None:
        publish = context.local_runs().event_handler(local_run, output_dir)
        build_id = local_run.build_id

        async def on_event(event: dict[str, Any]) -> None:
            if event.get(EVENT_KEY) == CONSOLE_EVENT:
                console_relay.feed(build_id, event["stream"], event["text"])
            else:
                await publish(event)

    with context.run_token(timeout_seconds) as run_token:
        manifest_path = await in_thread(
            functools.partial(
                context.write_manifest,
                source,
                input_specs,
                output_dir,
                runtime_env,
                resolved_mounts,
                mutation_defines=mutation_defines,
                stored_vars=stored_vars,
                tables=tables,
                cell_id=cell_id,
                run_token=run_token,
                restore=restore,
                events=on_event is not None,
                live_console=local_run is not None,
            )
        )

        # Without an interpreter nothing runs, not even in a pre-started warm process:
        # _run_harness refuses below. A scratchpad cell with env overrides runs cold: its
        # warm worker imported the base image before any override (``_write_manifest``).
        warm_ok = not (host.notebook_state.scratchpad and runtime_env)
        if context.pool is not None and venv_path is not None and warm_ok:
            from strata.notebook.pool import PooledCellExecutor

            try:
                async with _showing(host, cell_id or "", local_run):
                    pool_result = await PooledCellExecutor.execute_with_pool(
                        context.pool,
                        manifest_path,
                        host.path,
                        timeout_seconds,
                        run_token=run_token,
                        on_event=on_event,
                    )
            except RunFenced as exc:
                pool_result = _fenced_result(exc)
            if pool_result is not None:
                result = pool_result
                execution_method = "warm"
                logger.debug(
                    "Executed cell %s with warm process",
                    manifest_path.parent.name,
                )

    if result is None:
        # A token of its own: a warm process that could not take the cell may have spent
        # some of the first one's time, and anything it left running keeps no live token.
        with context.run_token(timeout_seconds) as run_token:
            async with _showing(host, cell_id or "", local_run):
                result = await context.run_harness(
                    manifest_path,
                    venv_path,
                    timeout_seconds,
                    run_token=run_token,
                    on_event=on_event,
                )

    harness_died = result.pop(HARNESS_DIED, False)
    if not result.get("success") and local_run is not None:
        for stream, text in local_run.console.items():
            # A result with no console is of a run that was stopped. A harness that died left
            # what its process wrote past the capture, a library's or a child's.
            if harness_died or not result.get(stream):
                result[stream] = text + result.get(stream, "")
    return result, output_dir, execution_method, resolved_mounts


async def run_harness(
    host: ExecutorHost,
    harness_path: Path,
    harness_env: Callable[[dict[str, str] | None], dict[str, str] | None],
    manifest_path: Path,
    venv_python: Path | None,
    timeout_seconds: float,
    *,
    run_token: str | None = None,
    on_event: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    """Run the harness on the notebook's interpreter; no-op if ``venv_python`` is None.

    Never through ``uv run``, which syncs the environment first: an edit to
    ``pyproject.toml`` would then install into an environment other notebooks share.

    A *run_token* goes to the harness on its stdin. With *on_event*, the harness
    gets a pipe for its event lines (``run_channel``), relayed there in order.
    """
    if venv_python is None:
        return {
            "success": False,
            "error": _no_interpreter_message(host),
            "stderr": "",
            "stdout": "",
            "variables": {},
        }
    try:
        harness_user = resolve_harness_user()
    except LocalExecutionRefused as exc:
        return _refused_result(exc)
    if venv_python.is_absolute() and not venv_python.exists():
        # ``uv run`` rebuilt a deleted environment unasked; a bare ENOENT says nothing.
        return {
            "success": False,
            "error": (
                f"Notebook environment is not ready: its interpreter {venv_python} is gone. "
                "Sync the environment, then run the cell again."
            ),
            "stderr": "",
            "stdout": "",
            "variables": {},
        }
    # -P: this package's directory stays off sys.path, where its datasets.py and
    # tables.py would shadow the cell's own packages.
    cmd = [str(venv_python), "-P", str(harness_path), str(manifest_path)]

    # New process group so cancel can signal the whole descendant tree (DataLoader
    # workers, multiprocessing pools); ``proc.kill()`` alone leaks children.

    from strata.notebook.process_tree import subprocess_kwargs_for_new_group

    await in_thread(hand_over, manifest_path.parent, harness_user)
    lifeline_fds, lifeline_vars = lifeline_handoff()
    # The event pipe: the harness inherits the write end and keeps it from its
    # children, so EOF on the read end is the harness exiting. None on Windows,
    # which passes no descriptors.
    events_fds: tuple[int, ...] = ()
    events_vars: dict[str, str] = {}
    read_fd = -1
    if on_event is not None and sys.platform != "win32":
        read_fd, write_fd = os.pipe()
        events_fds = (write_fd,)
        events_vars = {EVENTS_FD_ENV: str(write_fd)}
    async with RunScope("Cell execution") as scope:
        try:
            proc = scope.own(
                await asyncio.create_subprocess_exec(
                    *cmd,
                    cwd=str(host.path),
                    stdin=asyncio.subprocess.PIPE if run_token is not None else None,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=in_environment(
                        identity_env(
                            harness_env({**lifeline_vars, **events_vars}), harness_user, host.path
                        ),
                        venv_python,
                    ),
                    pass_fds=(*lifeline_fds, *events_fds),
                    **spawn_kwargs(harness_user),
                    **subprocess_kwargs_for_new_group(),
                )
            )
        except BaseException:
            if read_fd >= 0:
                os.close(read_fd)
            raise
        finally:
            for fd in events_fds:
                os.close(fd)
        # Leaving the scope by any exception (cancellation, the timeout below, anything
        # else) stops the harness's process tree and the relay.
        relay = (
            scope.start(relay_events(read_fd, on_event, proc))
            if events_fds and on_event is not None
            else None
        )

        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(None if run_token is None else f"{run_token}\n".encode()),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            raise TimeoutError() from None
        # The harness has exited, so every line it wrote is in the pipe; EOF follows
        # unless a child of the cell still holds the write end, which the harness kept
        # from them, so a short wait is the guard, not the mechanism.
        fenced = None
        if relay is not None:
            try:
                fenced = await asyncio.wait_for(relay, timeout=EVENTS_DRAIN_SECONDS)
            except TimeoutError as exc:
                if not is_a_deadline(exc):
                    raise  # the relay's own failure, which stopped the run
                logger.warning(
                    "Event pipe of cell run pid=%s still open after exit; stopped reading",
                    proc.pid,
                )
    if fenced is not None:
        return _fenced_result(fenced)

    # Separate from manifest.json and user files like result.json. Absent means the
    # harness crashed before its finally block (typically an import error): surface
    # stderr instead of "Unknown error".
    result_path = manifest_path.parent / "harness-result.json"
    if not result_path.exists():
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        console = stderr_text
        if proc.returncode is not None and proc.returncode < 0:
            # Killed (the OOM killer, a crash): the cell says so, then the last of what it
            # printed (a fault handler's trace), all of which stays its console.
            error = ended_early_message(proc.returncode)
            if last := stderr_text.strip().splitlines()[-_STDERR_LINES_IN_ERROR:]:
                error += "\n\n" + "\n".join(last)
        else:
            # What it printed is the error, so it is not its console too: the cell would
            # show it twice (#1877).
            error = stderr_text.strip() or "Harness exited without producing a result manifest"
            console = ""
        return {
            HARNESS_DIED: True,
            "success": False,
            "error": error,
            "stderr": console,
            "stdout": stdout.decode("utf-8", errors="replace") if stdout else "",
            "variables": {},
        }
    return json.loads(read_run_file(result_path.parent, result_path.name))


def _record_unsaved(path: Path, cell: Any, key: str, outputs: dict[str, Any]) -> None:
    """Record what a scratchpad run under *key* kept but could not serialize, on the cell
    and in runtime.json, so a reload or a restart still knows (``stored_variables``)."""
    unsaved = {
        name: output["error"]
        for name, output in outputs.items()
        if isinstance(output, dict) and output.get("error")
    }
    unsaved_key = key if unsaved else None
    if (unsaved_key, unsaved) != (cell.unsaved_key, cell.unsaved_outputs):
        cell.unsaved_key, cell.unsaved_outputs = unsaved_key, unsaved
        try:
            persist_cell_unsaved(path, cell.id, unsaved_key, unsaved)
        except (OSError, NotebookQuiesced):
            # Its outputs are stored; a lost record costs a run after a restart.
            logger.exception("Failed to record what cell %s could not save", cell.id)
    cell.drop_unsaved_uris(key)
