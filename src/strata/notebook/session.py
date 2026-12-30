"""Session management for open notebooks."""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import itertools
import json
import logging
import re
import shutil
import subprocess
import sys
import threading
import time as _time
import tomllib
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio.to_thread
import cellgraph as cg
from vestigo.file_modes import PASS_THROUGH_DIR, private_dir
from vestigo.provenance import derive_subkey

from strata.notebook import console_relay, each, nonce, output_file_relay
from strata.notebook.annotation_validation import (
    hidden_read_hint,
    hidden_read_source,
    sql_result_hint,
    unnamed_sql_results,
    validate_cell_annotations,
)
from strata.notebook.annotations import parse_annotations
from strata.notebook.code_keys import CodeIndex, Resolved, code_key
from strata.notebook.dag import NotebookDag
from strata.notebook.dependencies import (
    UV_INSTALL_TIMEOUT,
    DependencyChangeResult,
    EnvironmentOperationLog,
    RequirementsImportResult,
    import_environment_yaml_text,
    import_requirements_text,
    list_dependencies,
    list_r_packages,
)
from strata.notebook.env import (
    LocalPackages,
    compute_execution_env_hash,
    compute_lockfile_hash,
    installed_record,
    local_packages,
    narrow_env_for_provenance,
)
from strata.notebook.environment_jobs import EnvironmentJobs, EnvironmentJobSnapshot
from strata.notebook.execution_result import CachedConsole
from strata.notebook.graph import analysis_with, analyze_notebook, mounts_of
from strata.notebook.immutability import MutationWarning, shared_read_warning
from strata.notebook.inputs import InputFingerprints
from strata.notebook.keys import (
    AFTER,
    CellKey,
    InputNotFingerprinted,
    after_fingerprints,
    after_parts,
    cell_key,
    input_parts,
)
from strata.notebook.models import (
    AnnotationDiagnostic,
    CellLanguage,
    CellOutput,
    CellStaleness,
    CellState,
    CellStatus,
    DatasetSpec,
    InputWeight,
    MountMode,
    MountSpec,
    NotebookState,
    StalenessReason,
    VariantGroupState,
    VariantMember,
    WorkerSpec,
)
from strata.notebook.mounts import local_mount_path, resolve_cell_mounts
from strata.notebook.parser import parse_notebook
from strata.notebook.presence import SessionPresence
from strata.notebook.provenance import (
    cell_provenance_inputs,
    compute_provenance_hash,
    compute_source_hash,
)
from strata.notebook.python_versions import (
    read_requested_python_minor,
    read_venv_runtime_python_version,
)
from strata.notebook.read_audit import (
    UNDECLARED_IMPORT,
    UNDECLARED_LISTING,
    UNDECLARED_READ,
    WORK_DIR_READ,
    fingerprint,
)
from strata.notebook.run_diagnostics import run_diagnostics
from strata.notebook.runtime_state import (
    MAX_EXECUTION_SAMPLES,
    EnvironmentRuntime,
    RRuntime,
    how_last_got,
    load_runtime_state,
    persist_cell_execution_sample,
    persist_cell_run_diagnostics,
    persist_environment_synced_lockfile_hash,
    save_runtime_state,
)
from strata.notebook.staleness_explanations import (
    CausalityChain,
    StaleCell,
    explain_staleness,
    skip_none,
    stale_reasons,
)
from strata.notebook.tables import without_empty_table_nonce
from strata.notebook.timing import NotebookTimingRecorder
from strata.notebook.workers import (
    WorkerBackendType,
    build_worker_catalog,
    is_embedded_executor_worker,
    one_policy_read,
    resolve_worker_spec,
    worker_runtime_identity,
    worker_supports_notebook_execution,
)
from strata.notebook.writer import (
    _is_sensitive_env_key,
    _renv_sync,
    _uv_sync,
    drop_blanked_secrets,
    update_cell_display_outputs,
    update_environment_metadata,
)

if TYPE_CHECKING:
    from vestigo.sql_backend import SqlDialect
    from vestigo.store import ArtifactVersion

    from strata.notebook.artifact_integration import NotebookArtifactManager
    from strata.notebook.pool import WarmProcessPool
    from strata.notebook.secret_manager import SecretFetchResult
    from strata.notebook.ws_payloads import SessionClosedReason

logger = logging.getLogger(__name__)
# What a Python cell's error says of a name nothing defined.
_NAME_ERROR = re.compile(r"NameError: name '(\w+)' is not defined")
# Also pandas' ``query`` / ``eval`` for an ``@name`` it cannot find. Its bare ``name '…'``
# form is a missing column, which ``@reads`` cannot fix.
_UNDEFINED_NAME = re.compile(
    r"NameError: name '(\w+)' is not defined"
    r"|UndefinedVariableError: local variable '(\w+)' is not defined"
)
# Per cell, the undeclared paths whose fingerprints are kept and checked again.
CHECKED_READS = 100
# Which a cell's fingerprints keep first: its data before its imports.
_CHECKED_FIRST = (UNDECLARED_READ, WORK_DIR_READ, UNDECLARED_LISTING, UNDECLARED_IMPORT)

_VARIANT_LINE_RE = re.compile(
    r"^(\s*#\s*@variant\s+\S+\s+)\S+(.*)$",
    re.MULTILINE,
)


def _same_key_scheme(cell: CellState) -> bool:
    """Whether *cell*'s recorded source hash is a definition key of this key scheme.

    A record from another ``PARTS_SCHEMA`` holds another formula's key, which never
    matches: the cell was not edited, the scheme changed.
    """
    parts = cell.last_key_parts
    return parts is None or parts.get("parts_schema") == cg.PARTS_SCHEMA


def _next_variant_name(active_name: str, taken: set[str]) -> str:
    """Return ``<active>_copy`` (or ``<active>_copy2``, ``_copy3``, …)."""
    candidate = f"{active_name}_copy"
    if candidate not in taken:
        return candidate
    n = 2
    while f"{active_name}_copy{n}" in taken:
        n += 1
    return f"{active_name}_copy{n}"


def _rewrite_variant_annotation(source: str, group: str, new_name: str) -> str:
    """Replace the first ``# @variant <group> <old>`` line with ``<new>``.

    Prepends a fresh annotation if the source has none, so the new sibling still
    joins the group.
    """
    new_source, count = _VARIANT_LINE_RE.subn(rf"\g<1>{new_name}\g<2>", source, count=1)
    if count == 0:
        return f"# @variant {group} {new_name}\n{source}"
    return new_source


def stored_display(artifact: ArtifactVersion) -> tuple[dict[str, Any], int] | None:
    """A display artifact's own description and its run's display count.

    ``None`` for an artifact written before displays recorded themselves; callers
    fall back to the cell's current description.
    """
    params = artifact.params
    if "display" not in params or "display_count" not in params:
        return None
    return json.loads(params["display"]), int(params["display_count"])


def cell_test_input_fingerprint(inputs: list[str], env_hash: str) -> str:
    """Fingerprint of a cell's provenance inputs, for its test result's stale flag."""
    stable = [without_empty_table_nonce(fingerprint) for fingerprint in inputs]
    return compute_provenance_hash(stable, "", env_hash)


@dataclass(frozen=True)
class _OutsideWorld:
    """What one cell's staleness depends on beyond this process.

    Gathered before the staleness lock is taken: it reaches a catalog, a registry
    and ``@fetch`` URLs, and the broadcast path takes the lock on the event loop.
    """

    inputs: InputFingerprints
    has_rw_mount: bool
    # A SQL cell's identity with its local database probed (``_probed_reopen_identity``).
    reopen_identity: str | None = None


@dataclass
class ExecutionSample:
    """One execution timing sample for profiling and estimates."""

    # None when the time is unknown; totals and savings skip it.
    duration_ms: float | None
    cache_hit: bool
    # Set only for a shared team store hit: who computed it and what their run cost.
    # The estimator prices a hit against the last local uncached run, which a
    # teammate's hit never had, so the saving rides on the sample.
    from_team: bool = False
    team_principal: str | None = None
    team_saved_ms: int = 0
    team_promotion: str | None = None
    # What the run a local hit stands for cost, from that run's record. An edit run and
    # undone costs differently from the run a hit replays, so a cell's last run can't say.
    hit_run_ms: int = 0


@dataclass
class DependencyMutationOutcome:
    """Result of a notebook dependency mutation."""

    result: DependencyChangeResult
    staleness_map: dict[str, CellStaleness]


@dataclass
class RequirementsImportOutcome:
    """Result of importing notebook dependencies from requirements text."""

    result: RequirementsImportResult
    staleness_map: dict[str, CellStaleness]


@dataclass(frozen=True)
class CellStateSnapshot:
    """Per-cell state slice used to diff before/after a staleness recompute.

    ``reasons`` keeps recorded order; ``causality`` is the wire-format chain with
    None fields stripped, or ``None`` when the cell has none.
    """

    status: str
    reasons: tuple[str, ...]
    causality: dict[str, Any] | None
    changed_reads: tuple[str, ...] = ()


def _directory_identity(path: Path) -> tuple[int, int] | None:
    """``(device, inode)`` of *path*, or ``None`` if it is gone."""
    try:
        stat = path.stat()
    except OSError:
        return None
    return stat.st_dev, stat.st_ino


class NotebookSession:
    """Holds state for one open notebook."""

    def __init__(
        self,
        notebook_state: NotebookState,
        path: Path,
        *,
        fetch_secrets: bool = True,
        ledger_dialect: SqlDialect | None = None,
    ):
        """``fetch_secrets=False`` leaves the first fetch to :meth:`refresh_secrets_async`;
        *ledger_dialect* puts the notebook's ledger on another SQL backend than SQLite."""
        from strata.notebook.env_backend import EnvironmentBackend, get_backend

        self.id: str = str(uuid.uuid4())
        self.notebook_state = notebook_state
        self.path = Path(path)
        # Unset until a sync or ``refresh_environment_runtime`` records it; while None,
        # cells do not run. Seeding it from an existing .venv would let a sync that
        # raises on open leave cells running in the old environment with no notice.
        self.venv_python: Path | None = None
        # The last ``analyze_notebook`` of the notebook; the DAG is its graph.
        self.analysis: cg.Analysis | None = None
        self.dag: NotebookDag | None = None
        # None when the build succeeded; consumers must tell "no dependencies" from
        # "could not be computed".
        self.dag_error: str | None = None
        self.backend: EnvironmentBackend = get_backend(self.path)
        self._project_refresh = asyncio.Lock()
        self._lock_refresh = asyncio.Lock()
        # The lock hash a run last asked a sync for: a sync that fails is not asked again.
        self._lock_sync_asked: str | None = None
        # Leaf keys the team store had no console for: an R leaf with only a console never
        # stores one, so without this every run would ask.
        self.team_leaf_misses: set[tuple[str, str]] = set()

        from strata.notebook.artifact_integration import SHARED_INPUTS_DIR, NotebookArtifactManager

        # The harness user passes through to its per-run directories and the
        # fetched and mounted inputs here; what else is here is the server's.
        private_dir(path / ".strata", PASS_THROUGH_DIR)
        output_file_relay.remove_crashed_uploads(path / ".strata" / "uploads")
        # The directory this session opened, to tell it from one later put at the same path.
        self._directory_identity = _directory_identity(path)
        self.artifact_manager = NotebookArtifactManager(
            notebook_id=notebook_state.id,
            artifact_dir=path / ".strata" / "artifacts",
            dialect=ledger_dialect,
            shared_inputs_parent=path / ".strata" / SHARED_INPUTS_DIR,
        )

        # One staleness computation at a time: it mutates the cells it walks (status,
        # staleness, artifact uris), and an off-loop walk and an on-loop recompute
        # would overwrite each other's status, which the cascade planner reads.
        # Reentrant so the off-loop wrapper can hold it across its call. A threading
        # lock because a session outlives any single event loop, and an asyncio.Lock
        # awaited from another loop never wakes.
        self._staleness_lock = threading.RLock()
        # How many times each cell was marked running: a walk off the loop tells by it
        # which runs began while it read.
        self._running_marks: dict[str, int] = {}
        # When each cell was last marked running, on this process's monotonic clock.
        self._running_since: dict[str, float] = {}
        # The run's ``cell_variant_progress`` payloads kept for a page opened mid-run.
        self._fanout_progress: dict[str, list[dict[str, Any]]] = {}
        # A scratchpad's code keys as last observed, by lookup key, and each cell's lookup
        # key in the last pass. A pass observes before it takes the staleness lock, never
        # inside it (``resolve_code_key``). Runs' threads record while others observe: an
        # observation is kept only if no run recorded under its lookup meanwhile. Counts
        # are never pruned: one put back to zero could match an observer's again.
        self._code_seen: dict[str, Resolved] = {}
        self._code_recorded: dict[str, int] = {}
        self._code_seen_lock = threading.Lock()
        self._code_lookups: dict[str, str] = {}
        # Local mounts a staleness check found too much of unhashed, as
        # ``(digests_path, root)``, and the task hashing each (``_hash_mounts``).
        self._mounts_to_hash: set[tuple[Path, Path]] = set()
        # A SQL cell's probe that did not give the identity its run recorded, by
        # ``(cell id, recorded identity)``: what it gave, ``None`` for a failed probe. Not
        # probed again until a run records another, so a database being written is not
        # opened on every pass.
        self._probe_misses: dict[tuple[str, str], str | None] = {}
        self._mount_hashing: dict[tuple[Path, Path], asyncio.Task[None]] = {}
        self._mount_hash_lock = threading.Lock()

        self.warm_pool: WarmProcessPool | None = None
        # Set by SessionManager.close_session; an environment job outliving the session must
        # not start pools that nothing will drain.
        self.closed = False
        self.r_warm_pool: WarmProcessPool | None = None

        # The manager swaps in its own clock, so tests can age a session.
        self.activity_clock: Callable[[], float] = _time.time
        self.last_accessed: float = self.activity_clock()
        # (principal, tenant) of whoever opened it; open reuses it only for them,
        # and MCP hides it from other tenants.
        self.opened_by: tuple[str, str | None] | None = None
        # Opened by someone who may only read it, so nothing was prepared to run its
        # cells; the next open by someone who may write does that.
        self.opened_for_reading = False

        # Seeded from ``.strata/runtime.json`` so the cache-savings figure survives a restart.
        self.execution_history: dict[str, list[ExecutionSample]] = (
            self._load_persisted_execution_history()
        )

        self.causality_map: dict[str, CausalityChain] = {}

        self.presence = SessionPresence()

        # Keyed by (variable, reference), with when: staleness re-asks the registry at
        # most every ``datasets.STALE_CHECK_SECONDS``.
        self._dataset_checks: dict[tuple[str, str], tuple[float, str]] = {}
        # Cell id -> input fingerprint a test result is compared to, set by each
        # staleness pass so serializing a cell never reads the outside world.
        self._cell_test_inputs: dict[str, str] = {}

        self.environment_sync_state: str = "unknown"
        self.environment_sync_error: str | None = None
        self.environment_sync_notice: str | None = None
        self.environment_last_synced_at: int | None = None
        self.environment_last_sync_duration_ms: int | None = None
        self.environment_python_version: str = ""
        self.environment_interpreter_source: str = "unknown"
        self.environment_job: EnvironmentJobSnapshot | None = None
        self.environment_job_history: list[EnvironmentJobSnapshot] = []
        self.environment_job_task: asyncio.Task[None] | None = None
        self._environment_state_lock = threading.RLock()
        self._synchronous_environment_mutation: str | None = None
        self.environment_jobs = EnvironmentJobs(self)
        # The last secret fetch and the ``[secret_manager]`` config it was made for.
        self._secret_fetch: tuple[dict[str, Any], SecretFetchResult | None] | None = None
        try:
            self.environment_jobs.load_history()
            self._analyze_and_build_dag()
            self._run_annotation_validation()
            # Merge manager secrets into env before cells see it.
            if fetch_secrets:
                self.refresh_secrets()
            else:
                self._merge_secrets()
        except BaseException:
            # No session comes back to close the store it opened.
            self.artifact_manager.close()
            raise

    def _merge_secrets(self) -> None:
        """Merge the last secret fetch into env, unless ``[secret_manager]`` changed since.

        Updates ``notebook_state.env`` and the ``env_sources`` / ``env_fetch_error`` /
        ``env_fetched_at`` fields in place; with no fetch every key is stamped
        ``manual``. Mirrors the env into each cell's resolved env, which the executor
        reads. A reload lands here rather than refetching: a fetch is a network call,
        so it happens on open and on refresh only.
        """
        from strata.notebook.secret_manager.session_integration import merge_secrets_into_state

        result = None
        if self._secret_fetch is not None:
            config, fetched = self._secret_fetch
            if config == self.notebook_state.secret_manager_config:
                result = fetched
        merge_secrets_into_state(self.notebook_state, result)
        # Preserve cell-level overrides, as update_notebook_env_endpoint does.
        for cell in self.notebook_state.cells:
            resolved = dict(self.notebook_state.env)
            resolved.update(cell.env_overrides or {})
            cell.env = resolved

    def refresh_secrets(self) -> None:
        """Re-fetch secrets and re-merge into env, blocking; servers use the async form."""
        from strata.notebook.secret_manager import fetch_configured_secrets

        config = dict(self.notebook_state.secret_manager_config)
        self._secret_fetch = (config, fetch_configured_secrets(self.notebook_state))
        self._merge_secrets()

    async def refresh_secrets_async(self) -> None:
        """Re-fetch secrets in a worker thread and re-merge into env (the Refresh button).

        Gives up after ``SECRET_FETCH_TIMEOUT_SECONDS`` and records that as the fetch
        error. Recomputes staleness when the merge changed a cell's env, since a
        referenced secret enters provenance.
        """
        from strata.notebook.secret_manager import SecretFetchResult, fetch_configured_secrets
        from strata.notebook.secret_manager.provider import SECRET_FETCH_TIMEOUT_SECONDS

        config = dict(self.notebook_state.secret_manager_config)
        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(fetch_configured_secrets, self.notebook_state),
                SECRET_FETCH_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            result = SecretFetchResult.failure(
                str(config.get("provider") or ""),
                f"The secret manager did not answer within {SECRET_FETCH_TIMEOUT_SECONDS:g}s.",
            )
        envs_before = [cell.env for cell in self.notebook_state.cells]
        # Recorded against the config it used, so a reload that changed the config
        # meanwhile does not merge it.
        self._secret_fetch = (config, result)
        self._merge_secrets()
        if [cell.env for cell in self.notebook_state.cells] != envs_before:
            from strata.notebook.ws import RunningNow

            await self.compute_staleness_async(RunningNow(self.id))

    def _run_annotation_validation(
        self, previous: dict[str, list[AnnotationDiagnostic]] | None = None
    ) -> None:
        """Validate annotations across all cells (on open/reload only).

        A diagnostic is logged once: not again while the cell keeps carrying it, nor
        when ``previous`` (the cells a reload replaced) already held it.
        """
        for cell in self.notebook_state.cells:
            seen = (
                previous.get(cell.id, []) if previous is not None else cell.annotation_diagnostics
            )
            diagnostics = validate_cell_annotations(cell, self.notebook_state, self.analysis)
            cell.annotation_diagnostics = diagnostics
            for d in diagnostics:
                if d in seen:
                    continue
                logger.warning(
                    "annotation diagnostic notebook=%s cell=%s code=%s: %s",
                    self.notebook_state.id,
                    cell.id,
                    d.code,
                    d.message,
                )

    def mark_environment_pending(self, notice: str | None = None) -> None:
        """Mark the notebook environment as pending background initialization."""
        self.venv_python = None
        self.environment_python_version = ""
        self.environment_interpreter_source = "unknown"
        self.environment_sync_state = "pending"
        self.environment_sync_error = None
        self.environment_sync_notice = notice or (
            "Notebook environment is being created in the background. "
            "Running cells is disabled until it finishes."
        )
        self.environment_last_synced_at = None
        self.environment_last_sync_duration_ms = None

    def owns_its_directory(self) -> bool:
        """Whether this session's path is still the directory it opened, store and all."""
        return (
            _directory_identity(self.path) == self._directory_identity
            and self.artifact_manager.artifact_dir.is_dir()
        )

    def touch(self) -> None:
        """Record user activity (an edit, a run, a focus) for idle accounting."""
        self.last_accessed = self.activity_clock()

    def set_variant_active(self, group: str, variant_name: str) -> None:
        """Switch the active variant for ``group``.

        Persists to ``notebook.toml`` and reloads, so the DAG, ``variant_active`` flags
        and downstream staleness recompute against the new selection.
        """
        from strata.notebook.writer import set_variant_active as _set_variant_active

        _set_variant_active(self.path, group, variant_name)
        self.reload()

    def set_variant_mode(self, group: str, mode: str) -> None:
        """Switch a variant group between ``"switch"`` and ``"sweep"`` mode.

        Persists to ``notebook.toml`` and reloads, so the DAG and downstream staleness
        recompute. ``mode`` is validated by the caller; an unknown value persists but
        runs as ``"switch"``.
        """
        from strata.notebook.writer import set_variant_mode as _set_variant_mode

        _set_variant_mode(self.path, group, mode)
        self.reload()

    def remove_cell(self, cell_id: str) -> None:
        """Delete a cell, with variant-aware cleanup.

        Removing the active variant promotes the next member in source order so
        ``active`` does not dangle; removing a group's last member also drops its
        ``[[variant_group]]`` entry.
        """
        from strata.notebook.writer import (
            remove_cell_from_notebook,
            remove_variant_group_entry,
        )
        from strata.notebook.writer import (
            set_variant_active as _set_variant_active,
        )

        cell = self.notebook_state.get_cell(cell_id)
        if cell is None:
            raise ValueError(f"Cell {cell_id} not found")

        group_id = cell.variant_group
        resolved = None
        if group_id is not None:
            resolved = next(
                (g for g in self.notebook_state.variant_groups if g.group == group_id),
                None,
            )

        # Decide the variant_group toml fixup while the group's member order is still known.
        promote_to: str | None = None
        drop_group = False
        if resolved is not None:
            remaining = [m for m in resolved.members if m.cell_id != cell_id]
            if not remaining:
                drop_group = True
            elif cell.id == resolved.active_cell_id:
                # Promote the first survivor so the toml pointer stays valid (else reload
                # emits variant_active_unknown).
                promote_to = remaining[0].name

        remove_cell_from_notebook(self.path, cell_id)

        if drop_group and group_id is not None:
            remove_variant_group_entry(self.path, group_id)
        elif promote_to is not None and group_id is not None:
            _set_variant_active(self.path, group_id, promote_to)

        self.reload()
        from strata.notebook import reads_index, table_index, writes_index

        live = [c.id for c in self.notebook_state.cells]
        table_index.record(self.path, cell_id, [], live)
        reads_index.record(self.path, cell_id, None, live)
        writes_index.record(self.path, cell_id, None, live)

    def add_variant(self, group: str, author: str | None = None) -> tuple[str, str]:
        """Add a sibling variant to ``group`` by cloning the active variant.

        The new cell goes after the group's last member, becomes active, and gets a
        ``# @variant`` line with an auto-generated name (``<active>_copy``,
        ``<active>_copy2``, ...). ``author`` is credited. Returns
        ``(new_variant_name, new_cell_id)``.

        Raises ``ValueError`` if ``group`` is not a resolved variant group.
        """
        from strata.notebook.writer import add_cell_to_notebook, write_cell

        resolved = next(
            (g for g in self.notebook_state.variant_groups if g.group == group),
            None,
        )
        if resolved is None:
            raise ValueError(f"Variant group {group!r} does not exist")

        active_cell = self.notebook_state.get_cell(resolved.active_cell_id)
        if active_cell is None:
            # Shouldn't happen, but bail cleanly.
            raise ValueError(f"Active variant cell for group {group!r} not found")

        taken = {m.name for m in resolved.members}
        new_name = _next_variant_name(resolved.active_name, taken)
        new_cell_id = uuid.uuid4().hex[:8]
        last_member_cell_id = resolved.members[-1].cell_id

        # The caller's authorship, not the cloned cell's: `created_by` records who
        # added this cell, and inheriting the origin's author would attribute one
        # principal's action to another.
        add_cell_to_notebook(
            self.path,
            new_cell_id,
            after_cell_id=last_member_cell_id,
            language=active_cell.language,
            author=author,
        )
        new_source = _rewrite_variant_annotation(active_cell.source, group, new_name)
        write_cell(self.path, new_cell_id, new_source, author=author)

        # set_variant_active reloads, so DAG / staleness / variant flags refresh in one pass.
        self.set_variant_active(group, new_name)
        return new_name, new_cell_id

    def reload(self) -> None:
        """Reload notebook state from disk.

        Secret values typed this session are never written to disk, so they are carried
        over for keys the disk still leaves blank.
        """
        from strata.notebook.secret_manager.session_integration import MANUAL_SOURCE

        previous_cells = {cell.id: cell.model_copy(deep=True) for cell in self.notebook_state.cells}
        previous_runtime_identities = {
            cell.id: self._effective_worker_runtime_identity(cell)
            for cell in self.notebook_state.cells
        }
        previous_env = self.notebook_state.env
        previous_sources = self.notebook_state.env_sources
        self.notebook_state = parse_notebook(self.path)
        disk_env = self.notebook_state.env
        # The writer drops an [env] block that holds only blanked secrets.
        block_dropped = not disk_env
        for key, value in previous_env.items():
            if not value or not _is_sensitive_env_key(key):
                continue
            if previous_sources.get(key, MANUAL_SOURCE) != MANUAL_SOURCE:
                continue  # provider-fetched; _merge_secrets restores it
            if disk_env.get(key) == "" or (block_dropped and key not in disk_env):
                disk_env[key] = value
        self._analyze_and_build_dag()
        self._run_annotation_validation(
            {cell_id: cell.annotation_diagnostics for cell_id, cell in previous_cells.items()}
        )
        self._merge_secrets()
        # Restore ``last_provenance_hash`` *before* computing staleness, or every cell
        # falls back to IDLE and none can be marked STALE.
        self._restore_execution_history(previous_cells)
        # A reload during a run (an agent's edit of another cell) leaves the run's cells
        # running: the fresh cells parse idle. A batch has two while one's outputs settle.
        executing = {
            cell.id for cell in previous_cells.values() if cell.status == CellStatus.RUNNING
        }
        self.compute_staleness(executing)
        self._restore_ready_runtime_state(previous_cells, previous_runtime_identities)
        for cell in self.notebook_state.cells:
            if cell.id in executing:
                cell.status = CellStatus.RUNNING

    def _analyze_and_build_dag(self) -> None:
        """Analyze all cells, build the DAG, and update each cell's DAG fields."""
        self.analysis = analyze_notebook(self.notebook_state)
        for cell in self.notebook_state.cells:
            ca = self.analysis.cells[cell.id]
            variant = ca.annotations.get("variant")
            cell.defines = list(ca.defines)
            cell.references = list(ca.references)
            cell.mutation_defines = list(ca.mutation_defines)
            cell.builtin_references = list(ca.builtin_references)
            cell.variant_group = variant[0] if variant is not None else None
            cell.variant_name = variant[1] if variant is not None else None
            # Active until the DAG resolution proves otherwise.
            cell.variant_active = True

        structural = self.analysis.structural_errors
        if structural:
            # Cycle or variant collision: keep the reason, since a None DAG otherwise
            # reads as a notebook with no dependencies and "is this variable defined?"
            # would answer a confident no.
            error = next((d for d in structural if d.code == "variant_collision"), structural[0])
            logger.warning("DAG build failed: %s", error.message)
            self.dag = None
            self.dag_error = error.message
            return

        self.dag_error = None
        self.dag = NotebookDag.of(self.analysis.graph)
        for cell in self.notebook_state.cells:
            cell.upstream_ids = self.dag.cell_upstream.get(cell.id, [])
            cell.downstream_ids = self.dag.cell_downstream.get(cell.id, [])
            cell.is_leaf = cell.id in self.dag.leaves
            cell.variant_active = cell.id not in self.dag.inactive_cells

        self.notebook_state.variant_groups = [
            VariantGroupState(
                group=group.group,
                active_name=group.active_name,
                active_cell_id=group.active_cell_id,
                mode=group.mode,
                members=[
                    VariantMember(
                        cell_id=cid,
                        name=name,
                        is_active=(cid == group.active_cell_id),
                    )
                    for cid, name in group.members
                ],
            )
            for group in self.dag.variant_groups
        ]

    def _restore_execution_history(self, previous_cells: dict[str, Any]) -> None:
        """Restore per-cell execution history that ``notebook.toml`` does not hold.

        After a reload, copies display outputs, artifact URIs and last-seen hashes from
        the pre-reload snapshot for cells with the same id and source. Status is left
        to ``compute_staleness()``, which may downgrade a READY cell.
        """
        for cell in self.notebook_state.cells:
            previous = previous_cells.get(cell.id)
            if previous is None or previous.source != cell.source:
                continue

            cell.artifact_uri = previous.artifact_uri
            cell.artifact_uris = dict(previous.artifact_uris)
            cell.display_outputs = [
                output.model_copy(deep=True) for output in previous.display_outputs
            ]
            cell.display_output = (
                previous.display_output.model_copy(deep=True)
                if previous.display_output is not None
                else None
            )
            cell.cache_hit = previous.cache_hit
            cell.execution_method = previous.execution_method
            cell.remote_worker = previous.remote_worker
            cell.remote_transport = previous.remote_transport
            cell.remote_build_id = previous.remote_build_id
            cell.remote_build_state = previous.remote_build_state
            cell.remote_error_code = previous.remote_error_code
            cell.last_provenance_hash = previous.last_provenance_hash
            cell.last_source_hash = previous.last_source_hash
            cell.last_env_hash = previous.last_env_hash
            cell.last_key_parts = previous.last_key_parts
            cell.unsaved_key = previous.unsaved_key
            cell.unsaved_outputs = dict(previous.unsaved_outputs)
            cell.run_diagnostics = list(previous.run_diagnostics)
            cell.widget_values = dict(previous.widget_values)

    def _restore_last_stored_outputs(self, cell: Any) -> None:
        """Point a cell at the artifacts its last successful run stored.

        For a cell no generic key finds (SQL, prompt and widget cells keyed under their
        own scheme) and one its key finds nothing for (:meth:`_keep_last_outputs`),
        nothing else repopulates ``artifact_uris`` on open: a downstream cell would
        compute a provenance hash that no longer matches its record, and the cell would
        not show what a live session that ran it does.

        A ``# @per_variant`` cell stores one artifact per variant, which its run runs in
        the order of the group's tabs, so it ends pointing at the last one stored.

        Of a cell that stores what is read, only that, as its run leaves it: a long run
        keeps more, and its readers' keys and lineage are over what the cell points at.
        """
        from strata.notebook.languages import get_language_executor

        manager = self.get_artifact_manager()
        variants: tuple[str | None, ...] = (None,)
        dag = self.dag
        fanout = dag.fanout_cells.get(cell.id) if dag is not None else None
        if dag is not None and fanout is not None:
            group = next(g for g in dag.variant_groups if g.group == fanout.group)
            variants = tuple(name for _, name in group.members)
        names = cell.defines
        if dag is not None and not get_language_executor(cell.language).has_alternate_cache_scheme:
            names = [n for n in names if n in dag.consumed_variables.get(cell.id, set())]
        for name in names:
            for variant in variants:
                artifact = manager.artifact_store.get_latest_version(
                    manager.cell_artifact_id(cell.id, name, variant=variant)
                )
                if artifact is not None:
                    uri = f"strata://artifact/{artifact.id}@v={artifact.version}"
                    cell.artifact_uris[name] = uri
                    cell.artifact_uri = uri
        cell.drop_unsaved_uris(cell.last_provenance_hash)

    def _keep_last_outputs(self, cell: Any) -> None:
        """Point a cell its current key finds nothing for at what its last run left.

        The session that ran it still points there: staleness says the result is out of
        date, not that it is gone. A hit after an edit is undone makes its version latest
        again, so the latest is what the last run left. A loop's ``artifact_uri`` is its
        carry, recorded as a variable only when a cell reads it. Nothing for a cell with
        no successful run on record, or one that points somewhere (a live session).
        """
        if cell.artifact_uris or cell.last_provenance_hash is None:
            return
        self._restore_last_stored_outputs(cell)
        loop = parse_annotations(cell.source, cell.language).loop
        if loop is None:
            return
        manager = self.get_artifact_manager()
        carry = manager.artifact_store.get_latest_version(
            manager.cell_artifact_id(cell.id, loop.carry)
        )
        if carry is not None:
            cell.artifact_uri = f"strata://artifact/{carry.id}@v={carry.version}"

    def _restore_loop_carry(self, cell: Any, provenance_hash: str) -> None:
        """Point a loop cell at its final state, as the run that stored it does.

        A loop's ``artifact_uri`` is its canonical carry even when no cell reads it, and a
        cell ordered after the loop (``# @after``) keys on that.
        """
        loop = parse_annotations(cell.source, cell.language).loop
        if loop is None:
            return
        manager = self.artifact_manager
        carry = manager.artifact_store.get_latest_version(
            manager.cell_artifact_id(cell.id, loop.carry)
        )
        if carry is not None and carry.provenance_hash == derive_subkey(
            provenance_hash, loop.carry
        ):
            cell.artifact_uri = f"strata://artifact/{carry.id}@v={carry.version}"

    def _restore_ready_runtime_state(
        self,
        previous_cells: dict[str, Any],
        previous_runtime_identities: dict[str, str | None],
    ) -> None:
        """Restore READY for cells whose whole runtime identity is unchanged.

        Runs after ``compute_staleness()``, for cells it could not classify READY (e.g.
        leaves without canonical artifacts).
        """
        for cell in self.notebook_state.cells:
            previous = previous_cells.get(cell.id)
            can_restore_ready_state = (
                previous is not None
                and previous.source == cell.source
                and previous.status == CellStatus.READY
                and cell.status == CellStatus.IDLE
                and previous.worker == cell.worker
                and previous.worker_override == cell.worker_override
                and previous.env == cell.env
                and previous.env_overrides == cell.env_overrides
                and previous.upstream_ids == cell.upstream_ids
                and previous.downstream_ids == cell.downstream_ids
                and previous.mounts == cell.mounts
                and previous.is_leaf == cell.is_leaf
                and previous_runtime_identities.get(cell.id)
                == self._effective_worker_runtime_identity(cell)
            )
            if not can_restore_ready_state:
                continue

            cell.status = CellStatus.READY
            cell.staleness = CellStaleness(status=CellStatus.READY, reasons=[])
            self.causality_map.pop(cell.id, None)

    def re_analyze_cell(self, cell_id: str) -> None:
        """Re-analyze a single cell and rebuild the DAG."""
        if not self.notebook_state.get_cell(cell_id):
            return
        # One cell changed, so downstream may be affected.
        self._analyze_and_build_dag()

    def get_artifact_manager(self) -> NotebookArtifactManager:
        return self.artifact_manager

    async def compute_staleness_async(
        self, executing: str | Collection[str] | None = None, *, hash_mounts: bool = True
    ) -> dict[str, CellStaleness]:
        """``compute_staleness`` in a worker thread.

        Staleness reads the outside world (``@fetch``, ``@dataset``, ``@table``) with
        blocking calls, and runs on every debounced source flush; on the event loop one
        unreachable host would stall every socket and route. Calls are serialized
        because the work mutates the cells it walks. On anyio's limiter, not asyncio's:
        a worker-annotated cell reads the server store's registry, and the store's pool is
        sized to that limiter.
        """
        staleness = await anyio.to_thread.run_sync(
            functools.partial(self.compute_staleness, executing, hash_mounts=False)
        )
        if hash_mounts:
            self._hash_mounts()
        return staleness

    def compute_staleness(
        self,
        executing: str | Collection[str] | None = None,
        *,
        hash_mounts: bool = True,
        check_reads: bool = True,
    ) -> dict[str, CellStaleness]:
        """Compute staleness for all cells, updating ``cell.staleness`` and causality chains.

        Reads the outside world for ``@fetch``, ``@dataset`` and ``@table`` cells, so
        async callers want :meth:`compute_staleness_async`. ``executing`` is a cell, or
        cells, running during this recompute: its status stays running and it is left out
        of the returned map. A collection is asked when the walk writes its verdicts, so a
        live one also spares a run that began during the walk. A local mount too large to
        hash here is hashed by a task (``hash_mounts``, on the event loop only), which
        recomputes when it is done.
        Without ``check_reads`` (on the loop) a ready cell keeps the changed reads it was
        last told of, and :meth:`refresh_changed_reads` checks them later.
        """
        # Outside reads (an ``@fetch`` gets 60s) happen before the lock: they mutate
        # nothing, and holding the lock across them would block the broadcast path,
        # which takes it on the event loop and would freeze every socket.
        with one_policy_read():
            prefetched = self._outside_world_fingerprints()
            # Once for every cell, and outside the lock: it reads the files of a package.
            # On the loop (no ``check_reads``), the environment identity as last found.
            packages = local_packages(self.path, check=check_reads)
            if check_reads:
                # Outside the lock, as the changed reads: the stats may be slow.
                self._observe_code_keys()
            with self._staleness_lock:
                told = self._told_changed_reads()
                staleness = self._compute_staleness_locked(
                    prefetched,
                    packages,
                    # Not ``or ()``: a live collection empty now may not be at the end.
                    {executing}
                    if isinstance(executing, str)
                    else (executing if executing is not None else ()),
                )
                if not check_reads:
                    self._hint_changed_reads(told, staleness)
            if check_reads:
                # Once the pass says which cells are ready, and outside the lock again.
                changed = self._changed_reads()
                with self._staleness_lock:
                    self._hint_changed_reads(changed, staleness)
        if check_reads:
            self._write_digest()
        if hash_mounts:
            self._hash_mounts()
        return staleness

    def refresh_changed_reads(self) -> list[str]:
        """Check the ready cells' undeclared reads again, without a staleness pass, and
        return the cells whose changed reads changed.

        Nothing watches those files, so a status asked for between passes (MCP
        ``status``, a reconnecting client) checks them itself.
        """
        changed = self._changed_reads()
        with self._staleness_lock:
            return self._hint_changed_reads(changed)

    def _told_changed_reads(self) -> dict[str, tuple[dict[str, list[int]], list[str]]]:
        return {
            cell.id: (cell.read_fingerprints, list(cell.staleness.changed_reads))
            for cell in self.notebook_state.cells
            if cell.staleness is not None and cell.staleness.changed_reads
        }

    @staticmethod
    def _moved(cell: CellState) -> list[str]:
        return [path for path, st in cell.read_fingerprints.items() if fingerprint(path) != st]

    def _changed_reads(self) -> dict[str, tuple[dict[str, list[int]], list[str]]]:
        """Per ready cell, the fingerprints checked and the paths that moved since.

        Outside the lock: the stats may be slow (a network mount).
        """
        return {
            cell.id: (cell.read_fingerprints, self._moved(cell))
            for cell in self.notebook_state.cells
            if cell.status == CellStatus.READY and cell.read_fingerprints
        }

    def _hint_changed_reads(
        self,
        changed: dict[str, tuple[dict[str, list[int]], list[str]]],
        staleness_map: dict[str, CellStaleness] | None = None,
    ) -> list[str]:
        """Say on each ready cell which files its result read have changed since, and
        return the cells that now say something else."""
        told: list[str] = []
        for cell_id, (checked, moved) in changed.items():
            cell = self.notebook_state.get_cell(cell_id)
            # A run that ended since the check has fingerprints of its own; a cell not in
            # the map is running, and an error or stale cell has more to say.
            if (
                cell is None
                or cell.read_fingerprints is not checked
                or cell.status != CellStatus.READY
                or cell.staleness is None
                or cell.staleness.status != CellStatus.READY
                or (staleness_map is not None and cell_id not in staleness_map)
            ):
                continue
            if cell.staleness.changed_reads != moved:
                told.append(cell_id)
                cell.staleness = cell.staleness.model_copy(update={"changed_reads": moved})
            if staleness_map is not None:
                staleness_map[cell_id] = cell.staleness
        return told

    def _hash_mounts(self) -> None:
        """Start one task per local mount staleness left unhashed, none for one in hand."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return  # no loop to run them: the next check on one starts them
        with self._mount_hash_lock:
            in_hand = {key for key, task in self._mount_hashing.items() if _live(task)}
            wanted = self._mounts_to_hash - in_hand
            self._mounts_to_hash.clear()
            for key in wanted:
                self._mount_hashing[key] = loop.create_task(self._hash_mount(*key))

    def _hashing(self, key: tuple[Path, Path]) -> bool:
        with self._mount_hash_lock:
            task = self._mount_hashing.get(key)
        return task is not None and _live(task)

    async def _hash_mount(self, digests_path: Path, root: Path) -> None:
        """Hash a local mount's files into its digest cache, then recompute staleness, so a
        cell whose files did not change is ready again."""
        from strata.notebook.mounts import hash_local_mount, on_loop

        loop = asyncio.get_running_loop()
        done: asyncio.Future[None] = loop.create_future()

        def finish() -> None:
            if not done.done():
                done.set_result(None)

        async def report(bytes_done: int, total: int, finished: bool) -> None:
            await self._broadcast_mount_progress(root, bytes_done, total, finished)

        def hash_files() -> None:
            try:
                hash_local_mount(root, digests_path, on_progress=on_loop(loop, report))
            except OSError as exc:
                # The recompute below shows what is there now (a folder gone is changed).
                logger.warning("Could not hash the local mount %s: %s", root, exc)
            except Exception:
                logger.exception("Hashing the local mount %s failed", root)
            finally:
                # Whatever it raised, or the task would wait, holding the mount, forever.
                try:
                    loop.call_soon_threadsafe(finish)
                except RuntimeError:
                    logger.debug("The loop closed while %s was hashed", root)

        # Not the loop's executor, which a stopping server waits for: a daemon thread.
        threading.Thread(target=hash_files, name=f"hash {root}", daemon=True).start()
        try:
            await done
        finally:
            with self._mount_hash_lock:
                self._mount_hashing.pop((digests_path, root), None)
        if self.closed:
            return
        from strata.notebook.ws import refresh_staleness

        await refresh_staleness(self)

    async def _broadcast_mount_progress(
        self, root: Path, bytes_done: int, total: int, finished: bool
    ) -> None:
        """One ``cell_mount_progress`` frame per cell mount of the folder being hashed."""
        if self.closed:
            return
        from strata.notebook.mounts import mount_progress_frame
        from strata.notebook.ws import broadcast_mount_progress

        for cell_id, mount in self._cell_mounts_of(root):
            await broadcast_mount_progress(
                self.id, mount_progress_frame(cell_id, mount, bytes_done, total, finished)
            )

    def _cell_mounts_of(self, root: Path) -> list[tuple[str, str]]:
        """Each ``(cell id, mount name)`` whose key reads the local folder *root*, as the
        cells stand now."""
        from strata.notebook.languages import get_language_executor
        from strata.notebook.mounts import parse_mount_uri

        found = []
        for cell in self.notebook_state.cells:
            if get_language_executor(cell.language).skips_execution_provenance:
                continue
            annotations = parse_annotations(cell.source, cell.language)
            merged = resolve_cell_mounts(
                [], mounts_of(self.notebook_state, cell, cell.source), annotations.mounts
            )
            for mount in merged:
                scheme, path = parse_mount_uri(mount.uri)
                if not _keyed_by_local_hash(mount, scheme):
                    continue
                if local_mount_path(path, self.path) == root:
                    found.append((cell.id, mount.name))
        return found

    def _outside_world_fingerprints(self) -> dict[str, _OutsideWorld]:
        """Fingerprint what each cell reads from outside, before the lock.

        Cells with nothing external cost nothing. A cell with external inputs is
        fingerprinted even if the walk will skip it for a stale upstream; the fetch
        cache and dataset memo throttle their own checks.
        """
        gathered: dict[str, _OutsideWorld] = {}
        if self.dag is None:
            return gathered
        from strata.notebook.languages import get_language_executor

        for cell_id in self.dag.topological_order:
            cell = self.notebook_state.get_cell(cell_id)
            if cell is None or get_language_executor(cell.language).skips_execution_provenance:
                continue
            gathered[cell_id] = self._outside_world_for(cell)
        return gathered

    def _cell_key(
        self, analysis: cg.Analysis, cell_id: str, outside: _OutsideWorld, env_hash: str
    ) -> CellKey:
        return cell_key(
            self,
            analysis,
            cell_id,
            inputs=outside.inputs,
            env_hash=env_hash,
        )

    def _outside_world_for(self, cell: Any, *, probe: bool = True) -> _OutsideWorld:
        """One cell's outside-world fingerprints; a SQL cell's database is probed only with
        *probe*, which a caller holding the staleness lock leaves off."""
        mount_fingerprints, has_rw_mount = self._collect_mount_fingerprints(cell)
        return _OutsideWorld(
            inputs=InputFingerprints(
                mounts=mount_fingerprints,
                tables=self._collect_table_fingerprints(cell),
                fetches=self._collect_fetch_fingerprints(cell),
                datasets=self._collect_dataset_fingerprints(cell),
            ),
            has_rw_mount=has_rw_mount,
            reopen_identity=self._probed_reopen_identity(cell) if probe else None,
        )

    def _probed_reopen_identity(self, cell: Any) -> str | None:
        """A SQL cell's reopen identity with its database probed, as a run would, for a
        policy that needs the probe (``sql_reopen_identity`` with ``probe``).

        Only for a cell a probe could make ready: not ready, and whose run recorded an
        identity to compare. A ready one ran in this session as it stands.
        """
        recorded = cell.last_reopen_identity
        if (
            cell.language != CellLanguage.SQL
            or cell.status not in (CellStatus.IDLE, CellStatus.STALE)
            or recorded is None
            or (cell.id, recorded) in self._probe_misses
        ):
            return None
        from strata.notebook.sql.cell_executor import sql_reopen_identity

        try:
            identity = sql_reopen_identity(cell, self, probe=True)
        except Exception:
            logger.debug("reopen identity unavailable for cell %s", cell.id, exc_info=True)
            identity = None
        if identity != recorded:
            self._probe_misses[(cell.id, recorded)] = identity
        return identity

    def probed_identity_changed(self, cell: Any) -> bool:
        """Whether a probe of *cell*'s database gave another identity than its run recorded."""
        recorded = cell.last_reopen_identity
        return recorded is not None and self._probe_misses.get((cell.id, recorded)) is not None

    def _compute_staleness_locked(
        self,
        prefetched: dict[str, _OutsideWorld],
        packages: LocalPackages,
        executing: Collection[str] = (),
    ) -> dict[str, CellStaleness]:
        staleness_map: dict[str, CellStaleness] = {}
        stale_cells: set[str] = set()  # for propagation
        to_explain: dict[str, StaleCell] = {}
        test_inputs: dict[str, str] = {}
        code_lookups: dict[str, str] = {}
        if self.dag is None:
            for cell in self.notebook_state.cells:
                staleness_map[cell.id] = CellStaleness(status=CellStatus.IDLE)
            self._apply_staleness_map(staleness_map, executing)
            self.causality_map = {}
            self._cell_test_inputs = test_inputs
            return staleness_map

        for cell_id in self.dag.topological_order:
            cell = self.notebook_state.get_cell(cell_id)
            if cell is None:
                continue

            # Languages with ``skips_execution_provenance`` (markdown) are always READY.
            from strata.notebook.languages import get_language_executor

            language_executor = get_language_executor(cell.language)
            if language_executor.skips_execution_provenance:
                staleness_map[cell_id] = CellStaleness(status=CellStatus.READY, reasons=[])
                continue

            # A stale upstream makes this cell out of date too, and it propagates. If it ran
            # before (``last_provenance_hash`` set) it shows STALE with an UPSTREAM reason;
            # if it never ran, IDLE: there is no result to invalidate.
            has_stale_upstream = any(uid in stale_cells for uid in cell.upstream_ids)

            if has_stale_upstream:
                if cell.last_provenance_hash is not None:
                    staleness_map[cell_id] = CellStaleness(
                        status=CellStatus.STALE, reasons=[StalenessReason.UPSTREAM]
                    )
                else:
                    staleness_map[cell_id] = CellStaleness(status=CellStatus.IDLE, reasons=[])
                stale_cells.add(cell_id)
                to_explain[cell_id] = StaleCell(
                    self._parts_under_stale_upstream(cell, prefetched.get(cell_id), packages),
                    tuple(uid for uid in cell.upstream_ids if uid in stale_cells),
                )
                self._keep_last_outputs(cell)
                continue

            effective_worker = self._effective_worker_name(cell)
            worker_spec = resolve_worker_spec(
                self.notebook_state,
                effective_worker,
            )
            if not worker_supports_notebook_execution(worker_spec):
                staleness_map[cell_id] = CellStaleness(status=CellStatus.IDLE, reasons=[])
                stale_cells.add(cell_id)
                self._keep_last_outputs(cell)
                continue

            assert self.analysis is not None  # set with the DAG
            # A source set and not yet analyzed is keyed as it is.
            analysis = analysis_with(cell, self.notebook_state, self.analysis)
            source_hash = analysis.cells[cell_id].definition_key
            assert source_hash is not None
            env_hash = self.cell_env_hash(cell, packages)

            # Missing only if the DAG moved meanwhile, a race this walk loses anyway (the
            # next flush recomputes), so read our own rather than skip the cell's mounts.
            outside = prefetched.get(cell_id)
            if outside is None:
                outside = self._outside_world_for(cell, probe=False)
            # Same per-variable artifact selection as execution.
            try:
                key = self._cell_key(analysis, cell_id, outside, env_hash)
            except InputNotFingerprinted:
                # Prefetched before an edit added the input.
                outside = self._outside_world_for(cell, probe=False)
                key = self._cell_key(analysis, cell_id, outside, env_hash)

            inputs = cell_provenance_inputs(key.upstream, outside.inputs) + key.afters
            test_inputs[cell_id] = cell_test_input_fingerprint(inputs, env_hash)

            if outside.has_rw_mount:
                staleness_map[cell_id] = CellStaleness(status=CellStatus.IDLE, reasons=[])
                stale_cells.add(cell_id)
                self._keep_last_outputs(cell)
                continue

            # A scratchpad cell's result is under its key over what its runs read, as last
            # observed (before the lock).
            if self.keys_on_reads(cell, worker_spec):
                code = self.resolve_code_key(cell_id, key.provenance_hash, observe=False)
                code_lookups[cell_id] = key.provenance_hash
            else:
                code = Resolved(key.provenance_hash)
            provenance_hash = code.key

            # Per-variable hashes: sha256(f"{provenance_hash}:{var_name}").
            cached_outputs = self._resolve_cached_outputs(cell_id, provenance_hash)
            cached_display_outputs = self.resolve_cached_display_outputs(
                cell_id,
                provenance_hash,
                cell.display_outputs,
            )

            if cached_outputs is None:
                # Resolving a display artifact for a cell keyed under its own scheme only says
                # the generic triplet is unchanged; the connection and cache policy aren't in
                # that hash, so the branch below settles readiness. Restore what it showed
                # either way.
                keyed_elsewhere = (
                    language_executor.has_alternate_cache_scheme
                    or parse_annotations(cell.source, cell.language).per_variant
                )
                # A display alone says nothing of the cell's variables and console, and after
                # edit, run, undo it is older than both. Restored only as part of the last run.
                # Nor beside a failure, which cleared it: under this key it may be the answer
                # of another model, or a table from before.
                if (
                    cached_display_outputs
                    and (keyed_elsewhere or cell.last_provenance_hash == provenance_hash)
                    and not self._failure_still_stands(cell)
                ):
                    cell.display_outputs = cached_display_outputs
                    cell.display_output = cached_display_outputs[-1]
                # Alternate-scheme cells (PROMPT, SQL, ``# @per_variant`` fan-out) store under
                # hashes the generic lookup can't match; the generic hash is recorded via
                # ``record_successful_execution_provenance`` so a match preserves status.
                # They are preserved from IDLE too, since a cold open starts every cell IDLE.
                # A leaf still needs READY: its structural comparison on reload (mounts,
                # worker, env) catches what its hash does not.
                allowed_status = (
                    (CellStatus.READY, CellStatus.STALE, CellStatus.IDLE)
                    if keyed_elsewhere
                    else (CellStatus.READY,)
                )
                # The generic hash isn't all these cells cache on (a SQL cell's connection and
                # cache policy, a prompt's model), so the cell's own identity must match what it
                # recorded; None means it can't be settled without a probe, which was made
                # before the lock for a local database. Only needed when the cell is not
                # READY; a READY cell ran in this session as it stands.
                identity_required = keyed_elsewhere and cell.status != CellStatus.READY
                identity = self.reopen_identity(cell) if identity_required else None
                if identity_required and identity is None:
                    identity = outside.reopen_identity
                identity_holds = not identity_required or (
                    identity is not None and identity == (cell.last_reopen_identity or "")
                )
                can_preserve_uncached_ready = (
                    (cell.is_leaf or keyed_elsewhere)
                    and cell.status in allowed_status
                    and cell.last_provenance_hash == provenance_hash
                    and identity_holds
                )
                if can_preserve_uncached_ready:
                    staleness_map[cell_id] = CellStaleness(status=CellStatus.READY, reasons=[])
                    # Outputs live under a per-language scheme, so artifact uris are still empty
                    # here, and downstream cells read them to build their provenance.
                    self._restore_last_stored_outputs(cell)
                elif code.changed is not None and cell.last_provenance_hash is not None:
                    # A file its last run read is not as that run read it.
                    staleness_map[cell_id] = CellStaleness(
                        status=CellStatus.STALE,
                        reasons=[StalenessReason.CODE],
                        changed_code=code.changed,
                    )
                    stale_cells.add(cell_id)
                elif self._upstream_moved_under(cell, source_hash, env_hash):
                    # Upstream artifacts were replaced by newer versions with this cell's source
                    # and env unchanged: stale, not idle (which would read as "never ran").
                    staleness_map[cell_id] = CellStaleness(
                        status=CellStatus.STALE, reasons=[StalenessReason.UPSTREAM]
                    )
                    stale_cells.add(cell_id)
                elif _same_key_scheme(cell) and cell.last_source_hash not in (None, source_hash):
                    # Edited since it ran: its result is still shown, and no longer matches.
                    staleness_map[cell_id] = CellStaleness(
                        status=CellStatus.STALE, reasons=[StalenessReason.SELF]
                    )
                    stale_cells.add(cell_id)
                else:
                    # No cached artifact: idle unless it provably matches the last
                    # successful uncached run, or its record says what moved (below).
                    staleness_map[cell_id] = CellStaleness(status=CellStatus.IDLE, reasons=[])
                    stale_cells.add(cell_id)
                if cell_id in stale_cells:
                    to_explain[cell_id] = StaleCell(key.parts)
                    self._keep_last_outputs(cell)
            else:
                staleness_map[cell_id] = CellStaleness(status=CellStatus.READY, reasons=[])
                for var_name, (artifact_id, version) in cached_outputs.items():
                    uri = f"strata://artifact/{artifact_id}@v={version}"
                    cell.artifact_uris[var_name] = uri
                    cell.artifact_uri = uri  # backward compat
                self._restore_loop_carry(cell, provenance_hash)
                if parse_annotations(cell.source, cell.language).each is not None:
                    # Its items' own, which its manifest names; a pass per edit does not
                    # read hundreds again.
                    if cell.display_outputs and cell.last_provenance_hash == provenance_hash:
                        continue
                    # None when no cell reads it: a console alone says it is ready.
                    held = next(iter(cached_outputs.values()), None)
                    manifest = held and self.artifact_manager.artifact_store.get_artifact(*held)
                    cached_display_outputs = self.each_displays(manifest) if manifest else []
                cell.display_outputs = cached_display_outputs or []
                cell.display_output = cached_display_outputs[-1] if cached_display_outputs else None

        # Only this pass's cells are observed again, and their keys' observations kept.
        self._code_lookups = code_lookups
        kept = set(code_lookups.values())
        # In place: a rebuilt dict would bring back an observation a run's thread dropped.
        with self._code_seen_lock:
            for lookup in [k for k in self._code_seen if k not in kept]:
                del self._code_seen[lookup]
        self.causality_map = explain_staleness(self, to_explain)
        # Stale once its last run's record says what moved. Without that the result is not
        # known to be wrong (a run of ``# @nocache``, an input that cannot be read), so idle.
        for cell_id, chain in self.causality_map.items():
            reasons = stale_reasons(chain)
            if reasons and staleness_map[cell_id].status == CellStatus.IDLE:
                staleness_map[cell_id] = CellStaleness(status=CellStatus.STALE, reasons=reasons)

        self._apply_staleness_map(staleness_map, executing)
        self._cell_test_inputs = test_inputs

        return staleness_map

    def _parts_under_stale_upstream(
        self, cell: CellState, outside: _OutsideWorld | None, packages: LocalPackages
    ) -> dict[str, Any] | None:
        """The key parts that do not rest on upstream outputs, which are about to change."""
        # A never-run cell has nothing to explain.
        if cell.last_provenance_hash is None or self.analysis is None:
            return None
        analysis = analysis_with(cell, self.notebook_state, self.analysis)
        parts: dict[str, Any] = {
            "definition_key": analysis.cells[cell.id].definition_key,
            "env_hash": self.cell_env_hash(cell, packages),
        }
        # Missing only if the DAG moved meanwhile, and the next flush recomputes.
        if outside is not None:
            parts["inputs"] = sorted(
                input_parts(outside.inputs.by_kind())
                + after_parts(after_fingerprints(self, analysis, cell.id))
            )
        return parts

    def _upstream_moved_under(self, cell: CellState, source_hash: str, env_hash: str) -> bool:
        """Whether *cell*'s last result is out of date only because an upstream got a newer version.

        Covers two cases the walk would otherwise mark idle ("never ran"): the
        consumer of a changed ``# @nocache`` producer, and the direct downstream of an
        upstream that was edited and re-run. Decided only from the last result's
        record: same upstream artifacts at newer versions, and unchanged source and env
        hashes. The last result is the variable artifact, or for a leaf its first
        display output, else its console record.
        """
        store = self.artifact_manager.artifact_store
        uri = cell.artifact_uri or next(
            (output.artifact_uri for output in cell.display_outputs if output.artifact_uri),
            None,
        )
        if uri:
            try:
                artifact_id, version = self.parse_artifact_uri(uri)
            except (IndexError, ValueError):
                return False
            artifact = store.get_artifact(artifact_id, version)
        elif cell.is_leaf:
            # A fan-out leaf keeps one per instance; each says what its run read.
            records = store.list_latest_by_id_prefix(
                f"nb_{self.notebook_state.id}_cell_{cell.id}_var___console__"
            )
            artifact = records[0] if records else None
        else:
            return False
        if artifact is None or not artifact.transform_spec or not artifact.input_versions:
            return False

        params = artifact.params
        if params.get("source_hash") != source_hash or params.get("env_hash") != env_hash:
            return False

        def _versions(refs: Iterable[str]) -> dict[str, int]:
            out: dict[str, int] = {}
            for ref in refs:
                if not ref.startswith("strata://artifact/"):
                    continue  # a fetch or a dataset, not an upstream cell
                try:
                    ref_id, ref_version = self.parse_artifact_uri(ref)
                except (IndexError, ValueError):
                    continue
                out[ref_id] = ref_version
            return out

        recorded = _versions(json.loads(artifact.input_versions))
        current = _versions(self.collect_input_refs(cell.id))
        return (
            bool(recorded)
            and recorded.keys() == current.keys()
            and any(current[ref_id] != recorded[ref_id] for ref_id in recorded)
        )

    def _apply_staleness_map(
        self, staleness_map: dict[str, CellStaleness], executing: Collection[str] = ()
    ) -> None:
        """Write computed staleness back onto in-memory cell state."""
        failing = {c.id for c in self.notebook_state.cells if self._failure_still_stands(c)}
        for cell in self.notebook_state.cells:
            if cell.id in executing:
                # Still running: a verdict now would tell every client it had stopped.
                # Removed from the broadcast map too.
                staleness_map.pop(cell.id, None)
                continue
            staleness = staleness_map.get(cell.id)
            if staleness is None:
                continue
            marked = cell.staleness
            cell.staleness = staleness
            if self._failure_still_stands(cell):
                # A failed cell stored no artifact, so the walk may call it idle, stale or even
                # ready. Until it is edited or succeeds again (a cache hit counts), the
                # failure is the truth about it.
                cell.status = CellStatus.ERROR
                cell.cache_hit = False
                # The WebSocket broadcasts from the map, so set it there too, or clients see
                # `idle` for a failed cell.
                cell.staleness = CellStaleness(status=CellStatus.ERROR, reasons=staleness.reasons)
                staleness_map[cell.id] = cell.staleness
                continue
            if (
                staleness.status == CellStatus.IDLE
                and cell.status == CellStatus.STALE
                and marked is not None
                and marked.reasons == [StalenessReason.UPSTREAM]
                and self.dag is not None
                and (self.dag.upstream_reachable(cell.id) - {cell.id}) & failing
            ):
                # A run skipped it because what it reads failed (Run All, a cascade). The
                # walk calls a cell that never ran idle; the mark stands while the failure
                # does, or what it shows would depend on what ran after.
                staleness = marked
                cell.staleness = staleness
                staleness_map[cell.id] = staleness
            if staleness.status == CellStatus.READY and cell.status == CellStatus.STALE:
                # Nothing ran: what it showed is current again, as a cache hit would make it.
                cell.cache_hit = True
            cell.status = staleness.status
            if staleness.status != CellStatus.READY:
                cell.cache_hit = False

    @staticmethod
    def _failure_still_stands(cell: CellState) -> bool:
        """Whether ``cell``'s recorded error is still about the source it has."""
        return cell.current_error() is not None

    def mark_executed_ready(self, cell_id: str) -> None:
        """Mark a just-executed cell READY.

        Some cells (especially leaves) are not cacheable via the canonical artifact
        path, but should still show as run until the next staleness recompute.
        """
        cell = self.notebook_state.get_cell(cell_id)
        if cell is None:
            return

        # A cache hit is the result that read the changed files: it keeps saying so. A
        # fresh run's new fingerprints dropped the old word in the pass before this.
        told = cell.staleness.changed_reads if cell.staleness is not None else []
        cell.staleness = CellStaleness(
            status=CellStatus.READY, reasons=[], changed_reads=list(told)
        )
        cell.status = CellStatus.READY
        self.causality_map.pop(cell_id, None)
        self._write_digest()

    def _write_digest(self) -> None:
        """A scratchpad's digest, for the agent hook, after a pass or a run ends: the pass
        during a run sees the cell running. Small files (each cell's source), so on the loop
        too."""
        if self.notebook_state.scratchpad:
            from strata.notebook import scratch_digest

            scratch_digest.write(self)

    def mark_cell_running(self, cell_id: str) -> None:
        """Mark a cell as currently executing.

        The single setter every execution path uses; writing ``cell.status`` directly
        races with other paths.
        """
        cell = self.notebook_state.get_cell(cell_id)
        if cell is not None:
            cell.status = CellStatus.RUNNING
        self._running_marks[cell_id] = self._running_marks.get(cell_id, 0) + 1
        self._running_since[cell_id] = _time.monotonic()
        self._fanout_progress.pop(cell_id, None)

    def record_variant_progress(self, cell_id: str, payload: dict[str, Any]) -> None:
        """Keep a fan-out's progress for a page opened mid-run: what failed, and the latest.

        Not every instance: an ``@each`` cell may have thousands.
        """
        failed = [e for e in self._fanout_progress.get(cell_id, []) if not e["success"]]
        self._fanout_progress[cell_id] = [*failed, payload]

    def running_marks(self) -> dict[str, int]:
        """How many times each cell has been marked running, as of now."""
        return dict(self._running_marks)

    def mark_cell_error(self, cell_id: str) -> list[str]:
        """Mark a cell as errored and flip its READY downstream cells to STALE.

        Otherwise a downstream cell would keep showing green on a cached result built
        from the broken upstream's last success. Returns the flipped cell ids for the
        caller to broadcast.
        """
        cell = self.notebook_state.get_cell(cell_id)
        if cell is None:
            return []
        cell.status = CellStatus.ERROR
        if self.dag is None:
            self._write_digest()
            return []
        affected: list[str] = []
        seen: set[str] = set()
        queue = list(self.dag.cell_downstream.get(cell_id, []))
        while queue:
            nid = queue.pop()
            if nid in seen:
                continue
            seen.add(nid)
            downstream_cell = self.notebook_state.get_cell(nid)
            if downstream_cell is not None and downstream_cell.status == CellStatus.READY:
                downstream_cell.status = CellStatus.STALE
                affected.append(nid)
            queue.extend(self.dag.cell_downstream.get(nid, []))
        # With its downstream stale: the digest outlives the daemon.
        self._write_digest()
        return affected

    def _set_run_diagnostics(self, cell: Any, result: Any) -> None:
        if not result.success and not result.read_audit and not result.mutation_warnings:
            # A failure that found nothing (perhaps never ran) says nothing of the result
            # the cell still holds, which its diagnostics describe.
            return
        # Names the fix must not reuse: a second mount of one name, or a mount over a
        # variable, would not read what it says.
        taken = (
            {mount.name for mount in cell.mounts}
            | {mount.name for mount in parse_annotations(cell.source, cell.language).mounts}
            | set(cell.defines)
            | set(cell.references)
        )
        # The copies of two outputs sharing an object matter only to a cell reading both,
        # so that cell is warned, not this one: ``fig, ax`` of a cell that only draws, or
        # a scratchpad's ``r`` from ``recs``, is no reason (#1871).
        # Once each: a fan-out's instances or a loop's iterations each find the pair.
        pairs = [
            list(pair)
            for pair in dict.fromkeys(
                (w["var_name"], w["shared_with"], w.get("shared_type", "object"))
                for w in result.mutation_warnings
                if "shared_with" in w
            )
        ]
        if pairs:
            # Moved onto the result, which may be applied again (a cascade's step,
            # then its frame); nor does the cell's console say it.
            result.shared_outputs = pairs
            result.mutation_warnings = [
                w for w in result.mutation_warnings if "shared_with" not in w
            ]
        # What its stored values share; a failed run left the last good ones.
        shared = result.shared_outputs if result.success else cell.shared_outputs
        shared_reads = self._shared_reads(cell, batch=result.batch)
        diagnostics = run_diagnostics(
            result.read_audit,
            result.mutation_warnings,
            notebook_dir=self.path,
            taken=taken,
            shared_reads=shared_reads,
            not_kept={
                name: output["not_kept"]
                for name, output in result.outputs.items()
                if isinstance(output, dict) and "not_kept" in output
            },
        )
        by_code = {f["code"]: f.get("fingerprints", {}) for f in result.read_audit}
        fingerprints = dict(
            itertools.islice(
                (
                    (path, st)
                    for code in _CHECKED_FIRST
                    for path, st in by_code.get(code, {}).items()
                ),
                CHECKED_READS,
            )
        )
        if (
            diagnostics == cell.run_diagnostics
            and fingerprints == cell.read_fingerprints
            and shared == cell.shared_outputs
        ):
            return
        cell.run_diagnostics = diagnostics
        cell.read_fingerprints = fingerprints
        cell.shared_outputs = shared
        # Runtime state, not notebook.toml; written only when they change.
        persist_cell_run_diagnostics(
            self.path,
            cell.id,
            [d.model_dump(mode="json") for d in diagnostics],
            fingerprints,
            shared,
        )

    def _shared_reads(self, cell: Any, *, batch: str | None) -> list[MutationWarning]:
        """A warning per pair of values *cell* reads from one cell that shared an object
        there: loaded here, they are separate copies."""
        if self.dag is None:
            return []
        warnings: list[MutationWarning] = []
        for producer_id in self.dag.cell_upstream.get(cell.id, []):
            producer = self.notebook_state.get_cell(producer_id)
            if producer is None:
                continue
            if batch is not None and producer.batch == batch:
                continue  # ran in the reader's harness, which handed on the values, shared
            read = self.dag.wired_variables(cell.id, producer_id)
            for first, second, kind in producer.shared_outputs:
                if first in read and second in read:
                    warnings.append(shared_read_warning(first, second, kind, producer_id))
        return warnings

    def _hint_unnamed_sql_result(self, cell: Any, result: Any) -> None:
        """A ``NameError`` for a name the SQL cell above likely meant says so (#1709)."""
        found = _NAME_ERROR.search(result.error or "")
        if found is None or cell.language != CellLanguage.PYTHON:
            return
        from strata.notebook.graph import analysis_with

        name = found.group(1)
        analysis = analysis_with(cell, self.notebook_state, self.analysis)
        sql_id = unnamed_sql_results(cell, self.notebook_state, analysis).get(name)
        if sql_id is None:
            return
        hint = sql_result_hint(name, sql_id)
        if hint in result.error:  # applied again, as the WebSocket path does
            return
        result.error = f"{result.error}\n{hint}"
        if getattr(result, "traceback", None):
            result.traceback = f"{result.traceback.rstrip()}\n{hint}"

    def _hint_client_import(self, cell: Any, result: Any) -> None:
        """``import strata`` in a cell: the client is there without it, and no package."""
        hint = "`strata` is in every Python cell already. Remove the import."
        if (
            cell.language != CellLanguage.PYTHON
            or "No module named 'strata'" not in (result.error or "")
            or hint in result.error
        ):
            return
        result.error = f"{result.error}\n{hint}"
        if getattr(result, "traceback", None):
            result.traceback = f"{result.traceback.rstrip()}\n{hint}"

    def _hint_hidden_read(self, cell: Any, result: Any) -> None:
        """A name the cell reads where the analysis cannot see names ``@reads`` (#1706)."""
        found = _UNDEFINED_NAME.search(result.error or "")
        if found is None or cell.language != CellLanguage.PYTHON:
            return
        from strata.notebook.graph import analysis_with

        name = found.group(1) or found.group(2)
        analysis = analysis_with(cell, self.notebook_state, self.analysis)
        source_id = hidden_read_source(cell, self.notebook_state, analysis, name)
        if source_id is None:
            return
        hint = hidden_read_hint(name, source_id)
        if hint in result.error:  # applied again, as the WebSocket path does
            return
        result.error = f"{result.error}\n{hint}"
        if getattr(result, "traceback", None):
            result.traceback = f"{result.traceback.rstrip()}\n{hint}"

    def apply_execution_result_metadata(
        self, cell_id: str, result: Any, *, instance: bool = False
    ) -> None:
        """Persist transient execution metadata onto the session cell state.

        An *instance* is one of a fan-out's: the cell's diagnostics wait for all of them.
        """
        cell = self.notebook_state.get_cell(cell_id)
        if cell is None:
            return

        cell.execution_method = result.execution_method
        cell.batch = result.batch
        # Keep the error against its source, so an agent returning to a failed cell
        # doesn't have to re-run it (side effects and all) to see what went wrong.
        had_error = cell.error is not None
        if result.success:
            cell.error = None
            cell.error_full = None
            cell.error_source_hash = None
        else:
            self._hint_unnamed_sql_result(cell, result)
            self._hint_client_import(cell, result)
            self._hint_hidden_read(cell, result)
            # A Python traceback is the fuller form of the error message.
            detail = getattr(result, "traceback", None)
            cell.error = (detail or result.error or "").strip()
            cell.error_full = (getattr(result, "traceback_full", None) or "").strip() or None
            cell.error_source_hash = compute_source_hash(cell.source)
        if cell.error is not None or had_error:
            # Runtime state, not notebook.toml. Written only when an error appears or
            # clears, so a green run doesn't rewrite the file.
            from strata.notebook.runtime_state import persist_cell_error

            persist_cell_error(
                self.path,
                cell_id,
                error=cell.error,
                error_full=cell.error_full,
                source_hash=cell.error_source_hash,
            )
        # Write on a real execution or a hit that says what to show, empty included. Any
        # other hit must not write: ``update_cell_console_output`` would unlink the
        # original run's output. A failed run is a real execution.
        if not result.cache_hit or result.replaces_console:
            cell.console_stdout = result.stdout or ""
            cell.console_stderr = result.stderr or ""
            # Runtime writers never touch notebook.toml.
            from strata.notebook.writer import update_cell_console_output

            update_cell_console_output(self.path, cell_id, result.stdout or "", result.stderr or "")
            # Under the same rule as the console: a hit with no record of its own says
            # nothing of what its run read.
            if not instance:
                self._set_run_diagnostics(cell, result)
        result.run_diagnostics = [d.model_dump(mode="json") for d in cell.run_diagnostics]
        # A good run wrote its own. A hit replaces what a failure or a later edit left there,
        # and a failure in Run All what the last good run did.
        if not instance and (result.cache_hit or not result.success):
            self.persist_display_outputs(
                cell_id, result.display_outputs if result.success else None
            )
        if result.success and result.display_outputs:
            cell.display_outputs = [CellOutput(**output) for output in result.display_outputs]
            cell.display_output = cell.display_outputs[-1]
        elif result.success:
            cell.display_outputs = []
            cell.display_output = None
        elif not result.success:
            cell.display_outputs = []
            cell.display_output = None

        shown = (cell.remote_worker, cell.remote_transport)
        if (
            result.remote_worker
            or result.remote_transport
            or result.remote_build_id
            or result.remote_build_state
            or result.remote_error_code
        ):
            cell.remote_worker = result.remote_worker
            cell.remote_transport = result.remote_transport
            if result.execution_method == "cached":
                if result.remote_build_id is not None:
                    cell.remote_build_id = result.remote_build_id
                if result.remote_build_state is not None:
                    cell.remote_build_state = result.remote_build_state
                if result.remote_error_code is not None:
                    cell.remote_error_code = result.remote_error_code
            else:
                cell.remote_build_id = result.remote_build_id
                cell.remote_build_state = result.remote_build_state
                cell.remote_error_code = result.remote_error_code
        elif result.execution_method != "cached":
            cell.remote_worker = None
            cell.remote_transport = None
            cell.remote_build_id = None
            cell.remote_build_state = None
            cell.remote_error_code = None
        if (cell.remote_worker, cell.remote_transport) != shown:
            # The cell's header names them, so a reopen shows them too.
            from strata.notebook.runtime_state import persist_cell_remote

            persist_cell_remote(self.path, cell_id, cell.remote_worker, cell.remote_transport)

    def record_successful_execution_provenance(
        self,
        cell_id: str,
        provenance_hash: str,
        source_hash: str,
        env_hash: str,
        *,
        table_reads: list[dict[str, Any]],
        reads: dict[str, Any] | None,
        key_parts: dict[str, Any] | None,
        writes: dict[str, Any] | None = None,
        reopen_identity: str | None = None,
    ) -> None:
        """Persist the last successful execution provenance for uncached cells.

        Also writes ``.strata/runtime.json`` so ``compute_staleness`` classifies the
        cell correctly after a reopen, records *table_reads* in the table index,
        *reads*, what the run moved, in the reads index, and *writes*, what it wrote
        through its read-write mounts, in the writes index. A run that wrote nothing
        (a cache hit, a batched cell) passes no *writes* and drops the cell's entry.
        *reopen_identity* is one the run settled itself (a SQL cell's probed database);
        without it the identity is computed here.
        """
        from strata.notebook import reads_index, table_index, writes_index
        from strata.notebook.runtime_state import persist_cell_provenance

        cell = self.notebook_state.get_cell(cell_id)
        if cell is None:
            return
        cell.last_provenance_hash = provenance_hash
        cell.last_source_hash = source_hash
        cell.last_env_hash = env_hash
        cell.last_key_parts = key_parts
        # So a reopen compares like with like, not on a hash that never covered the
        # connection read or the model asked.
        cell.last_reopen_identity = reopen_identity or self.reopen_identity(cell)
        persist_cell_provenance(
            self.path,
            cell_id,
            last_provenance_hash=provenance_hash,
            last_source_hash=source_hash,
            last_env_hash=env_hash,
            last_reopen_identity=cell.last_reopen_identity,
            last_key_parts=key_parts,
        )
        live = [c.id for c in self.notebook_state.cells]
        table_index.record(self.path, cell_id, table_reads, live)
        reads_index.record(self.path, cell_id, reads, live)
        writes_index.record(self.path, cell_id, writes, live)

    def record_cell_inputs(self, cell_id: str, machine: str, weights: list[InputWeight]) -> bool:
        """Keep what *cell_id*'s inputs weigh, for its badge after a reopen; True if changed."""
        from strata.notebook.runtime_state import persist_cell_inputs

        cell = self.notebook_state.get_cell(cell_id)
        on = machine if weights else None
        if cell is None or (cell.inputs == weights and cell.inputs_machine == on):
            return False
        cell.inputs, cell.inputs_machine = list(weights), on
        persist_cell_inputs(
            self.path,
            cell_id,
            {"machine": on, "inputs": [w.model_dump() for w in weights]} if weights else None,
        )
        return True

    def reads_approved(self, cell_id: str, machine: str, fingerprint: str) -> bool:
        """Whether a yes was given to *cell_id* reading these inputs on *machine*."""
        from strata.notebook.runtime_state import load_runtime_state

        entry = load_runtime_state(self.path).cells.get(cell_id)
        return entry is not None and entry.read_approvals.get(machine) == fingerprint

    def approve_reads(self, cell_id: str, machine: str, fingerprint: str) -> None:
        """Remember a yes to *cell_id* reading these inputs on *machine*."""
        from strata.notebook.runtime_state import persist_read_approval

        persist_read_approval(self.path, cell_id, machine, fingerprint)

    def reopen_identity(self, cell: CellState) -> str | None:
        """What this cell's cache scheme rests on beyond the generic triplet.

        ``None`` when the language cannot settle it without going out to the world, or
        when asking raised: a reopen must not act on an identity nobody can reproduce.
        """
        from strata.notebook.languages import get_language_executor

        try:
            language_executor = get_language_executor(cell.language)
            return language_executor.reopen_identity(cell, self)
        except Exception:
            logger.debug("reopen identity unavailable for cell %s", cell.id, exc_info=True)
            return None

    def serialize_cell(self, cell: CellState) -> dict[str, Any]:
        """Serialize a cell with session-coupled overlays.

        Adds hydrated display outputs, causality chains and DAG shadow warnings to
        ``CellState.serialize()``, and masks secret env values.
        """
        from strata.notebook.secret_manager.session_integration import mask_env

        data = cell.serialize()
        sources = self.notebook_state.env_sources
        data["env"] = mask_env(cell.env, sources)
        data["env_overrides"] = mask_env(cell.env_overrides, sources)
        if cell.display_outputs:
            data["display_outputs"] = [
                self._hydrate_display_output(output) for output in cell.display_outputs
            ]
        if cell.display_output is not None:
            data["display_output"] = self._hydrate_display_output(cell.display_output)
        causality = self.causality_map.get(cell.id)
        if causality is not None:
            data["causality"] = asdict(causality, dict_factory=skip_none)
        if self.dag and cell.id in self.dag.shadow_warnings:
            data["shadow_warnings"] = self.dag.shadow_warnings[cell.id]
        history = self.execution_history.get(cell.id, [])
        got = how_last_got([asdict(s) for s in history])
        if got is not None:
            data["last_got"] = {"cache_hit": got[0], "ms": got[1]}
            # ``ms`` is what a hit saved; this is what the run took or the hit loaded in.
            data["last_duration_ms"] = int(history[-1].duration_ms or 0)
        if cell.status == CellStatus.RUNNING and cell.id in self._running_since:
            # How long, not since when: a viewer's clock may differ.
            data["running_ms"] = int((_time.monotonic() - self._running_since[cell.id]) * 1000)
        if cell.status == CellStatus.RUNNING and cell.id in self._fanout_progress:
            data["variant_progress"] = self._fanout_progress[cell.id]
        # A viewer joining mid-run gets what the running cell has printed so far;
        # clients cleared the last run's console when this run started.
        live = console_relay.live_console(self.id, cell.id)
        for stream in ("stdout", "stderr"):
            if stream in live:
                data[f"console_{stream}"] = live[stream]
            elif cell.status == CellStatus.RUNNING:
                data[f"console_{stream}"] = ""
        if cell.test_result is not None and data.get("test_result") is not None:
            result = cell.test_result
            ran_against = (
                result.cell_source_hash,
                result.test_source_hash,
                result.input_fingerprint,
            )
            data["test_result"]["stale"] = ran_against != self.cell_test_fingerprint(
                cell.id, cell.source, cell.test_source
            )
        return data

    def cell_test_fingerprint(
        self, cell_id: str, source: str, test_source: str
    ) -> tuple[str, str, str | None]:
        """``(cell source, test source, inputs)`` hashes a cell-test result is keyed by.

        The inputs are what the last staleness pass (or test run) fingerprinted: upstreams,
        mounts, tables, fetches, datasets and the environment. ``None`` when that pass did
        not reach the cell (a stale upstream), so the result reads stale.
        """
        return (
            compute_source_hash(source),
            hashlib.sha256(test_source.encode("utf-8")).hexdigest(),
            self._cell_test_inputs.get(cell_id),
        )

    def record_cell_test_inputs(self, cell_id: str, inputs: list[str], env_hash: str) -> str:
        """Fingerprint the inputs a test run just read, as the staleness pass would."""
        fingerprint = cell_test_input_fingerprint(inputs, env_hash)
        self._cell_test_inputs[cell_id] = fingerprint
        return fingerprint

    def persist_display_outputs(
        self, cell_id: str, display_outputs: list[dict[str, Any]] | None
    ) -> None:
        """Persist display metadata to ``.strata/runtime.json`` for restoration on reopen."""
        update_cell_display_outputs(self.path, cell_id, display_outputs)

    def resolve_cached_display_outputs(
        self,
        cell_id: str,
        provenance_hash: str,
        current_outputs: list[CellOutput],
        variant: str | None = None,
    ) -> list[CellOutput]:
        """Return the display outputs cached for ``provenance_hash``, if all are.

        Each display artifact records its own description and its run's display count,
        so the set comes back exactly as that run left it, not with the cell's current
        previews. Artifacts written before that are bounded and described by
        ``current_outputs``.
        """
        store = self.artifact_manager.artifact_store

        def _matching(index: int) -> ArtifactVersion | None:
            artifact_id = self.artifact_manager.cell_artifact_id(
                cell_id, f"__display__{index}", variant=variant
            )
            expected = hashlib.sha256(f"{provenance_hash}:__display__{index}".encode()).hexdigest()
            if variant is not None:
                # As a variant's console: nothing reads it as latest, so any version serves.
                return store.find_version_by_provenance(artifact_id, expected)
            artifact = store.get_latest_version(artifact_id)
            if artifact is None or artifact.provenance_hash != expected:
                return None
            return artifact

        first = _matching(0)
        if first is None:
            return []

        described = stored_display(first)
        pairs: list[tuple[ArtifactVersion, CellOutput]] = []
        if described is not None:
            for index in range(described[1]):
                artifact = first if index == 0 else _matching(index)
                stored = stored_display(artifact) if artifact is not None else None
                if artifact is None or stored is None:
                    return []
                pairs.append((artifact, CellOutput(**stored[0])))
        else:
            if not current_outputs:
                return []
            for index, current_output in enumerate(current_outputs):
                artifact = first if index == 0 else _matching(index)
                if artifact is None:
                    return []
                pairs.append((artifact, current_output.model_copy(deep=True)))

        return self._resolved_displays(pairs)

    def each_displays(self, manifest: ArtifactVersion) -> list[CellOutput]:
        """What the items an ``@each`` *manifest* names displayed, each naming its item, as
        its own run described it; one that does not is left out."""
        manager = self.artifact_manager
        shown: list[CellOutput] = []
        for key, artifact_id, version in each.manifest_displays(
            manager.load_artifact_data(manifest.id, manifest.version)
        ):
            artifact = manager.artifact_store.get_artifact(artifact_id, version)
            described = stored_display(artifact) if artifact is not None else None
            if artifact is None or described is None:
                continue
            for output in self._resolved_displays([(artifact, CellOutput(**described[0]))]):
                shown.append(output.model_copy(update={"item": key}))
        return shown

    def _resolved_displays(
        self, pairs: list[tuple[ArtifactVersion, CellOutput]]
    ) -> list[CellOutput]:
        resolved: list[CellOutput] = []
        for artifact, output in pairs:
            output.artifact_uri = f"strata://artifact/{artifact.id}@v={artifact.version}"
            output.computed_at = artifact.created_at
            hydrated = self._hydrate_display_output(output)
            resolved.append(CellOutput(**hydrated) if hydrated is not None else output)
        return resolved

    @functools.cached_property
    def code_index(self) -> CodeIndex:
        """A scratchpad's runs by what they read (``code_keys``)."""
        return CodeIndex(self.path)

    def keys_on_reads(self, cell: CellState, worker: WorkerSpec | None) -> bool:
        """Whether *cell*'s result is keyed on the files its runs read (``code_keys``): a
        scratchpad's plain Python cell run on this machine. Any other keeps the notebook's
        key: a worker elsewhere reads files this machine cannot observe, and a loop or a
        fan-out keys its own outputs."""
        if not self.notebook_state.scratchpad or cell.language != CellLanguage.PYTHON:
            return False
        here = worker is not None and (
            worker.backend == WorkerBackendType.LOCAL or is_embedded_executor_worker(worker)
        )
        if not here:
            return False
        annotations = parse_annotations(cell.source, cell.language)
        return annotations.loop is None and annotations.each is None and not annotations.per_variant

    def code_reads(self, cell_id: str) -> dict[str, list[Any]] | None:
        """What a scratchpad cell's result was computed from, ``{path: [seen, stat]}``, as
        the last observation found it; ``None`` for a cell not keyed on its reads.

        The run whose reads match now (a revert finds an older one), else the newest.
        No file is looked at.
        """
        lookup = self._code_lookups.get(cell_id)
        if lookup is None:
            return None
        sets = self.code_index.sets(lookup)
        resolved = self._code_seen.get(lookup)
        if resolved is not None:
            for entry in sets:
                recorded = {path: seen for path, (seen, _) in entry.items()}
                if code_key(lookup, recorded) == resolved.key:
                    return entry
        return sets[0] if sets else None

    def resolve_code_key(self, cell_id: str, lookup: str, *, observe: bool = True) -> Resolved:
        """The key a scratchpad cell's result under *lookup* is stored under, as what its
        runs read is now; a notebook's is *lookup* itself.

        Observing may stat and hash files, so it is kept off the loop and out of the
        staleness lock. Without *observe*, the last observation of *lookup* stands, else
        what its runs recorded.
        """
        if not self.notebook_state.scratchpad:
            return Resolved(lookup)
        # One read: a run's thread may drop the entry between a test and a get.
        seen = None if observe else self._code_seen.get(lookup)
        if seen is not None:
            return seen
        recorded = self._code_recorded.get(lookup, 0)
        resolved = self._code_key_now(cell_id, lookup, observe=observe)
        if observe:
            with self._code_seen_lock:
                # Taken before a run recorded newer reads: not kept, so its record stands.
                if self._code_recorded.get(lookup, 0) == recorded:
                    self._code_seen[lookup] = resolved
        return resolved

    def _code_key_now(self, cell_id: str, lookup: str, *, observe: bool) -> Resolved:
        """``resolve_code_key``'s answer, kept as no observation (observing may still
        refresh the index's stats of files found unchanged)."""
        consumed = sorted(self.dag.consumed_variables.get(cell_id, set())) if self.dag else []
        manager = self.artifact_manager
        console_id = manager.cell_artifact_id(cell_id, "__console__")

        def has_result(key: str) -> bool:
            # Any version: a revert's result is an older one, which the run promotes. Its
            # console, released with its outputs: a variable it read may be one that run
            # could not save, and only the newest run's unsaved names are known.
            found = manager.artifact_store.find_version_by_provenance(
                console_id, derive_subkey(key, "__console__")
            )
            # A run kept by no console (``@nocache``, a read-write mount) by any value.
            return found is not None or any(
                manager.find_cached(derive_subkey(key, name)) is not None for name in consumed
            )

        return self.code_index.resolve(lookup, has_result, observe=observe)

    def _observe_code_keys(self) -> None:
        """Observe again the code keys the cells had in the last pass."""
        if self.notebook_state.scratchpad:
            for cell_id, lookup in list(self._code_lookups.items()):
                self.resolve_code_key(cell_id, lookup)

    def code_keys_moved(self) -> bool:
        """Whether a file a scratchpad cell's runs read is not as the last pass took it.

        Nothing watches those files, so a status asked for between passes checks them
        itself; off the loop, as it may hash files. It keeps no observation (only the
        index's stats of files found unchanged are refreshed), so a check whose pass did
        not happen is made again; the pass observes for itself.
        """
        if not self.notebook_state.scratchpad:
            return False
        return any(
            self._code_key_now(cell_id, lookup, observe=True)
            != self.resolve_code_key(cell_id, lookup, observe=False)
            for cell_id, lookup in list(self._code_lookups.items())
        )

    def record_code_reads(
        self, lookup: str, reads: Mapping[str, str], stat: Mapping[str, list[int]]
    ) -> None:
        """Note a scratchpad run under *lookup* and what it read; it is the newest now."""
        # Before and after the write, which stays outside the lock (a pass on the loop
        # takes it): an observation overlapping either step is not kept.
        self._drop_code_seen(lookup)
        self.code_index.record(lookup, reads, stat)
        self._drop_code_seen(lookup)

    def _drop_code_seen(self, lookup: str) -> None:
        with self._code_seen_lock:
            self._code_recorded[lookup] = self._code_recorded.get(lookup, 0) + 1
            self._code_seen.pop(lookup, None)

    def resolve_cached_console(
        self, cell_id: str, provenance_hash: str, *, variant: str | None = None
    ) -> CachedConsole | None:
        """The console of the run under exactly this provenance, else ``None``.

        Keyed by ``derive_subkey(provenance_hash, "__console__")``, so it replays only
        on an identical provenance.
        """
        artifact = self._cached_console_record(cell_id, provenance_hash, variant=variant)
        if artifact is None:
            return None
        try:
            blob = self.artifact_manager.load_artifact_data(artifact.id, artifact.version)
            payload = json.loads(blob)
        except (ValueError, OSError, KeyError):
            return None
        return CachedConsole(
            stdout=str(payload.get("stdout", "")),
            stderr=str(payload.get("stderr", "")),
            run_ms=int(artifact.params.get("build_duration_ms") or 0),
            read_audit=payload.get("read_audit") or [],
            mutation_warnings=payload.get("mutation_warnings") or [],
        )

    def _cached_console_record(
        self, cell_id: str, provenance_hash: str, *, variant: str | None = None
    ) -> ArtifactVersion | None:
        """The console artifact for this exact provenance, without reading its blob.

        The latest version, since a leaf's record says it is ready as it stands, and a
        revert promotes it. Nothing reads a variant's as latest, so any version serves.
        """
        artifact_id = self.artifact_manager.cell_artifact_id(
            cell_id, "__console__", variant=variant
        )
        expected_hash = derive_subkey(provenance_hash, "__console__")
        store = self.artifact_manager.artifact_store
        if variant is not None:
            return store.find_version_by_provenance(artifact_id, expected_hash)
        artifact = store.get_latest_version(artifact_id)
        if artifact is None or artifact.provenance_hash != expected_hash:
            return None
        return artifact

    def _hydrate_display_output(self, output: CellOutput | dict[str, Any]) -> dict[str, Any] | None:
        """Return a serialized display payload with any transient inline data added."""
        raw = output.model_dump() if isinstance(output, CellOutput) else dict(output)
        if raw.get("content_type") == "text/markdown":
            artifact_uri = raw.get("artifact_uri")
            if not isinstance(artifact_uri, str) or not artifact_uri:
                return raw

            if isinstance(raw.get("markdown_text"), str):
                return raw

            try:
                artifact_id, version = self.parse_artifact_uri(artifact_uri)
                blob = self.artifact_manager.load_artifact_data(artifact_id, version)
            except Exception:
                return raw

            raw["markdown_text"] = blob.decode("utf-8", errors="replace")
            return raw

        if raw.get("content_type") != "image/png":
            return raw

        artifact_uri = raw.get("artifact_uri")
        if not isinstance(artifact_uri, str) or not artifact_uri:
            return raw

        if isinstance(raw.get("inline_data_url"), str) and raw["inline_data_url"]:
            return raw

        try:
            artifact_id, version = self.parse_artifact_uri(artifact_uri)
            blob = self.artifact_manager.load_artifact_data(artifact_id, version)
        except Exception:
            return raw

        raw["inline_data_url"] = f"data:image/png;base64,{base64.b64encode(blob).decode('ascii')}"
        return raw

    def read_display_blob(self, output: CellOutput) -> bytes:
        """The stored bytes behind one display output.

        Raises ``ValueError`` when the output was never stored as an artifact, or the
        artifact it names is gone.
        """
        artifact_uri = output.artifact_uri
        if not artifact_uri:
            raise ValueError("display output is not backed by an artifact")
        artifact_id, version = self.parse_artifact_uri(artifact_uri)
        return self.artifact_manager.load_artifact_data(artifact_id, version)

    @staticmethod
    def parse_artifact_uri(artifact_uri: str) -> tuple[str, int]:
        """Parse a canonical artifact URI into ``(artifact_id, version)``.

        Splits on the *last* ``@v=``, since a fan-out id carries its own ``@``
        (``..._var_score@variant=triple``). Raises ``ValueError`` when there is no version.
        """
        artifact_id, sep, version = artifact_uri.split("/")[-1].rpartition("@v=")
        if not sep:
            raise ValueError(f"not a versioned artifact URI: {artifact_uri!r}")
        return artifact_id, int(version)

    def serialize_cells(self) -> list[dict[str, Any]]:
        """Serialize all cells with runtime-derived metadata."""
        return [self.serialize_cell(cell) for cell in self.notebook_state.cells]

    def capture_cell_state_snapshot(self) -> dict[str, CellStateSnapshot]:
        """Capture each cell's status/reasons/causality, by cell id, for diffing after a recompute.

        Callers recompute staleness and broadcast only the cells whose snapshot changed.
        """
        snapshot: dict[str, CellStateSnapshot] = {}
        for cell in self.notebook_state.cells:
            causality = self.causality_map.get(cell.id)
            status = cell.status.value if isinstance(cell.status, CellStatus) else str(cell.status)
            reasons = tuple(
                reason.value for reason in (cell.staleness.reasons if cell.staleness else [])
            )
            snapshot[cell.id] = CellStateSnapshot(
                status=status,
                reasons=reasons,
                causality=asdict(causality, dict_factory=skip_none) if causality else None,
                changed_reads=tuple(cell.staleness.changed_reads if cell.staleness else ()),
            )
        return snapshot

    def serialize_notebook_state(self) -> dict[str, Any]:
        """Serialize notebook state with enriched cell metadata."""
        from strata.notebook.secret_manager.session_integration import mask_env

        data = self.notebook_state.model_dump()
        data["env"] = mask_env(self.notebook_state.env, self.notebook_state.env_sources)
        data["cells"] = self.serialize_cells()
        data["environment"] = self.serialize_environment_state()
        data["environment_job"] = self.environment_jobs.serialize_state()
        data["environment_job_history"] = self.environment_jobs.serialize_history()
        data["r_environment"] = self.serialize_r_environment_state()
        return data

    def _probe_python_version(self, python_executable: Path) -> str:
        """Return ``major.minor.micro`` for a Python interpreter when available."""
        cfg_version = read_venv_runtime_python_version(python_executable)
        if cfg_version:
            return cfg_version

        try:
            result = subprocess.run(
                [
                    str(python_executable),
                    "-c",
                    (
                        "import sys; "
                        "print("
                        "f'{sys.version_info.major}."
                        "{sys.version_info.minor}."
                        "{sys.version_info.micro}'"
                        ")"
                    ),
                ],
                cwd=str(self.path),
                capture_output=True,
                check=True,
                text=True,
                timeout=10,
            )
        except Exception:
            return ""

        return result.stdout.strip()

    def _has_harness_packages(self) -> bool:
        """Whether the venv holds what the harness itself imports. uv makes the venv before it
        downloads anything, so a first sync that fails leaves one with no packages."""
        return installed_record(self.path / ".venv", "orjson") is not None

    def _read_persisted_environment_metadata(self) -> EnvironmentRuntime:
        """Best-effort read of environment metadata from ``.strata/runtime.json``."""
        from strata.notebook.runtime_state import load_runtime_state

        return load_runtime_state(self.path).environment

    def _resolved_package_count(self) -> int:
        """Count resolved packages from ``uv.lock`` when present."""
        lockfile = self.path / "uv.lock"
        if not lockfile.exists():
            return 0

        try:
            with open(lockfile, "rb") as f:
                data = tomllib.load(f)
        except Exception:
            logger.debug("Failed to parse uv.lock for %s", self.path, exc_info=True)
            return 0

        packages = data.get("package", [])
        return len(packages) if isinstance(packages, list) else 0

    def serialize_environment_state(self) -> dict[str, Any]:
        """Serialize the live notebook environment state for the UI."""
        dependencies = list_dependencies(self.path)
        requested_python_version = read_requested_python_minor(self.path) or ""
        return {
            "requested_python_version": requested_python_version,
            "runtime_python_version": self.environment_python_version,
            "python_version": self.environment_python_version,
            "lockfile_hash": compute_lockfile_hash(self.path),
            "package_count": len(dependencies),
            "declared_package_count": len(dependencies),
            "resolved_package_count": self._resolved_package_count(),
            "sync_state": self.environment_sync_state,
            "sync_error": self.environment_sync_error,
            "sync_notice": self.environment_sync_notice,
            "last_synced_at": self.environment_last_synced_at,
            "last_sync_duration_ms": self.environment_last_sync_duration_ms,
            "has_lockfile": (self.path / "uv.lock").exists(),
            "venv_python": str(self.venv_python) if self.venv_python else None,
            "interpreter_source": self.environment_interpreter_source,
        }

    @property
    def _cached_system_r_version(self) -> str | None:
        """One-shot R version probe, cached per session.

        The probe spawns ``Rscript`` (10s timeout), and this is read on every state
        sync, env refresh and dependency mutation.
        """
        if hasattr(self, "_system_r_version_cache"):
            return self._system_r_version_cache
        version = self._probe_r_version()
        self._system_r_version_cache = version
        return version

    def serialize_r_environment_state(self, *, include_packages: bool = False) -> dict[str, Any]:
        """Serialize the R-side runtime environment for the UI.

        ``has_lockfile`` comes from disk, so a notebook whose ``renv.lock`` never
        synced still shows why. Other fields reflect the last successful sync;
        ``sync_error`` is the latest attempt's error.

        ``include_packages`` spawns ``Rscript`` to list the renv library. Off by
        default because this runs on every state sync; the R env panel fetches the list
        from ``GET /v1/notebooks/{id}/r-packages`` instead.

        ``sync_state``:

        * ``absent``: no ``renv.lock`` (Python-only).
        * ``never``: lockfile exists, no sync ever succeeded, latest attempt did not fail.
        * ``ok``: last sync matched the current lockfile hash, no error.
        * ``outdated``: last good sync was against a different lockfile, no error.
        * ``failed``: the latest sync attempt failed (``sync_error`` is set).
        """
        runtime = load_runtime_state(self.path).r
        lockfile = self.path / "renv.lock"
        has_lockfile = lockfile.exists()

        current_lock_hash = ""
        if has_lockfile:
            try:
                current_lock_hash = hashlib.sha256(lockfile.read_bytes()).hexdigest()
            except OSError:
                pass

        sync_state: str
        if not has_lockfile:
            sync_state = "absent"
        elif runtime.sync_error:
            sync_state = "failed"
        elif runtime.last_synced_at == 0:
            sync_state = "never"
        elif current_lock_hash and runtime.lock_hash == current_lock_hash:
            sync_state = "ok"
        else:
            sync_state = "outdated"

        # Listing the library is a ~1-2s Rscript spawn, so only the R-packages route
        # opts in; with no lockfile there is nothing to enumerate.
        packages: list[dict[str, str]] = []
        packages_status = "absent"
        packages_error: str | None = None
        if include_packages and has_lockfile:
            listing = list_r_packages(self.path)
            packages = [{"name": pkg.name, "version": pkg.version} for pkg in listing.packages]
            packages_status = listing.status
            packages_error = listing.error

        return {
            "has_lockfile": has_lockfile,
            "current_lock_hash": current_lock_hash,
            # Last-successful-sync state below.
            "lock_hash": runtime.lock_hash,
            # ``r_version`` is from the last good renv sync; ``system_r_version`` is the
            # Rscript on PATH now, so the UI always has some R version to show.
            "r_version": runtime.r_version,
            "system_r_version": self._cached_system_r_version,
            "last_synced_at": runtime.last_synced_at,
            "sync_state": sync_state,
            "sync_error": runtime.sync_error or None,
            # ``packages_status`` tells a failed probe from an empty library: ``"absent"``
            # (no lockfile or no probe), ``"ok"``, ``"rscript_missing"``,
            # ``"renv_not_active"`` or ``"failed"`` (with ``packages_error``).
            "packages": packages,
            "packages_status": packages_status,
            "packages_error": packages_error,
        }

    def has_active_environment_mutation(
        self, *, besides: EnvironmentJobSnapshot | str | None = None
    ) -> bool:
        """Return whether an environment change other than ``besides`` is in progress.

        ``besides`` is the job, or synchronous mutation label, the caller is running.
        """
        with self._environment_state_lock:
            job = self.environment_job
            if job is not None and job.status == "running" and job is not besides:
                return True
            mutation = self._synchronous_environment_mutation
            return mutation is not None and mutation != besides

    def _active_environment_mutation_label(self) -> str | None:
        """Return the label of the current environment mutation, if any."""
        with self._environment_state_lock:
            if self.environment_job is not None and self.environment_job.status == "running":
                if self.environment_job.action == "import":
                    return "environment import"
                if self.environment_job.package:
                    return f"{self.environment_job.action} {self.environment_job.package}"
                return self.environment_job.action
            return self._synchronous_environment_mutation

    def _has_active_execution(self) -> bool:
        """Return whether cell execution is currently active for this notebook."""
        if any(cell.status == CellStatus.RUNNING for cell in self.notebook_state.cells):
            return True
        # Executions are registered in the WebSocket module; where nothing loaded it (a CLI
        # run), none are, and importing it would load FastAPI (#1848).
        ws = sys.modules.get("strata.notebook.ws")
        if ws is None:
            return False
        try:
            return ws.notebook_has_active_execution(self.id)
        except Exception:
            return False

    def environment_execution_block_message(self) -> str | None:
        """Return the reason cell execution should be blocked, if any."""
        from strata.notebook.quiesce import execution_block

        held = execution_block(self.path)
        if held is not None:
            return held
        label = self._active_environment_mutation_label()
        if label is None:
            if self.environment_sync_state == "pending":
                return (
                    self.environment_sync_notice
                    or "Notebook environment is being created in the background. "
                    "Running cells is disabled until it finishes."
                )
            if (
                self.venv_python is None
                and self.environment_interpreter_source == "unknown"
                and self.environment_sync_state in {"failed", "unknown"}
            ):
                if self.environment_sync_error:
                    return f"Notebook environment is not ready. {self.environment_sync_error}"
                return (
                    "Notebook environment is not ready. Running cells is disabled "
                    "until it finishes initializing."
                )
            return None
        return f"Environment update in progress. Running cells is disabled until {label} finishes."

    def _assert_environment_job_can_start(self, action_label: str) -> None:
        """Reject starting a new environment update when the notebook is busy."""
        from strata.notebook.quiesce import execution_block

        held = execution_block(self.path)
        if held is not None:
            raise RuntimeError(held)
        if self.has_active_environment_mutation():
            active_label = self._active_environment_mutation_label() or "environment update"
            raise RuntimeError(f"Another environment update is already in progress: {active_label}")
        if self._has_active_execution():
            raise RuntimeError(
                "Notebook execution is currently running. Wait for execution to "
                f"finish before starting {action_label}."
            )

    def _begin_synchronous_environment_mutation(self, label: str) -> None:
        """Reserve the notebook environment for a synchronous mutation path."""
        with self._environment_state_lock:
            self._assert_environment_job_can_start(label)
            self._synchronous_environment_mutation = label

    def _end_synchronous_environment_mutation(self) -> None:
        """Release the synchronous environment mutation reservation."""
        with self._environment_state_lock:
            self._synchronous_environment_mutation = None

    def serialize_worker_catalog(self) -> list[dict[str, Any]]:
        """Serialize the worker catalog visible to this notebook."""
        return build_worker_catalog(self.notebook_state)

    def stored_variables(self, cell_id: str, provenance_hash: str) -> set[str]:
        """What a run of *cell_id* under *provenance_hash* stores for its readers: the
        variables they read, less what a scratchpad's run kept but could not serialize."""
        consumed = self.dag.consumed_variables.get(cell_id, set()) if self.dag else set()
        cell = self.notebook_state.get_cell(cell_id)
        if cell is not None and cell.unsaved_key == provenance_hash:
            # Its reader is told instead (``_load_input_blobs``).
            return consumed - cell.unsaved_outputs.keys()
        return set(consumed)

    def _resolve_cached_outputs(
        self, cell_id: str, provenance_hash: str
    ) -> dict[str, tuple[str, int]] | None:
        """Return canonical output artifacts matching current provenance.

        A hit requires every stored variable (:meth:`stored_variables`) to have a
        canonical artifact in this notebook whose provenance matches the executor's
        per-variable hash.
        """
        consumed_vars = self.stored_variables(cell_id, provenance_hash)
        if not consumed_vars:
            # A leaf's only product is its console, stored under its own subkey; that is
            # what the executor replays as a hit, so it is what makes the cell ready. A later
            # run that stores none (``# @nocache``) leaves it latest, and is what still shows.
            cell = self.notebook_state.get_cell(cell_id)
            if cell is not None and cell.last_provenance_hash not in (None, provenance_hash):
                return None
            if self._cached_console_record(cell_id, provenance_hash) is not None:
                return {}
            return None

        first_var = sorted(consumed_vars)[0]
        cached = self.artifact_manager.find_cached(derive_subkey(provenance_hash, first_var))
        if cached is None:
            return None

        notebook_id = self.notebook_state.id
        cached_outputs: dict[str, tuple[str, int]] = {}
        for var_name in sorted(consumed_vars):
            canonical_id = f"nb_{notebook_id}_cell_{cell_id}_var_{var_name}"
            expected_hash = derive_subkey(provenance_hash, var_name)
            canonical = self.artifact_manager.artifact_store.get_latest_version(
                canonical_id,
            )
            if canonical is None or canonical.provenance_hash != expected_hash:
                return None
            cached_outputs[var_name] = (canonical.id, canonical.version)

        return cached_outputs

    def stored_result_gone(self, cell: CellState) -> bool:
        """Whether a ready cell's stored variables are no longer in the store (collected).

        Its next run then reads its inputs again. Told only for a cell whose variables are
        stored under its generic hash; a leaf, or a cell keyed under its own scheme, is
        taken as present.
        """
        from strata.notebook.languages import get_language_executor

        if cell.last_provenance_hash is None or self.dag is None:
            return False
        if not self.dag.consumed_variables.get(cell.id):
            return False
        if (
            get_language_executor(cell.language).has_alternate_cache_scheme
            or parse_annotations(cell.source, cell.language).per_variant
        ):
            return False
        return self._resolve_cached_outputs(cell.id, cell.last_provenance_hash) is None

    def wired_variables(self, cell_id: str, upstream_id: str) -> set[str]:
        """The variables ``cell_id`` reads from ``upstream_id``, as the DAG wired them."""
        return self.dag.wired_variables(cell_id, upstream_id) if self.dag is not None else set()

    def collect_input_refs(self, cell_id: str, *, variant: str | None = None) -> dict[str, str]:
        """Upstream artifact refs in the form the lineage walk resolves.

        Returns ``{strata://artifact/<id>@v=<n>: <id>@v=<n>}``, the shape
        ``services.artifact._input_version_to_artifact_ref`` and
        ``artifact_cli._walk_lineage`` follow; anything else is an unidentifiable leaf.

        Built from ``artifact_uris`` (the exact ``id@v=n`` the inputs were loaded
        from), not from input provenance hashes: a hash is not an identity. An
        identical cell in another notebook sharing the store hashes the same, so
        ``find_by_provenance`` could return that notebook's artifact. This also needs
        no store lookups.
        """
        cell = self.notebook_state.get_cell(cell_id)
        if cell is None or not cell.upstream_ids:
            return {}

        analysis = self.analysis
        if analysis is None:
            return {}
        shadowed = analysis.shadowed_reads(cell_id)
        afters = {spec.name for spec in analysis.cells[cell_id].inputs if spec.kind == AFTER}

        refs: dict[str, str] = {}
        for upstream_id in cell.upstream_ids:
            upstream_cell = self.notebook_state.get_cell(upstream_id)
            if upstream_cell is None:
                continue
            wired = self.wired_variables(cell_id, upstream_id)
            # The cell never read a shadowed name from a producer the DAG did not wire.
            unread = shadowed - wired
            # Only what it read: a widget's other controls are no input of it. An
            # ``@after`` upstream, or one wired by no name, is one as a whole.
            whole = upstream_id in afters or not wired

            uris: list[str] = []
            for var_name, uri in upstream_cell.artifact_uris.items():
                if var_name in unread or not (whole or var_name in wired):
                    continue
                read = analysis.variant_read(cell_id, upstream_id, var_name, variant)
                if read is not None and read.fanout:
                    # A fan-out keeps one URI per variable (last variant stored); record the
                    # instances the cell read.
                    for variant_name in read.variants:
                        instance = self.artifact_manager.artifact_store.get_latest_version(
                            self.artifact_manager.cell_artifact_id(
                                upstream_id, var_name, variant=variant_name
                            )
                        )
                        if instance is not None:
                            uris.append(f"strata://artifact/{instance.id}@v={instance.version}")
                    continue
                if read is not None and not read.variants:
                    continue  # another variant's cell: the instance never read it
                uris.append(uri)
            # Only with no per-variable URIs at all: a fan-out upstream whose instances are
            # all missing must not fall back to the cell-level URI (an unrelated variant).
            if not upstream_cell.artifact_uris and upstream_cell.artifact_uri:
                uris = [upstream_cell.artifact_uri]

            for uri in uris:
                ref = uri.split("/")[-1]
                # Variants and loop iterations each get their own edge; nothing here groups them.
                if "@v=" in ref:
                    refs[uri] = ref
        return refs

    def _collect_mount_fingerprints(self, cell: Any) -> tuple[list[str], bool]:
        """Return deterministic mount provenance components for a cell.

        Source annotations can override the notebook-default mounts at execution time,
        so this merges both layers exactly as the executor does.
        """
        annotations = parse_annotations(cell.source, cell.language)
        merged_mounts = resolve_cell_mounts(
            [], mounts_of(self.notebook_state, cell, cell.source), annotations.mounts
        )
        if not merged_mounts:
            # Outside the server the config is loaded from disk, too slow for every cell.
            return [], False

        # Same storage options the executor fingerprints with, or a mount reached through
        # a credential lists differently and the cell never matches its own artifacts.
        from strata.notebook.credentials import CredentialResolver
        from strata.notebook.mounts import (
            STALENESS_READ_BYTES,
            MountResolver,
            mount_component,
            mount_fingerprint_sync,
            parse_mount_uri,
        )

        resolver = MountResolver(
            cache_dir=self.path / ".strata" / "mount_cache",
            credential_resolver=CredentialResolver.from_config(
                self.lake_config(), env=dict(self.notebook_state.env), notebook=self.path
            ),
            notebook_dir=self.path,
        )
        mount_fingerprints: list[str] = []
        has_rw_mount = False
        for mount in sorted(merged_mounts, key=lambda m: m.name):
            # A cold local mount is read by a run, not on every source flush.
            scheme, path = parse_mount_uri(mount.uri)
            key = None
            if _keyed_by_local_hash(mount, scheme):
                key = (resolver.digests_path, local_mount_path(path, self.path))
                if self._hashing(key):
                    # Its job reads it: reading it here too reads its last files twice.
                    mount_fingerprints.append(mount_component(mount, nonce.unhashed_nonce()))
                    continue
            fingerprint = mount_fingerprint_sync(resolver, mount, read_bytes=STALENESS_READ_BYTES)
            if fingerprint is None:
                has_rw_mount = True
                continue
            mount_fingerprints.append(fingerprint)
            if key is not None and nonce.is_unhashed(fingerprint):
                with self._mount_hash_lock:
                    self._mounts_to_hash.add(key)

        return mount_fingerprints, has_rw_mount

    def _collect_table_fingerprints(self, cell: Any) -> list[str]:
        """Return ``@table`` snapshot fingerprints for a cell's provenance.

        Must match the executor's ``_compute_cell_provenance``, or the stored artifacts
        are keyed under a hash this check never reproduces and the cell (and its
        downstream) reads idle forever. Never raises: an unreachable catalog shows the
        cell stale.
        """
        annotations = parse_annotations(cell.source, cell.language)
        tables = list(annotations.tables)
        if not tables and annotations.sql is None:
            return []
        config = self.lake_config()
        if annotations.sql is not None:
            # Only a SQL cell: the SQL package needs the [sql] extra.
            from strata.notebook.sql.lake import lake_tables, with_notebook_catalogs

            tables += lake_tables(self.notebook_state, cell.source)
            config = with_notebook_catalogs(config, self.notebook_state)
        if not tables:
            return []
        from strata.notebook.tables import fingerprint_tables

        fingerprints, _ = fingerprint_tables(
            tables, config, dict(self.notebook_state.env), notebook=self.path
        )
        return fingerprints

    def _collect_fetch_fingerprints(self, cell: Any) -> list[str]:
        """``@fetch`` fingerprints for staleness, matching the executor's.

        Checked at most every ``STALE_CHECK_SECONDS``, since staleness runs on each
        source edit and the executor checks again before every run. Never raises.
        """
        annotations = parse_annotations(cell.source, cell.language)
        if not annotations.fetches:
            return []
        from strata.notebook.fetch import FetchCache, guard_settings

        allowed_hosts, allow_local = guard_settings(self.lake_config())
        cache = FetchCache(self.path, allowed_hosts=allowed_hosts, allow_local=allow_local)
        return [
            cache.fingerprint(spec) for spec in sorted(annotations.fetches, key=lambda s: s.name)
        ]

    def _collect_dataset_fingerprints(self, cell: Any) -> list[str]:
        """``@dataset`` fingerprints for staleness, matching the executor's.

        The registry (possibly remote) is asked at most every ``STALE_CHECK_SECONDS``
        per declaration; the executor resolves before every run and records the answer
        here. Never raises: an unresolvable name fingerprints as stale.
        """
        annotations = parse_annotations(cell.source, cell.language)
        if not annotations.datasets:
            return []
        from strata.notebook import datasets

        tenant = self.opened_by[1] if self.opened_by else None
        fingerprints: list[str] = []
        for spec in sorted(annotations.datasets, key=lambda s: s.name):
            checked = self._dataset_checks.get((spec.name, spec.reference))
            if (
                checked is not None
                and _time.monotonic() - checked[0] < datasets.STALE_CHECK_SECONDS
            ):
                fingerprints.append(checked[1])
                continue
            try:
                registry = datasets.registry_for(self.lake_config(), tenant)
                fingerprint = registry.resolve(spec).fingerprint
            except datasets.DatasetError:
                fingerprint = datasets.unresolved_fingerprint(spec)
            self.remember_dataset_fingerprint(spec, fingerprint)
            fingerprints.append(fingerprint)
        return fingerprints

    def remember_dataset_fingerprint(self, spec: DatasetSpec, fingerprint: str) -> None:
        """Record what *spec* resolved to now, for staleness to reuse."""
        self._dataset_checks[(spec.name, spec.reference)] = (_time.monotonic(), fingerprint)

    def lake_config(self):
        """Server config when running inside the server, else loaded fresh."""
        from strata.config import StrataConfig
        from strata.serving import server_config

        return server_config() or StrataConfig.load()

    def _collect_runtime_env(self, cell: Any) -> dict[str, str]:
        """Return the provenance-relevant runtime env for a cell.

        Every notebook env var reaches the process, but only keys the cell declares or
        references enter its provenance, so adding an unrelated notebook-level secret
        does not invalidate it.
        """
        annotations = parse_annotations(cell.source, cell.language)
        resolved = drop_blanked_secrets(cell.env)
        resolved.update(annotations.env)
        declared = set(annotations.env) | set(getattr(cell, "env_overrides", {}) or {})
        return narrow_env_for_provenance(cell.source, resolved, declared, language=cell.language)

    def _effective_worker_name(self, cell: Any) -> str | None:
        """Return the effective worker name with annotation precedence."""
        annotations = parse_annotations(cell.source, cell.language)
        if annotations.worker:
            return annotations.worker
        if cell.worker:
            return cell.worker
        return self.notebook_state.worker

    def cell_env_hash(self, cell: Any, packages: LocalPackages) -> str:
        """The environment hash staleness folds into ``cell``'s provenance, over *packages*
        (:func:`~strata.notebook.env.local_packages`); empty for a language that does not run
        in it."""
        from strata.notebook.languages import get_language_executor

        if not get_language_executor(cell.language).keys_on_environment:
            return ""
        return compute_execution_env_hash(
            self._collect_runtime_env(cell),
            runtime_identity=self._effective_worker_runtime_identity(cell),
            local_packages=packages,
            language=cell.language,
        )

    def _effective_worker_runtime_identity(self, cell: Any) -> str | None:
        """Return the worker runtime identity used in provenance."""
        return worker_runtime_identity(
            self.notebook_state,
            self._effective_worker_name(cell),
        )

    def _load_persisted_execution_history(self) -> dict[str, list[ExecutionSample]]:
        """Read per-cell execution timings back from ``.strata/runtime.json``.

        Runs before the notebook is read; a missing or unreadable file means no history.
        """
        history: dict[str, list[ExecutionSample]] = {}
        for cell_id, entry in load_runtime_state(self.path).cells.items():
            samples = [
                ExecutionSample(
                    duration_ms=(
                        None if sample["duration_ms"] is None else float(sample["duration_ms"])
                    ),
                    cache_hit=bool(sample["cache_hit"]),
                    from_team=bool(sample.get("from_team")),
                    team_principal=sample.get("team_principal"),
                    team_saved_ms=int(sample.get("team_saved_ms") or 0),
                    team_promotion=sample.get("team_promotion"),
                    hit_run_ms=int(sample.get("hit_run_ms") or 0),
                )
                for sample in entry.execution_samples
            ]
            if samples:
                history[cell_id] = samples
        return history

    def record_execution(
        self,
        cell_id: str,
        duration_ms: float | None,
        cache_hit: bool,
        *,
        from_team: bool = False,
        team_principal: str | None = None,
        team_saved_ms: int = 0,
        team_promotion: str | None = None,
        hit_run_ms: int = 0,
    ) -> None:
        """Record a cell execution for profiling.

        Args:
            from_team: Whether the result came from the shared team store. Explicit
                because an anonymous store has no principal and a publisher may
                record no duration.
            team_principal: Who computed it, when the store recorded an author.
            team_saved_ms: What their run cost, hence what this hit saved; this user
                has no local run to price it against.
            team_promotion: The promotion that put the result in the team store, if any.
            hit_run_ms: What the run a local hit stands for cost, when its record says.
        """
        if cell_id not in self.execution_history:
            self.execution_history[cell_id] = []
        self.execution_history[cell_id].append(
            ExecutionSample(
                duration_ms=duration_ms,
                cache_hit=cache_hit,
                from_team=from_team,
                team_principal=team_principal,
                team_saved_ms=team_saved_ms,
                team_promotion=team_promotion,
                hit_run_ms=hit_run_ms,
            )
        )
        # Mirrored to disk; trim to the file's cap so memory and disk don't drift across a reopen.
        self.execution_history[cell_id] = self.execution_history[cell_id][-MAX_EXECUTION_SAMPLES:]
        persist_cell_execution_sample(
            self.path,
            cell_id,
            duration_ms=duration_ms,
            cache_hit=cache_hit,
            from_team=from_team,
            team_principal=team_principal,
            team_saved_ms=team_saved_ms,
            team_promotion=team_promotion,
            hit_run_ms=hit_run_ms,
        )

    def get_estimated_duration(self, cell_id: str) -> int:
        """Estimated execution duration in ms from history, or 0 without history."""
        history = self.execution_history.get(cell_id, [])
        for sample in reversed(history):
            if not sample.cache_hit and sample.duration_ms is not None:
                return int(sample.duration_ms)
        return 0

    def last_hit_saved_ms(self, cell_id: str) -> int:
        """What the cell's latest cache hit saved; 0 when that is unknown.

        The profiling summary's rule for one hit, so the badge and the panel agree.
        A run after the hit reprices it: an upstream hit a cascade replays is not recorded.
        """
        last_run_ms = 0
        saved_ms = 0
        for sample in self.execution_history.get(cell_id, []):
            if sample.cache_hit:
                saved_ms = sample.team_saved_ms or sample.hit_run_ms or last_run_ms
            elif sample.duration_ms is not None:
                saved_ms = last_run_ms = int(sample.duration_ms)
        return saved_ms

    def get_profiling_summary(self) -> dict:
        """Notebook-level profiling: total time, cache savings, artifact sizes, per-cell data."""
        total_execution_ms = 0
        cache_hits = 0
        cache_misses = 0
        total_artifact_bytes = 0

        from strata.notebook.languages import get_language_executor

        cell_profiles = []
        for cell in self.notebook_state.cells:
            # Nothing runs, so there is nothing to time or to have saved.
            if get_language_executor(cell.language).skips_execution_provenance:
                continue
            history = self.execution_history.get(cell.id, [])
            last_duration = history[-1].duration_ms if history else None
            is_cached = history[-1].cache_hit if history else cell.cache_hit

            total_execution_ms += int(sum(sample.duration_ms or 0 for sample in history))
            cache_hits += sum(1 for sample in history if sample.cache_hit)
            cache_misses += sum(1 for sample in history if not sample.cache_hit)

            cell_name = cell.defines[0] if cell.defines else cell.id
            cell_profiles.append(
                {
                    "cell_id": cell.id,
                    "cell_name": cell_name,
                    "status": cell.status,
                    "duration_ms": None if last_duration is None else int(last_duration),
                    "cache_hit": is_cached,
                    "artifact_uri": cell.artifact_uri,
                    "execution_count": len(history),
                }
            )

        # A local hit is priced by the run it stands for, or without that record the cell's
        # last uncached run. A team hit has neither, so its price rides on the sample from
        # the publisher's run.
        cache_savings_ms = 0
        team_cache_savings_ms = 0
        team_cache_hits = 0
        team_contributors: set[str] = set()
        team_promotions: set[str] = set()
        for cell in self.notebook_state.cells:
            history = self.execution_history.get(cell.id, [])
            last_non_cached_duration: int | None = None
            for sample in history:
                if sample.cache_hit:
                    if sample.team_saved_ms:
                        cache_savings_ms += sample.team_saved_ms
                        team_cache_savings_ms += sample.team_saved_ms
                    elif sample.hit_run_ms:
                        cache_savings_ms += sample.hit_run_ms
                    elif last_non_cached_duration is not None:
                        cache_savings_ms += last_non_cached_duration
                    if sample.from_team:
                        team_cache_hits += 1
                        if sample.team_principal:
                            team_contributors.add(sample.team_principal)
                        if sample.team_promotion:
                            team_promotions.add(sample.team_promotion)
                elif sample.duration_ms is not None:
                    last_non_cached_duration = int(sample.duration_ms)

        return {
            "total_execution_ms": int(total_execution_ms),
            "cache_hits": cache_hits,
            "cache_misses": cache_misses,
            "cache_savings_ms": cache_savings_ms,
            # The share from someone else's machine: is the shared store earning its keep?
            "team_cache_savings_ms": team_cache_savings_ms,
            "team_cache_hits": team_cache_hits,
            "team_contributors": sorted(team_contributors),
            # Which promotions these hits drew on, for deciding whether promoting is worth it.
            "team_promotions": sorted(team_promotions),
            "total_artifact_bytes": total_artifact_bytes,
            "cell_profiles": cell_profiles,
        }

    def ensure_venv_synced(self) -> None:
        """Ensure the venv is set up by running ``uv sync`` (idempotent).

        On failure the session still opens, with ``venv_python`` falling back to
        ``python`` on PATH.
        """
        from strata.notebook.env_backend import UvBackend

        started = _time.perf_counter()
        python_version = read_requested_python_minor(self.path)
        self.detect_scratchpad_environment()
        error = None
        if isinstance(self.backend, UvBackend):
            ok = _uv_sync(self.path, python_version=python_version)
        else:
            # Never sync a shared environment through the notebook's link: ``uv sync``
            # would (un)install inside an env other notebooks use. The backend syncs into
            # the key and moves this notebook's link.
            result = self.backend.sync(python_version=python_version, timeout=UV_INSTALL_TIMEOUT)
            ok, error = result.success, result.error
        self._apply_uv_sync_result(
            ok,
            duration_ms=int((_time.perf_counter() - started) * 1000),
            error=error,
        )

    def detect_scratchpad_environment(self) -> None:
        """Choose, and record, whether a scratchpad runs in its project's environment; a
        no-op for any other notebook. Before every sync."""
        # Personal only: detection runs the project's interpreter as the server's user.
        if not self.notebook_state.scratchpad or _session_setting("deployment_mode") != "personal":
            return
        from strata.notebook.env_backend import get_backend
        from strata.notebook.project_env import (
            ProjectEnvBackend,
            detect,
            remove_overlay,
            write_record,
        )

        found = detect(self.path.parent, scratchpad=self.path)
        write_record(self.path, found)
        if found.mode == "attached":
            self.backend = ProjectEnvBackend(self.path, found)
            return
        # Its identity would otherwise key the cells of the environment that replaces it.
        remove_overlay(self.path)
        self.backend = get_backend(self.path)

    async def refresh_project_environment(self) -> None:
        """Sync a scratchpad in its project's environment again once the project's files or
        installed packages changed, or after its last sync failed."""
        from strata.notebook.project_env import ProjectEnvBackend

        if not isinstance(self.backend, ProjectEnvBackend):
            return
        # One at a time, and never under a run or another environment change, which would
        # see the overlay rebuilt beneath it; the next run tries again.
        async with self._project_refresh:
            if self._has_active_execution() or self.has_active_environment_mutation():
                return
            if await asyncio.to_thread(self.backend.changed):
                await self.sync_environment()

    async def sync_a_moved_lock(self) -> None:
        """Before a run: install a lock (``uv.lock`` or ``renv.lock``) that moved since the
        environment was last synced (a pull, a branch switch, ``uv lock`` in a terminal), as
        the Sync button would.

        The cell's key reads the lock on disk, so a run in the environment as it was is
        stored as the new lock's. Asked once per lock: when the sync fails the run goes
        ahead in that environment, which publishing refuses
        (:meth:`environment_attestation_error`).
        """
        from strata.notebook.project_env import ProjectEnvBackend

        if isinstance(self.backend, ProjectEnvBackend):
            return  # refresh_project_environment's, on what the project changed
        async with self._lock_refresh:
            moved = await asyncio.to_thread(self._moved_lock)
            if moved is None or moved == self._lock_sync_asked:
                return
            try:
                await self.environment_jobs.submit(action="sync")
            except RuntimeError:
                # A run or another environment change is under way; the next run asks.
                return
            self._lock_sync_asked = moved
            # Shielded: a caller that goes away leaves the sync to finish, as the button's.
            await asyncio.shield(self.environment_jobs.wait())

    def _moved_lock(self) -> str | None:
        """The hash of a lock (``uv.lock``, or ``renv.lock``, whose restore the sync runs
        too) that is not the one last installed, else ``None``. ``None`` too when no sync
        was recorded: an open's own sync sees to that, unless it failed and the environment
        was then installed by hand."""
        from strata.notebook.env import renv_lockfile_hash

        installed = self._read_persisted_environment_metadata().synced_lockfile_hash
        current = compute_lockfile_hash(self.path)
        if installed and installed != current:
            return current
        if not installed and self.environment_sync_state == "failed" and self.venv_python is None:
            if self._has_harness_packages():
                return current
        restored = load_runtime_state(self.path).r.lock_hash
        current = renv_lockfile_hash(self.path)
        return f"renv:{current}" if restored and restored != current else None

    def environment_attestation_error(self) -> str | None:
        """Why this environment cannot be published from, or ``None`` if it can.

        A failed ``uv sync`` keeps the previous venv and leaves the state ``ready`` (so
        a transient failure does not lock the owner out), after which artifacts are
        stamped with an environment they were not built in. In a shared store that
        result becomes everyone's cache hit. Returns a reason rather than a bool since
        "never synced" and "sync failed and the lockfile moved on" need different
        fixes. Does not inspect the venv's contents, so a hand-installed package still
        slips past.
        """
        # Only a known system-python fallback disqualifies. ``unknown`` is the normal
        # state for a directly constructed session (CLI, MCP ops, scratchpad).
        if self.environment_interpreter_source == "path":
            return (
                "the notebook has no venv and is running system python, "
                "which uv.lock does not describe"
            )

        realized = self._read_persisted_environment_metadata().synced_lockfile_hash
        if not realized:
            return "no successful environment sync has been recorded for this notebook"
        if realized != compute_lockfile_hash(self.path):
            return "the installed environment does not match uv.lock"

        # R against its own last-good hash.
        renv_lock = self.path / "renv.lock"
        if renv_lock.exists():
            from strata.notebook.env import renv_lockfile_hash

            state = load_runtime_state(self.path)
            if state.r.lock_hash != renv_lockfile_hash(self.path):
                return "the installed R library does not match renv.lock"

        return None

    def _apply_uv_sync_result(
        self, ok: bool, *, duration_ms: int, error: str | None = None
    ) -> None:
        """Update runtime state after a uv sync attempt that failed with *error*, if not *ok*."""
        from strata.notebook.project_env import ProjectEnvBackend

        self.environment_last_synced_at = int(_time.time() * 1000)
        self.environment_last_sync_duration_ms = duration_ms

        if not ok and isinstance(self.backend, ProjectEnvBackend):
            # Not the overlay as it was, nor PATH python: neither is the project's now.
            self.venv_python = None
            self.environment_interpreter_source = "unknown"
            self.environment_sync_state = "failed"
            self.environment_sync_error = (
                f"The project's environment is not ready: {error or 'its sync failed'}"
            )
            self.environment_sync_notice = None
            logger.warning("The project environment for %s failed: %s", self.path, error)
            return

        venv_python = self.backend.python_executable()
        if venv_python.exists():
            if not ok and not self._has_harness_packages():
                self.venv_python = None
                self.environment_interpreter_source = "unknown"
                self.environment_sync_state = "failed"
                error = error or "uv sync failed; the server's log has its output"
                self.environment_sync_error = f"Its packages could not be installed: {error}"
                self.environment_sync_notice = None
                logger.warning("uv sync left an empty venv in %s: %s", self.path, error)
                return
            self.venv_python = venv_python
            self.environment_interpreter_source = "venv"
            self.environment_python_version = self._probe_python_version(venv_python)
            self.environment_sync_state = "ready"
            self.environment_sync_error = None
            if ok:
                # Record what was installed, not what is declared: when a sync fails the venv
                # keeps its old contents while the lockfile moves on. A project environment
                # uv says is behind was installed by nobody, so it is not recorded.
                if not (isinstance(self.backend, ProjectEnvBackend) and self.backend.behind()):
                    persist_environment_synced_lockfile_hash(
                        self.path, compute_lockfile_hash(self.path)
                    )
                self.environment_sync_notice = None
            else:
                self.environment_sync_notice = (
                    "Environment refresh failed, but the existing notebook venv is "
                    "still available and will be used."
                )
                logger.warning(
                    "uv sync failed for %s, using existing notebook venv",
                    self.path,
                )
            return

        if ok:
            self.venv_python = Path("python")
            self.environment_interpreter_source = "path"
            self.environment_sync_state = "fallback"
            self.environment_sync_error = (
                "uv sync succeeded but the notebook venv interpreter was not "
                "found; using python from PATH."
            )
            self.environment_sync_notice = None
            self.environment_python_version = self._probe_python_version(self.venv_python)
            logger.warning(
                "uv sync succeeded but .venv/bin/python not found in %s",
                self.path,
            )
            return

        self.venv_python = Path("python")
        self.environment_interpreter_source = "path"
        self.environment_sync_state = "failed"
        self.environment_sync_error = (
            "Environment refresh failed and no notebook venv is available; "
            "notebook execution will fall back to python from PATH."
        )
        self.environment_sync_notice = None
        self.environment_python_version = self._probe_python_version(self.venv_python)
        logger.warning(
            "uv sync failed and no notebook venv is available for %s",
            self.path,
        )

    def ensure_renv_synced(self) -> None:
        """Ensure the notebook's R environment matches its ``renv.lock``.

        No-op without ``renv.lock``. Skips ``Rscript`` when the lockfile hash matches
        ``r.lock_hash`` in ``.strata/runtime.json`` and the renv library is present.
        Otherwise runs ``_renv_sync``: success records hash, timestamp and R version and
        clears ``sync_error``; failure records the error but keeps the last-good fields.
        State lives in ``runtime.json``, so reopens never churn ``notebook.toml``.
        """
        if not (self.path / "renv.lock").exists():
            # Python-only (or pre-init R): clear stale R state so a removed lockfile leaves
            # no phantom hash or error.
            self._clear_r_runtime_if_present()
            return

        lock_hash = self._renv_restore_due()
        if lock_hash is None:
            return

        started = _time.perf_counter()
        ok = _renv_sync(self.path)
        duration_ms = int((_time.perf_counter() - started) * 1000)

        if not ok:
            # ``_renv_sync`` already logged the cause. Record the failure for the UI but
            # keep the last-good ``lock_hash`` / ``r_version`` / ``last_synced_at``.
            err_message = (
                f"renv::restore() failed after {duration_ms}ms. "
                "Check Rscript is on PATH and renv.lock is well-formed."
            )
            self._record_r_sync_failure(err_message)
            logger.warning(
                "renv sync failed for %s after %dms; R cells will run against the system R library",
                self.path,
                duration_ms,
            )
            return

        self._persist_r_runtime_success(
            lock_hash=lock_hash,
            last_synced_at=int(_time.time() * 1000),
            r_version=self._probe_r_version(),
        )

    def _renv_restore_due(self) -> str | None:
        """The ``renv.lock`` hash when the R library needs a restore, else ``None``.

        ``None`` too without a readable ``renv.lock``.
        """
        lockfile = self.path / "renv.lock"
        try:
            lock_bytes = lockfile.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            logger.warning("Could not read renv.lock to hash: %s", exc)
            return None
        lock_hash = hashlib.sha256(lock_bytes).hexdigest()

        previous = load_runtime_state(self.path).r
        if (
            previous.lock_hash == lock_hash
            and not previous.sync_error
            and self._renv_library_present()
        ):
            # Library matches the lockfile, last sync succeeded and the library dir still
            # exists: skip the ~1-2s Rscript spawn (this fires on every reopen).
            logger.debug(
                "renv sync skipped for %s: lockfile hash unchanged and library present (%s)",
                self.path,
                lock_hash[:12],
            )
            return None
        return lock_hash

    def _renv_library_present(self) -> bool:
        """Whether the project's renv library exists *and* is non-empty.

        An empty ``renv/library`` can survive a wiped or aborted restore while runtime
        metadata claims success. Stops at the first entry; checking package integrity
        would need ``renv::status()`` and defeat the fast path.
        """
        library = self.path / "renv" / "library"
        if not library.is_dir():
            return False
        try:
            next(iter(library.iterdir()))
        except StopIteration:
            return False
        except OSError:
            # Permission denied / I/O error: assume not usable.
            return False
        return True

    def _probe_r_version(self) -> str | None:
        """Best-effort ``Rscript`` version string, or ``None`` if unavailable."""
        rscript = shutil.which("Rscript")
        if rscript is None:
            return None
        try:
            proc = subprocess.run(  # noqa: S603 (rscript resolved via shutil.which)
                [rscript, "-e", "cat(R.version$major, R.version$minor, sep='.')"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            logger.debug("R version probe failed: %s", exc)
            return None
        if proc.returncode != 0:
            return None
        version = proc.stdout.strip()
        return version or None

    def _persist_r_runtime_success(
        self,
        *,
        lock_hash: str,
        last_synced_at: int,
        r_version: str | None,
    ) -> None:
        """Persist R sync state after a successful ``renv::restore()``.

        Stamps the new hash, timestamp and R version and clears any prior ``sync_error``.
        """
        try:
            state = load_runtime_state(self.path)
            state.r = RRuntime(
                lock_hash=lock_hash,
                r_version=r_version or "",
                last_synced_at=last_synced_at,
                sync_error="",
            )
            save_runtime_state(self.path, state)
        except Exception as exc:
            logger.warning("Skipping R runtime persist; write failed: %s", exc)

    def _record_r_sync_failure(self, error: str) -> None:
        """Record a failed ``renv::restore()`` attempt in ``sync_error``.

        Keeps the last-good ``lock_hash`` / ``r_version`` / ``last_synced_at`` so the
        UI can show when the env last worked.
        """
        try:
            state = load_runtime_state(self.path)
            state.r = RRuntime(
                lock_hash=state.r.lock_hash,
                r_version=state.r.r_version,
                last_synced_at=state.r.last_synced_at,
                sync_error=error,
            )
            save_runtime_state(self.path, state)
        except Exception as exc:
            logger.warning("Skipping R runtime failure record; write failed: %s", exc)

    def _clear_r_runtime_if_present(self) -> None:
        """Reset the R runtime entry when the notebook has no ``renv.lock``.

        No-op when already empty, so a Python-only open does not churn ``runtime.json``.
        """
        try:
            state = load_runtime_state(self.path)
            if state.r == RRuntime():
                return
            state.r = RRuntime()
            save_runtime_state(self.path, state)
        except Exception as exc:
            logger.debug("R runtime clear skipped: %s", exc)

    def refresh_environment_runtime(self, *, sync_missing: bool = True) -> None:
        """Refresh runtime metadata from an existing notebook venv without ``uv sync``.

        ``uv add`` / ``uv remove`` already synced the venv, so this only re-probes. If
        the venv is missing it falls back to ``ensure_venv_synced()``, or without
        *sync_missing* does nothing.
        """
        venv_python = self.backend.python_executable()
        if not venv_python.exists():
            if not sync_missing:
                return
            if self.has_active_environment_mutation():
                self.mark_environment_pending()
                return
            logger.warning(
                "Notebook venv missing after dependency change for %s; falling back to uv sync",
                self.path,
            )
            self.ensure_venv_synced()
            return

        started = _time.perf_counter()
        self.venv_python = venv_python
        self.environment_interpreter_source = "venv"
        persisted = self._read_persisted_environment_metadata()
        persisted_runtime_python = (
            persisted.runtime_python_version or persisted.python_version
        ).strip()
        self.environment_python_version = persisted_runtime_python or self._probe_python_version(
            venv_python
        )
        self.environment_sync_state = "ready"
        self.environment_sync_error = None
        self.environment_sync_notice = None
        # Deliberately does NOT attest the environment: this also runs on every reopen,
        # where nothing was installed, so a failed sync could be laundered by reloading
        # the tab. The caller that knows an install happened attests instead.
        self.environment_last_synced_at = persisted.last_synced_at or int(_time.time() * 1000)
        self.environment_last_sync_duration_ms = int((_time.perf_counter() - started) * 1000)

    def _should_start_warm_pool(self, owner: EnvironmentJobSnapshot | str | None = None) -> bool:
        """Return whether the notebook has a stable enough runtime for warm workers.

        ``owner`` is the mutation the caller is finishing: its own venv work is done.
        """
        if self.closed or self.opened_for_reading:
            return False
        if _session_setting("notebook_warm_pool_size") == 0:
            return False
        if self.has_active_environment_mutation(besides=owner):
            return False
        return self.environment_sync_state in {"ready", "fallback"}

    def _python_warm_pool(self) -> WarmProcessPool:
        """The Python warm pool; a scratchpad's builds its workers on its base image (4.2)."""
        from strata.notebook.pool import WarmProcessPool

        hooks: dict[str, Any] = {}
        if self.notebook_state.scratchpad:
            from strata.notebook.project_env import base_image, base_image_holds

            hooks = {
                "base_image": functools.partial(base_image, self.path),
                "base_image_holds": functools.partial(base_image_holds, self.path),
            }
        return WarmProcessPool(
            notebook_dir=self.path,
            pool_size=_session_setting("notebook_warm_pool_size"),
            python_executable=self.venv_python or Path("python"),
            **hooks,
        )

    async def _ensure_warm_pool_started(
        self, owner: EnvironmentJobSnapshot | str | None = None
    ) -> None:
        """Create and start the warm process pools when the runtime is ready."""
        if self.warm_pool is None and self._should_start_warm_pool(owner):
            self.warm_pool = self._python_warm_pool()
            try:
                task = asyncio.get_running_loop().create_task(self.warm_pool.start())
                self.warm_pool.track_background_task(task)
            except RuntimeError:
                pass  # No running loop; pool stays cold until first acquire
        # Even with a Python pool: R cells can arrive after it started.
        self.start_r_pool_background(owner)

    async def start_missing_warm_pools(
        self, owner: EnvironmentJobSnapshot | str | None = None
    ) -> None:
        """Start any warm pool that is absent; an environment change restarts existing ones.

        ``owner`` is the mutation the caller is finishing. A pool that fails to start
        only leaves cells running cold, so the failure is logged.
        """
        try:
            await self._ensure_warm_pool_started(owner)
        except Exception:
            logger.warning("Failed to start a warm pool for %s", self.path, exc_info=True)

    def _has_r_cells(self) -> bool:
        """Whether any cell in the notebook is an R cell."""

        return any(cell.language == CellLanguage.R for cell in self.notebook_state.cells)

    def start_r_pool_background(self, owner: EnvironmentJobSnapshot | str | None = None) -> None:
        """Create and start the warm R pool when the notebook needs one.

        Only for notebooks with R cells on machines with Rscript. Safe to call
        repeatedly.
        """
        if self.r_warm_pool is not None or not self._should_start_warm_pool(owner):
            return
        if not self._has_r_cells():
            return

        import shutil as _shutil

        rscript = _shutil.which("Rscript")
        if rscript is None:
            return

        from strata.notebook.pool import WarmProcessPool

        pool_worker = Path(__file__).parent / "languages" / "r" / "pool_worker.R"
        self.r_warm_pool = WarmProcessPool(
            notebook_dir=self.path,
            pool_size=_session_setting("notebook_warm_pool_size"),
            worker_command=[rscript, str(pool_worker), str(self.path)],
        )
        try:
            task = asyncio.get_running_loop().create_task(self.r_warm_pool.start())
            self.r_warm_pool.track_background_task(task)
        except RuntimeError:
            pass  # No running loop; pool stays cold until first acquire

    async def _invalidate_warm_pool_for_environment_change(self) -> None:
        """Invalidate the warm pools after the runtime environment changes."""
        if self.warm_pool is not None:
            try:
                self.warm_pool.python_executable = str(self.venv_python or Path("python"))
                await self.warm_pool.invalidate()
                logger.info("Warm pool invalidated after environment change")
            except Exception:
                logger.exception("Failed to invalidate warm pool")
        if self.r_warm_pool is not None:
            try:
                await self.r_warm_pool.invalidate()
                logger.info("R warm pool invalidated after environment change")
            except Exception:
                logger.exception("Failed to invalidate R warm pool")

    async def sync_environment(self, *, owner: str | None = None) -> dict[str, CellStaleness]:
        """Re-sync the notebook environment and refresh runtime metadata.

        ``owner`` is the synchronous mutation label the caller holds.
        """
        old_hash = compute_lockfile_hash(self.path)
        await asyncio.to_thread(self.ensure_venv_synced)
        await self._invalidate_warm_pool_for_environment_change()
        await self.start_missing_warm_pools(owner)

        try:
            await asyncio.to_thread(update_environment_metadata, self.path)
        except Exception:
            logger.exception("Failed to update environment metadata")

        new_hash = compute_lockfile_hash(self.path)
        if new_hash != old_hash:
            return await self.compute_staleness_async()
        return {}

    def _record_dependency_install(self, duration_ms: int | None) -> None:
        """Attest the lockfile a dependency mutation just installed and stamp the sync.

        ``uv add`` / ``uv remove`` / an import install into the venv, so the lockfile is
        realized; without this every dependency change disables team-store publishing
        until the next full sync. Must run after ``refresh_environment_runtime``, which
        copies the previous sync time.
        """
        persist_environment_synced_lockfile_hash(self.path, compute_lockfile_hash(self.path))
        self.environment_last_synced_at = int(_time.time() * 1000)
        if duration_ms is not None:
            self.environment_last_sync_duration_ms = duration_ms

    async def on_dependencies_changed(
        self,
        *,
        operation_log: EnvironmentOperationLog | None = None,
        owner: str | None = None,
    ) -> None:
        """React to a lockfile update after ``uv add`` / ``uv remove``.

        Refreshes runtime metadata, invalidates the warm pools, recomputes the lockfile
        hash for provenance, and starts a pool the environment now allows. ``owner`` is
        the synchronous mutation label the caller holds.
        """
        # 1. Dependency mutation already synced .venv; reuse it instead of a second sync.
        await asyncio.to_thread(self.refresh_environment_runtime)
        await asyncio.to_thread(
            self._record_dependency_install,
            operation_log.duration_ms if operation_log is not None else None,
        )
        await self._invalidate_warm_pool_for_environment_change()

        # 2. New lockfile hash invalidates caches on next exec.
        new_hash = compute_lockfile_hash(self.path)
        logger.info("Lockfile hash updated to %.12s after dependency change", new_hash)

        # 3. Persist environment metadata
        try:
            await asyncio.to_thread(update_environment_metadata, self.path)
        except Exception:
            logger.exception("Failed to update environment metadata")

        await self.start_missing_warm_pools(owner)

    async def mutate_dependency(
        self, *packages: str, action: str, owner: str | None = None
    ) -> DependencyMutationOutcome:
        """Apply a dependency mutation of *packages*, in one resolve, without blocking the
        event loop.

        ``owner`` is the synchronous mutation label the caller holds, if any.
        """
        from strata.notebook.dependencies import add_dependency, remove_dependency

        # The two functions have different keyword-only params, so a shared `op` is a
        # union callable ty won't pass to asyncio.to_thread. Dispatch per call site.
        if action == "add":
            result = await asyncio.to_thread(add_dependency, self.path, *packages)
        elif action == "remove":
            result = await asyncio.to_thread(remove_dependency, self.path, *packages)
        else:
            raise ValueError(f"Unknown dependency action: {action}")

        staleness_map: dict[str, CellStaleness] = {}
        if getattr(result, "success", False) and getattr(result, "lockfile_changed", False):
            await self.on_dependencies_changed(operation_log=result.operation_log, owner=owner)
            staleness_map = await self.compute_staleness_async()

        return DependencyMutationOutcome(
            result=result,
            staleness_map=staleness_map,
        )

    async def import_requirements(
        self, requirements_text: str, *, owner: str | None = None
    ) -> RequirementsImportOutcome:
        """Replace direct notebook dependencies from requirements text."""
        result = await asyncio.to_thread(
            import_requirements_text,
            self.path,
            requirements_text,
        )

        staleness_map: dict[str, CellStaleness] = {}
        if getattr(result, "success", False) and getattr(result, "lockfile_changed", False):
            await self.on_dependencies_changed(operation_log=result.operation_log, owner=owner)
            staleness_map = await self.compute_staleness_async()

        return RequirementsImportOutcome(
            result=result,
            staleness_map=staleness_map,
        )

    async def import_environment_yaml(
        self, environment_yaml_text: str, *, owner: str | None = None
    ) -> RequirementsImportOutcome:
        """Best-effort import of Conda-style ``environment.yaml``."""
        result = await asyncio.to_thread(
            import_environment_yaml_text,
            self.path,
            environment_yaml_text,
        )

        staleness_map: dict[str, CellStaleness] = {}
        if getattr(result, "success", False) and getattr(result, "lockfile_changed", False):
            await self.on_dependencies_changed(operation_log=result.operation_log, owner=owner)
            staleness_map = await self.compute_staleness_async()

        return RequirementsImportOutcome(
            result=result,
            staleness_map=staleness_map,
        )


def _keyed_by_local_hash(mount: MountSpec, scheme: str) -> bool:
    """Whether *mount*'s component is its local files' hash, what the background job makes."""
    return scheme == "file" and mount.mode != MountMode.READ_WRITE and mount.pin is None


def _live(task: asyncio.Task[Any]) -> bool:
    """Whether *task* will still end: one left on a loop that has closed never does."""
    return not task.done() and not task.get_loop().is_closed()


def _cell_ids_on_disk(notebook_dir: Path) -> list[str] | None:
    """The cells with an entry file now, or ``None`` if the notebook is not there.

    Read when the sweep runs, not taken from a session: a reused session prunes
    before it reloads, and its cells may predate a checkout that brought one back.
    """
    from strata.notebook.parser import cell_ids_on_disk

    if not (notebook_dir / "notebook.toml").is_file():
        return None
    return cell_ids_on_disk(notebook_dir)


def _store_prune(session: NotebookSession) -> Callable[[], None] | None:
    """What drops the notebook's older cell values, to run in a background thread.

    Only under a server, whose config sets how many to keep; ``strata run`` prunes
    at its own end (``cli._prune_store``), and a test leaves the store alone: ``None``.
    """
    from strata.serving import server_config

    # Read as harness_user reads it: a config without these fields prunes nothing.
    config = server_config()
    if config is None:
        return None
    # 0 keeps every earlier value; the cap, the server's own store's, still holds.
    keep = getattr(config, "notebook_keep_superseded_versions", 0) or None
    max_bytes = getattr(config, "artifact_gc_max_bytes", None) or None
    manager = session.artifact_manager
    if keep is None and max_bytes is None:
        # Nothing to prune, but a crashed run's files still go.
        return manager.remove_dead_runs
    min_idle_seconds = getattr(config, "artifact_gc_min_idle_seconds", 0.0)

    def prune() -> None:
        from strata.notebook.artifact_integration import over_cap_reason
        from strata.notebook.quiesce import NotebookQuiesced

        try:
            result = manager.prune(
                keep,
                min_idle_seconds,
                live_cells=_cell_ids_on_disk(session.path),
                max_bytes=max_bytes,
            )
        except NotebookQuiesced as exc:
            logger.info("Not pruning %s's artifacts: %s", session.path, exc)
            return
        except Exception:
            logger.exception("Pruning %s's artifacts failed", session.path)
            return
        if result["deleted_count"]:
            logger.info(
                "Pruned %d earlier cell value(s), %d bytes, from %s",
                result["deleted_count"],
                result["deleted_bytes"],
                session.path,
            )
        if reason := over_cap_reason(result, max_bytes, min_idle_seconds):
            logger.info(
                "%s's store stays over its %d-byte cap: %s", session.path, max_bytes, reason
            )
        if result["abandoned_runs"]:
            logger.info(
                "Ended %d interrupted run(s) of %s not resumed within a week",
                result["abandoned_runs"],
                session.path,
            )

    return prune


def _run_prunes(prunes: list[tuple[Path, Callable[[], None]]]) -> None:
    """One after another, so a sweep of many notebooks is one store's work at a time."""
    for path, prune in prunes:
        try:
            prune()
        except Exception:
            logger.exception("Pruning %s's artifacts failed", path)


def _session_setting(name: str) -> Any:
    """A ``notebook_*`` session setting from the server's config, or its default."""
    from strata.config import StrataConfig
    from strata.serving import server_config

    default = StrataConfig.model_fields[name].default
    return getattr(server_config(), name, default)


def available_memory_mb() -> int | None:
    """The host's ``MemAvailable`` in MiB, or ``None`` where ``/proc/meminfo`` is absent."""
    try:
        with open("/proc/meminfo", encoding="ascii") as meminfo:
            for line in meminfo:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except FileNotFoundError:
        return None
    return None


class SessionManager:
    """Manages open notebook sessions by ID.

    A session nobody has edited, run or focused for ``notebook_session_ttl_seconds``
    is closed, as are the least recently used beyond ``notebook_max_sessions``, and,
    with ``notebook_session_min_available_mb`` set, idle ones while memory is short.
    A session with a running cell, a soft lock or a quiesce hold is never closed.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = _time.time,
        available_memory_mb: Callable[[], int | None] = available_memory_mb,
    ):
        self._sessions: dict[str, NotebookSession] = {}
        # Each notebook's prune still going, by directory: never two on one store.
        self._prunes: dict[Path, threading.Thread] = {}
        self._prunes_lock = threading.Lock()
        self._clock = clock
        self._available_memory_mb = available_memory_mb
        self._memory_unreadable_logged = False

    def _find_session_by_path(
        self, directory: Path, opened_by: tuple[str, str | None] | None, share_in_tenant: bool
    ) -> NotebookSession | None:
        """Return a live session for *directory* that *opened_by* may be given, if any.

        Only one they opened, or with *share_in_tenant* one anyone in their tenant did.
        """
        target = Path(directory).resolve()
        for session in self._sessions.values():
            theirs = session.opened_by == opened_by
            if share_in_tenant and session.opened_by is not None and opened_by is not None:
                theirs = session.opened_by[1] == opened_by[1]
            if not theirs:
                continue
            try:
                if session.path.resolve() == target:
                    return session
            except FileNotFoundError:
                continue
        return None

    def sessions_on(self, directory: Path) -> list[NotebookSession]:
        """Every live session on *directory*, whoever opened it."""
        target = Path(directory).resolve()
        found = []
        for session in self._sessions.values():
            try:
                if session.path.resolve() == target:
                    found.append(session)
            except FileNotFoundError:
                continue
        return found

    def open_notebook(
        self,
        directory: Path,
        *,
        skip_initial_venv_sync: bool = False,
        defer_initial_venv_sync: bool = False,
        reuse_existing: bool = False,
        opened_by: tuple[str, str | None] | None = None,
        share_in_tenant: bool = False,
        for_reading: bool = False,
        timing: NotebookTimingRecorder | None = None,
    ) -> NotebookSession:
        """Open a notebook directory and return its session.

        Args:
            skip_initial_venv_sync: Reuse an existing venv and only refresh
                lightweight runtime metadata on first open.
            defer_initial_venv_sync: Sync nothing during open: when the environment
                needs a ``uv sync`` or ``renv`` restore, mark it pending for the caller
                to run as an environment job.
            reuse_existing: Return an already-open session for the same path that
                the same ``opened_by`` opened.
            opened_by: ``(principal, tenant)`` of the caller, recorded on a new session.
            share_in_tenant: Let ``reuse_existing`` return a session that anyone in the
                tenant of ``opened_by`` opened.
            for_reading: Change nothing for a caller who may only read: no committed file
                migrated, no environment synced, no process started, nothing pruned, and a
                live session handed out as it is.
            timing: Request timing recorder for internal phases.
        """
        self._evict_stale(making_room=True)

        if reuse_existing:
            existing = self._find_session_by_path(Path(directory), opened_by, share_in_tenant)
            if existing is not None and not existing.owns_its_directory():
                # The notebook was deleted and put back (a re-clone, a re-import): the
                # session's store is gone, and reloading it fails every open of the path.
                self.close_session(existing.id, reason="deleted")
                existing = None
            if existing is not None:
                if for_reading or existing._has_active_execution():
                    existing.touch()
                    return existing
                if existing.has_active_environment_mutation():
                    # Not marked pending: the mutation blocks cells itself, and one past
                    # its last refresh, or that fails, would leave the mark behind.
                    existing.touch()
                    return existing
                # A reused session may have been open for days; prune as a fresh open does.
                self._start_prunes([existing])
                if timing is None:
                    existing.reload()
                else:
                    with timing.phase("session_reload"):
                        existing.reload()
                # No interpreter means the sync raised on open. Refreshing would make cells
                # runnable on whatever .venv holds; syncing again keeps the failure visible.
                unprepared, existing.opened_for_reading = existing.opened_for_reading, False
                if existing.venv_python is None or unprepared:
                    phase, prepare = "session_env_sync", existing.ensure_venv_synced
                else:
                    phase, prepare = "session_env_refresh", existing.refresh_environment_runtime
                if defer_initial_venv_sync and (
                    phase == "session_env_sync"
                    or not existing.backend.python_executable().exists()
                    or existing._renv_restore_due() is not None
                ):
                    existing.mark_environment_pending()
                    existing.touch()
                    return existing
                try:
                    if timing is None:
                        prepare()
                    else:
                        with timing.phase(phase):
                            prepare()
                except Exception as e:
                    logger.warning("Failed to refresh existing notebook runtime: %s", e)
                # Re-check renv.lock on every reopen (cheap when unchanged), or a lockfile
                # changed while the session was cached runs against the old R library.
                try:
                    if timing is None:
                        existing.ensure_renv_synced()
                    else:
                        with timing.phase("session_renv_sync"):
                            existing.ensure_renv_synced()
                except Exception as e:
                    logger.warning("Failed to re-sync renv for existing session: %s", e)
                existing.touch()
                return existing

        if timing is None:
            notebook_state = parse_notebook(Path(directory), migrate=not for_reading)
        else:
            with timing.phase("session_parse"):
                notebook_state = parse_notebook(Path(directory), migrate=not for_reading)
        # The caller fetches secrets with ``refresh_secrets_async``, off the event loop.
        session = NotebookSession(notebook_state, Path(directory), fetch_secrets=False)
        session.opened_for_reading = for_reading
        if not for_reading:
            self._start_prunes([session])

        # A fresh notebook may already have a synced .venv from create_notebook(), so
        # refresh runtime metadata instead of a second uv sync.
        try:
            if for_reading:
                # What the last sync left, read only where there is one.
                session.refresh_environment_runtime(sync_missing=False)
            elif defer_initial_venv_sync:
                session.mark_environment_pending()
            elif skip_initial_venv_sync:
                if timing is None:
                    session.refresh_environment_runtime()
                else:
                    with timing.phase("session_env_refresh"):
                        session.refresh_environment_runtime()
            else:
                if timing is None:
                    session.ensure_venv_synced()
                else:
                    with timing.phase("session_env_sync"):
                        session.ensure_venv_synced()
        except Exception as e:
            # The notebook still opens; it just can't execute cells.
            logger.warning("Failed to sync venv: %s", e)

        # No-op without ``renv.lock``. A failed R sync doesn't block opening. Deferred,
        # the environment job restores it.
        if not defer_initial_venv_sync and not for_reading:
            try:
                if timing is None:
                    session.ensure_renv_synced()
                else:
                    with timing.phase("session_renv_sync"):
                        session.ensure_renv_synced()
            except Exception as e:
                logger.warning("Failed to sync renv: %s", e)

        try:
            if session._should_start_warm_pool():
                if timing is None:
                    session.warm_pool = session._python_warm_pool()
                    # Don't block notebook open.
                    import asyncio

                    try:
                        task = asyncio.get_running_loop().create_task(session.warm_pool.start())
                        session.warm_pool.track_background_task(task)
                    except RuntimeError:
                        pass  # No running loop; pool stays cold until first acquire
                else:
                    with timing.phase("session_warm_pool"):
                        session.warm_pool = session._python_warm_pool()
                        # Don't block notebook open.
                        import asyncio

                        try:
                            task = asyncio.get_running_loop().create_task(session.warm_pool.start())
                            session.warm_pool.track_background_task(task)
                        except RuntimeError:
                            pass  # No running loop; pool stays cold until first acquire
        except Exception as e:
            logger.warning("Failed to initialize warm pool: %s", e)

        # Only for notebooks that contain R cells.
        try:
            session.start_r_pool_background()
        except Exception as e:
            logger.warning("Failed to initialize R warm pool: %s", e)

        try:
            if timing is None:
                session.compute_staleness()
            else:
                with timing.phase("session_staleness"):
                    session.compute_staleness()
        except BaseException:
            # Never registered, so no close_session would release its pools and stores.
            for pool in (session.warm_pool, session.r_warm_pool):
                if pool is not None:
                    pool.shutdown_nowait()
            session.artifact_manager.close()
            raise

        session.opened_by = opened_by
        session.activity_clock = self._clock
        session.touch()
        self._sessions[session.id] = session
        return session

    def get_session(self, session_id: str) -> NotebookSession | None:
        """Get a session by ID, or None. A lookup is not activity; callers touch."""
        return self._sessions.get(session_id)

    def _closable(self, session: NotebookSession) -> bool:
        """Whether closing *session* now loses nothing but its warm processes."""
        from strata.notebook.presence import lock_window_seconds
        from strata.notebook.quiesce import execution_block

        if session._has_active_execution() or session.has_active_environment_mutation():
            return False
        if session.presence.holds_lock(lock_window_seconds()):
            return False
        return execution_block(session.path) is None

    def _least_recently_used(self) -> str | None:
        """The closable session with the oldest activity, if any."""
        closable = [s for s in self._sessions.values() if self._closable(s)]
        if not closable:
            return None
        return min(closable, key=lambda s: s.last_accessed).id

    def _evict_stale(self, *, making_room: bool = False) -> None:
        """Close idle sessions, then the least recently used beyond the maximum.

        With *making_room*, one under the maximum, for the session about to open.
        """
        now = self._clock()
        ttl = _session_setting("notebook_session_ttl_seconds")
        for sid, session in list(self._sessions.items()):
            if session._has_active_execution():
                # Idleness starts when the run ends, not when it was asked for.
                session.touch()
            elif now - session.last_accessed > ttl and self._closable(session):
                logger.info("Closing session %s: idle for %ds", sid, now - session.last_accessed)
                self.close_session(sid, reason="idle")

        limit = _session_setting("notebook_max_sessions") - (1 if making_room else 0)
        while len(self._sessions) > limit:
            oldest_id = self._least_recently_used()
            if oldest_id is None:
                logger.warning(
                    "Session limit exceeded (%d) but every session is busy", len(self._sessions)
                )
                break
            logger.info("Closing session %s: over the limit of %d", oldest_id, limit)
            self.close_session(oldest_id, reason="session_limit")

    async def relieve_memory_pressure(self) -> None:
        """Close the least recently used idle sessions while memory is below the floor."""
        floor = _session_setting("notebook_session_min_available_mb")
        if floor is None:
            return
        while True:
            available = await asyncio.to_thread(self._available_memory_mb)
            if available is None:
                if not self._memory_unreadable_logged:
                    self._memory_unreadable_logged = True
                    logger.warning(
                        "notebook_session_min_available_mb is set, but this host has no "
                        "/proc/meminfo; sessions are not closed for memory"
                    )
                return
            if available >= floor:
                return
            victim = self._least_recently_used()
            if victim is None:
                logger.warning(
                    "Available memory %d MB is below %d MB and no session is idle",
                    available,
                    floor,
                )
                return
            logger.info("Closing session %s: available memory %d MB", victim, available)
            # Wait for its processes to exit, so the next reading sees the memory back.
            await asyncio.gather(
                *self.close_session(victim, reason="memory"), return_exceptions=True
            )

    def _start_prunes(self, sessions: list[NotebookSession]) -> threading.Thread | None:
        """Prune the stores of *sessions*' notebooks in one background thread, skipping a
        notebook whose prune is still going. Returns the thread, if one started."""
        with self._prunes_lock:
            self._prunes = {p: t for p, t in self._prunes.items() if t.is_alive()}
            due: list[tuple[Path, Callable[[], None]]] = []
            for session in sessions:
                path = session.path.resolve()
                if path in self._prunes or any(path == p for p, _ in due):
                    continue
                prune = _store_prune(session)
                if prune is not None:
                    due.append((path, prune))
            if not due:
                return None
            thread = threading.Thread(
                target=_run_prunes, args=(due,), name="notebook-artifact-prune", daemon=True
            )
            for path, _ in due:
                self._prunes[path] = thread
            thread.start()
            return thread

    def prune_stores(self) -> threading.Thread | None:
        """Prune each open notebook's store as an open does: the server's timed sweep.

        Once per notebook, whoever opened it, one notebook after another. Not one with a
        cell running in any session on it: a prune keeps each output's current value and
        what was used lately, so one beside a run is safe, but a sweep stays off a busy
        notebook's disk. Returns the thread, if one started.
        """
        due = []
        for session in list(self._sessions.values()):
            # A notebook deleted while open has no store to prune.
            if not session.path.is_dir():
                continue
            if any(s._has_active_execution() for s in self.sessions_on(session.path)):
                continue
            due.append(session)
        return self._start_prunes(due)

    async def sweep(self) -> None:
        """The periodic pass: idle, over-limit and memory-pressure closes."""
        self._evict_stale()
        await self.relieve_memory_pressure()

    def close_session(
        self, session_id: str, *, reason: SessionClosedReason = "closed"
    ) -> list[asyncio.Task]:
        """Close a session, tell its clients why, and release its warm processes.

        Returns the tasks still finishing that (the notice, the pool drains).
        """
        session = self._sessions.pop(session_id, None)
        if session is None:
            return []
        session.closed = True
        from strata.notebook import prewarm

        prewarm.forget_session(session_id)
        # Local import: ws imports this.
        from strata.notebook.ws import end_session_clients, forget_notebook_execution_state

        tasks: list[asyncio.Task] = []
        # Before the forget below: the notice takes the session's next sequence.
        notice = end_session_clients(session_id, reason)
        if notice is not None:
            tasks.append(notice)
        # The outbound sequence counter outlives a disconnect, and this is every way a
        # session ends (delete and close routes, the sweep).
        forget_notebook_execution_state(session_id)
        try:
            for pool in (session.warm_pool, session.r_warm_pool):
                if pool is None:
                    continue
                drain = getattr(pool, "drain", None)
                shutdown_nowait = getattr(pool, "shutdown_nowait", None)
                try:
                    if callable(drain):
                        tasks.append(asyncio.get_running_loop().create_task(drain()))
                except RuntimeError:
                    if callable(shutdown_nowait):
                        shutdown_nowait()
                else:
                    if not callable(drain) and callable(shutdown_nowait):
                        shutdown_nowait()
        finally:
            # Or SQLite keeps the notebook's database open, and Windows refuses to
            # delete it.
            session.artifact_manager.close()
        return tasks

    def list_sessions(self) -> list[str]:
        """List all open session IDs."""
        return list(self._sessions.keys())
