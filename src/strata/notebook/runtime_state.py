"""Persistent per-notebook runtime state in ``.strata/runtime.json`` (gitignored).

Anything that changes on every run or sync (display outputs, per-cell
provenance, the last ``uv sync``) lives here so ``notebook.toml`` stays stable
under version control.
"""

from __future__ import annotations

import json
import math
import os
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from strata.notebook.quiesce import refuses_while_held

SCHEMA_VERSION = 1
_RUNTIME_FILENAME = "runtime.json"

# Profiling needs the sequence (a cache hit credits the last uncached duration
# before it), but this file is rewritten on every execution, so keep it short.
MAX_EXECUTION_SAMPLES = 50


@dataclass
class CellRuntime:
    """Per-cell runtime state: execution provenance and display outputs."""

    last_provenance_hash: str | None = None
    last_source_hash: str | None = None
    last_env_hash: str | None = None
    # What the key was built from, to explain a later change. Versioned by its own
    # ``parts_schema``, apart from the hash above.
    last_key_parts: dict[str, Any] | None = None
    # A language's own cache identity (a SQL cell's connection, a prompt
    # cell's model). The generic triplet above misses it, so a reopen comparing
    # only that would wrongly call the cell ready.
    last_reopen_identity: str | None = None
    # Last failure and the source hash it applies to, so a later process
    # (offline CLI, reopen) can read it without re-running.
    last_error: str | None = None
    last_error_full: str | None = None
    last_error_source_hash: str | None = None
    # What the last run read without declaring it, as the cell shows it (``run_diagnostics``).
    run_diagnostics: list[dict[str, Any]] = field(default_factory=list)
    # And the stat of each undeclared path that run read, as it left it.
    read_fingerprints: dict[str, list[int]] = field(default_factory=dict)
    # A scratchpad's: what its run under ``unsaved_key`` kept but could not serialize.
    unsaved_outputs: dict[str, str] = field(default_factory=dict)
    unsaved_key: str | None = None
    # A scratchpad cell's outputs that shared a mutable object, ``[a, b, type]``: a cell
    # reading both is told they are copies there.
    shared_outputs: list[list[str]] = field(default_factory=list)
    display_outputs: list[dict[str, Any]] = field(default_factory=list)
    display: dict[str, Any] | None = None
    test_result: dict[str, Any] | None = None
    # Widget control values by variable name: runtime state, so a slider drag
    # does not churn ``notebook.toml``.
    widget_values: dict[str, Any] = field(default_factory=dict)
    # Recent ``{duration_ms, cache_hit}`` timings, oldest first, capped at
    # ``MAX_EXECUTION_SAMPLES``; persisted so cache savings survive a restart.
    execution_samples: list[dict[str, Any]] = field(default_factory=list)
    # Token of the loop cell's latest run, recorded before iteration 0 so a run that
    # stores no step still marks the older run's steps as left over.
    loop_run: str | None = None
    # What the inputs weighed when the cell last started, ``{machine, inputs}``.
    inputs: dict[str, Any] | None = None
    # A yes to a large read, ``{machine: input fingerprint}``: the same inputs on that
    # machine do not ask again (``read_confirm``).
    read_approvals: dict[str, str] = field(default_factory=dict)
    # The worker the last run went to and how, which the cell's header shows.
    remote_worker: str | None = None
    remote_transport: str | None = None

    def __post_init__(self) -> None:
        # Older builds persisted NaN/inf control values, which the open payload
        # cannot carry; such a control falls back to its default.
        self.widget_values = {
            name: value
            for name, value in self.widget_values.items()
            if not (isinstance(value, float) and not math.isfinite(value))
        }

    def is_empty(self) -> bool:
        """Whether this entry carries no state; empty entries are stripped on save."""
        return not (
            self.last_provenance_hash
            or self.last_source_hash
            or self.last_env_hash
            or self.last_key_parts
            or self.last_reopen_identity
            or self.last_error
            or self.run_diagnostics
            or self.read_fingerprints
            or self.unsaved_outputs
            or self.shared_outputs
            or self.display_outputs
            or self.display
            or self.test_result
            or self.widget_values
            or self.execution_samples
            or self.loop_run
            or self.inputs
            or self.read_approvals
            or self.remote_worker
            or self.remote_transport
        )


@dataclass
class EnvironmentRuntime:
    """Snapshot of the notebook's runtime environment after a ``uv sync``.

    All fields default to empty, so missing keys read back as a well-formed value.
    """

    requested_python_version: str = ""
    runtime_python_version: str = ""
    lockfile_hash: str = ""
    python_version: str = ""
    package_count: int = 0
    declared_package_count: int = 0
    resolved_package_count: int = 0
    has_lockfile: bool = False
    last_synced_at: int = 0
    # The lockfile hash a ``uv sync`` actually realized. It differs from
    # ``lockfile_hash`` (what was on disk) when a sync failed and the old venv
    # was kept, so a cell would run in one env while provenance claims another.
    # Empty until a sync succeeds.
    synced_lockfile_hash: str = ""


@dataclass
class RRuntime:
    """Snapshot of the notebook's R runtime after ``renv::restore()``.

    ``lock_hash`` / ``r_version`` / ``last_synced_at`` describe the last
    successful sync and survive a failed re-sync. ``sync_error`` is the latest
    attempt's error, cleared on success. ``has_lockfile`` is not stored: it is
    derived from disk at serialization time.
    """

    lock_hash: str = ""
    r_version: str = ""
    last_synced_at: int = 0
    sync_error: str = ""


@dataclass
class RuntimeState:
    """Root of ``.strata/runtime.json``: keyed cells plus environment snapshots."""

    schema_version: int = SCHEMA_VERSION
    cells: dict[str, CellRuntime] = field(default_factory=dict)
    environment: EnvironmentRuntime = field(default_factory=EnvironmentRuntime)
    r: RRuntime = field(default_factory=RRuntime)

    def get_or_create_cell(self, cell_id: str) -> CellRuntime:
        """Return the per-cell entry, creating it on demand."""
        if cell_id not in self.cells:
            self.cells[cell_id] = CellRuntime()
        return self.cells[cell_id]

    def prune_cell(self, cell_id: str) -> None:
        """Remove a per-cell entry (when the cell is deleted)."""
        self.cells.pop(cell_id, None)


def runtime_state_path(notebook_dir: Path) -> Path:
    return Path(notebook_dir) / ".strata" / _RUNTIME_FILENAME


def load_runtime_state(notebook_dir: Path) -> RuntimeState:
    """Return the runtime-state document, or a fresh empty one.

    A missing or unparseable file yields an empty ``RuntimeState``: runtime data
    is not authoritative and must not stop a notebook opening. A schema mismatch
    raises from the dataclass constructor.
    """
    path = runtime_state_path(notebook_dir)
    if not path.exists():
        return RuntimeState()
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (ValueError, OSError):
        return RuntimeState()
    return RuntimeState(
        schema_version=data.get("schema_version", SCHEMA_VERSION),
        cells={cid: CellRuntime(**entry) for cid, entry in data.get("cells", {}).items()},
        environment=EnvironmentRuntime(**data.get("environment", {})),
        r=RRuntime(**data.get("r", {})),
    )


@refuses_while_held
def save_runtime_state(notebook_dir: Path, state: RuntimeState) -> None:
    """Atomically persist the runtime-state document."""
    path = runtime_state_path(notebook_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    state.cells = {cid: entry for cid, entry in state.cells.items() if not entry.is_empty()}
    state.schema_version = SCHEMA_VERSION

    fd, tmp_name = tempfile.mkstemp(
        prefix=path.name + ".",
        suffix=".tmp",
        dir=path.parent,
    )
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        # dumps, not dump: from 3.13 dumps indents in C, and dump always streams in Python.
        f.write(json.dumps(asdict(state), indent=2, sort_keys=True))
    os.replace(tmp_name, path)


def persist_cell_provenance(
    notebook_dir: Path,
    cell_id: str,
    *,
    last_provenance_hash: str | None,
    last_source_hash: str | None,
    last_env_hash: str | None,
    last_reopen_identity: str | None = None,
    last_key_parts: dict[str, Any] | None = None,
) -> None:
    """Persist the last successful execution provenance for a cell.

    Lets ``compute_staleness`` tell ``STALE`` from ``IDLE`` after the cell's
    canonical artifact has been evicted.
    """
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.last_provenance_hash = last_provenance_hash or None
    entry.last_source_hash = last_source_hash or None
    entry.last_env_hash = last_env_hash or None
    entry.last_reopen_identity = last_reopen_identity
    entry.last_key_parts = last_key_parts
    save_runtime_state(notebook_dir, state)


def persist_cell_error(
    notebook_dir: Path,
    cell_id: str,
    *,
    error: str | None,
    error_full: str | None,
    source_hash: str | None,
) -> None:
    """Record (or clear) what a cell's last run failed with.

    Stored with the source hash it happened at, so the error is dropped once the
    source changes.
    """
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.last_error = error or None
    entry.last_error_full = error_full if error else None
    entry.last_error_source_hash = source_hash if error else None
    save_runtime_state(notebook_dir, state)


def persist_cell_unsaved(
    notebook_dir: Path, cell_id: str, key: str | None, outputs: dict[str, str]
) -> None:
    """Record (or clear) what a scratchpad cell's run under *key* could not serialize."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.unsaved_outputs = outputs
    entry.unsaved_key = key if outputs else None
    save_runtime_state(notebook_dir, state)


def persist_cell_run_diagnostics(
    notebook_dir: Path,
    cell_id: str,
    diagnostics: list[dict[str, Any]],
    fingerprints: dict[str, list[int]],
    shared_outputs: list[list[str]],
) -> None:
    """Record (or clear) what a cell's last run read without declaring it, and which of
    its outputs shared an object."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.run_diagnostics = diagnostics
    entry.read_fingerprints = fingerprints
    entry.shared_outputs = shared_outputs
    save_runtime_state(notebook_dir, state)


def persist_environment_synced_lockfile_hash(notebook_dir: Path, lockfile_hash: str) -> None:
    """Record the lockfile a successful ``uv sync`` actually installed.

    Kept apart from the rest of the environment snapshot, which records what is
    declared on disk and is written unconditionally: when the two disagree, the
    venv does not match the lockfile provenance is computed from.
    """
    state = load_runtime_state(notebook_dir)
    if state.environment.synced_lockfile_hash == lockfile_hash:
        # The common reopen case. A rewrite costs a full serialize and widens
        # the window for clobbering a concurrent execution's write.
        return
    state.environment.synced_lockfile_hash = lockfile_hash
    save_runtime_state(notebook_dir, state)


def persist_cell_execution_sample(
    notebook_dir: Path,
    cell_id: str,
    *,
    duration_ms: float | None,
    cache_hit: bool,
    from_team: bool = False,
    team_principal: str | None = None,
    team_saved_ms: int = 0,
    team_promotion: str | None = None,
    hit_run_ms: int = 0,
) -> None:
    """Append one execution timing to a cell's persisted history.

    Feeds the profiling summary's cache-savings figure across restarts. Trimmed
    to the newest ``MAX_EXECUTION_SAMPLES`` since the file is rewritten every run.
    ``team_principal`` / ``team_saved_ms`` are set only for shared-store hits and
    must be stored: the reader never ran the cell, so there is no local run to
    price the hit against.
    """
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    sample: dict[str, Any] = {
        "duration_ms": None if duration_ms is None else float(duration_ms),
        "cache_hit": bool(cache_hit),
        # When, so a scratchpad can tell an idle cell from one in use.
        "at": time.time(),
    }
    # Only for a team hit, so ordinary runs do not grow dead keys.
    if from_team:
        sample["from_team"] = True
    if team_principal:
        sample["team_principal"] = team_principal
    if team_saved_ms:
        sample["team_saved_ms"] = int(team_saved_ms)
    if team_promotion:
        sample["team_promotion"] = team_promotion
    if hit_run_ms:
        sample["hit_run_ms"] = int(hit_run_ms)
    entry.execution_samples = [*entry.execution_samples, sample][-MAX_EXECUTION_SAMPLES:]
    save_runtime_state(notebook_dir, state)


def how_last_got(samples: list[dict[str, Any]]) -> tuple[bool, int] | None:
    """``(cache_hit, ms)`` for a cell's latest sample: what a hit saved, or what a run took.

    A hit prices as ``NotebookSession.last_hit_saved_ms`` does, and saved nothing when it took
    longer to load than the run did, the badge's rule. ``None`` with no timed sample.
    """
    last_run_ms = 0
    saved_ms = 0
    for sample in samples:
        duration_ms = sample.get("duration_ms")
        if sample.get("cache_hit"):
            saved_ms = sample.get("team_saved_ms") or sample.get("hit_run_ms") or last_run_ms
        elif duration_ms is not None:
            saved_ms = last_run_ms = int(duration_ms)
    if not samples:
        return None
    latest = samples[-1]
    latest_ms = latest.get("duration_ms")
    if latest.get("cache_hit"):
        return True, int(saved_ms) if saved_ms >= (latest_ms or 0) else 0
    return None if latest_ms is None else (False, int(latest_ms))


def persist_cell_widget_values(
    notebook_dir: Path,
    cell_id: str,
    values: dict[str, Any],
) -> dict[str, Any]:
    """Merge *values* into a widget cell's persisted control values; return the merged map.

    Only the named controls change.
    """
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.widget_values = {**entry.widget_values, **values}
    save_runtime_state(notebook_dir, state)
    return dict(entry.widget_values)


def persist_cell_loop_run(notebook_dir: Path, cell_id: str, loop_run: str | None) -> None:
    """Record that a run of loop cell *cell_id* started under token *loop_run*; ``None`` clears."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    if entry.loop_run == loop_run:
        return
    entry.loop_run = loop_run
    save_runtime_state(notebook_dir, state)


def persist_cell_inputs(notebook_dir: Path, cell_id: str, inputs: dict[str, Any] | None) -> None:
    """Record what *cell_id*'s inputs weighed when it last started; ``None`` clears."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.inputs = inputs
    save_runtime_state(notebook_dir, state)


def persist_cell_remote(
    notebook_dir: Path, cell_id: str, worker: str | None, transport: str | None
) -> None:
    """Record the worker *cell_id*'s last run went to and its transport; ``None`` clears."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.remote_worker = worker
    entry.remote_transport = transport
    save_runtime_state(notebook_dir, state)


def persist_read_approval(notebook_dir: Path, cell_id: str, machine: str, fingerprint: str) -> None:
    """Remember a yes to *cell_id*'s large read of these inputs on *machine*."""
    state = load_runtime_state(notebook_dir)
    state.get_or_create_cell(cell_id).read_approvals[machine] = fingerprint
    save_runtime_state(notebook_dir, state)


def persist_cell_test_result(
    notebook_dir: Path,
    cell_id: str,
    test_result: dict[str, Any] | None,
) -> None:
    """Persist a cell's last unit-test result; ``None`` clears it."""
    state = load_runtime_state(notebook_dir)
    entry = state.get_or_create_cell(cell_id)
    entry.test_result = test_result or None
    save_runtime_state(notebook_dir, state)


def migrate_from_legacy_notebook_toml(
    notebook_dir: Path,
    toml_data: dict[str, Any],
) -> bool:
    """Move legacy runtime fields out of notebook.toml into ``runtime.json``.

    Migrates per-cell ``display_outputs`` / ``display`` and the ``[environment]``
    section. Returns ``True`` when anything moved, so the caller rewrites
    notebook.toml. Idempotent.
    """
    state = load_runtime_state(notebook_dir)
    migrated = False

    legacy_artifacts = toml_data.get("artifacts")
    if isinstance(legacy_artifacts, dict):
        for cell_id, cell_artifacts in legacy_artifacts.items():
            if not isinstance(cell_artifacts, dict):
                continue
            entry = state.get_or_create_cell(cell_id)
            raw_outputs = cell_artifacts.get("display_outputs")
            if isinstance(raw_outputs, list) and not entry.display_outputs:
                cleaned = [dict(output) for output in raw_outputs if isinstance(output, dict)]
                if cleaned:
                    entry.display_outputs = cleaned
                    migrated = True
            raw_display = cell_artifacts.get("display")
            if isinstance(raw_display, dict) and raw_display and entry.display is None:
                entry.display = dict(raw_display)
                migrated = True

    legacy_environment = toml_data.get("environment")
    if isinstance(legacy_environment, dict) and legacy_environment:
        if state.environment == EnvironmentRuntime():
            state.environment = EnvironmentRuntime(**legacy_environment)
            migrated = True

    if migrated:
        save_runtime_state(notebook_dir, state)

    return migrated
