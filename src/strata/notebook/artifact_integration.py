"""Bridge between notebook execution and the Strata artifact store.

Artifact ids::

    Regular cell output: nb_{notebook_id}_cell_{cell_id}_var_{variable_name}
    Loop iteration:      nb_{notebook_id}_cell_{cell_id}_var_{variable_name}@iter={k}
    Run placeholder:     nb_{notebook_id}_run_{cell_id}[@variant={name}]

The ``@iter={k}`` suffix lets downstream cells, the inspector and
``@loop start_from=<cell>@iter=<k>`` address one iteration by name.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import threading
import uuid
from collections.abc import Callable, Collection, Generator, Mapping
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from vestigo.build_store import BuildStore
from vestigo.file_modes import private_dir
from vestigo.provenance import TransformSpec
from vestigo.releases import ReleaseStore
from vestigo.sql_backend import SqlDialect
from vestigo.store import ArtifactStore, GcResult, StagedVersion

from strata.artifact.graph import cell_definition, link_reconstructed
from strata.artifact.retention import requirements
from strata.artifact.upgrades import complete_upgrade
from strata.auth.principal import get_principal
from strata.notebook.cell_paths.context import HeldBytesGone
from strata.notebook.file_clone import clone_reader
from strata.notebook.models import ArtifactInfo
from strata.notebook.quiesce import assert_writable
from strata.notebook.run_dirs import HeldRun, dead_run, run_names

if TYPE_CHECKING:
    from vestigo.store import ArtifactVersion

    from strata.notebook.executor_host import ExecutorHost


# What a copy holds of a blob at once, whatever the blob's size.
BLOB_COPY_CHUNK_BYTES = 1024 * 1024

# A cell run creates and finalizes its outputs in one pass, and no build runner writes
# here, so a ``building`` row this old was left by a crash.
_ABANDONED_BUILD_SECONDS = 3600.0
# An interrupted run stays resumable this long after its lease lapsed. Only a run of the
# same computation resumes it, so after an edit it is resumed only if the edit is undone;
# past this its newest checkpoint is no longer kept for it.
_ABANDONED_RUN_SECONDS = 7 * 24 * 3600.0
# A removed cell's values go once idle this long: a checkout of a branch without the
# cell must not cost its results on the next open.
_REMOVED_CELL_SECONDS = 30 * 24 * 3600.0


class _Default(Enum):
    CALLER = "caller"


def caller_principal_id() -> str | None:
    """The id of the member a run is for: set in service mode, ``None`` in personal mode.

    A run is a task the triggering request created, which copies that request's
    context, so this is the member who asked even after their request has returned.
    """
    principal = get_principal()
    return principal.id if principal is not None else None


class PruneResult(GcResult):
    """What :meth:`NotebookArtifactManager.prune` did: the sweeps and the runs it failed."""

    abandoned_runs: int


def over_cap_reason(result: GcResult, max_bytes: int | None, min_idle_seconds: float) -> str:
    """Why a sweep to *max_bytes* left the store over it; ``""`` when it did not."""
    left = result["store_bytes"] - result["deleted_bytes"]
    if not max_bytes or left <= max_bytes:
        return ""
    if result["current_bytes"] > max_bytes:
        return "the results it must keep (current, named, pinned or published) fill it alone"
    # Only when their going would bring it under: otherwise something else holds it.
    if result["recent_bytes"] and left - result["recent_bytes"] <= max_bytes:
        return (
            f"{result['recent_bytes']} bytes of earlier results were used in the last "
            f"{min_idle_seconds:g} s (STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS) and go once idle"
        )
    return "what stays over it is values no sweep takes yet, such as a failed run's"


# Run directories beside the blobs, under the store's directory.
RUNS_DIR = "runs"


def _link_reader(source: Any, path: Path) -> bool:
    """Hard-link *path* to the plain file *source* reads; ``False``, leaving no file, where
    that cannot be done (another filesystem, a store not on disk)."""
    if not (isinstance(source, io.BufferedReader) and isinstance(source.raw, io.FileIO)):
        return False
    name = source.raw.name
    if not isinstance(name, str):
        return False  # opened from a descriptor: no name to link
    try:
        os.link(name, path)
    except OSError:
        return False
    # Linked by name: the name must still be the file opened.
    opened, linked = os.fstat(source.fileno()), os.lstat(path)
    if (opened.st_dev, opened.st_ino) != (linked.st_dev, linked.st_ino):
        path.unlink()
        return False
    return True


@dataclass(frozen=True)
class RunFile:
    """A finished output file this process owns, checked and hashed (``open_run_file``):
    staging renames it into the store rather than reading it again."""

    path: Path
    byte_size: int
    # ``None``: hashed once in the store (``hash_blob``), off the run's path.
    content_sha256: str | None
    # (inode, size, mtime_ns, ctime_ns) when hashed: Linux reuses a freed inode
    identity: tuple[int, int, int, int]


@dataclass(frozen=True)
class StoredBytes:
    """A stored version's bytes, which a run found its output equal to: staged as the new
    version's without a second copy (``ArtifactStore.copy_blob``, #1876)."""

    artifact_id: str
    version: int
    byte_size: int
    content_sha256: str


def _held_ids(host: ExecutorHost, cell_id: str, var_name: str) -> tuple[str | None, str]:
    """The uri *cell_id* points *var_name* at, if any, and its plain artifact id."""
    cell = host.notebook_state.get_cell(cell_id)
    uri = cell.artifact_uris.get(var_name) if cell is not None else None
    return uri, host.get_artifact_manager().cell_artifact_id(cell_id, var_name)


def held_version(host: ExecutorHost, cell_id: str, var_name: str) -> ArtifactVersion | None:
    """The version *cell_id* holds for *var_name* now, if it has one: the one it points
    at, or before anything set that (a session that has run nothing yet), its newest."""
    store = host.get_artifact_manager().artifact_store
    uri, plain = _held_ids(host, cell_id, var_name)
    if uri is None:
        return store.get_latest_version(plain)
    try:
        ref = host.parse_artifact_uri(uri)
    except ValueError:
        return None
    return store.get_artifact(*ref)


def held_digests(
    host: ExecutorHost, cell_id: str, names: Collection[str]
) -> dict[str, dict[str, Any]]:
    """The version *cell_id* holds for each of *names*, with its digest and size, for its
    run to drop an output equal to it (``serializer.drop_if_stored``) and staging to keep
    those bytes for the new version (``held_bytes``). A version with no recorded digest
    is left out: hashing it here would cost what is saved."""
    known: dict[str, dict[str, Any]] = {}
    for name in names:
        held = held_version(host, cell_id, name)
        if (
            held is not None
            and held.state in ("ready", "superseded")
            and held.content_sha256
            and held.byte_size is not None
        ):
            known[name] = {
                "artifact": held.id,
                "version": held.version,
                "sha256": held.content_sha256,
                "bytes": held.byte_size,
            }
    return known


def held_bytes(host: ExecutorHost, cell_id: str, var_name: str, output: Any) -> StoredBytes | None:
    """The bytes the run of *cell_id* reported *var_name*'s output equal to and left no
    file for (``serializer.drop_if_stored``): the version it was named, whatever the cell
    points at since. Only a version of the cell's own output, so a run cannot take
    another's bytes; the store checks the digest against the version's before keeping
    them again (``copy_blob``). ``None`` when the run reported none, or one it may not."""
    unchanged = output.get("unchanged") if isinstance(output, dict) else None
    if not isinstance(unchanged, dict):
        return None
    artifact_id, version = unchanged.get("artifact"), unchanged.get("version")
    digest = unchanged.get("sha256")
    if not (isinstance(version, int) and isinstance(digest, str)):
        return None
    uri, plain = _held_ids(host, cell_id, var_name)
    owned = {plain}
    if uri is not None:
        # Not an artifact uri: the plain id alone is the cell's own output.
        with contextlib.suppress(ValueError):
            owned.add(host.parse_artifact_uri(uri)[0])
    if artifact_id not in owned:
        return None
    held = host.get_artifact_manager().artifact_store.get_artifact(artifact_id, version)
    if held is None or held.byte_size is None:
        return None
    return StoredBytes(held.id, held.version, held.byte_size, digest)


def file_identity(info: os.stat_result) -> tuple[int, int, int, int]:
    return (info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def run_file(directory: Path, name: str, *, hashed: bool = True) -> RunFile:
    """*name* in a run directory, checked as ``read_run_file`` checks it, and hashed
    unless *hashed* is off (then it is hashed in the store, off the run's path)."""
    from strata.notebook.harness_user import open_run_file

    with open_run_file(directory, name) as f:
        digest = hashlib.sha256()
        while hashed and (chunk := f.read(BLOB_COPY_CHUNK_BYTES)):
            digest.update(chunk)
        # As ``_adopt`` reads it: Windows' fstat and lstat disagree on the times.
        info = os.lstat(directory / name)
    return RunFile(
        directory / name,
        info.st_size,
        digest.hexdigest() if hashed else None,
        file_identity(info),
    )


def copied_run_file(directory: Path, name: str, target: Path) -> RunFile:
    """*name* in a run directory another user writes, copied to *target* and hashed in
    one pass: the copy is this process's, so the store can take it by rename."""
    from strata.notebook.harness_user import open_run_file

    digest = hashlib.sha256()
    with open_run_file(directory, name) as source, target.open("xb") as copy:
        while chunk := source.read(BLOB_COPY_CHUNK_BYTES):
            digest.update(chunk)
            copy.write(chunk)
    info = os.lstat(target)
    return RunFile(target, info.st_size, digest.hexdigest(), file_identity(info))


def _adopt(store: ArtifactStore, artifact_id: str, version: int, run_file: RunFile) -> None:
    """Rename *run_file* into the store, if it is still the file that was hashed.

    Not flushed here: every finalize flushes what it makes ready (``sync_blobs``).
    """
    from strata.notebook.harness_user import UnsafeRunFile

    info = os.lstat(run_file.path)
    if (
        file_identity(info) != run_file.identity
        or info.st_nlink != 1
        or not os.path.isfile(run_file.path)
    ):
        raise UnsafeRunFile(f"{run_file.path.name} changed after the run ended")
    store.adopt_blob_file(artifact_id, version, run_file.path, durable=False)


def hash_blob(store: ArtifactStore, artifact_id: str, version: int) -> str:
    """The sha256 of a stored blob: bookkeeping, not a use of it (``blob_digest``)."""
    digest = store.blob_digest(artifact_id, version)
    if digest is None:
        raise ValueError(f"No bytes stored for {artifact_id}@v={version}")
    return digest


def stored_copy(manager: Any, ref: tuple[str, int], path: Path, digest: str | None) -> RunFile:
    """A copy of stored version *ref* at *path*, for the store to take by rename. Its
    digest is *digest*, the version's, when known."""
    manager.copy_ready_blob(*ref, path)
    if digest is None:
        return run_file(path.parent, path.name)
    info = os.lstat(path)
    return RunFile(path, info.st_size, digest, file_identity(info))


# Beside the store, in a notebook's ``.strata/``: the session's shared inputs.
SHARED_INPUTS_DIR = "shared_inputs"


class SharedInputs:
    """A session's one read-only copy of each input version a harness user reads.

    A held run directory under *parent* (``HeldRun``), so a sweep of dead runs
    (``remove_dead_runs``) takes what a crashed process left. It and *parent* are let
    through to the harness user's group alone (``let_through``), and each file is the
    server's, readable by that group, never writable.
    """

    def __init__(self, parent: Path):
        self.parent = parent
        self._held: HeldRun | None = None
        self._writers = 0
        self._closed = False
        self._lock = threading.Lock()

    @contextlib.contextmanager
    def writing(self) -> Generator[tuple[Path, int | None]]:
        """The directory and the group its files are given; it is removed only once
        every writer is done.

        Raises:
            SharedInputsClosed: the session closed, and nothing would remove a new one.
        """
        from strata.notebook.harness_user import let_through, resolve_harness_user

        with self._lock:
            if self._closed:
                raise SharedInputsClosed("The session is closed; its inputs are not shared")
            user = resolve_harness_user()
            if self._held is None:
                private_dir(self.parent)
                let_through(self.parent, user)
                self._held = HeldRun(self.parent)
                let_through(self._held.path, user)
            self._writers += 1
            path = self._held.path
        # As let_through: only another user needs the group.
        group = user.gid if user is not None and user.uid != os.geteuid() else None
        try:
            yield path, group
        finally:
            with self._lock:
                self._writers -= 1
                if self._closed and not self._writers:
                    self._remove()

    def close(self) -> None:
        """Remove the directory, or leave that to the last writer. Idempotent."""
        with self._lock:
            self._closed = True
            if not self._writers:
                self._remove()

    def _remove(self) -> None:
        if self._held is not None:
            self._held.remove()
            self._held = None


class SharedInputsClosed(RuntimeError):
    """An input was to be shared after its session closed."""


@dataclass(frozen=True)
class PendingFinal:
    """A run's staged outputs whose finalize was handed on: ``finish`` hashes what was
    not hashed, finalizes and says whether all were stored; ``discard`` fails them."""

    finish: Callable[[], bool]
    discard: Callable[[], None]


def run_placeholder_prefix(notebook_id: str) -> str:
    """What the id of every run placeholder of *notebook_id* starts with."""
    return f"nb_{notebook_id}_run_"


class NotebookArtifactManager:
    """Notebook-specific operations over ``ArtifactStore`` and ``BlobStore``."""

    def __init__(
        self,
        notebook_id: str,
        artifact_dir: Path | None = None,
        *,
        dialect: SqlDialect | None = None,
        shared_inputs_parent: Path | None = None,
    ):
        """Open the notebook's artifact store.

        A session's manager has *shared_inputs_parent*, for the inputs a harness user
        reads (:meth:`shared_blob`); :meth:`close` removes them.

        *artifact_dir* defaults to ``~/.strata/notebook_artifacts``; its metadata is
        SQLite there unless *dialect* says otherwise (blobs stay under the directory).
        """
        self.notebook_id = notebook_id
        # Digests of staged outputs whose finalize is pending, which record them: a
        # cell keyed on one meanwhile reads it here, not from the bytes again.
        self.pending_digests: dict[tuple[str, int], str] = {}

        if artifact_dir is None:
            artifact_dir = Path.home() / ".strata" / "notebook_artifacts" / notebook_id

        artifact_dir = Path(artifact_dir)
        artifact_dir.mkdir(parents=True, exist_ok=True)
        self.artifact_dir = artifact_dir

        self.shared_inputs = (
            SharedInputs(shared_inputs_parent) if shared_inputs_parent is not None else None
        )
        # A dialect passed in is its owner's to close.
        self._owns_dialect = dialect is None
        self.artifact_store = ArtifactStore(artifact_dir, dialect=dialect)
        try:
            complete_upgrade(self.artifact_store)
            # The ledger's builds and releases, on the store's database: a local run's
            # execution and its checkpoints (``local_runs``).
            self.build_store = BuildStore(
                self.artifact_store.db_path, dialect=self.artifact_store.dialect
            )
        except BaseException:
            # No manager comes back to close the store.
            self.close()
            raise
        # The tables each cell's current run read (``uri@v=<snapshot>`` by name), recorded
        # when its provenance is computed; every output the run stages carries them.
        self._table_locations: dict[str, dict[str, str]] = {}
        self.release_store = ReleaseStore(self.artifact_store, self.build_store)

    def run_dir_parent(self) -> Path:
        """Where a run whose files this store will take keeps them: on the blobs'
        filesystem, so each is renamed in, not copied (#1717). See :func:`run_directory`."""
        path = self.artifact_dir / RUNS_DIR
        path.mkdir(exist_ok=True)
        return path

    def remove_dead_runs(self) -> None:
        """Remove the run directories a crashed process left: those whose lock is free.

        The lock, not a process id, says a run is live: a restarted container reuses its
        ids, and another one sharing the store sees none of them.
        """
        from strata.notebook.quiesce import execution_block

        # A store held still for a copy is left as it is.
        if execution_block(self.artifact_dir) is not None:
            return
        parents = [self.artifact_dir / RUNS_DIR]
        if self.shared_inputs is not None:
            parents.append(self.shared_inputs.parent)
        for runs in parents:
            for name in run_names(runs):
                with dead_run(runs, name) as path:
                    if path is not None:
                        shutil.rmtree(path, ignore_errors=True)

    def close(self) -> None:
        """Close the store's connections if this manager opened them. Idempotent.

        The store still answers afterwards, one connection per call; the shared inputs
        are removed, and no more are made.
        """
        if self.shared_inputs is not None:
            self.shared_inputs.close()
        if self._owns_dialect:
            self.artifact_store.close()

    def prune(
        self,
        keep_superseded: int | None,
        min_idle_seconds: float,
        live_cells: Collection[str] | None = None,
        *,
        max_idle_days: float | None = None,
        max_bytes: int | None = None,
        released: Collection[tuple[str, int]] = (),
    ) -> PruneResult:
        """Drop each cell output's values older than its newest *keep_superseded*.

        With *max_idle_days*, also the values unused that long; with *max_bytes*, the
        least recently used while the store is over that size.

        Keeps every output's current value, anything named, pinned or published, and
        anything used in the last *min_idle_seconds*, and each ``# @output_dir`` version
        a failed run left, until a later run stores a good one and the good one it
        follows is pruned (it goes in the sweep after that one's). Then drops each
        ``# @output_dir`` file and ``# @each`` instance no manifest version still names. Values
        a crash left half-written are failed first, so they no longer hold their inputs, and so
        is each interrupted run not resumed within a week, so its checkpoints go.

        With *live_cells*, the notebook's cells, the values of a cell no longer among them go
        once idle a month (:meth:`removed_cell_values`), current ones too, unless something
        else holds them.

        *released* versions go like those, but at once: a retired scratchpad cell's.

        Raises:
            NotebookQuiesced: the notebook is held still for a copy, which
                must see its store as it was.
        """
        from strata.notebook.quiesce import assert_writable

        assert_writable(self.artifact_dir)
        from strata.notebook.each import collectable_instances
        from strata.notebook.output_dirs import (
            failed_since_ready,
            is_file_id,
            unreferenced_files,
        )

        self.artifact_store.sweep_zombie_builds(_ABANDONED_BUILD_SECONDS)
        self.remove_dead_runs()
        abandoned = self.fail_abandoned_runs()
        removed = self._idle_removed_cell_values(live_cells, min_idle_seconds)
        # A folder file is not a value with versions: a manifest may name any of them.
        # A checkpoint is nobody's current value: it goes unless a head holds it or a
        # resume would start from it.
        policy: dict[str, Any] = {
            "keep_superseded": keep_superseded,
            "max_idle_days": max_idle_days,
            "max_bytes": max_bytes,
            "min_idle_seconds": min_idle_seconds,
            "exempt": is_file_id,
            "spare": failed_since_ready(self),
            "collectable": [*self.release_store.collectable_checkpoints(), *removed, *released],
        }
        result = self.artifact_store.garbage_collect(**policy)
        # After the values: a folder file goes once no manifest version left names it.
        # An @each instance likewise, once no manifest left requires it.
        files = [*(unreferenced_files(self) or ()), *collectable_instances(self)]
        if files:
            swept = self.artifact_store.garbage_collect(
                collectable=files, min_idle_seconds=min_idle_seconds
            )
            result["deleted_count"] += swept["deleted_count"]
            result["deleted_bytes"] += swept["deleted_bytes"]
            if (
                swept["deleted_bytes"]
                and max_bytes
                and result["store_bytes"] - result["deleted_bytes"] > max_bytes
            ):
                # The first sweep counted what this one took: measure again, for the
                # over-cap note.
                measured = self.artifact_store.garbage_collect(**policy, dry_run=True)
                result["current_bytes"] = measured["current_bytes"]
                result["recent_bytes"] = measured["recent_bytes"]
        return PruneResult(**result, abandoned_runs=abandoned)

    def _idle_removed_cell_values(
        self, live_cells: Collection[str] | None, min_idle_seconds: float
    ) -> list[tuple[str, int]]:
        """The :meth:`removed_cell_values` unused for a month, which the sweep may take.

        Their floor is longer than the sweep's, so a cell away on another branch keeps its
        results. The store takes one floor per sweep and reports idleness only through a
        dry run, which runs only when a cell was removed.
        """
        if live_cells is None:
            return []
        removed = self.removed_cell_values(live_cells)
        if not removed:
            return []
        dry = self.artifact_store.garbage_collect(
            collectable=removed,
            min_idle_seconds=max(min_idle_seconds, _REMOVED_CELL_SECONDS),
            dry_run=True,
        )
        return [(row["artifact_id"], row["version"]) for row in dry["collected"]]

    def removed_cell_values(self, live_cells: Collection[str]) -> list[tuple[str, int]]:
        """Every version of this notebook's cell outputs whose cell is not in *live_cells*.

        Checkpoints and ``# @output_dir`` files are left to their own rules, which already
        take them once nothing needs them.
        """
        prefix = f"nb_{self.notebook_id}_cell_"
        live = set(live_cells)
        # One row per id finds the cells; their versions are listed only for those.
        cells = set()
        for latest in self.artifact_store.list_latest_by_id_prefix(prefix):
            output = self.cell_output_of(latest.id)
            if output is not None and output[0] not in live:
                cells.add(output[0])
        return [value for cell_id in sorted(cells) for value in self.cell_values(cell_id)]

    def cell_values(self, cell_id: str) -> list[tuple[str, int]]:
        """Every version of every value *cell_id* stored, its variants, loop steps and
        ``# @each`` instances included; not its checkpoints or ``# @output_dir`` files.
        """
        from strata.notebook.output_dirs import is_file_id

        return [
            (version.id, version.version)
            for version in self.artifact_store.list_versions_by_id_prefix(
                f"nb_{self.notebook_id}_cell_{cell_id}_var_"
            )
            if "@ckpt=" not in version.id and not is_file_id(version.id)
        ]

    def fail_abandoned_runs(self) -> int:
        """Fail each run whose lease lapsed over a week ago; return how many.

        Pinned to the lease each was listed with, so a run resumed meanwhile is left alone.
        """
        cutoff = self.build_store.now() - _ABANDONED_RUN_SECONDS
        failed = 0
        while True:
            # Oldest lapse first: a page holding a younger one is the last.
            page = self.build_store.list_expired_leases(limit=100, dispatch="external")
            stale = [b for b in page if (b.lease_expires_at or 0.0) < cutoff]
            done = sum(
                self.build_store.fail_build(
                    build.build_id,
                    "abandoned: not resumed within a week of its interruption",
                    lease_owner=build.lease_owner,
                    lease_expires_at=build.lease_expires_at,
                    # An early lapse clears the owner, which then pins nothing.
                    attempt=build.attempt,
                )
                for build in stale
            )
            failed += done
            # A page none of which failed would come back unchanged.
            if not done or len(stale) < len(page) or len(page) < 100:
                return failed

    def find_cached(self, provenance_hash: str) -> ArtifactVersion | None:
        """Find a cached artifact by provenance hash, or None."""
        return self.artifact_store.find_by_provenance(provenance_hash)

    def cell_artifact_id(
        self,
        cell_id: str,
        variable_name: str,
        iteration: int | None = None,
        variant: str | None = None,
    ) -> str:
        """Canonical artifact id for a notebook cell's variable.

        ``iteration`` appends ``@iter={k}``; ``variant`` (a ``# @per_variant`` instance)
        appends ``@variant={name}``. They do not co-occur in practice; if both are
        given, ``@iter`` comes first.
        """
        base = f"nb_{self.notebook_id}_cell_{cell_id}_var_{variable_name}"
        if iteration is not None:
            base = f"{base}@iter={iteration}"
        if variant is not None:
            base = f"{base}@variant={variant}"
        return base

    @property
    def run_placeholder_prefix(self) -> str:
        """What every run placeholder's id starts with, and no output's does."""
        return run_placeholder_prefix(self.notebook_id)

    def run_placeholder_id(self, cell_id: str, variant: str | None = None) -> str:
        """The version a local run's build targets until its outputs exist; failed after."""
        base = f"{self.run_placeholder_prefix}{cell_id}"
        return f"{base}@variant={variant}" if variant else base

    def load_iteration_blob(
        self,
        cell_id: str,
        variable_name: str,
        iteration: int,
    ) -> bytes | None:
        """Load the latest blob bytes for one loop iteration, or ``None`` if absent."""
        artifact_id = self.cell_artifact_id(cell_id, variable_name, iteration)
        latest = self.artifact_store.get_latest_version(artifact_id)
        if latest is None or latest.state not in ("ready", "superseded"):
            return None
        return self.artifact_store.read_blob(artifact_id, latest.version)

    def get_iteration_artifact(
        self,
        cell_id: str,
        variable_name: str,
        iteration: int,
    ) -> ArtifactVersion | None:
        """Return the latest ArtifactVersion for a specific loop iteration."""
        artifact_id = self.cell_artifact_id(cell_id, variable_name, iteration)
        latest = self.artifact_store.get_latest_version(artifact_id)
        if latest is None or latest.state not in ("ready", "superseded"):
            return None
        return latest

    def list_iterations(
        self,
        cell_id: str,
        variable_name: str,
    ) -> list[tuple[int, ArtifactVersion]]:
        """Return ``(iteration, ArtifactVersion)`` for every stored iteration, ascending."""
        prefix = self.cell_artifact_id(cell_id, variable_name) + "@iter="
        artifacts = self.artifact_store.list_latest_by_id_prefix(prefix)
        results: list[tuple[int, ArtifactVersion]] = []
        for artifact in artifacts:
            suffix = artifact.id[len(prefix) :]
            try:
                iteration = int(suffix)
            except ValueError:
                continue
            results.append((iteration, artifact))
        results.sort(key=lambda pair: pair[0])
        return results

    def list_variants(
        self,
        cell_id: str,
        variable_name: str,
    ) -> list[tuple[str, ArtifactVersion]]:
        """Return ``(variant_name, ArtifactVersion)`` for every stored fan-out instance, by name."""
        prefix = self.cell_artifact_id(cell_id, variable_name) + "@variant="
        artifacts = self.artifact_store.list_latest_by_id_prefix(prefix)
        results: list[tuple[str, ArtifactVersion]] = []
        for artifact in artifacts:
            variant = artifact.id[len(prefix) :]
            if variant:
                results.append((variant, artifact))
        results.sort(key=lambda pair: pair[0])
        return results

    def record_table_locations(self, cell_id: str, locations: Mapping[str, str]) -> None:
        """Note where *cell_id*'s next outputs found each table they read, by URI.

        The reads themselves are in the outputs' ``input_versions``; the leaf built
        for each carries its location, so one bare name is not one leaf for every
        catalog.
        """
        self._table_locations[cell_id] = dict(locations)

    def store_cell_output(self, **kwargs: Any) -> ArtifactVersion:
        """Store one cell output and make it current; arguments as for :meth:`stage_cell_output`."""
        return self.finalize_cell_outputs([self.stage_cell_output(**kwargs)])[0]

    def stage_cell_output(
        self,
        cell_id: str,
        variable_name: str,
        blob_data: bytes | RunFile | StoredBytes,
        content_type: str,
        schema_json: str | None = None,
        row_count: int | None = None,
        provenance_hash: str = "",
        input_versions: dict[str, str] | None = None,
        source_hash: str = "",
        source: str = "",
        env_hash: str = "",
        iteration: int | None = None,
        variant: str | None = None,
        build_env: str = "",
        build_duration_ms: float = 0.0,
        principal: str | None | Literal[_Default.CALLER] = _Default.CALLER,
        hardware: dict[str, Any] | None = None,
        extra_params: dict[str, str] | None = None,
        computation_key: str | None = None,
        release_id: str | None = None,
    ) -> StagedVersion:
        """Write a cell output's bytes as a ``building`` version nobody reads yet.

        :meth:`finalize_cell_outputs` makes it current, together with the rest of its run.
        A :class:`RunFile` is renamed into the store (copied from another filesystem),
        never read into memory; :class:`StoredBytes` are linked where the store can.

        Args:
            input_versions: Mapping of input URI to version.
            source: The cell source that produced these bytes. Recorded, never
                hashed (``source_hash`` already keys it). Captured at execution, not
                read back later, because the cell may have been edited since.
            iteration: Loop iteration; suffixes the id with ``@iter={k}``.
            variant: ``# @per_variant`` instance; suffixes the id with
                ``@variant={name}``.
            build_env: Interpreter and platform that produced the bytes (see
                ``harness.build_env_identity``). Recorded, never hashed, so
                cross-machine cache hits still work. Empty when not reported.
            build_duration_ms: How long the producing run took; lets a shared
                cache say what a hit saved. Zero when unrecorded.
            hardware: The machine a worker reported (``strata.notebook.hardware``).
                Recorded, never hashed, like ``build_env``. Absent for a local run.
            principal: Who computed the bytes. Defaults to the member the run is
                for (``caller_principal_id``); a result pulled from a shared store
                passes its publisher, even when that is ``None``.
            computation_key: The cell run's parent hash, which every output and
                checkpoint of one bound computation shares (ADR 002 §7.1).
            release_id: The unsettled release the row is staged under, which accepting
                makes it current with.
        """
        # Artifacts live under the notebook dir: a write during a copy would
        # leave the copy's runtime.json and artifacts out of step.
        assert_writable(self.artifact_dir)
        artifact_id = self.cell_artifact_id(cell_id, variable_name, iteration, variant)
        if principal is _Default.CALLER:
            principal = caller_principal_id()

        params: dict[str, str] = {
            "cell_id": cell_id,
            "variable_name": variable_name,
            "content_type": content_type,
        }
        if iteration is not None:
            params["iteration"] = str(iteration)
        if variant is not None:
            params["variant"] = variant
        if source_hash:
            params["source_hash"] = source_hash
        if source:
            params["source"] = source
        if env_hash:
            params["env_hash"] = env_hash
        if build_env:
            params["build_env"] = build_env
        if build_duration_ms > 0:
            params["build_duration_ms"] = str(int(build_duration_ms))
        if hardware:
            params["hardware"] = json.dumps(hardware, sort_keys=True)
        if extra_params:
            params.update(extra_params)

        transform_spec = TransformSpec(
            executor="notebook/cell@v1",
            params=params,
            inputs=[],  # cell inputs are not URIs
        )

        if isinstance(blob_data, StoredBytes):
            # Only a folder's or an ``@each`` manifest requires versions: never a variable's.
            requires: list[tuple[str, int]] = []
        else:
            requires = requirements(
                artifact_id,
                content_type,
                blob_data.path if isinstance(blob_data, RunFile) else blob_data,
            )
        version = self.artifact_store.create_artifact(
            artifact_id=artifact_id,
            provenance_hash=provenance_hash,
            transform_spec=transform_spec,
            input_versions=input_versions,
            principal=principal,
            requires=requires,
            definition=cell_definition(
                self.artifact_store,
                transform_spec,
                input_versions,
                locations=self._table_locations.get(cell_id),
            ),
            computation_key=computation_key,
            release_id=release_id,
        )
        link_reconstructed(self.artifact_store, artifact_id, version)

        if isinstance(blob_data, RunFile):
            try:
                _adopt(self.artifact_store, artifact_id, version, blob_data)
            except BaseException:
                # Not in the caller's staged list yet, so nothing else would fail it.
                self.artifact_store.fail_artifact(artifact_id, version)
                raise
            byte_size, digest = blob_data.byte_size, blob_data.content_sha256 or ""
        elif isinstance(blob_data, StoredBytes):
            try:
                copied = self.artifact_store.copy_blob(
                    blob_data.artifact_id,
                    blob_data.version,
                    artifact_id,
                    version,
                    blob_data.content_sha256,
                )
            except BaseException:
                self.artifact_store.fail_artifact(artifact_id, version)
                raise
            if not copied:
                self.artifact_store.fail_artifact(artifact_id, version)
                raise HeldBytesGone(
                    f"{blob_data.artifact_id}@v={blob_data.version} no longer holds the bytes "
                    f"{variable_name} equals"
                )
            byte_size, digest = blob_data.byte_size, blob_data.content_sha256
        else:
            self.artifact_store.blob_store.write_blob(artifact_id, version, blob_data)
            byte_size, digest = len(blob_data), hashlib.sha256(blob_data).hexdigest()

        return StagedVersion(
            artifact_id=artifact_id,
            version=version,
            schema_json=schema_json if schema_json is not None else "",
            row_count=row_count,
            byte_size=byte_size,
            content_sha256=digest,
        )

    def finalize_cell_outputs(self, staged: list[StagedVersion]) -> list[ArtifactVersion]:
        """Make one cell run's staged outputs current together, or none of them.

        Each becomes the value of its own id even when another id already holds the
        same provenance, because cells resolve their inputs by canonical id.
        """
        finalized = self.artifact_store.finalize_canonical_together(staged)
        for item, version in zip(staged, finalized, strict=True):
            if version is None:
                raise ValueError(f"Failed to finalize artifact {item.artifact_id}@v={item.version}")
        return [version for version in finalized if version is not None]

    def discard_cell_outputs(self, staged: list[StagedVersion]) -> None:
        """Mark staged outputs failed, for a run whose outputs will not all be stored."""
        for item in staged:
            self.artifact_store.fail_artifact(item.artifact_id, item.version)

    def load_artifact_data(self, artifact_id: str, version: int) -> bytes:
        """Load an artifact version's blob bytes.

        Raises:
            ValueError: If the artifact is not found or not ready.
        """
        self.ensure_readable(artifact_id, version)
        blob_data = self.artifact_store.read_blob(artifact_id, version)
        if blob_data is None:
            raise ValueError(f"Blob data not found for {artifact_id}@v={version}")
        return blob_data

    def ensure_readable(self, artifact_id: str, version: int) -> None:
        """Raise ``ValueError`` unless an artifact version is there and ready."""
        artifact = self.artifact_store.get_artifact(artifact_id, version)
        if artifact is None or artifact.state not in ("ready", "superseded"):
            raise ValueError(f"Artifact {artifact_id}@v={version} not found or not ready")

    def copy_blob(self, artifact_id: str, version: int, path: Path, *, link: bool = False) -> bool:
        """Copy a version's blob to *path*; ``False`` if it has none.

        With *link*, a hard link to the store's file where it can be made: only for a
        reader that never writes *path*, since the store's file is then written too. Else
        a clone where the store's file and the filesystem allow it, else in bounded
        chunks. A copy that fails leaves no file.
        """
        reader = self.artifact_store.open_blob_reader(artifact_id, version)
        if reader is None:
            return False
        try:
            with reader as source:
                if link:
                    # A file already there may be a link to the store: never written through.
                    path.unlink(missing_ok=True)
                    if _link_reader(source, path):
                        return True
                if clone_reader(source, path):
                    return True
                with path.open("wb") as target:
                    shutil.copyfileobj(source, target, BLOB_COPY_CHUNK_BYTES)
        except Exception:
            path.unlink(missing_ok=True)
            raise
        return True

    def shared_blob(self, artifact_id: str, version: int) -> Path | None:
        """A version's blob as one read-only file in the session's :class:`SharedInputs`,
        written by the first run that asks and read by every other; ``None`` if it has none.

        For a harness user, which reads it through a link but can neither change it (the
        server's, ``0440``) nor remove it (the directory is the server's). Named by a hash
        of the version and its digest, or for a row from before digests when it was made,
        so a name there only ever holds those bytes, and is short whatever the variable's.
        """
        assert self.shared_inputs is not None  # a session's manager
        artifact = self.artifact_store.get_artifact(artifact_id, version)
        if artifact is None:
            return None
        # Hashed, never the row's text: an imported digest could name a path anywhere.
        key = artifact.content_sha256 or repr(artifact.created_at)
        name = hashlib.sha256(f"{artifact_id}@v={version}@{key}".encode()).hexdigest()
        with self.shared_inputs.writing() as (directory, group):
            path = directory / name
            if path.exists():
                return path
            partial = directory / f".{uuid.uuid4().hex}.partial"
            if not self.copy_blob(artifact_id, version, partial):
                return None
            try:
                if group is not None:
                    os.chown(partial, -1, group)
                partial.chmod(0o440)
                # Linked, not renamed: a file another run put there first stays the one read.
                with contextlib.suppress(FileExistsError):
                    os.link(partial, path)
            finally:
                partial.unlink()
            return path

    def copy_ready_blob(self, artifact_id: str, version: int, path: Path) -> None:
        """:meth:`copy_blob` of a version that must be there.

        Raises:
            ValueError: If the version is not ready, or has no blob.
        """
        self.ensure_readable(artifact_id, version)
        if not self.copy_blob(artifact_id, version, path):
            raise ValueError(f"Blob data not found for {artifact_id}@v={version}")

    def get_artifact_preview(self, artifact_id: str, version: int) -> dict[str, Any]:
        """Get artifact metadata and a data preview.

        Returns a dict with ``id``, ``version``, ``content_type``, ``rows``,
        ``bytes`` and ``preview``.

        Raises:
            ValueError: If the artifact is not found.
        """
        artifact = self.artifact_store.get_artifact(artifact_id, version)
        if artifact is None:
            raise ValueError(f"Artifact {artifact_id}@v={version} not found")

        content_type = artifact.params.get("content_type", "unknown")

        return {
            "id": artifact.id,
            "version": artifact.version,
            "content_type": content_type,
            "rows": artifact.row_count,
            "bytes": artifact.byte_size,
            "created_at": artifact.created_at,
        }

    def cell_output_of(self, artifact_id: str) -> tuple[str, str] | None:
        """``(cell_id, output)`` from a :meth:`cell_artifact_id`, or None for any other id."""
        prefix = f"nb_{self.notebook_id}_cell_"
        if not artifact_id.startswith(prefix):
            return None
        cell_id, separator, output = artifact_id[len(prefix) :].partition("_var_")
        return (cell_id, output) if separator else None

    def list_cell_artifacts(self, cell_id: str) -> list[tuple[str, ArtifactVersion]]:
        """List a cell's canonical artifacts: one ``(variable_name, latest version)`` per variable.

        Loop-iteration ids (``...@iter=k``) are excluded; use ``list_iterations``.
        """
        prefix = f"nb_{self.notebook_id}_cell_{cell_id}_var_"
        artifacts = self.artifact_store.list_latest_by_id_prefix(prefix)
        results: list[tuple[str, ArtifactVersion]] = []
        for artifact in artifacts:
            suffix = artifact.id[len(prefix) :]
            if "@iter=" in suffix:
                continue
            results.append((suffix, artifact))
        return results

    def cell_output_digests(self, cell_id: str) -> list[dict[str, Any]]:
        """Each of a cell's outputs with the digest of its bytes, sorted by name.

        A row stored before digests existed is filled from its blob here; ``None``
        only when it has no blob. A ``__console__`` record is not an output.
        """
        return [
            {
                "name": name,
                "artifact_id": artifact.id,
                "version": artifact.version,
                "content_sha256": self.artifact_store.content_digest(artifact.id, artifact.version),
            }
            for name, artifact in sorted(self.list_cell_artifacts(cell_id))
            if not name.startswith("__console__")
        ]

    def get_artifact_info(self, artifact_id: str, version: int) -> ArtifactInfo | None:
        """Get lightweight artifact info for API responses."""
        artifact = self.artifact_store.get_artifact(artifact_id, version)
        if artifact is None:
            return None

        content_type = artifact.params.get("content_type", "unknown")

        return ArtifactInfo(
            id=artifact.id,
            version=artifact.version,
            provenance_hash=artifact.provenance_hash,
            content_type=content_type,
            rows=artifact.row_count,
            bytes=artifact.byte_size or 0,
            created_at=artifact.created_at or 0.0,
        )
