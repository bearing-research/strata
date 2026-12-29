"""SQL cell executor: the entry point ``CellExecutor`` calls for SQL cells.

Resolves the connection and ``-- @cache`` policy, binds upstream variables,
checks the artifact store by SQL provenance, and on a miss runs the query on an
enforced read-only ADBC connection and stores an ``arrow/ipc`` artifact. Every
failure surfaces as the result dict's ``error``, as in the prompt executor.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import io
import json
import logging
import os
import time
import uuid
import weakref
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from vestigo.provenance import derive_subkey, run_output_key

from strata.notebook import runs
from strata.notebook.annotations import CachePolicy, CellAnnotations, parse_annotations
from strata.notebook.credentials import CredentialError, CredentialResolver, credential_identity
from strata.notebook.keys import after_run
from strata.notebook.local_runs import LocalRuns
from strata.notebook.models import CellLanguage
from strata.notebook.mounts import DIGESTS_FILE, mounts_param
from strata.notebook.serializer import (
    _META_SHAPE,
    _SHAPE_SCALAR,
    _extract_scalar_from_table,
    _table_from_pyarrow,
    json_beside_rds,
)
from strata.notebook.sql.adapter import FreshnessToken, QualifiedTable
from strata.notebook.sql.analyzer import (
    analyze_sql_cell,
    confined_write_violation,
    read_only_violation,
    rewrite_named_to_positional,
)
from strata.notebook.sql.bind import BindError, resolve_bind_params
from strata.notebook.sql.lake import (
    PARAM_SNAPSHOT_IDS,
    Lake,
    LakeError,
    lake_options,
    local_database_problem,
    locate_tables,
    moved_mount,
    pin_snapshots,
    probed_tables,
    resolve_lake,
    scanned_catalog,
    snapshot_problem,
    snapshot_rows,
    unlisted_mount_hint,
)
from strata.notebook.sql.provenance import (
    CachePolicyError,
    compute_sql_provenance_hash,
    normalize_query,
    resolve_cache_policy,
)
from strata.notebook.sql.registry import get_adapter
from strata.notebook.sql.time_travel import (
    PARAM_AT,
    PARAM_BASIS,
    PARAM_VALID_UNTIL,
    SnapshotPin,
    TimeTravelAdapter,
    supports_time_travel,
)

if TYPE_CHECKING:
    from strata.notebook.executor_host import ExecutorHost
    from strata.notebook.models import ConnectionSpec
    from strata.notebook.sql.adapter import DriverAdapter

logger = logging.getLogger(__name__)


async def execute_sql_cell(
    session: ExecutorHost,
    cell_id: str,
    source: str,
    *,
    use_cache: bool = True,
) -> dict[str, Any]:
    """Execute a SQL cell; returns the same dict shape as ``execute_prompt_cell``.

    Keys: ``success``, ``outputs``, ``stdout``, ``stderr``, ``error``,
    ``cache_hit``, ``duration_ms``, ``execution_method``, ``artifact_uri``.
    """
    start_time = time.time()

    # ---- annotations + connection resolution ----------------------
    annotations = parse_annotations(source, CellLanguage.SQL)
    # Above every @cache policy, forever included.
    if annotations.nocache:
        use_cache = False
    if annotations.sql is None or not annotations.sql.connection:
        return _error_result(
            "SQL cell is missing `-- @sql connection=<name>`.",
            start_time,
        )
    spec = _find_connection(session, annotations.sql.connection)
    if spec is None:
        return _error_result(
            f"unknown connection {annotations.sql.connection!r}; "
            "declare it under [connections.<name>] in notebook.toml",
            start_time,
        )

    try:
        adapter = get_adapter(spec.driver)
    except KeyError as exc:
        return _error_result(str(exc), start_time)
    problem = database_problem(spec, session.path, session.lake_config())
    if problem is not None:
        return _error_result(f"connection {spec.name!r}: {problem}", start_time)

    # Write cells: a source-derived key, no token in it, and no read-only enforcement.
    if annotations.sql.write:
        return await _execute_write_cell(
            session=session,
            cell_id=cell_id,
            source=source,
            adapter=adapter,
            spec=spec,
            annotations=annotations,
            start_time=start_time,
            use_cache=use_cache,
        )

    # ---- analyze ---------------------------------------------------
    analysis = analyze_sql_cell(source, dialect=adapter.sqlglot_dialect)
    if analysis.parse_error:
        return _error_result(f"SQL parse error: {analysis.parse_error}", start_time)
    if not analysis.sql_body:
        return _error_result("SQL cell body is empty.", start_time)
    # A body can end the driver's read-only transaction, so check before sending.
    violation = read_only_violation(
        rewrite_named_to_positional(analysis.sql_body, adapter.sqlglot_dialect),
        adapter.sqlglot_dialect,
    )
    if violation is not None:
        return _error_result(violation, start_time)

    # ---- bind params -----------------------------------------------
    namespace, upstream_input_hashes, input_refs = _load_upstream_variables(
        session, cell_id, analysis.references, annotations.after
    )
    try:
        params = resolve_bind_params(analysis.placeholder_positions, namespace)
    except BindError as exc:
        return _error_result(str(exc), start_time)

    # ---- cache policy ----------------------------------------------
    # A catalog's tables have true snapshot ids, so a lake connection can pin them.
    catalog, _ = lake_options(spec)
    capabilities = adapter.capabilities
    if catalog:
        capabilities = dataclasses.replace(capabilities, supports_snapshot=True)
    try:
        policy = resolve_cache_policy(
            analysis.cache_policy,
            capabilities=capabilities,
            session_id=session.id,
        )
    except CachePolicyError as exc:
        return _error_result(str(exc), start_time)

    # The fingerprint covers only tables the analyzer could name; one named at
    # run time could change unseen, so run the query. Explicit session, ttl or
    # forever policies are taken at their word.
    runs_every_time = policy.kind == "fingerprint" and bool(analysis.unresolved_tables)
    if runs_every_time:
        use_cache = False

    # The on-disk spec keeps relative paths so notebook.toml round-trips;
    # resolve them only for the adapter.
    try:
        runtime_spec = _resolve_runtime_spec(
            spec, session.path, _credentials(session), _auth_env(session)
        )
    except CredentialError as exc:
        return _error_result(f"connection {spec.name!r}: {exc}", start_time)

    query_normalized = normalize_query(analysis.sql_body, adapter.sqlglot_dialect)
    connection_id = _with_credential(
        adapter.canonicalize_connection_id(runtime_spec, read_only=True), spec
    )

    artifact_mgr = session.get_artifact_manager()
    notebook_id = session.notebook_state.id
    output_name = analysis.name
    canonical_id = f"nb_{notebook_id}_cell_{cell_id}_var_{output_name}"
    basis: str | None = None
    if policy.snapshot_required:
        # The query's identity minus the state it reads, to reuse a prior run's
        # timestamp or snapshots: that reuse is what makes it a snapshot.
        basis = compute_sql_provenance_hash(
            query_normalized=query_normalized,
            bind_params=params,
            connection_id=connection_id,
            upstream_input_hashes=upstream_input_hashes,
            cache_salt=policy.salt,
            freshness_token=None,
            schema_fingerprint=None,
        )
    pins_snapshots = basis is not None and bool(catalog)
    pinned = None
    if pins_snapshots:
        assert catalog is not None and basis is not None
        problem = snapshot_problem(catalog, analysis)
        if problem is not None:
            return _error_result(problem, start_time)
        pinned = _previous_snapshots(artifact_mgr, canonical_id, basis) if use_cache else None

    # ---- the lake: catalog tables' snapshots, mounts ---------------
    lake = None
    file_spec = runtime_spec
    if any(lake_options(spec)):
        try:
            # Off the loop: a catalog answers over the network, a local mount is hashed.
            lake = await asyncio.to_thread(
                resolve_lake,
                session,
                cell_id,
                source,
                runtime_spec,
                analysis.tables,
                pinned=pinned,
            )
        except LakeError as exc:
            return _error_result(f"connection {spec.name!r}: {exc}", start_time)
        runtime_spec = lake.spec
    # The catalog tables this run reads are inputs its outputs record, at the snapshot
    # each resolved (a table with none yet is not an input the record can name).
    if lake is not None:
        input_refs = {
            **input_refs,
            **{
                read["uri"]: str(read["snapshot_id"])
                for read in lake.reads
                if read["snapshot_id"] is not None
            },
            **{read.uri: read.version for read in lake.mount_reads()},
        }
        artifact_mgr.record_table_locations(cell_id, lake.table_locations)
    try:
        # Lacks only pinned tables' locations, and a pinned cell opens no connection
        # until the query, which is confined again once they are located.
        runtime_spec = _confined(session, runtime_spec, lake)
    except LakeError as exc:
        return _error_result(f"connection {spec.name!r}: {exc}", start_time)
    pinned_lake = lake if pins_snapshots else None

    # ---- probes (optional) -----------------------------------------
    freshness = None
    schema_fp = None
    # What the probes gave, to compare after the query; a pinned snapshot cannot change.
    probes: tuple[Any, Any] | None = None
    untracked = ""
    # What a reopen compares: a lake's database file alone (``_file_probes``).
    identity_probes: tuple[Any, Any] | None = None
    pin: SnapshotPin | None = None
    if pinned_lake is not None:
        # The snapshot ids are the state; an Iceberg snapshot fixes its schema too.
        freshness = FreshnessToken(
            value=json.dumps(snapshot_rows(pinned_lake.snapshots)).encode(), is_snapshot=True
        )
    elif policy.snapshot_required and supports_time_travel(adapter) and basis is not None:
        pin = _previous_pin(artifact_mgr, canonical_id, basis) if use_cache else None
        if pin is None:
            try:
                pin = _take_pin(adapter, runtime_spec, analysis.tables)
            except Exception as exc:  # noqa: BLE001
                return _error_result(f"snapshot probe failed: {exc}", start_time)
        freshness = FreshnessToken(value=f"at:{pin.at}".encode(), is_snapshot=True)
    elif policy.freshness_required or policy.schema_required:
        if lake is not None and not (runs_every_time or annotations.nocache):
            try:
                # Before the key's probes: a write between them leaves it older, not ready.
                identity_probes = await asyncio.to_thread(
                    _file_probes, session, adapter, file_spec, analysis.tables, policy
                )
            except Exception:  # noqa: BLE001 - the cell opens idle after a restart, no more
                logger.debug("could not probe the database file of cell %s", cell_id, exc_info=True)
        try:
            freshness, schema_fp = await asyncio.to_thread(
                _run_probes,
                adapter,
                runtime_spec,
                probed_tables(analysis.tables, lake),
                policy,
                session.path / ".strata" / DIGESTS_FILE,
            )
        except Exception as exc:  # noqa: BLE001
            return _error_result(f"probe failed: {exc}", start_time)
        probes = (freshness, schema_fp)
        if policy.kind == "fingerprint" and freshness is not None and freshness.untracked:
            # As for a table named at run time: a change to it would go unseen.
            untracked = ", ".join(freshness.untracked)
            runs_every_time = True
            use_cache = False
        if policy.snapshot_required and (freshness is None or not freshness.is_snapshot):
            return _error_result(
                "@cache snapshot requires a durable snapshot ID; "
                "the freshness probe returned an equality token instead",
                start_time,
            )
    if lake is None:
        identity_probes = probes

    # ---- provenance hash -------------------------------------------
    # Runtime spec, so a relative credential-file path can be read.
    provenance_hash = compute_sql_provenance_hash(
        query_normalized=query_normalized,
        bind_params=params,
        connection_id=connection_id,
        upstream_input_hashes=upstream_input_hashes,
        cache_salt=policy.salt,
        freshness_token=freshness,
        schema_fingerprint=schema_fp,
        lake_fingerprints=lake.fingerprints if lake else (),
    )
    var_provenance = derive_subkey(provenance_hash, output_name)

    # ---- cache check -----------------------------------------------

    if use_cache:
        cached = artifact_mgr.find_cached(var_provenance)
        if cached is not None:
            canonical = await asyncio.to_thread(
                LocalRuns(artifact_mgr).current_version,
                cell_id=cell_id,
                computation_key=provenance_hash,
                artifact_id=canonical_id,
                provenance_hash=var_provenance,
            )
            if canonical is not None:
                hit = _cache_hit_result(
                    artifact_mgr,
                    canonical,
                    output_name,
                    start_time,
                    session=session,
                    cell_id=cell_id,
                )
                hit["reopen_identity"] = _run_identity(
                    spec, connection_id, policy, identity_probes, reuse=not runs_every_time
                )
                return _with_reads(_report_snapshots(_report_pin(hit, pin), pinned_lake), lake)

    # ---- execute query ---------------------------------------------
    try:
        if lake is not None:
            runtime_spec = await asyncio.to_thread(locate_tables, session, lake, runtime_spec)
        runtime_spec = _confined(session, runtime_spec, lake)
    except LakeError as exc:
        return _error_result(f"connection {spec.name!r}: {exc}", start_time)
    try:
        table = await asyncio.to_thread(
            _execute_query,
            adapter,
            runtime_spec,
            analysis,
            params,
            at=pin.at if pin is not None else None,
            lake=lake,
        )
    except Exception as exc:  # noqa: BLE001
        return _error_result(
            _failed(session, cell_id, source, spec, exc, analysis.tables, write=False), start_time
        )

    # The query read the live database and mounts, after the key was taken from them. A
    # result keyed on its rows, or never looked up, needs no check.
    moved = (
        None
        if runs_every_time or annotations.nocache
        else await asyncio.to_thread(
            _moved_after_query,
            adapter,
            runtime_spec,
            probed_tables(analysis.tables, lake),
            policy,
            session.path / ".strata" / DIGESTS_FILE,
            probes,
            lake,
        )
    )

    blob = _serialize_arrow_ipc(table)
    if runs_every_time or moved is not None:
        # The hash can't see the unnamed table change, or the change during the query, so
        # fold in the rows: no cache check finds them, and consumers re-run exactly when
        # the data changed.
        provenance_hash = derive_subkey(
            provenance_hash, f"content={hashlib.sha256(blob).hexdigest()}"
        )
        var_provenance = derive_subkey(provenance_hash, output_name)
    if moved is not None and lake is not None:
        # Which listing the rows came from is not known.
        input_refs |= {
            read.uri: "unlisted"
            for read in lake.mount_reads()
            if read.version.startswith("listing:")
        }
    artifact = artifact_mgr.store_cell_output(
        cell_id=cell_id,
        variable_name=output_name,
        blob_data=blob,
        content_type="arrow/ipc",
        provenance_hash=_stored_key(annotations, provenance_hash, var_provenance, output_name),
        source_hash=provenance_hash,  # cell-level provenance for staleness
        source=source,
        # Bound variables, so lineage continues past the query.
        input_versions=input_refs,
        extra_params={
            **(_snapshot_params(basis, pin, pinned_lake) or {}),
            **(_mount_params(lake) if lake is not None else {}),
        },
    )
    uri = f"strata://artifact/{artifact.id}@v={artifact.version}"

    # Downstream provenance and input loading read ``artifact_uris``; without
    # this a consumer's hash would silently omit the SQL input.
    cell_state = next(
        (c for c in session.notebook_state.cells if c.id == cell_id),
        None,
    )
    if cell_state is not None:
        cell_state.artifact_uris[output_name] = uri
        cell_state.artifact_uri = uri

    duration_ms = (time.time() - start_time) * 1000
    notes = ""
    if moved is not None:
        notes = f"{moved}; its result is not cached.\n"
    elif untracked:
        notes = (
            f"changes to {untracked} cannot be seen from the database, so this query runs "
            "every time; `-- @cache session` or `-- @cache ttl=<seconds>` reuses its result.\n"
        )
    # Query results can be huge: keep the default cap.
    display_output = _table_display(table)
    result = _report_pin(
        {
            "success": True,
            "outputs": {
                output_name: {
                    "content_type": "arrow/ipc",
                    "bytes": len(blob),
                    "preview": display_output["preview"],
                }
            },
            "display_outputs": [display_output],
            "display_output": display_output,
            "stdout": "",
            "stderr": notes,
            "error": None,
            "cache_hit": False,
            "duration_ms": int(duration_ms),
            "execution_method": "sql",
            "artifact_uri": uri,
            "mutation_warnings": [],
            # A result keyed on its rows is never looked up, so no probe vouches for it.
            "reopen_identity": _run_identity(
                spec,
                connection_id,
                policy,
                identity_probes,
                reuse=not (runs_every_time or annotations.nocache or moved is not None),
            ),
        },
        pin,
    )
    return _with_reads(_report_snapshots(result, pinned_lake), lake)


# --- helpers --------------------------------------------------------------


def _find_connection(session: ExecutorHost, name: str) -> ConnectionSpec | None:
    for spec in session.notebook_state.connections:
        if spec.name == name:
            return spec
    return None


async def _execute_write_cell(
    *,
    session: ExecutorHost,
    cell_id: str,
    source: str,
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    annotations: Any,
    start_time: float,
    use_cache: bool,
) -> dict[str, Any]:
    """Run a ``-- @sql connection=... write=true`` cell.

    Unlike reads: the connection is writable, the body may be multi-statement
    (run one by one), and the cache key is source-only. With no ``-- @cache``, a hit
    holds in the session that ran it, or, for the only write cell on a SQLite file, while
    the file is as that run left it (``_write_holds``). The artifact has one row per
    statement: ``stmt`` (1-indexed), ``kind`` and nullable ``rows_affected``.
    """
    # Same bind/placeholder surface as reads; only execution differs.
    analysis = analyze_sql_cell(source, dialect=adapter.sqlglot_dialect)
    if analysis.parse_error:
        return _error_result(f"SQL parse error: {analysis.parse_error}", start_time)
    if not analysis.sql_body:
        return _error_result("Write SQL cell body is empty.", start_time)

    # Probe-based policies make no sense for writes; say so.
    cache_annotation = write_cache_policy(annotations)
    if cache_annotation.kind in {"fingerprint", "snapshot"}:
        return _error_result(
            f"@cache {cache_annotation.kind} isn't valid on a write cell: "
            "writes mutate state, so probe-based invalidation has no anchor. "
            "Use `-- @cache session` (run once per session) or `-- @cache forever` "
            "(idempotent setup; cache by source).",
            start_time,
        )

    try:
        policy = resolve_cache_policy(
            cache_annotation,
            capabilities=adapter.capabilities,
            session_id=session.id,
        )
    except CachePolicyError as exc:
        return _error_result(str(exc), start_time)

    # Upstream hashes in provenance, so a changed input invalidates the cache.
    namespace, upstream_input_hashes, input_refs = _load_upstream_variables(
        session, cell_id, analysis.references, annotations.after
    )
    try:
        params = resolve_bind_params(analysis.placeholder_positions, namespace)
    except BindError as exc:
        return _error_result(str(exc), start_time)

    # No probe slots. Runtime spec for relative credential paths;
    # ``read_only=False`` puts the write principal in the identity.
    try:
        credentials = _credentials(session)
        if spec.credential:
            credentials.ensure_may_write(spec.credential)
        runtime_spec = _resolve_runtime_spec(spec, session.path, credentials, _auth_env(session))
    except CredentialError as exc:
        return _error_result(f"connection {spec.name!r}: {exc}", start_time)
    try:
        runtime_spec = _confined(session, runtime_spec, None)
    except LakeError as exc:
        return _error_result(f"connection {spec.name!r}: {exc}", start_time)
    if spec.driver == "sqlite" and getattr(runtime_spec, "confine_to", None) is not None:
        violation = confined_write_violation(
            rewrite_named_to_positional(analysis.sql_body, adapter.sqlglot_dialect),
            adapter.sqlglot_dialect,
        )
        if violation is not None:
            return _error_result(f"connection {spec.name!r}: {violation}", start_time)
    query_normalized = normalize_query(analysis.sql_body, adapter.sqlglot_dialect)
    # Confined: in service mode its paths are resolved, so a retargeted link is another
    # database. The key only; a reopen's identity uses ``_write_connection_key``.
    connection_id = _with_credential(
        adapter.canonicalize_connection_id(runtime_spec, read_only=False), spec
    )
    provenance_hash = compute_sql_provenance_hash(
        query_normalized=query_normalized,
        bind_params=params,
        connection_id=connection_id,
        upstream_input_hashes=upstream_input_hashes,
        cache_salt=policy.salt,
        freshness_token=None,
        schema_fingerprint=None,
    )
    output_name = analysis.name
    var_provenance = derive_subkey(provenance_hash, output_name)
    write_key = _write_connection_key(session, adapter, spec)

    artifact_mgr = session.get_artifact_manager()
    notebook_id = session.notebook_state.id
    canonical_id = f"nb_{notebook_id}_cell_{cell_id}_var_{output_name}"

    if use_cache:
        cached = artifact_mgr.find_cached(var_provenance)
        if cached is not None:
            canonical = artifact_mgr.artifact_store.get_latest_version(canonical_id)
            if (
                canonical is not None
                and canonical.provenance_hash == var_provenance
                and await _write_holds(
                    session, cell_id, canonical, adapter, spec, runtime_spec, write_key, policy
                )
            ):
                hit = _cache_hit_result(
                    artifact_mgr,
                    canonical,
                    output_name,
                    start_time,
                    session=session,
                    cell_id=cell_id,
                )
                hit["reopen_identity"] = _write_identity(
                    session, write_key, policy, canonical.params.get(PARAM_WRITE_STATE)
                )
                return hit

    try:
        # Around its statements: a cell after it reads what they leave (``runs``).
        async with runs.running(session.path, cell_id):
            stats = await asyncio.to_thread(
                _execute_write_statements, adapter, runtime_spec, analysis.sql_body, namespace
            )
    except Exception as exc:  # noqa: BLE001
        return _error_result(
            _failed(session, cell_id, source, spec, exc, analysis.tables, write=True), start_time
        )
    # The state it leaves, so a later session can tell the database is as it left it.
    left = None
    if policy.kind == "write" and not annotations.nocache and write_key is not None:
        left = await asyncio.to_thread(
            _write_state, session, adapter, spec, runtime_spec, write_key, policy
        )

    table = _synthesize_write_result_table(stats)
    blob = _serialize_arrow_ipc(table)
    # One status row per statement: truncating them is unhelpful.
    write_display_cap = max(20, table.num_rows)
    artifact = artifact_mgr.store_cell_output(
        cell_id=cell_id,
        variable_name=output_name,
        blob_data=blob,
        content_type="arrow/ipc",
        provenance_hash=_stored_key(annotations, provenance_hash, var_provenance, output_name),
        source_hash=provenance_hash,
        source=source,
        input_versions=input_refs,
        extra_params=(
            {
                PARAM_WRITE_SESSION: session.id,
                **({PARAM_WRITE_STATE: left} if left else {}),
            }
            if policy.kind == "write"
            else None
        ),
    )
    uri = f"strata://artifact/{artifact.id}@v={artifact.version}"

    cell_state = next(
        (c for c in session.notebook_state.cells if c.id == cell_id),
        None,
    )
    if cell_state is not None:
        cell_state.artifact_uris[output_name] = uri
        cell_state.artifact_uri = uri

    duration_ms = (time.time() - start_time) * 1000
    display_output = _table_display(table, max_rows=write_display_cap)
    return {
        "success": True,
        "outputs": {
            output_name: {
                "content_type": "arrow/ipc",
                "bytes": len(blob),
                "preview": display_output["preview"],
            }
        },
        "display_outputs": [display_output],
        "display_output": display_output,
        "stdout": "",
        "stderr": "",
        "error": None,
        "cache_hit": False,
        "duration_ms": int(duration_ms),
        "execution_method": "sql",
        "artifact_uri": uri,
        "mutation_warnings": [],
        "reopen_identity": _write_identity(session, write_key, policy, left),
    }


# On a write cell's artifact (``params``, outside its key): the session its run was in,
# and the database's identity right after it (``_write_state``).
PARAM_WRITE_SESSION = "sql_write_session"
PARAM_WRITE_STATE = "sql_write_state"

# The stored write runs (``artifact@v=n``) a run's probe found standing in a session: from
# then on they hold there as a run made in it does. A staleness pass holds none.
_held_in: weakref.WeakKeyDictionary[Any, set[str]] = weakref.WeakKeyDictionary()


def write_cache_policy(annotations: CellAnnotations) -> CachePolicy:
    """A write cell's cache policy: its ``-- @cache``, else ``write`` (``_write_holds``)."""
    return annotations.cache or CachePolicy(kind="write")


def _write_probed(spec: ConnectionSpec) -> bool:
    """Whether a write cell's reuse in a later session is judged by probing its database:
    a SQLite file named by ``path``. Not DuckDB, whose token can match two states; not a
    database in memory, which a restart empties under the same token; not a ``uri``,
    which may be either."""
    path = getattr(spec, "path", None)
    return (
        spec.driver == "sqlite"
        and not getattr(spec, "uri", None)
        and isinstance(path, str)
        and bool(path)
        and path != ":memory:"
        and not any(lake_options(spec))
    )


def _write_state(
    session: Any,
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    runtime_spec: ConnectionSpec,
    connection_id: str,
    policy: Any,
) -> str | None:
    """The identity of the database as it is now (``_write_probed``); ``None`` for one
    not probed, or that cannot be."""
    if not _write_probed(spec):
        return None
    try:
        # The whole database: a SQLite token ignores the tables.
        probes = _run_probes(
            adapter, runtime_spec, [], policy, session.path / ".strata" / DIGESTS_FILE
        )
    except Exception:  # noqa: BLE001 - not probed is not settled
        logger.debug("could not probe the database of connection %s", spec.name, exc_info=True)
        return None
    return _run_identity(spec, connection_id, policy, probes, reuse=True)


async def _write_holds(
    session: Any,
    cell_id: str,
    canonical: Any,
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    runtime_spec: ConnectionSpec,
    write_key: str | None,
    policy: Any,
) -> bool:
    """Whether a write cell's stored run still stands for its effects.

    Always under an explicit policy. Under ``write``, in the session that ran it, as
    before; in a later one, while it is the only write cell on its SQLite file and the
    file is exactly as that run left it (``_may_probe``), and then for the rest of that
    session.
    """
    if policy.kind != "write" or _held(session, canonical):
        return True
    left = canonical.params.get(PARAM_WRITE_STATE)
    if left is None or write_key is None or not _may_probe(session, cell_id, spec):
        return False
    now = await asyncio.to_thread(
        _write_state, session, adapter, spec, runtime_spec, write_key, policy
    )
    if now != left:
        return False
    _hold(session, canonical)
    return True


def _held(session: Any, canonical: Any) -> bool:
    """Whether a write cell's stored run stands for this session: it ran here, or a probe
    here found the file as it left it."""
    return canonical.params.get(PARAM_WRITE_SESSION) == session.id or (
        f"{canonical.id}@v={canonical.version}" in _held_in.get(session, ())
    )


def _hold(session: Any, canonical: Any) -> None:
    _held_in.setdefault(session, set()).add(f"{canonical.id}@v={canonical.version}")


def _may_probe(session: Any, cell_id: str, spec: ConnectionSpec) -> bool:
    """Whether a probe may settle a write cell's stored run: it is the only write cell on
    its SQLite file, so no other one may have moved the file, or undo it later. A SQLite
    ``uri`` may name any file, so it counts. Writes from Python, or through another
    database (a DuckDB ``ATTACH``), are not seen, as in the session that ran it."""
    target = _sqlite_file(session, spec)
    for cell in session.notebook_state.cells:
        if cell.id == cell_id or cell.language != CellLanguage.SQL:
            continue
        sql = parse_annotations(cell.source, CellLanguage.SQL).sql
        if sql is None or not sql.write or not sql.connection:
            continue
        other = _find_connection(session, sql.connection)
        if other is None or other.driver != "sqlite" or getattr(other, "path", None) == ":memory:":
            continue
        if not _write_probed(other) or _sqlite_file(session, other) == target:
            return False
    return True


def _sqlite_file(session: Any, spec: ConnectionSpec) -> str:
    """The file a SQLite ``path`` names, as the driver opens it (relative to the notebook,
    no ``~``), links resolved."""
    path = Path(str(getattr(spec, "path", "")))
    return os.path.realpath(path if path.is_absolute() else session.path / path)


def _write_connection_key(session: Any, adapter: DriverAdapter, spec: ConnectionSpec) -> str | None:
    """The connection in a write cell's reopen identity, as a run and a reopen both compute
    it: confined and read-write, with its credential's name but not its values, so a
    staleness pass reaches no secret manager. ``None`` when it cannot be computed."""
    try:
        bare = spec.model_copy(update={"credential": None})
        runtime_spec = _confined(
            session, _resolve_runtime_spec(bare, session.path, auth_env=_auth_env(session)), None
        )
        return _with_credential(
            adapter.canonicalize_connection_id(runtime_spec, read_only=False), spec
        )
    except (CredentialError, LakeError, ValueError, OSError):
        return None


def _write_identity(
    session: Any, write_key: str | None, policy: Any, left: str | None
) -> str | None:
    """What a write cell's run records for a reopen to compare (``sql_reopen_identity``):
    under ``write``, its connection and the state its SQLite file was left in, else this
    session; ``None`` under an explicit policy, which settles its own."""
    if policy.kind != "write" or write_key is None:
        return None
    basis = left or f"session:{session.id}"
    return hashlib.sha256(f"{write_key}\0{basis}".encode()).hexdigest()


def _query_arrow(cursor: Any, query: str, params: tuple[Any, ...]) -> Any:
    """Run *query* for an Arrow table, on a DuckDB or an ADBC cursor.

    DuckDB's ``execute`` holds the rows twice on the way to Arrow; ADBC has only that way.
    """
    sql = getattr(cursor, "sql", None)
    if sql is not None:
        return sql(query, params=params or None).to_arrow_table()
    if params:
        cursor.execute(query, parameters=params)
    else:
        cursor.execute(query)
    return cursor.fetch_arrow_table()


def _split_statements(body: str, dialect: str) -> list[str] | None:
    """The body's statements, sliced out of the text the cell declares.

    Split on tokenizer semicolons, not regenerated from the parse tree: sqlglot
    does not round-trip every construct (it dropped a recursive CTE's column
    list), and a write cell must run what it declares. ``None`` means the body
    could not be tokenized (run it whole); ``[]`` means nothing to run.
    """
    import sqlglot
    from sqlglot.tokens import TokenType

    try:
        tokens = sqlglot.tokenize(body, read=dialect)
    except Exception:  # noqa: BLE001 - any tokenizer failure means "run it whole"
        return None

    # A fragment is a statement only if it holds a token: a trailing comment
    # sent as a statement makes the driver fail with "INTERNAL: (unknown error)".
    cuts = [token.start for token in tokens if token.token_type is TokenType.SEMICOLON]
    code = [token.start for token in tokens if token.token_type is not TokenType.SEMICOLON]

    # Both lists are in source order: one forward walk, not quadratic.
    statements: list[str] = []
    start = 0
    index = 0
    for cut in [*cuts, len(body)]:
        while index < len(code) and code[index] < start:
            index += 1
        if index < len(code) and code[index] < cut:
            statements.append(body[start:cut].strip())
        start = cut + 1
    return statements


def _execute_write_statements(
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    body: str,
    namespace: dict[str, Any],
) -> dict[str, Any]:
    """Open writable and execute each statement with its own bind pass.

    Returns ``{"statements": [{"kind": str, "rows_affected": int | None}, ...]}``
    in source order. ``rows_affected`` is None when the driver reports no count
    (typically DDL); 0 is a real count. A failed statement aborts with partial
    state left in place. Commit failures propagate rather than reporting a
    success that persisted nothing.
    """
    import sqlglot

    from strata.notebook.sql.analyzer import _extract_placeholder_positions

    # Drop bare ``Semicolon`` nodes (trailing comments) as the split does, so
    # the lists align and each kind comes from the parse (text alone reads
    # ``WITH ... INSERT`` as "WITH", not DML).
    parsed = [
        statement
        for statement in sqlglot.parse(
            rewrite_named_to_positional(body, adapter.sqlglot_dialect),
            dialect=adapter.sqlglot_dialect,
        )
        if statement is not None and not isinstance(statement, sqlglot.exp.Semicolon)
    ]
    texts = _split_statements(body, adapter.sqlglot_dialect)
    if texts is None:
        # Untokenizable vendor syntax: run the body whole. Placeholders still
        # come from the regex path.
        prepared = [(body, _statement_kind_from_text(body))]
    elif len(texts) == len(parsed):
        # Run the text as written; the parse only gives the kind.
        prepared = list(zip(texts, (_statement_kind_from_expr(stmt) for stmt in parsed)))
    elif texts:
        # Not parsed one-to-one: infer the kind from the text.
        prepared = [(text, _statement_kind_from_text(text)) for text in texts]
    else:
        # Only comments: send nothing (the driver errors on a bare comment).
        prepared = []

    statements: list[dict[str, Any]] = []
    conn = adapter.open(spec, read_only=False)
    try:
        for stmt_text, stmt_kind in prepared:
            placeholders = _extract_placeholder_positions(stmt_text, adapter.sqlglot_dialect)
            if placeholders:
                stmt_params = resolve_bind_params(placeholders, namespace)
                stmt_to_execute = rewrite_named_to_positional(stmt_text, adapter.sqlglot_dialect)
            else:
                stmt_params = ()
                stmt_to_execute = stmt_text
            cursor = conn.cursor()
            try:
                if stmt_params:
                    cursor.execute(stmt_to_execute, parameters=stmt_params)
                else:
                    cursor.execute(stmt_to_execute)
                # PEP 249: -1 means unavailable, 0 is a real count. DML only:
                # SQLite's ``changes()`` after DDL reports the prior DML's count.
                rows_affected: int | None
                if _is_dml_kind(stmt_kind):
                    rc = getattr(cursor, "rowcount", -1)
                    if isinstance(rc, int) and rc >= 0:
                        rows_affected = rc
                    elif getattr(adapter, "name", None) == "sqlite":
                        # ADBC SQLite never populates cursor.rowcount.
                        rows_affected = _sqlite_last_changes(conn)
                    else:
                        rows_affected = None
                else:
                    rows_affected = None
            finally:
                _safely_close(cursor)
            statements.append({"kind": stmt_kind, "rows_affected": rows_affected})

        # ADBC defaults to autocommit=False; a commit error fails the cell.
        commit = getattr(conn, "commit", None)
        if callable(commit):
            commit()
    finally:
        _safely_close(conn)

    return {"statements": statements}


_DML_KINDS = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE"})


def _is_dml_kind(kind: str) -> bool:
    """``rows_affected`` only applies to DML; DDL is null on display."""
    if not kind:
        return False
    head = kind.split()[0].upper()
    return head in _DML_KINDS


def _sqlite_last_changes(conn: Any) -> int | None:
    """Recover the last DML's row count via ``SELECT changes()``.

    ADBC's SQLite driver always reports ``rowcount`` -1. Errors return None.
    """
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT changes()")
            tbl = cur.fetch_arrow_table()
            rows = tbl.to_pylist()
            if rows:
                # Column is named "changes()"; read by value in case that changes.
                for v in rows[0].values():
                    if isinstance(v, int) and v >= 0:
                        return v
        finally:
            _safely_close(cur)
    except Exception:  # noqa: BLE001
        logger.exception("sqlite changes() probe failed")
    return None


def _statement_kind_from_expr(expr: Any) -> str:
    """Best-effort ``kind`` label for a parsed statement, e.g. ``CREATE TABLE`` or ``INSERT``."""
    if expr is None:
        return "UNKNOWN"
    cls_name = type(expr).__name__.upper()
    if cls_name in {"CREATE", "DROP"}:
        kind_arg = expr.args.get("kind") if hasattr(expr, "args") else None
        kind_str = (kind_arg or "TABLE").upper() if isinstance(kind_arg, str) else "TABLE"
        return f"{cls_name} {kind_str}"
    if cls_name in {"ALTERTABLE", "ALTER"}:
        return "ALTER TABLE"
    return cls_name


def _statement_kind_from_text(text: str) -> str:
    """Fallback kind when sqlglot can't parse: the first keyword after comments, uppercased."""
    cleaned = text.lstrip()
    while cleaned.startswith("--"):
        nl = cleaned.find("\n")
        cleaned = cleaned[nl + 1 :].lstrip() if nl != -1 else ""
    head = cleaned.split(None, 2)
    if not head:
        return "UNKNOWN"
    first = head[0].upper().rstrip(";")
    if first in {"CREATE", "DROP", "ALTER"} and len(head) > 1:
        return f"{first} {head[1].upper().rstrip(';')}"
    return first or "UNKNOWN"


def _synthesize_write_result_table(stats: dict[str, Any]) -> Any:
    """Per-statement Arrow table for a write cell: ``stmt``, ``kind``, ``rows_affected``."""
    import pyarrow as pa

    statements = stats.get("statements") or []
    return pa.table(
        {
            "stmt": pa.array(
                list(range(1, len(statements) + 1)),
                type=pa.int32(),
            ),
            "kind": pa.array(
                [s.get("kind", "UNKNOWN") for s in statements],
                type=pa.string(),
            ),
            "rows_affected": pa.array(
                [s.get("rows_affected") for s in statements],
                type=pa.int64(),
            ),
        }
    )


def _credentials(session: ExecutorHost) -> CredentialResolver:
    """Named credentials as this notebook, run by this principal, sees them, secret-manager
    values included."""
    from strata.auth.principal import get_principal

    principal = get_principal()
    return CredentialResolver.from_config(
        session.lake_config(),
        env=dict(session.notebook_state.env),
        notebook=session.path,
        principal=principal.id if principal is not None else None,
    )


# Drivers whose probe reads a local file, cheap enough for a staleness pass to repeat.
_PROBED_BY_STALENESS = frozenset({"duckdb", "sqlite"})


def _probed_by_staleness(spec: ConnectionSpec) -> bool:
    """Whether a staleness pass may probe *spec*'s database: a local file. A lake's is
    probed alone (``_file_probes``)."""
    return spec.driver in _PROBED_BY_STALENESS


def _file_probes(
    session: ExecutorHost,
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    tables: list[Any],
    policy: Any,
) -> tuple[Any, Any]:
    """The probes of *spec*'s database file alone, no lake attached: what a reopen compares.

    A lake's mounts and catalog snapshots are in the cell's key already, and reaching
    them is a run's work, not a staleness pass's. The file's own tables keep their
    columns here; a mount's or catalog's have none.
    """
    return _run_probes(
        adapter,
        _confined(session, spec, None),
        tables,
        policy,
        session.path / ".strata" / DIGESTS_FILE,
    )


def _reopen_identity(connection_id: str, policy: Any, probes: tuple[Any, Any] | None = None) -> str:
    """The connection and cache policy, and what the probes gave, when *probes* is set."""
    digest = hashlib.sha256(connection_id.encode() + b"|" + policy.salt)
    for token in probes or ():
        value = b"" if token is None else token.value
        digest.update(len(value).to_bytes(8, "big") + value)
    return digest.hexdigest()


def _run_identity(
    spec: ConnectionSpec,
    connection_id: str,
    policy: Any,
    probes: tuple[Any, Any] | None,
    *,
    reuse: bool,
) -> str | None:
    """The identity a run records when its probes settle it, so a staleness pass that
    probes again can compare. ``None`` when they do not: no probe ran, the database is
    not one a pass probes, the rows are not reused (*reuse*), or the token is good for
    this session only."""
    if probes is None or not reuse or not _probed_by_staleness(spec):
        return None
    freshness = probes[0]
    if freshness is not None and freshness.is_session_only:
        return None
    return _reopen_identity(connection_id, policy, probes)


def _stored_key(
    annotations: CellAnnotations, provenance_hash: str, var_provenance: str, output_name: str
) -> str:
    """The key a run's result is stored under: a ``-- @stochastic`` run's is its own, so
    every sample is kept and none is a cache hit (as a Python cell's)."""
    if annotations.stochastic:
        return run_output_key(provenance_hash, uuid.uuid4().hex, output_name)
    return var_provenance


def sql_reopen_identity(cell: Any, session: Any, *, probe: bool = False) -> str | None:
    """What a reopened SQL cell's cached rows depend on beyond its query.

    The connection and cache policy, which the generic triplet does not see.
    ``forever``, ``session`` and ``ttl`` settle here (this session's salt, this
    moment's ttl bucket). ``fingerprint`` and ``snapshot`` need a query to the
    source: ``None``. With *probe*, the reverse: the identity those policies give once
    a local database (``_probed_by_staleness``) is probed, as a run records it
    (``_run_identity``), and ``None`` for a policy that needs no probe. A write cell's
    ``write`` is ``_write_reopen_identity``'s.
    """
    annotations = parse_annotations(cell.source, CellLanguage.SQL)
    if annotations.sql is None or not annotations.sql.connection:
        return None
    spec = _find_connection(session, annotations.sql.connection)
    if spec is None:
        return None
    try:
        adapter = get_adapter(spec.driver)
    except KeyError:
        return None
    # The identity reads a BigQuery key file, so a refused one is never opened.
    if database_problem(spec, session.path, session.lake_config()) is not None:
        return None
    analysis = analyze_sql_cell(cell.source, dialect=adapter.sqlglot_dialect)
    write = annotations.sql.write
    try:
        policy = resolve_cache_policy(
            write_cache_policy(annotations) if write else analysis.cache_policy,
            capabilities=adapter.capabilities,
            session_id=session.id,
        )
    except CachePolicyError:
        return None
    if policy.kind == "write":
        return _write_reopen_identity(cell, session, adapter, spec, analysis, policy, probe=probe)
    probed = policy.freshness_required
    if probe != probed:
        return None
    if probed and not (
        _probed_by_staleness(spec)
        and not write
        and not annotations.nocache
        and not analysis.unresolved_tables
    ):
        return None
    try:
        # No credentials: resolving may hit a secret manager, and the identity
        # carries only the credential's name.
        runtime_spec = _resolve_runtime_spec(spec, session.path, auth_env=_auth_env(session))
        connection_id = _with_credential(
            adapter.canonicalize_connection_id(runtime_spec, read_only=True), spec
        )
    except (CredentialError, ValueError, OSError):
        return None
    if not probed:
        return _reopen_identity(connection_id, policy)
    try:
        probes = _file_probes(session, adapter, runtime_spec, analysis.tables, policy)
    except Exception:  # noqa: BLE001 - an unreadable database is not settled
        logger.debug("could not probe the database of cell %s", cell.id, exc_info=True)
        return None
    return _run_identity(spec, connection_id, policy, probes, reuse=True)


def _write_reopen_identity(
    cell: Any,
    session: Any,
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    analysis: Any,
    policy: Any,
    *,
    probe: bool,
) -> str | None:
    """A default write cell's reopen identity, as its runs record it (``_write_identity``).

    Without a probe, settled in a session that holds its stored run (``_held``); else
    ``None``. With *probe*, when a probe may settle it (``_may_probe``), the identity its
    SQLite file gives now, which is its run's while the file is as the run left it.
    """
    write_key = _write_connection_key(session, adapter, spec)
    if write_key is None:
        return None
    canonical = session.get_artifact_manager().artifact_store.get_latest_version(
        f"nb_{session.notebook_state.id}_cell_{cell.id}_var_{analysis.name}"
    )
    left = canonical.params.get(PARAM_WRITE_STATE) if canonical is not None else None
    if not probe:
        if canonical is not None and _held(session, canonical):
            return _write_identity(session, write_key, policy, left)
        return None
    if not _write_probed(spec) or canonical is None or left is None:
        return None
    if not _may_probe(session, cell.id, spec):
        return None
    try:
        runtime_spec = _confined(
            session, _resolve_runtime_spec(spec, session.path, auth_env=_auth_env(session)), None
        )
    except (CredentialError, LakeError, ValueError, OSError):
        return None
    # Not held: a run probes again, so a file changed after this pass is seen.
    now = _write_state(session, adapter, spec, runtime_spec, write_key, policy)
    return _write_identity(session, write_key, policy, now) if now is not None else None


# The files the server opens for a connection, by driver.
_OPENED_FILES = {
    "duckdb": ("path",),
    "sqlite": ("path",),
    "bigquery": ("credentials_path", "write_credentials_path"),
}


def _confined(session: ExecutorHost, spec: ConnectionSpec, lake: Any) -> ConnectionSpec:
    """In service mode, a connection confined to its own database and lake.

    SQL cells run in the server process. DuckDB is confined by
    ``duckdb._confine`` to its lake's locations; a SQLite write cell is refused
    statements that reach other files (``confined_write_violation``). The files
    it opens are opened by their resolved paths, checked again here, so a link
    changed since ``database_problem`` ran is not followed.

    Raises:
        LakeError: a file it opens is not one the notebook may read.
    """
    config = session.lake_config()
    if getattr(config, "deployment_mode", "personal") != "service":
        return spec
    update: dict[str, Any] = {}
    extras = spec.model_extra or {}
    for key in _OPENED_FILES.get(spec.driver, ()):
        value = extras.get(key, getattr(spec, key, None))
        if isinstance(value, str) and value and value != ":memory:":
            update[key] = os.path.realpath(value)
    if update:
        problem = database_problem(spec.model_copy(update=update), session.path, config)
        if problem is not None:
            raise LakeError(problem)
    if spec.driver in ("duckdb", "sqlite"):
        update["confine_to"] = list(lake.locations) if lake else []
    return spec.model_copy(update=update) if update else spec


def database_problem(spec: ConnectionSpec, notebook_dir: Any, config: Any) -> str | None:
    """Why a service-mode SQL cell may not open *spec*'s database file, or None.

    The file is opened by the server process, so it must be one the notebook
    may read: see ``local_database_problem``. A SQLite ``uri`` is refused, since
    its parameters can name any file. A BigQuery connection must name a key
    file, in the notebook's directory.
    """
    from pathlib import Path

    if getattr(config, "deployment_mode", "personal") != "service":
        return None
    if spec.driver == "bigquery":
        return _key_file_problem(spec, notebook_dir)
    if spec.driver not in ("duckdb", "sqlite"):
        return None
    if spec.driver == "sqlite" and getattr(spec, "uri", None):
        return "a SQLite `uri` is not allowed on this server; name the database file with `path`"
    path = getattr(spec, "path", None)
    if not isinstance(path, str) or not path or path == ":memory:":
        return None
    problem = local_database_problem(str(Path(str(notebook_dir)) / path), notebook_dir, config)
    if problem is None:
        return None
    return f"the database {path} is outside this notebook's directory and {problem}"


def _key_file_problem(spec: ConnectionSpec, notebook_dir: Any) -> str | None:
    """Why a service-mode BigQuery connection may not read its key files, or None."""
    from pathlib import Path

    own = Path(os.path.realpath(str(notebook_dir)))
    extras = spec.model_extra or {}
    # Without a key file the driver falls back to the server's own Google credentials.
    if not extras.get("credentials_path", getattr(spec, "credentials_path", None)):
        return (
            "a BigQuery connection on this server needs `credentials_path`, a "
            "service-account key file in this notebook's directory; without one it "
            "would use the server's own Google credentials"
        )
    for key in ("credentials_path", "write_credentials_path"):
        value = extras.get(key, getattr(spec, key, None))
        if not isinstance(value, str) or not value:
            continue
        if own not in Path(os.path.realpath(Path(str(notebook_dir)) / value)).parents:
            return (
                f"`{key}` {value} is outside this notebook's directory, "
                "and this server reads a key file only from there"
            )
    return None


def _with_credential(connection_id: str, spec: ConnectionSpec) -> str:
    """Fold the credential's name into the connection's identity.

    Different credentials can see different objects, so cache entries are not
    shared; values stay out, so rotating a secret keeps every entry.
    """
    identity = credential_identity(spec.credential)
    if not identity:
        return connection_id
    return hashlib.sha256(f"{connection_id}|{identity}".encode()).hexdigest()


def _resolve_runtime_spec(
    spec: ConnectionSpec,
    notebook_dir: Any,
    credentials: CredentialResolver | None = None,
    auth_env: dict[str, str] | None = None,
) -> ConnectionSpec:
    """Return a spec copy with relative file paths and the credential resolved.

    The credential is resolved into ``auth`` beneath the block's own entries,
    so adapters never see names; ``CredentialError`` names it on failure.
    Relative paths (and BigQuery's ``credentials_path`` /
    ``write_credentials_path``) are rebased on the notebook directory, since the
    server's CWD is unrelated. ``uri`` passes through as-is. With *auth_env*
    (see ``_auth_env``), ``${VAR}`` in ``auth`` is resolved from it here, so the
    driver never reads the server's environment.
    """
    from pathlib import Path

    nb_dir = Path(str(notebook_dir))

    def _rebase(value: Any) -> Any:
        # Rebased, the driver would open a real file named ``:memory:``.
        if not isinstance(value, str) or not value or value == ":memory:":
            return value
        p = Path(value)
        if p.is_absolute():
            return value
        return str((nb_dir / p).resolve())

    update: dict[str, Any] = {}
    raw_path = getattr(spec, "path", None)
    new_path = _rebase(raw_path)
    if new_path != raw_path:
        update["path"] = new_path

    # Driver-specific paths may be Pydantic extras (BigQuery's credentials_path);
    # ConnectionSpec has ``extra='allow'``, so ``model_copy`` accepts them.
    extras = getattr(spec, "model_extra", None) or {}
    for key in ("credentials_path", "write_credentials_path"):
        raw_value = extras.get(key) if key in extras else getattr(spec, key, None)
        new_value = _rebase(raw_value)
        if new_value != raw_value:
            update[key] = new_value

    auth = dict(spec.auth)
    if auth_env is not None:
        for key, value in auth.items():
            if value.startswith("${") and value.endswith("}"):
                if value[2:-1] not in auth_env:
                    raise CredentialError(
                        f"auth.{key} references {value}, which this notebook's env does not set"
                    )
                auth[key] = auth_env[value[2:-1]]
        if auth != spec.auth:
            update["auth"] = auth
    if spec.credential:
        resolved = (credentials or CredentialResolver()).resolve(spec.credential)
        update["auth"] = {**resolved, **auth}

    if not update:
        return spec
    return spec.model_copy(update=update)


def _auth_env(session: ExecutorHost) -> dict[str, str] | None:
    """What ``${VAR}`` in connection auth reads in service mode: the notebook's env.

    ``None`` (personal mode) leaves it to the driver, which reads the server's
    environment; on a shared server that would send it to a member-chosen host.
    """
    if getattr(session.lake_config(), "deployment_mode", "personal") != "service":
        return None
    return dict(session.notebook_state.env)


def _load_upstream_variables(
    session: ExecutorHost,
    cell_id: str,
    references: list[str],
    after: list[str],
) -> tuple[dict[str, Any], dict[str, str], dict[str, str]]:
    """Load upstream values, their artifact hashes, and their refs.

    Returns ``(namespace, upstream_input_hashes, input_refs)``. Hashes feed
    provenance, with each ``-- @after`` upstream's last run (``keys.after_run``): it binds
    nothing, but what it wrote is what this cell reads. Its artifacts are not refs, which
    staleness compares with the wired inputs (``_upstream_moved_under``). Refs
    (``{strata://artifact/<id>@v=<n>: <id>@v=<n>}``) feed lineage, since a hash names
    no artifact and a bound variable would otherwise be missing from the chain.
    """
    namespace: dict[str, Any] = {}
    hashes: dict[str, str] = {}
    refs: dict[str, str] = {}
    cell = next((c for c in session.notebook_state.cells if c.id == cell_id), None)
    if cell is None:
        return namespace, hashes, refs

    artifact_mgr = session.get_artifact_manager()
    notebook_id = session.notebook_state.id
    references_set = set(references)

    for after_id in after:
        if after_id == cell_id:
            continue  # no edge, as cellgraph reads it
        # ``@`` starts no variable name, so it cannot meet a bound one.
        hashes[f"@after:{after_id}"] = after_run(session, cell_id, after_id)

    for upstream_id in cell.upstream_ids:
        upstream_cell = next(
            (c for c in session.notebook_state.cells if c.id == upstream_id),
            None,
        )
        if upstream_cell is None:
            continue
        # Only the names wired from this upstream: an earlier definer of a shadowed name
        # must not bind in place of its real producer.
        for var_name in sorted(session.wired_variables(cell_id, upstream_id)):
            if var_name not in references_set:
                continue
            canonical_id = f"nb_{notebook_id}_cell_{upstream_id}_var_{var_name}"
            artifact = artifact_mgr.artifact_store.get_latest_version(canonical_id)
            if artifact is None:
                continue
            hashes[var_name] = artifact.provenance_hash
            ref = f"{canonical_id}@v={artifact.version}"
            refs[f"strata://artifact/{ref}"] = ref
            blob = artifact_mgr.load_artifact_data(canonical_id, artifact.version)
            content_type = _content_type_of(artifact)
            namespace[var_name] = _deserialize_blob(blob, content_type)

    return namespace, hashes, refs


def _content_type_of(artifact: Any) -> str:
    return artifact.params.get("content_type", "json/object")


class PickledObject:
    """A pickled upstream value, left unloaded; its type name is what a ``BindError`` shows."""


def _deserialize_blob(blob: bytes, content_type: str) -> Any:
    """Decode just enough of an artifact for a SQL bind: the scalar and Arrow paths."""
    if content_type == "application/x-r-rds":
        beside = json_beside_rds(blob)
        return blob if beside is None else json.loads(beside)
    if content_type == "json/object":
        try:
            return json.loads(blob)
        except (ValueError, TypeError):
            return None
    if content_type == "arrow/ipc":
        # A table is not bindable, but is loaded so the bind layer raises the right BindError.
        try:
            import pyarrow as pa

            table = pa.ipc.open_stream(blob).read_all()
        except Exception:  # noqa: BLE001
            return blob
        # datetime / Decimal / UUID / bytes values are stored as 1-row scalar tables.
        if (table.schema.metadata or {}).get(_META_SHAPE) == _SHAPE_SCALAR:
            return _extract_scalar_from_table(table)
        return table
    if content_type == "pickle/object":
        # Unpickling would run the producing cell's code as the server user.
        return PickledObject()
    return blob


def _run_probes(
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    tables: list[Any],
    policy: Any,
    digests_path: Path,
) -> tuple[Any, Any]:
    """Run freshness and schema probes per the resolved policy. *digests_path* is the
    notebook's digest cache, which a local database's contents are keyed through.

    Adapters with ``needs_separate_probe_conn`` (Postgres) get their own
    connection, since stats are frozen inside the query connection's transaction.
    """
    freshness = None
    schema_fp = None
    probe_conn = adapter.open(spec, read_only=True)
    try:
        if policy.freshness_required:
            freshness = adapter.probe_freshness(probe_conn, tables, digests_path=digests_path)
        if policy.schema_required:
            schema_fp = adapter.probe_schema(probe_conn, tables)
    finally:
        _safely_close(probe_conn)
    return freshness, schema_fp


def _moved_after_query(
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    tables: list[Any],
    policy: Any,
    digests_path: Path,
    probes: tuple[Any, Any] | None,
    lake: Lake | None,
) -> str | None:
    """Why the query's result is not what its key describes, or ``None``: the database
    changed since the run probed it (*probes* is what the probes gave then), or cannot be
    probed again, or a mount of its lake changed or cannot be listed again."""
    if probes is not None:
        try:
            now = _run_probes(adapter, spec, tables, policy, digests_path)
        except Exception as exc:  # noqa: BLE001
            return f"the database of connection {spec.name!r} could not be probed again ({exc})"
        if now != probes:
            return f"the database of connection {spec.name!r} changed while the query ran"
    if lake is None:
        return None
    try:
        return moved_mount(lake)
    except Exception as exc:  # noqa: BLE001
        return f"the connection's mounts could not be checked again ({exc})"


def _previous_pin(artifact_mgr: Any, canonical_id: str, basis: str) -> SnapshotPin | None:
    """The timestamp the last run of this same query was pinned to, if any."""
    canonical = artifact_mgr.artifact_store.get_latest_version(canonical_id)
    if canonical is None:
        return None
    params = canonical.params
    if params.get(PARAM_BASIS) != basis or not params.get(PARAM_AT):
        return None
    return SnapshotPin(at=params[PARAM_AT], valid_until=params.get(PARAM_VALID_UNTIL))


def _previous_snapshots(
    artifact_mgr: Any, canonical_id: str, basis: str
) -> dict[tuple[str, str], int] | None:
    """The catalog snapshots the last run of this same query read, if any."""
    canonical = artifact_mgr.artifact_store.get_latest_version(canonical_id)
    if canonical is None:
        return None
    params = canonical.params
    try:
        rows = json.loads(params.get(PARAM_SNAPSHOT_IDS) or "null")
    except ValueError:
        return None
    if params.get(PARAM_BASIS) != basis or not rows:
        return None
    return {(namespace, name): int(snapshot) for namespace, name, snapshot in rows}


def _snapshot_params(
    basis: str | None, pin: SnapshotPin | None, lake: Lake | None
) -> dict[str, str] | None:
    """What a snapshot cell records on its artifact so a later run reads the same state."""
    if basis is None:
        return None
    if pin is not None:
        return {
            PARAM_BASIS: basis,
            PARAM_AT: pin.at,
            **({PARAM_VALID_UNTIL: pin.valid_until} if pin.valid_until else {}),
        }
    if lake is not None:
        return {PARAM_BASIS: basis, PARAM_SNAPSHOT_IDS: json.dumps(snapshot_rows(lake.snapshots))}
    return None


def _mount_params(lake: Lake) -> dict[str, str]:
    said = mounts_param(lake.mount_reads())
    return {"mounts_read": json.dumps(said, sort_keys=True)} if said else {}


def _with_reads(result: dict[str, Any], lake: Lake | None) -> dict[str, Any]:
    """Add the catalog tables the query read, for the table index."""
    result["table_reads"] = lake.reads if lake is not None else []
    return result


def _report_snapshots(result: dict[str, Any], lake: Lake | None) -> dict[str, Any]:
    """Say which catalog snapshots a snapshot cell shows."""
    if lake is None:
        return result
    catalog, _ = lake_options(lake.spec)
    pinned = ", ".join(
        f"{catalog}.{namespace}.{name} at snapshot {snapshot}"
        for namespace, name, snapshot in snapshot_rows(lake.snapshots)
    )
    result["stdout"] = (result.get("stdout") or "") + f"State of {pinned}.\n"
    return result


def _take_pin(adapter: Any, spec: ConnectionSpec, tables: list[Any]) -> SnapshotPin:
    """A new pin at the warehouse's current time, with its retention horizon."""
    conn = adapter.open(spec, read_only=True)
    try:
        at = adapter.snapshot_timestamp(conn)
        return SnapshotPin(at=at, valid_until=adapter.retention_until(conn, tables, at))
    finally:
        _safely_close(conn)


def _report_pin(result: dict[str, Any], pin: SnapshotPin | None) -> dict[str, Any]:
    """Say which moment a snapshot cell shows, and how long it stays queryable."""
    if pin is None:
        return result
    horizon = pin.valid_until or "unknown"
    result["stdout"] = (
        result.get("stdout") or ""
    ) + f"State as of {pin.at}; queryable until {horizon}.\n"
    result["snapshot_at"] = pin.at
    result["snapshot_valid_until"] = pin.valid_until
    return result


def _execute_query(
    adapter: DriverAdapter,
    spec: ConnectionSpec,
    analysis: Any,
    params: tuple[Any, ...],
    *,
    at: str | None = None,
    lake: Lake | None = None,
) -> Any:
    """Open a read-only connection, run the rewritten query, fetch Arrow.

    With *at*, every table is read as of that timestamp (a snapshot cell).
    """
    rewritten = rewrite_named_to_positional(analysis.sql_body, adapter.sqlglot_dialect)
    if at is not None:
        rewritten = cast("TimeTravelAdapter", adapter).pin_query(rewritten, at)
    if lake is not None:
        catalog, _ = lake_options(lake.spec)
        if catalog and scanned_catalog(lake.spec) is None:
            rewritten = pin_snapshots(rewritten, catalog, lake.snapshots)
    conn = adapter.open(spec, read_only=True)
    try:
        cursor = conn.cursor()
        try:
            return _query_arrow(cursor, rewritten, params)
        finally:
            _safely_close(cursor)
    finally:
        _safely_close(conn)


def _failed(
    session: ExecutorHost,
    cell_id: str,
    source: str,
    spec: ConnectionSpec,
    exc: BaseException,
    tables: list[QualifiedTable],
    *,
    write: bool,
) -> str:
    """The error a failed query shows, with what to do when its cause is known."""
    message = _exception_message(exc)
    hint = unlisted_mount_hint(session, cell_id, source, spec, message, tables, write=write)
    return f"SQL execution failed: {message}" + (f"\n{hint}" if hint else "")


def _exception_message(exc: BaseException) -> str:
    """Walk the exception chain so ADBC's wrapped errors stay visible.

    ADBC often raises a generic ``"INTERNAL: (unknown error)"`` with the useful
    message in a chained exception.
    """
    parts: list[str] = []
    seen: set[str] = set()
    cur: BaseException | None = exc
    while cur is not None:
        msg = str(cur).strip()
        if msg and msg not in seen:
            seen.add(msg)
            parts.append(msg)
        cur = cur.__cause__ or cur.__context__
    return " | ".join(parts) or type(exc).__name__


def _safely_close(handle: Any) -> None:
    if handle is None:
        return
    try:
        handle.close()
    except Exception:  # noqa: BLE001
        logger.exception("error closing handle")
        # Mark it closed anyway. adbc sets ``_closed`` only after
        # ``_stmt.close()`` returns, and a write on a read-only connection
        # raises there; ``__del__`` would then close it again, underflowing the
        # driver's child count as an unraisable error on some unrelated cell.
        if getattr(handle, "_closed", None) is False:
            handle._closed = True


def _serialize_arrow_ipc(table: Any) -> bytes:
    import pyarrow as pa

    # Tagged as a pyarrow.Table: the reader turns untagged tables into pandas when it
    # imports, so the downstream type would depend on the notebook's packages.
    table = _table_from_pyarrow(table)
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue()


_WRITE_STATUS_COLUMNS = ("stmt", "kind", "rows_affected")


def _table_display(table: Any, *, max_rows: int = 5) -> dict[str, Any]:
    """Build a small markdown preview for the cell's display panel.

    ``max_rows`` defaults to 5. Write-cell status tables (detected by their
    ``stmt, kind, rows_affected`` schema, so cache hits match too) are not
    truncated, since their rows are statements rather than data.
    """
    rows = table.num_rows
    cols = table.num_columns
    if tuple(table.schema.names) == _WRITE_STATUS_COLUMNS:
        max_rows = max(max_rows, rows)
    sample = min(rows, max_rows)
    head = table.slice(0, sample).to_pylist() if sample else []
    column_names = list(table.schema.names)

    preview_lines = [f"{rows} rows × {cols} cols"]
    if column_names:
        preview_lines.append("| " + " | ".join(column_names) + " |")
        preview_lines.append("| " + " | ".join("---" for _ in column_names) + " |")
        for row in head:
            preview_lines.append(
                "| " + " | ".join(_format_cell(row.get(c)) for c in column_names) + " |"
            )
        if rows > sample:
            preview_lines.append(f"… {rows - sample} more rows")
    preview = "\n".join(preview_lines)
    return {
        "content_type": "text/markdown",
        "preview": preview,
        "markdown_text": preview,
    }


def _format_cell(value: Any) -> str:
    """Render a value for the markdown preview; ``None`` shows as SQL ``NULL``."""
    if value is None:
        return "NULL"
    return str(value)


def _cache_hit_result(
    artifact_mgr: Any,
    canonical: Any,
    output_name: str,
    start_time: float,
    *,
    session: ExecutorHost | None = None,
    cell_id: str | None = None,
) -> dict[str, Any]:
    blob = artifact_mgr.load_artifact_data(canonical.id, canonical.version)
    import pyarrow as pa

    table = pa.ipc.open_stream(blob).read_all()
    duration_ms = (time.time() - start_time) * 1000
    display_output = _table_display(table)
    uri = f"strata://artifact/{canonical.id}@v={canonical.version}"

    # As on a miss: a hit after reopen would otherwise leave artifact_uris
    # empty and downstream caches stale.
    if session is not None and cell_id is not None:
        cell_state = next(
            (c for c in session.notebook_state.cells if c.id == cell_id),
            None,
        )
        if cell_state is not None:
            cell_state.artifact_uris[output_name] = uri
            cell_state.artifact_uri = uri
    return {
        "success": True,
        "outputs": {
            output_name: {
                "content_type": "arrow/ipc",
                "bytes": len(blob),
                "preview": display_output["preview"],
            }
        },
        "display_outputs": [display_output],
        "display_output": display_output,
        "stdout": "",
        "stderr": "",
        "error": None,
        "cache_hit": True,
        "duration_ms": int(duration_ms),
        "execution_method": "cached",
        "artifact_uri": uri,
        "mutation_warnings": [],
    }


def _error_result(message: str, start_time: float) -> dict[str, Any]:
    duration_ms = (time.time() - start_time) * 1000
    return {
        "success": False,
        "outputs": {},
        "display_outputs": [],
        "display_output": None,
        "stdout": "",
        "stderr": "",
        "error": message,
        "cache_hit": False,
        "duration_ms": int(duration_ms),
        "execution_method": "sql",
        "artifact_uri": None,
        "mutation_warnings": [],
    }
