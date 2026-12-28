"""A DuckDB connection over the organization's lake: its catalog and mounts.

A DuckDB connection can name a catalog (the server's ``[tool.strata] catalogs``
or, in personal mode, the notebook's ``[catalogs.<name>]``) and the mounts it
reads::

    [connections.lake]
    driver = "duckdb"
    path = ":memory:"
    catalog = "lake"
    mounts = ["raw"]

Cells query ``lake.<namespace>.<table>`` and each mount as a view. Every catalog
table read is an input like an ``@table``: its snapshot is folded into
provenance and pinned in the query (``AT (VERSION => id)``), so a new snapshot
makes the cell stale. Mount fingerprints are folded too.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import sqlglot
from sqlglot import exp

from strata.notebook.annotations import parse_annotations
from strata.notebook.models import CellLanguage, TableSpec
from strata.notebook.sql.adapter import QualifiedTable
from strata.notebook.sql.time_travel import splice_after_tables

if TYPE_CHECKING:
    from strata.notebook.executor_host import ExecutorHost
    from strata.notebook.models import ConnectionSpec, MountSpec, NotebookState
    from strata.notebook.mounts import MountRead, MountResolver


# Artifact transform param a ``-- @cache snapshot`` cell records: the
# ``[namespace, table, snapshot]`` rows its query read.
PARAM_SNAPSHOT_IDS = "sql_snapshot_ids"


_READABLE_CATALOGS = frozenset({"rest", "glue", "sql"})


class LakeError(ValueError):
    """The connection's catalog or a mount cannot be resolved."""


@dataclass
class Lake:
    """What a cell's lake connection resolved to."""

    spec: ConnectionSpec
    fingerprints: list[str] = field(default_factory=list)
    # (namespace, table) → the snapshot the query reads.
    snapshots: dict[tuple[str, str], int] = field(default_factory=dict)
    # Each catalog table read, as a table-index entry (see notebook/table_index.py).
    reads: list[dict[str, Any]] = field(default_factory=list)
    # Where each read that was loaded found its table, by URI (for the output's leaf).
    table_locations: dict[str, str] = field(default_factory=dict)
    # Service mode only (see duckdb._confine): each mount's root, the catalog's endpoint
    # and each catalog table's location, readable once confined.
    locations: list[str] = field(default_factory=list)
    # Tables the scoped catalog secret or confinement needs that no load located (pinned
    # ones): found by locate_tables only once the cache misses, so a cache hit needs no
    # catalog.
    unlocated: list[TableSpec] = field(default_factory=list)
    # A SQL catalog's tables, which DuckDB cannot attach: each becomes a view over its
    # metadata file, found by locate_tables once the cache misses.
    scanned: list[TableSpec] = field(default_factory=list)
    # Each mount the query reads, with the fingerprint its key took, to check after the
    # query (:func:`moved_mount`): it reads the live folder or prefix.
    mounts: list[tuple[MountSpec, str]] = field(default_factory=list)
    mount_resolver: MountResolver | None = None

    def mount_reads(self) -> list[MountRead]:
        """The mounts the output records as inputs."""
        from strata.notebook.mounts import by_address, mount_read

        if self.mount_resolver is None:
            return []
        resolver = self.mount_resolver
        reads = by_address(mount_read(resolver, m, component) for m, component in self.mounts)
        return list(reads.values())


def lake_options(spec: ConnectionSpec) -> tuple[str | None, list[str]]:
    """The catalog name and mount names a connection declares."""
    if spec.driver != "duckdb":
        return None, []
    catalog = getattr(spec, "catalog", None)
    mounts = getattr(spec, "mounts", None) or []
    return (str(catalog) if catalog else None), [str(m) for m in mounts]


def with_notebook_catalogs(config: Any, notebook_state: NotebookState) -> Any:
    """*config* with the notebook's ``[catalogs.<name>]`` added, in personal mode only.

    A notebook entry wins over a server one of the same name, as a notebook's
    worker does. Service mode reads only the catalogs the server configures.
    """
    catalogs = getattr(notebook_state, "catalogs", None)
    if not catalogs or getattr(config, "deployment_mode", "personal") == "service":
        return config
    return config.model_copy(update={"catalogs": {**(config.catalogs or {}), **catalogs}})


def _table_spec(catalog: str, table: QualifiedTable) -> TableSpec:
    uri = f"{catalog}:{table.schema}.{table.name}"
    return TableSpec(name="lake_" + hashlib.sha256(uri.encode()).hexdigest()[:16], uri=uri)


def catalog_table(catalog: str, table: QualifiedTable) -> tuple[str, str] | None:
    """The ``(namespace, table)`` *table* names in *catalog*, or None.

    DuckDB names are case-insensitive and the default schema may be omitted
    (``lake.taxi.trips``, ``LAKE.taxi.trips``, ``lake.trips``). A form this
    misses is read live and never goes stale.
    """
    name = catalog.lower()
    if (table.catalog or "").lower() == name:
        return (table.schema, table.name) if table.schema else None
    if not table.catalog and (table.schema or "").lower() == name:
        # ``<catalog>.<table>``: DuckDB fills in the default schema.
        return ("main", table.name)
    return None


def _catalog_tables(catalog: str, tables: list[QualifiedTable]) -> list[TableSpec]:
    named = [_namespaced(catalog, t) for t in tables]
    specs = {spec.uri: spec for spec in named if spec is not None}
    return [specs[uri] for uri in sorted(specs)]


def _namespaced(catalog: str, table: QualifiedTable) -> TableSpec | None:
    found = catalog_table(catalog, table)
    if found is None:
        return None
    namespace, name = found
    return _table_spec(catalog, QualifiedTable(catalog=catalog, schema=namespace, name=name))


def lake_tables(notebook_state: NotebookState, source: str) -> list[TableSpec]:
    """The catalog tables a SQL cell reads, as ``@table`` declarations.

    Staleness and generic provenance fold these with the cell's own ``@table``
    declarations. A ``-- @cache snapshot`` cell reads the snapshots it pinned, so
    a new one does not make it stale.
    """
    annotations = parse_annotations(source, CellLanguage.SQL)
    if annotations.sql is None or not annotations.sql.connection or annotations.sql.write:
        return []
    if annotations.cache is not None and annotations.cache.kind == "snapshot":
        return []
    spec = next(
        (c for c in notebook_state.connections if c.name == annotations.sql.connection), None
    )
    if spec is None:
        return []
    catalog, _ = lake_options(spec)
    if not catalog:
        return []
    from strata.notebook.sql.analyzer import analyze_sql_cell

    return _catalog_tables(catalog, analyze_sql_cell(source, dialect="duckdb").tables)


def resolve_lake(
    session: ExecutorHost,
    cell_id: str,
    source: str,
    spec: ConnectionSpec,
    tables: list[QualifiedTable],
    pinned: dict[tuple[str, str], int] | None = None,
) -> Lake:
    """Resolve the catalog, the mounts and the snapshot of every table read.

    A table in *pinned* (``(namespace, table)`` to snapshot) reads that snapshot
    rather than the current one.

    Raises:
        LakeError: naming what could not be resolved, rather than reading something else.
    """
    catalog, mount_names = lake_options(spec)
    lake = Lake(spec=spec)
    update: dict[str, Any] = {}
    config = with_notebook_catalogs(session.lake_config(), session.notebook_state)
    confined = getattr(config, "deployment_mode", "personal") == "service"
    env = dict(session.notebook_state.env)
    if catalog:
        properties = (getattr(config, "catalogs", None) or {}).get(catalog)
        if properties is None and catalog in session.notebook_state.catalogs:
            raise LakeError(
                f"catalog {catalog!r} is defined in notebook.toml, and a server in service "
                "mode reads only the catalogs it configures"
            )
        if properties is None:
            raise LakeError(f"catalog {catalog!r} is not configured on this server")
        from strata.notebook.credentials import (
            CredentialError,
            CredentialResolver,
            resolve_catalog_properties,
        )

        try:
            update["catalog_properties"] = resolve_catalog_properties(
                properties,
                CredentialResolver.from_config(config, env=env, notebook=session.path),
            )
        except CredentialError as exc:
            raise LakeError(f"catalog {catalog!r}: {exc}") from exc
        from strata.notebook.sql.drivers.duckdb import catalog_kind

        kind = catalog_kind(update["catalog_properties"])
        if kind not in _READABLE_CATALOGS:
            # Before any table is loaded, so this is the error the cell shows.
            raise LakeError(
                f"DuckDB reads REST, Glue and SQL catalogs; catalog {catalog!r} is {kind!r}"
            )
        from strata.notebook.sql.drivers.duckdb import catalog_endpoint, secret_scoped_to_tables
        from strata.notebook.table_index import table_read
        from strata.notebook.tables import (
            fingerprint_tables,
            random_fingerprint,
            resolve_table_snapshot,
        )

        endpoint = catalog_endpoint(update["catalog_properties"])
        if confined and endpoint is not None:
            lake.locations.append(endpoint)
        # The catalog's S3 secret answers only for these (duckdb._attach_catalog).
        catalog_locations: list[str] | None = (
            [] if secret_scoped_to_tables(update["catalog_properties"]) else None
        )
        pinned = pinned or {}
        specs = {_table_key(spec): spec for spec in _catalog_tables(catalog, tables)}
        if kind == "sql":
            lake.scanned = list(specs.values())
        # Where each table these loads found lives, so none is loaded again to locate it.
        loaded: dict[str, str] = {}
        _, snapshots = fingerprint_tables(
            [spec for key, spec in specs.items() if key not in pinned],
            config,
            env,
            notebook=session.path,
            locations=loaded,
        )
        for (namespace, name), table_spec in specs.items():
            if (namespace, name) in pinned:
                snapshot = pinned[(namespace, name)]
            elif table_spec.name in snapshots:
                snapshot = snapshots[table_spec.name]
            else:
                # Unresolved the first time: ask again, so the cell fails with the catalog's
                # reason or reads what a retry found.
                try:
                    snapshot = resolve_table_snapshot(
                        table_spec, config, env, notebook=session.path
                    )
                except ValueError as exc:
                    raise LakeError(f"table {table_spec.uri}: {exc}") from exc
            lake.reads.append(table_read(table_spec.uri, snapshot, config))
            if snapshot is None:
                # No snapshots yet: read it unpinned, and never cache what was read.
                lake.fingerprints.append(f"{table_spec.name}:table:empty:{random_fingerprint()}")
            else:
                lake.snapshots[(namespace, name)] = snapshot
                # From the snapshot the query reads, so a catalog that answered only on retry
                # still gives a reproducible hash (fingerprint_tables invents a random one
                # otherwise).
                lake.fingerprints.append(f"{table_spec.name}:table:{table_spec.uri}:{snapshot}")
            found = loaded.get(table_spec.name)
            if found is not None:
                lake.table_locations[table_spec.uri] = found
            location = _directory(found) if found is not None else None
            if location is None and confined and (namespace, name) not in pinned:
                # An unpinned cell may probe its confined connection before the cache check.
                location = _table_location(table_spec, config, env, notebook=session.path)
            if location is None:
                if confined or catalog_locations is not None:
                    lake.unlocated.append(table_spec)
                continue
            if confined:
                lake.locations.append(location)
            if catalog_locations is not None:
                catalog_locations.append(location)
        if catalog_locations is not None:
            update["catalog_locations"] = catalog_locations
    if mount_names:
        update["mount_sources"] = _mount_sources(
            session, cell_id, source, mount_names, lake, config if confined else None
        )
        if confined:
            lake.locations.extend(_mount_location(m["uri"]) for m in update["mount_sources"])
    if update:
        lake.spec = spec.model_copy(update=update)
    return lake


def locate_tables(session: ExecutorHost, lake: Lake, spec: ConnectionSpec) -> ConnectionSpec:
    """*spec* with the locations of the tables ``resolve_lake`` left unlocated, and the
    metadata file each scanned table is read from.

    For just before the query runs, once the cache has missed. In service mode they
    join ``lake.locations`` too, so confine the connection after this. Blocking.

    Raises:
        LakeError: the catalog could not load one.
    """
    config = with_notebook_catalogs(session.lake_config(), session.notebook_state)
    env = dict(session.notebook_state.env)
    if lake.scanned:
        scans = []
        for table in lake.scanned:
            namespace, name = _table_key(table)
            metadata, location = _scanned_table(table, config, env, notebook=session.path)
            scans.append(
                {
                    "namespace": namespace,
                    "name": name,
                    "metadata": metadata,
                    "location": location,
                    "snapshot": lake.snapshots.get((namespace, name)),
                }
            )
        lake.scanned = []
        spec = spec.model_copy(update={"catalog_scans": scans})
    if not lake.unlocated:
        return spec
    found = [_table_location(t, config, env, notebook=session.path) for t in lake.unlocated]
    lake.unlocated = []
    if getattr(config, "deployment_mode", "personal") == "service":
        lake.locations.extend(found)
    scoped = getattr(spec, "catalog_locations", None)
    if scoped is None:
        # A catalog that vends its own keys: its secret is not scoped.
        return spec
    return spec.model_copy(update={"catalog_locations": [*scoped, *found]})


def _table_key(table_spec: TableSpec) -> tuple[str, str]:
    namespace, _, name = table_spec.uri.partition(":")[2].rpartition(".")
    return namespace, name


def snapshot_problem(catalog: str, analysis: Any) -> str | None:
    """Why ``-- @cache snapshot`` cannot pin this DuckDB query, or None.

    Only the catalog's tables have snapshots that can be read again; a mount, a
    table in the connection's own database or one named at run time can change
    under the pin.
    """
    if analysis.unresolved_tables:
        return (
            "@cache snapshot needs every table the query reads named in it; "
            f"{analysis.unresolved_tables[0]} is named at run time"
        )
    for table in analysis.tables:
        if catalog_table(catalog, table) is None:
            return (
                "@cache snapshot on a DuckDB connection reads only tables of its catalog "
                f"{catalog!r}, whose snapshots can be read again; {table.render()} is not one"
            )
    return None


def snapshot_rows(snapshots: dict[tuple[str, str], int]) -> list[list[Any]]:
    """*snapshots* as sorted ``[namespace, table, snapshot]`` rows, for JSON."""
    return sorted([namespace, name, snapshot] for (namespace, name), snapshot in snapshots.items())


def _table_location(
    table_spec: TableSpec, config: Any, env: dict[str, str], *, notebook: Path
) -> str:
    """Where a catalog table's metadata and data files live, as a directory.

    Files outside it (a ``write.data.path`` elsewhere) are refused to a
    confined handle, and the query fails naming the file.
    """
    from strata.iceberg.catalog import PyIcebergCatalog

    try:
        with PyIcebergCatalog(config, env, notebook=notebook) as catalog:
            location = catalog.load_table(table_spec.uri).location()
    except Exception as exc:  # the catalog's own error types vary by backend
        raise LakeError(f"table {table_spec.uri}: {exc}") from exc
    return _directory(location)


def _scanned_table(
    table_spec: TableSpec, config: Any, env: dict[str, str], *, notebook: Path
) -> tuple[str, str]:
    """The metadata file a scanned table is read from, and where its files live.

    Its current metadata file, which holds every snapshot it still keeps, the pinned one
    included.

    Raises:
        LakeError: it cannot be loaded, or lives where DuckDB has no credentials for it.
    """
    from strata.iceberg.catalog import PyIcebergCatalog

    try:
        with PyIcebergCatalog(config, env, notebook=notebook) as catalog:
            table = catalog.load_table(table_spec.uri)
            metadata, location = table.metadata_location, _directory(table.location())
    except Exception as exc:  # the catalog's own error types vary by backend
        raise LakeError(f"table {table_spec.uri}: {exc}") from exc
    if not metadata.startswith(("file:", "s3://", "/")):
        raise LakeError(
            f"table {table_spec.uri}: DuckDB reads a SQL catalog's tables from local "
            f"files or S3, and this one is at {metadata}"
        )
    return metadata, location


def _directory(location: str) -> str:
    """*location* as a prefix that covers only what is under it."""
    return location.rstrip("/") + "/"


def _mount_location(uri: str) -> str:
    """A mount's root as a location: a directory (``.../``), or its one file."""
    from strata.notebook.sql.drivers.duckdb import mount_root

    root = mount_root(uri).rstrip("/")
    if root.endswith((".parquet", ".csv", ".json")):
        return root
    return root + "/"


# Never a confined cell's mount root, nor under one: the running process's
# files (``/proc/self/environ``), kernel state and devices.
_SYSTEM_TREES = (Path("/proc"), Path("/sys"), Path("/dev"))


def local_mount_root_problem(uri: str, config: Any, notebook_dir: Path | None = None) -> str | None:
    """Why a confined SQL cell may not mount the local root *uri*, or ``None``.

    A confined handle reads everything under the root as the server, so after
    following links this refuses a root with fewer than two path components,
    one holding or inside server state (artifact store, cache, metadata DB,
    notebook storage, the server's home) other than *notebook_dir*'s own tree,
    or one under the home, ``/proc``, ``/sys`` or ``/dev``. Remote mounts are
    not checked.
    """
    from strata.notebook.mounts import local_mount_path, parse_mount_uri

    scheme, path = parse_mount_uri(uri)
    if scheme != "file":
        return None
    root = Path(os.path.realpath(local_mount_path(path, notebook_dir)))
    if len(root.parts) < 3:
        return f"its root {root} is too near the top of the filesystem"
    home = Path(os.path.realpath(Path.home()))
    own = Path(os.path.realpath(notebook_dir)) if notebook_dir is not None else None
    in_own = own is not None and (root == own or own in root.parents)
    for label, resolved in _server_state(config).items():
        if root == resolved or root in resolved.parents:
            return f"its root {root} holds the server's {label} ({resolved})"
        if resolved in root.parents and not in_own:
            return f"its root {root} is inside the server's {label} ({resolved})"
    for tree in (home, *_SYSTEM_TREES):
        if tree in root.parents:
            return f"its root {root} is inside {tree}"
    return None


def _server_state(config: Any) -> dict[str, Path]:
    """Where the server keeps its own state, by label, links followed."""
    metadata_db = getattr(config, "metadata_db", None)
    state = {
        "artifact store": getattr(config, "artifact_dir", None),
        "cache": getattr(config, "cache_dir", None),
        "metadata database": Path(metadata_db).parent if metadata_db else None,
        "notebook storage": getattr(config, "notebook_storage_dir", None),
        "home directory": Path.home(),
    }
    return {
        label: Path(os.path.realpath(location))
        for label, location in state.items()
        if location is not None
    }


def local_database_problem(path: str, notebook_dir: Any, config: Any) -> str | None:
    """Why a confined SQL cell may not open the database file *path*, or ``None``.

    A file in the notebook's own directory is fine. Any other must pass the
    mount-root rule and not be inside server state: the metadata database and
    the artifact store are SQLite files, and other notebooks live in storage.
    """
    real = Path(os.path.realpath(path))
    if Path(os.path.realpath(notebook_dir)) in real.parents:
        return None
    for label, resolved in _server_state(config).items():
        if resolved in real.parents:
            return f"it is inside the server's {label} ({resolved})"
    return local_mount_root_problem(str(real), config)


def _declared_mounts(session: ExecutorHost, cell_id: str, source: str) -> dict[str, MountSpec]:
    """The mounts declared for the cell, by name: the notebook's, its entry's, its annotations'."""
    from strata.notebook.mounts import resolve_cell_mounts

    cell = session.notebook_state.get_cell(cell_id)
    return {
        m.name: m
        for m in resolve_cell_mounts(
            [], cell.mounts if cell else [], parse_annotations(source, CellLanguage.SQL).mounts
        )
    }


# DuckDB's error for a name it has no table or view for.
_MISSING_TABLE = re.compile(r"Table with name (\S+?) does not exist")


def unlisted_mount_hint(
    session: ExecutorHost,
    cell_id: str,
    source: str,
    spec: ConnectionSpec,
    error: str,
    tables: list[QualifiedTable],
    *,
    write: bool,
) -> str | None:
    """Why a DuckDB query that names a mount of the cell, unqualified, found no such table:
    its connection does not list the mount, or a write cell, which reads no mounts."""
    if spec.driver != "duckdb":
        return None
    match = _MISSING_TABLE.search(error)
    if match is None:
        return None
    # DuckDB folds unquoted names: ``FROM RAW`` misses a view named ``raw``.
    missing = match.group(1).strip('"').casefold()
    if not any(
        t.catalog is None and t.schema is None and t.name.casefold() == missing for t in tables
    ):
        return None  # ``lake.ns.raw`` is a catalog table, not the mount
    name = next(
        (n for n in _declared_mounts(session, cell_id, source) if n.casefold() == missing), None
    )
    if name is None:
        return None
    if write:
        return f"`{name}` is a mount of this cell, but a write cell does not read mounts"
    # A read cell's listed mounts are views, so the one it missed is not listed.
    return (
        f"`{name}` is a mount of this cell, but connection `{spec.name}` does not list it "
        "in `mounts`"
    )


def _mount_sources(
    session: ExecutorHost,
    cell_id: str,
    source: str,
    names: list[str],
    lake: Lake,
    confined_config: Any | None = None,
) -> list[dict[str, Any]]:
    from strata.notebook.credentials import CredentialError, CredentialResolver
    from strata.notebook.mounts import (
        MountResolver,
        local_mount_path,
        mount_fingerprint_sync,
        parse_mount_uri,
    )

    declared = _declared_mounts(session, cell_id, source)
    resolver = MountResolver(
        cache_dir=session.path / ".strata" / "mount_cache",
        credential_resolver=CredentialResolver.from_config(
            session.lake_config(), env=dict(session.notebook_state.env), notebook=session.path
        ),
        notebook_dir=session.path,
    )
    sources: list[dict[str, Any]] = []
    for name in sorted(set(names)):
        mount = declared.get(name)
        if mount is None:
            raise LakeError(f"mount {name!r} is not declared for this cell")
        if confined_config is not None:
            # Before anything under the root is read: fingerprinting ``/``
            # would walk the whole disk.
            problem = local_mount_root_problem(mount.uri, confined_config, session.path)
            if problem is not None:
                raise LakeError(
                    f"mount {name!r}: {problem}, and a SQL cell on this server reads "
                    "everything under a mount's root as the server"
                )
        try:
            storage_options = resolver.storage_options(mount)
        except CredentialError as exc:
            raise LakeError(f"mount {name!r}: {exc}") from exc
        fingerprint = mount_fingerprint_sync(resolver, mount)
        if fingerprint is None:
            raise LakeError(f"mount {name!r} is read-write; a SQL cell reads mounts read-only")
        lake.fingerprints.append(fingerprint)
        lake.mounts.append((mount, fingerprint))
        scheme, path = parse_mount_uri(mount.uri)
        # Where the resolver fingerprinted it: DuckDB would read a relative path from
        # the server's working directory.
        uri = str(local_mount_path(path, resolver.notebook_dir)) if scheme == "file" else mount.uri
        sources.append({"name": name, "uri": uri, "storage_options": storage_options})
    lake.mount_resolver = resolver
    return sources


def moved_mount(lake: Lake) -> str | None:
    """Why a mount *lake*'s query read no longer has the fingerprint its key took, or
    ``None``. Only content is compared, so a change put back since is not seen."""
    from strata.notebook import nonce
    from strata.notebook.mounts import mount_fingerprint_sync

    if lake.mount_resolver is None:
        return None
    for mount, fingerprint in lake.mounts:
        if nonce.is_unresolved(fingerprint):
            continue  # unlisted when keyed: no later key matches this one
        now = mount_fingerprint_sync(lake.mount_resolver, mount)
        if nonce.is_unresolved(now or ""):
            return f"mount {mount.name!r} could not be listed again"
        if now != fingerprint:
            return f"mount {mount.name!r} changed while the query ran"
    return None


def scanned_catalog(spec: ConnectionSpec) -> str | None:
    """The connection's catalog when it is a SQL one, whose tables are views."""
    catalog, _ = lake_options(spec)
    properties = getattr(spec, "catalog_properties", None)
    if catalog is None or not properties:
        return None
    from strata.notebook.sql.drivers.duckdb import catalog_kind

    return catalog if catalog_kind(properties) == "sql" else None


def probed_tables(tables: list[QualifiedTable], lake: Lake | None) -> list[QualifiedTable]:
    """The tables a connection's probes read: a SQL catalog's are views only once located,
    and their snapshots key the cell already."""
    catalog = scanned_catalog(lake.spec) if lake is not None else None
    if catalog is None:
        return tables
    return [t for t in tables if catalog_table(catalog, t) is None]


def pin_snapshots(sql: str, catalog: str, snapshots: dict[tuple[str, str], int]) -> str:
    """*sql* with each catalog table read at its resolved snapshot.

    Not for a SQL catalog: its tables are views, each over its pinned snapshot.
    """
    if not snapshots:
        return sql
    tree = sqlglot.parse_one(sql, read="duckdb")
    clauses: list[tuple[exp.Table, str]] = []
    for reference in tree.find_all(exp.Table):
        found = catalog_table(
            catalog,
            QualifiedTable(
                catalog=reference.catalog or None, schema=reference.db or None, name=reference.name
            ),
        )
        snapshot = snapshots.get(found) if found is not None else None
        if snapshot is None or reference.args.get("when"):
            continue
        clauses.append((reference, f"AT (VERSION => {int(snapshot)})"))
    # DuckDB takes the alias first: ``lake.ns.t AS x AT (VERSION => 1)``.
    return splice_after_tables(sql, clauses, after_alias=True)
