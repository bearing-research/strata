"""DuckDB driver adapter (embedded, file-backed).

Uses duckdb's native DBAPI rather than ADBC: it is stricter about types, takes
``read_only=True`` at ``connect``, and already speaks Arrow. Embedded mode only;
MotherDuck and other remote modes would need token auth in identity hashing and
different freshness semantics.

Read-only is enforced in two layers: ``read_only=True`` on file-backed
connections, and ``BEGIN TRANSACTION READ ONLY`` on every read-only open, which
also covers ``:memory:``. Freshness is DB-wide (the file's contents), since
DuckDB has no per-table change counter; the schema fingerprint is per table
(``duckdb_columns()``).
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from strata.notebook.sql.adapter import (
    AdapterCapabilities,
    ColumnInfo,
    FreshnessToken,
    QualifiedTable,
    SchemaFingerprint,
    TableSchema,
    hash_connection_identity,
)
from strata.notebook.sql.analyzer import view_sources
from strata.notebook.sql.database_files import file_signals
from strata.notebook.sql.registry import register_adapter
from strata.transforms.duckdb_sql import lock_down

_CAPABILITIES = AdapterCapabilities(
    # DuckDB's per-table ``estimated_size`` doesn't change reliably for small
    # writes, so freshness is DB-wide (as in SQLite).
    per_table_freshness=False,
    supports_snapshot=False,
    # The catalog functions (``duckdb_columns()`` and so on) aren't frozen inside a
    # transaction (unlike ``pg_stat_*``), so one connection can probe and query.
    needs_separate_probe_conn=False,
)

# Spliced into ``duckdb_columns()`` predicates; this validation is what keeps
# the splice injection-safe.
_DUCKDB_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


# What the attached database files hold. A lake connection's own views are in a
# ``:memory:`` database, which has no path: their mounts and snapshots are inputs of the
# cell already.
_RELATIONS_QUERY = """
SELECT database_name, schema_name, view_name, sql FROM duckdb_views()
WHERE NOT internal AND database_name IN (SELECT database_name FROM files)
UNION ALL
SELECT database_name, schema_name, table_name, NULL FROM duckdb_tables()
WHERE NOT internal AND database_name IN (SELECT database_name FROM files)
"""
_FILES_QUERY = """
SELECT database_name, path FROM duckdb_databases()
WHERE type = 'duckdb' AND NOT internal AND path IS NOT NULL
"""


def _reads_outside(
    relations: list[tuple[str, str, str, str | None]], table: QualifiedTable
) -> bool:
    """Whether *table* is a view of a database file that reads something not in that file.

    A name is matched loosely (``a.v`` may be a schema's or a database's) and one under a
    view that matches nothing counts as outside, so a doubt runs the query again.
    """
    pending: list[tuple[str | None, QualifiedTable]] = [(None, table)]
    seen = set()
    while pending:
        within, name = pending.pop()
        if (within, name) in seen:
            continue
        seen.add((within, name))
        qualifiers = {q.lower() for q in (name.catalog, name.schema) if q}
        found = [
            (database, sql)
            for database, schema, relation, sql in relations
            if within in (None, database)
            and relation.lower() == name.name.lower()
            and qualifiers <= {database.lower(), schema.lower()}
        ]
        if within is not None and not found:
            return True
        for database, sql in found:
            if sql is None:
                continue
            sources = view_sources(sql, "duckdb")
            if sources is None:
                return True
            pending.extend((database, source) for source in sources)
    return False


class DuckDBAdapter:
    """Native-DBAPI driver adapter for DuckDB (embedded mode)."""

    name = "duckdb"
    sqlglot_dialect = "duckdb"
    capabilities = _CAPABILITIES

    def __init__(
        self,
        *,
        connect_fn: Callable[..., Any] | None = None,
    ) -> None:
        # Test seam; matches ``duckdb.connect(database, read_only=...)``.
        self._connect_fn = connect_fn

    # --- identity ---

    def canonicalize_connection_id(self, spec: Any, *, read_only: bool = True) -> str:
        # DuckDB embedded has no read/write principal split, so ``read_only`` is a no-op.
        del read_only
        return hash_connection_identity(self.name, self._extract_identity(spec))

    def _extract_identity(self, spec: Any) -> dict[str, Any]:
        """Identity for embedded DuckDB: the absolute path.

        ``:memory:`` gets a stable id distinct from any path; relative-path
        differences canonicalize away.
        """
        identity: dict[str, Any] = {}
        path = getattr(spec, "path", None)
        if path:
            if path == ":memory:":
                identity["path"] = ":memory:"
            else:
                identity["path"] = os.path.abspath(path)
        # What a lake connection sees beyond the file: the catalog by name and
        # each mount by name. Their contents are in the freshness inputs.
        catalog = getattr(spec, "catalog", None)
        if catalog:
            identity["catalog"] = catalog
        mounts = getattr(spec, "mounts", None)
        if mounts:
            identity["mounts"] = sorted(mounts)
        return identity

    # --- connection lifecycle ---

    def open(self, spec: Any, *, read_only: bool) -> Any:
        """Open a DuckDB connection in the requested mode.

        Read-only is the security boundary (not SQL keyword filtering) and is layered:
        file-backed connections pass ``read_only=True`` to ``duckdb.connect``, and every
        read-only open issues ``BEGIN TRANSACTION READ ONLY`` on the parent and on each
        cursor (see ``_ReadOnlyDuckDB``), which also covers ``:memory:``.
        """
        path = self._build_path(spec)
        catalog = getattr(spec, "catalog_properties", None)
        mounts = getattr(spec, "mount_sources", None)
        confine = getattr(spec, "confine_to", None)
        if catalog or mounts:
            if not read_only:
                raise RuntimeError("a connection's catalog and mounts are read-only")
            return self._open_lake(
                path,
                getattr(spec, "catalog", None),
                catalog,
                mounts or [],
                confine,
                getattr(spec, "catalog_locations", None),
                getattr(spec, "catalog_scans", None),
            )
        is_memory = path == ":memory:"
        # ``read_only=True`` needs an existing file and fails for memory connections;
        # fall back to a writable handle and let the RO transaction enforce.
        connect_ro = read_only and not is_memory and os.path.exists(path)
        conn = self._invoke_connect(path, read_only=connect_ro)
        if confine is not None:
            _confine(conn, confine)
        if not read_only:
            return conn
        # ``conn.cursor()`` is a separate child connection without the parent's
        # transaction, so each cursor opens its own RO transaction. For ``:memory:``
        # this is the only thing blocking writes.
        conn.execute("BEGIN TRANSACTION READ ONLY")
        return _ReadOnlyDuckDB(conn)

    def _open_lake(
        self,
        path: str,
        catalog_name: str | None,
        catalog: dict[str, str] | None,
        mounts: list[dict[str, Any]],
        confine: list[str] | None = None,
        catalog_locations: list[str] | None = None,
        catalog_scans: list[dict[str, Any]] | None = None,
    ) -> Any:
        """A read-only handle with the catalog attached and each mount a view.

        Views must exist before the read-only transaction starts and a read-only file
        cannot hold them, so the handle is an in-memory database with the file attached
        as default; views live in ``memory`` and resolve after the file's own tables.
        The executor resolves ``catalog_properties``, ``catalog_locations``,
        ``catalog_scans`` and ``mount_sources``.
        """
        conn = self._invoke_connect(":memory:", read_only=False)
        setup: list[str] = []
        if path != ":memory:":
            # The file's own name, as a plain connection calls it, unless
            # DuckDB reserves it or the catalog has it.
            stem = Path(path).stem
            taken = {"memory", "main", "system", "temp", catalog_name}
            alias = _ident(f"{stem}_file" if stem in taken else stem)
            mode = " (READ_ONLY)" if os.path.exists(path) else ""
            conn.execute(f"ATTACH {_literal(path)} AS {alias}{mode}")
            setup.append(f"SET search_path = {_literal(f'{alias}.main,memory.main')}")
        if any(_mount_scheme(m["uri"]) == "s3" for m in mounts) or catalog:
            conn.execute("INSTALL httpfs; LOAD httpfs")
        if catalog:
            assert catalog_name is not None
            conn.execute("INSTALL iceberg; LOAD iceberg")
            _attach_catalog(conn, catalog_name, catalog, catalog_locations, catalog_scans)
        filesystems: dict[str, tuple[str, dict[str, Any]]] = {}
        for mount in mounts:
            _create_mount_view(conn, mount, filesystems)
        for statement in setup:
            conn.execute(statement)
        if confine is not None:
            _confine(conn, confine)
        conn.execute("BEGIN TRANSACTION READ ONLY")
        return _ReadOnlyDuckDB(conn, setup)

    def _build_path(self, spec: Any) -> str:
        path = getattr(spec, "path", None)
        if not path:
            raise RuntimeError("DuckDB connection requires ``path`` to be set")
        if path == ":memory:":
            return ":memory:"
        return os.path.abspath(path)

    def _invoke_connect(self, path: str, *, read_only: bool) -> Any:
        if self._connect_fn is not None:
            return self._connect_fn(path, read_only=read_only)
        try:
            import duckdb
        except ImportError as exc:
            raise RuntimeError(
                "duckdb is not installed; install with "
                "`uv pip install 'strata-notebook[sql-duckdb]'`"
            ) from exc
        return duckdb.connect(path, read_only=read_only)

    # --- probes ---

    def probe_freshness(
        self,
        probe_conn: Any,
        tables: list[QualifiedTable],
        *,
        digests_path: Path,
    ) -> FreshnessToken:
        """DB-wide freshness: the contents of the database file and its WAL.

        DuckDB has no per-table change counter, and its block counts stay put when a
        commit reuses a free block, as a small insert, update or delete does. A
        ``:memory:`` database is new on every open, so it has nothing to go stale. A
        view is part of the file, but what it reads outside the file (``read_csv``, an
        attached catalog, a table macro) is not, so such a view is ``untracked``.
        """
        h = hashlib.sha256()
        with probe_conn.cursor() as cursor:
            cursor.execute(f"{_FILES_QUERY} ORDER BY path")
            paths = [row[1] for row in cursor.fetchall()]
            cursor.execute(f"WITH files AS ({_FILES_QUERY}) {_RELATIONS_QUERY}")
            relations = cursor.fetchall()
        untracked = [table.render() for table in tables if _reads_outside(relations, table)]
        for path in paths:
            for part in file_signals(Path(path), Path(f"{path}.wal"), digests_path):
                h.update(part)
                h.update(b"\x00")
        return FreshnessToken(value=h.digest(), untracked=tuple(sorted(untracked)))

    def probe_schema(
        self,
        probe_conn: Any,
        tables: list[QualifiedTable],
    ) -> SchemaFingerprint:
        """Per-table schema fingerprint via ``duckdb_columns()``.

        Catches metadata-only changes (ADD COLUMN, type or nullability changes) that
        the DB-wide freshness probe misses.
        """
        if not tables:
            return SchemaFingerprint(value=b"")

        h = hashlib.sha256()
        with probe_conn.cursor() as cursor:
            for table in sorted(tables, key=lambda t: t.render()):
                rows = self._fetch_columns_for_table(cursor, table)
                h.update(table.render().encode())
                h.update(b"\x00")
                # Canonical name order so a column reorder doesn't flip the token without a
                # real schema change.
                for col_name, data_type, nullable in sorted(rows, key=lambda r: r[0]):
                    h.update(str(col_name).encode())
                    h.update(b":")
                    h.update(str(data_type).encode())
                    h.update(b":")
                    h.update(str(nullable).encode())
                    h.update(b"\x00")
                h.update(b"\x00")

        return SchemaFingerprint(value=h.digest())

    def _fetch_columns_for_table(
        self,
        cursor: Any,
        table: QualifiedTable,
    ) -> list[tuple[str, str, bool]]:
        """Return ``[(name, data_type, nullable), ...]`` for a table.

        Filters are bind parameters; identifiers are still validated so garbage input
        fails fast instead of returning zero rows.
        """
        sql_parts = [
            "SELECT column_name, data_type, is_nullable FROM duckdb_columns() WHERE table_name = ?",
        ]
        params: list[Any] = [table.name]
        if table.schema:
            if not _DUCKDB_IDENT_RE.fullmatch(table.schema):
                raise RuntimeError(
                    f"DuckDB schema name {table.schema!r} is not a valid "
                    "identifier; must match [a-zA-Z_][a-zA-Z0-9_]*"
                )
            sql_parts.append("AND schema_name = ?")
            params.append(table.schema)
        if table.catalog:
            if not _DUCKDB_IDENT_RE.fullmatch(table.catalog):
                raise RuntimeError(
                    f"DuckDB database name {table.catalog!r} is not a valid "
                    "identifier; must match [a-zA-Z_][a-zA-Z0-9_]*"
                )
            sql_parts.append("AND database_name = ?")
            params.append(table.catalog)
        sql = " ".join(sql_parts) + " ORDER BY column_index"
        cursor.execute(sql, params)
        rows = cursor.fetchall() or []
        out: list[tuple[str, str, bool]] = []
        for row in rows:
            if len(row) < 3:
                continue
            name = str(row[0])
            data_type = str(row[1])
            # BOOLEAN here, 'YES'/'NO' in information_schema; coerce either.
            nullable = self._coerce_nullable(row[2])
            out.append((name, data_type, nullable))
        return out

    @staticmethod
    def _coerce_nullable(value: Any) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.upper() in {"YES", "TRUE", "T", "1"}
        return bool(value)

    def list_schema(self, conn: Any) -> list[TableSchema]:
        """Enumerate user tables and views with their columns.

        Skips DuckDB's internal surface: the ``system`` and ``temp`` databases and the
        ``information_schema`` and ``pg_catalog`` schemas.
        """
        out: list[TableSchema] = []
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT database_name, schema_name, table_name "
                "FROM duckdb_tables() "
                "WHERE NOT internal "
                "AND database_name NOT IN ('system', 'temp') "
                "AND schema_name NOT IN ('information_schema', 'pg_catalog') "
                "UNION ALL "
                "SELECT database_name, schema_name, view_name "
                "FROM duckdb_views() "
                "WHERE NOT internal "
                "AND database_name NOT IN ('system', 'temp') "
                "AND schema_name NOT IN ('information_schema', 'pg_catalog') "
                "ORDER BY 1, 2, 3"
            )
            objects = list(cursor.fetchall() or [])

            for catalog, schema, name in objects:
                col_rows = self._fetch_columns_for_table(
                    cursor,
                    QualifiedTable(catalog=catalog, schema=schema, name=name),
                )
                cols = tuple(ColumnInfo(name=c[0], type=c[1], nullable=c[2]) for c in col_rows)
                out.append(
                    TableSchema(
                        catalog=str(catalog) if catalog else None,
                        schema=str(schema) if schema else None,
                        name=str(name),
                        columns=cols,
                    )
                )
        return out


class _ReadOnlyDuckDB:
    """Proxy that keeps a DuckDB connection's cursors read-only.

    ``conn.cursor()`` returns a child connection that does not inherit the parent's
    transaction, so a read-only ``BEGIN`` on the parent would not stop cursor-side
    writes to an in-memory DB. The proxy starts a read-only transaction on each new
    cursor and forwards everything else.
    """

    def __init__(self, conn: Any, setup: list[str] | None = None) -> None:
        self._conn = conn
        # Session settings (a lake handle's search path) do not carry to a
        # cursor's child connection either.
        self._setup = setup or []

    def cursor(self) -> Any:
        cur = self._conn.cursor()
        for statement in self._setup:
            cur.execute(statement)
        cur.execute("BEGIN TRANSACTION READ ONLY")
        return cur

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> Any:
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        return self._conn.__exit__(exc_type, exc, tb)

    def __getattr__(self, name: str) -> Any:
        # ``__getattr__`` only runs on failed lookups, so the overrides above win.
        return getattr(self._conn, name)


_MOUNT_FORMATS = (("parquet", "read_parquet"), ("csv", "read_csv"), ("json", "read_json"))


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _confine(conn: Any, locations: list[str]) -> None:
    """Limit what SQL on *conn* can reach to *locations*, and lock the configuration.

    In service mode a SQL cell runs in the server process and could otherwise read
    any server file (e.g. ``/proc/self/environ``) or ``COPY ... TO`` / ``ATTACH``
    any path. Runs after the handle's own setup, which needed that access. A
    location ending in ``/`` admits everything under it; any other is one file.
    ``SET search_path``, re-issued by every cursor, still works under the lock.
    """
    directories = [location for location in locations if location.endswith("/")]
    files = [location for location in locations if not location.endswith("/")]
    conn.execute(f"SET allowed_directories = [{', '.join(map(_literal, directories))}]")
    conn.execute(f"SET allowed_paths = [{', '.join(map(_literal, files))}]")
    lock_down(conn)


def _mount_scheme(uri: str) -> str:
    from strata.notebook.mounts import parse_mount_uri

    return parse_mount_uri(uri)[0]


def _s3_secret(name: str, fields: dict[str, Any], scope: list[str] | None = None) -> str | None:
    """``CREATE SECRET`` for S3 from fsspec or pyiceberg names, or None without any.

    Mount storage options use s3fs names (``key``, ``endpoint_url``); catalog
    properties use pyiceberg names (``s3.access-key-id``, ``s3.endpoint``).
    With *scope*, the secret answers only for paths under one of its prefixes.
    """
    client_kwargs = fields.get("client_kwargs") or {}
    values = {
        "KEY_ID": fields.get("key") or fields.get("s3.access-key-id"),
        "SECRET": fields.get("secret") or fields.get("s3.secret-access-key"),
        "SESSION_TOKEN": fields.get("token") or fields.get("s3.session-token"),
        "REGION": (
            fields.get("region_name") or client_kwargs.get("region_name") or fields.get("s3.region")
        ),
    }
    endpoint = fields.get("endpoint_url") or fields.get("s3.endpoint")
    if not endpoint and not any(values.values()):
        return None
    options = [f"{key} {_literal(str(value))}" for key, value in values.items() if value]
    if endpoint:
        parsed = urlparse(str(endpoint))
        options += [
            f"ENDPOINT {_literal(parsed.netloc or parsed.path)}",
            f"USE_SSL {'false' if parsed.scheme == 'http' else 'true'}",
        ]
    from pyiceberg.utils.properties import property_as_bool

    # Path style by default with an endpoint, as MinIO and most S3-compatible stores need,
    # unless virtual-host addressing is forced, as pyiceberg then reads.
    path_style = property_as_bool(fields, "s3.path-style-access", bool(endpoint))
    if path_style and not property_as_bool(fields, "s3.force-virtual-addressing", False):
        options.append("URL_STYLE 'path'")
    if scope:
        prefixes = ", ".join(map(_literal, scope))
        options.append(f"SCOPE [{prefixes}]" if len(scope) > 1 else f"SCOPE {prefixes}")
    return f"CREATE OR REPLACE SECRET {_ident(name)} (TYPE s3, {', '.join(options)})"


def _vends_credentials(properties: dict[str, str]) -> bool:
    """Whether a REST catalog is asked to vend storage credentials.

    pyiceberg asks unless ``header.X-Iceberg-Access-Delegation`` names something
    else. A catalog whose store has no STS refuses, so its properties carry the
    store's ``s3.*`` keys and an empty header instead.
    """
    for key, value in properties.items():
        if key.lower() == "header.x-iceberg-access-delegation":
            return "vended-credentials" in [mode.strip() for mode in str(value).split(",")]
    return True


def catalog_kind(properties: dict[str, str]) -> str:
    """A catalog's type: its ``type``, or inferred from its ``uri`` as pyiceberg does."""
    if properties.get("type"):
        return str(properties["type"]).lower()
    uri = str(properties.get("uri", ""))
    if uri.startswith("thrift"):
        return "hive"
    if uri.startswith(("sqlite", "postgresql")):
        return "sql"
    return "rest"


def secret_scoped_to_tables(properties: dict[str, str]) -> bool:
    """Whether a catalog's S3 secret is scoped to the tables a query reads.

    So for a REST catalog that vends nothing and has no ``s3://`` warehouse to
    scope to. The executor locates those tables (``catalog_locations``).
    """
    return (
        catalog_kind(properties) == "rest"
        and not _vends_credentials(properties)
        and not properties.get("warehouse", "").startswith("s3://")
    )


def _glue_region(properties: dict[str, str]) -> str | None:
    keys = ("glue.region", "client.region", "s3.region")
    return next((str(properties[key]) for key in keys if properties.get(key)), None)


def _glue_endpoint(region: str) -> str:
    return f"glue.{region}.amazonaws.com/iceberg"


def catalog_endpoint(properties: dict[str, str]) -> str | None:
    """Where a confined connection reaches its catalog: DuckDB gates those requests too.

    ``None`` when the properties name none, which attaching reports.
    """
    if catalog_kind(properties) == "glue":
        region = _glue_region(properties)
        return f"https://{_glue_endpoint(region)}/" if region else None
    if catalog_kind(properties) == "sql":
        # Its database is read by the server, never by DuckDB.
        return None
    uri = properties.get("uri")
    return f"{uri.rstrip('/')}/" if uri else None


def _attach_catalog(
    conn: Any,
    name: str,
    properties: dict[str, str],
    locations: list[str] | None = None,
    scans: list[dict[str, Any]] | None = None,
) -> None:
    """Attach an Iceberg REST, AWS Glue or SQL catalog, from its pyiceberg properties, as *name*.

    *locations* are where the tables the query reads live, for ``secret_scoped_to_tables``;
    *scans* are a SQL catalog's tables (``lake.locate_tables``).
    """
    kind = catalog_kind(properties)
    if kind == "glue":
        _attach_glue(conn, name, properties)
        return
    if kind == "sql":
        _attach_scans(conn, name, properties, scans or [])
        return
    if kind != "rest":
        raise RuntimeError(
            f"DuckDB reads REST, Glue and SQL catalogs; catalog {name!r} is {kind!r}"
        )
    uri = properties.get("uri")
    if not uri:
        raise RuntimeError(f"catalog {name!r} has no uri")
    secret = f"strata_catalog_{name}"
    if properties.get("token"):
        conn.execute(
            f"CREATE OR REPLACE SECRET {_ident(secret)} "
            f"(TYPE iceberg, TOKEN {_literal(properties['token'])})"
        )
        auth = f"SECRET {_ident(secret)}"
    elif properties.get("credential"):
        client_id, _, client_secret = properties["credential"].rpartition(":")
        server = properties.get("oauth2-server-uri") or f"{uri.rstrip('/')}/v1/oauth/tokens"
        scope = f", OAUTH2_SCOPE {_literal(properties['scope'])}" if properties.get("scope") else ""
        conn.execute(
            f"CREATE OR REPLACE SECRET {_ident(secret)} (TYPE iceberg, "
            f"CLIENT_ID {_literal(client_id)}, CLIENT_SECRET {_literal(client_secret)}, "
            f"OAUTH2_SERVER_URI {_literal(server)}{scope})"
        )
        auth = f"SECRET {_ident(secret)}"
    else:
        auth = "AUTHORIZATION_TYPE 'none'"
    # Scoped to the warehouse, or to the tables read, so it neither reaches other
    # buckets nor answers for a mount's (or sends a keyless one to its endpoint).
    # A catalog that vends, with no s3 warehouse, gives the tables their credentials.
    warehouse = properties.get("warehouse", "")
    if warehouse.startswith("s3://"):
        # A scope is a plain prefix: without the slash ``s3://lake/wh`` covers ``s3://lake/wh2``.
        scope = [warehouse.rstrip("/") + "/"]
    else:
        scope = sorted(set(locations or [])) if secret_scoped_to_tables(properties) else []
    s3 = _s3_secret(f"strata_catalog_{name}_s3", properties, scope) if scope else None
    if s3:
        conn.execute(s3)
    # DuckDB asks for vended credentials by default, which such a catalog refuses.
    delegation = "" if _vends_credentials(properties) else ", ACCESS_DELEGATION_MODE 'none'"
    conn.execute(
        f"ATTACH {_literal(warehouse)} AS {_ident(name)} "
        f"(TYPE iceberg, ENDPOINT {_literal(uri)}, {auth}{delegation}, READ_ONLY)"
    )


def _attach_scans(
    conn: Any, name: str, properties: dict[str, str], scans: list[dict[str, Any]]
) -> None:
    """A SQL catalog as a database of views, one ``iceberg_scan`` per table the query reads.

    DuckDB cannot attach such a catalog. Each view reads its table's metadata file at
    the snapshot the cell's key took, so the query needs no ``AT`` clause.
    """
    warehouse = properties.get("warehouse", "")
    scope = {scan["location"] for scan in scans if scan["location"].startswith("s3://")}
    if warehouse.startswith("s3://"):
        scope.add(warehouse.rstrip("/") + "/")
    s3 = _s3_secret(f"strata_catalog_{name}_s3", properties, sorted(scope)) if scope else None
    if s3:
        conn.execute(s3)
    conn.execute(f"ATTACH ':memory:' AS {_ident(name)}")
    for scan in scans:
        schema = f"{_ident(name)}.{_ident(scan['namespace'])}"
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        at = f", snapshot_from_id = {int(scan['snapshot'])}" if scan["snapshot"] is not None else ""
        conn.execute(
            f"CREATE VIEW {schema}.{_ident(scan['name'])} AS "
            f"SELECT * FROM iceberg_scan({_literal(scan['metadata'])}{at})"
        )


def _attach_glue(conn: Any, name: str, properties: dict[str, str]) -> None:
    """Attach an AWS Glue catalog through Glue's Iceberg REST endpoint, signed with SigV4.

    Keys come from pyiceberg's ``glue.*`` properties, then ``client.*``, then
    ``s3.*``; with none, the AWS credential chain (environment, profile, role) signs.
    """

    def first(*keys: str) -> str | None:
        return next((str(properties[key]) for key in keys if properties.get(key)), None)

    account = first("glue.id")
    if not account:
        raise RuntimeError(f"Glue catalog {name!r} needs glue.id, the AWS account it belongs to")
    region = _glue_region(properties)
    if not region:
        raise RuntimeError(f"Glue catalog {name!r} needs glue.region")
    key_id = first("glue.access-key-id", "client.access-key-id", "s3.access-key-id")
    if key_id:
        fields = {
            "KEY_ID": key_id,
            "SECRET": first(
                "glue.secret-access-key", "client.secret-access-key", "s3.secret-access-key"
            ),
            "SESSION_TOKEN": first(
                "glue.session-token", "client.session-token", "s3.session-token"
            ),
        }
        options = [f"{key} {_literal(value)}" for key, value in fields.items() if value]
    else:
        conn.execute("INSTALL aws; LOAD aws")
        profile = first("glue.profile-name", "client.profile-name")
        options = ["PROVIDER credential_chain"]
        if profile:
            options.append(f"PROFILE {_literal(profile)}")
    options.append(f"REGION {_literal(region)}")
    secret = f"strata_catalog_{name}"
    # Unscoped: a Glue table's files can be in any bucket, and Glue vends no
    # credentials for them. A mount's secret is scoped to its root, so wins there.
    conn.execute(f"CREATE OR REPLACE SECRET {_ident(secret)} (TYPE s3, {', '.join(options)})")
    conn.execute(
        f"ATTACH {_literal(account)} AS {_ident(name)} (TYPE iceberg, "
        f"ENDPOINT {_literal(_glue_endpoint(region))}, "
        f"AUTHORIZATION_TYPE 'sigv4', SECRET {_ident(secret)}, READ_ONLY)"
    )


# GCS and Azure mounts are read through the mount's own fsspec filesystem
# (gcsfs, adlfs), with a Python cell's storage options; DuckDB names each
# filesystem by its first protocol.
_FSSPEC_PREFIXES = {"gs": "gs", "az": "abfs"}


def mount_root(uri: str) -> str:
    """Where DuckDB reads the mount *uri*: a local path, or a URL it has a filesystem for."""
    from strata.notebook.mounts import parse_mount_uri

    scheme, path = parse_mount_uri(uri)
    if scheme == "file":
        return path
    return f"{_FSSPEC_PREFIXES.get(scheme, scheme)}://{path}"


def _create_mount_view(
    conn: Any,
    mount: dict[str, Any],
    filesystems: dict[str, tuple[str, dict[str, Any]]],
) -> None:
    """``memory.main.<name>``: a view over the mount's Parquet, CSV or JSON files.

    *filesystems* records the fsspec filesystem registered on *conn* for each of
    ``gs`` and ``az``, as ``(mount name, storage options)``.
    """
    from strata.notebook.mounts import parse_mount_uri

    name, uri = mount["name"], mount["uri"]
    scheme, _ = parse_mount_uri(uri)
    root = mount_root(uri)
    storage_options = mount.get("storage_options") or {}
    if scheme == "s3":
        from strata.notebook.sql.lake import _mount_location

        # Its directory with the slash, so a sibling prefix is not covered; or its one file.
        secret = _s3_secret(f"strata_mount_{name}", storage_options, [_mount_location(uri)])
        if secret:
            conn.execute(secret)
    elif scheme in _FSSPEC_PREFIXES:
        registered = filesystems.get(scheme)
        if registered is None:
            from strata.notebook.mounts import _mount_filesystem, _scheme_to_fsspec_protocol

            conn.register_filesystem(
                _mount_filesystem(_scheme_to_fsspec_protocol(scheme), storage_options)
            )
            filesystems[scheme] = (name, storage_options)
        elif registered[1] != storage_options:
            # One filesystem per protocol on a connection, so one identity per scheme.
            raise RuntimeError(
                f"mounts {registered[0]!r} and {name!r} read {scheme} with different "
                "storage options; a DuckDB connection reads each scheme with one"
            )
    elif scheme != "file":
        raise RuntimeError(f"DuckDB reads file, s3, gs and az mounts; mount {name!r} is {scheme}")
    root = root.rstrip("/")
    for extension, reader in _MOUNT_FORMATS:
        if root.endswith(f".{extension}"):
            files = root
            break
        pattern = f"{root}/**/*.{extension}"
        (count,) = conn.execute(f"SELECT count(*) FROM glob({_literal(pattern)})").fetchone()
        if count:
            files = pattern
            break
    else:
        raise RuntimeError(f"mount {name!r} has no Parquet, CSV or JSON files under {uri}")
    conn.execute(
        f"CREATE VIEW memory.main.{_ident(name)} AS "
        f"SELECT * FROM {reader}({_literal(files)}, union_by_name = true)"
    )


_ADAPTER = DuckDBAdapter()


def register() -> None:
    """Register this adapter in the global SQL driver registry."""
    register_adapter(_ADAPTER)


register()
