# Write a SQL driver

Strata ships drivers for DuckDB, SQLite, PostgreSQL, Snowflake and BigQuery. A driver for
another database is a Python package of its own: install it beside Strata and a
connection can name it. Nothing in Strata changes.

A driver is one class, a `DriverAdapter`. It opens a connection, and tells Strata when the
tables a query reads have changed.

## A complete driver

This one reads a folder of CSV files as tables, with DuckDB as the engine.

```python title="strata_csvdir.py"
import hashlib
from pathlib import Path

import duckdb

from strata.notebook.sql import (
    AdapterCapabilities,
    ColumnInfo,
    FreshnessToken,
    SchemaFingerprint,
    TableSchema,
    hash_connection_identity,
)


class CsvDirAdapter:
    name = "csvdir"  # what `driver = "..."` says in notebook.toml
    sqlglot_dialect = "duckdb"  # how Strata reads the query to find its tables
    capabilities = AdapterCapabilities(
        per_table_freshness=True,
        supports_snapshot=False,
        needs_separate_probe_conn=False,
    )

    def canonicalize_connection_id(self, spec, *, read_only=True):
        return hash_connection_identity(self.name, {"path": spec.path})

    def open(self, spec, *, read_only):
        if not read_only:
            raise RuntimeError("a csvdir connection is read-only")
        conn = duckdb.connect(":memory:")
        conn.execute("CREATE TABLE files (name VARCHAR, sha256 VARCHAR)")
        for path in sorted(Path(spec.path).glob("*.csv")):
            conn.execute(f'CREATE TABLE "{path.stem}" AS FROM read_csv(?)', [str(path)])
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            conn.execute("INSERT INTO files VALUES (?, ?)", [path.stem, digest])
        conn.execute("SET enable_external_access = false")
        return conn

    def probe_freshness(self, probe_conn, tables, *, digests_path):
        digests = dict(probe_conn.execute("SELECT name, sha256 FROM files").fetchall())
        names = sorted({table.render() for table in tables})
        state = [(name, digests.get(name)) for name in names]
        return FreshnessToken(
            value=repr(state).encode(),
            untracked=tuple(name for name, digest in state if digest is None),
        )

    def probe_schema(self, probe_conn, tables):
        columns = {t.name: t.columns for t in self.list_schema(probe_conn)}
        state = [(name, columns.get(name)) for name in sorted({t.name for t in tables})]
        return SchemaFingerprint(value=repr(state).encode())

    def list_schema(self, conn):
        rows = conn.execute(
            "SELECT table_name, column_name, data_type, is_nullable FROM duckdb_columns() "
            "WHERE NOT internal AND table_name <> 'files' ORDER BY table_name, column_index"
        ).fetchall()
        tables: dict[str, list[ColumnInfo]] = {}
        for table, column, data_type, nullable in rows:
            tables.setdefault(table, []).append(ColumnInfo(column, data_type, nullable))
        return [TableSchema(None, None, name, tuple(cols)) for name, cols in tables.items()]
```

The package names the class in the `strata.sql_drivers` entry point group:

```toml title="pyproject.toml"
[project]
name = "strata-csvdir"
version = "0.1.0"
dependencies = ["strata-notebook[notebook]", "duckdb"]

[project.entry-points."strata.sql_drivers"]
csvdir = "strata_csvdir:CsvDirAdapter"
```

Install it in the environment that runs the Strata server, restart the server, and use it:

```toml title="notebook.toml"
[connections.sales]
driver = "csvdir"
path = "/data/sales"
```

Strata calls the class (or a function you name instead) with no arguments, once, at
startup. A driver that fails to load, or that takes the name of another, is left out and
the server's log says why.

## The rule that matters: never serve a stale result

Strata reuses a query's result while `probe_freshness` returns the same `value`. If the
data can change and the value stay the same, the notebook shows an old result and nothing
says so. When the database cannot tell you whether a table changed, name the table in
`untracked`: queries on it run every time, which is slow but right.

The usual traps:

- **Views.** A view's own metadata does not change when the tables under it do. Follow it
  to its tables, or name it in `untracked`.
- **External and foreign tables**, whose data is not in the database.
- **Tables the probe cannot find**, because of a permission or a default schema.
- **Counters that miss small writes**, or that a merge or vacuum moves with no change in
  the data (safe, but each one runs the query again).

Keep the probe cheap: it runs before every query, one metadata read per database.

## Test it

`check_change_is_seen` is the check Strata's own drivers pass. It probes twice, runs your
change, and fails if the old result would still be served:

```python title="test_strata_csvdir.py"
from strata.notebook.models import ConnectionSpec
from strata.notebook.sql.testing import check_change_is_seen
from strata_csvdir import CsvDirAdapter


def test_a_new_row_is_seen(tmp_path):
    orders = tmp_path / "orders.csv"
    orders.write_text("id,amount\n1,10\n")

    cached = check_change_is_seen(
        CsvDirAdapter(),
        ConnectionSpec(name="db", driver="csvdir", path=str(tmp_path)),
        "SELECT sum(amount) FROM orders",
        lambda: orders.write_text("id,amount\n1,10\n2,20\n"),
        digests_path=tmp_path / "hashes.sqlite",
    )

    assert cached
```

It returns `False` when the query is never cached. Run it for a table, a view, a view over
a view, and each kind of write your database has: an insert, an update, a delete, and a
change of columns.

## What each part does

| Member | What Strata needs from it |
| --- | --- |
| `name` | The `driver` value in `notebook.toml`. |
| `sqlglot_dialect` | The name of a sqlglot dialect, as in `sqlglot.parse_one(sql, dialect=...)`. Strata uses it to find the tables a query reads and to refuse a statement that is not a read. |
| `capabilities` | `needs_separate_probe_conn=True` if the metadata you probe is frozen inside an open transaction. Leave `supports_snapshot` `False`. |
| `canonicalize_connection_id` | A hash of what decides which objects the connection sees: host, database, role. Never a secret. |
| `open` | A connection with `cursor()`, `commit()` and `close()`, whose cursor has `execute(sql, parameters=...)`, `fetch_arrow_table()` and `close()`, as an ADBC connection's does. With `read_only=True` it must refuse writes, or raise `RuntimeError`. Bind values arrive in order, for `?` placeholders. |
| `probe_freshness` | The token above. `digests_path` is a cache of file hashes, for a driver over local files. |
| `probe_schema` | A value that changes when a table's columns do. |
| `list_schema` | The tables and columns the schema browser shows. |

The connection's keys (`path`, `uri`, `auth`, `options` and any of your own) arrive as
attributes of `spec`. The Connections panel shows a driver it does not know as "(custom)"
and keeps its keys, which you edit in `notebook.toml`.

On a server in [service mode](https://bearingresearch.com/strata/dev/deployment/service-mode/) a driver runs inside the
server process. Strata confines the files that its own DuckDB, SQLite and BigQuery drivers
open, not the ones yours does, so install only a driver you trust there.
