"""No built-in driver that reads a local file serves a result its source has moved past.

``check_change_is_seen`` is the check a driver in its own package runs too. PostgreSQL's
cases are in ``test_sql_postgres_live.py``.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from strata.notebook.models import ConnectionSpec
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.sql import FreshnessToken, QualifiedTable, get_adapter
from strata.notebook.sql.cell_executor import execute_sql_cell
from strata.notebook.sql.testing import check_change_is_seen
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

duckdb = pytest.importorskip("duckdb")


def _run(driver: str, path: Path, *statements: str) -> None:
    conn = (duckdb if driver == "duckdb" else sqlite3).connect(str(path))
    try:
        for statement in statements:
            conn.execute(statement)
        if driver == "sqlite":
            conn.commit()
    finally:
        conn.close()


@pytest.fixture(params=["duckdb", "sqlite"])
def database(request, tmp_path):
    """``(driver, path)`` of a file with a table and two views over it."""
    path = tmp_path / "db"
    _run(
        request.param,
        path,
        "CREATE TABLE t (n INTEGER)",
        "INSERT INTO t VALUES (1), (2)",
        "CREATE VIEW v AS SELECT n FROM t",
        "CREATE VIEW outer_v AS SELECT sum(n) AS s FROM v",
        # DuckDB reuses a free block for the next small commit: its block counts stay put.
        "UPDATE t SET n = n + 1",
    )
    return request.param, path


@pytest.mark.parametrize("relation", ["t", "v", "outer_v"])
@pytest.mark.parametrize(
    "change",
    [
        "INSERT INTO t VALUES (100)",
        "UPDATE t SET n = 7",
        "DELETE FROM t WHERE n = 2",
        "ALTER TABLE t ADD COLUMN extra INTEGER",
    ],
    ids=["insert", "update", "delete", "alter"],
)
def test_a_change_in_the_database_is_seen(database, tmp_path, relation, change):
    driver, path = database
    cached = check_change_is_seen(
        get_adapter(driver),
        ConnectionSpec(name="db", driver=driver, path=str(path)),
        f"SELECT * FROM {relation}",
        lambda: _run(driver, path, change),
        digests_path=tmp_path / "hashes.sqlite",
    )
    assert cached


@pytest.mark.parametrize(
    ("setup", "relation"),
    [
        (["CREATE VIEW v AS SELECT * FROM read_csv('{csv}')"], "v"),
        (["CREATE VIEW v AS SELECT * FROM '{csv}'"], "v"),
        (["CREATE VIEW v AS FROM '{csv}'", "CREATE VIEW outer_v AS SELECT * FROM v"], "outer_v"),
        (
            [
                "CREATE MACRO m() AS TABLE SELECT * FROM read_csv('{csv}')",
                "CREATE VIEW v AS SELECT * FROM m()",
            ],
            "v",
        ),
        (
            [
                "ATTACH '{other}' AS other",
                "CREATE TABLE other.far (n INTEGER)",
                "CREATE VIEW v AS SELECT * FROM other.far",
            ],
            "v",
        ),
    ],
    ids=["read_csv", "quoted-path", "nested", "macro", "attached"],
)
def test_a_duckdb_view_over_something_outside_the_file_runs_every_time(tmp_path, setup, relation):
    csv = tmp_path / "rows.csv"
    csv.write_text("n\n1\n2\n")
    path = tmp_path / "db"
    _run("duckdb", path, *(s.format(csv=csv, other=tmp_path / "other") for s in setup))
    conn = get_adapter("duckdb").open(
        ConnectionSpec(name="db", driver="duckdb", path=str(path)), read_only=True
    )
    try:
        token = get_adapter("duckdb").probe_freshness(
            conn, [QualifiedTable(None, None, relation)], digests_path=tmp_path / "hashes.sqlite"
        )
    finally:
        conn.close()
    assert token.untracked == (relation,)


@pytest.mark.asyncio
async def test_a_duckdb_cell_over_a_view_of_a_file_reads_the_file_again(tmp_path):
    csv = tmp_path / "rows.csv"
    csv.write_text("n\n1\n2\n")
    _run("duckdb", tmp_path / "db", f"CREATE VIEW v AS SELECT sum(n) AS s FROM read_csv('{csv}')")
    nb_dir = create_notebook(tmp_path, "nb")
    add_cell_to_notebook(nb_dir, "c1", language="sql")
    source = "-- @sql connection=db\nSELECT s FROM v\n"
    write_cell(nb_dir, "c1", source)
    toml = nb_dir / "notebook.toml"
    path = (tmp_path / "db").as_posix()
    toml.write_text(f'{toml.read_text()}\n[connections.db]\ndriver = "duckdb"\npath = "{path}"\n')
    session = NotebookSession(parse_notebook(nb_dir), nb_dir)

    first = await execute_sql_cell(session, "c1", source)
    csv.write_text("n\n1\n2\n100\n")
    second = await execute_sql_cell(session, "c1", source)

    assert first["success"], first["error"]
    assert first["display_output"]["preview"].endswith("| 3 |")
    assert second["display_output"]["preview"].endswith("| 103 |")
    assert "changes to v cannot be seen" in second["stderr"]


class _Blind:
    """An adapter whose token is the same whatever the database holds."""

    def __init__(self, untracked: tuple[str, ...] = ()) -> None:
        self._real = get_adapter("sqlite")
        self._untracked = untracked

    def __getattr__(self, name: str):
        return getattr(self._real, name)

    def probe_freshness(self, probe_conn, tables, *, digests_path):
        return FreshnessToken(value=b"same", untracked=self._untracked)


def test_the_check_refuses_a_token_that_does_not_move(tmp_path):
    path = tmp_path / "db"
    _run("sqlite", path, "CREATE TABLE t (n INTEGER)")
    spec = ConnectionSpec(name="db", driver="sqlite", path=str(path))

    def check(adapter) -> bool:
        return check_change_is_seen(
            adapter,
            spec,
            "SELECT * FROM t",
            lambda: _run("sqlite", path, "INSERT INTO t VALUES (1)"),
            digests_path=tmp_path / "hashes.sqlite",
        )

    with pytest.raises(AssertionError, match="left its token as it was"):
        check(_Blind())
    assert not check(_Blind(untracked=("t",)))
