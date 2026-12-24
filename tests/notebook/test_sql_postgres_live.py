"""What a PostgreSQL SQL cell's cache sees change, against a real server.

A view and a partitioned table have no DML counters of their own, so a mocked cursor
cannot show whether the probe follows them. Requires Docker; the unit job ignores this
file and the integration workflow runs it.
"""

from __future__ import annotations

import time
from contextlib import closing

import pytest
from adbc_driver_postgresql import dbapi
from testcontainers.community.postgres import PostgresContainer

from strata.notebook.models import ConnectionSpec
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.sql import get_adapter
from strata.notebook.sql.cell_executor import execute_sql_cell
from strata.notebook.sql.testing import check_change_is_seen
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from tests.docker_helpers import docker_daemon_reachable

if not docker_daemon_reachable():
    pytest.skip("Docker daemon is not running", allow_module_level=True)

pytestmark = [pytest.mark.integration, pytest.mark.slow]


@pytest.fixture(scope="module")
def postgres_uri():
    with PostgresContainer("postgres:18-alpine") as container:
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture
def db(postgres_uri):
    """Runs statements on a clean schema, and waits for the counters they move."""
    with closing(dbapi.connect(postgres_uri, autocommit=True)) as conn, conn.cursor() as cursor:

        def run(*statements: str) -> None:
            for statement in statements:
                cursor.execute(statement)
            # A backend reports its counters at most once a second unless told to.
            cursor.execute("SELECT pg_stat_force_next_flush()")
            cursor.fetchall()
            time.sleep(0.1)

        run("DROP SCHEMA public CASCADE", "CREATE SCHEMA public", "SET search_path = public")
        yield run


@pytest.fixture
def query(postgres_uri, tmp_path):
    """Runs a query as one SQL cell of one session: ``(cache hit, rows, console)``."""
    nb_dir = create_notebook(tmp_path, "pg")
    add_cell_to_notebook(nb_dir, "c1", language="sql")
    write_cell(nb_dir, "c1", "-- @sql connection=pg\nSELECT 1\n")
    toml = nb_dir / "notebook.toml"
    toml.write_text(
        f'{toml.read_text()}\n[connections.pg]\ndriver = "postgresql"\nuri = "{postgres_uri}"\n'
    )
    session = NotebookSession(parse_notebook(nb_dir), nb_dir)

    async def run(sql: str) -> tuple[bool, list, str]:
        result = await execute_sql_cell(session, "c1", f"-- @sql connection=pg\n{sql}\n")
        assert result["success"], result["error"]
        return result["cache_hit"], result["display_output"]["preview"], result["stderr"]

    return run


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("relation", "setup", "change"),
    [
        ("v", ["CREATE VIEW v AS SELECT sum(n) AS s FROM t"], "INSERT INTO t VALUES (100)"),
        (
            "outer_v",
            ["CREATE VIEW v AS SELECT n FROM t", "CREATE VIEW outer_v AS SELECT sum(n) FROM v"],
            "UPDATE t SET n = 7",
        ),
        (
            "v",
            ["CREATE VIEW v AS SELECT sum(n) AS s FROM t"],
            "CREATE OR REPLACE VIEW v AS SELECT sum(n) + 1 AS s FROM t",
        ),
        (
            "p",
            [
                "CREATE TABLE p (n int) PARTITION BY RANGE (n)",
                "CREATE TABLE p_low PARTITION OF p FOR VALUES FROM (0) TO (10)",
            ],
            "INSERT INTO p VALUES (5)",
        ),
        (
            "p",
            [
                "CREATE TABLE p (n int) PARTITION BY RANGE (n)",
                "CREATE TABLE p_low (n int)",
                "INSERT INTO p_low VALUES (5)",
            ],
            "ALTER TABLE p ATTACH PARTITION p_low FOR VALUES FROM (0) TO (10)",
        ),
        ("t", ["CREATE TABLE child () INHERITS (t)"], "INSERT INTO child VALUES (100)"),
        (
            "m",
            ["CREATE MATERIALIZED VIEW m AS SELECT now()"],
            "REFRESH MATERIALIZED VIEW m",
        ),
    ],
    ids=["view", "nested", "redefined", "partition", "attached", "inherited", "matview"],
)
async def test_a_change_under_a_relation_is_seen(db, query, relation, setup, change):
    db("CREATE TABLE t (n int)", "INSERT INTO t VALUES (1), (2)", *setup)
    sql = f"SELECT * FROM {relation}"

    _, before, _ = await query(sql)
    unchanged_hit, _, _ = await query(sql)
    db(change)
    changed_hit, after, _ = await query(sql)

    assert unchanged_hit
    assert not changed_hit
    assert after != before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relation",
    ["pg_catalog.pg_class", "over_catalog", "over_function", "counter"],
)
async def test_what_has_no_counters_runs_every_time(db, query, relation):
    """Nothing tells the probe when these change, so an equal token would be a stale hit."""
    db(
        "CREATE VIEW over_catalog AS SELECT relname FROM pg_class",
        "CREATE VIEW over_function AS SELECT * FROM generate_series(1, 3)",
        "CREATE SEQUENCE counter",
    )
    sql = f"SELECT count(*) FROM {relation}"

    await query(sql)
    hit, _, console = await query(sql)

    assert not hit
    assert relation in console and "runs every time" in console


@pytest.mark.asyncio
async def test_a_declared_policy_still_reuses_an_untracked_relation(db, query):
    db("CREATE VIEW over_function AS SELECT * FROM generate_series(1, 3)")
    sql = "-- @cache session\nSELECT * FROM over_function"

    await query(sql)
    hit, _, _ = await query(sql)

    assert hit


@pytest.mark.parametrize("relation", ["t", "v"])
def test_the_check_every_driver_passes(db, postgres_uri, tmp_path, relation):
    db("CREATE TABLE t (n int)", "INSERT INTO t VALUES (1)", "CREATE VIEW v AS SELECT n FROM t")

    assert check_change_is_seen(
        get_adapter("postgresql"),
        ConnectionSpec(name="db", driver="postgresql", uri=postgres_uri),
        f"SELECT * FROM {relation}",
        lambda: db("UPDATE t SET n = n + 1"),
        digests_path=tmp_path / "hashes.sqlite",
    )
