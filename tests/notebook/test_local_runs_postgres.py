"""Gate 1 (ADR 002 §8) with the notebook's ledger on Postgres.

The same cell runs as ``test_local_runs``, their metadata in a real Postgres server
and their blobs under the notebook directory. Requires Docker and the ``postgres``
extra; the unit job ignores this file and the integration workflow runs it.
"""

from __future__ import annotations

import sys

import pytest
from testcontainers.community.postgres import PostgresContainer
from vestigo.sql_backend import PostgresDialect

from tests.docker_helpers import docker_daemon_reachable
from tests.notebook import test_local_runs

if not docker_daemon_reachable():
    pytest.skip("Docker daemon is not running", allow_module_level=True)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.slow,
    pytest.mark.skipif(sys.platform == "win32", reason="no event pipe on Windows"),
]


@pytest.fixture(scope="module")
def postgres_dsn():
    with PostgresContainer("postgres:18-alpine") as container:
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture(autouse=True)
def ledger_on_postgres(postgres_dsn, monkeypatch):
    """Each test opens its notebook's ledger on a clean Postgres schema, one pool per test."""
    # The integration job's Iceberg catalog must not claim the test warehouse's tables.
    monkeypatch.delenv("STRATA_CATALOG_URI", raising=False)
    dialect = PostgresDialect(postgres_dsn)
    conn = dialect.connect()
    try:
        conn.executescript("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(test_local_runs, "_dialect", lambda: dialect)
    yield
    dialect.close()


class TestGate1OnPostgres(test_local_runs.TestGate1):
    """All six conditions, on the second backend."""


class TestALapsedLeaseWithNoRivalOnPostgres(test_local_runs.TestALapsedLeaseWithNoRival):
    """A lapsed lease re-taken in a new attempt, on the second backend."""


class TestAResumeAfterAnUnfinishedCheckpointOnPostgres(
    test_local_runs.TestAResumeAfterAnUnfinishedCheckpoint
):
    """A resume numbers past an abandoned checkpoint, on the second backend."""


class TestAnotherProcessBetweenTheReadAndTheWriteOnPostgres(
    test_local_runs.TestAnotherProcessBetweenTheReadAndTheWrite
):
    """open's writes pinned to the claim it read, on the second backend."""


class TestTwoProcessesThatBothFindNoOpenBuildOnPostgres(
    test_local_runs.TestTwoProcessesThatBothFindNoOpenBuild
):
    """The second open gets the first's build back, on the second backend."""


class TestTwoProcessesWithOneHostAndPidOnPostgres(
    test_local_runs.TestTwoProcessesWithOneHostAndPid
):
    """A lapsed run's close leaves the run that resumed its build, on the second backend."""


class TestARunWhoseProcessDiedOnPostgres(test_local_runs.TestARunWhoseProcessDied):
    """A dead local process's lease ends at once, on the second backend."""


class TestTheLedgersClockOnPostgres(test_local_runs.TestTheLedgersClock):
    """Leases and write windows read the ledger's clock, on the backend where it is the
    database's."""
