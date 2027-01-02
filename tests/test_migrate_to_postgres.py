"""Migrating a populated SQLite artifact store onto Postgres.

Runs against a real server: enforced foreign keys, sequences and narrower column types are what
break a migration, and SQLite has none of them.
"""

from __future__ import annotations

import pytest
from testcontainers.community.postgres import PostgresContainer
from vestigo.provenance import TransformSpec
from vestigo.sql_backend import PostgresDialect, SqliteDialect
from vestigo.store import ArtifactStore
from vestigo.tables import TRANSIENT_TABLES

from strata.artifact.graph import CELL_DEFINITIONS_UPGRADE
from strata.artifact.upgrades import MISBOUND_BUILDS_UPGRADE, complete_upgrade
from strata.cli import main
from strata.migrate import MIGRATED_TABLES, migrate, plan_migration
from strata.notebook.worker_store import NotebookWorkerStore
from tests.docker_helpers import docker_daemon_reachable


def _workers(store):
    """Strata's worker registry store on the same database as *store*."""
    return NotebookWorkerStore(store.db_path, dialect=store.dialect)


def _insert_dangling_build(db_path, build_id: str) -> None:
    """Write a build row pointing at an artifact that does not exist.

    Foreign-key enforcement now prevents this, but older stores hold such rows and the migration
    must carry them, so the row is written with enforcement off.
    """
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute(
            "INSERT INTO artifact_builds "
            "(build_id, artifact_id, version, state, executor_ref, created_at) "
            "VALUES (?, ?, ?, 'pending', ?, ?)",
            (build_id, "does-not-exist", 1, "duckdb_sql_v1", 0.0),
        )
        conn.commit()
    finally:
        conn.close()


if not docker_daemon_reachable():
    pytest.skip("Docker daemon is not running", allow_module_level=True)

pytestmark = [pytest.mark.integration, pytest.mark.slow]


@pytest.fixture(scope="module")
def postgres_dsn():
    with PostgresContainer("postgres:18-alpine") as container:
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


def _spec() -> TransformSpec:
    return TransformSpec(executor="duckdb_sql_v1", params={"sql": "SELECT 1"}, inputs=[])


@pytest.fixture
def populated_sqlite(tmp_path):
    """A SQLite store with an artifact, a name, an alias, a tag, and audit rows."""
    store = ArtifactStore(tmp_path / "src")
    version = store.create_artifact("a1", "prov-1", _spec())
    store.write_blob("a1", version, b"payload")
    store.finalize_artifact("a1", version, '{"f": []}', row_count=3, byte_size=7)
    store.set_name("daily", "a1", version)
    store.set_alias("daily", "champion", "a1", version)
    store.set_tag("a1", version, "auc", "0.91")
    return store


@pytest.fixture
def target(postgres_dsn, tmp_path):
    """An empty Postgres store whose schema Strata has already created."""
    dialect = PostgresDialect(postgres_dsn)
    conn = dialect.connect()
    try:
        # Every table, not a list of them: a table added later (store_upgrades,
        # the graph's, the releases') kept one test's rows for the next.
        conn.executescript("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.commit()
    finally:
        conn.close()

    ArtifactStore(tmp_path / "tgt", dialect=dialect)
    # Strata's own table beside the ledger, as server startup creates it.
    NotebookWorkerStore(tmp_path / "tgt" / "artifacts.sqlite", dialect=dialect)
    yield dialect
    dialect.close()


class TestPlanning:
    def test_plan_reports_both_sides_without_writing(self, populated_sqlite, target, tmp_path):
        plan = plan_migration(SqliteDialect(tmp_path / "src" / "artifacts.sqlite"), target)

        assert plan.source_counts["artifact_versions"] == 1
        assert plan.source_counts["artifact_names"] == 1
        assert plan.target_is_empty
        assert plan.total_rows > 0

    def test_plan_names_tables_the_target_lacks(self, populated_sqlite, postgres_dsn, tmp_path):
        # A database Strata never booted against has no schema; the migration must say so
        # rather than invent the DDL from a second place.
        dialect = PostgresDialect(postgres_dsn)
        try:
            conn = dialect.connect()
            conn.executescript("DROP TABLE IF EXISTS artifact_versions CASCADE;")
            conn.commit()
            conn.close()

            plan = plan_migration(SqliteDialect(tmp_path / "src" / "artifacts.sqlite"), dialect)
            assert "artifact_versions" in plan.missing_in_target
        finally:
            dialect.close()


class TestMigration:
    def _source(self, tmp_path):
        return SqliteDialect(tmp_path / "src" / "artifacts.sqlite")

    def test_artifacts_names_aliases_and_tags_all_arrive(self, populated_sqlite, target, tmp_path):
        result = migrate(self._source(tmp_path), target)
        assert result.total_copied > 0

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target)
        artifact = migrated.get_latest_version("a1")
        assert artifact is not None
        assert artifact.row_count == 3
        assert artifact.byte_size == 7

        assert migrated.resolve_name("daily").id == "a1"
        assert migrated.resolve_alias("daily", "champion").id == "a1"
        assert migrated.get_tags("a1", artifact.version)["auc"] == "0.91"

    def test_publications_pins_and_the_worker_registry_arrive(
        self, populated_sqlite, target, tmp_path
    ):
        version = populated_sqlite.get_latest_version("a1").version
        link = populated_sqlite.publish_artifact("a1", version, title="paper figure")
        populated_sqlite.retain("a1", version, kind="pin", holder="snapshot", created_by="ops")
        gpu = {"name": "gpu", "backend": "executor", "config": {"url": "http://gpu:9"}}
        _workers(populated_sqlite).update(lambda _current: [{**gpu, "enabled": True}])

        result = migrate(self._source(tmp_path), target)
        assert result.total_rejected == 0

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target)
        # The store keeps only the token's hash, so a link handed out before the move
        # still resolves after it.
        publication = migrated.get_publication(link.token)
        assert publication is not None
        assert (publication.artifact_id, publication.version) == ("a1", version)
        assert publication.title == "paper figure"
        assert [(p["artifact_id"], p["holder"]) for p in migrated.retention_roots()] == [
            ("a1", "snapshot")
        ]
        # The registry row matters too: without it the configured table applies again.
        assert _workers(migrated).entries() == [{**gpu, "enabled": True}]

    def test_timestamps_survive_the_move(self, populated_sqlite, target, tmp_path):
        original = populated_sqlite.get_latest_version("a1")
        migrate(self._source(tmp_path), target)

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target).get_latest_version("a1")
        # Fails under a single-precision column: created_at is an epoch value and rounds to
        # whole minutes in 32 bits.
        assert migrated.created_at == original.created_at

    def test_rerunning_copies_nothing_twice(self, populated_sqlite, target, tmp_path):
        first = migrate(self._source(tmp_path), target)
        second = migrate(self._source(tmp_path), target, allow_nonempty_target=True)

        # Idempotent, so an interrupted migration can simply be run again.
        assert second.total_copied == 0
        assert second.total_skipped == first.total_copied

    def test_a_populated_target_is_refused_by_default(self, populated_sqlite, target, tmp_path):
        migrate(self._source(tmp_path), target)
        with pytest.raises(ValueError, match="already holds rows"):
            migrate(self._source(tmp_path), target)

    def test_a_target_strata_was_started_on_takes_the_source_and_its_marks(
        self, populated_sqlite, target, tmp_path
    ):
        # The documented first step starts Strata on the target, which marks every upgrade step
        # done on a store with no rows. The source had one of them.
        complete_upgrade(ArtifactStore(tmp_path / "tgt", dialect=target))
        populated_sqlite.mark_upgrade_applied(MISBOUND_BUILDS_UPGRADE)

        migrate(self._source(tmp_path), target)

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target)
        assert migrated.get_latest_version("a1") is not None
        assert migrated.upgrade_applied(MISBOUND_BUILDS_UPGRADE)
        assert not migrated.upgrade_applied(CELL_DEFINITIONS_UPGRADE)

    def test_the_audit_sequence_is_moved_past_the_migrated_rows(
        self, populated_sqlite, target, tmp_path
    ):
        # registry_audit.seq is BIGSERIAL on Postgres. Explicit ids do not advance the
        # sequence, so without a resync the next audited mutation collides on the key.
        migrate(self._source(tmp_path), target)

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target)
        before = len(migrated.read_audit())
        migrated.set_alias("daily", "candidate", "a1", 1)
        assert len(migrated.read_audit()) == before + 1

    def test_the_audit_sequence_is_resynced_on_a_resumed_run(
        self, populated_sqlite, target, tmp_path
    ):
        # A run killed between the last commit and the resync leaves the sequence at 1.
        # The resumed run copies nothing, so gating the resync on "did this run copy"
        # would skip it forever.
        migrate(self._source(tmp_path), target)
        conn = target.connect()
        try:
            # Put the sequence back where an interrupted run would have left it.
            conn.execute("SELECT setval(pg_get_serial_sequence('registry_audit','seq'), 1, false)")
            conn.commit()
        finally:
            conn.close()

        second = migrate(self._source(tmp_path), target, allow_nonempty_target=True)
        assert second.total_copied == 0

        migrated = ArtifactStore(tmp_path / "tgt", dialect=target)
        before = len(migrated.read_audit())
        migrated.set_alias("daily", "candidate", "a1", 1)
        assert len(migrated.read_audit()) == before + 1

    def test_a_dangling_build_row_is_reported_not_fatal(self, populated_sqlite, target, tmp_path):
        # garbage_collect, cleanup_failed and delete_artifact remove artifact_versions
        # rows without touching artifact_builds, so a real store holds references Postgres
        # refuses and SQLite never checked. One bad row must not strand the migration.
        from vestigo.build_store import BuildStore

        BuildStore(tmp_path / "src" / "artifacts.sqlite")
        _insert_dangling_build(tmp_path / "src" / "artifacts.sqlite", "orphan")
        # The target needs the table too: a deployment with builds has booted its build
        # store on both sides.
        BuildStore(tmp_path / "tgt" / "artifacts.sqlite", dialect=target)

        result = migrate(self._source(tmp_path), target)

        assert result.total_copied > 0, "the good rows still moved"
        assert result.total_rejected == 1
        table, _key, _reason = result.rejected[0]
        assert table == "artifact_builds"
        # The artifact itself arrived regardless.
        assert ArtifactStore(tmp_path / "tgt", dialect=target).get_latest_version("a1") is not None

    def test_a_target_missing_only_unused_tables_is_fine(
        self, populated_sqlite, postgres_dsn, tmp_path
    ):
        # The documented flow boots only the artifact store against the target. Personal
        # mode never creates api_keys, and artifact_builds appears only with the build
        # store, so their absence must not be refused.
        dialect = PostgresDialect(postgres_dsn)
        try:
            conn = dialect.connect()
            conn.executescript(
                "DROP TABLE IF EXISTS artifact_builds, api_keys, artifact_versions, "
                "artifact_names, artifact_aliases, artifact_tags, registry_audit, "
                "registry_pending, artifact_publications, retention_roots, retention_edges, "
                "store_upgrades, nodes, node_inputs, build_releases, release_references, "
                "release_authorities, "
                "notebook_workers, notebook_worker_registry CASCADE;"
            )
            conn.commit()
            conn.close()
            ArtifactStore(tmp_path / "tgt2", dialect=dialect)

            plan = plan_migration(self._source(tmp_path), dialect)
            assert "api_keys" in plan.missing_in_target
            assert plan.blocking_tables == [], "no source rows need those tables"

            result = migrate(self._source(tmp_path), dialect)
            assert result.total_copied > 0
        finally:
            dialect.close()

    def test_a_blocking_table_is_refused_before_anything_is_written(
        self, populated_sqlite, postgres_dsn, tmp_path
    ):
        # Discovering this mid-loop would leave earlier tables committed, and the retry
        # would need allow_nonempty_target for a mistake the caller never made.
        dialect = PostgresDialect(postgres_dsn)
        try:
            conn = dialect.connect()
            conn.executescript(
                "DROP TABLE IF EXISTS artifact_builds, api_keys, artifact_versions, "
                "artifact_names, artifact_aliases, artifact_tags, registry_audit, "
                "registry_pending, artifact_publications, retention_roots, retention_edges, "
                "store_upgrades, nodes, node_inputs, build_releases, release_references, "
                "release_authorities, "
                "notebook_workers, notebook_worker_registry CASCADE;"
            )
            conn.commit()
            conn.close()
            ArtifactStore(tmp_path / "tgt3", dialect=dialect)

            # Drop the one table the source definitely has rows for.
            conn = dialect.connect()
            conn.executescript("DROP TABLE artifact_versions CASCADE;")
            conn.commit()
            conn.close()

            with pytest.raises(ValueError, match="missing"):
                migrate(self._source(tmp_path), dialect)

            conn = dialect.connect()
            try:
                remaining = conn.execute("SELECT COUNT(*) FROM artifact_names").fetchone()[0]
            finally:
                conn.close()
            assert remaining == 0
        finally:
            dialect.close()

    def test_a_rejected_row_does_not_take_its_batch_with_it(
        self, populated_sqlite, target, tmp_path
    ):
        """One rejected row must not roll back the rest of its batch while ``copied`` counts them.

        This needs a per-row savepoint; a single-row batch could not show the loss.
        """
        from vestigo.build_store import BuildStore

        builds = BuildStore(tmp_path / "src" / "artifacts.sqlite")
        version = populated_sqlite.get_latest_version("a1").version
        for i in range(99):
            builds.create_build(
                build_id=f"good-{i}", artifact_id="a1", version=version, executor_ref="x"
            )
        _insert_dangling_build(tmp_path / "src" / "artifacts.sqlite", "orphan")
        BuildStore(tmp_path / "tgt" / "artifacts.sqlite", dialect=target)

        result = migrate(self._source(tmp_path), target)

        conn = target.connect()
        try:
            actual = conn.execute("SELECT COUNT(*) FROM artifact_builds").fetchone()[0]
        finally:
            conn.close()

        assert result.total_rejected == 1
        assert result.copied["artifact_builds"] == 99
        assert actual == result.copied["artifact_builds"]

    def test_a_value_postgres_refuses_is_rejected_not_fatal(
        self, populated_sqlite, target, tmp_path
    ):
        # A NUL byte inside TEXT: SQLite stores it, Postgres refuses it with a DataError,
        # not an IntegrityError, so both must be caught or the run aborts mid-way.
        conn = SqliteDialect(tmp_path / "src" / "artifacts.sqlite").connect()
        try:
            conn.execute(
                "INSERT INTO artifact_tags (tenant, artifact_id, version, key, value, updated_at) "
                "VALUES ('', 'a1', 1, 'bad', ?, 1.0)",
                ("has\x00nul",),
            )
            conn.commit()
        finally:
            conn.close()

        result = migrate(self._source(tmp_path), target)
        assert result.total_rejected == 1
        assert result.rejected[0][0] == "artifact_tags"
        # The run still finished the tables after it.
        assert ArtifactStore(tmp_path / "tgt", dialect=target).get_latest_version("a1") is not None

    def test_every_table_in_the_store_is_migrated_or_deliberately_skipped(self, tmp_path):
        # A table added to the store without an entry here is silently left behind.
        import sqlite3

        from vestigo.build_store import BuildStore

        from strata.auth.api_keys import ApiKeyStore
        from strata.streaming.ownership import StreamOwnershipStore

        db = tmp_path / "all" / "artifacts.sqlite"
        ArtifactStore(db.parent)
        BuildStore(db)
        ApiKeyStore(db)
        StreamOwnershipStore(db)
        NotebookWorkerStore(db)
        conn = sqlite3.connect(str(db))
        try:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
                )
            }
        finally:
            conn.close()

        ephemeral = {*TRANSIENT_TABLES, "stream_owners"}
        assert tables - ephemeral == {table for table, _ in MIGRATED_TABLES}

    def test_stream_owners_is_not_migrated(self):
        # It records which node serves a live stream; none survive the move.
        assert "stream_owners" not in {table for table, _ in MIGRATED_TABLES}

    def test_artifact_versions_is_copied_before_its_dependents(self):
        # Postgres enforces the foreign keys from artifact_builds and
        # artifact_names into artifact_versions; SQLite never did.
        order = [table for table, _ in MIGRATED_TABLES]
        assert order.index("artifact_versions") < order.index("artifact_names")
        assert order.index("artifact_versions") < order.index("artifact_builds")


class TestTheCommand:
    """``strata migrate`` on a real target: what it prints and what it exits with."""

    def _migrate(self, tmp_path, dsn, *flags):
        return main(["migrate", "--artifact-dir", str(tmp_path / "src"), "--to-dsn", dsn, *flags])

    def test_a_dry_run_reports_the_counts_and_writes_nothing(
        self, populated_sqlite, target, postgres_dsn, tmp_path, capsys
    ):
        assert self._migrate(tmp_path, postgres_dsn, "--dry-run") == 0

        out = capsys.readouterr().out
        assert "Dry run:" in out
        assert ArtifactStore(tmp_path / "tgt", dialect=target).get_latest_version("a1") is None

    def test_a_run_moves_the_store_and_hides_the_password(
        self, populated_sqlite, target, postgres_dsn, tmp_path, capsys
    ):
        scheme, rest = postgres_dsn.split("://", 1)
        credentials, host = rest.rsplit("@", 1)
        user, password = credentials.split(":", 1)

        assert self._migrate(tmp_path, postgres_dsn) == 0

        out = capsys.readouterr().out
        assert "Copied " in out
        assert f"Target  {scheme}://{user}:***@{host}\n" in out
        assert f":{password}@" not in out
        assert ArtifactStore(tmp_path / "tgt", dialect=target).get_latest_version("a1") is not None

    def test_a_refused_row_fails_the_command(
        self, populated_sqlite, target, postgres_dsn, tmp_path, capsys
    ):
        # `strata migrate && cut-over` must not switch to a target missing rows.
        from vestigo.build_store import BuildStore

        BuildStore(tmp_path / "src" / "artifacts.sqlite")
        _insert_dangling_build(tmp_path / "src" / "artifacts.sqlite", "orphan")
        BuildStore(tmp_path / "tgt" / "artifacts.sqlite", dialect=target)

        assert self._migrate(tmp_path, postgres_dsn) == 1

        out = capsys.readouterr().out
        assert "1 rows were refused by the target:" in out
        refused = out.split("rows were refused by the target:\n", 1)[1].splitlines()[0]
        assert refused.lstrip().startswith("artifact_builds") and "orphan" in refused

    def test_a_populated_target_needs_the_flag(
        self, populated_sqlite, target, postgres_dsn, tmp_path, capsys
    ):
        assert self._migrate(tmp_path, postgres_dsn) == 0
        capsys.readouterr()

        assert self._migrate(tmp_path, postgres_dsn) == 1
        assert capsys.readouterr().out.rstrip().splitlines()[-1].startswith("Refused:")

        assert self._migrate(tmp_path, postgres_dsn, "--allow-nonempty-target") == 0
        assert "Copied 0 rows" in capsys.readouterr().out
