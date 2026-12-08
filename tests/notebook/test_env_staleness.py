"""Tests for environment staleness and causality tracking.

Covers component hashes in artifact metadata, env_changed vs source_changed causality,
environment metadata in ``.strata/runtime.json``, and staleness after a dependency change.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from strata.notebook.dependencies import add_dependency
from strata.notebook.env import compute_execution_env_hash, local_packages
from strata.notebook.models import CellStatus
from strata.notebook.provenance import compute_source_hash
from strata.notebook.session import SessionManager
from strata.notebook.workers import worker_runtime_identity
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    update_environment_metadata,
    write_cell,
)

pytestmark = pytest.mark.integration


def _create_notebook_with_cell(tmp_path: Path, cell_source: str = "x = 1") -> tuple[Path, str]:
    """Create a notebook with one cell and return (nb_dir, cell_id)."""
    nb_dir = create_notebook(tmp_path, "test_nb")
    cell_id = "c1"
    add_cell_to_notebook(nb_dir, cell_id)
    write_cell(nb_dir, cell_id, cell_source)
    return nb_dir, cell_id


class TestComponentHashStorage:
    @pytest.fixture
    def session_with_executed_cell(self, tmp_path):
        """Create a session, execute a cell, return (session, cell_id)."""
        nb_dir, cell_id = _create_notebook_with_cell(tmp_path, "x = 42")
        # Two cells, so the first cell's output is consumed (and stored).
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "y = x + 1")

        mgr = SessionManager()
        session = mgr.open_notebook(nb_dir)
        return session, "c1"

    @pytest.mark.asyncio
    async def test_stored_hashes_in_artifact(self, session_with_executed_cell):
        """After execution, artifact transform_spec contains source_hash and env_hash."""
        from strata.notebook.executor import CellExecutor

        session, cell_id = session_with_executed_cell
        executor = CellExecutor(session)
        result = await executor.execute_cell(cell_id, "x = 42")
        assert result.success

        cell = next(c for c in session.notebook_state.cells if c.id == cell_id)
        assert cell.artifact_uri is not None

        parts = cell.artifact_uri.split("/")
        artifact_id = parts[-1].split("@")[0]
        version = int(parts[-1].split("@v=")[1])

        artifact = session.artifact_manager.artifact_store.get_artifact(artifact_id, version)
        assert artifact is not None
        assert artifact.transform_spec is not None

        spec = json.loads(artifact.transform_spec)
        params = spec["params"]

        assert "source_hash" in params
        assert "env_hash" in params
        assert params["source_hash"] == compute_source_hash("x = 42")
        assert params["env_hash"] == compute_execution_env_hash(
            runtime_identity=worker_runtime_identity(
                session.notebook_state,
                None,
            ),
            local_packages=local_packages(session.path),
            language="python",
        )


class TestCausalityEnvChanged:
    """Causality inspector distinguishes env changes from source changes."""

    @pytest.mark.asyncio
    async def test_env_change_detected(self, tmp_path):
        """After changing dependencies, causality reports env_changed."""
        nb_dir, cell_id = _create_notebook_with_cell(tmp_path, "x = 1")
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "y = x + 1")

        mgr = SessionManager()
        session = mgr.open_notebook(nb_dir)

        from strata.notebook.executor import CellExecutor

        executor = CellExecutor(session)
        result = await executor.execute_cell("c1", "x = 1")
        assert result.success

        # Adding a dependency changes the lockfile.
        add_result = add_dependency(nb_dir, "six")
        assert add_result.success
        assert add_result.lockfile_changed

        session.ensure_venv_synced()
        session.compute_staleness()

        # c1 has a cached artifact with old env_hash, current env_hash is different
        chain = session.causality_map["c1"]
        env_details = [d for d in chain.details if d.type == "env_changed"]
        assert len(env_details) > 0, f"Expected env_changed, got {chain.details}"

    @pytest.mark.asyncio
    async def test_an_r_lock_leaves_a_python_cell_ready(self, tmp_path):
        """Initialize renv writes renv.lock, which no Python cell runs in (#1833)."""
        nb_dir, _ = _create_notebook_with_cell(tmp_path, "x = 1")
        session = SessionManager().open_notebook(nb_dir)

        from strata.notebook.executor import CellExecutor

        assert (await CellExecutor(session).execute_cell("c1", "x = 1")).success
        (nb_dir / "renv.lock").write_text('{"R": {"Version": "4.4.0"}, "Packages": {}}\n')
        session.compute_staleness()

        assert session.notebook_state.get_cell("c1").status == CellStatus.READY
        chain = session.causality_map.get("c1")
        assert chain is None or not [d for d in chain.details if d.type == "env_changed"]

    @pytest.mark.asyncio
    async def test_an_r_job_reports_its_own_lock_changed(self, tmp_path, monkeypatch):
        """``uv.lock`` does not move, so only ``renv.lock`` says the job changed a lock."""
        from strata.notebook import dependencies
        from strata.notebook.environment_jobs import EnvironmentJobSnapshot
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession

        nb_dir, _ = _create_notebook_with_cell(tmp_path)
        (nb_dir / "renv.lock").write_text("before")

        async def renv_add(notebook_dir, package, *, on_update):
            (notebook_dir / "renv.lock").write_text("after")
            return dependencies.RJobResult(
                success=True, action="r_add", package=package, lockfile_changed=True
            )

        monkeypatch.setattr(dependencies, "renv_add", renv_add)
        session = NotebookSession(parse_notebook(nb_dir), nb_dir)
        job = EnvironmentJobSnapshot(
            id="j",
            action="r_add",
            package="glue",
            command="",
            status="running",
            phase="",
            started_at=0,
        )

        await session.environment_jobs._run_r(job)

        assert job.lockfile_changed is True

    async def test_source_change_not_env(self, tmp_path):
        """After changing source (not env), causality reports source_changed."""
        nb_dir, cell_id = _create_notebook_with_cell(tmp_path, "x = 1")
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "y = x + 1")

        mgr = SessionManager()
        session = mgr.open_notebook(nb_dir)

        from strata.notebook.executor import CellExecutor

        executor = CellExecutor(session)
        result = await executor.execute_cell("c1", "x = 1")
        assert result.success

        # Change the source but not the env.
        write_cell(nb_dir, "c1", "x = 999")
        cell = next(c for c in session.notebook_state.cells if c.id == "c1")
        cell.source = "x = 999"
        session.re_analyze_cell("c1")
        session.compute_staleness()

        chain = session.causality_map["c1"]
        source_details = [d for d in chain.details if d.type == "source_changed"]
        env_details = [d for d in chain.details if d.type == "env_changed"]
        assert len(source_details) > 0
        # env should NOT be in there since lockfile didn't change
        assert len(env_details) == 0


class TestStoredHashLookup:
    """Cached artifacts carry the component hashes ``_upstream_moved_under`` reads."""

    @pytest.mark.asyncio
    async def test_reads_env_and_source_hash(self, tmp_path):
        """Stored env_hash and source_hash round-trip through artifact metadata."""
        nb_dir, cell_id = _create_notebook_with_cell(tmp_path, "x = 1")
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "y = x + 1")

        mgr = SessionManager()
        session = mgr.open_notebook(nb_dir)

        from strata.notebook.executor import CellExecutor

        executor = CellExecutor(session)
        result = await executor.execute_cell("c1", "x = 1")
        assert result.success

        cell = session.notebook_state.get_cell("c1")
        artifact_id, version = session.parse_artifact_uri(cell.artifact_uri)
        artifact = session.artifact_manager.artifact_store.get_artifact(artifact_id, version)
        stored_env = artifact.params["env_hash"]
        stored_src = artifact.params["source_hash"]

        assert stored_env == compute_execution_env_hash(
            local_packages=local_packages(nb_dir),
            runtime_identity=worker_runtime_identity(
                session.notebook_state,
                None,
            ),
            language="python",
        )
        assert stored_src == compute_source_hash("x = 1")

    @pytest.mark.asyncio
    async def test_deleted_upstream_artifact_marks_input_changed(self, tmp_path):
        """Deleting an upstream artifact surfaces as ``input_changed`` for downstream."""
        nb_dir = create_notebook(tmp_path, "multi_output")
        add_cell_to_notebook(nb_dir, "c1")
        write_cell(nb_dir, "c1", "x = 1\ny = 2")
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "z = x + y")

        mgr = SessionManager()
        session = mgr.open_notebook(nb_dir)

        from strata.notebook.executor import CellExecutor

        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = 1\ny = 2")).success
        assert (await executor.execute_cell("c2", "z = x + y")).success

        artifact_id = f"nb_{session.notebook_state.id}_cell_c1_var_y"
        artifact = session.artifact_manager.artifact_store.get_latest_version(artifact_id)
        assert artifact is not None
        assert session.artifact_manager.artifact_store.delete_artifact(
            artifact_id, artifact.version
        )

        session.compute_staleness()
        chain = session.causality_map.get("c2")

        assert chain is not None
        assert any(detail.type == "input_changed" for detail in chain.details)


class TestNeverRun:
    def test_a_cell_that_never_ran_has_nothing_to_explain(self, tmp_path):
        """A new cell is idle because it never ran, not because its source changed."""
        nb_dir, _ = _create_notebook_with_cell(tmp_path, "x = 1")
        add_cell_to_notebook(nb_dir, "c2", after_cell_id="c1")
        write_cell(nb_dir, "c2", "y = x + 1")
        session = SessionManager().open_notebook(nb_dir)

        session.compute_staleness()
        assert session.causality_map == {}

        # Once it has a result to compare against, a change is explained.
        session.notebook_state.get_cell("c1").last_provenance_hash = "an-earlier-run"
        session.compute_staleness()
        chain = session.causality_map["c1"]
        assert (chain.reason, chain.details, chain.incomplete) == ("unknown", [], True)


class TestEnvironmentMetadata:
    """Environment metadata lives in ``.strata/runtime.json``: it changes on every ``uv sync``
    and does not belong in the committed ``notebook.toml``.
    """

    def test_environment_populated_on_create(self, tmp_path):
        """create_notebook populates environment in runtime.json."""
        from strata.notebook.runtime_state import load_runtime_state

        nb_dir = create_notebook(tmp_path, "env_meta")
        env = load_runtime_state(nb_dir).environment

        assert env.lockfile_hash
        assert env.python_version.startswith(f"{sys.version_info.major}.")

    def test_environment_updated_after_dep_change(self, tmp_path):
        """update_environment_metadata refreshes lockfile_hash in runtime.json."""
        from strata.notebook.runtime_state import load_runtime_state

        nb_dir = create_notebook(tmp_path, "env_update")
        old_hash = load_runtime_state(nb_dir).environment.lockfile_hash

        result = add_dependency(nb_dir, "six")
        assert result.success

        update_environment_metadata(nb_dir)

        new_hash = load_runtime_state(nb_dir).environment.lockfile_hash
        assert old_hash != new_hash

    def test_environment_missing_no_crash(self, tmp_path):
        """update_environment_metadata on non-notebook dir doesn't crash."""
        # No notebook.toml: returns silently.
        update_environment_metadata(tmp_path)
