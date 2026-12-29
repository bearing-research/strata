"""Tests for the notebook session manager lifecycle."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import cast

import pytest

from strata.notebook.models import (
    CellMeta,
    CellStatus,
    MountMode,
    MountSpec,
    NotebookToml,
    WorkerBackendType,
    WorkerSpec,
)
from strata.notebook.pool import WarmProcessPool
from strata.notebook.provenance import compute_source_hash
from strata.notebook.session import EnvironmentJobSnapshot, NotebookSession, SessionManager
from strata.notebook.writer import (
    add_cell_to_notebook,
    create_notebook,
    rename_notebook,
    write_cell,
    write_notebook_toml,
)

_MINIMAL_PNG_LITERAL = (
    'b"\\x89PNG\\r\\n\\x1a\\n\\x00\\x00\\x00\\rIHDR\\x00\\x00\\x00\\x01\\x00\\x00\\x00\\x01'
    "\\x08\\x04\\x00\\x00\\x00\\xb5\\x1c\\x0c\\x02\\x00\\x00\\x00\\x0bIDATx\\xdac\\xfc\\xff"
    '\\x1f\\x00\\x03\\x03\\x02\\x00\\xef\\x9b\\xe0M\\x00\\x00\\x00\\x00IEND\\xaeB`\\x82"'
)
_MARKDOWN_LITERAL = '"# Reopened\\n\\nRendered after refresh."'


def test_close_session_without_running_loop_uses_nowait_pool_shutdown(monkeypatch, tmp_path: Path):
    """Sync close_session still triggers warm-pool cleanup."""
    manager = SessionManager()
    notebook_dir = create_notebook(tmp_path, "session_close")

    called: list[str] = []

    def _fake_shutdown_nowait(self):
        called.append("shutdown")

    monkeypatch.setattr(
        "strata.notebook.pool.WarmProcessPool.shutdown_nowait",
        _fake_shutdown_nowait,
    )

    session = manager.open_notebook(notebook_dir)
    manager.close_session(session.id)

    assert called == ["shutdown"]


def test_close_session_tolerates_non_pool_warm_pool(tmp_path: Path):
    """Closing a session tolerates warm-pool test doubles without pool methods."""
    manager = SessionManager()
    notebook_dir = create_notebook(tmp_path, "session_close_tolerant")

    session = manager.open_notebook(notebook_dir)
    session.warm_pool = cast(WarmProcessPool, object())

    manager.close_session(session.id)

    assert session.id not in manager.list_sessions()


def test_reload_preserves_ready_leaf_runtime_state(tmp_path: Path):
    """Metadata-only reloads must not drop an executed leaf back to idle."""
    notebook_dir = create_notebook(tmp_path, "reload_state")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = 1")).success

    asyncio.run(_prime())
    session.mark_executed_ready("c1")

    rename_notebook(notebook_dir, "reload_state_renamed")
    session.reload()

    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert cell.status == "ready"


def test_a_running_cell_says_how_long_it_has_run_across_a_reload(tmp_path: Path, monkeypatch):
    """A page opened mid-run counts from the start, also after another cell's edit reloads."""
    notebook_dir = create_notebook(tmp_path, "running_for")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    session = SessionManager().open_notebook(notebook_dir)
    now = 1000.0
    monkeypatch.setattr("strata.notebook.session._time.monotonic", lambda: now)

    def running_for() -> int | None:
        cell = session.notebook_state.get_cell("c1")
        assert cell is not None
        return session.serialize_cell(cell).get("running_for_ms")

    assert running_for() is None
    session.mark_cell_running("c1")
    now += 90
    assert running_for() == 90_000
    session.reload()
    now += 30
    assert running_for() == 120_000
    session.mark_cell_error("c1")
    assert running_for() is None


def test_a_running_fan_out_keeps_what_failed_and_its_latest(tmp_path: Path):
    """A page opened mid-run learns how far it is, however many instances there are."""
    notebook_dir = create_notebook(tmp_path, "fan_out")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    session = SessionManager().open_notebook(notebook_dir)

    def indexes() -> list[int]:
        cell = session.notebook_state.get_cell("c1")
        assert cell is not None
        return [p["index"] for p in session.serialize_cell(cell).get("variant_progress", [])]

    session.mark_cell_running("c1")
    for index in range(5):
        session.record_variant_progress("c1", {"index": index, "success": index != 1})
    assert indexes() == [1, 4]
    session.reload()
    assert indexes() == [1, 4]
    session.mark_cell_running("c1")
    assert indexes() == []


def test_cold_open_restores_a_leaf_whose_only_product_is_stdout(tmp_path: Path):
    """A leaf stores its console under a provenance subkey; a cold open must find it."""
    notebook_dir = create_notebook(tmp_path, "cold_open_leaf")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    add_cell_to_notebook(notebook_dir, "c2", "c1")
    write_cell(notebook_dir, "c2", "y = x + 1\nprint(y)")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor
    from strata.notebook.ops import LocalNotebookOps

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = 1")).success
        assert (await executor.execute_cell("c2", "y = x + 1\nprint(y)")).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    leaf = next(c for c in reopened.notebook_state.cells if c.id == "c2")
    assert leaf.status == "ready"
    assert leaf.console_stdout == "2\n"
    # The offline CLI (status / cell list) resolves through the same path.
    assert LocalNotebookOps(notebook_dir).get_cell("c2").status == "ready"


def test_cold_open_restores_a_leaf_only_ever_rerun(tmp_path: Path):
    """A rerun (also what ``strata run --force`` does) records the leaf's console, so a leaf
    that never had a plain run still reads ready on a cold open.
    """
    notebook_dir = create_notebook(tmp_path, "cold_open_rerun_leaf")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "print('hi')")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        assert (await CellExecutor(session).execute_cell_rerun("c1", "print('hi')")).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    leaf = reopened.notebook_state.cells[0]
    assert leaf.status == "ready"
    assert leaf.console_stdout == "hi\n"


def test_cold_open_restores_a_silent_leaf(tmp_path: Path):
    """A leaf that stores no variable and prints nothing still ran; its empty console is the
    record of that run, and a cold open must find it.
    """
    notebook_dir = create_notebook(tmp_path, "cold_open_silent_leaf")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    add_cell_to_notebook(notebook_dir, "c2", "c1")
    write_cell(notebook_dir, "c2", "import os\ny = x + 1")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor
    from strata.notebook.ops import LocalNotebookOps

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = 1")).success
        assert (await executor.execute_cell("c2", "import os\ny = x + 1")).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    leaf = next(c for c in reopened.notebook_state.cells if c.id == "c2")
    assert leaf.status == "ready"
    assert leaf.console_stdout == ""
    assert LocalNotebookOps(notebook_dir).get_cell("c2").status == "ready"


def test_cold_open_restores_a_leaf_loop(tmp_path: Path):
    """A leaf loop stores its console like any leaf, so a cold open reads it ready."""
    notebook_dir = create_notebook(tmp_path, "cold_open_leaf_loop")
    add_cell_to_notebook(notebook_dir, "seed")
    write_cell(notebook_dir, "seed", "state = 0")
    add_cell_to_notebook(notebook_dir, "loop", "seed")
    loop_src = "# @loop max_iter=2 carry=state\nstate = state + 1\nprint(state)\n"
    write_cell(notebook_dir, "loop", loop_src)

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor
    from strata.notebook.ops import LocalNotebookOps

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("seed", "state = 0")).success
        result = await executor.execute_cell("loop", loop_src)
        assert result.success, result.error
        assert result.execution_method == "loop"

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    loop = next(c for c in reopened.notebook_state.cells if c.id == "loop")
    assert loop.status == "ready"
    assert LocalNotebookOps(notebook_dir).get_cell("loop").status == "ready"


def test_cold_open_restores_a_silent_leaf_run_in_a_batch(tmp_path: Path):
    """Run All persists a silent leaf's record too, so a cold open after it reads ready."""
    notebook_dir = create_notebook(tmp_path, "cold_open_silent_leaf_batch")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")
    add_cell_to_notebook(notebook_dir, "c2", "c1")
    write_cell(notebook_dir, "c2", "import os\ny = x + 1")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor
    from strata.notebook.ops import LocalNotebookOps

    specs = [
        {
            "cell_id": cell.id,
            "source": cell.source,
            "consumed_vars": sorted(session.dag.consumed_variables.get(cell.id, set())),
            "env": {},
            "source_hash": "",
            "env_hash": "",
        }
        for cell in session.notebook_state.cells
    ]

    async def _prime() -> None:
        result = await CellExecutor(session).execute_batch(specs)
        assert result.completed, result.end_reason
        assert {r.cell_id: r.status for r in result.cell_results} == {"c1": "ok", "c2": "ok"}

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    assert {c.id: c.status for c in reopened.notebook_state.cells} == {
        "c1": "ready",
        "c2": "ready",
    }
    assert LocalNotebookOps(notebook_dir).get_cell("c2").status == "ready"


def test_reload_does_not_restore_ready_state_after_mount_change(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "reload_mount_state")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = raw_data.name")

    data_a = tmp_path / "data_a"
    data_b = tmp_path / "data_b"
    data_a.mkdir()
    data_b.mkdir()

    def _write_notebook_mount(uri: str) -> None:
        write_notebook_toml(
            notebook_dir,
            NotebookToml(
                notebook_id="reload_mount_state",
                name="reload_mount_state",
                cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
                mounts=[
                    MountSpec(
                        name="raw_data",
                        uri=uri,
                        mode=MountMode.READ_ONLY,
                    )
                ],
            ),
        )

    _write_notebook_mount(f"file://{data_a}")

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = raw_data.name")).success

    asyncio.run(_prime())
    session.mark_executed_ready("c1")

    _write_notebook_mount(f"file://{data_b}")
    session.reload()

    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert cell.status == "stale"
    assert cell.staleness.reasons == ["external"]


def _prime_env_reload_session(tmp_path: Path, source: str, notebook_env: dict[str, str]):
    """Set up a notebook with one executed cell for env-reload tests."""
    notebook_dir = create_notebook(tmp_path, "reload_env_state")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", source)

    write_notebook_toml(
        notebook_dir,
        NotebookToml(
            notebook_id="reload_env_state",
            name="reload_env_state",
            cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
            env=notebook_env,
        ),
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", source)).success

    asyncio.run(_prime())
    session.mark_executed_ready("c1")

    primed = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert primed.status == CellStatus.READY
    return notebook_dir, session, primed


def test_reload_preserves_outputs_when_referenced_env_changes(tmp_path: Path):
    """A cell reading ``APP_MODE`` goes non-ready when it changes but keeps its outputs and URIs."""
    source = "import os\nmode = os.environ['APP_MODE']\nmode"
    notebook_dir, session, primed = _prime_env_reload_session(tmp_path, source, {"APP_MODE": "a"})
    previous_display_outputs = [out.model_copy(deep=True) for out in primed.display_outputs]
    previous_artifact_uri = primed.artifact_uri
    previous_artifact_uris = dict(primed.artifact_uris)
    assert previous_display_outputs, "cell should have primed display outputs"

    write_notebook_toml(
        notebook_dir,
        NotebookToml(
            notebook_id="reload_env_state",
            name="reload_env_state",
            cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
            env={"APP_MODE": "b"},
        ),
    )
    session.reload()

    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert cell.status != CellStatus.READY
    assert cell.display_outputs == previous_display_outputs
    assert cell.artifact_uri == previous_artifact_uri
    assert cell.artifact_uris == previous_artifact_uris


def test_reload_keeps_unrelated_cells_ready_after_env_change(tmp_path: Path):
    """A new env var invalidates only cells that reference or declare it.

    The common case: saving an API key for an LLM helper must not gray out every cell.
    """
    source = "x = 1\nx"
    notebook_dir, session, primed = _prime_env_reload_session(tmp_path, source, {"APP_MODE": "a"})
    previous_display_outputs = [out.model_copy(deep=True) for out in primed.display_outputs]

    write_notebook_toml(
        notebook_dir,
        NotebookToml(
            notebook_id="reload_env_state",
            name="reload_env_state",
            cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
            env={"APP_MODE": "a", "OPENAI_API_KEY": "sk-new"},
        ),
    )
    session.reload()

    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert cell.status == CellStatus.READY
    assert cell.display_outputs == previous_display_outputs


def test_reload_does_not_restore_ready_state_after_worker_runtime_change(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "reload_worker_state")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(notebook_dir, "c1", "x = 1")

    write_notebook_toml(
        notebook_dir,
        NotebookToml(
            notebook_id="reload_worker_state",
            name="reload_worker_state",
            cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
            worker="cpu-analytics",
            workers=[
                WorkerSpec(
                    name="cpu-analytics",
                    backend=WorkerBackendType.LOCAL,
                    runtime_id="py311-a",
                )
            ],
        ),
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", "x = 1")).success

    asyncio.run(_prime())
    session.mark_executed_ready("c1")

    write_notebook_toml(
        notebook_dir,
        NotebookToml(
            notebook_id="reload_worker_state",
            name="reload_worker_state",
            cells=[CellMeta(id="c1", file="c1.py", language="python", order="a0")],
            worker="cpu-analytics",
            workers=[
                WorkerSpec(
                    name="cpu-analytics",
                    backend=WorkerBackendType.LOCAL,
                    runtime_id="py311-b",
                )
            ],
        ),
    )
    session.reload()

    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    assert cell.status == "stale"
    assert cell.staleness.reasons == ["env"]


def test_open_notebook_can_reuse_existing_session_by_path(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "reuse_open")
    manager = SessionManager()

    session = manager.open_notebook(notebook_dir)
    original_id = session.id

    rename_notebook(notebook_dir, "reuse_open_renamed")

    reopened = manager.open_notebook(notebook_dir, reuse_existing=True)

    assert reopened is session
    assert reopened.id == original_id
    assert reopened.notebook_state.name == "reuse_open_renamed"


def test_open_notebook_reuse_existing_session_keeps_pending_environment(
    monkeypatch, tmp_path: Path
):
    """Reusing a live session keeps its pending env bootstrap rather than refreshing it."""
    notebook_dir = create_notebook(tmp_path, "reuse_pending")
    manager = SessionManager()

    session = manager.open_notebook(notebook_dir)
    session.environment_job = EnvironmentJobSnapshot(
        id="job-123",
        action="sync",
        command="uv sync",
        status="running",
        phase="uv_running",
        started_at=1,
    )
    session.mark_environment_pending()

    def _fail_refresh() -> None:
        raise AssertionError("refresh_environment_runtime should not be called")

    monkeypatch.setattr(session, "refresh_environment_runtime", _fail_refresh)

    reopened = manager.open_notebook(notebook_dir, reuse_existing=True)

    assert reopened is session
    assert reopened.environment_sync_state == "pending"


@pytest.mark.parametrize(("action", "status"), [("sync", "completed"), ("add", "failed")])
def test_a_notebook_reopened_as_its_environment_job_ends_still_runs(tmp_path: Path, action, status):
    """Nothing after a job's last phase, or a failed one, makes a pending environment ready."""
    notebook_dir = create_notebook(tmp_path, "reuse_job_ending")
    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)
    assert session.environment_sync_state == "ready"
    venv_python = session.venv_python
    session.environment_job = EnvironmentJobSnapshot(
        id="job-123",
        action=action,
        command=f"uv {action}",
        status="running",
        phase="starting_warm_pool",
        started_at=1,
    )

    assert manager.open_notebook(notebook_dir, reuse_existing=True) is session
    assert session.environment_execution_block_message()  # the job still holds it
    session.environment_job.status = status

    assert session.environment_execution_block_message() is None
    assert session.venv_python == venv_python


def test_open_notebook_reuse_existing_session_does_not_reload_while_execution_active(
    monkeypatch, tmp_path: Path
):
    """Reusing a live session must not reload while execution is in flight."""
    notebook_dir = create_notebook(tmp_path, "reuse_running")
    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook import ws as notebook_ws

    async def _exercise() -> None:
        execution_state = notebook_ws._ensure_execution_state(session.id)
        blocker = asyncio.Event()
        task = asyncio.create_task(blocker.wait())
        execution_state.execution_task = task

        def _fail_reload() -> None:
            raise AssertionError("reload should not be called during active execution")

        def _fail_refresh() -> None:
            raise AssertionError(
                "refresh_environment_runtime should not be called during active execution"
            )

        monkeypatch.setattr(session, "reload", _fail_reload)
        monkeypatch.setattr(session, "refresh_environment_runtime", _fail_refresh)

        try:
            reopened = manager.open_notebook(notebook_dir, reuse_existing=True)
            assert reopened is session
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(_exercise())


def test_open_notebook_restores_persisted_display_output(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "restore_display")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(
        notebook_dir,
        "c1",
        f"""
class Display:
    def _repr_png_(self):
        return {_MINIMAL_PNG_LITERAL}

Display()
""",
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", session.notebook_state.cells[0].source)).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    cell = next(c for c in reopened.notebook_state.cells if c.id == "c1")
    serialized = reopened.serialize_cell(cell)

    assert serialized["status"] == "ready"
    assert serialized["display_output"]["content_type"] == "image/png"
    assert serialized["display_output"]["artifact_uri"].startswith("strata://artifact/")
    assert serialized["display_output"]["inline_data_url"].startswith("data:image/png;base64,")


def test_open_notebook_restores_persisted_markdown_display_output(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "restore_markdown_display")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(
        notebook_dir,
        "c1",
        f"""
class Display:
    def _repr_markdown_(self):
        return {_MARKDOWN_LITERAL}

Display()
""",
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", session.notebook_state.cells[0].source)).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    cell = next(c for c in reopened.notebook_state.cells if c.id == "c1")
    serialized = reopened.serialize_cell(cell)

    assert serialized["status"] == "ready"
    assert serialized["display_output"]["content_type"] == "text/markdown"
    assert serialized["display_output"]["artifact_uri"].startswith("strata://artifact/")
    assert serialized["display_output"]["markdown_text"] == "# Reopened\n\nRendered after refresh."


def test_open_notebook_restores_explicit_display_side_effect_output(tmp_path: Path):
    notebook_dir = create_notebook(tmp_path, "restore_display_side_effect")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(
        notebook_dir,
        "c1",
        """
display(Markdown("# Side effect\\n\\nStill here."))
""",
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", session.notebook_state.cells[0].source)).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    cell = next(c for c in reopened.notebook_state.cells if c.id == "c1")
    serialized = reopened.serialize_cell(cell)

    assert serialized["status"] == "ready"
    assert serialized["display_output"]["content_type"] == "text/markdown"
    assert serialized["display_output"]["markdown_text"] == "# Side effect\n\nStill here."


def test_open_notebook_restores_multiple_display_outputs_in_order(tmp_path: Path):
    """Ordered display outputs come back, plus the legacy last-item shim."""
    notebook_dir = create_notebook(tmp_path, "restore_multiple_displays")
    add_cell_to_notebook(notebook_dir, "c1")
    write_cell(
        notebook_dir,
        "c1",
        """
display(Markdown("# First"))
42
""",
    )

    manager = SessionManager()
    session = manager.open_notebook(notebook_dir)

    from strata.notebook.executor import CellExecutor

    async def _prime() -> None:
        executor = CellExecutor(session)
        assert (await executor.execute_cell("c1", session.notebook_state.cells[0].source)).success

    asyncio.run(_prime())
    manager.close_session(session.id)

    reopened = SessionManager().open_notebook(notebook_dir)
    cell = next(c for c in reopened.notebook_state.cells if c.id == "c1")
    serialized = reopened.serialize_cell(cell)

    assert serialized["status"] == "ready"
    assert len(serialized["display_outputs"]) == 2
    assert serialized["display_outputs"][0]["content_type"] == "text/markdown"
    assert serialized["display_outputs"][0]["markdown_text"] == "# First"
    assert serialized["display_outputs"][1]["content_type"] == "json/object"
    assert serialized["display_outputs"][1]["preview"] == 42
    assert serialized["display_output"]["content_type"] == "json/object"
    assert serialized["display_output"]["preview"] == 42


def test_serialize_cell_surfaces_module_cell_status(tmp_path: Path):
    """serialize_cell reports is_module_cell and module_exports for the UI's module pill."""
    nb_dir = create_notebook(tmp_path, "module_flag", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "mod")
    write_cell(
        nb_dir,
        "mod",
        "import math\n\nSTEP = 0.5\n\ndef scaled(x):\n    return x * STEP\n",
    )
    add_cell_to_notebook(nb_dir, "runtime", after_cell_id="mod")
    write_cell(nb_dir, "runtime", "y = scaled(2)\n")

    session = SessionManager().open_notebook(nb_dir)
    mod_cell = next(c for c in session.notebook_state.cells if c.id == "mod")
    runtime_cell = next(c for c in session.notebook_state.cells if c.id == "runtime")

    mod_payload = session.serialize_cell(mod_cell)
    assert mod_payload["is_module_cell"] is True
    exports = {entry["name"]: entry["kind"] for entry in mod_payload["module_exports"]}
    assert exports == {"STEP": "constant", "scaled": "function"}

    runtime_payload = session.serialize_cell(runtime_cell)
    assert runtime_payload["is_module_cell"] is False
    assert "module_exports" not in runtime_payload


def test_a_stored_missing_package_is_still_offered(tmp_path: Path):
    """The error came back after a reload without the button that fixes it."""
    source = "import nothere\n"
    nb_dir = create_notebook(tmp_path, "offer", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "a")
    write_cell(nb_dir, "a", source)
    cell = SessionManager().open_notebook(nb_dir).notebook_state.cells[0]
    cell.error = "ModuleNotFoundError: No module named 'nothere'"
    cell.error_source_hash = compute_source_hash(source)

    offered = cell.serialize()
    assert (offered["suggest_install_language"], offered["suggest_install"]) == (
        "python",
        "nothere",
    )

    # Raised from a missing optional import, whose install would not fix it.
    cell.error = (
        "Traceback (most recent call last):\n"
        '  File "<cell>", line 2, in <module>\n'
        "ModuleNotFoundError: No module named 'gone'\n\n"
        "The above exception was the direct cause of the following exception:\n\n"
        "Traceback (most recent call last):\n"
        '  File "<cell>", line 4, in <module>\n'
        "    raise RuntimeError(\"No module named 'gone'?\"[:4])\n"
        "RuntimeError: No m"
    )
    assert "suggest_install" not in cell.serialize()

    cell.source = "x = 1\n"
    assert "suggest_install" not in cell.serialize()


def test_an_open_for_reading_changes_nothing_until_a_writer_opens(tmp_path, monkeypatch):
    """A sync runs packages' build scripts, and a parse moves an older layout to the
    current one: neither is a reader's to start."""
    nb_dir = create_notebook(tmp_path, "read", initialize_environment=False)
    toml = nb_dir / "notebook.toml"
    toml.write_text(toml.read_text() + '\n[cache]\nold = "1"\n')
    before = {p: p.read_bytes() for p in nb_dir.rglob("*") if p.is_file() and p.suffix != ".db"}
    started: list[str] = []
    monkeypatch.setattr(SessionManager, "_start_prunes", lambda self, _: started.append("prune"))
    monkeypatch.setattr(NotebookSession, "ensure_venv_synced", lambda self: started.append("sync"))
    manager = SessionManager()

    reading = manager.open_notebook(
        nb_dir, for_reading=True, reuse_existing=True, defer_initial_venv_sync=True
    )
    again = manager.open_notebook(nb_dir, for_reading=True, reuse_existing=True)

    assert again is reading
    assert (started, reading.warm_pool) == ([], None)
    assert {p: p.read_bytes() for p in before} == before

    writing = manager.open_notebook(nb_dir, reuse_existing=True, defer_initial_venv_sync=True)
    assert writing is reading
    assert writing.environment_sync_state == "pending"  # which the open route then syncs
    assert not writing.opened_for_reading
    assert "[cache]" not in toml.read_text()


def test_serialize_cell_does_not_flag_pure_data_cell_as_module(tmp_path: Path):
    """A literal-constant cell is pure but not a module cell; its int goes the data path."""
    nb_dir = create_notebook(tmp_path, "pure_data", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "c1")
    write_cell(nb_dir, "c1", "THRESHOLD = 42\n")

    session = SessionManager().open_notebook(nb_dir)
    cell = next(c for c in session.notebook_state.cells if c.id == "c1")
    payload = session.serialize_cell(cell)
    assert payload["is_module_cell"] is False


def test_variant_group_resolution_from_source_annotations(tmp_path: Path):
    """Cells with ``# @variant`` form groups; only the active one is in the DAG."""
    nb_dir = create_notebook(tmp_path, "variants", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "load")
    write_cell(nb_dir, "load", "X = 1\n")
    add_cell_to_notebook(nb_dir, "model_a", after_cell_id="load")
    write_cell(nb_dir, "model_a", "# @variant model gpt4\npreds = X * 2\n")
    add_cell_to_notebook(nb_dir, "model_b", after_cell_id="model_a")
    write_cell(nb_dir, "model_b", "# @variant model claude\npreds = X * 3\n")
    add_cell_to_notebook(nb_dir, "post", after_cell_id="model_b")
    write_cell(nb_dir, "post", "score = preds + 1\n")

    session = SessionManager().open_notebook(nb_dir)

    # Group is resolved; first variant in source order is active by default.
    assert len(session.notebook_state.variant_groups) == 1
    group = session.notebook_state.variant_groups[0]
    assert group.group == "model"
    assert group.active_name == "gpt4"
    assert group.active_cell_id == "model_a"

    cells_by_id = {c.id: c for c in session.notebook_state.cells}
    assert cells_by_id["model_a"].variant_active is True
    assert cells_by_id["model_b"].variant_active is False
    assert cells_by_id["post"].upstream_ids == ["model_a"]


def test_remove_active_variant_promotes_sibling(tmp_path: Path):
    """The next survivor in source order becomes active."""
    nb_dir = create_notebook(tmp_path, "variants_del_active", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "a")
    write_cell(nb_dir, "a", "# @variant g a\npreds = 1\n")
    add_cell_to_notebook(nb_dir, "b", after_cell_id="a")
    write_cell(nb_dir, "b", "# @variant g b\npreds = 2\n")
    add_cell_to_notebook(nb_dir, "c", after_cell_id="b")
    write_cell(nb_dir, "c", "# @variant g c\npreds = 3\n")

    session = SessionManager().open_notebook(nb_dir)
    # a is active by default (first in source order).
    session.remove_cell("a")

    ids = [c.id for c in session.notebook_state.cells]
    assert "a" not in ids
    # b promotes to active.
    group = session.notebook_state.variant_groups[0]
    assert group.active_name == "b"
    assert group.active_cell_id == "b"


def test_remove_inactive_variant_keeps_active(tmp_path: Path):
    nb_dir = create_notebook(tmp_path, "variants_del_inactive", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "a")
    write_cell(nb_dir, "a", "# @variant g a\npreds = 1\n")
    add_cell_to_notebook(nb_dir, "b", after_cell_id="a")
    write_cell(nb_dir, "b", "# @variant g b\npreds = 2\n")

    session = SessionManager().open_notebook(nb_dir)
    session.set_variant_active("g", "a")  # explicit, just to be sure
    session.remove_cell("b")  # b is inactive

    ids = [c.id for c in session.notebook_state.cells]
    assert "b" not in ids
    group = session.notebook_state.variant_groups[0]
    assert group.active_name == "a"


def test_remove_last_variant_dissolves_group(tmp_path: Path):
    """Deleting the last variant removes the cell and the variant_group entry."""
    import tomllib

    nb_dir = create_notebook(tmp_path, "variants_del_last", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "a")
    write_cell(nb_dir, "a", "# @variant g a\npreds = 1\n")

    session = SessionManager().open_notebook(nb_dir)
    assert len(session.notebook_state.variant_groups) == 1

    session.remove_cell("a")

    assert session.notebook_state.variant_groups == []
    with open(nb_dir / "notebook.toml", "rb") as f:
        data = tomllib.load(f)
    assert "variant_group" not in data


def test_add_variant_clones_active_and_switches(tmp_path: Path):
    """The new sibling gets the cloned body and an auto-generated name, and becomes active."""
    nb_dir = create_notebook(tmp_path, "variants_add", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "load")
    write_cell(nb_dir, "load", "X = 1\n")
    add_cell_to_notebook(nb_dir, "model_a", after_cell_id="load")
    write_cell(nb_dir, "model_a", "# @variant model gpt4\npreds = X * 2\n")
    add_cell_to_notebook(nb_dir, "post", after_cell_id="model_a")
    write_cell(nb_dir, "post", "score = preds + 1\n")

    session = SessionManager().open_notebook(nb_dir)
    new_name, new_cell_id = session.add_variant("model")

    # Auto-generated name follows <active>_copy convention
    assert new_name == "gpt4_copy"
    assert new_cell_id != "model_a"

    group = session.notebook_state.variant_groups[0]
    assert group.active_name == "gpt4_copy"
    assert group.active_cell_id == new_cell_id

    # New variant inherits the active variant's body, with the
    # @variant line rewritten to the new name
    new_cell = next(c for c in session.notebook_state.cells if c.id == new_cell_id)
    assert "# @variant model gpt4_copy" in new_cell.source
    assert "# @variant model gpt4" not in new_cell.source.replace("gpt4_copy", "")
    assert "preds = X * 2" in new_cell.source

    # Group has two members; downstream now points at the new variant
    assert len(group.members) == 2
    cells_by_id = {c.id: c for c in session.notebook_state.cells}
    assert cells_by_id["post"].upstream_ids == [new_cell_id]
    assert cells_by_id["model_a"].variant_active is False
    assert cells_by_id[new_cell_id].variant_active is True


def test_add_variant_collision_uses_numeric_suffix(tmp_path: Path):
    """If <active>_copy already exists as a sibling, the name falls through to _copy2."""
    nb_dir = create_notebook(tmp_path, "variants_collision", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "a")
    write_cell(nb_dir, "a", "# @variant model gpt4\npreds = 1\n")
    add_cell_to_notebook(nb_dir, "b", after_cell_id="a")
    write_cell(nb_dir, "b", "# @variant model gpt4_copy\npreds = 2\n")

    session = SessionManager().open_notebook(nb_dir)
    # Active is the first in source order: gpt4.
    new_name, _ = session.add_variant("model")
    assert new_name == "gpt4_copy2"


def test_set_variant_active_redirects_downstream(tmp_path: Path):
    """Switching variant changes the producer for the downstream cell."""
    nb_dir = create_notebook(tmp_path, "variants_switch", initialize_environment=False)
    add_cell_to_notebook(nb_dir, "load")
    write_cell(nb_dir, "load", "X = 1\n")
    add_cell_to_notebook(nb_dir, "model_a", after_cell_id="load")
    write_cell(nb_dir, "model_a", "# @variant model gpt4\npreds = X * 2\n")
    add_cell_to_notebook(nb_dir, "model_b", after_cell_id="model_a")
    write_cell(nb_dir, "model_b", "# @variant model claude\npreds = X * 3\n")
    add_cell_to_notebook(nb_dir, "post", after_cell_id="model_b")
    write_cell(nb_dir, "post", "score = preds + 1\n")

    session = SessionManager().open_notebook(nb_dir)
    cells_by_id = {c.id: c for c in session.notebook_state.cells}
    assert cells_by_id["post"].upstream_ids == ["model_a"]

    session.set_variant_active("model", "claude")

    cells_by_id = {c.id: c for c in session.notebook_state.cells}
    assert cells_by_id["model_a"].variant_active is False
    assert cells_by_id["model_b"].variant_active is True
    assert cells_by_id["post"].upstream_ids == ["model_b"]
    assert session.notebook_state.variant_groups[0].active_name == "claude"
