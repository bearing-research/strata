"""Tests for the R cell executor (``_execute_r_cell`` + ``_RExecutor``).

Unit tests fake ``shutil.which`` / ``_run_r_harness`` and run without R;
integration tests run the real ``harness.R`` and skip when Rscript is missing.
"""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.languages import get_language_executor
from strata.notebook.languages.r.executor import _RExecutor
from strata.notebook.models import CellLanguage
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession


def _make_r_notebook(tmp_path: Path, *, cells: list[tuple[str, str | None, str]]):
    """Build an R notebook from (cell_id, after_id, source); return ``(notebook_dir, session)``."""
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(tmp_path, "R Executor Test", initialize_environment=False)
    for cell_id, after_id, source in cells:
        add_cell_to_notebook(notebook_dir, cell_id, after_id, language="r")
        write_cell(notebook_dir, cell_id, source)

    notebook_state = parse_notebook(notebook_dir)
    for cell in notebook_state.cells:
        cell.language = CellLanguage.R
    session = NotebookSession(notebook_state, notebook_dir)
    return notebook_dir, session


# Registry + dispatch


class TestRegistryWiring:
    def test_r_executor_is_registered(self):
        adapter = get_language_executor(CellLanguage.R)
        assert isinstance(adapter, _RExecutor)

    def test_behaviour_flags(self):
        adapter = get_language_executor(CellLanguage.R)
        assert adapter.skips_execution_provenance is False
        assert adapter.has_alternate_cache_scheme is False

    def test_is_batchable_returns_false(self):
        """R cells run single-shot; they are never batched."""
        adapter = get_language_executor(CellLanguage.R)
        sentinel = object()
        assert adapter.is_batchable(sentinel, sentinel) is False


class TestExecutorPaths:
    def test_executor_has_r_harness_path(self, tmp_path):
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, "x <- 1")])
        executor = CellExecutor(session)
        assert executor.r_harness_path.name == "harness.R"
        assert executor.r_harness_path.exists()

    def test_dispatch_routes_through_r_executor(self, monkeypatch, tmp_path):
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, "x <- 1")])
        executor = CellExecutor(session)

        calls: list[str] = []

        async def fake_execute_r(self, cell_id, source, *args, **kwargs):
            calls.append(cell_id)
            from strata.notebook.executor import CellExecutionResult

            return CellExecutionResult(cell_id=cell_id, success=True, duration_ms=0.0)

        monkeypatch.setattr(CellExecutor, "_execute_r_cell", fake_execute_r)
        import asyncio

        result = asyncio.run(
            executor._materialize_cell(
                "c1",
                "x <- 1",
                timeout_seconds=30.0,
                start_time=0.0,
                materialize_upstreams=False,
                use_cache=False,
            )
        )
        assert calls == ["c1"]
        assert result.success is True


class TestATableOnAnRCell:
    async def test_is_refused_rather_than_run_without_its_names(self, monkeypatch, tmp_path):
        source = f"# @table events file://{tmp_path / 'warehouse'}#db.events\nx <- events\n"
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, source)])

        async def must_not_run(self, manifest_path, timeout_seconds):
            raise AssertionError("harness.R binds no table names")

        monkeypatch.setattr(CellExecutor, "_run_r_harness", must_not_run)

        result = await CellExecutor(session).execute_cell("c1", source)

        assert not result.success
        assert result.error == (
            "@table is not supported on R cells; read the table in a Python cell upstream"
        )


# ``_run_r_harness`` failure shapes


class TestRunRHarnessMissingRscript:
    """Rscript not on PATH gives a friendly error envelope with no subprocess attempt."""

    @pytest.mark.asyncio
    async def test_returns_failure_envelope_when_rscript_missing(self, monkeypatch, tmp_path):
        monkeypatch.setattr(shutil, "which", lambda name: None)
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, "x <- 1")])
        executor = CellExecutor(session)

        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text("{}")

        result = await executor._run_r_harness(manifest_path, timeout_seconds=30.0)

        assert result["success"] is False
        assert "Rscript" in result["error"]
        assert result["variables"] == {}


# Integration: real Rscript


@pytest.mark.r
class TestExecuteSimpleRCell:
    @pytest.mark.asyncio
    async def test_simple_assignment_emits_json_artifact(self, tmp_path):
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, "x <- 1 + 2")])
        executor = CellExecutor(session)

        result = await executor.execute_cell("c1", "x <- 1 + 2")

        assert result.success is True, result.error
        assert "x" in result.outputs
        assert result.outputs["x"]["content_type"] == "json/object"

    @pytest.mark.asyncio
    async def test_dataframe_emits_arrow_artifact(self, tmp_path):
        source = "df <- data.frame(id = 1:3, value = c(10.5, 20.5, 30.5))"
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, source)])
        executor = CellExecutor(session)

        result = await executor.execute_cell("c1", source)

        assert result.success is True, result.error
        assert "df" in result.outputs
        assert result.outputs["df"]["content_type"] == "arrow/ipc"
        assert result.outputs["df"]["rows"] == 3
        assert result.outputs["df"]["columns"] == ["id", "value"]

    @pytest.mark.asyncio
    async def test_stdout_is_captured(self, tmp_path):
        source = 'cat("hello from R\\n")\nresult <- 1'
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, source)])
        executor = CellExecutor(session)

        result = await executor.execute_cell("c1", source)

        assert result.success is True, result.error
        assert "hello from R" in result.stdout

    @pytest.mark.asyncio
    async def test_an_output_is_renamed_in_from_beside_the_store(self, tmp_path, monkeypatch):
        """As a Python run's (#1717): no harness user, so its run directory is the server's,
        on the blobs' filesystem, and its files are taken by rename."""
        from vestigo.blob_store import LocalBlobStore

        from strata.notebook import executor as executor_module

        _, session = _make_r_notebook(
            tmp_path, cells=[("c1", None, "x <- 1:10"), ("c2", "c1", "y <- length(x)")]
        )
        monkeypatch.setattr(
            executor_module, "copied_run_file", lambda *_args: pytest.fail("copied")
        )
        adopted: list[Path] = []
        real_adopt = LocalBlobStore.adopt_blob_file

        def spy(self, artifact_id, version, source_path, *, durable=True):
            adopted.append(Path(source_path))
            return real_adopt(self, artifact_id, version, source_path, durable=durable)

        monkeypatch.setattr(LocalBlobStore, "adopt_blob_file", spy)

        result = await CellExecutor(session).execute_cell("c1", "x <- 1:10")

        assert result.success is True, result.error
        runs = session.get_artifact_manager().artifact_dir / "runs"
        assert [path.parent.parent for path in adopted] == [runs]

    @pytest.mark.asyncio
    async def test_runtime_error_surfaces_as_failure(self, tmp_path):
        source = 'stop("kaboom")'
        _, session = _make_r_notebook(tmp_path, cells=[("c1", None, source)])
        executor = CellExecutor(session)

        result = await executor.execute_cell("c1", source)

        assert result.success is False
        assert "kaboom" in (result.error or "")


@pytest.mark.r
class TestHarnessVariableSelection:
    """The harness emits rebinds and mutations, not just brand-new names.

    A plain ``setdiff(post_names, pre_names)`` drops ``df <- transform(df, ...)``
    and leaves downstream cells reading the stale artifact. Mirrors ``harness.py``.
    """

    def _drive_harness(self, manifest_path: Path) -> dict:
        import json
        import subprocess

        harness = Path("src/strata/notebook/languages/r/harness.R").resolve()
        subprocess.run(["Rscript", str(harness), str(manifest_path)], check=True)
        return json.loads((manifest_path.parent / "harness-result.json").read_text())

    def _seed_arrow_input(self, output_dir: Path, name: str) -> None:
        import pyarrow as pa

        tbl = pa.table({"a": [1, 2, 3], "b": [10, 20, 30]})
        with pa.ipc.new_stream(output_dir / f"{name}.arrow", tbl.schema) as w:
            w.write_table(tbl)

    def test_rebound_upstream_is_serialized(self, tmp_path):
        import json

        self._seed_arrow_input(tmp_path, "df")
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(
            json.dumps(
                {
                    "source": "df <- transform(df, c = a * 100)",
                    "inputs": {
                        "df": {
                            "content_type": "arrow/ipc",
                            "file": "df.arrow",
                            "uri": "t://0",
                        }
                    },
                    "output_dir": str(tmp_path),
                    "mounts": {},
                    "env": {},
                    "mutation_defines": [],
                }
            )
        )

        result = self._drive_harness(manifest_path)

        assert result["success"] is True
        assert "df" in result["variables"], (
            "Rebound upstream variable was dropped — setdiff(post, pre) "
            "regression. The three-way emit rule should have caught the "
            "value change via identical()."
        )
        assert result["variables"]["df"]["content_type"] == "arrow/ipc"
        assert result["variables"]["df"]["columns"] == ["a", "b", "c"]

    def test_rds_fallback_emits_for_r_only_values(self, tmp_path):
        """Non-Arrow, non-JSON values are emitted as ``.rds`` with the R-only tag."""
        import json

        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(
            json.dumps(
                {
                    "source": ("model <- lm(b ~ a, data = data.frame(a = 1:3, b = c(2, 4, 6)))"),
                    "inputs": {},
                    "output_dir": str(tmp_path),
                    "mounts": {},
                    "env": {},
                    "mutation_defines": [],
                }
            )
        )

        result = self._drive_harness(manifest_path)

        assert result["success"] is True
        assert "model" in result["variables"]
        payload = result["variables"]["model"]
        assert payload["content_type"] == "application/x-r-rds"
        assert payload["file"] == "model.rds"
        assert payload.get("r_only") is True

    def test_mutation_defines_force_serialization(self, tmp_path):
        """A name in ``mutation_defines`` is emitted even when ``identical(pre, post)`` holds."""
        import json

        self._seed_arrow_input(tmp_path, "df")
        manifest_path = tmp_path / "manifest.json"
        manifest_path.write_text(
            json.dumps(
                {
                    # No-op assignment: rebinding the same value to itself.
                    # ``identical(pre, post)`` is True, so without
                    # mutation_defines the binding would be dropped.
                    "source": "df <- df",
                    "inputs": {
                        "df": {
                            "content_type": "arrow/ipc",
                            "file": "df.arrow",
                            "uri": "t://0",
                        }
                    },
                    "output_dir": str(tmp_path),
                    "mounts": {},
                    "env": {},
                    "mutation_defines": ["df"],
                }
            )
        )

        result = self._drive_harness(manifest_path)

        assert result["success"] is True
        assert "df" in result["variables"]


class TestStoreOutputsRdsExtension:
    """``_store_outputs`` recognizes ``.rds`` so R-only artifacts persist.

    Otherwise an R cell producing ``.rds`` logs "no output file" and reports
    ``stored_ok = False``.
    """

    def test_rds_file_is_persisted_with_r_rds_content_type(self, tmp_path):
        import json as _json

        from strata.notebook.dag import NotebookDag

        _, session = _make_r_notebook(
            tmp_path,
            cells=[("c1", None, "model <- 1")],
        )
        # _store_outputs only iterates ``consumed_variables[cell_id]``;
        # stub the DAG to declare ``model`` as a downstream consumer.
        session.dag = NotebookDag(consumed_variables={"c1": {"model"}})

        executor = CellExecutor(session)

        output_dir = tmp_path / "outputs"
        output_dir.mkdir()
        (output_dir / "model.rds").write_bytes(b"\x1f\x8b\x08\x00fakerds")

        stored = asyncio.run(
            executor._store_outputs(
                "c1",
                output_dir,
                provenance_hash="prov" + "0" * 60,
                input_hashes=[],
            )
        )

        assert stored is True, (
            "_store_outputs missed model.rds — the .rds extension must be "
            "in the search list (review feedback on #57)."
        )

        cell = session.notebook_state.get_cell("c1")
        assert "model" in cell.artifact_uris

        artifact_mgr = session.get_artifact_manager()
        canonical_id = f"nb_{session.notebook_state.id}_cell_c1_var_model"
        artifact = artifact_mgr.artifact_store.get_latest_version(canonical_id)
        assert artifact is not None
        spec = _json.loads(artifact.transform_spec)
        assert spec["params"]["content_type"] == "application/x-r-rds"
