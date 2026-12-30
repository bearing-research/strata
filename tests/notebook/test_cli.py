"""Tests for the ``strata run`` headless notebook runner."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from strata.notebook.cli import _sync_environment, run_main
from strata.notebook.executor import CellExecutionResult
from tests.conftest import prepared_venv


def _build_notebook(
    tmp_path: Path,
    *,
    cells: list[tuple[str, str, str | None]],
    language: str = "python",
) -> Path:
    """Create a notebook from ``(cell_id, source, after_id)`` tuples, added in order.

    ``language`` applies to every cell. ``.venv/`` exists only if a test adds it with
    ``_mk_fake_venv``.
    """
    import shutil

    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    notebook_dir = create_notebook(
        tmp_path,
        "CliTest",
        initialize_environment=False,
    )
    # Wipe any .venv a prior test or the creator left behind, so tests that rely
    # on its absence are deterministic.
    stale_venv = notebook_dir / ".venv"
    if stale_venv.exists():
        shutil.rmtree(stale_venv)
    for cell_id, source, after_id in cells:
        add_cell_to_notebook(notebook_dir, cell_id, after_id, language=language)
        write_cell(notebook_dir, cell_id, source)
    return notebook_dir


_mk_fake_venv = prepared_venv


def _make_result(
    cell_id: str,
    *,
    success: bool = True,
    cache_hit: bool = False,
    duration_ms: float = 10.0,
    error: str | None = None,
) -> CellExecutionResult:
    return CellExecutionResult(
        cell_id=cell_id,
        success=success,
        duration_ms=duration_ms,
        cache_hit=cache_hit,
        error=error,
    )


class TestArgumentHandling:
    def test_missing_path_exits_2(self, tmp_path):
        bogus = tmp_path / "does-not-exist"
        assert run_main([str(bogus)]) == 2

    def test_not_a_notebook_exits_2(self, tmp_path):
        plain_dir = tmp_path / "plain"
        plain_dir.mkdir()
        assert run_main([str(plain_dir)]) == 2

    def test_no_sync_without_venv_exits_2(self, tmp_path):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        # Intentionally do NOT create .venv.
        assert run_main([str(notebook_dir), "--no-sync"]) == 2

    def test_no_sync_with_a_venv_that_has_no_interpreter_exits_2(self, tmp_path, capsys):
        """A .venv whose bin/python points nowhere must fail the check, not run the cells with
        whatever python is on PATH.
        """
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        (notebook_dir / ".venv" / "bin").mkdir(parents=True)
        (notebook_dir / ".venv" / "bin" / "python").symlink_to(tmp_path / "gone")

        with patch("strata.notebook.executor.CellExecutor.execute_cell") as execute:
            assert run_main([str(notebook_dir), "--no-sync"]) == 2

        execute.assert_not_called()
        assert "no usable .venv" in capsys.readouterr().err


class TestExecutionFlow:
    """Tests that mock the executor so we don't pay for a real uv sync."""

    @pytest.fixture(autouse=True)
    def _one_cell_at_a_time(self, monkeypatch):
        # They fake single-cell runs; a batch would run the cells for real.
        monkeypatch.setattr("strata.notebook.run_all.batching_allowed", lambda: False)

    @pytest.fixture
    def notebook_with_chain(self, tmp_path):
        # c1 defines x, c2 uses x and defines y
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = 1", None),
                ("c2", "y = x + 1", "c1"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        return notebook_dir

    def test_all_cells_succeed_returns_0(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(cell_id, success=True, duration_ms=50)

        with patch(
            "strata.notebook.executor.CellExecutor.execute_cell",
            new=fake_execute_cell,
        ):
            exit_code = run_main([str(notebook_with_chain), "--no-sync"])

        assert exit_code == 0
        captured = capsys.readouterr()
        assert "c1" in captured.out
        assert "c2" in captured.out
        assert "2 ran" in captured.out or "ran" in captured.out

    def test_a_no_sync_run_has_warm_processes(self, notebook_with_chain):
        pools = []

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            # The executor's own pool, or the session's it falls back on.
            pools.append(self.pool or self.session.warm_pool)
            return _make_result(cell_id)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            assert run_main([str(notebook_with_chain), "--no-sync"]) == 0

        assert len(pools) == 2
        assert all(pool is not None for pool in pools)

    @pytest.mark.parametrize(
        ("keep", "cap", "versions"),
        [(1, "0", [3, 4]), (0, "0", [1, 2, 3, 4]), (10, "1", [4]), (0, "1", [4])],
    )
    def test_a_run_prunes_earlier_values_as_a_server_open_does(
        self, tmp_path, monkeypatch, keep, cap, versions
    ):
        """No server opens a notebook only run this way, so the run prunes (#1712), to
        the store cap too."""
        from vestigo.store import ArtifactStore

        monkeypatch.setenv("STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS", str(keep))
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MAX_BYTES", cap)
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS", "0")
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 0", None)])
        _mk_fake_venv(notebook_dir)
        for value in range(4):
            (notebook_dir / "cells" / "c1.py").write_text(f"x = {value}\n")
            assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0

        store = ArtifactStore(notebook_dir / ".strata" / "artifacts")
        kept = [
            a.version
            for a in store.list_artifacts(limit=100)
            if a.id.endswith("_cell_c1_var_x") and a.state == "ready"
        ]
        assert sorted(kept) == versions

    def test_a_store_its_current_values_fill_says_so(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MAX_BYTES", "1")
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS", "0")
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 0", None)])
        _mk_fake_venv(notebook_dir)

        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0

        assert "the results it must keep (current, named, pinned or published) fill it alone" in (
            capsys.readouterr().err
        )

    def test_a_store_over_its_cap_with_recent_values_blames_them(
        self, tmp_path, monkeypatch, capsys
    ):
        """Earlier values the idle floor keeps hold it over, not the current ones (#1831)."""
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS", "3600")
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 'a' * 100_000", None)])
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0
        (notebook_dir / "cells" / "c1.py").write_text("x = 0\n")
        monkeypatch.setenv("STRATA_ARTIFACT_GC_MAX_BYTES", "50000")
        capsys.readouterr()

        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0

        err = capsys.readouterr().err
        assert "store stays over its 50000-byte cap" in err
        assert "100002 bytes of earlier results were used in the last 3600 s" in err
        assert "fill it alone" not in err

    def test_a_forced_rerun_stores_equal_bytes_once(self, tmp_path):
        """A rerun that writes the same value reads the bytes the last run stored (#1831)."""
        from vestigo.store import ArtifactStore

        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 'a' * 100_000", None)])
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0
        assert run_main([str(notebook_dir), "--no-sync", "--quiet", "--force"]) == 0

        artifacts = notebook_dir / ".strata" / "artifacts"
        versions = [
            a for a in ArtifactStore(artifacts).list_artifacts(limit=100) if a.id.endswith("_var_x")
        ]
        assert sorted(a.version for a in versions) == [1, 2]
        assert len(list(artifacts.rglob("*_var_x@v=*"))) == 1

    def test_a_forced_rerun_writes_an_unchanged_value_nowhere(self, tmp_path):
        """Staging finds the run's file equal to the stored bytes and keeps those, removing
        the file, so a forced rerun needs no room for a second copy (#1876)."""
        from vestigo.store import ArtifactStore

        from strata.notebook import artifact_integration

        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 'a' * 100_000", None)])
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0

        adopted: list[str] = []
        adopt = artifact_integration._adopt

        def spy(store, artifact_id, version, run_file):
            adopted.append(artifact_id)
            return adopt(store, artifact_id, version, run_file)

        with patch.object(artifact_integration, "_adopt", spy):
            assert run_main([str(notebook_dir), "--no-sync", "--quiet", "--force"]) == 0

        assert not [a for a in adopted if a.endswith("_var_x")]
        artifacts = notebook_dir / ".strata" / "artifacts"
        store = ArtifactStore(artifacts)
        x = [a for a in store.list_artifacts(limit=100) if a.id.endswith("_var_x")]
        assert sorted(a.version for a in x) == [1, 2]
        assert len(list(artifacts.rglob("*_var_x@v=*"))) == 1
        assert store.read_blob(x[0].id, 2) == store.read_blob(x[0].id, 1)

    def test_a_forced_rerun_replaces_stored_bytes_that_went_bad(self, tmp_path):
        """Bytes no longer what their version recorded are not kept again (``copy_blob``):
        the run's equal file is, so the rerun meant to repair them does."""
        from vestigo.store import ArtifactStore

        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 'a' * 100_000", None)])
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0
        artifacts = notebook_dir / ".strata" / "artifacts"
        (blob,) = artifacts.rglob("*_var_x@v=1*")
        good = blob.read_bytes()
        blob.chmod(0o600)
        blob.write_bytes(good.replace(b"a", b"b"))

        assert run_main([str(notebook_dir), "--no-sync", "--quiet", "--force"]) == 0

        store = ArtifactStore(artifacts)
        x = max(
            (a for a in store.list_artifacts(limit=100) if a.id.endswith("_var_x")),
            key=lambda a: a.version,
        )
        assert store.read_blob(x.id, x.version) == good

    @pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
    def test_a_miss_whose_value_is_unchanged_keeps_it_once(self, tmp_path, monkeypatch, batched):
        """Staging matches the file against the bytes the cell holds, whatever made the run
        (#1876): an edit that computes the same value stores no second copy either."""
        from strata.notebook import artifact_integration

        monkeypatch.setattr("strata.notebook.run_all.batching_allowed", lambda: batched)
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "x = 'a' * 100_000", None), ("c2", "y = len(x)", "c1")]
        )
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0
        (notebook_dir / "cells" / "c1.py").write_text("x = 'a' * 50_000 * 2\n")

        adopted: list[str] = []
        adopt = artifact_integration._adopt

        def spy(store, artifact_id, version, run_file):
            adopted.append(artifact_id)
            return adopt(store, artifact_id, version, run_file)

        with patch.object(artifact_integration, "_adopt", spy):
            assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0

        assert not [a for a in adopted if a.endswith("_var_x")]
        assert len(list((notebook_dir / ".strata" / "artifacts").rglob("*_var_x@v=*"))) == 1

    def test_an_unchanged_value_a_later_cell_changes_is_put_back(self, tmp_path, monkeypatch):
        """The batch undoes a later cell's change to an input from the stored bytes, which
        go back where staging removed the run's equal file (#1876), and goes on."""
        from vestigo.store import ArtifactStore

        from strata.notebook import artifact_integration
        from strata.notebook.cell_paths import batch

        # One harness for the three cells, whatever this process's server decided.
        monkeypatch.setattr("strata.notebook.run_all.batching_allowed", lambda: True)

        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = list(range(50_000))", None),
                ("c2", "x.append(1)\ny = len(x)", "c1"),
                ("c3", "z = len(x)", "c2"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        assert run_main([str(notebook_dir), "--no-sync", "--quiet"]) == 0
        adopted: list[str] = []
        adopt = artifact_integration._adopt

        def spy(store, artifact_id, version, run_file):
            adopted.append(artifact_id)
            return adopt(store, artifact_id, version, run_file)

        with (
            patch.object(batch.logger, "warning") as warning,
            patch.object(artifact_integration, "_adopt", spy),
        ):
            assert run_main([str(notebook_dir), "--no-sync", "--quiet", "--force"]) == 0

        # Not one harness for all three, which ran c3 alone once it died.
        assert not [c for c in warning.call_args_list if "harness ended" in c.args[0]]
        assert not [a for a in adopted if a.endswith("_var_x")]
        store = ArtifactStore(notebook_dir / ".strata" / "artifacts")
        x, z = (
            max(
                (a for a in store.list_artifacts(limit=100) if a.id.endswith(f"_var_{name}")),
                key=lambda a: a.version,
            )
            for name in "xz"
        )
        assert (x.version, z.version) == (2, 2)
        assert json.loads(store.read_blob(z.id, z.version)) == 50_000
        assert len(list((notebook_dir / ".strata" / "artifacts").rglob("*_var_x@v=*"))) == 1

    def test_a_failed_sweep_is_a_note_not_a_failed_run(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(cell_id)

        def broken_prune(self, *args, **kwargs):
            raise OSError("database is locked")

        with (
            patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell),
            patch(
                "strata.notebook.artifact_integration.NotebookArtifactManager.prune",
                new=broken_prune,
            ),
        ):
            assert run_main([str(notebook_with_chain), "--no-sync"]) == 0

        assert "not pruned: database is locked" in capsys.readouterr().err

    def test_a_cell_is_labelled_by_its_name(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "# @name stations\nimport math\n", None)]
        )
        _mk_fake_venv(notebook_dir)

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(cell_id)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            assert run_main([str(notebook_dir), "--no-sync"]) == 0

        out = capsys.readouterr().out
        assert "stations" in out
        assert "import math" not in out

    @staticmethod
    def _fan_out(*progress: dict):
        """An ``execute_cell`` reporting *progress* the way a fan-out does."""

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            if cell_id == "c1" and self.on_variant_complete is not None:
                for item in progress:
                    await self.on_variant_complete({"cell_id": cell_id, "total": 2, **item})
            return _make_result(cell_id)

        return fake_execute_cell

    def test_a_long_fan_out_says_where_it_is(self, notebook_with_chain, capsys, monkeypatch):
        monkeypatch.setattr("strata.notebook.cli._PROGRESS_INTERVAL_SECONDS", 0.0)
        fake = self._fan_out(
            {"index": 0, "variant": "a.csv", "success": True, "error": None},
            {"index": 1, "variant": "b.csv", "success": True, "error": None},
        )

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake):
            assert run_main([str(notebook_with_chain), "--no-sync"]) == 0

        out = capsys.readouterr().out
        assert "1/2 a.csv" in out
        assert "2/2 b.csv" in out

    def test_progress_waits_for_its_interval_but_a_failure_does_not(
        self, notebook_with_chain, capsys, monkeypatch
    ):
        monkeypatch.setattr("strata.notebook.cli._PROGRESS_INTERVAL_SECONDS", 3600.0)
        fake = self._fan_out(
            {"index": 0, "variant": "a.csv", "success": True, "error": None},
            {
                "index": 1,
                "variant": "b.csv",
                "success": False,
                "error": "KeyError: 'MAX'\nhint on a second line",
            },
        )

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake):
            run_main([str(notebook_with_chain), "--no-sync"])

        out = capsys.readouterr().out
        assert "a.csv" not in out
        assert "b.csv: KeyError: 'MAX'" in out
        assert "hint on a second line" not in out

    @pytest.mark.parametrize("flag", [["--format", "json"], ["--quiet"]])
    def test_progress_stays_out_of_json_and_quiet(
        self, notebook_with_chain, capsys, monkeypatch, flag
    ):
        monkeypatch.setattr("strata.notebook.cli._PROGRESS_INTERVAL_SECONDS", 0.0)
        fake = self._fan_out({"index": 0, "variant": "a.csv", "success": True, "error": None})

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake):
            assert run_main([str(notebook_with_chain), "--no-sync", *flag]) == 0

        assert "a.csv" not in capsys.readouterr().out

    def test_json_output_shape(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(cell_id, success=True, cache_hit=(cell_id == "c2"))

        with patch(
            "strata.notebook.executor.CellExecutor.execute_cell",
            new=fake_execute_cell,
        ):
            exit_code = run_main([str(notebook_with_chain), "--no-sync", "--format", "json"])

        assert exit_code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["success"] is True
        assert payload["notebook"] == str(notebook_with_chain)
        assert {c["id"] for c in payload["cells"]} == {"c1", "c2"}
        # label must NOT leak into json output
        assert all("label" not in c for c in payload["cells"])
        c2 = next(c for c in payload["cells"] if c["id"] == "c2")
        assert c2["cache_hit"] is True
        assert c2["status"] == "ok"

    def test_timeout_flag_threads_to_executor(self, notebook_with_chain):
        seen: dict[str, float] = {}

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=300.0):
            seen[cell_id] = timeout_seconds
            return _make_result(cell_id, success=True)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            run_main([str(notebook_with_chain), "--no-sync", "--timeout", "999"])

        assert seen == {"c1": 999.0, "c2": 999.0}  # --timeout reaches every cell

    def test_a_run_tells_a_dispatcher_no_one_is_waiting(self, notebook_with_chain):
        origins: set[str] = set()

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=300.0):
            origins.add(self.origin)
            return _make_result(cell_id, success=True)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            run_main([str(notebook_with_chain), "--no-sync"])

        assert origins == {"run"}

    def test_mutation_warnings_surface_in_run(self, notebook_with_chain, capsys):
        from strata.notebook.executor import CellExecutionResult

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=300.0):
            warns = (
                [
                    {
                        "var_name": "df",
                        "message": "'df' was mutated in place (no reassignment)",
                        "suggestion": "(e.g. x = x.copy())",
                    }
                ]
                if cell_id == "c2"
                else []
            )
            result = CellExecutionResult(
                cell_id=cell_id, success=True, duration_ms=5, mutation_warnings=warns
            )
            # As a real run does: the session turns the warnings into the cell's diagnostics.
            self.session.apply_execution_result_metadata(cell_id, result)
            return result

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            rc = run_main([str(notebook_with_chain), "--no-sync", "--format", "json"])
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        c2 = next(c for c in payload["cells"] if c["id"] == "c2")
        assert c2["run_diagnostics"][0]["code"] == "mutated_input"
        assert "'df' was mutated in place" in c2["run_diagnostics"][0]["message"]
        c1 = next(c for c in payload["cells"] if c["id"] == "c1")
        assert "run_diagnostics" not in c1  # only emitted when present

    def test_mutation_warnings_print_in_human_output(self, notebook_with_chain, capsys):
        from strata.notebook.executor import CellExecutionResult

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=300.0):
            warns = (
                [{"var_name": "df", "message": "'df' was mutated in place", "suggestion": None}]
                if cell_id == "c2"
                else []
            )
            result = CellExecutionResult(
                cell_id=cell_id, success=True, duration_ms=5, mutation_warnings=warns
            )
            # As a real run does: the session turns the warnings into the cell's diagnostics.
            self.session.apply_execution_result_metadata(cell_id, result)
            return result

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            run_main([str(notebook_with_chain), "--no-sync"])
        assert "mutated in place" in capsys.readouterr().out

    def test_mutation_warning_suggestion_is_its_own_sentence(self, notebook_with_chain, capsys):
        from strata.notebook.executor import CellExecutionResult

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=300.0):
            warns = (
                [{"var_name": "a", "message": "outputs share an object", "suggestion": "Do X."}]
                if cell_id == "c2"
                else []
            )
            result = CellExecutionResult(
                cell_id=cell_id, success=True, duration_ms=5, mutation_warnings=warns
            )
            # As a real run does: the session turns the warnings into the cell's diagnostics.
            self.session.apply_execution_result_metadata(cell_id, result)
            return result

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            run_main([str(notebook_with_chain), "--no-sync"])
        assert "outputs share an object. Do X." in capsys.readouterr().out

    def test_cell_failure_returns_1_and_skips_downstream(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            if cell_id == "c1":
                return _make_result(
                    cell_id,
                    success=False,
                    error="ValueError: boom",
                    duration_ms=15,
                )
            # c2 should never be invoked because its upstream failed.
            pytest.fail(f"execute_cell should not run for {cell_id}")

        with patch(
            "strata.notebook.executor.CellExecutor.execute_cell",
            new=fake_execute_cell,
        ):
            exit_code = run_main([str(notebook_with_chain), "--no-sync", "--format", "json"])

        assert exit_code == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["success"] is False
        c1 = next(c for c in payload["cells"] if c["id"] == "c1")
        c2 = next(c for c in payload["cells"] if c["id"] == "c2")
        assert c1["status"] == "error"
        assert c1["error"] == "ValueError: boom"
        assert c2["status"] == "skipped"
        assert c2["reason"] == "upstream failed"

    def test_force_flag_routes_to_execute_cell_force(self, notebook_with_chain, capsys):
        force_calls: list[str] = []
        honor_calls: list[str] = []

        async def fake_force(self, cell_id, source, timeout_seconds=30):
            force_calls.append(cell_id)
            return _make_result(cell_id, success=True)

        async def fake_honor(self, cell_id, source, timeout_seconds=30):
            honor_calls.append(cell_id)
            return _make_result(cell_id, success=True)

        with (
            patch(
                "strata.notebook.executor.CellExecutor.execute_cell_force",
                new=fake_force,
            ),
            patch(
                "strata.notebook.executor.CellExecutor.execute_cell",
                new=fake_honor,
            ),
        ):
            exit_code = run_main([str(notebook_with_chain), "--no-sync", "--force"])

        assert exit_code == 0
        assert set(force_calls) == {"c1", "c2"}
        assert honor_calls == []

    def test_default_routes_to_cache_honoring_execute(self, notebook_with_chain, capsys):
        honor_calls: list[str] = []

        async def fake_honor(self, cell_id, source, timeout_seconds=30):
            honor_calls.append(cell_id)
            return _make_result(cell_id, success=True)

        with patch(
            "strata.notebook.executor.CellExecutor.execute_cell",
            new=fake_honor,
        ):
            exit_code = run_main([str(notebook_with_chain), "--no-sync"])

        assert exit_code == 0
        assert set(honor_calls) == {"c1", "c2"}

    def test_a_failure_prints_its_error_and_the_skip_in_human_output(
        self, notebook_with_chain, capsys
    ):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(
                cell_id, success=False, error="ValueError: boom\n  at line 1", duration_ms=15
            )

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            exit_code = run_main([str(notebook_with_chain), "--no-sync"])

        assert exit_code == 1
        lines = capsys.readouterr().out.splitlines()
        failed = next(i for i, line in enumerate(lines) if line.lstrip().startswith("c1"))
        skipped = next(i for i, line in enumerate(lines) if line.lstrip().startswith("c2"))
        assert "✗" in lines[failed]
        # Every line of the error, right under the cell, not only the first.
        assert [line.strip() for line in lines[failed + 1 : skipped]] == [
            "ValueError: boom",
            "at line 1",
        ]
        assert "upstream failed" in lines[skipped]

    def test_a_hit_says_cached_in_human_output(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            return _make_result(cell_id, success=True, cache_hit=True)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            assert run_main([str(notebook_with_chain), "--no-sync"]) == 0

        lines = capsys.readouterr().out.splitlines()
        for cell_id in ("c1", "c2"):
            line = next(line for line in lines if line.lstrip().startswith(cell_id))
            assert "✓" in line and "cached" in line

    def test_an_executor_that_raises_fails_the_cell_not_the_run(self, notebook_with_chain, capsys):
        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            raise RuntimeError("the harness vanished")

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            exit_code = run_main([str(notebook_with_chain), "--no-sync", "--format", "json"])

        assert exit_code == 1
        cells = {c["id"]: c for c in json.loads(capsys.readouterr().out)["cells"]}
        assert cells["c1"]["status"] == "error"
        assert cells["c1"]["error"] == "RuntimeError: the harness vanished"
        assert (cells["c2"]["status"], cells["c2"]["reason"]) == ("skipped", "upstream failed")

    def test_a_notebook_whose_dag_cannot_be_built_is_refused(self, tmp_path, capsys):
        # Two cells claiming one variant name: the build fails rather than guess.
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[("c1", "# @variant g v1\na = 1", None), ("c2", "# @variant g v1\nb = 2", "c1")],
        )
        _mk_fake_venv(notebook_dir)

        async def fake_execute_cell(self, cell_id, source, timeout_seconds=30):
            pytest.fail("nothing runs in a notebook with no DAG")

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute_cell):
            exit_code = run_main([str(notebook_dir), "--no-sync"])

        assert exit_code == 2
        err = capsys.readouterr().err
        assert err.startswith("error: notebook DAG could not be built: ")
        assert "v1" in err, "the reason names the conflict"


class TestRunLogging:
    """Per-cell INFO logs went to stderr as JSON lines, burying the run's own output."""

    @pytest.fixture
    def notebook(self, tmp_path, monkeypatch):
        # As configure_logging leaves it in the CLI process.
        monkeypatch.setattr(logging.getLogger("strata"), "level", logging.INFO)
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        _mk_fake_venv(notebook_dir)
        return notebook_dir

    def _run_recording(self, notebook: Path, fmt: str) -> list[logging.LogRecord]:
        records: list[logging.LogRecord] = []
        handler = logging.Handler()
        handler.emit = records.append  # type: ignore[method-assign]
        executor_logger = logging.getLogger("strata.notebook.executor")

        async def logging_execute_cell(self, cell_id, source, timeout_seconds=30):
            executor_logger.info("execute_cell %s", cell_id)
            executor_logger.warning("a warning about %s", cell_id)
            return _make_result(cell_id, success=True)

        executor_logger.addHandler(handler)
        try:
            with patch(
                "strata.notebook.executor.CellExecutor.execute_cell", new=logging_execute_cell
            ):
                assert run_main([str(notebook), "--no-sync", "--format", fmt]) == 0
        finally:
            executor_logger.removeHandler(handler)
        return records

    @pytest.mark.parametrize("fmt", ["human", "json"])
    def test_info_logs_are_held_back_and_warnings_kept(self, notebook, monkeypatch, fmt):
        monkeypatch.delenv("STRATA_LOG_LEVEL", raising=False)
        before = logging.getLogger("strata.notebook").level

        records = self._run_recording(notebook, fmt)

        assert [r.levelno for r in records] == [logging.WARNING]
        assert logging.getLogger("strata.notebook").level == before

    def test_strata_log_level_opts_back_in(self, notebook, monkeypatch):
        monkeypatch.setenv("STRATA_LOG_LEVEL", "INFO")

        records = self._run_recording(notebook, "human")

        assert [r.levelno for r in records] == [logging.INFO, logging.WARNING]


class TestRCellsHeadless:
    """`strata run` executes R cells instead of skipping them.

    Real Rscript harness, no mock; gated on Rscript being present.
    """

    @pytest.mark.r
    def test_r_cell_runs_not_skipped(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[("c1", "answer <- 6L * 7L\n", None)],
            language="r",
        )
        _mk_fake_venv(notebook_dir)

        exit_code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        payload = json.loads(capsys.readouterr().out)
        assert exit_code == 0, payload
        c1 = next(c for c in payload["cells"] if c["id"] == "c1")
        assert c1["status"] == "ok", c1
        assert "unsupported language" not in (c1.get("reason") or "")

    @pytest.mark.r
    def test_r_cell_failure_returns_1_and_skips_downstream(self, tmp_path, capsys):
        """A genuine R error fails the cell (not a silent skip) and the
        downstream R cell is skipped as upstream-failed."""
        # c1 statically defines `answer` (so the DAG links c2 -> c1) but
        # errors at runtime before the binding is made.
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "answer <- stop('boom from R')\n", None),
                ("c2", "y <- answer + 1\n", "c1"),
            ],
            language="r",
        )
        _mk_fake_venv(notebook_dir)

        exit_code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        payload = json.loads(capsys.readouterr().out)
        assert exit_code == 1, payload
        by_id = {c["id"]: c for c in payload["cells"]}
        assert by_id["c1"]["status"] == "error"
        assert by_id["c2"]["status"] == "skipped"
        assert by_id["c2"]["reason"] == "upstream failed"


class _FakeJob:
    def __init__(self) -> None:
        self.status = "running"
        self.error: str | None = None


class _FakeSyncSession:
    """Mimics the session's env-job lifecycle for ``_sync_environment``.

    Like the real ``_run_environment_job``, it sets the returned job's terminal status and
    resets ``environment_job`` to None, so ``_sync_environment`` must read the returned job.
    """

    def __init__(self, *, final_status: str, error: str | None = None) -> None:
        self._job = _FakeJob()
        self._final_status = final_status
        self._error = error
        self.environment_job = None
        self.environment_jobs = self

    async def submit(self, *, action: str):
        assert action == "sync"
        self.environment_job = self._job  # the "currently running" slot
        return self._job

    async def wait(self) -> None:
        self._job.status = self._final_status
        self._job.error = self._error
        self.environment_job = None  # cleared on completion


class TestSyncEnvironment:
    def test_completed_sync_reports_success(self):
        ok, err = asyncio.run(_sync_environment(_FakeSyncSession(final_status="completed")))
        assert ok is True
        assert err is None

    def test_failed_sync_surfaces_error(self):
        session = _FakeSyncSession(final_status="failed", error="uv lock conflict")
        ok, err = asyncio.run(_sync_environment(session))
        assert ok is False
        assert "uv lock conflict" in (err or "")


# strata validate


def _validate(path, fmt="human"):
    import argparse

    from strata.notebook.cli import validate_main

    return validate_main(argparse.Namespace(path=str(path), format=fmt))


class TestValidate:
    def test_valid_notebook_exits_zero(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "x = 1", None), ("c2", "y = x + 1", "c1")]
        )
        assert _validate(notebook_dir) == 0
        assert "valid" in capsys.readouterr().out

    def test_json_payload_shape(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "x = 1", None), ("c2", "y = x + 1", "c1")]
        )
        assert _validate(notebook_dir, fmt="json") == 0

        payload = json.loads(capsys.readouterr().out)
        assert payload["valid"] is True
        assert payload["errors"] == []
        assert payload["summary"] == {"cells": 2, "errors": 0, "warnings": 0}
        by_id = {c["id"]: c for c in payload["cells"]}
        assert by_id["c1"]["defines"] == ["x"]
        assert "x" in by_id["c2"]["references"]
        assert by_id["c2"]["diagnostics"] == []

    def test_malformed_toml_reports_parse_failed(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        toml_path = notebook_dir / "notebook.toml"
        toml_path.write_text(toml_path.read_text() + "\nname = 'duplicate'\n")

        assert _validate(notebook_dir, fmt="json") == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["valid"] is False
        assert payload["errors"][0]["code"] == "parse_failed"
        # The message must carry the underlying TOML diagnostic so an
        # agent can act on it without opening the UI.
        assert "line" in payload["errors"][0]["message"]

    def test_error_diagnostic_fails_validation(self, tmp_path, capsys):
        """An error-severity annotation (loop without carry) → exit 1."""
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "# @loop max_iter=5\nstate = 1", None)]
        )
        assert _validate(notebook_dir, fmt="json") == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["valid"] is False
        codes = [d["code"] for c in payload["cells"] for d in c["diagnostics"]]
        assert "loop_missing_carry" in codes

    def test_warning_only_still_valid(self, tmp_path, capsys):
        """Warnings (unknown worker) surface but don't fail validation."""
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "# @worker nonexistent-worker\nx = 1", None)]
        )
        assert _validate(notebook_dir, fmt="json") == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["valid"] is True
        assert payload["summary"]["warnings"] >= 1
        codes = [d["code"] for c in payload["cells"] for d in c["diagnostics"]]
        assert "worker_unknown" in codes

    def test_human_output_lists_each_diagnostic_under_its_cell(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = 1", None),
                ("c2", "# @loop max_iter=5\nstate = 1", "c1"),
                ("c3", "# @worker nonexistent-worker\ny = 1", "c2"),
            ],
        )

        assert _validate(notebook_dir) == 1

        lines = capsys.readouterr().out.splitlines()
        # A cell with nothing to say gets no header.
        assert not any(line.strip().startswith("cell c1") for line in lines)
        loop = lines.index("  cell c2 [python]")
        assert "loop_missing_carry" in lines[loop + 1] and "error" in lines[loop + 1]
        worker = lines.index("  cell c3 [python]")
        assert "worker_unknown" in lines[worker + 1] and "warn" in lines[worker + 1]
        assert lines[-1].endswith("invalid: 1 error(s), 1 warning(s)")

    def test_human_output_counts_warnings_on_a_valid_notebook(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "# @worker nonexistent-worker\nx = 1", None)]
        )

        assert _validate(notebook_dir) == 0

        assert capsys.readouterr().out.splitlines()[-1].endswith("valid: 1 cell(s), 1 warning(s)")

    @pytest.mark.parametrize("fmt", ["human", "json"])
    def test_a_dag_that_cannot_be_built_is_invalid(self, tmp_path, capsys, fmt):
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[("c1", "# @variant g v1\na = 1", None), ("c2", "# @variant g v1\nb = 2", "c1")],
        )

        assert _validate(notebook_dir, fmt=fmt) == 1

        out = capsys.readouterr().out
        if fmt == "json":
            (error,) = json.loads(out)["errors"]
            assert error["code"] == "dag_build_failed" and "v1" in error["message"]
        else:
            assert "dag_build_failed: notebook DAG could not be built: " in out
            assert "invalid: " in out.splitlines()[-1]

    def test_a_hand_written_notebook_without_cells_is_valid(self, tmp_path, capsys):
        notebook_dir = tmp_path / "empty"
        notebook_dir.mkdir()
        (notebook_dir / "notebook.toml").write_text('notebook_id = "e"\nname = "empty"\n')

        assert _validate(notebook_dir) == 0

        assert capsys.readouterr().out.splitlines()[-1].endswith("valid: 0 cell(s)")

    def test_a_cell_that_does_not_parse_is_invalid(self, tmp_path, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "x = 1", None), ("c2", "y = (\n", "c1")]
        )

        assert _validate(notebook_dir, fmt="json") == 1

        payload = json.loads(capsys.readouterr().out)
        diags = {c["id"]: c["diagnostics"] for c in payload["cells"]}
        assert diags["c1"] == []
        (diag,) = diags["c2"]
        assert (diag["severity"], diag["code"], diag["line"]) == ("error", "syntax_error", 1)
        assert diag["message"] == "cells/c2.py: '(' was never closed"

    @pytest.mark.skipif(sys.platform == "win32", reason="a script stands in for its python")
    def test_the_notebooks_own_python_judges_its_cells(self, tmp_path, capsys):
        from strata.notebook.project_env import venv_python

        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        python = venv_python(notebook_dir / ".venv")
        python.parent.mkdir(parents=True)
        assert not python.exists()  # a fresh file, never a link to a real interpreter
        python.write_text(
            '#!/bin/sh\ncat > /dev/null\necho \'{"c1": [3, "not in this Python"]}\'\n'
        )
        python.chmod(0o755)

        assert _validate(notebook_dir, fmt="json") == 1

        (cell,) = json.loads(capsys.readouterr().out)["cells"]
        assert cell["diagnostics"] == [
            {
                "severity": "error",
                "code": "syntax_error",
                "message": "cells/c1.py: not in this Python",
                "line": 3,
            }
        ]

    def test_another_pythons_verdict_is_a_warning(self, tmp_path, capsys):
        from strata.notebook.python_versions import format_requires_python

        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "y = (\n", None)])
        pyproject = notebook_dir / "pyproject.toml"
        here = format_requires_python(f"{sys.version_info.major}.{sys.version_info.minor}")
        pyproject.write_text(pyproject.read_text().replace(here, "==3.99.*"))

        assert _validate(notebook_dir, fmt="json") == 0

        ((diag,),) = [c["diagnostics"] for c in json.loads(capsys.readouterr().out)["cells"]]
        assert (diag["severity"], diag["code"]) == ("warn", "syntax_error")
        assert diag["message"].endswith(", not the notebook's)")

    def test_conflict_markers_that_are_content_are_left_alone(self, tmp_path, capsys):
        from strata.notebook.writer import add_cell_to_notebook, write_cell

        shown = "<<<<<<< HEAD\na\n=======\nb\n>>>>>>> theirs\n"
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", f'S = """\n{shown}"""\n', None)])
        add_cell_to_notebook(notebook_dir, "m1", "c1", language="markdown")
        write_cell(
            notebook_dir, "m1", f"A merge leaves:\n\n```\n{shown}```\n\n>>>>>>> seven deep\n"
        )
        toml_path = notebook_dir / "notebook.toml"
        toml_path.write_text(toml_path.read_text() + f'\n[r]\nnote = """\n{shown}"""\n')

        assert _validate(notebook_dir, fmt="json") == 0

        payload = json.loads(capsys.readouterr().out)
        assert payload["errors"] == []
        assert [c["diagnostics"] for c in payload["cells"]] == [[], []]

    def test_a_cell_left_in_a_merge_conflict_says_so(self, tmp_path, capsys):
        conflicted = (
            "x = 1\n<<<<<<< HEAD\ny = x.round(0)\n=======\ny = x.round(3)\n"
            ">>>>>>> 0839d0a (more digits)\n"
        )
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", conflicted, None)])

        assert _validate(notebook_dir) == 1

        out = capsys.readouterr().out
        assert "merge_conflict: unresolved git merge conflict in cells/c1.py (line 2)" in out
        assert "syntax_error" not in out  # one finding, the one that says what to do
        assert "invalid: 1 error(s)" in out.splitlines()[-1]

    def test_a_sql_cell_left_in_a_merge_conflict_says_so(self, tmp_path, capsys):
        conflicted = "<<<<<<< HEAD\nSELECT 1\n=======\nSELECT 2\n>>>>>>> theirs\n"
        notebook_dir = _build_notebook(tmp_path, cells=[("q", conflicted, None)], language="sql")

        assert _validate(notebook_dir, fmt="json") == 1

        (cell,) = json.loads(capsys.readouterr().out)["cells"]
        assert "merge_conflict" in [d["code"] for d in cell["diagnostics"]]

    def test_a_notebook_toml_left_in_a_merge_conflict_says_so(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        toml_path = notebook_dir / "notebook.toml"
        toml_path.write_text(
            "<<<<<<< HEAD\n" + toml_path.read_text() + "=======\nname = 'b'\n>>>>>>> theirs\n"
        )

        assert _validate(notebook_dir, fmt="json") == 1

        (error,) = json.loads(capsys.readouterr().out)["errors"]
        assert error == {
            "code": "merge_conflict",
            "message": "unresolved git merge conflict in notebook.toml (line 1)",
        }

    def test_a_cell_entry_left_in_a_merge_conflict_says_so(self, tmp_path, capsys):
        """Two branches that moved the same cell change its one ``order`` line."""
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        entry = notebook_dir / "cells" / "c1.toml"
        text = entry.read_text()
        order = next(line for line in text.splitlines() if line.startswith("order"))
        entry.write_text(
            text.replace(
                order + "\n",
                f'<<<<<<< HEAD\n{order}\n=======\norder = "zz"\n>>>>>>> theirs\n',
            )
        )

        assert _validate(notebook_dir, fmt="json") == 1

        (error,) = json.loads(capsys.readouterr().out)["errors"]
        assert error["code"] == "merge_conflict"
        assert error["message"].startswith("unresolved git merge conflict in cells/c1.toml (line ")

    def test_a_notebook_with_a_cells_list_is_checked_without_being_moved(self, tmp_path, capsys):
        """Static checks only: a read-only checkout of an older notebook must pass them."""
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = (", None)])
        (notebook_dir / "cells" / "c1.toml").unlink()
        (notebook_dir / "cells" / "c1.py").rename(notebook_dir / "cells" / "first.py")
        toml_path = notebook_dir / "notebook.toml"
        toml_path.write_text(
            toml_path.read_text()
            + '\n[[cells]]\nid = "c1"\nfile = "first.py"\nlanguage = "python"\norder = 0\n'
        )

        def committed():
            return {
                p.relative_to(notebook_dir): p.read_bytes()
                for p in [toml_path, *(notebook_dir / "cells").iterdir()]
            }

        before = committed()

        assert _validate(notebook_dir, fmt="json") == 1

        assert committed() == before
        (cell,) = json.loads(capsys.readouterr().out)["cells"]
        assert [d["code"] for d in cell["diagnostics"]] == ["syntax_error"]
        assert cell["diagnostics"][0]["message"].startswith("cells/first.py: ")

    def test_non_notebook_dir_is_usage_error(self, tmp_path):
        assert _validate(tmp_path) == 2

    def test_missing_dir_is_usage_error(self, tmp_path):
        assert _validate(tmp_path / "nope") == 2


# strata new


def _new(name, parent, fmt="human", no_env=True):
    import argparse

    from strata.notebook.cli import new_main

    return new_main(
        argparse.Namespace(
            name=name,
            parent=str(parent),
            python_version=None,
            no_env=no_env,
            format=fmt,
        )
    )


class TestNew:
    def test_scaffolds_notebook_dir(self, tmp_path, capsys):
        assert _new("My Analysis", tmp_path) == 0
        out = capsys.readouterr().out
        notebook_dir = tmp_path / "my_analysis"
        assert str(notebook_dir) in out
        assert (notebook_dir / "notebook.toml").is_file()
        assert (notebook_dir / "pyproject.toml").is_file()
        assert (notebook_dir / "cells").is_dir()
        # The scaffold must immediately pass its own validator.
        assert _validate(notebook_dir) == 0

    def test_json_payload(self, tmp_path, capsys):
        assert _new("Agent NB", tmp_path, fmt="json") == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["notebook_dir"].endswith("agent_nb")
        assert payload["environment_initialized"] is False

    def test_idempotent_preserves_notebook_id(self, tmp_path, capsys):
        import tomllib

        assert _new("Stable", tmp_path) == 0
        toml_path = tmp_path / "stable" / "notebook.toml"
        with open(toml_path, "rb") as f:
            first_id = tomllib.load(f)["notebook_id"]

        assert _new("Stable", tmp_path) == 0
        with open(toml_path, "rb") as f:
            second_id = tomllib.load(f)["notebook_id"]
        assert first_id == second_id

    def test_invalid_name_is_usage_error(self, tmp_path, capsys):
        assert _new("../escape", tmp_path) == 2


class TestWidgetCells:
    """``strata run`` executes widget cells like the session does, not as unsupported."""

    def test_widget_cell_runs_and_feeds_downstream(self, tmp_path, capsys):
        from strata.notebook.writer import add_cell_to_notebook, write_cell

        notebook_dir = _build_notebook(tmp_path, cells=[])
        add_cell_to_notebook(notebook_dir, "controls", None, language="widget")
        write_cell(notebook_dir, "controls", "alpha = slider(0, 10, default=3)\n")
        add_cell_to_notebook(notebook_dir, "doc", "controls", language="markdown")
        write_cell(notebook_dir, "doc", "# Notes\n")
        add_cell_to_notebook(notebook_dir, "consume", "doc")
        write_cell(notebook_dir, "consume", "beta = alpha * 2\nprint(beta)\n")
        _mk_fake_venv(notebook_dir)

        exit_code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        payload = json.loads(capsys.readouterr().out)
        assert exit_code == 0, payload
        by_id = {c["id"]: c for c in payload["cells"]}
        assert by_id["controls"]["status"] == "ok", by_id["controls"]
        assert by_id["controls"]["outputs"][0]["name"] == "alpha"
        assert by_id["doc"]["status"] == "ok"
        assert by_id["consume"]["status"] == "ok", by_id["consume"]
        assert by_id["consume"]["stdout"] == "6\n"

    def test_human_summary_counts_the_widget_cell_as_ran(self, tmp_path, capsys):
        from strata.notebook.writer import add_cell_to_notebook, write_cell

        notebook_dir = _build_notebook(tmp_path, cells=[])
        add_cell_to_notebook(notebook_dir, "controls", None, language="widget")
        write_cell(notebook_dir, "controls", "alpha = slider(0, 10, default=3)\n")
        _mk_fake_venv(notebook_dir)

        assert run_main([str(notebook_dir), "--no-sync"]) == 0

        out = capsys.readouterr().out
        assert "unsupported language" not in out
        assert "skipped" not in out
        assert "1 ran" in out


# Round-trip contract: a notebook hand-written from the docs alone (no writer
# helpers, no server) parses, validates, and runs.


class TestHandWrittenNotebookContract:
    """A notebook written by hand as docs/reference/notebook-toml.md and AGENTS.md describe
    must work; agents building notebooks from the docs depend on it.
    """

    @staticmethod
    def _hand_write(tmp_path: Path) -> Path:
        notebook_dir = tmp_path / "handwritten"
        (notebook_dir / "cells").mkdir(parents=True)
        (notebook_dir / "notebook.toml").write_text(
            'notebook_id = "agent-handwritten-001"\nname = "Hand-written by an agent"\n',
            encoding="utf-8",
        )
        for cell_id, file, language, order in (
            ("load", "load.py", "python", "a0"),
            ("doc", "doc.md", "markdown", "a1"),
            ("stats", "stats.py", "python", "a2"),
        ):
            (notebook_dir / "cells" / f"{cell_id}.toml").write_text(
                f'file = "{file}"\nlanguage = "{language}"\norder = "{order}"\n',
                encoding="utf-8",
            )
        (notebook_dir / "cells" / "load.py").write_text(
            "# @name load\nnumbers = [1, 2, 3, 4]\n", encoding="utf-8"
        )
        (notebook_dir / "cells" / "doc.md").write_text(
            "# Analysis\n\nplain prose cell\n", encoding="utf-8"
        )
        (notebook_dir / "cells" / "stats.py").write_text(
            "total = sum(numbers)\nmean = total / len(numbers)\n", encoding="utf-8"
        )
        return notebook_dir

    def test_hand_written_notebook_validates(self, tmp_path, capsys):
        notebook_dir = self._hand_write(tmp_path)
        assert _validate(notebook_dir, fmt="json") == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["valid"] is True
        by_id = {c["id"]: c for c in payload["cells"]}
        # The DAG must connect the hand-written cells.
        assert "numbers" in by_id["stats"]["references"]

    def test_hand_written_notebook_runs(self, tmp_path, capsys):
        """Mocked executor; the examples CI job covers the real-venv path."""
        notebook_dir = self._hand_write(tmp_path)
        _mk_fake_venv(notebook_dir)

        async def fake_execute(self, cell_id, source, **kwargs):
            return _make_result(cell_id)

        with patch(
            "strata.notebook.executor.CellExecutor.execute_cell",
            new=fake_execute,
        ):
            code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["success"] is True
        statuses = {c["id"]: c["status"] for c in payload["cells"]}
        assert statuses == {"load": "ok", "doc": "ok", "stats": "ok"}


class TestRunJsonConsoleOutput:
    """`run --format json` carries per-cell stdout/stderr, so external authors can check
    computed values without reading .strata/.
    """

    def test_stdout_lands_in_json_payload(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "print('total=42')", None)])
        _mk_fake_venv(notebook_dir)

        async def fake_execute(self, cell_id, source, **kwargs):
            result = _make_result(cell_id)
            result.stdout = "total=42\n"
            return result

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute):
            code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["cells"][0]["stdout"] == "total=42\n"

    def test_long_stdout_is_truncated(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "print('x')", None)])
        _mk_fake_venv(notebook_dir)

        async def fake_execute(self, cell_id, source, **kwargs):
            result = _make_result(cell_id)
            result.stdout = "x" * 20_000
            return result

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute):
            code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        stdout = payload["cells"][0]["stdout"]
        assert len(stdout) < 20_000
        assert "truncated" in stdout

    def test_empty_console_keys_absent(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1", None)])
        _mk_fake_venv(notebook_dir)

        async def fake_execute(self, cell_id, source, **kwargs):
            return _make_result(cell_id)

        with patch("strata.notebook.executor.CellExecutor.execute_cell", new=fake_execute):
            code = run_main([str(notebook_dir), "--no-sync", "--format", "json"])

        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        assert "stdout" not in payload["cells"][0]
        assert "stderr" not in payload["cells"][0]

    def test_a_failure_carries_its_traceback(self, tmp_path, capsys):
        notebook_dir = _build_notebook(tmp_path, cells=[("c1", "x = 1 / 0", None)])
        _mk_fake_venv(notebook_dir)

        assert run_main([str(notebook_dir), "--no-sync", "--format", "json"]) == 1

        [cell] = json.loads(capsys.readouterr().out)["cells"]
        assert cell["status"] == "error"
        assert cell["traceback"].startswith("Traceback (most recent call last):")
        assert cell["traceback"].rstrip().endswith("ZeroDivisionError: division by zero")
        assert "harness" not in cell["traceback"]
        assert "harness" in cell["traceback_full"]


def test_cell_timeout_message_names_the_remedy():
    from strata.notebook.executor import cell_timeout_message

    msg = cell_timeout_message(300.0)
    assert "300.0s" in msg
    # names all three levers so the limit is discoverable from the error alone
    assert "@timeout" in msg
    assert "notebook.toml" in msg
    assert "--timeout" in msg


def test_a_timeout_its_annotation_set_points_at_the_annotation(tmp_path, capsys):
    """The annotation overrides `--timeout`, so suggesting the flag would not help."""
    notebook_dir = _build_notebook(
        tmp_path, cells=[("c1", "# @timeout 0.5\nimport time\ntime.sleep(60)", None)]
    )
    _mk_fake_venv(notebook_dir)

    rc = run_main([str(notebook_dir), "--no-sync", "--format", "json", "--timeout", "600"])

    assert rc == 1
    [cell] = json.loads(capsys.readouterr().out)["cells"]
    assert "0.5s" in cell["error"]
    assert "@timeout" in cell["error"]
    assert "strata run --timeout <seconds>' for" not in cell["error"]


def test_a_timeout_notebook_toml_set_points_at_notebook_toml():
    from strata.notebook.executor import cell_timeout_message

    msg = cell_timeout_message(30.0, set_by="notebook")
    assert "30.0s" in msg
    assert "'timeout' in notebook.toml" in msg
    assert "for a one-off run" not in msg


async def test_a_run_drains_its_r_warm_pool_too():
    """A notebook with R cells has an R pool as well; left running, its worker outlives the run."""
    from types import SimpleNamespace

    from strata.notebook.cli import _drain_warm_pool

    drained = []

    class Pool:
        def __init__(self, name):
            self.name = name

        async def drain(self):
            drained.append(self.name)

    await _drain_warm_pool(SimpleNamespace(warm_pool=Pool("python"), r_warm_pool=Pool("r")))

    assert drained == ["python", "r"]


class TestRunBatches:
    """``strata run`` runs consecutive cells in one process, as the UI's Run All (#1694)."""

    @staticmethod
    def _batches(monkeypatch) -> list[dict]:
        from strata.notebook.executor import CellExecutor

        calls: list[dict] = []
        real = CellExecutor.execute_batch

        async def spy(self, cell_specs, **kwargs):
            calls.append({"cells": [spec["cell_id"] for spec in cell_specs], **kwargs})
            return await real(self, cell_specs, **kwargs)

        monkeypatch.setattr(CellExecutor, "execute_batch", spy)
        return calls

    @staticmethod
    def _report(notebook_dir: Path, capsys, *options: str) -> tuple[int, dict]:
        code = run_main([str(notebook_dir), "--no-sync", "--format", "json", *options])
        return code, json.loads(capsys.readouterr().out)

    def test_consecutive_cells_run_in_one_batch(self, tmp_path, monkeypatch, capsys):
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "rows = [1, 2, 3]", None),
                ("c2", "total = sum(rows)\nprint(total)", "c1"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        batches = self._batches(monkeypatch)

        code, report = self._report(notebook_dir, capsys, "--timeout", "40")

        assert code == 0
        assert [batch["cells"] for batch in batches] == [["c1", "c2"]]
        # Each cell keeps its own watchdog; the batch is bounded by them together.
        assert batches[0]["cell_timeout_seconds"] == 40
        assert batches[0]["batch_timeout_seconds"] == 80
        cells = {cell["id"]: cell for cell in report["cells"]}
        assert [cells[c]["status"] for c in ("c1", "c2")] == ["ok", "ok"]
        assert cells["c2"]["stdout"].strip() == "6"
        # The leaf's value is stored and reported, as a single run of it would.
        assert [output["name"] for output in cells["c2"]["outputs"]] == ["total"]

    def test_a_cell_reads_the_value_above_it_not_one_bound_below(
        self, tmp_path, monkeypatch, capsys
    ):
        """c3 reads nothing, so the graph's order runs it before c2, whose ``x`` is c1's."""
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = 1", None),
                ("c2", "y = x + 1\nprint(y)", "c1"),
                ("c3", "x = 100", "c2"),
                ("c4", "z = x + 1\nprint(z)", "c3"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        batches = self._batches(monkeypatch)

        code, report = self._report(notebook_dir, capsys)

        assert code == 0
        assert [batch["cells"] for batch in batches] == [["c1", "c2", "c3", "c4"]]
        cells = {cell["id"]: cell for cell in report["cells"]}
        assert [cells[c]["stdout"].strip() for c in ("c2", "c4")] == ["2", "101"]

    def test_a_stored_cell_below_takes_nothing_from_one_above(self, tmp_path, monkeypatch, capsys):
        """c3 is a hit, which drops ``x`` from the process: c2 still has c1's."""
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = 1", None),
                ("c2", "y = x + 1", "c1"),
                ("c3", "x = 100", "c2"),
                ("c4", "z = x + 1", "c3"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        self._batches(monkeypatch)
        assert self._report(notebook_dir, capsys)[0] == 0
        (notebook_dir / "cells" / "c1.py").write_text("x = 2")

        code, report = self._report(notebook_dir, capsys)

        assert code == 0, report
        assert [cell["cache_hit"] for cell in report["cells"]] == [False, False, True, True]

    def test_a_failure_in_a_batch_blocks_what_reads_it(self, tmp_path, monkeypatch, capsys):
        notebook_dir = _build_notebook(
            tmp_path,
            cells=[
                ("c1", "x = 1 / 0", None),
                ("c2", "y = x + 1", "c1"),
                ("c3", "z = 3", "c2"),
            ],
        )
        _mk_fake_venv(notebook_dir)
        self._batches(monkeypatch)

        code, report = self._report(notebook_dir, capsys)

        assert code == 1
        cells = {cell["id"]: cell for cell in report["cells"]}
        assert cells["c1"]["status"] == "error"
        assert "ZeroDivisionError" in cells["c1"]["error"]
        assert (cells["c2"]["status"], cells["c2"]["reason"]) == ("skipped", "upstream failed")
        assert cells["c3"]["status"] == "ok"

    def test_force_runs_a_batch_past_its_cache(self, tmp_path, monkeypatch, capsys):
        notebook_dir = _build_notebook(
            tmp_path, cells=[("c1", "x = 1", None), ("c2", "y = x + 1", "c1")]
        )
        _mk_fake_venv(notebook_dir)
        batches = self._batches(monkeypatch)

        assert self._report(notebook_dir, capsys)[0] == 0
        _, cached = self._report(notebook_dir, capsys)
        _, forced = self._report(notebook_dir, capsys, "--force")

        assert [cell["cache_hit"] for cell in cached["cells"]] == [True, True]
        assert [cell["cache_hit"] for cell in forced["cells"]] == [False, False]
        assert [batch["use_cache"] for batch in batches] == [True, True, False]

    def test_a_cell_that_cannot_be_prepared_blocks_what_reads_it(
        self, tmp_path, monkeypatch, capsys
    ):

        notebook_dir = _build_notebook(
            tmp_path,
            cells=[("c1", "x = 1", None), ("c2", "y = x + 1", "c1"), ("c3", "z = 3", "c2")],
        )
        _mk_fake_venv(notebook_dir)
        from strata.notebook.executor import CellExecutor

        real = CellExecutor._key_batch_cell

        async def unprepared(self, cell_id, source):
            if cell_id == "c1":
                return "RuntimeError: catalog down"
            return await real(self, cell_id, source)

        monkeypatch.setattr(CellExecutor, "_key_batch_cell", unprepared)

        code, report = self._report(notebook_dir, capsys)

        assert code == 1
        cells = {cell["id"]: cell for cell in report["cells"]}
        assert cells["c1"]["error"] == "RuntimeError: catalog down"
        assert (cells["c2"]["status"], cells["c2"]["reason"]) == ("skipped", "upstream failed")
        assert cells["c3"]["status"] == "ok"
