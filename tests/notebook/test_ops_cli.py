"""Tests for the NotebookOps core and the `strata cell|dag|status` inspect CLI.

Read-only local backend on a two-cell notebook with a real edge: operation
shapes (matching the REST API) and the CLI exit-code contract.
"""

from __future__ import annotations

import json

import httpx
import pytest

from strata.cli import main
from strata.notebook.ops import CellView, DependencyResult, LocalNotebookOps, NotebookOpsError
from tests.notebook.test_cli import _build_notebook


@pytest.fixture
def chain_nb(tmp_path):
    # a defines `x`; b consumes it → one DAG edge a→b.
    return _build_notebook(
        tmp_path,
        cells=[("a", "x = 1", None), ("b", "y = x + 1", "a")],
    )


def test_local_ops_list_cells(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    cells = ops.list_cells()
    assert [c.id for c in cells] == ["a", "b"]
    assert all(isinstance(c, CellView) for c in cells)
    assert cells[0].source == "x = 1"


def test_local_ops_get_cell_and_unknown(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    cell = ops.get_cell("a")
    assert isinstance(cell, CellView)
    assert cell.id == "a"
    assert cell.source == "x = 1"
    # Curated view drops internal bookkeeping: no provenance hashes leak through.
    assert "last_provenance_hash" not in cell.model_dump()
    with pytest.raises(NotebookOpsError):
        ops.get_cell("ghost")


def test_the_cell_view_names_what_the_cell_produces(chain_nb):
    """The cell view carries defines/references, as `get_notebook`'s MCP description promises."""
    ops = LocalNotebookOps(chain_nb)
    assert ops.get_cell("a").defines == ["x"]
    assert ops.get_cell("b").references == ["x"]
    # And the status listing, which the skill tells agents to read first.
    rows = {row.id: row for row in ops.status().cells}
    assert rows["a"].defines == ["x"]


def test_local_ops_dag_has_the_edge(chain_nb):
    dag = LocalNotebookOps(chain_nb).dag()
    assert any(
        e.from_cell_id == "a" and e.to_cell_id == "b" and e.variable == "x" for e in dag.edges
    )
    assert dag.topological_order.index("a") < dag.topological_order.index("b")


def test_local_ops_status_summary(chain_nb):
    status = LocalNotebookOps(chain_nb).status()
    assert status.name
    assert [c.id for c in status.cells] == ["a", "b"]
    assert all(isinstance(c.staleness_reasons, list) for c in status.cells)


def test_an_offline_handle_reports_the_staleness_it_computed(chain_nb):
    """An offline handle reports computed staleness, not a cold session's all-idle.

    The scenario must be one where idle is the wrong answer, or it proves nothing.
    """
    import json

    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import write_cell

    # Give b a recorded run to go stale *from*: with none it is idle, which is
    # also not ready, and the assertion would hold for the wrong reason.
    runtime = chain_nb / ".strata" / "runtime.json"
    runtime.parent.mkdir(parents=True, exist_ok=True)
    state = json.loads(runtime.read_text()) if runtime.exists() else {"cells": {}}
    state.setdefault("cells", {})["b"] = {"last_provenance_hash": "deadbeef"}
    runtime.write_text(json.dumps(state))
    write_cell(chain_nb, "a", "x = 2")

    rows = {row.id: row for row in LocalNotebookOps(chain_nb).status().cells}

    assert rows["b"].status == "stale", f"b should be stale after a changed, got {rows['b'].status}"
    assert "upstream" in rows["b"].staleness_reasons
    # And it is the same answer something that does the work arrives at.
    truth = NotebookSession(parse_notebook(chain_nb), chain_nb).compute_staleness()
    assert {cid: st.status for cid, st in truth.items()} == {
        cid: row.status for cid, row in rows.items()
    }

    # Every read that reports a status, not just the summary: `cell ls` and
    # `cell show` print the same field from the same handle.
    listed = {cell.id: cell for cell in LocalNotebookOps(chain_nb).list_cells()}
    assert listed["b"].status == "stale", "cell ls reports a status of its own"
    shown = LocalNotebookOps(chain_nb).get_cell("b")
    assert shown.status == "stale", "cell show reports a status of its own"


def test_cli_cell_list_json(chain_nb, capsys):
    rc = main(["cell", "list", str(chain_nb), "--format", "json"])
    assert rc == 0
    data = json.loads(capsys.readouterr().out)
    assert [c["id"] for c in data] == ["a", "b"]
    assert data[0]["source"] == "x = 1"


def test_cli_cell_show_unknown_is_exit_1(chain_nb, capsys):
    rc = main(["cell", "show", str(chain_nb), "ghost", "--format", "json"])
    assert rc == 1
    assert "error" in json.loads(capsys.readouterr().out)


def test_cli_not_a_notebook_is_exit_2(tmp_path, capsys):
    rc = main(["cell", "list", str(tmp_path), "--format", "json"])
    assert rc == 2
    assert "not a Strata notebook" in capsys.readouterr().err


class _FakeExecutor:
    """Records which run mode was used and returns canned results (no subprocess)."""

    def __init__(self):
        self.calls: list[tuple[str, str]] = []

    def _result(self, cell_id, *, success=True, cache_hit=False, error=None):
        from strata.notebook.executor import CellExecutionResult

        return CellExecutionResult(
            cell_id=cell_id,
            success=success,
            cache_hit=cache_hit,
            error=error,
            duration_ms=5.0,
            stdout="hi\n",
            execution_method="cold",
        )

    async def execute_cell(self, cell_id, source, *, init=None):
        self.calls.append(("normal", cell_id))
        return self._result(cell_id, cache_hit=True)

    async def execute_cell_rerun(self, cell_id, source):
        self.calls.append(("rerun", cell_id))
        return self._result(cell_id)

    async def execute_cell_force(self, cell_id, source):
        self.calls.append(("force", cell_id))
        return self._result(cell_id, success=False, error="boom")

    async def run_cell_tests(self, cell_id, test_source):
        from strata.notebook.models import CellTestCase, CellTestResult

        return CellTestResult(
            passed=1,
            failed=1,
            tests=[
                CellTestCase(name="t_ok", outcome="passed"),
                CellTestCase(name="t_bad", outcome="failed", message="assert 1 == 2"),
            ],
        )


@pytest.mark.asyncio
async def test_run_cell_dispatches_modes_and_maps(chain_nb, monkeypatch):
    ops = LocalNotebookOps(chain_nb)
    fake = _FakeExecutor()
    monkeypatch.setattr(ops, "_ensure_executor", lambda: fake)

    normal = await ops.run_cell("a")
    assert normal.cell_id == "a" and normal.status == "ok" and normal.stdout == "hi\n"
    await ops.run_cell("a", mode="rerun")
    forced = await ops.run_cell("a", mode="force")
    assert forced.status == "error" and forced.error == "boom"  # success=False → "error"
    assert [mode for mode, _ in fake.calls] == ["normal", "rerun", "force"]


@pytest.mark.asyncio
async def test_run_cell_errors(chain_nb, monkeypatch):
    ops = LocalNotebookOps(chain_nb)
    monkeypatch.setattr(ops, "_ensure_executor", lambda: _FakeExecutor())
    with pytest.raises(NotebookOpsError):
        await ops.run_cell("ghost")
    with pytest.raises(NotebookOpsError):
        await ops.run_cell("a", mode="bogus")


@pytest.mark.asyncio
async def test_run_tests_maps_and_requires_test_source(chain_nb, monkeypatch):
    ops = LocalNotebookOps(chain_nb)
    monkeypatch.setattr(ops, "_ensure_executor", lambda: _FakeExecutor())
    # Cell 'a' ships no cells/a.test.py → run_tests refuses.
    with pytest.raises(NotebookOpsError):
        await ops.run_tests("a")
    # Give it a test source; now it maps the executor's CellTestResult.
    ops._session.notebook_state.get_cell("a").test_source = "def test_x(cell): pass"
    result = await ops.run_tests("a")
    assert result.passed == 1 and result.failed == 1
    assert [c.name for c in result.cases] == ["t_ok", "t_bad"]
    assert result.cases[1].outcome == "failed" and "assert 1 == 2" in result.cases[1].message


def test_add_cell_inserts_and_validates(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    cell = ops.add_cell("z = 9", after="a", language="python")
    assert cell.source == "z = 9"
    ids = [c.id for c in ops.list_cells()]
    assert ids[ids.index("a") + 1] == cell.id  # inserted right after a
    with pytest.raises(NotebookOpsError):
        ops.add_cell("x", after="ghost")
    with pytest.raises(NotebookOpsError):
        ops.add_cell("x", language="cobol")


def test_set_cell_tests_persists(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    src = "def test_x(cell):\n    assert cell.x == 1\n"
    cell = ops.set_cell_tests("a", src)
    assert cell.id == "a"
    # written to its committed sibling file + reflected in the live session
    assert (chain_nb / "cells" / "a.test.py").read_text() == src
    assert ops._session.notebook_state.get_cell("a").test_source == src
    with pytest.raises(NotebookOpsError):
        ops.set_cell_tests("ghost", "x")


def test_edit_cell_persists(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    updated = ops.edit_cell("a", "x = 999")
    assert updated.source == "x = 999"
    # A fresh open sees the written source (it went to disk, not just memory).
    assert LocalNotebookOps(chain_nb).get_cell("a").source == "x = 999"
    with pytest.raises(NotebookOpsError):
        ops.edit_cell("ghost", "y")


def test_remove_and_move_cell(chain_nb):
    ops = LocalNotebookOps(chain_nb)
    moved = ops.move_cell("a", 1)
    assert [c.id for c in moved] == ["b", "a"]
    ops.remove_cell("b")
    assert [c.id for c in ops.list_cells()] == ["a"]
    with pytest.raises(NotebookOpsError):
        ops.remove_cell("ghost")
    with pytest.raises(NotebookOpsError):
        ops.move_cell("ghost", 0)


@pytest.mark.asyncio
async def test_add_dependency_maps_result(chain_nb, monkeypatch):
    ops = LocalNotebookOps(chain_nb)

    class _Result:
        success, package, action, error, lockfile_changed = True, "pandas", "add", None, True

    class _Outcome:
        result = _Result()

    async def _fake(package, *, action, owner=None):
        assert package == "pandas" and action == "add" and owner == "add pandas"
        return _Outcome()

    monkeypatch.setattr(ops._session, "mutate_dependency", _fake)
    res = await ops.add_dependency("pandas")
    assert res.success and res.package == "pandas" and res.action == "add"
    assert res.lockfile_changed and res.error is None


def test_version_prints_the_package_version(capsys):
    from importlib.metadata import version

    with pytest.raises(SystemExit) as exited:
        main(["--version"])

    assert exited.value.code == 0
    assert capsys.readouterr().out == f"strata-notebook {version('strata-notebook')}\n"


def test_cli_cell_add_then_rm(chain_nb, tmp_path, capsys):
    src = tmp_path / "s.py"
    src.write_text("w = 5")
    assert main(["cell", "add", str(chain_nb), "--file", str(src), "--format", "json"]) == 0
    new = json.loads(capsys.readouterr().out)
    assert new["source"] == "w = 5"
    assert main(["cell", "rm", str(chain_nb), new["id"], "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"removed": new["id"]}


def test_cli_mutation_logs_each_annotation_diagnostic_once(tmp_path, capsys):
    """One handle validates on open and again after the write; the log says it once."""
    import logging

    nb = _build_notebook(
        tmp_path,
        cells=[
            ("q", "-- @sql connection=local\nSELECT 1 FROM read_parquet('/tmp/x.parquet')", None)
        ],
        language="sql",
    )
    with open(nb / "notebook.toml", "a") as f:
        f.write('\n[connections.local]\ndriver = "duckdb"\npath = ":memory:"\n')
    records: list[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = records.append  # type: ignore[method-assign]
    session_logger = logging.getLogger("strata.notebook.session")
    session_logger.addHandler(handler)
    try:
        assert main(["cell", "add", str(nb), "-c", "z = 1", "--format", "json"]) == 0
    finally:
        session_logger.removeHandler(handler)
    capsys.readouterr()

    diagnostics = [r.getMessage() for r in records if "code=sql_dynamic_table" in r.getMessage()]
    assert len(diagnostics) == 1, diagnostics


def test_cli_cell_show_var_defined(chain_nb, capsys):
    # chain_nb: cell `a` defines x, cell `b` defines y (= x + 1).
    assert main(["cell", "show", str(chain_nb), "--var", "x", "--format", "json"]) == 0
    d = json.loads(capsys.readouterr().out)
    assert d["defined"] is True and d["defined_in"] == "a"
    assert d["cell"]["source"] == "x = 1"


def test_cli_cell_show_var_undefined_lists_available(chain_nb, capsys):
    assert main(["cell", "show", str(chain_nb), "--var", "nope", "--format", "json"]) == 0
    d = json.loads(capsys.readouterr().out)
    assert d["defined"] is False
    assert d["available"] == ["x", "y"]


def test_cell_show_var_sweep_vs_dangling_producer(capsys):
    from strata.notebook.cli import _cell_show_var
    from strata.notebook.ops import NotebookOpsError

    class _Dag:
        def __init__(self, vp):
            self.variable_producer = vp

    class _FakeOps:
        def __init__(self, vp, cells):
            self._vp, self._cells = vp, cells

        def dag(self):
            return _Dag(self._vp)

        def get_cell(self, cid):
            if cid not in self._cells:
                raise NotebookOpsError(f"no cell {cid!r}")
            return self._cells[cid]

    # A sweep-group producer has no single cell: reported as a pointer, no get_cell.
    assert _cell_show_var(_FakeOps({"m": "sweep:grp"}, {}), "m", "json") == 0
    assert json.loads(capsys.readouterr().out) == {
        "variable": "m",
        "defined": True,
        "defined_in": "sweep:grp",
    }
    # A plain producer id get_cell can't fetch is a real error, not masked as defined.
    assert _cell_show_var(_FakeOps({"g": "ghost"}, {}), "g", "json") == 1
    assert "error" in json.loads(capsys.readouterr().out)


def test_cli_cell_show_requires_exactly_one_of_id_or_var(chain_nb, capsys):
    # Neither a cell id nor --var.
    assert main(["cell", "show", str(chain_nb), "--format", "json"]) == 2
    # Both.
    assert main(["cell", "show", str(chain_nb), "a", "--var", "x", "--format", "json"]) == 2


def test_cli_cell_add_run_includes_post_run_outputs(chain_nb, monkeypatch, capsys):
    # add --run must return the POST-run cell view so its rendered outputs (a
    # trailing bare expression's value) ride along.
    from strata.notebook import cli as cli_mod
    from strata.notebook.ops import CellView, OutputView, RunResult

    pre = CellView(
        id="new",
        name="",
        language="python",
        status="ready",
        source="1 + 1",
        staleness_reasons=[],
        upstream_ids=[],
        downstream_ids=[],
        outputs=[],
        console_stdout="",
        console_stderr="",
    )
    post = pre.model_copy(update={"outputs": [OutputView(content_type="json/object", preview=2)]})

    class _FakeOps:
        def add_cell(self, source, after=None, language="python"):
            return pre

        async def run_cell(self, cid, mode="normal", init=None):
            return RunResult(
                cell_id=cid,
                status="ok",
                cache_hit=False,
                execution_method="subprocess",
                duration_ms=1.0,
                stdout="",
            )

        def get_cell(self, cid):
            return post

        async def aclose(self, *, prune=False):
            pass

    monkeypatch.setattr(cli_mod, "_open_read_ops", lambda args: _FakeOps())

    async def _no_env(ops, args):
        return 0

    monkeypatch.setattr(cli_mod, "_prepare_env_for_ops", _no_env)

    rc = main(["cell", "add", str(chain_nb), "-c", "1 + 1", "--run", "--format", "json"])
    assert rc == 0
    d = json.loads(capsys.readouterr().out)
    assert d["outputs"] == [o.model_dump(mode="json") for o in post.outputs]
    assert d["run"]["status"] == "ok"


def test_cli_cell_add_run_reports_the_cell_it_ran_as_ready(chain_nb, capsys):
    """The adding reload counts as the handle's staleness pass; the run must not reuse it."""
    from tests.notebook.test_cli import _mk_fake_venv

    _mk_fake_venv(chain_nb)
    rc = main(
        ["cell", "add", str(chain_nb), "-c", "z = 41", "--run", "--no-sync", "--format", "json"]
    )
    assert rc == 0, capsys.readouterr().err
    d = json.loads(capsys.readouterr().out)
    assert d["run"]["status"] == "ok"
    assert d["status"] == "ready"


def test_cli_cell_add_inline_c(chain_nb, capsys):
    # `-c` supplies the cell source inline, as an alternative to `--file`.
    assert main(["cell", "add", str(chain_nb), "-c", "w = 7", "--format", "json"]) == 0
    new = json.loads(capsys.readouterr().out)
    assert new["source"] == "w = 7"


def test_cli_cell_add_can_add_a_widget_cell(chain_nb, capsys):
    """The UI's add-cell menu offers widget cells; the CLI adds the same kind."""
    source = "alpha = slider(0, 1, step=0.01, default=0.5)\n"
    argv = ["cell", "add", str(chain_nb), "-c", source, "--language", "widget"]

    assert main([*argv, "--format", "json"]) == 0

    new = json.loads(capsys.readouterr().out)
    assert new["language"] == "widget"
    assert (chain_nb / "cells" / f"{new['id']}.widget").read_text() == source


def test_cli_cell_add_refuses_a_sql_file_without_a_language(chain_nb, tmp_path, capsys):
    """The extension never picks the language, but a .sql file must not become Python."""
    src = tmp_path / "q.sql"
    src.write_text("SELECT 1")
    cells_before = sorted(p.name for p in (chain_nb / "cells").iterdir())

    assert main(["cell", "add", str(chain_nb), "--file", str(src)]) == 2

    assert "pass --language sql" in capsys.readouterr().err
    assert sorted(p.name for p in (chain_nb / "cells").iterdir()) == cells_before


def test_cli_cell_add_takes_a_sql_file_as_python_when_told(chain_nb, tmp_path, capsys):
    src = tmp_path / "q.sql"
    src.write_text("w = 5")
    argv = ["cell", "add", str(chain_nb), "--file", str(src), "--language", "python"]

    assert main([*argv, "--format", "json"]) == 0

    assert json.loads(capsys.readouterr().out)["language"] == "python"


def test_cli_cell_add_c_and_file_are_mutually_exclusive(chain_nb, tmp_path):
    src = tmp_path / "s.py"
    src.write_text("w = 5")
    with pytest.raises(SystemExit):
        main(["cell", "add", str(chain_nb), "-c", "w = 7", "--file", str(src)])


def test_cli_cell_add_requires_a_source(chain_nb):
    # Neither -c nor --file → the required mutually-exclusive group rejects it.
    with pytest.raises(SystemExit):
        main(["cell", "add", str(chain_nb)])


def test_cli_cell_annotate_set_and_unset(chain_nb, capsys):
    # Set two annotations on cell `a`; the @name is reflected back in the view.
    rc = main(
        [
            "cell",
            "annotate",
            str(chain_nb),
            "a",
            "--set",
            "name=loader",
            "--set",
            "worker=gpu",
            "--format",
            "json",
        ]
    )
    assert rc == 0
    cell = json.loads(capsys.readouterr().out)
    assert cell["name"] == "loader"
    assert "# @worker gpu" in cell["source"] and cell["source"].endswith("x = 1")

    # Unset worker; it persists to disk and the body survives.
    assert (
        main(["cell", "annotate", str(chain_nb), "a", "--unset", "worker", "--format", "json"]) == 0
    )
    from strata.notebook.ops import LocalNotebookOps

    reopened = LocalNotebookOps(chain_nb).get_cell("a")
    assert reopened.name == "loader" and "# @worker" not in reopened.source


def test_cli_cell_annotate_requires_an_op(chain_nb, capsys):
    rc = main(["cell", "annotate", str(chain_nb), "a", "--format", "json"])
    assert rc == 2
    assert "--set" in capsys.readouterr().err


def test_cli_cell_annotate_bad_set_is_exit_2(chain_nb, capsys):
    rc = main(["cell", "annotate", str(chain_nb), "a", "--set", "noequals", "--format", "json"])
    assert rc == 2
    assert "KEY=VALUE" in capsys.readouterr().err


def test_cli_cell_annotate_repeatable_key_is_exit_2(chain_nb, capsys):
    # @env is repeatable; splicing one line would clobber others, so it's refused.
    rc = main(["cell", "annotate", str(chain_nb), "a", "--set", "env=A=1", "--format", "json"])
    assert rc == 2
    assert "repeatable" in capsys.readouterr().err


def test_cli_dag_and_status_json(chain_nb, capsys):
    assert main(["dag", str(chain_nb), "--format", "json"]) == 0
    dag = json.loads(capsys.readouterr().out)
    assert dag["edges"][0]["from_cell_id"] == "a"

    assert main(["status", str(chain_nb), "--format", "json"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["notebook_id"]


class TestMoveCellDoesNotLoseConcurrentEdits:
    """``move_cell`` must not drop cells added since the ops object was built.

    With a server session open while an agent drives the CLI, a stale snapshot
    would erase the human's new cell from config and orphan ``cells/<id>.py``.
    """

    def _notebook(self, tmp_path):
        from strata.notebook.writer import create_notebook

        return create_notebook(tmp_path, name="nb", initialize_environment=False)

    def test_a_cell_added_by_someone_else_survives_a_move(self, tmp_path):
        import tomllib

        from strata.notebook.ops import LocalNotebookOps

        notebook_dir = self._notebook(tmp_path)
        agent = LocalNotebookOps(notebook_dir)
        ids = [agent.add_cell(source=f"x{i} = {i}").id for i in range(3)]

        # A live session / TUI / second CLI process adds a cell.
        other = LocalNotebookOps(notebook_dir)
        added = other.add_cell(source="added_elsewhere = 1").id

        # The agent reorders using its now-stale view.
        agent.move_cell(ids[2], 0)

        with open(notebook_dir / "notebook.toml", "rb") as handle:
            on_disk = [c["id"] for c in tomllib.load(handle)["cells"]]
        assert added in on_disk, "an unrelated reorder deleted a cell"
        assert (notebook_dir / "cells" / f"{added}.py").exists()

    def test_the_requested_move_still_happens(self, tmp_path):
        from strata.notebook.ops import LocalNotebookOps

        notebook_dir = self._notebook(tmp_path)
        ops = LocalNotebookOps(notebook_dir)
        ids = [ops.add_cell(source=f"x{i} = {i}").id for i in range(3)]

        ops.move_cell(ids[2], 0)

        assert [c.id for c in ops.list_cells()][0] == ids[2]


class TestAFailedDagBuildIsNotReportedAsAnEmptyGraph:
    """A failed DAG build is reported as a failure, not an empty graph.

    An empty graph is a legitimate answer, so conflating them made agents
    recreate variables that were in fact defined.
    """

    def _broken_notebook(self, tmp_path):
        from strata.notebook.ops import LocalNotebookOps
        from strata.notebook.writer import create_notebook

        notebook_dir = create_notebook(tmp_path, name="nb", initialize_environment=False)
        ops = LocalNotebookOps(notebook_dir)
        ops.add_cell(source="df = 1")
        # Two cells reusing one variant name raises VariantNameCollisionError,
        # a ValueError, which is what collapses the build.
        ops.add_cell(source="# @variant g v1\na = 1")
        ops.add_cell(source="# @variant g v1\nb = 2")
        return LocalNotebookOps(notebook_dir)

    def test_the_session_keeps_the_reason(self, tmp_path):
        ops = self._broken_notebook(tmp_path)
        assert ops._session.dag is None
        assert ops._session.dag_error

    def test_the_dag_view_says_it_failed(self, tmp_path):
        ops = self._broken_notebook(tmp_path)
        dag = ops.dag()

        assert dag.error is not None
        assert "v1" in dag.error, "the reason must name the actual conflict"

    def test_a_healthy_notebook_reports_no_error(self, tmp_path):
        from strata.notebook.ops import LocalNotebookOps
        from strata.notebook.writer import create_notebook

        notebook_dir = create_notebook(tmp_path, name="ok", initialize_environment=False)
        ops = LocalNotebookOps(notebook_dir)
        ops.add_cell(source="df = 1")
        ops.add_cell(source="total = df + 1")

        dag = LocalNotebookOps(notebook_dir).dag()
        assert dag.error is None
        assert dag.edges, "a real dependency should still be reported"


@pytest.mark.parametrize(
    "argv",
    [["cell", "run", "{nb}", "a"], ["cell", "add", "{nb}", "-c", "z = 1", "--run"]],
)
def test_cli_cell_runs_hold_back_info_logs(chain_nb, monkeypatch, argv):
    """As in `strata run`, per-cell INFO lines would bury the command's own output."""
    import logging

    import strata.notebook.cli as cli_mod
    from strata.notebook.ops import RunResult

    monkeypatch.delenv("STRATA_LOG_LEVEL", raising=False)
    # As configure_logging leaves it in the CLI process.
    monkeypatch.setattr(logging.getLogger("strata"), "level", logging.INFO)
    executor_logger = logging.getLogger("strata.notebook.executor")
    real = LocalNotebookOps(chain_nb)

    class _LoggingOps:
        add_cell = real.add_cell
        get_cell = real.get_cell

        async def run_cell(self, cid, mode="normal", init=None):
            executor_logger.info("execute_cell %s", cid)
            executor_logger.warning("a warning about %s", cid)
            return RunResult(
                cell_id=cid,
                status="ok",
                cache_hit=False,
                execution_method="subprocess",
                duration_ms=1.0,
                stdout="",
            )

        async def aclose(self, *, prune=False):
            return None

    async def _no_env(ops, args):
        return 0

    monkeypatch.setattr(cli_mod, "_open_read_ops", lambda args: _LoggingOps())
    monkeypatch.setattr(cli_mod, "_prepare_env_for_ops", _no_env)
    records: list[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = records.append  # type: ignore[method-assign]
    executor_logger.addHandler(handler)
    try:
        assert main([part.format(nb=chain_nb) for part in argv]) == 0
    finally:
        executor_logger.removeHandler(handler)

    assert [r.levelno for r in records] == [logging.WARNING]


def test_cli_cell_run_saves_a_loop_cells_console(tmp_path, capsys):
    """`cell show` and `strata export` read the console a CLI run of a loop cell left."""
    from tests.notebook.test_cli import _mk_fake_venv

    nb = _build_notebook(
        tmp_path,
        cells=[
            ("seed", "state = 0", None),
            ("loop", "# @loop max_iter=2 carry=state\nprint('iter', state)\nstate += 1", "seed"),
        ],
    )
    _mk_fake_venv(nb)
    rc = main(["cell", "run", str(nb), "loop", "--rerun", "--no-sync", "--format", "json"])
    assert rc == 0, capsys.readouterr().err
    capsys.readouterr()

    assert main(["cell", "show", str(nb), "loop", "--format", "json"]) == 0
    assert "iter 1" in json.loads(capsys.readouterr().out)["console_stdout"]


@pytest.mark.parametrize(
    "argv",
    [["cell", "run", "{nb}", "loop", "--rerun", "--no-sync"], ["run", "{nb}", "--no-sync"]],
    ids=["cell-run", "run"],
)
def test_cli_run_saves_a_loop_cells_final_display(tmp_path, capsys, argv):
    """A loop cell's last iteration display survives the run: `cell show` and export see it."""
    from strata.notebook.export import export_notebook
    from tests.notebook.test_cli import _mk_fake_venv

    loop_source = '# @loop max_iter=3 carry=state\nstate += 1\ndisplay(Markdown(f"step {state}"))\n'
    nb = _build_notebook(
        tmp_path,
        cells=[("seed", "state = 0", None), ("loop", loop_source, "seed")],
    )
    _mk_fake_venv(nb)
    rc = main([arg.format(nb=nb) for arg in argv])
    assert rc == 0, capsys.readouterr()
    capsys.readouterr()

    assert main(["cell", "show", str(nb), "loop", "--format", "json"]) == 0
    [output] = json.loads(capsys.readouterr().out)["outputs"]
    assert output["content_type"] == "text/markdown"
    assert output["artifact_uri"]
    assert "step 3" in export_notebook(nb)


class TestCellEditCommand:
    def test_a_file_replaces_the_source_on_disk_and_in_the_graph(self, chain_nb, tmp_path, capsys):
        source = tmp_path / "b.py"
        source.write_text("y = 2\n")

        assert main(["cell", "edit", str(chain_nb), "b", "--file", str(source)]) == 0

        assert json.loads(capsys.readouterr().out)["source"] == "y = 2\n"
        assert (chain_nb / "cells" / "b.py").read_text() == "y = 2\n"
        # b no longer reads x, so the edge a -> b is gone.
        assert LocalNotebookOps(chain_nb).dag().edges == []

    def test_a_dash_reads_stdin(self, chain_nb, monkeypatch, capsys):
        import io

        monkeypatch.setattr("sys.stdin", io.StringIO("y = 3\n"))

        assert main(["cell", "edit", str(chain_nb), "b", "--file", "-", "--format", "human"]) == 0

        assert capsys.readouterr().out.startswith("edited b")
        assert (chain_nb / "cells" / "b.py").read_text() == "y = 3\n"

    def test_an_unreadable_file_is_a_usage_error(self, chain_nb, tmp_path, capsys):
        missing = tmp_path / "nope.py"

        assert main(["cell", "edit", str(chain_nb), "b", "--file", str(missing)]) == 2

        assert capsys.readouterr().err.startswith("error: cannot read --file:")
        assert (chain_nb / "cells" / "b.py").read_text() == "y = x + 1"

    def test_an_unknown_cell_is_exit_1(self, chain_nb, tmp_path, capsys):
        source = tmp_path / "s.py"
        source.write_text("z = 1\n")

        assert main(["cell", "edit", str(chain_nb), "ghost", "--file", str(source)]) == 1

        assert json.loads(capsys.readouterr().out) == {"error": "no cell with id 'ghost'"}
        assert not (chain_nb / "cells" / "ghost.py").exists()
        assert (chain_nb / "cells" / "b.py").read_text() == "y = x + 1"


class TestCellMoveCommand:
    def _order_on_disk(self, notebook_dir) -> list[str]:
        import tomllib

        cells = tomllib.loads((notebook_dir / "notebook.toml").read_text())["cells"]
        return [c["id"] for c in sorted(cells, key=lambda c: c["order"])]

    def test_a_move_reorders_notebook_toml_and_lists_the_new_order(self, chain_nb, capsys):
        assert main(["cell", "mv", str(chain_nb), "b", "--to", "0"]) == 0

        assert [c["id"] for c in json.loads(capsys.readouterr().out)] == ["b", "a"]
        assert self._order_on_disk(chain_nb) == ["b", "a"]

    def test_human_output_is_the_ids_in_order(self, chain_nb, capsys):
        assert main(["cell", "mv", str(chain_nb), "a", "--to", "1", "--format", "human"]) == 0

        assert capsys.readouterr().out.split() == ["b", "a"]

    def test_an_unknown_cell_is_exit_1_and_moves_nothing(self, chain_nb, capsys):
        assert main(["cell", "mv", str(chain_nb), "ghost", "--to", "0"]) == 1

        assert json.loads(capsys.readouterr().out) == {"error": "no cell with id 'ghost'"}
        assert self._order_on_disk(chain_nb) == ["a", "b"]


class TestDepCommands:
    def _fake(self, monkeypatch, *, success: bool = True, refuse: bool = False) -> list:
        calls: list = []

        async def _mutate(self, packages, action):
            calls.append((packages, action))
            if refuse:
                raise NotebookOpsError("an environment job is already running")
            return DependencyResult(
                package=" ".join(packages),
                action=action,
                success=success,
                lockfile_changed=success,
                error=None if success else "no solution found",
            )

        monkeypatch.setattr(LocalNotebookOps, "_mutate_dependency", _mutate)
        return calls

    @pytest.mark.parametrize(("verb", "action"), [("add", "add"), ("rm", "remove")])
    def test_the_verb_maps_to_its_action(self, chain_nb, monkeypatch, capsys, verb, action):
        calls = self._fake(monkeypatch)

        assert main(["dep", verb, str(chain_nb), "pandas>=2"]) == 0

        assert calls == [(("pandas>=2",), action)]
        assert json.loads(capsys.readouterr().out)["action"] == action

    def test_many_packages_are_one_change(self, chain_nb, monkeypatch, capsys):
        calls = self._fake(monkeypatch)

        assert main(["dep", "add", str(chain_nb), "pandas", "scikit-learn", "lightgbm"]) == 0

        assert calls == [(("pandas", "scikit-learn", "lightgbm"), "add")]

    @staticmethod
    def _fake_remote(monkeypatch) -> list:
        from strata.notebook.ops import RemoteNotebookOps

        sent: list = []

        def _send(self, method, path, **kwargs):
            sent.append(kwargs.get("json"))
            return httpx.Response(200, json={"package": " ".join(kwargs["json"]["packages"])})

        monkeypatch.setattr(RemoteNotebookOps, "_send", _send)
        return sent

    def test_on_a_server_the_packages_are_one_request(self, monkeypatch, capsys):
        sent = self._fake_remote(monkeypatch)
        argv = ["dep", "add", "--server", "http://127.0.0.1:1", "--session", "s", "pandas", "six"]

        assert main(argv) == 0

        assert sent == [{"packages": ["pandas", "six"]}]
        assert json.loads(capsys.readouterr().out)["package"] == "pandas six"

    def test_on_a_server_a_directory_given_is_no_package(self, chain_nb, monkeypatch, capsys):
        sent = self._fake_remote(monkeypatch)
        argv = ["dep", "add", "--server", "http://127.0.0.1:1", "--session", "s", str(chain_nb)]

        assert main([*argv, "pandas"]) == 0

        assert sent == [{"packages": ["pandas"]}]

    def test_a_failed_change_is_exit_1_and_says_why(self, chain_nb, monkeypatch, capsys):
        self._fake(monkeypatch, success=False)

        assert main(["dep", "add", str(chain_nb), "nope", "--format", "human"]) == 1

        assert capsys.readouterr().out.strip() == "add nope: failed: no solution found"

    def test_human_output_says_ok(self, chain_nb, monkeypatch, capsys):
        self._fake(monkeypatch)

        assert main(["dep", "rm", str(chain_nb), "pandas", "--format", "human"]) == 0

        assert capsys.readouterr().out.strip() == "remove pandas: ok"

    def test_a_refusal_is_exit_1_with_the_error(self, chain_nb, monkeypatch, capsys):
        self._fake(monkeypatch, refuse=True)

        assert main(["dep", "add", str(chain_nb), "pandas"]) == 1

        assert json.loads(capsys.readouterr().out) == {
            "error": "an environment job is already running"
        }


@pytest.mark.parametrize(("keep", "versions"), [(1, [3, 4]), (0, [1, 2, 3, 4])])
def test_a_local_cell_run_prunes_earlier_values_as_strata_run_does(
    tmp_path, monkeypatch, capsys, keep, versions
):
    """No server opens a notebook only run this way either, so the run prunes (#1712)."""
    from vestigo.store import ArtifactStore

    from tests.notebook.test_cli import _mk_fake_venv

    monkeypatch.setenv("STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS", str(keep))
    monkeypatch.setenv("STRATA_ARTIFACT_GC_MIN_IDLE_SECONDS", "0")
    nb = _build_notebook(tmp_path, cells=[("c1", "x = 0", None), ("c2", "y = x", "c1")])
    _mk_fake_venv(nb)
    for value in range(4):
        (nb / "cells" / "c1.py").write_text(f"x = {value}\n")
        assert main(["cell", "run", str(nb), "c1", "--no-sync"]) == 0, capsys.readouterr()

    store = ArtifactStore(nb / ".strata" / "artifacts")
    kept = [
        a.version
        for a in store.list_artifacts(limit=100)
        if a.id.endswith("_cell_c1_var_x") and a.state == "ready"
    ]
    assert sorted(kept) == versions


@pytest.mark.parametrize(
    "argv", [["cell", "run", "{nb}", "c1"], ["cell", "add", "{nb}", "-c", "z = 1", "--run"]]
)
def test_a_local_cell_run_prunes_once_its_result_is_out(tmp_path, monkeypatch, capsys, argv):
    """``cell add --run`` runs locally too; the sweep waits for the printed result."""
    from strata.notebook.artifact_integration import NotebookArtifactManager
    from tests.notebook.test_cli import _mk_fake_venv

    monkeypatch.setenv("STRATA_NOTEBOOK_KEEP_SUPERSEDED_VERSIONS", "2")
    nb = _build_notebook(tmp_path, cells=[("c1", "x = 0", None), ("c2", "y = x", "c1")])
    _mk_fake_venv(nb)
    printed_before = []

    def _prune(self, keep, *args, **kwargs):
        printed_before.append((keep, capsys.readouterr().out))
        return {"deleted_count": 0, "deleted_bytes": 0, "store_bytes": 0, "abandoned_runs": 0}

    monkeypatch.setattr(NotebookArtifactManager, "prune", _prune)
    assert main([part.format(nb=nb) for part in argv] + ["--no-sync"]) == 0

    [(keep, out)] = printed_before
    assert keep == 2
    assert '"status": "ok"' in out
