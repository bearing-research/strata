"""A cell's ambient ``strata`` client under ``strata run``: served, or told why not (#1725).

``strata run`` executes in a process with no server, and the client's URL is the
configured one. A cell that called it failed with a bare ``URLError``.
"""

from __future__ import annotations

import json
import sys
import urllib.error
from pathlib import Path

import pytest

from strata.notebook import harness, pool_worker
from tests.notebook.test_cli import _build_notebook, _mk_fake_venv


@pytest.fixture
def closed_port():
    """A port nothing answers on: privileged, so no test's server can take it (a free one
    released could be), and refused at once (a bound one waits for a timeout on macOS)."""
    return 1


@pytest.fixture(autouse=True)
def _no_leftover_client(monkeypatch):
    # A client sets its module's ``_run_client``, which strata.checkpoint reads.
    monkeypatch.setattr(harness._client_mod, "_run_client", None)
    monkeypatch.setattr(pool_worker._client_mod, "_run_client", None)


def _inject(how: str, manifest: dict):
    namespace: dict = {}
    if how == "harness":
        return harness.inject_client(manifest, namespace)
    return pool_worker._inject_client({"output_dir": ".", **manifest}, namespace, None)


@pytest.mark.parametrize("how", ["harness", "pool_worker"])
def test_both_harnesses_raise_the_reason_in_place_of_the_socket_error(how, closed_port):
    url = f"http://127.0.0.1:{closed_port}"
    told = _inject(how, {"strata_url": url, "strata_unserved": "No server serves this run"})
    untold = _inject(how, {"strata_url": url})
    try:
        with pytest.raises(RuntimeError, match=r"^No server serves this run \("):
            told._request("GET", "/v1/health")
        with pytest.raises(urllib.error.URLError):
            untold._request("GET", "/v1/health")
    finally:
        told.close()
        untold.close()


@pytest.fixture
def stores(tmp_path: Path, monkeypatch, closed_port):
    """The run's server keeps its own store and cache under the test's directory, and the
    configured server is one nothing answers, so no server running here stands in."""
    monkeypatch.setenv("STRATA_ARTIFACT_DIR", str(tmp_path / "artifacts"))
    monkeypatch.setenv("STRATA_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("STRATA_PORT", str(closed_port))


KEEPS = "kept = strata.put(inputs=[], transform={'ref': 'kept@v1'}, data={'a': [1, 2, 3]})\n"
READS = "rows = kept.to_arrow().num_rows\nprint('ROWS', rows)\n"
USES = type("Cell", (), {"references": ["strata"]})()


def _run_json(main, nb: Path, capsys) -> tuple[int, dict]:
    code = main(["run", str(nb), "--no-sync", "--format", "json"])
    return code, json.loads(capsys.readouterr().out)


def test_a_cell_using_it_under_strata_run_is_served(tmp_path: Path, capsys, stores):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code == 0, report
    assert [c["status"] for c in report["cells"]] == ["ok", "ok"]
    assert report["cells"][1]["stdout"] == "ROWS 3\n"


async def test_the_server_is_a_child_that_ends_with_the_run(stores):
    from strata.notebook import served_run
    from strata.serving import server_config

    async with served_run.serving([USES]) as served:
        assert served is not None and served.url
        assert served_run._answers(served.url, 5.0)
        # This process stays a run, not a server: who a cell runs as is unchanged.
        assert server_config() is None

    assert not served_run._answers(served.url, 1.0)


def test_the_server_runs_none_of_a_servers_loops(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setenv("STRATA_SCRATCH_ANCHOR", "/somewhere")
    monkeypatch.setenv("STRATA_IDLE_EXIT_MINUTES", "30")
    started = {}

    def popen(argv, **kwargs):
        started.update(kwargs["env"])
        return object()

    monkeypatch.setattr(served_run.subprocess, "Popen", popen)
    served_run._start(None)

    assert started["STRATA_IDLE_EXIT_MINUTES"] == "0"
    assert started["STRATA_ARTIFACT_GC_INTERVAL_SECONDS"] == "0"
    assert started["STRATA_METRICS_ENABLED"] == "false"
    assert "STRATA_SCRATCH_ANCHOR" not in started


def test_a_local_cell_run_serves_it_for_the_cells_it_runs(tmp_path: Path, capsys, stores):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    # The upstream that uses it runs first, in the same served run.
    code = main(["cell", "run", str(nb), "read", "--no-sync"])

    assert code == 0, capsys.readouterr().out
    assert "ROWS 3" in capsys.readouterr().out


def test_a_server_that_does_not_start_leaves_the_cell_the_reason(
    tmp_path: Path, monkeypatch, capsys, stores
):
    from strata.cli import main
    from strata.notebook import served_run

    async def not_started(process, url):
        return False

    monkeypatch.setattr(served_run, "_started", not_started)
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code != 0
    [cell] = report["cells"]
    assert "none serves this run (the server this run starts for it did not" in cell["error"]


async def test_no_server_starts_for_cells_that_do_not_use_it(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))
    cell = type("Cell", (), {"references": ["pd"]})()

    async with served_run.serving([cell]) as served:
        assert served is None


async def test_no_server_starts_where_the_configured_one_answers(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: True)
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    async with served_run.serving([USES]) as served:
        assert served is None


async def test_a_service_config_starts_none_and_says_why(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setenv("STRATA_DEPLOYMENT_MODE", "service")
    monkeypatch.setenv("STRATA_AUTH_MODE", "trusted_proxy")
    monkeypatch.setenv("STRATA_PROXY_TOKEN", "a-proxy-token")
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    async with served_run.serving([USES]) as served:
        assert served is not None and served.url is None
        assert "only in personal mode" in served.why_not


@pytest.mark.skipif(sys.platform == "win32", reason="pyiceberg's local warehouse paths fail")
def test_a_table_scan_runs_under_strata_run(tmp_path: Path, capsys, stores):
    """The issue's cell: a scan of a table another cell wrote."""
    from strata.cli import main

    writes = (
        "# @write_table rows ./wh#lab.rows overwrite\n"
        "import pyarrow as pa\n"
        "rows = pa.table({'id': [1, 2, 3]})\n"
    )
    scans = (
        "# @table rows ./wh#lab.rows\n"
        "scan = strata.materialize(inputs=[rows], transform={'executor': 'scan@v1'})\n"
        "print('COUNT', scan.to_arrow().num_rows)\n"
    )
    nb = _build_notebook(tmp_path, cells=[("w", writes, None), ("s", scans, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code == 0, [c.get("error") for c in report["cells"]]
    assert report["cells"][1]["stdout"] == "COUNT 3\n"


def test_a_run_the_server_executes_has_no_reason(tmp_path: Path, monkeypatch):
    from strata import server
    from strata.notebook.executor import CellExecutor
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession

    nb = _build_notebook(tmp_path, cells=[("a", "x = 1\n", None)])
    executor = CellExecutor(NotebookSession(parse_notebook(nb), nb))
    assert executor._unserved()

    monkeypatch.setattr(server, "_state", object())
    assert executor._unserved() == ""
