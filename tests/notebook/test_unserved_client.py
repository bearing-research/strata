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
def stores(tmp_path: Path, monkeypatch):
    """The run's server keeps its own store and cache under the test's directory."""
    monkeypatch.setenv("STRATA_ARTIFACT_DIR", str(tmp_path / "artifacts"))
    monkeypatch.setenv("STRATA_CACHE_DIR", str(tmp_path / "cache"))


KEEPS = "kept = strata.put(inputs=[], transform={'ref': 'kept@v1'}, data={'a': [1, 2, 3]})\n"
READS = "rows = kept.to_arrow().num_rows\nprint('ROWS', rows)\n"


def _run_json(main, nb: Path, capsys) -> tuple[int, dict]:
    code = main(["run", str(nb), "--no-sync", "--format", "json"])
    return code, json.loads(capsys.readouterr().out)


def test_a_cell_using_it_under_strata_run_is_served(tmp_path: Path, capsys, stores):
    from strata import server
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code == 0, report
    assert [c["status"] for c in report["cells"]] == ["ok", "ok"]
    assert report["cells"][1]["stdout"] == "ROWS 3\n"
    # Stopped with the run.
    assert server._state is None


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
    from strata import server
    from strata.cli import main
    from strata.notebook import served_run

    async def not_started(server, thread):
        return False

    monkeypatch.setattr(served_run, "_started", not_started)
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code != 0
    [cell] = report["cells"]
    assert "needs a running Strata server, and none serves this run" in cell["error"]
    assert server._state is None


async def test_no_server_starts_for_cells_that_do_not_use_it(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))
    cell = type("Cell", (), {"references": ["pd"]})()

    async with served_run.serving([cell]) as url:
        assert url is None


async def test_no_server_starts_for_a_service_config(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setenv("STRATA_DEPLOYMENT_MODE", "service")
    monkeypatch.setenv("STRATA_AUTH_MODE", "trusted_proxy")
    monkeypatch.setenv("STRATA_PROXY_TOKEN", "a-proxy-token")
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))
    cell = type("Cell", (), {"references": ["strata"]})()

    async with served_run.serving([cell]) as url:
        assert url is None


def test_the_run_server_says_only_what_goes_wrong():
    import logging

    from strata.notebook import served_run

    def record(level: int, thread: str) -> logging.LogRecord:
        made = logging.LogRecord("strata.x", level, __file__, 1, "m", None, None)
        made.threadName = thread
        return made

    quiet = served_run._QuietServer()

    assert not quiet.filter(record(logging.INFO, served_run._THREAD))
    assert quiet.filter(record(logging.WARNING, served_run._THREAD))
    assert quiet.filter(record(logging.INFO, "MainThread"))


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
