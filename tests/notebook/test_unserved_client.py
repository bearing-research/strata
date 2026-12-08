"""A cell's ambient ``strata`` client under ``strata run``: served, or told why not (#1725).

``strata run`` executes in a process with no server, and the client's URL is the
configured one. A cell that called it failed with a bare ``URLError``.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from typing import Any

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


def _run_json(main, nb: Path, capsys) -> tuple[int, dict]:
    code = main(["run", str(nb), "--no-sync", "--format", "json"])
    return code, json.loads(capsys.readouterr().out)


@pytest.fixture
def starts(monkeypatch):
    """Each server a run starts, counted; started as it would be."""
    from strata.notebook import served_run

    started: list[int] = []
    real = served_run._start

    def counted(log):
        started.append(1)
        return real(log)

    monkeypatch.setattr(served_run, "_start", counted)
    return started


def _cells(*sources: tuple[str, list[str], list[str]]) -> list[Any]:
    """Stand-ins with a language, what they read and what they define."""
    from strata.notebook.models import CellLanguage

    return [
        SimpleNamespace(language=CellLanguage.PYTHON, references=refs, defines=defs)
        for _source, refs, defs in sources
    ]


def test_a_cell_using_it_under_strata_run_is_served(tmp_path: Path, capsys, stores, starts):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code == 0, report
    assert [c["status"] for c in report["cells"]] == ["ok", "ok"]
    assert report["cells"][1]["stdout"] == "ROWS 3\n"
    assert starts == [1]


def test_a_notebook_whose_cells_do_not_use_it_starts_none(tmp_path: Path, capsys, stores, starts):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("a", "x = 1\n", None)])
    _mk_fake_venv(nb)

    assert _run_json(main, nb, capsys)[0] == 0
    assert starts == []


def test_the_server_is_a_child_that_ends_with_the_run(stores):
    from strata.notebook import served_run
    from strata.serving import server_config

    server = served_run.RunServer()
    try:
        server.start()
        url = server.serving_url()
        assert url
        # Its own child answers, not another process on the port.
        assert served_run._answers(url, 5.0) == server._process.pid
        # This process stays a run, not a server: who a cell runs as is unchanged.
        assert server_config() is None
    finally:
        server.stop()

    assert served_run._answers(url, 1.0) is None


@pytest.mark.skipif(sys.platform == "win32", reason="Windows keeps no lifeline")
def test_the_server_ends_when_the_run_is_killed(stores):
    """A run killed outright runs no ``finally``: the server goes with its lifeline."""
    import subprocess

    script = (
        "import os\n"
        "from strata.notebook import served_run\n"
        "server = served_run.RunServer()\n"
        "server.start()\n"
        "assert server.serving_url()\n"
        "print(server._process.pid, flush=True)\n"
        "os._exit(0)\n"
    )
    run = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )
    pid = int(run.stdout.strip())

    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.2)
    pytest.fail(f"the run's server {pid} outlived the run")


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


def test_another_server_on_the_port_is_not_taken_for_it(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_START_SECONDS", 0.3)
    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: 4242)
    child = SimpleNamespace(pid=1, poll=lambda: None)

    assert not served_run._started(child, "http://127.0.0.1:1")


def test_a_local_cell_run_serves_it(tmp_path: Path, capsys, stores):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    # The upstream that uses it runs first, in the same served run.
    code = main(["cell", "run", str(nb), "read", "--no-sync"])

    assert code == 0, capsys.readouterr().out
    assert "ROWS 3" in capsys.readouterr().out


def test_a_local_cell_test_run_serves_its_upstreams(tmp_path: Path, capsys, stores):
    from strata.cli import main

    # The upstream calls the client; the tested cell reads the handle it returned.
    nb = _build_notebook(
        tmp_path, cells=[("keep", KEEPS, None), ("name", "uri = kept.uri\n", None)]
    )
    (nb / "cells" / "name.test.py").write_text(
        "def test_uri(cell):\n    assert cell.uri.startswith('strata://artifact/')\n"
    )
    _mk_fake_venv(nb)

    code = main(["cell", "test", str(nb), "name", "--no-sync", "--format", "json"])

    assert code == 0, capsys.readouterr().out


def test_a_server_that_does_not_start_leaves_the_cell_the_reason(
    tmp_path: Path, monkeypatch, capsys, stores
):
    from strata.cli import main
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_started", lambda *args: False)
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code != 0
    [cell] = report["cells"]
    assert "none serves this run (the server this run starts for it did not" in cell["error"]


def test_a_server_that_ended_leaves_the_cells_after_it_the_reason(stores):
    from strata.notebook import served_run

    server = served_run.RunServer()
    try:
        server.start()
        assert server.serving_url()
        server._process.terminate()
        server._process.wait()

        assert server.serving_url() is None
        assert "ended" in server.why_not
    finally:
        server.stop()


def test_a_start_that_raises_gives_the_cell_a_reason(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: None)

    def refused(log):
        raise OSError("no such interpreter")

    monkeypatch.setattr(served_run, "_start", refused)
    server = served_run.RunServer()
    server.start()

    assert server.serving_url() is None
    assert "could not start: no such interpreter" in server.why_not


def test_none_starts_where_the_configured_one_answers(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: 4242)
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    server = served_run.RunServer()
    server.start()

    assert server.serving_url() is None
    assert server.why_not == ""


def test_a_service_config_starts_none_and_says_why(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setenv("STRATA_DEPLOYMENT_MODE", "service")
    monkeypatch.setenv("STRATA_AUTH_MODE", "trusted_proxy")
    monkeypatch.setenv("STRATA_PROXY_TOKEN", "a-proxy-token")
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    server = served_run.RunServer()
    server.start()

    assert server.serving_url() is None
    assert "only in personal mode" in server.why_not


def test_what_counts_as_using_the_client():
    from strata.notebook.models import CellLanguage
    from strata.notebook.served_run import uses_client

    calls = (None, ["strata"], [])
    plain = (None, ["x"], ["y"])
    assert uses_client(_cells(calls, plain))
    assert not uses_client(_cells(plain))
    # A cell's own ``strata`` (the client package imported) is not the ambient one.
    assert not uses_client(_cells(calls, (None, [], ["strata"])))
    # Another language's ``strata`` (R's ``survival::strata``) is not it either.
    r = SimpleNamespace(language=CellLanguage.R, references=["strata"], defines=[])
    assert not uses_client([r])


def test_something_on_the_port_that_is_no_strata_server_is_none(monkeypatch):
    import http.client
    import io

    from strata.notebook import served_run

    def garbage(*args, **kwargs):
        raise http.client.BadStatusLine("SSH-2.0-OpenSSH")

    monkeypatch.setattr(served_run.urllib.request, "urlopen", garbage)
    assert served_run._answers("http://127.0.0.1:1", 1.0) is None

    class _Answer(io.BytesIO):
        status = 200

    monkeypatch.setattr(
        served_run.urllib.request, "urlopen", lambda *a, **k: _Answer(b'{"status": "ok"}')
    )
    assert served_run._answers("http://127.0.0.1:1", 1.0) is None


def test_a_served_run_has_nowhere_to_promote_to():
    """The run's own server holds no session of the notebook."""
    from strata.notebook.executor import CellExecutor

    executor = SimpleNamespace(
        served=SimpleNamespace(url="http://127.0.0.1:5"),
        _lake_config=lambda: SimpleNamespace(
            notebook_remote_store_url="http://store.example", server_url="http://nb.local"
        ),
        session=SimpleNamespace(id="sess-1"),
    )

    assert CellExecutor._ambient_promote_url(executor) == ""


async def test_the_executor_is_left_no_server_after_the_run(monkeypatch):
    """A later call on the same executor (an ops' next run) must not point at a server
    that has stopped."""
    from strata.notebook import served_run

    monkeypatch.setattr(served_run.RunServer, "start", lambda self: None)
    executor = SimpleNamespace(
        served=None,
        session=SimpleNamespace(
            notebook_state=SimpleNamespace(cells=_cells((None, ["strata"], [])))
        ),
    )

    async with served_run.serving(executor, executor.session.notebook_state.cells):
        assert isinstance(executor.served, served_run.RunServer)

    assert executor.served is None


def test_a_live_run_keeps_its_server_from_idling_out(monkeypatch):
    import threading

    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_KEEPALIVE_SECONDS", 0.05)
    asked: list[str] = []
    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: asked.append(url))
    stopping = threading.Event()

    served_run._keep_alive(SimpleNamespace(poll=lambda: None), "http://127.0.0.1:5", stopping)
    # Asked again and again, however slow the machine.
    deadline = time.monotonic() + 30
    while len(asked) < 3 and time.monotonic() < deadline:
        time.sleep(0.05)
    stopping.set()

    assert len(asked) >= 3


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


def test_a_run_never_loads_the_server_app_to_word_the_reason(tmp_path: Path, stores):
    """``strata run`` imported the whole server app (184 routes) per process only to find no
    server in it (#1847); a cell that needs one is still told why there is none."""
    import subprocess

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None)])
    _mk_fake_venv(nb)
    script = (
        "import json, sys\n"
        "from strata.cli import main\n"
        "from strata.notebook import served_run\n"
        "served_run._started = lambda *args: False\n"
        f"code = main(['run', {str(nb)!r}, '--no-sync', '--format', 'json'])\n"
        "print(json.dumps({'loaded': 'strata.server' in sys.modules}), file=sys.stderr)\n"
    )

    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=300
    )

    assert json.loads(done.stderr.strip().splitlines()[-1]) == {"loaded": False}, done.stderr
    [cell] = json.loads(done.stdout)["cells"]
    assert "none serves this run (the server this run starts for it did not" in cell["error"]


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


def test_a_served_cell_is_told_why_if_its_server_stops_answering():
    """Its URL was handed out while the server lived; a crash after leaves it nothing."""
    from strata.notebook.executor import CellExecutor

    executor = SimpleNamespace(served=SimpleNamespace(serving_url=lambda: "http://127.0.0.1:5"))

    assert "started for it does not answer" in CellExecutor._unserved(executor)


def test_an_error_answer_is_closed(monkeypatch):
    import io
    import urllib.error

    from strata.notebook import served_run

    body = io.BytesIO(b"not found")
    error = urllib.error.HTTPError("http://127.0.0.1:1/health", 404, "Not Found", None, body)

    def refused(*args, **kwargs):
        raise error

    monkeypatch.setattr(served_run.urllib.request, "urlopen", refused)

    assert served_run._answers("http://127.0.0.1:1", 1.0) is None
    assert body.closed
