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

import anyio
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


def test_a_cell_using_it_under_strata_run_is_served(tmp_path: Path, capsys, stores):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code == 0, report
    assert [c["status"] for c in report["cells"]] == ["ok", "ok"]
    assert report["cells"][1]["stdout"] == "ROWS 3\n"


def test_a_run_whose_cells_are_all_cached_starts_none(tmp_path: Path, capsys, stores, starts):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)
    assert _run_json(main, nb, capsys)[0] == 0
    assert starts == [1]

    code, report = _run_json(main, nb, capsys)

    assert code == 0, report
    assert all(c["cache_hit"] for c in report["cells"])
    assert starts == [1]


def test_a_run_whose_cells_do_not_use_it_starts_none(tmp_path: Path, capsys, stores, starts):
    from strata.cli import main

    nb = _build_notebook(tmp_path, cells=[("a", "x = 1\n", None)])
    _mk_fake_venv(nb)

    assert _run_json(main, nb, capsys)[0] == 0
    assert starts == []


async def test_the_server_is_a_child_that_ends_with_the_run(stores):
    from strata.notebook import served_run
    from strata.serving import server_config

    server = served_run.RunServer()
    try:
        url = await anyio.to_thread.run_sync(server.url_for_run)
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
    import time

    script = (
        "import os\n"
        "from strata.notebook import served_run\n"
        "server = served_run.RunServer()\n"
        "assert server.url_for_run()\n"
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
    child = type("Child", (), {"pid": 1, "poll": lambda self: None})()  # 4242 answers

    assert not served_run._started(child, "http://127.0.0.1:1")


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

    monkeypatch.setattr(served_run, "_started", lambda *args: False)
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None)])
    _mk_fake_venv(nb)

    code, report = _run_json(main, nb, capsys)

    assert code != 0
    [cell] = report["cells"]
    assert "none serves this run (the server this run starts for it did not" in cell["error"]


def test_none_starts_where_the_configured_one_answers(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: 4242)
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    server = served_run.RunServer()
    assert server.url_for_run() is None
    assert server.why_not == ""


def test_a_service_config_starts_none_and_says_why(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setenv("STRATA_DEPLOYMENT_MODE", "service")
    monkeypatch.setenv("STRATA_AUTH_MODE", "trusted_proxy")
    monkeypatch.setenv("STRATA_PROXY_TOKEN", "a-proxy-token")
    monkeypatch.setattr(served_run, "_start", lambda *a: pytest.fail("a server started"))

    server = served_run.RunServer()
    assert server.url_for_run() is None
    assert "only in personal mode" in server.why_not


def test_only_a_python_cells_strata_is_the_client():
    from strata.notebook.models import CellLanguage
    from strata.notebook.served_run import needs_client, uses_client

    def cell(language, references=("strata",)):
        return type("Cell", (), {"language": language, "references": list(references)})()

    calls, reads, r = (
        cell(CellLanguage.PYTHON),
        cell(CellLanguage.PYTHON, ["kept"]),
        cell(CellLanguage.R),
    )
    assert uses_client(calls)
    assert not uses_client(r)
    # A Python cell of a notebook that calls it may read what the call kept.
    assert needs_client(reads, [calls, reads])
    assert not needs_client(reads, [reads, r])
    assert not needs_client(r, [calls, r])


def test_a_served_run_has_nowhere_to_promote_to():
    """The run's own server holds no session of the notebook."""
    from types import SimpleNamespace

    from strata.notebook.executor import CellExecutor

    executor = SimpleNamespace(
        served=SimpleNamespace(url="http://127.0.0.1:5"),
        _lake_config=lambda: SimpleNamespace(
            notebook_remote_store_url="http://store.example", server_url="http://nb.local"
        ),
        session=SimpleNamespace(id="sess-1"),
    )

    assert CellExecutor._ambient_promote_url(executor) == ""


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


async def test_the_executor_is_left_no_server_after_the_run(monkeypatch):
    """A later call on the same executor (an ops' ``run_tests``) must not point at a
    server that has stopped."""
    from types import SimpleNamespace

    from strata.notebook import served_run

    executor = SimpleNamespace(served=None)

    async with served_run.serving(executor):
        assert isinstance(executor.served, served_run.RunServer)

    assert executor.served is None


def test_a_start_that_raises_gives_the_cell_a_reason(monkeypatch):
    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: None)

    def refused(log):
        raise OSError("no such interpreter")

    monkeypatch.setattr(served_run, "_start", refused)
    server = served_run.RunServer()

    assert server.url_for_run() is None
    assert "could not start: no such interpreter" in server.why_not


def test_something_on_the_port_that_is_no_strata_server_is_none(monkeypatch):
    import http.client

    from strata.notebook import served_run

    def garbage(*args, **kwargs):
        raise http.client.BadStatusLine("SSH-2.0-OpenSSH")

    monkeypatch.setattr(served_run.urllib.request, "urlopen", garbage)

    assert served_run._answers("http://127.0.0.1:1", 1.0) is None


def test_a_server_that_ended_is_started_again(stores):
    from strata.notebook import served_run

    server = served_run.RunServer()
    try:
        first = server.url_for_run()
        ended = server._process
        ended.terminate()
        ended.wait()

        second = server.url_for_run()

        assert second
        assert server._process is not ended
        assert served_run._answers(second, 5.0) == server._process.pid
    finally:
        server.stop()
    assert first


def test_a_batched_cell_is_told_its_promote_url_with_its_client():
    from types import SimpleNamespace

    from strata.notebook.executor import CellExecutor

    executor = SimpleNamespace(
        served=object(),
        _cell_strata_url=lambda cell_id: "http://127.0.0.1:5",
        _unserved=lambda: "",
        _ambient_promote_url=lambda: "",
    )

    told = CellExecutor._cell_client(executor, "c1")

    assert told == {
        "strata_url": "http://127.0.0.1:5",
        "strata_unserved": "",
        "strata_promote_url": "",
    }


def test_a_local_cell_test_run_serves_its_upstreams(tmp_path: Path, capsys, stores):
    from strata.cli import main

    # The upstream calls the client; the tested cell reads a plain value it made (a
    # cell's tests cannot load a ``strata.put`` handle, which needs the client's module).
    keeps = KEEPS + "size = 3\n"
    nb = _build_notebook(
        tmp_path, cells=[("keep", keeps, None), ("double", "doubled = size * 2\n", None)]
    )
    (nb / "cells" / "double.test.py").write_text(
        "def test_doubled(cell):\n    assert cell.doubled == 6\n"
    )
    _mk_fake_venv(nb)

    code = main(["cell", "test", str(nb), "double", "--no-sync", "--format", "json"])

    assert code == 0, capsys.readouterr().out


def test_starting_the_server_takes_none_of_a_batchs_time(
    tmp_path: Path, monkeypatch, capsys, stores
):
    from strata.cli import main
    from strata.notebook import served_run

    real = served_run._started

    def slow(*args):
        time.sleep(4.5)
        return real(*args)

    monkeypatch.setattr(served_run, "_started", slow)
    # Each cell well within its 3 s; the two in one batch of 6 s, which the start's 4.5 s
    # would leave too little of for the second cell's 2.5 s. A batch past its deadline
    # dies, and Run All runs what it had not finished again: the cell would run twice.
    ran = tmp_path / "ran.txt"
    reads = (
        f"import time\nwith open({str(ran)!r}, 'a') as f:\n    f.write('ran\\n')\n"
        "time.sleep(2.5)\n" + READS
    )
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", reads, None)])
    _mk_fake_venv(nb)

    code = main(["run", str(nb), "--no-sync", "--format", "json", "--timeout", "3"])
    report = json.loads(capsys.readouterr().out)

    assert code == 0, [c.get("error") for c in report["cells"]]
    assert ran.read_text() == "ran\n"


def test_a_start_longer_than_the_batchs_deadline_does_not_end_the_batch(
    tmp_path: Path, monkeypatch, capsys, stores
):
    """The start runs in a thread that cannot be cancelled: the deadline is held off."""
    from strata.cli import main
    from strata.notebook import served_run

    real = served_run._started

    def slower_than_the_batch(*args):
        time.sleep(7)
        return real(*args)

    monkeypatch.setattr(served_run, "_started", slower_than_the_batch)
    nb = _build_notebook(tmp_path, cells=[("keep", KEEPS, None), ("read", READS, None)])
    _mk_fake_venv(nb)

    # A batch of two 3 s cells: 6 s, which the 7 s start alone outlasts.
    code, report = _run_json_with(main, nb, capsys, "--timeout", "3")

    assert code == 0, [c.get("error") for c in report["cells"]]


def _run_json_with(main, nb: Path, capsys, *args: str) -> tuple[int, dict]:
    code = main(["run", str(nb), "--no-sync", "--format", "json", *args])
    return code, json.loads(capsys.readouterr().out)


def test_a_health_check_that_names_no_pid_is_no_strata_server(monkeypatch):
    import io

    from strata.notebook import served_run

    class _Answer(io.BytesIO):
        status = 200

    monkeypatch.setattr(
        served_run.urllib.request, "urlopen", lambda *a, **k: _Answer(b'{"status": "ok"}')
    )

    assert served_run._answers("http://127.0.0.1:1", 1.0) is None


def test_the_run_serves_itself_once_the_configured_server_is_gone(monkeypatch):
    from strata.notebook import served_run

    answering = {"configured": True}
    monkeypatch.setattr(
        served_run, "_answers", lambda url, timeout: 4242 if answering["configured"] else None
    )
    started: list[int] = []

    def start(log):
        started.append(1)
        raise OSError("started")

    monkeypatch.setattr(served_run, "_start", start)
    server = served_run.RunServer()
    assert server.url_for_run() is None
    assert started == []

    answering["configured"] = False
    server.url_for_run()

    assert started == [1]


def test_a_stop_does_not_wait_out_a_start(monkeypatch):
    import subprocess
    import threading

    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: None)
    monkeypatch.setattr(
        served_run,
        "_start",
        lambda log: (
            subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"]),
            "http://127.0.0.1:1",
        ),
    )
    server = served_run.RunServer()
    starting = threading.Thread(target=server.url_for_run)
    starting.start()
    time.sleep(0.5)

    began = time.monotonic()
    server.stop()
    starting.join(timeout=30)

    assert not starting.is_alive()
    assert time.monotonic() - began < 15


def test_a_live_run_keeps_its_server_from_idling_out(monkeypatch):
    import threading

    from strata.notebook import served_run

    monkeypatch.setattr(served_run, "_KEEPALIVE_SECONDS", 0.05)
    asked: list[str] = []
    monkeypatch.setattr(served_run, "_answers", lambda url, timeout: asked.append(url))
    child = type("Child", (), {"poll": lambda self: None})()
    stopping = threading.Event()

    served_run._keep_alive(child, "http://127.0.0.1:5", stopping)
    time.sleep(0.4)
    stopping.set()

    assert len(asked) >= 3
