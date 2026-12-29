"""A project's scratchpad daemon: started once, found again, shared, stopped.

Each test starts real servers, so each stops what it started.
"""

from __future__ import annotations

import contextlib
import http.server
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from strata import scratch
from strata.cli import main


def test_the_first_call_starts_it_and_the_next_finds_it(project):
    first = scratch.ensure_daemon(project)
    assert list(first.setup_ms) == [
        "creating the scratchpad",
        "starting the scratchpad",
        "opening the scratchpad",
        "syncing the scratchpad's environment",
    ]

    again = scratch.ensure_daemon(project)
    assert (again.url, again.session_id, again.pid) == (first.url, first.session_id, first.pid)
    assert again.setup_ms == {}

    record = json.loads((project / ".strata-scratch" / ".strata" / "server.json").read_text())
    assert record["session_id"] == first.session_id
    assert record["anchor"] == str(project.resolve())
    # Ignored by the project's git without touching its .gitignore.
    assert (project / ".strata-scratch" / ".gitignore").read_text() == "*\n"
    assert not (project / ".gitignore").exists()
    # The scratchpad profile (only it sends instructions), on loopback.
    assert first.url.startswith("http://127.0.0.1:")
    initialized = httpx.post(
        f"{first.url}/mcp/",
        headers={"accept": "application/json, text/event-stream"},
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"},
            },
        },
    )
    assert "`run`" in _jsonrpc_result(initialized)["instructions"]


def _jsonrpc_result(response: httpx.Response) -> dict:
    """The result of a streamable-HTTP MCP response, JSON or one SSE event."""
    if response.headers["content-type"].startswith("application/json"):
        return response.json()["result"]
    (data,) = [line[5:] for line in response.text.splitlines() if line.startswith("data:")]
    return json.loads(data)["result"]


def test_two_clients_at_once_share_one_daemon(project):
    probe = (
        "import json, sys\n"
        "from pathlib import Path\n"
        "from strata.scratch import ensure_daemon\n"
        "d = ensure_daemon(Path(sys.argv[1]))\n"
        "print(json.dumps([d.pid, d.session_id]))\n"
    )
    clients = [
        subprocess.Popen(
            [sys.executable, "-c", probe, str(project)], stdout=subprocess.PIPE, text=True
        )
        for _ in range(2)
    ]
    seen = []
    for client in clients:
        out, _ = client.communicate(timeout=300)
        assert client.returncode == 0
        seen.append(tuple(json.loads(out)))
    for pid in {pid for pid, _ in seen}:
        # Started in the clients, so the fixture does not know them.
        os.kill(pid, signal.SIGTERM)
    assert seen[0] == seen[1]


def _started(daemon: scratch.Daemon) -> bool:
    """Whether this call started *daemon*, not found it running. Its pid does not say:
    Windows gives a new process the pid of one that just died."""
    return "starting the scratchpad" in daemon.setup_ms


def test_a_daemon_that_died_is_replaced(project):
    first = scratch.ensure_daemon(project)
    os.kill(first.pid, 9)

    second = scratch.ensure_daemon(project)
    assert _started(second)
    # The scratchpad was there already; only the server started again.
    assert "creating the scratchpad" not in second.setup_ms


def test_a_server_that_will_not_start_leaves_no_record(project, monkeypatch):
    monkeypatch.setattr(
        scratch, "_server_command", lambda: [sys.executable, "-c", "raise SystemExit(3)"]
    )
    # The error names the log that says why.
    with pytest.raises(scratch.ScratchError, match=r"exited while starting; see .*server\.log"):
        scratch.ensure_daemon(project)
    assert scratch.find_daemon(project) is None
    assert not (project / ".strata-scratch" / ".strata" / "server.json").exists()


@pytest.mark.skipif(sys.platform == "win32", reason="a process group is POSIX")
def test_a_failed_start_kills_what_the_server_started(project, monkeypatch):
    child_pid = project / "child.pid"
    server = (
        "import pathlib, subprocess, sys\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(600)'])\n"
        f"pathlib.Path({str(child_pid)!r}).write_text(str(child.pid))\n"
        "raise SystemExit(3)\n"
    )
    monkeypatch.setattr(scratch, "_server_command", lambda: [sys.executable, "-c", server])
    with pytest.raises(scratch.ScratchError, match="exited while starting"):
        scratch.ensure_daemon(project)
    pid = int(child_pid.read_text())
    try:
        # Orphaned, then reaped by init once killed: gone within a moment.
        deadline = time.monotonic() + 10
        while scratch._alive(pid) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert not scratch._alive(pid)
    finally:
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGKILL)


def test_open_has_the_setup_budget_and_its_failure_is_a_scratch_error(project, monkeypatch):
    # Open awaits the first sync, which on a cold uv cache outlasts any one request.
    timeouts = []

    def post(url, **kwargs):
        timeouts.append(kwargs["timeout"])
        raise httpx.ReadTimeout("slow sync")

    monkeypatch.setattr(scratch.httpx, "post", post)
    with pytest.raises(scratch.ScratchError, match="did not open it .*slow sync"):
        scratch.ensure_daemon(project)
    assert timeouts and timeouts[0] > 500
    assert scratch.find_daemon(project) is None


def test_a_daemon_another_version_started_is_replaced(project):
    first = scratch.ensure_daemon(project)
    record_path = project / ".strata-scratch" / ".strata" / "server.json"
    record = json.loads(record_path.read_text())
    record["version"] = "0.0.0"
    record_path.write_text(json.dumps(record))

    second = scratch.ensure_daemon(project)
    assert _started(second)
    # Stopped, not left beside the new one: one session writes the directory.
    assert scratch._health_pid(first.url) != first.pid
    assert json.loads(record_path.read_text())["version"] == second.version != "0.0.0"


def test_a_busy_daemon_another_version_started_is_kept_until_idle(project):
    first = scratch.ensure_daemon(project)
    record_path = project / ".strata-scratch" / ".strata" / "server.json"
    record = json.loads(record_path.read_text())
    record["version"] = "0.0.0"
    record_path.write_text(json.dumps(record))

    # A request still open on it: its body never comes.
    port = int(first.url.rsplit(":", 1)[1])
    with socket.create_connection(("127.0.0.1", port)) as held:
        held.sendall(
            b"POST /v1/notebooks/open HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            b"Content-Type: application/json\r\nContent-Length: 100\r\n\r\n"
        )
        deadline = time.monotonic() + 30
        while not scratch._busy(first.url):
            assert time.monotonic() < deadline, "a request still open is not busy"
            time.sleep(0.05)
        kept = scratch.ensure_daemon(project)
        assert (kept.pid, kept.version) == (first.pid, "0.0.0")
        assert scratch._health_pid(first.url) == first.pid

    deadline = time.monotonic() + 30
    while scratch._busy(first.url):
        assert time.monotonic() < deadline, "a request that ended is still busy"
        time.sleep(0.05)
    replaced = scratch.ensure_daemon(project)
    assert _started(replaced)
    assert scratch._health_pid(first.url) != first.pid


@pytest.mark.parametrize(
    "answer",
    [httpx.ReadTimeout("slow"), httpx.Response(404, request=httpx.Request("GET", "http://x"))],
)
def test_a_daemon_that_does_not_say_whether_it_is_busy_is_busy(monkeypatch, answer):
    def get(url, **kwargs):
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(scratch.httpx, "get", get)
    assert scratch._busy("http://127.0.0.1:9")


def test_the_daemon_keeps_the_personal_caches_and_none_of_the_callers_config(tmp_path, monkeypatch):
    for key in [k for k in os.environ if k.startswith("STRATA_") or k == "UV_LINK_MODE"]:
        monkeypatch.delenv(key)
    anchor = tmp_path / "project"
    (anchor / ".strata-scratch" / ".strata").mkdir(parents=True)
    seen = {}

    def run(command, **kwargs):
        seen.update(kwargs)
        return subprocess.CompletedProcess(command, 0, stdout="1\n")

    monkeypatch.setattr(scratch.subprocess, "run", run)
    scratch._spawn(anchor, 1)
    home = scratch.Path.home() / ".strata"
    # Not beside the storage dir, which is the project here.
    assert seen["env"]["STRATA_NOTEBOOK_MOUNT_CACHE_DIR"] == str(home / "mount_cache")
    assert seen["env"]["STRATA_NOTEBOOK_SHARED_ENV_DIR"] == str(home / "envs")
    # Its environment's files are the uv cache's own, not clones to be checked again.
    assert seen["env"]["UV_LINK_MODE"] == "hardlink"
    # Its pyproject.toml is the scratchpad's, wherever the client runs.
    assert seen["cwd"] == anchor / ".strata-scratch"
    if sys.platform != "win32":
        log = anchor / ".strata-scratch" / ".strata" / "server.log"
        assert log.stat().st_mode & 0o077 == 0

    monkeypatch.setenv("STRATA_NOTEBOOK_MOUNT_CACHE_DIR", str(tmp_path / "mine"))
    monkeypatch.setenv("UV_LINK_MODE", "copy")
    scratch._spawn(anchor, 1)
    assert seen["env"]["STRATA_NOTEBOOK_MOUNT_CACHE_DIR"] == str(tmp_path / "mine")
    assert seen["env"]["UV_LINK_MODE"] == "copy"


def test_the_pid_kept_for_a_daemon_is_the_servers_own(tmp_path, monkeypatch):
    """A Windows venv's python.exe is a launcher: its pid is not the server's, which
    outlives a kill of it for a moment, still holding its stores' files."""
    anchor = tmp_path / "project"
    (anchor / ".strata-scratch" / ".strata").mkdir(parents=True)
    # What it prints goes to its log.
    server = (
        "import os, sys, time\n"
        "print(os.getpid(), sys.prefix, sep='|', flush=True)\n"
        "time.sleep(120)\n"
    )
    monkeypatch.setattr(scratch, "_server_command", lambda: [sys.executable, "-c", server])

    pid = scratch._spawn(anchor, 1)
    try:
        log = scratch._log_path(anchor)
        deadline = time.monotonic() + 60
        while not (said := log.read_text()).endswith("\n"):
            assert time.monotonic() < deadline, "the server did not start"
            time.sleep(0.01)
        own, prefix = said.strip().split("|")

        assert int(own) == pid
        # Still this environment's interpreter.
        assert prefix == sys.prefix
    finally:
        scratch._kill(pid)


@pytest.mark.parametrize(
    ("platform", "command", "base", "started"),
    [
        ("win32", ["venv/python.exe", "-m", "strata"], "base/python.exe", "base/python.exe"),
        # No venv: the interpreter is the process already.
        ("win32", ["venv/python.exe", "-m", "strata"], "venv/python.exe", "venv/python.exe"),
        # Another program is started as it is.
        ("win32", ["other.exe", "-m", "strata"], "base/python.exe", "other.exe"),
        ("linux", ["venv/python.exe", "-m", "strata"], "base/python.exe", "venv/python.exe"),
    ],
)
def test_only_a_windows_venvs_interpreter_is_started_as_its_base(
    monkeypatch, platform, command, base, started
):
    monkeypatch.setattr(scratch.sys, "platform", platform)
    monkeypatch.setattr(scratch.sys, "executable", "venv/python.exe")
    monkeypatch.setattr(scratch.sys, "_base_executable", base)

    argv, venv = scratch._as_itself(command)

    assert argv == [started, "-m", "strata"]
    assert venv == ("venv/python.exe" if started != command[0] else "")


_HOLDS_A_STORE = """
import os, sqlite3, sys, time
held = [sqlite3.connect(sys.argv[1]) for _ in range(3)]
held[0].execute("PRAGMA journal_mode=WAL")
held[0].execute("create table if not exists t(a)")
held[0].commit()
for conn in held[1:]:
    conn.execute("select count(*) from t").fetchall()
# The more it holds, the longer its exit takes.
ballast = bytearray(200 << 20)
print(os.getpid(), flush=True)
time.sleep(120)
"""


@pytest.mark.skipif(sys.platform != "win32", reason="its exit code is set before its files close")
def test_a_killed_process_no_longer_alive_has_let_go_of_its_files(tmp_path):
    """Opening its store in that moment was a disk I/O error."""
    import sqlite3

    for index in range(15):
        store = tmp_path / f"{index}.sqlite"
        with subprocess.Popen(
            [sys.executable, "-c", _HOLDS_A_STORE, str(store)], stdout=subprocess.PIPE, text=True
        ) as holder:
            # Its own pid: the one started may be a launcher's.
            pid = int(holder.stdout.readline())
            os.kill(pid, signal.SIGTERM)
            deadline = time.monotonic() + 60
            while scratch._alive(pid):
                assert time.monotonic() < deadline, "the process did not exit"

            with contextlib.closing(sqlite3.connect(store)) as conn:
                conn.execute("PRAGMA journal_mode=WAL")
                assert conn.execute("select count(*) from t").fetchall() == [(0,)]


@pytest.mark.skipif(sys.platform != "win32", reason="only Windows reuses a pid at once")
def test_a_process_that_took_a_dead_daemons_pid_is_not_killed(monkeypatch):
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    try:
        # As a daemon that had the pid before this process did.
        monkeypatch.setitem(scratch._created, other.pid, 1)
        scratch._kill(other.pid)
        with pytest.raises(subprocess.TimeoutExpired):
            other.wait(2)

        scratch._note(other.pid)
        scratch._kill(other.pid)
        assert other.wait(30) == signal.SIGTERM
    finally:
        other.kill()
        other.wait()


@pytest.mark.skipif(sys.platform == "win32", reason="os.kill(pid, 0) is POSIX's probe")
def test_another_users_process_is_alive(monkeypatch):
    def kill(pid, sig):
        raise PermissionError

    monkeypatch.setattr(scratch.os, "kill", kill)
    assert scratch._alive(1)


def test_the_cli_starts_shows_and_stops_it(project, capsys):
    assert main(["scratch", "status", "--root", str(project)]) == 1
    assert "no scratchpad daemon" in capsys.readouterr().out

    assert main(["scratch", "start", "--root", str(project)]) == 0
    started = json.loads(capsys.readouterr().out)
    assert main(["scratch", "status", "--root", str(project)]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert (shown["pid"], shown["session_id"]) == (started["pid"], started["session_id"])

    assert main(["scratch", "stop", "--root", str(project)]) == 0
    assert capsys.readouterr().out.strip() == "stopped"
    assert scratch.find_daemon(project.resolve()) is None


def test_the_cli_says_when_another_versions_daemon_was_kept(project, monkeypatch, capsys):
    kept = scratch.Daemon(url="http://127.0.0.1:9", session_id="s", pid=1, version="0.0.0")
    monkeypatch.setattr(scratch, "ensure_daemon", lambda root, progress: kept)
    assert main(["scratch", "start", "--root", str(project)]) == 0
    assert "runs Strata 0.0.0" in capsys.readouterr().err


def _served(project, **over):
    state = project / ".strata-scratch" / ".strata"
    state.mkdir(parents=True)
    record = {
        "url": "http://127.0.0.1:9",
        "pid": os.getpid(),
        "session_id": "s",
        "version": "0",
        "anchor": str(project),
        **over,
    }
    (state / "server.json").write_text(json.dumps(record))


def test_a_daemon_too_busy_to_answer_is_not_replaced(project, monkeypatch):
    _served(project, pid=os.getpid())

    def slow(url, **kwargs):
        raise httpx.ReadTimeout("busy")

    monkeypatch.setattr(scratch.httpx, "get", slow)
    started = []
    monkeypatch.setattr(
        scratch, "_spawn", lambda anchor, port, python=None: started.append(port) or 1
    )
    # Alive and slow: a second daemon would write the directory beside it.
    with pytest.raises(scratch.NotAnswering, match=rf"pid {os.getpid()}\) is not answering"):
        scratch.ensure_daemon(project)
    assert started == []


def test_a_daemon_dying_as_it_is_asked_is_replaced(project, monkeypatch):
    """Killed a moment ago: its connections reset while its process still exists."""
    _served(project, pid=12345)

    def reset(url, **kwargs):
        raise httpx.ReadError("connection reset by peer")

    checks = iter([True, True, False])
    monkeypatch.setattr(scratch.httpx, "get", reset)
    monkeypatch.setattr(scratch, "_alive", lambda pid: next(checks))
    assert scratch.find_daemon(project) is None


def _stopping(monkeypatch, alive, timeout: float = 30.0) -> None:
    monkeypatch.setattr(scratch, "_health_pid", lambda url: None)
    monkeypatch.setattr(scratch, "_alive", alive)
    monkeypatch.setattr(scratch.os, "kill", lambda pid, sig: None)
    daemon = scratch.Daemon(url="http://127.0.0.1:1", session_id="s", pid=12345)
    scratch._stop(daemon, timeout)


def test_a_stop_waits_for_the_process_not_only_its_port(monkeypatch):
    """Its port closes before it has closed its sessions and let go of their stores."""
    checks = iter([True, True, False])
    seen: list[bool] = []

    def alive(pid):
        seen.append(next(checks))
        return seen[-1]

    _stopping(monkeypatch, alive)

    assert seen == [True, True, False]


def test_a_process_that_outlasts_the_stop_is_an_error(monkeypatch):
    with pytest.raises(scratch.ScratchError, match="did not stop"):
        _stopping(monkeypatch, lambda pid: True, timeout=0.1)


@pytest.mark.skipif(
    sys.platform != "linux" or not Path("/proc/self/stat").exists(),
    reason="a zombie is read from /proc",
)
def test_a_zombie_is_not_alive():
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    stat = Path(f"/proc/{child.pid}/stat")
    try:
        # Exited, not reaped: os.kill(pid, 0) still finds it.
        deadline = time.monotonic() + 60
        while stat.read_bytes().rpartition(b")")[2].split()[0] != b"Z":
            assert time.monotonic() < deadline, "the child did not exit"
            time.sleep(0.01)
        os.kill(child.pid, 0)
        assert not scratch._alive(child.pid)
    finally:
        child.wait()


class _Proc:
    """``Path`` as ``_alive`` sees it: what a read of a process's stat gives."""

    stat: bytes | Exception = b""

    def __init__(self, path: str) -> None:
        self.path = path

    def read_bytes(self) -> bytes:
        if isinstance(self.stat, Exception):
            raise self.stat
        return self.stat


@pytest.mark.parametrize(
    ("stat", "alive"),
    [
        # What /proc cannot show leaves os.kill's answer: reaped meanwhile, hidden, absent.
        (ProcessLookupError("reaped"), True),
        (FileNotFoundError("hidepid=2, or no /proc"), True),
        (PermissionError("hidepid=1"), True),
        (OSError("a sandbox's /proc"), True),
        (b"", True),
        (b"1 (a) b) S 0", True),
        (b"1 (\xe2\x82) S 0", True),
        (b"1 (\xe2\x82) Z 0", False),
        (b"1 (py) Z 0", False),
        (b"1 (py) X 0", False),
        (b"1 (py) x 0", False),
    ],
)
def test_a_linux_process_is_alive_unless_its_stat_shows_it_dead(monkeypatch, stat, alive):
    monkeypatch.setattr(scratch.sys, "platform", "linux")
    monkeypatch.setattr(scratch.os, "kill", lambda pid, sig: None)
    monkeypatch.setattr(_Proc, "stat", stat)
    monkeypatch.setattr(scratch, "Path", _Proc)

    assert scratch._alive(12345) is alive


def test_a_copy_of_a_served_directory_is_not_served(project, tmp_path, monkeypatch):
    """Its record came along, but that daemon holds the original, not the copy."""
    _served(project, anchor=str(tmp_path / "original"))

    def asked(url, **kwargs):
        raise AssertionError("asked the original's daemon")

    monkeypatch.setattr(scratch.httpx, "get", asked)
    assert scratch.find_daemon(project) is None


def test_a_daemon_answering_with_an_error_may_still_hold_the_session(project, monkeypatch):
    _served(project)
    monkeypatch.setattr(
        scratch.httpx,
        "get",
        lambda url, **kwargs: httpx.Response(500, request=httpx.Request("GET", url)),
    )
    monkeypatch.setattr(scratch, "_DYING_GRACE", 0.1)
    # Not taken for gone: the files would be edited behind its session.
    with pytest.raises(scratch.ScratchError, match="is not answering"):
        scratch.find_daemon(project)


def test_a_launch_that_fails_is_a_scratch_error(project, monkeypatch):
    def run(command, **kwargs):
        raise OSError("no such interpreter")

    monkeypatch.setattr(scratch.subprocess, "run", run)
    with pytest.raises(scratch.ScratchError, match="could not be launched: no such interpreter"):
        scratch.ensure_daemon(project)


def test_status_of_a_daemon_not_answering_is_an_error(project, monkeypatch, capsys):
    def busy(anchor):
        raise scratch.ScratchError("the scratchpad's server (pid 1) is not answering")

    monkeypatch.setattr(scratch, "find_daemon", busy)
    assert main(["scratch", "status", "--root", str(project)]) == 2
    assert "not answering" in capsys.readouterr().err


def test_the_scratchpad_keeps_every_value(project):
    from strata.notebook.parser import parse_notebook

    scratch._scaffold(project)
    assert parse_notebook(scratch.scratch_dir(project)).scratchpad


@pytest.fixture
def taken_port():
    """A port another Strata server holds: its ``/health`` names its own pid."""

    class Health(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"status": "ok", "pid": os.getpid()}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Health)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    yield server.server_address[1]
    server.shutdown()
    server.server_close()
    thread.join()


def _spawned(monkeypatch) -> list[int]:
    pids: list[int] = []
    spawn = scratch._spawn

    def recorded(anchor, port, python=None):
        pids.append(spawn(anchor, port, python))
        return pids[-1]

    monkeypatch.setattr(scratch, "_spawn", recorded)
    return pids


def _gone(pid: int) -> bool:
    deadline = time.monotonic() + 30
    while scratch._alive(pid):
        if time.monotonic() > deadline:
            return False
        time.sleep(0.05)
    return True


def test_a_port_taken_before_the_daemon_binds_it_is_given_up_for_another(
    project, monkeypatch, taken_port
):
    """Another process can take the port between ``_free_port`` and the daemon's bind;
    the setup then opened the scratchpad on that server, and failed."""
    ports = iter([taken_port])
    free_port = scratch._free_port
    monkeypatch.setattr(scratch, "_free_port", lambda: next(ports, None) or free_port())
    spawned = _spawned(monkeypatch)

    daemon = scratch.ensure_daemon(project)

    assert daemon.url != f"http://127.0.0.1:{taken_port}"
    assert spawned == [spawned[0], daemon.pid]
    assert scratch._health_pid(daemon.url) == daemon.pid
    # The daemon given the taken port is not left running beside the one recorded.
    assert _gone(spawned[0])


def test_a_port_held_by_what_answers_no_http_is_given_up_for_another(project, monkeypatch):
    """Its daemon's bind fails and it exits, with nothing answering its health check."""
    with socket.create_server(("127.0.0.1", 0)) as held:
        ports = iter([held.getsockname()[1]])
        free_port = scratch._free_port
        monkeypatch.setattr(scratch, "_free_port", lambda: next(ports, None) or free_port())
        spawned = _spawned(monkeypatch)

        daemon = scratch.ensure_daemon(project)

    assert spawned == [spawned[0], daemon.pid]
    assert scratch._health_pid(daemon.url) == daemon.pid


@pytest.mark.parametrize(
    ("answer", "pid"),
    [
        (httpx.Response(200, json={"status": "ok", "pid": 41}), 41),
        # Healthy, naming no pid: another server, or a daemon from an older install.
        (httpx.Response(200, json={"status": "ok"}), 0),
        (httpx.Response(200, text="<html>ok</html>"), 0),
        # Not healthy: perhaps the daemon itself, not up yet; waited on, not given up.
        (httpx.Response(503, json={"status": "starting"}), None),
    ],
)
def test_what_a_health_answer_names(monkeypatch, answer, pid):
    monkeypatch.setattr(scratch.httpx, "get", lambda url, **kwargs: answer)

    assert scratch._health_pid("http://127.0.0.1:1") == pid


def test_a_port_taken_every_time_fails_the_setup_and_ends_each_daemon(
    project, monkeypatch, taken_port
):
    monkeypatch.setattr(scratch, "_free_port", lambda: taken_port)
    spawned = _spawned(monkeypatch)

    with pytest.raises(scratch.ScratchError, match="took the scratchpad's port 3 times"):
        scratch.ensure_daemon(project)

    assert len(spawned) == 3
    assert all(_gone(pid) for pid in spawned)
    assert scratch.find_daemon(project) is None


def test_a_stop_does_not_wait_on_another_server_at_its_port(monkeypatch, taken_port):
    """Its port given to another server once it exited: the stop is done, not timed out."""
    monkeypatch.setattr(scratch, "_alive", lambda pid: False)
    monkeypatch.setattr(scratch.os, "kill", lambda pid, sig: None)
    daemon = scratch.Daemon(url=f"http://127.0.0.1:{taken_port}", session_id="s", pid=12345)

    scratch._stop(daemon, timeout=1.0)


@pytest.mark.parametrize(
    ("job", "state"),
    [(None, "ready"), ({"status": "completed"}, "ready"), ({"status": "running"}, "pending")],
)
def test_an_environment_is_ready_once_its_job_ends(monkeypatch, job, state):
    """The state says ready first, and a run in between was refused."""
    answer = {"environment": {"sync_state": "ready"}, "environment_job": job}
    monkeypatch.setattr(
        scratch.httpx,
        "get",
        lambda url, **kwargs: httpx.Response(200, json=answer, request=httpx.Request("GET", url)),
    )
    assert scratch._environment("http://x", "s") == state
