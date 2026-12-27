"""A remote run whose result never came back: its worker keeps the run's ``# @output_dir``
files, and the server keeps them as the run's failed versions when it can ask again."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from strata.notebook import left_runs
from strata.notebook.executor import CellExecutor
from strata.notebook.models import WorkerBackendType, WorkerSpec
from strata.notebook.output_dirs import OUTPUT_DIRS
from strata.notebook.parser import parse_notebook
from strata.notebook.remote_executor import NOTEBOOK_EXECUTOR_PROTOCOL_VERSION, RUN_INFO, runs_root
from strata.notebook.run_dirs import HeldRun, dead_run
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

FOLDER_CELL = "# @worker remote\n# @output_dir ckpt\n"


def _session(tmp_path: Path, source: str, url: str) -> NotebookSession:
    nb = create_notebook(tmp_path, "Lost runs")
    add_cell_to_notebook(nb, "w", None)
    write_cell(nb, "w", source)
    session = NotebookSession(parse_notebook(nb), nb)
    session.refresh_environment_runtime()
    session.notebook_state.workers = [
        WorkerSpec(
            name="remote", backend=WorkerBackendType.EXECUTOR, runtime_id="r", config={"url": url}
        )
    ]
    return session


def _manifest(session: NotebookSession) -> tuple[dict, str]:
    manager = session.get_artifact_manager()
    store = manager.artifact_store
    # The first version: a failed one is never the latest.
    artifact = store.get_artifact(manager.cell_artifact_id("w", "ckpt"), 1)
    return json.loads(store.read_blob(artifact.id, artifact.version)), artifact.state


def _start_run(info: dict, files: dict[str, bytes]) -> HeldRun:
    """A run on this machine's worker, still live."""
    run = HeldRun(runs_root())
    (run.path / RUN_INFO).write_text(json.dumps(info), encoding="utf-8")
    for rel, data in files.items():
        path = run.path / "output_dirs" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    return run


def _leave_run(info: dict, files: dict[str, bytes]) -> HeldRun:
    """A run on this machine's worker that gave its result to no one."""
    run = _start_run(info, files)
    run.leave()
    return run


def _record(build_id: str, *, worker: str = "remote", source: str = FOLDER_CELL) -> tuple:
    return build_id, left_runs.RemoteRun(
        worker=worker,
        cell_id="w",
        folders=["ckpt"],
        source=source,
        provenance_hash="prov",
        env_hash="env",
        input_versions={},
    )


def _track(session: NotebookSession, *records: tuple) -> None:
    left_runs._update(session.path, lambda r: r.update(dict(records)))


class TestRunDirectories:
    def test_a_left_run_is_dead_and_keeps_its_files(self, tmp_path):
        run = HeldRun(tmp_path)
        (run.path / "f.bin").write_bytes(b"x")
        with dead_run(tmp_path, run.name) as live:
            assert live is None

        run.leave()

        with dead_run(tmp_path, run.name) as dead:
            assert dead == run.path
        assert (run.path / "f.bin").read_bytes() == b"x"

    def test_a_run_that_ends_unreturned_leaves_its_folders_and_not_its_inputs(self):
        """It may stay for days, and any cell on the machine can read it."""
        from strata.notebook.remote_executor import _end_unreturned

        run = _start_run(
            {"build_id": "b", "notebook_id": "nb", "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        (run.path / "input.arrow").write_bytes(b"an input")
        (run.path / "data.dir").mkdir()
        (run.path / "data.dir" / "part").write_bytes(b"an input")

        _end_unreturned(run)

        assert {path.name for path in run.path.iterdir()} == {RUN_INFO, OUTPUT_DIRS}
        assert (run.path / OUTPUT_DIRS / "ckpt" / "e0.bin").read_bytes() == b"0"

    def test_a_look_at_a_left_run_waits_for_another_not_takes_it_for_live(self, tmp_path):
        """A listing while a file is read: the run is still dead, not live."""
        from strata.notebook.remote_executor import left_runs as worker_left_runs

        run = _leave_run(
            {"build_id": "b", "notebook_id": "nb", "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        reading = threading.Event()
        release = threading.Event()

        def read() -> None:
            with dead_run(runs_root(), run.name):
                reading.set()
                release.wait(5)

        reader = threading.Thread(target=read)
        reader.start()
        reading.wait(5)
        threading.Timer(0.2, release.set).start()
        found, live = worker_left_runs(runs_root())
        reader.join()

        assert ([r["id"] for r in found], live) == ([run.name], set())

    @pytest.mark.skipif(os.name == "nt", reason="POSIX modes")
    def test_a_runs_locks_are_the_servers_alone(self, tmp_path):
        """A harness user that reaches the parent (``SharedInputs``) learns a run's name from
        its links: a lock it could open, it could hold, and its run would never be swept."""
        run = HeldRun(tmp_path)
        run.leave()
        with dead_run(tmp_path, run.name) as dead:
            assert dead == run.path
            modes = {
                path.name: stat.S_IMODE(path.stat().st_mode) for path in tmp_path.glob("*.lock")
            }

        assert modes == {f"{run.name}.lock": 0o600, f"{run.name}.use.lock": 0o600}

    def test_a_removed_run_leaves_nothing(self, tmp_path):
        run = HeldRun(tmp_path)
        (run.path / "f.bin").write_bytes(b"x")

        run.remove()

        assert list(tmp_path.iterdir()) == []


class TestTheWorker:
    def test_a_run_whose_caller_left_keeps_its_folder(self, notebook_executor_server):
        base = notebook_executor_server["base_url"]
        metadata = {
            "protocol_version": NOTEBOOK_EXECUTOR_PROTOCOL_VERSION,
            "source": "# @output_dir ckpt\nimport time\n"
            "(ckpt / 'e0.bin').write_bytes(b'0' * 9)\ntime.sleep(2)\n",
            "timeout_seconds": 30.0,
            "inputs": {},
            "mounts": [],
            "env": {},
            "build_id": "b1",
            "notebook_id": "nb",
            "cell_id": "w",
        }
        with pytest.raises(httpx.ReadTimeout):
            httpx.post(
                notebook_executor_server["notebook_execute_url"],
                files={"metadata": ("metadata.json", json.dumps(metadata), "application/json")},
                timeout=httpx.Timeout(10.0, read=0.5),
            )

        deadline = time.monotonic() + 20.0
        listed: list = []
        while not listed and time.monotonic() < deadline:
            listed = httpx.get(f"{base}/v1/left-runs").json()["runs"]
            time.sleep(0.1)

        (run,) = listed
        assert {k: run[k] for k in ("build_id", "notebook_id", "cell_id", "folders")} == {
            "build_id": "b1",
            "notebook_id": "nb",
            "cell_id": "w",
            "folders": {"ckpt": [{"path": "e0.bin", "size": 9}]},
        }
        served = httpx.get(f"{base}/v1/left-runs/{run['id']}/files/ckpt/e0.bin")
        assert served.content == b"0" * 9
        removed = httpx.delete(f"{base}/v1/left-runs/{run['id']}")
        assert removed.json() == {"removed": True}
        assert httpx.get(f"{base}/v1/left-runs").json()["runs"] == []
        assert list(runs_root().iterdir()) == []

    def test_a_left_run_with_no_files_is_removed_when_listed(self, notebook_executor_server):
        run = _leave_run({"build_id": "b", "notebook_id": "nb", "cell_id": "w"}, {})

        listing = httpx.get(f"{notebook_executor_server['base_url']}/v1/left-runs").json()

        assert listing["runs"] == []
        assert not run.path.exists()

    @pytest.mark.parametrize(
        "rel", ["ckpt/..%2F..%2Frun.json", "ckpt/link.bin", "ckpt/a%2F..%2Fe0.bin"]
    )
    def test_only_a_left_runs_own_files_are_served(self, notebook_executor_server, rel):
        run = _leave_run(
            {"build_id": "b", "notebook_id": "nb", "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        if sys.platform != "win32":
            (run.path / "output_dirs" / "ckpt" / "link.bin").symlink_to(run.path / RUN_INFO)
        base = notebook_executor_server["base_url"]

        served = httpx.get(f"{base}/v1/left-runs/{run.name}/files/{rel}")

        assert served.status_code == 404
        (listed,) = httpx.get(f"{base}/v1/left-runs").json()["runs"]
        assert listed["folders"] == {"ckpt": [{"path": "e0.bin", "size": 1}]}

    def test_a_run_id_names_a_run_directory_only(self, notebook_executor_server):
        """``..`` would be the directory the runs are kept in."""
        secret = runs_root().parent / "output_dirs" / "ckpt" / "secret.bin"
        secret.parent.mkdir(parents=True)
        secret.write_bytes(b"s")
        base = notebook_executor_server["base_url"]

        served = httpx.get(f"{base}/v1/left-runs/%2E%2E/files/ckpt/secret.bin")
        removed = httpx.delete(f"{base}/v1/left-runs/%2E%2E")

        assert (served.status_code, removed.status_code) == (404, 404)
        assert secret.exists()


class TestCollecting:
    async def test_a_timed_out_run_on_a_direct_worker_keeps_its_folder(
        self, tmp_path, notebook_executor_server
    ):
        """The worker answers 408 with no bundle; the server asks for what it kept."""
        source = FOLDER_CELL + (
            "# @timeout 2\nimport time\n(ckpt / 'e0.bin').write_bytes(b'0' * 9)\ntime.sleep(60)\n"
        )
        session = _session(tmp_path, source, notebook_executor_server["execute_url"])

        result = await CellExecutor(session).execute_cell("w", source)
        left_runs.settle()

        assert result.remote_error_code == "TIMEOUT", result.error
        manifest, state = _manifest(session)
        assert state == "failed"
        assert manifest["files"]["e0.bin"]["sha256"] == hashlib.sha256(b"0" * 9).hexdigest()
        assert left_runs.read(session.path) == {}
        assert list(runs_root().iterdir()) == []

    async def test_a_run_is_recorded_until_its_result_arrives(
        self, tmp_path, notebook_executor_server
    ):
        session = _session(tmp_path, "", notebook_executor_server["execute_url"])
        records = left_runs.records_path(session.path)
        source = FOLDER_CELL + (
            "import json, pathlib\n"
            f"recorded = list(json.loads(pathlib.Path({str(records)!r}).read_text()))\n"
        )

        result = await CellExecutor(session).execute_cell("w", source)

        assert result.success, result.error
        (recorded,) = result.outputs["recorded"]["preview"]
        assert recorded.startswith("nbbuild-")
        assert result.remote_build_id is None  # shown only where it names a build row
        assert left_runs.read(session.path) == {}

    async def test_collecting_keeps_what_this_directory_recorded(
        self, tmp_path, notebook_executor_server
    ):
        """A run of this notebook it did not record (a copy's; one whose result arrived as
        the worker gave up on it) is left for the worker to remove in time."""
        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        ours = session.notebook_state.id
        kept = _leave_run(
            {"build_id": "kept", "notebook_id": ours, "cell_id": "w"},
            {"ckpt/e0.bin": b"0" * 9, "ckpt/deep/e1.bin": b"1", "undeclared/x.bin": b"x"},
        )
        unrecorded = _leave_run(
            {"build_id": "unrecorded", "notebook_id": ours, "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        theirs = _leave_run(
            {"build_id": "theirs", "notebook_id": "another", "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        _track(session, _record("kept"), _record("gone"), _record("elsewhere", worker="other"))
        spec = session.notebook_state.workers[0]

        recovered = CellExecutor(session).collect_left_runs(spec)

        assert recovered == [left_runs.Recovered(build_id="kept", cell_id="w", folders={"ckpt": 2})]
        manifest, state = _manifest(session)
        assert state == "failed"
        assert sorted(manifest["files"]) == ["deep/e1.bin", "e0.bin"]
        assert sorted(left_runs.read(session.path)) == ["elsewhere"]
        assert not kept.path.exists()
        assert unrecorded.path.exists()
        assert theirs.path.exists()

    def test_a_run_still_going_stays_recorded(self, tmp_path, monkeypatch):
        """On the worker (``running``) or awaited by this process: not gone."""
        nb = tmp_path / "nb"
        nb.mkdir()
        left_runs._update(nb, lambda r: r.update(dict([_record(b) for b in "abc"])))
        monkeypatch.setattr(left_runs, "_dispatching", {"b"})

        left_runs._collect_listed(
            None, nb, "nb", "remote", "", None, None, {"runs": [], "running": ["a"]}
        )

        assert sorted(left_runs.read(nb)) == ["a", "b"]

    async def test_adding_the_ssh_worker_again_collects(
        self, tmp_path, monkeypatch, notebook_executor_server
    ):
        from strata.notebook.mcp_server import _connect_ssh_worker
        from strata.notebook.remote_worker_supervisor import TunnelRecord
        from strata.notebook.session import SessionManager
        from tests.notebook.test_ssh_worker_service import FakeSupervisor

        class Supervisor(FakeSupervisor):
            def establish(self, name, ssh_target, **kwargs):
                record = super().establish(name, ssh_target, **kwargs)
                url = notebook_executor_server["execute_url"]
                return TunnelRecord(**{**record.__dict__, "executor_url": url})

        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        session.notebook_state.workers = []
        sm = SessionManager()
        sm._sessions[session.id] = session
        monkeypatch.setattr("strata.notebook.routes.get_worker_supervisor", Supervisor)

        async def no_sync(*_args):
            return None

        monkeypatch.setattr("strata.notebook.ws.broadcast_notebook_sync", no_sync)
        _leave_run(
            {"build_id": "kept", "notebook_id": session.notebook_state.id, "cell_id": "w"},
            {"ckpt/e0.bin": b"0"},
        )
        _track(session, _record("kept", worker="gpu-box"))

        result = await _connect_ssh_worker(sm, session.id, "user@gpu-box")

        assert result["recovered"] == [{"build_id": "kept", "cell_id": "w", "folders": {"ckpt": 1}}]
        assert _manifest(session)[1] == "failed"

    async def test_adding_the_ssh_worker_connects_whatever_collecting_finds(
        self, tmp_path, monkeypatch, notebook_executor_server
    ):
        from strata.notebook.mcp_server import _connect_ssh_worker
        from strata.notebook.session import SessionManager
        from tests.notebook.test_ssh_worker_service import FakeSupervisor

        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        session.notebook_state.workers = []
        sm = SessionManager()
        sm._sessions[session.id] = session
        monkeypatch.setattr("strata.notebook.routes.get_worker_supervisor", FakeSupervisor)

        async def no_sync(*_args):
            return None

        def broken(*_args, **_kwargs):
            raise ValueError("not JSON")

        monkeypatch.setattr("strata.notebook.ws.broadcast_notebook_sync", no_sync)
        monkeypatch.setattr(CellExecutor, "collect_left_runs", broken)

        result = await _connect_ssh_worker(sm, session.id, "user@gpu-box")

        assert result["recovered"] == []
        assert [w.name for w in session.notebook_state.workers] == ["gpu-box"]


class TestWhatTheWorkerKeeps:
    def test_a_live_run_is_running_and_none_of_its_files_is_served(self, notebook_executor_server):
        """A run packing or sending its result is not left yet, whatever ``in_flight`` says."""
        base = notebook_executor_server["base_url"]
        run = _start_run(
            {"build_id": "live", "notebook_id": "nb", "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        try:
            listing = httpx.get(f"{base}/v1/left-runs").json()
            served = httpx.get(f"{base}/v1/left-runs/{run.name}/files/ckpt/e0.bin")
            removed = httpx.delete(f"{base}/v1/left-runs/{run.name}").json()
        finally:
            run.remove()

        assert listing == {"runs": [], "running": ["live"]}
        assert served.status_code == 404
        assert removed == {"removed": False}

    @pytest.mark.parametrize(
        ("notebook_id", "started_days", "written_days", "kept"),
        [
            ("nb", 0, 0, True),
            (None, 0, 0, False),
            ("nb", 9, 8, False),
            ("nb", 9, 0, True),
        ],
        ids=["collectable", "no-notebook", "expired", "a-long-run-just-left"],
    )
    def test_a_left_run_no_server_can_collect_is_removed(
        self, notebook_executor_server, notebook_id, started_days, written_days, kept
    ):
        """Expiry runs from the run's last write, not its start."""
        run = _leave_run(
            {"build_id": "b", "notebook_id": notebook_id, "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
        )
        started = time.time() - started_days * 24 * 3600
        written = time.time() - written_days * 24 * 3600
        os.utime(run.path / RUN_INFO, (started, started))
        for path in (run.path / OUTPUT_DIRS).rglob("*"):
            os.utime(path, (written, written))

        listing = httpx.get(f"{notebook_executor_server['base_url']}/v1/left-runs").json()

        assert [r["id"] for r in listing["runs"]] == ([run.name] if kept else [])
        assert run.path.exists() is kept

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX modes")
    def test_the_runs_directory_is_this_users_own(self, tmp_path, monkeypatch):
        import tempfile

        monkeypatch.delenv("STRATA_WORKER_RUNS_DIR")
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        default = tmp_path / f"strata-worker-runs-{os.getuid()}"
        assert runs_root() == default

        default.chmod(0o755)  # a configured one, made by hand
        assert runs_root() == default
        assert stat.S_IMODE(default.stat().st_mode) == 0o700

        default.rmdir()
        default.write_text("")  # another user's, or anything but a directory
        with pytest.raises(RuntimeError, match="this user's own"):
            runs_root()


class TestCollectingSafely:
    def test_a_worker_whose_tunnel_reaches_another_process_is_not_asked(
        self, tmp_path, notebook_executor_server
    ):
        from strata.notebook.worker_secrets import (
            clear_runtime_worker_token,
            withhold_runtime_worker_token,
        )

        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        kept = _leave_run(
            {"build_id": "kept", "notebook_id": session.notebook_state.id, "cell_id": "w"},
            {"ckpt/e0.bin": b"0"},
        )
        _track(session, _record("kept"))
        withhold_runtime_worker_token("remote")
        try:
            found = CellExecutor(session).collect_left_runs(session.notebook_state.workers[0])
        finally:
            clear_runtime_worker_token("remote")

        assert found is None
        assert kept.path.exists()
        assert list(left_runs.read(session.path)) == ["kept"]

    def test_a_collection_waits_for_one_underway(
        self, tmp_path, monkeypatch, notebook_executor_server
    ):
        import filelock

        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        _leave_run(
            {"build_id": "kept", "notebook_id": session.notebook_state.id, "cell_id": "w"},
            {"ckpt/e0.bin": b"0"},
        )
        _track(session, _record("kept"))
        spec = session.notebook_state.workers[0]
        records = left_runs.records_path(session.path)
        underway = filelock.FileLock(records.with_name(records.name + ".collect.lock"))
        refused = threading.Event()

        class Watched(filelock.FileLock):
            def _acquire(self) -> None:
                super()._acquire()
                if not self.is_locked:
                    refused.set()

        monkeypatch.setattr(left_runs.filelock, "FileLock", Watched)
        found: list = []

        with underway:
            impatient = CellExecutor(session).collect_left_runs(spec, wait=0)
            refused.clear()
            waiting = threading.Thread(
                target=lambda: found.append(CellExecutor(session).collect_left_runs(spec))
            )
            waiting.start()
            assert refused.wait(timeout=30)  # it found the lock held, and goes on trying
        waiting.join(timeout=60)

        assert impatient is None
        assert found == [[left_runs.Recovered(build_id="kept", cell_id="w", folders={"ckpt": 1})]]

    def test_a_run_still_ending_on_its_worker_is_waited_for(
        self, tmp_path, monkeypatch, notebook_executor_server
    ):
        """Failed here, it may still be killed or packed there: not left until it ends."""
        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        run = _start_run(
            {"build_id": "ending", "notebook_id": session.notebook_state.id, "cell_id": "w"},
            {"ckpt/e0.bin": b"0"},
        )
        _track(session, _record("ending"))
        listing = left_runs._listing
        listed: list[list[str]] = []

        def then_it_ends(*args):
            answer = listing(*args)
            listed.append(answer["running"])
            run.leave()
            return answer

        monkeypatch.setattr(left_runs, "_listing", then_it_ends)
        monkeypatch.setattr(left_runs, "_ENDING_POLL_SECONDS", 0.0)
        spec = session.notebook_state.workers[0]

        recovered = CellExecutor(session).collect_left_runs(spec, ending="ending")

        assert listed == [["ending"], []]
        assert recovered == [
            left_runs.Recovered(build_id="ending", cell_id="w", folders={"ckpt": 1})
        ]

    async def test_a_lost_signed_run_is_kept_once(
        self, tmp_path, monkeypatch, notebook_executor_server, notebook_personal_server
    ):
        """Its uploads and its worker's copy are the same files: one failed version."""
        monkeypatch.setenv("STRATA_WORKER_OUTPUT_DIR_POLL_SECONDS", "0.1")
        source = FOLDER_CELL + (
            "# @timeout 3\nimport time\n(ckpt / 'e0.bin').write_bytes(b'0' * 9)\ntime.sleep(60)\n"
        )
        session = _session(tmp_path, source, notebook_executor_server["execute_url"])
        session.notebook_state.workers[0].config.transport = "signed"
        session.notebook_state.workers[0].config.strata_url = notebook_personal_server["base_url"]

        result = await CellExecutor(session).execute_cell("w", source)
        left_runs.settle()

        assert not result.success
        manifest, state = _manifest(session)
        assert state == "failed"
        assert list(manifest["files"]) == ["e0.bin"]
        manager = session.get_artifact_manager()
        assert manager.artifact_store.get_artifact(manager.cell_artifact_id("w", "ckpt"), 2) is None

    async def test_uploads_kept_while_the_worker_was_away_are_not_kept_again(
        self, tmp_path, monkeypatch, notebook_executor_server, notebook_personal_server
    ):
        """Its record goes with the keep: the worker's copy, asked for later, is not kept."""
        monkeypatch.setenv("STRATA_WORKER_OUTPUT_DIR_POLL_SECONDS", "0.1")
        source = FOLDER_CELL + (
            "# @timeout 3\nimport time\n(ckpt / 'e0.bin').write_bytes(b'0' * 9)\ntime.sleep(60)\n"
        )
        session = _session(tmp_path, source, notebook_executor_server["execute_url"])
        session.notebook_state.workers[0].config.transport = "signed"
        session.notebook_state.workers[0].config.strata_url = notebook_personal_server["base_url"]
        executor = CellExecutor(session)
        collect = left_runs.collect
        monkeypatch.setattr(left_runs, "collect", lambda *a, **k: None)  # unreachable

        result = await executor.execute_cell("w", source)
        left_runs.settle()
        monkeypatch.setattr(left_runs, "collect", collect)
        recovered = executor.collect_left_runs(session.notebook_state.workers[0])

        assert not result.success
        assert recovered == []
        assert left_runs.read(session.path) == {}
        manifest, state = _manifest(session)
        assert (state, list(manifest["files"])) == ("failed", ["e0.bin"])
        manager = session.get_artifact_manager()
        assert manager.artifact_store.get_artifact(manager.cell_artifact_id("w", "ckpt"), 2) is None
        assert "w" not in executor._folder_listings  # a later run's display is not touched


class TestTracking:
    async def test_a_dispatch_is_underway_before_it_is_recorded(self, tmp_path, monkeypatch):
        """A collection reading the record in between must not take the run for lost."""
        seen = []
        update = left_runs._update

        def recording(notebook_dir, change):
            seen.append("b1" in left_runs._dispatching)
            update(notebook_dir, change)

        monkeypatch.setattr(left_runs, "_update", recording)
        run = _record("b1")[1]

        async with left_runs.tracked(tmp_path, "b1", run, lambda: None):
            pass

        assert seen[0] is True  # its record; the second is its drop

    async def test_a_failing_on_lost_does_not_replace_the_dispatchs_error(self, tmp_path):
        def on_lost():
            raise RuntimeError("could not start")

        with pytest.raises(ValueError, match="the dispatch's"):
            async with left_runs.tracked(tmp_path, "b1", _record("b1")[1], on_lost):
                raise ValueError("the dispatch's")
        assert "b1" not in left_runs._dispatching
