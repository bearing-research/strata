"""A remote run whose result never came back: its worker keeps the run's ``# @output_dir``
files, and the server keeps them as the run's failed versions when it can ask again."""

from __future__ import annotations

import hashlib
import json
import sys
import time
from pathlib import Path

import httpx
import pytest

from strata.notebook import left_runs
from strata.notebook.executor import CellExecutor
from strata.notebook.models import WorkerBackendType, WorkerSpec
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


def _leave_run(info: dict, files: dict[str, bytes]) -> HeldRun:
    """A run on this machine's worker that gave its result to no one."""
    run = HeldRun(runs_root())
    (run.path / RUN_INFO).write_text(json.dumps(info), encoding="utf-8")
    for rel, data in files.items():
        path = run.path / "output_dirs" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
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
        assert httpx.delete(f"{base}/v1/left-runs/{run['id']}").json() == {"removed": True}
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
        assert result.outputs["recorded"]["preview"] == [result.remote_build_id]
        assert left_runs.read(session.path) == {}

    async def test_collecting_keeps_ours_and_clears_the_rest(
        self, tmp_path, notebook_executor_server
    ):
        session = _session(tmp_path, FOLDER_CELL, notebook_executor_server["execute_url"])
        ours = session.notebook_state.id
        kept = _leave_run(
            {"build_id": "kept", "notebook_id": ours, "cell_id": "w"},
            {"ckpt/e0.bin": b"0" * 9, "ckpt/deep/e1.bin": b"1", "undeclared/x.bin": b"x"},
        )
        delivered = _leave_run(
            {"build_id": "delivered", "notebook_id": ours, "cell_id": "w"}, {"ckpt/e0.bin": b"0"}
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
        assert not delivered.path.exists()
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
