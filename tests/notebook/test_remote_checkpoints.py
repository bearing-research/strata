"""A cell on a signed worker checkpoints, restores and moves heads as a local one does (#1779)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from strata.notebook import remote_channel
from strata.notebook.executor import CellExecutor
from strata.notebook.local_runs import LocalRun, LocalRuns, RunFenced
from strata.notebook.models import WorkerBackendType, WorkerSpec
from strata.notebook.parser import parse_notebook
from strata.notebook.remote_channel import ChannelRefused, Receiver, Sender, receiving
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from strata.transforms.signed_urls import URLSigner
from tests.conftest import find_free_port
from tests.notebook.test_local_runs import _ledger, _only_build, _run

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="no event pipe on Windows")

TWO = """# @worker box
first = strata.checkpoint(model={"w": 1}, epoch=1)
second = strata.checkpoint(model={"w": 2}, epoch=2)
strata.head("best-validation", first)
done = [first, second]
"""

# Hangs after its second checkpoint, unless it continues from one.
TRAIN = """# @worker box
import time
state = strata.restore()
start = state["epoch"] + 1 if state else 1
for epoch in range(start, 4):
    seq = strata.checkpoint(model={"w": epoch}, epoch=epoch)
    if state is None and epoch == 2:
        time.sleep(600)
done = {"from": state, "last": seq}
"""

# The same, in files: what vestigo.torch.HostedRun saves through.
TRAIN_FILES = """# @worker box
import time
folder = strata.restore_files()
start = int((folder / "state" / "epoch").read_text()) + 1 if folder else 1
for epoch in range(start, 4):
    def write(into, epoch=epoch):
        (into / "state").mkdir()
        (into / "state" / "epoch").write_text(str(epoch))
    seq = strata.checkpoint_files(epoch, write)
    if folder is None and epoch == 2:
        time.sleep(600)
done = {"from": start - 1, "last": seq}
"""


def _session(tmp_path: Path, source: str, execute_url: str, server: dict | None):
    notebook_dir = create_notebook(tmp_path, "Remote", initialize_environment=False)
    add_cell_to_notebook(notebook_dir, "train")
    write_cell(notebook_dir, "train", source)
    add_cell_to_notebook(notebook_dir, "reader", "train")
    write_cell(notebook_dir, "reader", "y = done\n")
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    config = {"url": execute_url}
    if server is not None:
        config |= {"transport": "signed", "strata_url": server["base_url"]}
    session.notebook_state.workers = [
        WorkerSpec(name="box", backend=WorkerBackendType.EXECUTOR, runtime_id="r", config=config)
    ]
    return session


def _checkpoints(session: NotebookSession, build_id: str) -> list[tuple[int, str]]:
    _, _, releases = _ledger(session)
    return [(r.sequence, r.state) for r in releases.releases_of(build_id, "checkpoint")]


@contextlib.contextmanager
def _box(port: int, tmp_path: Path):
    """A ``strata-worker`` of its own process, so that it can be lost."""
    code = "from strata.notebook.remote_executor import main; main()"
    env = {**os.environ, "STRATA_WORKER_ALLOW_LOCAL_HOSTS": "1"}
    with open(tmp_path / "worker.log", "ab") as log:
        proc = subprocess.Popen(
            [sys.executable, "-c", code, "--host", "127.0.0.1", "--port", str(port)],
            env=env,
            stdout=log,
            stderr=log,
        )
    try:
        deadline = time.monotonic() + 60
        while True:
            with contextlib.suppress(httpx.TransportError):
                if httpx.get(f"http://127.0.0.1:{port}/health").status_code == 200:
                    break
            assert proc.poll() is None and time.monotonic() < deadline, "the worker did not start"
            time.sleep(0.1)
        yield proc
    finally:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        proc.wait()


def _lose_after_two(session: NotebookSession, box: subprocess.Popen):
    """Run the cell, and kill its box once the ledger holds two checkpoints."""
    results = []
    source = session.notebook_state.get_cell("train").source
    thread = threading.Thread(
        target=lambda: results.append(_run(CellExecutor(session), "train", source))
    )
    thread.start()
    _, builds, _ = _ledger(session)
    deadline = time.monotonic() + 60
    try:
        while True:
            assert thread.is_alive() and time.monotonic() < deadline, results
            with contextlib.suppress(AssertionError):  # no build yet
                (build,) = _only_build(session, "train")
                if _checkpoints(session, build.build_id) == [(1, "accepted"), (2, "accepted")]:
                    break
            time.sleep(0.05)
    finally:
        box.send_signal(signal.SIGKILL)
        thread.join(timeout=60)
    assert results and results[0].success is False
    return build


def test_two_checkpoints_become_two_accepted_releases(
    tmp_path, notebook_executor_server, notebook_personal_server
):
    session = _session(
        tmp_path, TWO, notebook_executor_server["execute_url"], notebook_personal_server
    )

    result = _run(CellExecutor(session), "train", TWO)

    assert result.success is True, result.error
    assert result.execution_method == "executor"
    assert result.outputs["done"]["preview"] == [1, 2]
    (build,) = _only_build(session, "train")
    assert _checkpoints(session, build.build_id) == [(1, "accepted"), (2, "accepted")]
    store, _, releases = _ledger(session)
    first, second = releases.bundles_of(build.build_id, "checkpoint")
    epochs = [
        json.loads(store.read_blob(v.id, v.version))
        for bundle in (first, second)
        for v in bundle.outputs
        if "_var_epoch" in v.id
    ]
    assert epochs == [1, 2]
    assert first.release.created_at <= build.completed_at
    run = LocalRun(build.build_id, build.attempt, "train", build.computation_key, None, {})
    head = LocalRuns(session.get_artifact_manager()).head_name(run, "best-validation")
    assert releases.reference(head)[0] == first.release.release_id


@pytest.mark.parametrize(
    ("source", "came_back"),
    [(TRAIN, {"model": {"w": 2}, "epoch": 2}), (TRAIN_FILES, 2)],
    ids=["parts", "files"],
)
def test_a_run_whose_box_is_lost_continues_from_its_last_checkpoint(
    tmp_path, notebook_personal_server, source, came_back
):
    port = find_free_port()
    url = f"http://127.0.0.1:{port}/v1/execute"
    session = _session(tmp_path, source, url, notebook_personal_server)
    with _box(port, tmp_path) as box:
        lost = _lose_after_two(session, box)

    with _box(port, tmp_path):
        resumed = _run(CellExecutor(session), "train", source)

    assert resumed.success is True, resumed.error
    # The sequence goes on with the state: 3 is the first the new box publishes.
    assert resumed.outputs["done"]["preview"] == {"from": came_back, "last": 3}
    (build,) = _only_build(session, "train")
    assert (build.build_id, build.state) == (lost.build_id, "ready")
    assert _checkpoints(session, build.build_id) == [(n, "accepted") for n in (1, 2, 3)]


def test_a_run_branches_from_a_checkpoint_on_the_worker(
    tmp_path, notebook_executor_server, notebook_personal_server
):
    source = (
        "# @worker box\nstate = strata.restore()\n"
        "seq = strata.checkpoint(n=(state or {'n': 0})['n'] + 1)\ndone = [state, seq]\n"
    )
    session = _session(
        tmp_path, source, notebook_executor_server["execute_url"], notebook_personal_server
    )
    assert _run(CellExecutor(session), "train", source).success
    (trunk,) = _only_build(session, "train")
    _, _, releases = _ledger(session)
    (origin,) = releases.releases_of(trunk.build_id, "checkpoint")

    branched = _run(CellExecutor(session), "train", source, init=origin.release_id)

    assert branched.success is True, branched.error
    assert branched.outputs["done"]["preview"] == [{"n": 1}, 1]


def test_a_run_that_lost_its_build_is_stopped(
    tmp_path, notebook_executor_server, notebook_personal_server, monkeypatch
):
    source = "# @worker box\nimport time\nstrata.checkpoint(n=1)\ntime.sleep(600)\ndone = 1\n"
    session = _session(
        tmp_path, source, notebook_executor_server["execute_url"], notebook_personal_server
    )

    def fenced(*args):
        raise RunFenced("another attempt holds it")

    executor = CellExecutor(session)
    monkeypatch.setattr("strata.notebook.local_runs.LocalRuns.handle", fenced)
    started = time.monotonic()
    result = _run(executor, "train", source)

    assert result.success is False
    assert "another attempt holds it" in result.error
    assert time.monotonic() - started < 60


def test_a_checkpoint_the_server_refuses_is_said_in_the_console(
    tmp_path, notebook_executor_server, notebook_personal_server, monkeypatch
):
    session = _session(
        tmp_path, TWO, notebook_executor_server["execute_url"], notebook_personal_server
    )
    # As after the server that dispatched the cell restarted.
    monkeypatch.setattr(remote_channel, "receiver_for", lambda build_id: None)

    result = _run(CellExecutor(session), "train", TWO)

    assert result.success is True, result.error
    assert "strata: checkpoint 1 was not stored: this server is not running" in result.stderr
    assert "strata: head best-validation was not stored" in result.stderr


def test_a_run_does_not_start_without_the_checkpoint_it_continues(
    tmp_path, notebook_personal_server, monkeypatch
):
    """The cell would take ``restore()`` returning nothing for a fresh start."""
    port = find_free_port()
    session = _session(
        tmp_path, TRAIN, f"http://127.0.0.1:{port}/v1/execute", notebook_personal_server
    )
    with _box(port, tmp_path) as box:
        _lose_after_two(session, box)
    receiver_for = remote_channel.receiver_for
    monkeypatch.setattr(remote_channel, "receiver_for", lambda build_id: None)
    with _box(port, tmp_path):
        refused = _run(CellExecutor(session), "train", TRAIN)
        monkeypatch.setattr(remote_channel, "receiver_for", receiver_for)
        resumed = _run(CellExecutor(session), "train", TRAIN)

    assert refused.success is False
    assert "Failed to fetch the checkpoint the run continues from" in refused.error
    # Nothing was lost by it.
    assert resumed.success is True, resumed.error
    assert resumed.outputs["done"]["preview"]["from"]["epoch"] == 2


@pytest.mark.parametrize("call", ["strata.checkpoint(n=1)", "strata.restore()"])
def test_a_direct_workers_cell_is_told_which_transport_checkpoints(
    tmp_path, notebook_executor_server, call
):
    source = f"# @worker box\n{call}\ndone = 1\n"
    session = _session(tmp_path, source, notebook_executor_server["execute_url"], None)

    result = _run(CellExecutor(session), "train", source)

    assert result.success is False
    assert "work on a worker with the signed transport" in result.error


def test_a_scan_on_a_signed_worker_says_where_scans_run(
    tmp_path, notebook_executor_server, notebook_personal_server
):
    """Its client has the checkpoint calls and no server."""
    source = (
        "# @worker box\n"
        "strata.materialize(inputs=['file:///w#db.t'], transform={'executor': 'scan@v1'})\n"
        "done = 1\n"
    )
    session = _session(
        tmp_path, source, notebook_executor_server["execute_url"], notebook_personal_server
    )

    result = _run(CellExecutor(session), "train", source)

    assert result.success is False
    assert "cannot scan or read artifacts" in result.error


class TestTheReceiver:
    def _receiver(self, tmp_path: Path, handled: list) -> Receiver:
        (tmp_path / "checkpoints" / "1").mkdir(parents=True)
        return Receiver(tmp_path, handled.append)

    def test_a_checkpoint_sent_again_is_applied_once(self, tmp_path):
        handled: list[dict] = []
        receiver = self._receiver(tmp_path, handled)
        event = {"event": "checkpoint", "sequence": 1, "parts": {}}

        assert receiver.apply(event) and receiver.apply(event)

        assert handled == [event]
        assert not (tmp_path / "checkpoints" / "1").exists()

    async def test_nothing_is_applied_once_the_dispatch_ended(self, tmp_path):
        """It would take the build's lease again, for a run that is over."""
        handled: list[dict] = []
        receiver = self._receiver(tmp_path, handled)
        async with receiving("b1", receiver):
            assert remote_channel.receiver_for("b1") is receiver

        assert remote_channel.receiver_for("b1") is None
        assert receiver.apply({"event": "checkpoint", "sequence": 1, "parts": {}}) is False
        assert handled == []


class TestTheRoute:
    @pytest.fixture
    def channel(self, tmp_path, notebook_personal_server):
        """A signed checkpoint URL of a run being received, and the run's directory."""
        from strata.server import get_state

        run_dir = tmp_path / "run"
        (run_dir / "restore").mkdir(parents=True)
        (run_dir / "restore" / "w.json").write_text("7")
        (run_dir / "manifest.json").write_text("not theirs")
        signer: URLSigner = get_state().url_signer
        url = signer.generate_checkpoint_url(notebook_personal_server["base_url"], "b1")
        remote_channel._receivers["b1"] = Receiver(run_dir, lambda event: None)
        try:
            yield url, run_dir
        finally:
            remote_channel._receivers.pop("b1", None)

    def test_it_serves_only_what_the_run_restores(self, channel):
        url, _ = channel

        assert httpx.get(f"{url}&path=restore/w.json").text == "7"
        for path in ("manifest.json", "restore/../manifest.json", "/etc/passwd", "restore"):
            assert httpx.get(url, params={**httpx.URL(url).params, "path": path}).status_code == 400
        assert httpx.get(f"{url}&path=restore/none").status_code == 404

    def test_it_writes_only_checkpoint_files(self, channel):
        url, run_dir = channel

        stored = httpx.put(f"{url}&path=checkpoints/1/a/w.bin", content=b"abc")
        refused = [
            httpx.put(url, params={**httpx.URL(url).params, "path": path}, content=b"x").status_code
            for path in ("restore/w.json", "checkpoints/../manifest.json", "checkpoints\\..\\x")
        ]

        assert stored.status_code == 201
        assert (run_dir / "checkpoints" / "1" / "a" / "w.bin").read_bytes() == b"abc"
        assert refused == [400, 400, 400]
        assert (run_dir / "manifest.json").read_text() == "not theirs"

    def test_another_builds_signature_is_refused(self, channel):
        url, _ = channel
        other = url.replace("/builds/b1/", "/builds/b2/")

        assert httpx.post(other, json={"event": "head"}).status_code == 403
        assert httpx.get(f"{other}&path=restore/w.json").status_code == 403

    def test_an_event_that_is_not_one_is_refused(self, channel):
        url, _ = channel

        assert httpx.post(url, content=b"[]").status_code == 400
        assert httpx.post(url, content=b"{").status_code == 400


class TestTheSender:
    def _send(self, tmp_path: Path, monkeypatch, answer) -> tuple[Sender, list[str]]:
        monkeypatch.setattr(remote_channel, "_RETRY_DELAYS_SECONDS", (0.0, 0.0))
        folder = tmp_path / "checkpoints" / "1"
        folder.mkdir(parents=True)
        (folder / "w.json").write_text("1")
        asked: list[str] = []

        def respond(request: httpx.Request) -> httpx.Response:
            asked.append(request.method)
            return answer(len(asked), request)

        def client(**kwargs) -> httpx.AsyncClient:
            return httpx.AsyncClient(transport=httpx.MockTransport(respond), **kwargs)

        sender = Sender(tmp_path, "http://s/c?signature=x", client)

        async def go() -> None:
            part = {"content_type": "json/object", "file": "checkpoints/1/w.json"}
            await sender.on_event({"event": "checkpoint", "sequence": 1, "parts": {"w": part}})
            sender.end()

            async def stop() -> None:
                asked.append("stopped")

            await sender.run(stop)

        asyncio.run(go())
        return sender, asked

    def test_a_dropped_connection_is_tried_again(self, tmp_path, monkeypatch):
        def answer(n: int, request: httpx.Request) -> httpx.Response:
            if n == 1:
                raise httpx.ConnectError("gone")
            return httpx.Response(503 if n == 3 else 201)

        sender, asked = self._send(tmp_path, monkeypatch, answer)

        assert asked == ["PUT", "PUT", "POST", "POST"]
        assert sender.notices == []
        assert not (tmp_path / "checkpoints" / "1").exists(), "a long run would fill the box"

    def test_one_that_stays_away_is_noted_and_the_cell_goes_on(self, tmp_path, monkeypatch):
        sender, asked = self._send(tmp_path, monkeypatch, lambda n, r: httpx.Response(503))

        assert asked == ["PUT", "PUT", "PUT"]
        assert sender.notices == ["strata: checkpoint 1 was not stored: HTTP 503\n"]
        assert sender.fenced is None

    def test_a_fenced_run_stops_the_cell(self, tmp_path, monkeypatch):
        sender, asked = self._send(
            tmp_path, monkeypatch, lambda n, r: httpx.Response(410, json={"detail": "lost it"})
        )

        assert asked == ["PUT", "stopped"]
        assert sender.fenced == "lost it"


async def test_a_worker_fetches_only_files_to_restore(tmp_path):
    """The names come over the wire; one is a path on the worker."""
    restore = {"parts": {"w": {"file": "restore/../../w.json"}}}

    with pytest.raises(ChannelRefused, match="not a file to restore"):
        await remote_channel.fetch_restore(restore, tmp_path, "http://s/c", httpx.AsyncClient)
