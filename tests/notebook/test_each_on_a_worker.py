"""``# @each`` on an HTTP worker: each item is a job of its own there."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from strata.notebook import mounts as mounts_module
from strata.notebook import reads_index
from strata.notebook.cell_paths import fanout
from strata.notebook.executor import CellExecutor
from strata.notebook.models import MountSpec, WorkerBackendType, WorkerSpec
from strata.notebook.mounts import MountFingerprinter
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import update_notebook_mounts
from tests.conftest import find_free_port
from tests.notebook.test_each import READER, Notebook
from tests.notebook.test_mounts import _FakeRemoteFS

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX worker execution")

BUCKET = "s3://lab/raw"
SWEEP = "# @worker gpu\n# @each s in samples\nprint('ran', s['n'])\nout = s['n'] * 10\n"


def _file(name: str, data: bytes) -> dict[str, dict[str, object]]:
    path = f"lab/raw/{name}"
    return {path: {"name": path, "size": len(data), "etag": data.hex(), "content": data}}


@pytest.fixture
def bucket(monkeypatch: pytest.MonkeyPatch) -> _FakeRemoteFS:
    """One bucket for the server and the worker, which is in this process; ``got`` is what
    was downloaded from it."""
    fs = _FakeRemoteFS(
        {**_file("a.txt", b"ant"), **_file("deep/b.txt", b"bee"), **_file("c.csv", b"cat")}
    )
    fetch = fs.get
    fs.got = []

    def get(uri: str, local_path: str, recursive: bool = False) -> None:
        fs.got.append(uri.removeprefix(f"{BUCKET}/"))
        fetch(uri, local_path, recursive)

    monkeypatch.setattr(fs, "get", get)
    monkeypatch.setattr(mounts_module, "_mount_filesystem", lambda protocol, options: fs)
    return fs


@pytest.fixture(params=["direct", "signed"])
def worker(
    request, tmp_path, monkeypatch, notebook_executor_server, notebook_personal_server
) -> WorkerSpec:
    monkeypatch.setenv("STRATA_NOTEBOOK_MOUNT_CACHE_DIR", str(tmp_path / "mount-cache"))
    return WorkerSpec(
        name="gpu",
        backend=WorkerBackendType.EXECUTOR,
        config={
            "url": notebook_executor_server["execute_url"],
            "transport": request.param,
            "strata_url": notebook_personal_server["base_url"],
        },
    )


def _notebook(tmp_path: Path, worker: WorkerSpec, *cells: str) -> Notebook:
    nb = Notebook(tmp_path, *cells)
    nb.session.notebook_state.workers = [worker]
    return nb


KILLED = """# @worker gpu
# @each s in samples
import os, signal
print('ran', s['n'], flush=True)
if s['n'] == 1:
    os.kill(os.getpid(), signal.SIGKILL)
out = s['n'] * 10
"""


async def test_an_item_the_machine_ran_out_of_memory_on_says_so(tmp_path, worker):
    """As on the server: the cell's failure, with what it printed, not the machine's."""
    nb = _notebook(tmp_path, worker, "samples = {'x': {'n': 1}, 'y': {'n': 2}}\n", KILLED)
    await nb.good("a")

    result = await nb.run("b")

    assert not result.success
    assert "was killed (SIGKILL), probably for running out of memory" in result.error
    assert "HTTP" not in result.error
    assert "ran 1" in result.stdout and "ran 2" in result.stdout


async def test_each_item_runs_there_and_a_changed_one_runs_alone(tmp_path, worker):
    nb = _notebook(tmp_path, worker, "samples = {'x': {'n': 1}, 'y': {'n': 2}}\n", SWEEP, READER)
    await nb.good("a")

    first = await nb.good("b")
    assert "[item=x]\nran 1" in first.stdout and "[item=y]\nran 2" in first.stdout
    assert "{'x': 10, 'y': 20}" in (await nb.good("c", READER + "print(seen)\n")).stdout

    await nb.good("a", "samples = {'x': {'n': 1}, 'y': {'n': 3}}\n")
    second = await nb.good("b")
    assert not second.cache_hit
    assert "ran 3" in second.stdout
    assert "{'x': 10, 'y': 30}" in (await nb.good("c")).stdout


async def test_an_item_that_fails_there_does_not_keep_the_rest_from_running(tmp_path, worker):
    cell = SWEEP + "assert s['n'] > 3, 'too small'\n"
    nb = _notebook(tmp_path, worker, "samples = [{'n': n} for n in range(1, 6)]\n", cell, READER)
    await nb.good("a")

    result = await nb.run("b")

    assert "Item 'n=1' failed" in result.error
    assert "did not run" not in result.error
    assert "ran 5" in result.stdout


OVER_FILES = (
    f"# @worker gpu\n# @mount raw {BUCKET} ro\n# @each path in raw glob=*.txt\n"
    "assert path.is_file()\n"
    "out = f'{path.name} {path.read_text()}'\n"
)


async def test_a_file_is_the_only_one_its_run_downloads(tmp_path, worker, bucket):
    nb = _notebook(tmp_path, worker, OVER_FILES, READER + "print(seen)\n")

    await nb.good("a")

    assert bucket.got == ["a.txt", "deep/b.txt"]
    (moved,) = reads_index.load(nb.session.path)["a"]["inputs"]
    assert (moved["name"], moved["bytes_moved"]) == ("raw", 6)
    assert "{'a.txt': 'a.txt ant', 'deep/b.txt': 'b.txt bee'}" in (await nb.good("b")).stdout


async def test_a_changed_file_runs_alone_and_a_moved_bucket_is_what_the_run_is_kept_under(
    tmp_path, worker, bucket, monkeypatch
):
    nb = _notebook(tmp_path, worker, OVER_FILES, READER + "print(seen)\n")
    await nb.good("a")
    bucket.got.clear()
    listed = fanout._list_each_items

    async def changed_since_the_key(*args):
        bucket._files.update(_file("a.txt", b"asp"))
        return await listed(*args)

    with monkeypatch.context() as patch:
        # A new file makes the run; another changes between its key and its listing.
        bucket._files.update(_file("n.txt", b"new"))
        patch.setattr(fanout, "_list_each_items", changed_since_the_key)
        await nb.good("a")

        assert bucket.got == ["a.txt", "n.txt"]
        # Kept under the listing it ran on: the next run lists nothing.
        patch.setattr(fanout, "_list_each_items", None)
        assert (await nb.good("a")).cache_hit
    manager = nb.session.get_artifact_manager()
    stored = manager.artifact_store.get_latest_version(manager.cell_artifact_id("a", "out"))
    now = MountFingerprinter.remote_files_sync(MountSpec(name="raw", uri=BUCKET), {})[0]
    assert json.loads(stored.input_versions)[BUCKET] == f"listing:{now}"
    assert "'a.txt': 'a.txt asp'" in (await nb.good("b")).stdout


@pytest.mark.parametrize("name", ["why?.txt", "part#1.txt"])
async def test_a_file_no_address_can_name_refuses_the_run(tmp_path, worker, bucket, name):
    bucket._files.update(_file(name, b"x"))
    nb = _notebook(tmp_path, worker, OVER_FILES, READER)

    assert name in (await nb.run("a")).error
    assert bucket.got == []
    # One the glob leaves out is nobody's item.
    other = OVER_FILES.replace("*.txt", "a*")
    assert (await nb.run("a", other)).success


def test_a_pinned_bucket_is_keyed_by_its_pin_and_its_files_by_their_versions(bucket):
    mount = MountSpec(name="raw", uri=BUCKET, pin="v1")

    fingerprint, files = MountFingerprinter.remote_files_sync(mount, {})

    assert fingerprint == MountFingerprinter.fingerprint_mount_sync(mount)
    assert [uri for uri, _ in files.values()] == [
        f"{BUCKET}/{name}" for name in ("a.txt", "c.csv", "deep/b.txt")
    ]
    assert len({version for _, version in files.values()}) == 3


def test_a_file_with_no_version_is_refused_by_name(bucket):
    del bucket._files["lab/raw/c.csv"]["etag"]

    with pytest.raises(ValueError, match="no version of 'c.csv'"):
        MountFingerprinter.remote_files_sync(MountSpec(name="raw", uri=BUCKET), {})


async def test_a_bucket_that_cannot_be_listed_refuses_the_run(
    tmp_path, worker, bucket, monkeypatch
):
    def find(*args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(bucket, "find", find)
    nb = _notebook(tmp_path, worker, OVER_FILES, READER)

    assert "could not be listed" in (await nb.run("a")).error


async def test_a_folder_on_this_machine_is_refused_before_any_item(tmp_path, worker):
    (tmp_path / "raw").mkdir()
    cell = OVER_FILES.replace(BUCKET, (tmp_path / "raw").as_uri())
    nb = _notebook(tmp_path, worker, cell, READER)

    assert "a folder on this machine, which the worker 'gpu'" in (await nb.run("a")).error


async def test_a_pinned_bucket_gives_an_item_the_bytes_it_is_keyed_on(tmp_path, worker, bucket):
    pinned = MountSpec(name="raw", uri=BUCKET, pin="v1")
    cell = OVER_FILES.replace(f"# @mount raw {BUCKET} ro\n", "")
    nb = Notebook(tmp_path, cell, READER + "print(seen)\n")
    update_notebook_mounts(nb.session.path, [pinned])
    nb.session = NotebookSession(parse_notebook(nb.session.path), nb.session.path)
    nb.session.refresh_environment_runtime()
    nb.session.notebook_state.workers = [worker]
    await nb.good("a")
    bucket._files.update(_file("a.txt", b"asp"))

    await nb.good("a", cell + "1\n")

    assert "'a.txt': 'a.txt asp'" in (await nb.good("b")).stdout


@pytest.mark.parametrize(
    ("answer", "says"), [(False, "upgrade strata on it"), (None, "could not be asked")]
)
async def test_an_older_worker_is_not_sent_a_file_it_would_bind_as_a_folder(
    tmp_path, worker, bucket, monkeypatch, answer, says
):
    async def advertises(spec, feature):
        return answer if feature == "each_files" else True

    monkeypatch.setattr("strata.notebook.workers.worker_advertises", advertises)
    bucket._files.update(_file("d.txt", b"doe"))
    nb = _notebook(tmp_path, worker, OVER_FILES, READER)

    result = await nb.run("a")

    assert says in result.error
    # One that cannot be asked is not asked for the third.
    assert ("did not run" in result.error) == (answer is None)


async def test_a_worker_that_answers_no_item_is_not_asked_for_all_of_them(tmp_path):
    nobody = WorkerSpec(
        name="gpu",
        backend=WorkerBackendType.EXECUTOR,
        config={"url": f"http://127.0.0.1:{find_free_port()}/v1/execute"},
    )
    nb = _notebook(tmp_path, nobody, "samples = [{'n': n} for n in range(9)]\n", SWEEP, READER)
    await nb.good("a")
    asked = []

    async def completed(frame):
        asked.append(frame["variant"])

    executor = CellExecutor(nb.session)
    executor.on_variant_complete = completed
    result = await executor.execute_cell("b", SWEEP)

    assert asked == ["n=0", "n=1"]
    assert "so 7 more did not run" in result.error
    # What the page marks the worker unavailable by.
    assert (result.remote_worker, result.remote_error_code) == ("gpu", "REQUEST_FAILED")


def _together(tmp_path: Path, count: int, annotations: str = "") -> str:
    """A sweep whose every item waits until *count* run at once; the first ends last."""
    return f"""# @worker gpu
# @each s in samples
{annotations}import pathlib, time
here = pathlib.Path({str(tmp_path / "here")!r})
here.mkdir(exist_ok=True)
(here / str(s["n"])).touch()
print("began", s["n"], flush=True)
end = time.monotonic() + 30
while len(list(here.iterdir())) < {count}:
    assert time.monotonic() < end, "ran alone"
    time.sleep(0.02)
while s["n"] == 1 and not (here / "last").exists():
    assert time.monotonic() < end, "nobody ended"
    time.sleep(0.02)
if s["n"] == {count}:
    (here / "last").touch()
print("ended", s["n"])
out = s["n"] * 10
"""


async def test_items_run_at_once_and_each_has_its_own_console(tmp_path, worker):
    nb = _notebook(
        tmp_path,
        worker,
        "samples = [{'n': n} for n in range(1, 5)]\n",
        _together(tmp_path, 4, "# @parallel 4\n"),
        READER + "print(seen)\n",
    )
    await nb.good("a")
    done = []

    async def completed(frame):
        done.append((frame["index"], frame["total"]))

    executor = CellExecutor(nb.session)
    executor.on_variant_complete = completed
    source = nb.session.notebook_state.get_cell("b").source
    result = await executor.execute_cell("b", source)

    assert result.success, result.error
    assert sorted(result.stdout.rstrip().split("\n\n")) == [
        f"[item=n={n}]\nbegan {n}\nended {n}" for n in range(1, 5)
    ]
    assert done == [(index, 4) for index in range(4)]
    assert "{'n=1': 10, 'n=2': 20, 'n=3': 30, 'n=4': 40}" in (await nb.good("c")).stdout
    assert not executor._open_runs
    # How many run at once is no part of what the cell computes.
    assert (await nb.good("b", source.replace("@parallel 4", "@parallel 2"))).cache_hit
    assert (await nb.good("b", source.replace("# @parallel 4\n", ""))).cache_hit


async def test_a_cancelled_sweep_leaves_no_item_running(tmp_path, worker):
    nb = _notebook(
        tmp_path,
        worker,
        "samples = [{'n': n} for n in range(1, 4)]\n",
        # One more than there are: every item waits.
        _together(tmp_path, 4, "# @parallel 3\n"),
        READER,
    )
    await nb.good("a")
    run = asyncio.ensure_future(nb.run("b"))
    async with asyncio.timeout(30):
        while len(list((tmp_path / "here").glob("*"))) < 3:
            await asyncio.sleep(0.02)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run

    store = nb.session.get_artifact_manager().artifact_store
    with contextlib.closing(sqlite3.connect(store.db_path)) as db:
        states = [state for (state,) in db.execute("SELECT state FROM artifact_builds")]
    assert sorted(states) == ["failed"] * 3 + ["ready"]


async def test_items_of_a_cell_on_this_machine_still_run_in_turn(tmp_path):
    cell = "# @each s in samples\n# @parallel 4\n" + _ALONE.format(str(tmp_path / "busy"))
    nb = Notebook(tmp_path, "samples = [{'n': n} for n in range(3)]\n", cell, READER)
    await nb.good("a")

    await nb.good("b")


_ALONE = """import pathlib, time
busy = pathlib.Path({!r})
busy.mkdir()
time.sleep(0.2)
busy.rmdir()
out = s["n"]
"""


async def test_items_at_once_may_not_share_a_mount_they_write(tmp_path, worker):
    cell = SWEEP.replace("# @each", "# @mount out s3://lab/out rw\n# @parallel 2\n# @each")
    nb = _notebook(tmp_path, worker, "samples = [{'n': 1}, {'n': 2}]\n", cell, READER)
    await nb.good("a")

    assert "@parallel does not run with a read-write mount" in (await nb.run("b")).error


async def test_the_badge_says_running_while_any_item_runs(tmp_path, monkeypatch):
    said = []

    async def broadcast(_session, _cell_id, _worker, phase, *, queue):
        said.append((phase, queue[0]))

    monkeypatch.setattr("strata.notebook.executor.broadcast_remote_phase", broadcast)
    nb = Notebook(tmp_path, "samples = [1, 2]\n")
    first, second = (
        context.close_open_run.__self__ for context in CellExecutor(nb.session)._side_by_side(2)
    )

    await first._broadcast_remote_phase("a", None, "starting")
    await second._broadcast_remote_phase("a", None, "starting")
    await first._broadcast_remote_phase("a", None, "running")
    await second._broadcast_remote_phase("a", None, "starting", queue=(3, None))
    assert said == [("starting", None), ("running", None)]

    await first._close_open_run("a")
    await second._broadcast_remote_phase("a", None, "starting", queue=(1, None))
    await second._broadcast_remote_phase("a", None, "running")
    assert said[2:] == [("starting", 1), ("running", None)]
