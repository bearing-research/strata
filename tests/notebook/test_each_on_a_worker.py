"""``# @each`` on an HTTP worker: each item is a job of its own there."""

from __future__ import annotations

import json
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
