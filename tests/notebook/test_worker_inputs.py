"""A worker keeps the inputs a signed server sends it, and downloads only new bytes."""

from __future__ import annotations

import hashlib
import http.server
import os
import shutil
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from strata.notebook import worker_inputs
from strata.notebook.remote_bundle import unpack_notebook_output_bundle
from strata.notebook.remote_executor import (
    NOTEBOOK_EXECUTOR_MANIFEST_VERSION,
    NOTEBOOK_EXECUTOR_TRANSFORM_REF,
    create_notebook_executor_app,
)
from strata.notebook.worker_inputs import InputCache, _Digest, open_input_cache


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class _Server:
    """Serves ``data`` as the one input, counting the downloads, and takes the results."""

    def __init__(self, data: bytes):
        self.data = data
        self.downloads = 0
        self.uploads: list[bytes] = []
        server = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _answer(self, body: bytes) -> None:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):  # noqa: N802
                server.downloads += 1
                self._answer(server.data)

            def do_POST(self):  # noqa: N802
                received = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if self.path == "/upload":
                    server.uploads.append(received)
                self._answer(b"{}")

            def log_message(self, *args):
                return None

        self.http = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.http.server_address[1]}"

    def manifest(self, source: str, *, version: int = 1, sha256: str | None = None) -> dict:
        uri = f"strata://artifact/in@v={version}"
        entry = {"artifact_id": "in", "version": version, "url": f"{self.base}/input"}
        return {
            "schema_version": NOTEBOOK_EXECUTOR_MANIFEST_VERSION,
            "metadata": {
                "executor_ref": NOTEBOOK_EXECUTOR_TRANSFORM_REF,
                "params": {
                    "source": source,
                    "timeout_seconds": 120,
                    "input_specs": {"data": {"uri": uri, "content_type": "file/path"}},
                    "mounts": [],
                    "env": {},
                },
            },
            "inputs": [entry if sha256 is None else {**entry, "sha256": sha256}],
            "output": {"url": f"{self.base}/upload"},
            "finalize_url": f"{self.base}/finalize",
        }


@pytest.fixture(autouse=True)
def disk(monkeypatch):
    """Sets what the disk has free, and half of 100 GiB to begin with: the machine's own may
    have less than the cache leaves."""
    usage = shutil.disk_usage(".")

    def set_disk(total_gib: int, free_gib: int) -> None:
        now = usage._replace(total=total_gib * 1024**3, free=free_gib * 1024**3)
        monkeypatch.setattr(worker_inputs.shutil, "disk_usage", lambda root: now)

    set_disk(100, 50)
    return set_disk


@pytest.fixture
def server():
    server = _Server(b"first bytes")
    yield server
    server.http.shutdown()
    server.http.server_close()


@pytest.fixture
def worker(monkeypatch):
    monkeypatch.setenv("STRATA_WORKER_ALLOW_LOCAL_HOSTS", "1")
    with TestClient(create_notebook_executor_app()) as client:
        yield client


@pytest.fixture
def read(worker, server, tmp_path):
    """Run a cell on the worker, and give what it read of its input."""

    def run(source: str = "seen = data.read_text()", **manifest) -> str:
        response = worker.post("/v1/execute-manifest", json=server.manifest(source, **manifest))
        assert response.status_code == 200, response.text
        bundle = tmp_path / "bundle.tar"
        bundle.write_bytes(server.uploads[-1])
        result = unpack_notebook_output_bundle(bundle, tmp_path / f"out{len(server.uploads)}")
        assert result["success"], result.get("error")
        return result["variables"]["seen"]["preview"]

    return run


def _entries() -> list[Path]:
    root = Path.home() / ".strata" / "worker_inputs"
    return [path for path in root.rglob("*") if path.suffix == ".bin"]


def test_an_input_a_worker_has_is_not_downloaded_again(read, server):
    digest = _sha256(server.data)
    assert read(sha256=digest) == "first bytes"
    # The same bytes under another version, as another notebook sends them.
    assert read(sha256=digest, version=2) == "first bytes"
    assert server.downloads == 1

    server.data = b"other bytes"
    assert read(sha256=_sha256(server.data)) == "other bytes"
    assert server.downloads == 2


def test_an_input_with_no_digest_is_downloaded_every_time(read, server):
    """An older server sends none, and one that is not a sha256 names no file here."""
    for sha256 in (None, "../../etc/passwd", _sha256(b"").upper()):
        read(sha256=sha256)
    assert server.downloads == 3
    assert _entries() == []


def test_a_cell_that_writes_to_its_input_leaves_the_cached_one(read, server):
    digest = _sha256(server.data)
    write = "data.write_text('scribble')\nseen = data.read_text()"
    assert read(write, sha256=digest) == "scribble"
    assert read(write, sha256=digest) == "scribble"
    assert read(sha256=digest) == "first bytes"
    assert server.downloads == 1


def test_a_cell_cannot_read_an_input_it_was_not_sent(read, server):
    """A cell runs as the worker's own user, so it can open every file the worker keeps."""
    server.data = b"another member's secret " * 100_000  # over two chunks
    digest = _sha256(server.data)
    root = str(Path.home() / ".strata" / "worker_inputs")
    look = f"""from pathlib import Path
files = [p for p in Path({root!r}).rglob("*") if p.is_file()]
said = b"".join(str(p).encode() + p.read_bytes() for p in files)
seen = [any(p.suffix == ".bin" for p in files), b"secret" in said, b"{digest}" in said]"""
    read("seen = data.stat().st_size", sha256=digest)
    server.data = b"mine"
    assert read(look, sha256=_sha256(b"mine")) == [True, False, False]

    server.data = b"another member's secret " * 100_000
    assert read("seen = data.read_bytes().count(b'secret')", sha256=digest) == 100_000
    assert server.downloads == 2, "one who is sent it again is given the copy"


def test_an_entry_that_was_changed_is_downloaded_again(read, server):
    digest = _sha256(server.data)
    read(sha256=digest)
    (entry,) = _entries()
    entry.chmod(0o600)
    entry.write_bytes(b"wrong bytes")  # as long as the right ones
    assert read(sha256=digest) == "first bytes"
    assert server.downloads == 2
    assert read(sha256=digest) == "first bytes"
    assert server.downloads == 2, "the new download replaced it"


def test_bytes_that_are_not_the_digests_are_not_kept(read, server):
    assert read(sha256=_sha256(b"what the server meant")) == "first bytes"
    assert _entries() == []


def test_the_download_cap_holds_for_a_cached_input(worker, read, server, monkeypatch):
    digest = _sha256(server.data)
    read(sha256=digest)
    monkeypatch.setenv("STRATA_WORKER_MAX_INPUT_BYTES", "4")
    response = worker.post("/v1/execute-manifest", json=server.manifest("x = 1", sha256=digest))
    assert response.status_code == 413


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("STRATA_WORKER_INPUT_CACHE_MAX_BYTES", "0"),
        ("STRATA_WORKER_INPUT_CACHE_MAX_BYTES", "ten"),
        ("STRATA_WORKER_INPUT_CACHE_DIR", __file__),
    ],
)
def test_a_worker_runs_cells_without_a_cache(read, server, monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    digest = _sha256(server.data)
    assert read(sha256=digest) == read(sha256=digest) == "first bytes"
    assert server.downloads == 2


def test_a_cache_turned_off_is_no_problem_to_report(monkeypatch, caplog):
    monkeypatch.setenv("STRATA_WORKER_INPUT_CACHE_MAX_BYTES", "0")
    assert open_input_cache() is None
    assert caplog.records == []


def test_the_cache_goes_where_it_is_told(read, server, monkeypatch, tmp_path):
    monkeypatch.setenv("STRATA_WORKER_INPUT_CACHE_DIR", str(tmp_path / "inputs"))
    read(sha256=_sha256(server.data))
    assert _entries() == []
    assert len(list((tmp_path / "inputs").rglob("*.bin"))) == 1


def test_a_small_disk_gives_a_tenth_of_itself(disk):
    disk(20, 10)
    cache = open_input_cache()
    assert cache is not None
    assert cache.max_bytes == cache.keep_free == 2 * 1024**3


def test_a_disk_that_fills_up_gets_its_room_back(read, server, disk):
    """What fills it may be anything. A run that finds it full could not evict."""
    digest = _sha256(server.data)
    read(sha256=digest)
    (entry,) = _entries()
    os.utime(entry, (1000, 1000))  # one just put is spared

    disk(100, 5)
    assert read(sha256=digest) == "first bytes"
    assert server.downloads == 2
    assert _entries() == [], "nor is the input kept while there is no room"


def _filled(root: Path, count: int) -> tuple[InputCache, list[str]]:
    """A cache with *count* entries of 8 KiB on the disk, too old to be spared."""
    cache = InputCache(root, max_bytes=2**30, keep_free=10 * 1024**3)
    source = root.with_suffix(".source")
    digests = []
    for n in range(count):
        source.write_bytes(bytes([n]) * 4000)
        digests.append(_sha256(source.read_bytes()))
        cache.add(digests[-1], source)
    for n, digest in enumerate(digests):
        (entry,) = root.rglob(f"{_Digest(digest).hex()}.bin")
        os.utime(entry, (1000 + n, 1000 + n))
    return cache, digests


def test_an_input_there_is_no_room_for_costs_the_others_nothing(tmp_path, disk):
    cache, digests = _filled(tmp_path / "cache", 3)
    disk(100, 10)  # what is to be left free, to the byte
    big = tmp_path / "big"
    big.write_bytes(bytes(10**6))
    cache.add(_sha256(big.read_bytes()), big)
    target = tmp_path / "target"
    assert all(cache.fetch(digest, target, 10**6) for digest in digests)
    assert not cache.fetch(_sha256(big.read_bytes()), target, 10**7)


def test_a_disk_a_little_short_costs_one_entry(tmp_path, monkeypatch):
    """Of what another process put, too, which this one has not counted."""
    root = tmp_path / "cache"
    mine = InputCache(root, max_bytes=2**30, keep_free=10 * 1024**3)
    _, digests = _filled(root, 5)
    usage = shutil.disk_usage(".")._replace(free=10 * 1024**3 - 1)
    monkeypatch.setattr(worker_inputs.shutil, "disk_usage", lambda root: usage)
    assert not mine.fetch(_sha256(b"not here"), tmp_path / "target", 10**6)
    left = {path.stem for path in root.rglob("*.bin")}
    assert left == {_Digest(digest).hex() for digest in digests[1:]}


def test_an_input_the_cache_cannot_hold_is_not_copied_at_all(tmp_path, monkeypatch):
    cache = InputCache(tmp_path / "cache", max_bytes=10**6, keep_free=0)
    source = tmp_path / "source"
    source.write_bytes(bytes(10**6))
    monkeypatch.setattr(worker_inputs, "_seal", lambda *args: pytest.fail("copied"))
    cache.add(_sha256(source.read_bytes()), source)


@pytest.mark.skipif(os.name == "nt", reason="POSIX modes")
def test_a_directory_others_could_read_is_closed_to_them(read, server, monkeypatch, tmp_path):
    root = tmp_path / "inputs"
    root.mkdir()
    root.chmod(0o755)
    monkeypatch.setenv("STRATA_WORKER_INPUT_CACHE_DIR", str(root))
    read(sha256=_sha256(server.data))
    modes = {path.stat().st_mode & 0o077 for path in [root, *root.rglob("*")]}
    assert len(list(root.rglob("*.bin"))) == 1 and modes == {0}


def test_the_input_unused_longest_goes_first(tmp_path):
    """Within a minute too, which is as often as recondo itself records a use."""
    kilobytes = [bytes([n]) * 8000 for n in range(4)]
    cache = InputCache(tmp_path / "cache", max_bytes=3 * 12288, keep_free=0)
    source, target = tmp_path / "source", tmp_path / "target"
    for n, data in enumerate(kilobytes[:3]):
        source.write_bytes(data)
        cache.add(_sha256(data), source)
        for path in (tmp_path / "cache").rglob(f"{_Digest(_sha256(data)).hex()}.bin"):
            last_use = time.time() - 50 + 10 * n
            os.utime(path, (last_use, last_use))
    assert cache.fetch(_sha256(kilobytes[0]), target, 10**6)

    source.write_bytes(kilobytes[3])
    cache.add(_sha256(kilobytes[3]), source)
    kept = [cache.fetch(_sha256(data), target, 10**6) for data in kilobytes]
    assert kept[0] and kept[3] and not kept[1]
