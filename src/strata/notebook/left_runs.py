"""What a remote run whose result never came back left on its worker.

Each run on an HTTP executor worker is recorded in ``.strata/remote_runs.json`` from its
dispatch until its result arrives. A run whose result never came (a dropped tunnel, a
timeout, a server restart) stays recorded, and its worker keeps the run's
``# @output_dir`` files (``GET /v1/left-runs``). When the worker can be asked again, in a
thread right after the failure or on ``add-ssh`` again, :func:`collect` stores those files
and keeps each folder as a failed version of the run, as a local run's are.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import threading
import time
import uuid
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse, urlunparse

import anyio
import filelock
import httpx
from vestigo.blob_store import BLOB_STREAM_CHUNK_BYTES
from vestigo.file_modes import private_dir

from strata.notebook import output_dirs

logger = logging.getLogger(__name__)

# Held for one small rewrite; a holder past this is a process stopped while holding it.
_LOCK_TIMEOUT_SECONDS = 30.0
# A record this old is a run on a worker never asked again.
_KEPT_SECONDS = 30 * 24 * 3600.0
_LIST_TIMEOUT_SECONDS = 5.0
_FILE_TIMEOUT_SECONDS = 60.0
# A collection waits this long for another one of the notebook's to end.
COLLECT_WAIT_SECONDS = 600.0
# A run that failed here may still be ending on its worker (killed, its result packed): it
# is asked about again until it is left there, for this long.
_ENDING_SECONDS = 60.0
_ENDING_POLL_SECONDS = 1.0

# Runs this process is still waiting on: never dropped as gone.
_dispatching: set[str] = set()
# Collections running in their own threads.
_collecting: set[threading.Thread] = set()


@dataclass(frozen=True)
class RemoteRun:
    """What keeping a run's folders as failed versions needs, recorded at dispatch."""

    worker: str
    cell_id: str
    folders: list[str]  # its ``# @output_dir`` names
    source: str
    provenance_hash: str
    env_hash: str
    input_versions: dict[str, str]
    variant: str | None = None
    started_at: float = field(default_factory=time.time)


def records_path(notebook_dir: Path) -> Path:
    return Path(notebook_dir) / ".strata" / "remote_runs.json"


def read(notebook_dir: Path) -> dict[str, RemoteRun]:
    """Each recorded run by its build id."""
    try:
        raw = json.loads(records_path(notebook_dir).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    return {build_id: RemoteRun(**entry) for build_id, entry in raw.items()}


def _update(notebook_dir: Path, change: Callable[[dict[str, RemoteRun]], None]) -> None:
    path = records_path(notebook_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = filelock.FileLock(path.with_name(path.name + ".lock"), timeout=_LOCK_TIMEOUT_SECONDS)
    with lock:
        records = read(notebook_dir)
        change(records)
        kept_after = time.time() - _KEPT_SECONDS
        records = {k: run for k, run in records.items() if run.started_at >= kept_after}
        fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({k: asdict(run) for k, run in records.items()}, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)


def forget(notebook_dir: Path, build_id: str) -> None:
    """Drop *build_id*'s record: what it left is kept, or is not wanted."""
    try:
        _drop(notebook_dir, {build_id})
    except (filelock.Timeout, OSError) as exc:
        logger.warning("Remote run %s stays recorded: %s", build_id, exc)


def _drop(notebook_dir: Path, build_ids: set[str]) -> None:
    def change(records: dict[str, RemoteRun]) -> None:
        for build_id in build_ids:
            records.pop(build_id, None)

    _update(notebook_dir, change)


@asynccontextmanager
async def tracked(
    notebook_dir: Path,
    build_id: str,
    run: RemoteRun,
    on_lost: Callable[[], None],
) -> AsyncGenerator[None]:
    """Around one dispatch: recorded until its result arrives.

    When it raises instead, *on_lost* is called, on the loop and quickly: it hands the
    collection to a thread (:func:`collect_later`). A worker that cannot be reached is
    asked again on ``add-ssh``.
    """
    # Before its record: a collection in another thread must not take it for gone.
    _dispatching.add(build_id)
    try:
        try:
            await anyio.to_thread.run_sync(
                _update, notebook_dir, lambda r: r.update({build_id: run})
            )
        except (filelock.Timeout, OSError) as exc:
            logger.warning("Remote run %s is not recorded; a loss keeps nothing: %s", build_id, exc)
        yield
    except BaseException:
        _dispatching.discard(build_id)
        try:
            on_lost()
        except Exception:
            logger.exception("Could not start collecting lost run %s", build_id)  # not its error
        raise
    _dispatching.discard(build_id)
    try:
        await anyio.to_thread.run_sync(_drop, notebook_dir, {build_id})
    except (filelock.Timeout, OSError) as exc:
        logger.warning("Remote run %s stays recorded: %s", build_id, exc)


def worker_route(executor_url: str, path: str) -> str:
    """The worker's *path* (``/v1/...``), from the execute URL it is registered with."""
    parsed = urlparse(executor_url)
    base = parsed.path or ""
    for suffix in ("/v1/execute-manifest", "/v1/notebook-execute", "/v1/execute"):
        if base.endswith(suffix):
            base = base[: -len(suffix)]
            break
    return urlunparse(
        parsed._replace(path=f"{base.rstrip('/')}{path}", params="", query="", fragment="")
    )


def collect_later(work: Callable[[], object]) -> None:
    """Run *work* in a thread of its own: a failed run is reported, and a cancelled one
    ends, without waiting on its worker's files."""

    def run() -> None:
        try:
            work()
        except Exception:
            logger.exception("Collecting a lost remote run failed")
        finally:
            _collecting.discard(thread)

    thread = threading.Thread(target=run, name="strata-left-runs", daemon=True)
    _collecting.add(thread)
    thread.start()


def settle(timeout: float | None = None) -> None:
    """Wait up to *timeout* in all for the collections underway. One cut short (its
    session closed, the server stopped) keeps its record, and its worker the run: it is
    collected when the worker is next added."""
    deadline = None if timeout is None else time.monotonic() + timeout
    for thread in list(_collecting):
        thread.join(None if deadline is None else max(0.0, deadline - time.monotonic()))


@dataclass(frozen=True)
class Recovered:
    """A lost run whose folders were kept: how many files each held."""

    build_id: str
    cell_id: str
    folders: dict[str, int]


def collect(
    notebook_dir: Path,
    notebook_id: str,
    worker: str,
    executor_url: str,
    token: str | None,
    artifact_mgr: Any,
    keep: Callable[[RemoteRun, dict[str, bytes]], None],
    *,
    ending: str | None = None,
    wait: float = COLLECT_WAIT_SECONDS,
) -> list[Recovered] | None:
    """Keep what this notebook's lost runs left on *worker*; return the runs kept, or
    ``None`` when the worker could not be asked.

    *keep* stages a run's folder manifests as its failed versions. A run whose files could
    not all be fetched stays on the worker for next time. *ending* is a build that failed
    here just now: while its worker still runs it, it is asked about again.
    """
    path = records_path(notebook_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    # One at a time: two would keep the same run twice.
    busy = filelock.FileLock(path.with_name(path.name + ".collect.lock"), timeout=wait)
    try:
        busy.acquire()
    except filelock.Timeout:
        logger.info("Lost runs on %s not collected: another collection held on", worker)
        return None
    try:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        with httpx.Client(headers=headers, timeout=_LIST_TIMEOUT_SECONDS) as client:
            deadline = time.monotonic() + _ENDING_SECONDS
            while True:
                listing = _listing(client, worker, executor_url)
                if listing is None:
                    return None
                if (
                    ending is None
                    or ending not in listing["running"]
                    or time.monotonic() >= deadline
                ):
                    break
                time.sleep(_ENDING_POLL_SECONDS)
            return _collect_listed(
                client, notebook_dir, notebook_id, worker, executor_url, artifact_mgr, keep, listing
            )
    finally:
        busy.release()


def _listing(client: httpx.Client, worker: str, executor_url: str) -> dict[str, Any] | None:
    try:
        response = client.get(worker_route(executor_url, "/v1/left-runs"))
    except httpx.HTTPError as exc:
        logger.info("Could not ask worker %s for lost runs: %s", worker, exc)
        return None
    try:
        listing = response.json() if response.status_code == 200 else None
    except ValueError:
        listing = None
    if (
        not isinstance(listing, dict)
        or not isinstance(listing.get("runs"), list)
        or not isinstance(listing.get("running"), list)
    ):
        logger.info("Worker %s did not list lost runs: HTTP %d", worker, response.status_code)
        return None
    return listing


def _collect_listed(
    client: httpx.Client,
    notebook_dir: Path,
    notebook_id: str,
    worker: str,
    executor_url: str,
    artifact_mgr: Any,
    keep: Callable[[RemoteRun, dict[str, bytes]], None],
    listing: dict[str, Any],
) -> list[Recovered]:
    records = read(notebook_dir)
    # Only runs this directory recorded: a copy of the notebook elsewhere has the same id,
    # and its runs are its own. What no one collects the worker removes in time.
    left = [
        run
        for run in listing["runs"]
        if isinstance(run, dict)
        and run.get("notebook_id") == notebook_id
        and records.get(str(run.get("build_id"))) is not None
        and records[str(run.get("build_id"))].worker == worker
    ]
    still_there = {str(run.get("build_id")) for run in listing["runs"] if isinstance(run, dict)}
    still_there |= {str(build_id) for build_id in listing["running"]}
    recovered: list[Recovered] = []
    done: set[str] = set()
    for run in left:
        build_id = str(run.get("build_id"))
        record = records[build_id]
        try:
            # Its files are stored before the manifests that name them.
            with output_dirs.assembling(artifact_mgr.artifact_dir):
                manifests = _fetch_folders(
                    client, executor_url, artifact_mgr, record, run, notebook_dir
                )
                keep(record, manifests)
        except Exception:
            logger.exception("Could not keep what run %s left on %s", build_id, worker)
            continue
        recovered.append(
            Recovered(
                build_id=build_id,
                cell_id=record.cell_id,
                folders={name: len(run["folders"][name]) for name in manifests},
            )
        )
        done.add(build_id)
        try:
            client.delete(worker_route(executor_url, f"/v1/left-runs/{quote(str(run['id']))}"))
        except httpx.HTTPError as exc:
            logger.info("Could not remove run %s from %s: %s", build_id, worker, exc)
    # A recorded run the worker no longer has, or never kept a file of, left nothing.
    done |= {
        build_id
        for build_id, record in records.items()
        if record.worker == worker and build_id not in still_there and build_id not in _dispatching
    }
    if done:
        _drop(notebook_dir, done)
    return recovered


def _fetch_folders(
    client: httpx.Client,
    executor_url: str,
    artifact_mgr: Any,
    record: RemoteRun,
    run: dict[str, Any],
    notebook_dir: Path,
) -> dict[str, bytes]:
    """Store each file of each of the cell's folders the run left; each folder's manifest."""
    upload_dir = private_dir(Path(notebook_dir) / ".strata" / "uploads")
    cell_id = record.cell_id
    manifests: dict[str, bytes] = {}
    for folder, files in run["folders"].items():
        if folder not in record.folders:
            continue  # not one the cell declared: no output of it
        entries: dict[str, dict[str, Any]] = {}
        for listed in files:
            rel = output_dirs.checked_path(str(listed["path"]))
            url = worker_route(
                executor_url, f"/v1/left-runs/{quote(str(run['id']))}/files/{folder}/{quote(rel)}"
            )
            entries[rel] = _fetch_file(client, url, artifact_mgr, cell_id, upload_dir)
        manifests[folder] = output_dirs.folder_manifest(cell_id, entries)
    return manifests


def _fetch_file(
    client: httpx.Client, url: str, artifact_mgr: Any, cell_id: str, upload_dir: Path
) -> dict[str, Any]:
    """Download one file, hashing it as it arrives, and store it."""
    upload = upload_dir / f".upload-{uuid.uuid4().hex}"
    digest = hashlib.sha256()
    size = 0
    try:
        with client.stream("GET", url, timeout=_FILE_TIMEOUT_SECONDS) as response:
            response.raise_for_status()
            with open(upload, "xb") as out:
                for chunk in response.iter_bytes(BLOB_STREAM_CHUNK_BYTES):
                    digest.update(chunk)
                    size += len(chunk)
                    out.write(chunk)
        return output_dirs.store_received(artifact_mgr, cell_id, upload, digest.hexdigest(), size)
    finally:
        upload.unlink(missing_ok=True)
