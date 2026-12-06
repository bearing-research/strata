"""A run's own directory under a parent, held by a lock its run keeps until it ends.

A directory whose lock is free belongs to no live run: its process died, or (on a worker)
it gave its result to no one and left the directory for the server to collect. Light on
imports, since a worker uses it too.
"""

from __future__ import annotations

import contextlib
import shutil
import tempfile
import uuid
from collections.abc import Generator
from pathlib import Path

from filelock import FileLock, Timeout


class HeldRun:
    """A new run directory under *parent* and the lock that says its run is live.

    The lock is released by :meth:`remove`, or by :meth:`leave`, which keeps the
    directory. Any thread may call either: a worker removes a run once its response is sent.
    """

    def __init__(self, parent: Path):
        self.name = uuid.uuid4().hex
        self._lock_path = parent / f"{self.name}.lock"
        self._lock = FileLock(self._lock_path, thread_local=False)
        # Taken before the directory exists, so a sweep never sees it unlocked.
        self._lock.acquire()
        self.path = parent / self.name
        try:
            self.path.mkdir(mode=0o700)
        except BaseException:
            self._lock.release()
            raise

    def remove(self) -> None:
        """Remove the directory, then release its lock. Idempotent."""
        if not self._lock.is_locked:
            return
        try:
            shutil.rmtree(self.path, ignore_errors=True)
        finally:
            self._lock.release()
        # A sweep may hold it now (Windows cannot unlink it then); that sweep unlinks it.
        with contextlib.suppress(OSError):
            self._lock_path.unlink()

    def leave(self) -> None:
        """Release the lock and keep the directory, for :func:`dead_run` to find."""
        if self._lock.is_locked:
            self._lock.release()


@contextlib.contextmanager
def run_directory(parent: Path | None) -> Generator[Path]:
    """A run's own directory, removed after it: in the system temp directory, or under
    *parent* (a store's ``run_dir_parent``), held by a lock the run keeps until it ends,
    so a sweep removes it only once its process is gone.
    """
    if parent is None:
        with tempfile.TemporaryDirectory() as path:
            yield Path(path)
        return
    run = HeldRun(parent)
    try:
        yield run.path
    finally:
        run.remove()


def run_names(parent: Path) -> list[str]:
    """The run directories under *parent*, live or not."""
    if not parent.is_dir():
        return []
    return sorted(entry.name for entry in parent.iterdir() if entry.is_dir())


@contextlib.contextmanager
def dead_run(parent: Path, name: str) -> Generator[Path | None]:
    """Run *name*'s directory, its lock held here, or ``None`` while its run lives or
    when there is no such directory. If the body removed the directory, its lock goes too.
    """
    lock_path = parent / f"{name}.lock"
    lock = FileLock(lock_path, timeout=0)
    try:
        lock.acquire()
    except Timeout:
        acquired = False
    else:
        acquired = True
    if not acquired:
        yield None
        return
    path = parent / name
    try:
        yield path if path.is_dir() else None
    finally:
        lock.release()
    if not path.exists():
        with contextlib.suppress(OSError):
            lock_path.unlink()
