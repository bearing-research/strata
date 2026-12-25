"""A run's own directory under a parent, held by a lock its run keeps until it ends.

A directory whose lock is free belongs to no live run: its process died, or (on a worker)
it gave its result to no one and left the directory for the server to collect. Light on
imports, since a worker uses it too.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import stat
import tempfile
import uuid
from collections.abc import Generator
from pathlib import Path

from filelock import FileLock, Timeout

# The server's alone: another user able to open a lock (a harness user reaching the shared
# inputs) could hold it, and a crashed run's directory would never be swept.
_LOCK_MODE = 0o600


def make_own_directory(root: Path) -> None:
    """Make *root* if it is missing, and close it to other users.

    Raises:
        RuntimeError: it is a link, a file or another user's.
    """
    with contextlib.suppress(FileExistsError):  # not a directory: refused below
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not root.is_dir() or root.is_symlink():
        raise RuntimeError(f"{root} is not a directory of this user's own")
    if os.name != "nt":
        # In a shared temp directory another user could have made it first.
        info = root.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
            raise RuntimeError(f"{root} is not a directory of this user's own")
        if stat.S_IMODE(info.st_mode) & 0o077:
            root.chmod(0o700)


class HeldRun:
    """A new run directory under *parent* and the lock that says its run is live.

    The lock is released by :meth:`remove`, or by :meth:`leave`, which keeps the
    directory. Any thread may call either: a worker removes a run once its response is sent.
    """

    def __init__(self, parent: Path):
        self.name = uuid.uuid4().hex
        self._lock_path = parent / f"{self.name}.lock"
        self._lock = FileLock(self._lock_path, mode=_LOCK_MODE, thread_local=False)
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
        # A sweep may hold them now (Windows cannot unlink them then); it unlinks them.
        for path in (self._lock_path, self._lock_path.with_suffix(".use.lock")):
            with contextlib.suppress(OSError):
                path.unlink()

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


# How long one look at a dead run waits for another's (a sweep, a listing, a file read).
_USE_WAIT_SECONDS = 5.0


@contextlib.contextmanager
def dead_run(parent: Path, name: str) -> Generator[Path | None]:
    """Run *name*'s directory, its lock held here, or ``None`` while its run lives or
    when there is no such directory. If the body removed the directory, its locks go too.

    Two looks take turns on a lock of their own, so one never takes the other's hold
    of the run's lock for a live run.
    """
    use_path = parent / f"{name}.use.lock"
    lock_path = parent / f"{name}.lock"
    use = FileLock(use_path, timeout=_USE_WAIT_SECONDS, mode=_LOCK_MODE)
    lock = FileLock(lock_path, timeout=0, mode=_LOCK_MODE)
    try:
        use.acquire()
    except Timeout:
        yield None  # another look holds it this long: taken for live
        return
    try:
        try:
            lock.acquire()
        except Timeout:
            yield None
            return
        path = parent / name
        try:
            yield path if path.is_dir() else None
        finally:
            lock.release()
    finally:
        use.release()
    if not path.exists():
        for stale in (lock_path, use_path):
            with contextlib.suppress(OSError):
                stale.unlink()
