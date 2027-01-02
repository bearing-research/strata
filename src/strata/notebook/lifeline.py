"""Kill a cell subprocess's process group when the process that spawned it dies.

The spawner keeps the only write end of a pipe and the child inherits the read end
(``pass_fds``), so the child reads EOF exactly when every copy of the write end is
gone: the spawner exited or was killed.

Stdlib only: the harness and the pool worker load it by path from the notebook venv.
"""

from __future__ import annotations

import os
import signal
import stat
import subprocess
import sys
import threading

LIFELINE_FD_ENV = "STRATA_LIFELINE_FD"

_pipe: tuple[int, int] | None = None


def lifeline_handoff() -> tuple[tuple[int, ...], dict[str, str]]:
    """The ``pass_fds`` and env entries that hand a child the lifeline.

    One pipe per process, never written to. Empty on Windows, which keeps no
    lifeline. The child must lead its own process group: on EOF it kills that group.
    """
    global _pipe
    if sys.platform == "win32":
        return (), {}
    if _pipe is None:
        _pipe = os.pipe()  # both ends non-inheritable, so other children never get them
    return (_pipe[0],), {LIFELINE_FD_ENV: str(_pipe[0])}


def lifeline_command(argv: list[str]) -> list[str]:
    """*argv* run under a Python that watches the lifeline for it.

    For children that cannot watch one themselves (Rscript, ssh). The caller still
    passes the handoff and starts the wrapper as a process-group leader.
    """
    if sys.platform == "win32":
        return argv
    return [sys.executable, "-I", __file__, *argv]


def child_returncode(status: int | None) -> int | None:
    """What the wrapper's *status* says of the child it ran, as ``Popen`` would: the signal
    that ended it, negative. The wrapper itself exits like a shell, 128 and the signal."""
    if status is not None and 128 < status < 160:
        return 128 - status
    return status


def watch_lifeline() -> None:
    """Child side: start a daemon thread that kills this process group on EOF."""
    raw = os.environ.pop(LIFELINE_FD_ENV, None)
    if raw is None:
        return
    fd = int(raw)
    try:
        is_pipe = stat.S_ISFIFO(os.fstat(fd).st_mode)
    except OSError:
        return  # not inherited (an intermediate launcher closed it)
    if not is_pipe:
        return  # the number was reused by an unrelated file; reading it would kill us
    threading.Thread(target=_await_eof, args=(fd,), name="strata-lifeline", daemon=True).start()


def _await_eof(fd: int) -> None:
    while os.read(fd, 1):  # nobody writes; only EOF matters
        continue
    os.killpg(os.getpgrp(), signal.SIGKILL)


def _run_watched(argv: list[str]) -> int:
    """Run *argv* in this process group under its lifeline; return a shell-style status."""
    watch_lifeline()
    child = subprocess.Popen(argv)
    # A group-wide signal reaches the child anyway; a terminate aimed at the wrapper alone
    # must too.
    signal.signal(signal.SIGTERM, lambda _signum, _frame: child.terminate())
    returncode = child.wait()
    return returncode if returncode >= 0 else 128 - returncode


if __name__ == "__main__":
    sys.exit(_run_watched(sys.argv[1:]))
