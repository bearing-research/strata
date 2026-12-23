"""The contents of a local database's files, for the drivers that open one (SQLite, DuckDB)."""

from __future__ import annotations

from pathlib import Path

from strata.notebook.mounts import STALENESS_READ_BYTES, local_digests


def file_signals(path: Path, wal: Path, digests_path: Path) -> list[bytes]:
    """The contents of the database file and its write-ahead log, what a query reads."""
    return [
        f"{candidate.name}:{_content(candidate, digests_path)}".encode()
        for candidate in (path, wal)
    ]


def _content(path: Path, digests_path: Path) -> str:
    """*path*'s digest as a local mount's file gets it (:func:`local_digests`), its stat
    when it has none and is too large to read before every run, or ``absent``: a WAL a
    checkpoint removed between the look and the read is absent too."""
    try:
        # A database written all the time has a new stat on every commit.
        digests = local_digests(path, digests_path, read_bytes=STALENESS_READ_BYTES)
        if digests is None:
            # What the digest cache trusts; a copy over it gets a new ctime.
            st = path.stat()
            return f"stat:{st.st_dev}:{st.st_ino}:{st.st_size}:{st.st_mtime_ns}:{st.st_ctime_ns}"
    except FileNotFoundError:
        return "absent"
    return digests.get(path.name, "absent")
