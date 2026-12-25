"""A worker's copies of the inputs its cells were sent, so a run fetches only new ones.

A server's manifest gives each input's sha256, and that is the entry's key: two notebooks,
or two servers, that send the same bytes share one copy. An entry is checked against its
key each time it is read, as a cell runs as the worker's own user and could have written
to it.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import recondo

logger = logging.getLogger(__name__)

DEFAULT_MAX_BYTES = 10 * 1024**3
# Of the disk, at most, by default: a small box needs the room for its cells.
_DISK_SHARE = 10
_CHUNK_BYTES = 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class _Digest:
    """A sha256 as recondo takes a key. It says all there is to say of the bytes, so there
    is one tenant."""

    sha256: str
    tenant: str = ""

    def hex(self) -> str:
        return self.sha256


class _OtherBytes(Exception):
    """What was copied is not what its digest says."""


def _copy(source: BinaryIO, target: BinaryIO, sha256: str) -> None:
    hasher = hashlib.sha256()
    while chunk := source.read(_CHUNK_BYTES):
        hasher.update(chunk)
        target.write(chunk)
    if hasher.hexdigest() != sha256:
        raise _OtherBytes


class InputCache:
    """Inputs by their sha256, under *root*, for every worker process of this user."""

    def __init__(self, root: Path, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        self._store = recondo.Cache(root, max_bytes=max_bytes)

    def fetch(self, sha256: str, target: Path, max_bytes: int) -> bool:
        """Write the input to *target*, if it is here and at most *max_bytes*."""
        key = _Digest(sha256)
        path = self._store.get_path(key)
        if path is None:
            return False
        try:
            with path.open("rb") as source:
                if os.fstat(source.fileno()).st_size > max_bytes:
                    return False  # the download refuses it
                with target.open("wb") as out:
                    _copy(source, out, sha256)
            with contextlib.suppress(OSError):
                os.utime(path)  # evicted by last use, not by age
            return True
        except _OtherBytes:
            logger.warning("A cached input was changed, and is downloaded again: %s", path)
            self._store.delete(key)
        except OSError as exc:
            # Evicted since, or a disk that fails or is full, which the download meets too.
            logger.info("A cached input could not be used: %s", exc)
        return False

    def add(self, sha256: str, source: Path) -> None:
        """Keep a copy of a downloaded input, unless it is not what the manifest said."""
        try:
            with source.open("rb") as file:
                self._store.put_stream(_Digest(sha256), lambda out: _copy(file, out, sha256))
        except _OtherBytes:
            logger.warning("Not cached: an input's bytes are not the ones of %s", sha256)
        except OSError as exc:
            logger.warning("Not cached: an input could not be read back: %s", exc)


def open_input_cache() -> InputCache | None:
    """This machine's cache, or ``None`` when it is off or cannot be opened.

    ``STRATA_WORKER_INPUT_CACHE_DIR`` and ``STRATA_WORKER_INPUT_CACHE_MAX_BYTES``, read
    directly: a worker is not a Strata server and has no server config.
    """
    try:
        configured = os.environ.get("STRATA_WORKER_INPUT_CACHE_DIR")
        root = Path(configured) if configured else Path.home() / ".strata" / "worker_inputs"
        limit = os.environ.get("STRATA_WORKER_INPUT_CACHE_MAX_BYTES")
        if limit and int(limit) <= 0:
            return None
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        max_bytes = (
            int(limit)
            if limit
            else min(DEFAULT_MAX_BYTES, shutil.disk_usage(root).total // _DISK_SHARE)
        )
        return InputCache(root, max_bytes)
    # RuntimeError: no home directory.
    except (OSError, RuntimeError, ValueError) as exc:
        logger.warning("Inputs are not cached, and every run downloads its own: %s", exc)
        return None


def is_sha256(value: object) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None
