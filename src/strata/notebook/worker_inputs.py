"""A worker's copies of the inputs its cells were sent, so a run fetches only new ones.

A server's manifest gives each input's sha256, and an entry's name and its encryption key
both come from that: two notebooks, or two servers, that send the same bytes share one
copy. A cell runs as the worker's own user, so it can read and write every entry here. It
can make sense of one only with the input's sha256, which the disk does not hold, and an
entry is checked against that sha256 each time it is read.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import logging
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import recondo
from cryptography.hazmat.primitives.ciphers import Cipher, CipherContext, algorithms, modes

from strata.notebook.run_dirs import make_own_directory

logger = logging.getLogger(__name__)

_DEFAULT_BYTES = 10 * 1024**3
_DISK_SHARE = 10
_CHUNK_BYTES = 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class _Digest:
    """An input's sha256 as recondo takes a key. It says all there is to say of the bytes,
    so there is one tenant."""

    sha256: str
    tenant: str = ""

    def _derive(self, use: bytes) -> bytes:
        return hmac.digest(bytes.fromhex(self.sha256), use, "sha256")

    def hex(self) -> str:
        """The entry's name, which does not tell the sha256."""
        return self._derive(b"strata worker input name").hex()

    def cipher(self) -> CipherContext:
        """What seals the bytes, and opens them: in counter mode the two are one.

        The counter can start at zero: a key is one input's, so it never seals two. The
        sha256 is checked on opening, so the mode need not vouch for the bytes itself.
        """
        key = self._derive(b"strata worker input key")
        return Cipher(algorithms.AES256(key), modes.CTR(bytes(16))).encryptor()


class _OtherBytes(Exception):
    """What was copied is not what its digest says."""


def _seal(source: BinaryIO, target: BinaryIO, digest: _Digest) -> None:
    hasher, cipher = hashlib.sha256(), digest.cipher()
    while chunk := source.read(_CHUNK_BYTES):
        hasher.update(chunk)
        target.write(cipher.update(chunk))
    if hasher.hexdigest() != digest.sha256:
        raise _OtherBytes


def _open(source: BinaryIO, target: BinaryIO, digest: _Digest) -> None:
    hasher, cipher = hashlib.sha256(), digest.cipher()
    while sealed := source.read(_CHUNK_BYTES):
        chunk = cipher.update(sealed)
        hasher.update(chunk)
        target.write(chunk)
    if hasher.hexdigest() != digest.sha256:
        raise _OtherBytes


class InputCache:
    """Inputs by their sha256, under *root*, for every worker process of this user.

    It holds *max_bytes* at most, and less when the disk has under *keep_free* left: a run
    needs that room, and does not know that it could be had from here.
    """

    def __init__(self, root: Path, max_bytes: int, keep_free: int) -> None:
        self.max_bytes = max_bytes
        self.keep_free = keep_free
        self._store = recondo.Cache(root, max_bytes=max_bytes)

    def _room_for(self, size: int) -> bool:
        """Whether the disk has *size* to spare, once entries went for it if need be."""

        def missing() -> int:
            return size + self.keep_free - shutil.disk_usage(self._store.root).free

        if (short := missing()) <= 0:
            return True
        # Looks at the root: ``size_bytes`` leaves out what other processes put since.
        held = self._store.evict(to_bytes=self.max_bytes).size_bytes
        if size and held < short:
            return False  # an input that would not fit even then costs the others nothing
        self._store.evict(to_bytes=max(0, held - short))
        return missing() <= 0

    def fetch(self, sha256: str, target: Path, max_bytes: int) -> bool:
        """Write the input to *target*, if it is here and at most *max_bytes*."""
        key = _Digest(sha256)
        try:
            self._room_for(0)  # for the run, whether or not its input is here
            path = self._store.get_path(key)
            if path is None:
                return False
            with path.open("rb") as source:
                if os.fstat(source.fileno()).st_size > max_bytes:
                    return False  # the download refuses it
                with target.open("wb") as out:
                    _open(source, out, key)
            # recondo records a use at most once a minute, too coarse for inputs this large.
            with contextlib.suppress(OSError):
                os.utime(path)
            return True
        except _OtherBytes:
            logger.warning("A cached input was changed, and is downloaded again: %s", path)
            self._store.delete(key)
        except OSError as exc:
            # Evicted since, or a disk that fails or is full, which the download meets too.
            logger.info("A cached input could not be used: %s", exc)
        return False

    def add(self, sha256: str, source: Path) -> None:
        """Keep a sealed copy of a downloaded input, unless it is not what the manifest said."""
        try:
            size = source.stat().st_size
            if size >= self.max_bytes or not self._room_for(size):
                logger.info("Not cached: there is no room for an input of %d bytes", size)
                return
            key = _Digest(sha256)
            with source.open("rb") as file:
                self._store.put_stream(key, lambda out: _seal(file, out, key))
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
        make_own_directory(root)
        share = min(_DEFAULT_BYTES, shutil.disk_usage(root).total // _DISK_SHARE)
        return InputCache(root, int(limit) if limit else share, keep_free=share)
    # RuntimeError: no home directory, or the root is not this user's.
    except (OSError, RuntimeError, ValueError) as exc:
        logger.warning("Inputs are not cached, and every run downloads its own: %s", exc)
        return None


def is_sha256(value: object) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None
