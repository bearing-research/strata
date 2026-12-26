"""The environment registry: a locked environment fetched rather than built.

Workers (``strata.notebook.worker_env``) and a server's shared environments
(``strata.notebook.shared_env``) ask the same path,
``<registry>/<lock key>/<interpreter>/<platform>``, for a ``.tar.gz`` of the
environment directory. A redirect is followed, so a registry can hand out the
object store's own URL.
"""

from __future__ import annotations

import os
import shutil
import tarfile
import tempfile
import zlib
from pathlib import Path

import httpx

# Written last on success: a directory without it is a dead install to redo.
COMPLETE_MARKER = ".strata-env-complete"


class EnvRegistryError(RuntimeError):
    """The registry answered with something other than an environment or a 404."""


def fetch(url: str, env_dir: Path, *, timeout: float) -> bool:
    """Unpack *url* into *env_dir*; False when the registry has no such environment."""
    with tempfile.TemporaryDirectory(dir=env_dir.parent) as scratch:
        archive = Path(scratch) / "environment.tar.gz"
        try:
            with httpx.stream("GET", url, timeout=timeout, follow_redirects=True) as response:
                if response.status_code == 404:
                    return False
                response.raise_for_status()
                with open(archive, "wb") as out:
                    for chunk in response.iter_bytes():
                        out.write(chunk)
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            raise EnvRegistryError(f"could not fetch environment from {url}: {exc}") from exc
        unpacked = Path(scratch) / "environment"
        try:
            with tarfile.open(archive) as tar:
                tar.extractall(unpacked, filter="data")
            # The caller's to write, once it has looked at what arrived.
            (unpacked / COMPLETE_MARKER).unlink(missing_ok=True)
            shutil.rmtree(env_dir, ignore_errors=True)
            os.replace(unpacked, env_dir)
        except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
            raise EnvRegistryError(f"could not unpack environment from {url}: {exc}") from exc
    return True
