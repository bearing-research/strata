"""What a cell subprocess may see of the server's environment.

Unset, ``notebook_harness_env_allowlist`` passes the whole environment through
(right for a laptop). Set, the harness gets only the listed names plus a few
that any subprocess needs; ``STRATA_*`` names (proxy token, remote-store
headers, worker tokens) pass only when listed exactly, never by prefix.
``[env]`` and mount credentials travel in the manifest, so they are unaffected.
"""

from __future__ import annotations

import os
from pathlib import Path

from strata.notebook.writer import _is_sensitive_env_key

# Without these a subprocess cannot start or cannot find its interpreter,
# temp directory or locale. They are the floor, not a judgement about cells.
_ESSENTIAL_NAMES = frozenset(
    {
        "PATH",
        "HOME",
        "LANG",
        "LOGNAME",
        "USER",
        "SHELL",
        "TMPDIR",
        "TEMP",
        "TMP",
        "PWD",
        "TZ",
        # Windows: the interpreter cannot start without these.
        "SYSTEMROOT",
        "SYSTEMDRIVE",
        "COMSPEC",
        "PATHEXT",
        "WINDIR",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "PROGRAMFILES",
        "PROGRAMDATA",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
    }
)

# A cell that runs uv finds its cache and interpreters through UV_*, Python
# start-up reads PYTHON*, and R and RStudio tools read R_* and RSTUDIO_*.
_ESSENTIAL_PREFIXES = ("UV_", "LC_", "PYTHON", "VIRTUAL_ENV", "R_", "RSTUDIO_")

_SECRET_PREFIX = "STRATA_"

# Index URLs: uv takes an index login embedded in them (``https://user:pass@host/simple``).
_UV_INDEX_URL_NAMES = frozenset(
    {"UV_INDEX", "UV_INDEX_URL", "UV_EXTRA_INDEX_URL", "UV_DEFAULT_INDEX"}
)


def _essential(name: str) -> bool:
    """In the floor, minus credentials: a private index's login or a publish token is
    for the server's ``uv sync``, not for every cell. Listed by name, one still passes."""
    if name in _ESSENTIAL_NAMES:
        return True
    if not name.startswith(_ESSENTIAL_PREFIXES) or _is_sensitive_env_key(name):
        return False
    if name.startswith("UV_PUBLISH_") or name in _UV_INDEX_URL_NAMES:
        return False
    return not (name.startswith("UV_INDEX_") and name.endswith(("_USERNAME", "_URL")))


def _allowed(name: str, allowlist: list[str]) -> bool:
    if _essential(name):
        return True
    for entry in allowlist:
        if entry.endswith("*"):
            # Prefix rules deliberately cannot reach STRATA_*: a rule broad enough to
            # catch a credential by accident is what this setting exists to prevent.
            if name.startswith(entry[:-1]) and not name.startswith(_SECRET_PREFIX):
                return True
        elif name == entry:
            return True
    return False


def harness_env(allowlist: list[str] | None, extra: dict[str, str] | None = None) -> dict[str, str]:
    """The environment to spawn a cell subprocess with.

    An empty or ``None`` ``allowlist`` returns the server's environment unchanged.
    ``extra`` is applied after filtering (internal fd hand-offs to the batch
    harness, not subject to the allowlist).
    """
    if not allowlist:
        return {**os.environ, **(extra or {})}

    kept = {name: value for name, value in os.environ.items() if _allowed(name, allowlist)}
    kept.update(extra or {})
    return kept


# The server's own choice of environment and interpreter for uv, never a cell's.
_SERVER_UV_NAMES = ("UV_PROJECT_ENVIRONMENT", "UV_PYTHON")


def in_environment(env: dict[str, str] | None, python: str | Path) -> dict[str, str] | None:
    """*env* with *python*'s virtual environment active, as ``activate`` leaves a shell.

    ``VIRTUAL_ENV`` names it and its scripts lead ``PATH``, so the ``python``, the
    ``uv pip`` and the console scripts a cell starts are the notebook's, not the
    server's. Unchanged for an interpreter in no environment (``python`` from PATH).
    """
    scripts = Path(python).parent
    if not (scripts.parent / "pyvenv.cfg").is_file():
        return env
    active = dict(os.environ if env is None else env)
    for name in _SERVER_UV_NAMES:
        active.pop(name, None)
    active["VIRTUAL_ENV"] = str(scripts.parent)
    project = _project_scripts(scripts.parent)
    extra = [project] if project is not None else []
    if project is not None:
        # A conda environment's (pixi's): Windows keeps its interpreter at the root, its
        # console scripts in Scripts and its libraries in Library/bin.
        prefix = project if (project / "conda-meta").is_dir() else project.parent
        if (prefix / "conda-meta").is_dir():
            active["CONDA_PREFIX"] = str(prefix)
            if prefix == project:
                extra += [prefix / "Scripts", prefix / "Library" / "bin"]
    path = [str(scripts), *map(str, extra), active.get("PATH", "")]
    active["PATH"] = os.pathsep.join(filter(None, path))
    return active


def _project_scripts(venv: Path) -> Path | None:
    """The scripts of the project environment a scratchpad's overlay *venv* runs on, after
    its own on ``PATH``: what an import may start (an editable meson build's cython, ninja)."""
    import json

    from strata.notebook.env import OVERLAY_STATE

    try:
        found = json.loads((venv / OVERLAY_STATE).read_text()).get("project_scripts")
    except (OSError, ValueError):
        return None
    return Path(found) if isinstance(found, str) else None


def configured_allowlist() -> list[str]:
    """The allowlist from the running server, or from a freshly loaded config.

    The warm pool has no executor or session to read config through, so it
    reads the setting here rather than skip the filter.
    """
    from strata.config import StrataConfig
    from strata.serving import server_config

    config = server_config() or StrataConfig.load()
    return list(getattr(config, "notebook_harness_env_allowlist", []) or [])
