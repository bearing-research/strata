"""A scratchpad's environment: its project's when it has one, else one of its own.

A pixi project's is one of its installed pixi environments. Otherwise the project's
environment is found by asking uv with a dry run, which changes nothing;
whether uv manages it is decided by files (a ``uv.lock``, a ``[tool.uv]`` table), since
the dry run succeeds on any ``pyproject.toml``. Cells run in an overlay venv,
``.venv-overlay``, which adds the project's site-packages and only the runtime packages
the project lacks, so the project's versions win.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from strata.notebook.env import ATTACHED_IDENTITY, OVERLAY_DIR, OVERLAY_STATE

# The interpreter a scratchpad's cells run in instead (``--python``); the daemon reads it.
PYTHON_OVERRIDE = "STRATA_SCRATCH_PYTHON"

if TYPE_CHECKING:
    from strata.notebook.dependencies import _UvCommandResult
    from strata.notebook.env_backend import _StreamCallback

_PTH = "_strata_project.pth"
_TIMEOUT = 600
# What the identity was probed from, and what to observe to know it still holds.
_OBSERVED = ".strata-observed.json"
# A probe imports the warm list (torch, say), so it may take a while: all its rounds.
_PROBE_TIMEOUT = 300
# Each round with a dropped warm entry shortens the list; one this unsettled loads none.
_WARM_ROUNDS = 5
# An owned scratchpad's E, beside its own ``.venv`` (which ``uv sync`` may rebuild).
_OWNED = Path(".strata") / "environment"
_HARNESS = Path(__file__).parent / "harness.py"

logger = logging.getLogger(__name__)

# Each runtime package's installed version: None for one missing, "" for one importable
# with no metadata to say.
_PROJECT_PROBE = """\
import importlib.metadata, importlib.util, json, site, sys

def version(name):
    if importlib.util.find_spec(name) is None:
        return None
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return ""

print(json.dumps({
    "base": sys._base_executable,
    "site": site.getsitepackages(),
    "versions": {n: version(n) for n in sys.argv[1:]},
}))
"""


def venv_python(venv: Path) -> Path:
    return venv / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")


def _is_venv(path: Path) -> bool:
    return (path / "pyvenv.cfg").is_file()


@dataclass(frozen=True)
class ProjectEnv:
    """Where a scratchpad's cells run, and what chose it."""

    anchor: Path
    mode: Literal["attached", "owned"]
    # The project environment's interpreter, when attached.
    python: Path | None
    # uv, VIRTUAL_ENV, .venv, STRATA_SCRATCH_PYTHON, or why the scratchpad owns one.
    how: str
    # uv manages it, and its dry run reported changes: it is run as it is, and said so.
    behind: bool = False
    # Why no cell runs: uv cannot plan it, or no pixi environment can be chosen.
    unplanned: str | None = None
    # The files whose change means detecting again.
    watched: tuple[Path, ...] = field(default=())

    def record(self) -> dict[str, str]:
        """What :func:`write_record` keeps of it."""
        if self.python is None:
            return {"mode": self.mode, "found_by": self.how}
        return {
            "mode": self.mode,
            "attach": str(self.python),
            "found_by": self.how,
            # Where the project's own commands run: a folder below the root, at times.
            "project": str(self.anchor),
        }


# Runtime state: it follows the machine and the launch, so not ``notebook.toml``.
_RECORD = Path(".strata") / "scratchpad_environment.json"


def write_record(notebook_dir: Path, env: ProjectEnv) -> None:
    """Record where the scratchpad's cells run, for the next open and for reports."""
    record = env.record()
    if read_record(notebook_dir) == record:
        return
    path = notebook_dir / _RECORD
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".json.partial")
    partial.write_text(json.dumps(record, indent=2) + "\n")
    os.replace(partial, path)


def read_record(notebook_dir: Path) -> dict[str, str] | None:
    try:
        return json.loads((Path(notebook_dir) / _RECORD).read_text())
    except FileNotFoundError:
        return None


def detect(
    anchor: Path, environ: dict[str, str] | None = None, scratchpad: Path | None = None
) -> ProjectEnv:
    """The environment *anchor*'s scratchpad runs in; *scratchpad* holds its local choice
    of pixi environment, if any."""
    environ = dict(os.environ) if environ is None else environ
    watched = (anchor / "pyproject.toml", anchor / "uv.lock", anchor / ".venv")
    override = environ.get(PYTHON_OVERRIDE)
    if override:
        return ProjectEnv(anchor, "attached", Path(override), PYTHON_OVERRIDE)
    # Before uv: a project that moved to pixi may keep a uv.lock or a .venv from before.
    pixi = _pixi(anchor, environ, watched, scratchpad)
    if pixi is None:
        return _project(anchor, environ, watched, scratchpad)
    if pixi.unplanned is None or pixi.how != _PIXI_UNINSTALLED:
        return pixi
    # No pixi environment installed or named: one a uv or a .venv user made, if any,
    # until a pixi one is installed; else pixi's refusal, not an environment of its own.
    found = _project(anchor, environ, watched, scratchpad)
    if found.mode == "attached":
        return replace(found, watched=tuple(dict.fromkeys((*found.watched, *pixi.watched))))
    return replace(pixi, how="pixi")


def _project(
    anchor: Path, environ: dict[str, str], watched: tuple[Path, ...], scratchpad: Path | None
) -> ProjectEnv:
    """The environment *anchor*'s scratchpad runs in when pixi does not choose it."""
    found = _dry_run(anchor, environ)
    unplanned = None
    if not isinstance(found, tuple):
        # uv's, but uv cannot plan it (a broken lock, an unresolvable dependency): its
        # error is reported and no cell runs, rather than a fresh environment of its own.
        unplanned = "uv cannot plan the project's environment" + (f": {found}" if found else "")
        found = None
        workspace = _locked_root(anchor)
        if _uv_managed(anchor, workspace):
            found = workspace, workspace / environ.get("UV_PROJECT_ENVIRONMENT", ".venv"), True
    if found is not None:
        workspace, environment, pending = found
        if _uv_managed(anchor, workspace):
            return ProjectEnv(
                anchor,
                "attached",
                venv_python(environment),
                "uv",
                behind=pending,
                unplanned=unplanned,
                watched=tuple(dict.fromkeys((*watched, *_workspace_files(workspace)))),
            )

    active = environ.get("VIRTUAL_ENV")
    # `uv run` and uvx set it to the environment Strata itself runs in, not the project's.
    if active and Path(active).resolve() != Path(sys.prefix).resolve() and _is_venv(Path(active)):
        return ProjectEnv(
            anchor, "attached", venv_python(Path(active)), "VIRTUAL_ENV", watched=watched
        )
    if _is_venv(anchor / ".venv"):
        return ProjectEnv(
            anchor, "attached", venv_python(anchor / ".venv"), ".venv", watched=watched
        )
    child = _only_child_project(anchor)
    if child is not None:
        # A repository whose Python project is one folder (``backend/``): its environment.
        found = detect(child, environ, scratchpad)
        if found.mode == "attached":
            # The root's listing too: a second project there is detected again.
            both = (*watched, anchor, *found.watched)
            return replace(found, watched=tuple(dict.fromkeys(both)))
    return ProjectEnv(anchor, "owned", None, "no project environment", watched=watched)


# A Python project at the root, by the files that describe one.
_ROOT_PROJECT = ("pyproject.toml", "setup.py", "setup.cfg", "requirements.txt")


# The pixi environment chosen for a scratchpad (`strata scratch env`): a local choice, in
# the scratchpad, which git ignores.
PIXI_CHOICE = Path(".strata") / "pixi_environment"


def _pixi_manifest(anchor: Path) -> Path | None:
    manifest = anchor / "pixi.toml"
    if manifest.is_file():
        return manifest
    manifest = anchor / "pyproject.toml"
    return manifest if _has_tool(manifest, "pixi") else None


def _pixi_root(anchor: Path) -> tuple[Path, Path] | None:
    """The pixi project *anchor* is in and its manifest: the nearest directory at or above
    it with either, as pixi finds it, within its repository and below home."""
    home = Path.home()
    for directory in [anchor, *anchor.parents]:
        manifest = _pixi_manifest(directory)
        if manifest is not None:
            return directory, manifest
        if (directory / ".git").exists() or directory == home:
            break
    return None


def pixi_environments(anchor: Path) -> tuple[Path, list[str]] | None:
    """The pixi project *anchor* is in, or its one folder project's, and the environments
    installed there; ``None`` when pixi manages neither."""
    child = _only_child_project(anchor)
    for start in (anchor, *([child] if child is not None else [])):
        found = _pixi_root(start)
        if found is not None:
            return found[0], _installed_pixi(found[0])
    return None


def _installed_pixi(root: Path) -> list[str]:
    try:
        envs = (root / ".pixi" / "envs").iterdir()
        return sorted(d.name for d in envs if (d / "conda-meta").is_dir())
    except OSError:
        return []


def chosen_pixi_environment(scratchpad: Path) -> str | None:
    try:
        return (scratchpad / PIXI_CHOICE).read_text().strip() or None
    except FileNotFoundError:
        return None


# What :func:`_pixi` reports for a pixi project with no environment installed or named,
# which :func:`detect` may run in another one the user made instead.
_PIXI_UNINSTALLED = "pixi, none installed"


def _pixi(
    anchor: Path, environ: dict[str, str], watched: tuple[Path, ...], scratchpad: Path | None
) -> ProjectEnv | None:
    """*anchor*'s pixi environment, when pixi manages it: the scratchpad's choice, else
    the ``pixi shell`` the daemon started in, else ``default``, else the only one
    installed; never installed by the scratchpad."""
    found = _pixi_root(anchor)
    if found is None:
        return None
    root, manifest = found
    envs = root / ".pixi" / "envs"
    # The listing: an environment installed later is detected again; a choice made later.
    choice = [scratchpad / PIXI_CHOICE] if scratchpad is not None else []
    watched = tuple(dict.fromkeys((*watched, manifest, root / "pixi.lock", envs, *choice)))
    installed = _installed_pixi(root)
    shell = environ.get("PIXI_PROJECT_ROOT") or environ.get("PIXI_WORKSPACE_ROOT")
    active = environ.get("PIXI_ENVIRONMENT_NAME")
    if not (shell and active and Path(shell).resolve() == root.resolve()):
        active = None
    # Chosen beats the shell: the daemon keeps the environment of whoever started it.
    chosen = chosen_pixi_environment(scratchpad) if scratchpad is not None else None
    name = (
        chosen
        or active
        or ("default" if "default" in installed else installed[0] if len(installed) == 1 else None)
    )
    prefix = envs / (name or "default")
    shell_prefix = Path(environ.get("CONDA_PREFIX") or envs)
    if name is not None and name == active and (shell_prefix / "conda-meta").is_dir():
        # Wherever pixi keeps it (``detached-environments``).
        prefix = shell_prefix
    how = "pixi"
    unplanned = None
    if name is None and installed:
        where = scratchpad.parent if scratchpad is not None else root
        unplanned = (
            f"pixi environments {', '.join(installed)} are installed and none is `default`, "
            f"so the scratchpad cannot choose: choose one with `strata scratch env <name> "
            f"--root {where}`, or start the agent from `pixi shell -e <name>` in {root}"
        )
    elif not (prefix / "conda-meta").is_dir():
        flag = f" -e {name}" if name else ""
        unplanned = (
            f"pixi environment {name or 'default'} is not installed, and the scratchpad "
            f"never installs it: run `pixi install{flag}` in {root}"
        )
        if name is None:
            how = _PIXI_UNINSTALLED
    return ProjectEnv(
        root, "attached", _conda_python(prefix), how, unplanned=unplanned, watched=watched
    )


def _conda_python(prefix: Path) -> Path:
    """A conda environment's interpreter, which Windows keeps at its root."""
    return prefix / ("python.exe" if sys.platform == "win32" else "bin/python")


def _only_child_project(anchor: Path) -> Path | None:
    """The one folder directly below *anchor* holding a ``pyproject.toml``, when *anchor*
    is no Python project; never a hidden one or a notebook, whose ``pyproject.toml`` is
    its own."""
    if any((anchor / name).is_file() for name in _ROOT_PROJECT):
        return None
    try:
        children = [
            d
            for d in anchor.iterdir()
            if not d.name.startswith(".")
            and (d / "pyproject.toml").is_file()
            and not (d / "notebook.toml").is_file()
        ]
    except OSError:
        return None
    return children[0] if len(children) == 1 else None


def _locked_root(anchor: Path) -> Path:
    """The nearest directory at or above *anchor* with a ``uv.lock``, within its repository
    and below home; else *anchor*."""
    home = Path.home()
    for directory in [anchor, *anchor.parents]:
        if (directory / "uv.lock").is_file():
            return directory
        if (directory / ".git").exists() or directory == home:
            break
    return anchor


def _project_uv_vars(environ: dict[str, str]) -> dict[str, str]:
    """The user's own settings for which environment and interpreter uv uses, which
    :func:`~strata.notebook.dependencies.uv_env` drops for a notebook's commands."""
    return {k: environ[k] for k in ("UV_PROJECT_ENVIRONMENT", "UV_PYTHON") if k in environ}


def _dry_run(anchor: Path, environ: dict[str, str]) -> tuple[Path, Path, bool] | str | None:
    """The workspace root, the environment and whether a sync would change anything, as
    ``uv sync --dry-run`` from *anchor* reports them; uv's error when it fails, ``None``
    when it cannot run or says nothing readable."""
    from strata._uv_runtime import resolve_uv
    from strata.notebook.dependencies import uv_env

    uv = resolve_uv(users_project=True)
    if uv is None:
        return None
    try:
        done = subprocess.run(
            # Inexact, as the sync it plans: what the lock lacks is not a change.
            [uv, "sync", "--dry-run", "--inexact", "--output-format", "json"],
            cwd=anchor,
            env=uv_env(extra=_project_uv_vars(environ)),
            capture_output=True,
            text=True,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if done.returncode != 0:
        return done.stderr.strip() or None
    return parse_dry_run(done.stdout, done.stderr, anchor)


_TEXT_ENVIRONMENT = re.compile(r"^Would (?:use|create) project environment at: (.+)$", re.M)


def parse_dry_run(stdout: str, stderr: str, cwd: Path) -> tuple[Path, Path, bool] | None:
    """What :func:`_dry_run` reads. The JSON is marked preview, so the text lines are the
    fallback; from those the workspace is the environment's parent and a sync always runs."""
    try:
        data = json.loads(stdout)
        workspace = Path(data["project"]["workspace"]["path"])
        environment = Path(data["sync"]["environment"]["path"])
        pending = (
            data["sync"]["action"] != "check"
            or bool(data["sync"].get("changes"))
            or data.get("lock", {}).get("action", "check") != "check"
        )
        return workspace, environment, pending
    except (ValueError, KeyError, TypeError):
        pass
    match = _TEXT_ENVIRONMENT.search(stderr)
    if match is None:
        return None
    environment = cwd / match.group(1).strip()
    return environment.parent, environment, True


def _has_tool(pyproject: Path, name: str) -> bool:
    try:
        with open(pyproject, "rb") as f:
            data = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return False
    tool = data.get("tool")
    return isinstance(tool, dict) and isinstance(tool.get(name), dict)


def _uv_managed(anchor: Path, workspace: Path) -> bool:
    return (
        (workspace / "uv.lock").is_file()
        or _has_tool(anchor / "pyproject.toml", "uv")
        or _has_tool(workspace / "pyproject.toml", "uv")
    )


def _workspace_files(workspace: Path) -> list[Path]:
    """The workspace's lock and every member's ``pyproject.toml``, as its lock names them."""
    files = [workspace / "pyproject.toml", workspace / "uv.lock"]
    try:
        with open(workspace / "uv.lock", "rb") as f:
            packages = tomllib.load(f).get("package", [])
    except (OSError, tomllib.TOMLDecodeError):
        return files
    for package in packages if isinstance(packages, list) else []:
        source = package.get("source") if isinstance(package, dict) else None
        if not isinstance(source, dict):
            continue
        for kind in ("editable", "virtual"):
            path = source.get(kind)
            if isinstance(path, str) and path != ".":
                files.append(workspace / path / "pyproject.toml")
    return files


def fingerprint(paths: tuple[Path, ...] | list[Path]) -> tuple[tuple[str, int, int] | None, ...]:
    """Each path's modification time and size, ``None`` for one that is missing."""
    seen: list[tuple[str, int, int] | None] = []
    for path in paths:
        try:
            stat = path.stat()
        except OSError:
            seen.append(None)
            continue
        seen.append((str(path), stat.st_mtime_ns, stat.st_size))
    return tuple(seen)


@dataclass
class Overlay:
    """The overlay venv once reconciled with the project environment."""

    python: Path
    # The project's site-packages: a change there (an install) means reconciling again.
    site: list[Path]
    identity: str


def _run(args: list[str], *, timeout: int = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=True, timeout=timeout)


def _uv(notebook_dir: Path, args: list[str], what: str) -> str | None:
    """Run uv on the overlay; return its error, if any."""
    from strata.notebook.dependencies import _run_uv_command

    done = _run_uv_command(notebook_dir, args, timeout=_TIMEOUT, display_name=what)
    return None if done.success else done.error


def reconcile(notebook_dir: Path, project_python: Path, runtime: list[str]) -> Overlay | str:
    """Bring ``.venv-overlay`` in line with the environment *project_python* runs in: its
    site-packages, plus the *runtime* requirements it lacks. Returns the overlay, or why
    not, which is also a project version *runtime* rules out: it cannot be shadowed."""
    # Under E's lock: a key checked meanwhile would probe a half-built overlay.
    with _identity_lock(notebook_dir, owned=False):
        return _reconcile(notebook_dir, project_python, runtime)


def _reconcile(notebook_dir: Path, project_python: Path, runtime: list[str]) -> Overlay | str:
    from packaging.requirements import Requirement
    from packaging.version import InvalidVersion

    from strata.notebook.harness_user import LocalExecutionRefused

    overlay = notebook_dir / OVERLAY_DIR
    # Gone until the overlay holds again, so a failure never leaves the old one keying cells.
    (overlay / ATTACHED_IDENTITY).unlink(missing_ok=True)
    wanted = {r.name: r for r in map(Requirement, runtime)}
    try:
        # The last line: what a ``.pth`` prints at startup comes before it.
        out = _run([str(project_python), "-c", _PROJECT_PROBE, *wanted]).stdout.strip()
        probed: dict[str, Any] = json.loads(out.splitlines()[-1] if out else "")
    except FileNotFoundError:
        return f"the project's interpreter {project_python} does not exist"
    except subprocess.CalledProcessError as exc:
        return f"the project's interpreter {project_python} failed: {exc.stderr.strip()}"
    except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
        return f"the project's interpreter {project_python} could not be asked: {exc}"

    state_path = overlay / OVERLAY_STATE
    try:
        state = json.loads(state_path.read_text())
    except (OSError, ValueError):
        state = {}
    python = venv_python(overlay)
    if state.get("base") != probed["base"] or not python.exists():
        shutil.rmtree(overlay, ignore_errors=True)
        state = {}
        error = _uv(
            notebook_dir,
            ["venv", "--no-project", "--python", probed["base"], str(overlay)],
            "uv venv",
        )
        if error is not None:
            return error

    for name, found in probed["versions"].items():
        try:
            too_old = bool(found) and not wanted[name].specifier.contains(found, prereleases=True)
        except InvalidVersion:
            too_old = False
        if too_old:
            return (
                f"the project's {name} is {found}, and the scratchpad needs {wanted[name]}; "
                "upgrade it in the project"
            )
    held = set(state.get("installed", []))
    missing = {name for name, found in probed["versions"].items() if found is None}
    # One the project has now would shadow the project's own version.
    if held - missing:
        error = _uv(
            notebook_dir,
            ["pip", "uninstall", "--python", str(python), *sorted(held - missing)],
            "uv pip uninstall",
        )
        if error is not None:
            return error
    if missing - held:
        # No dependencies: uv cannot see the project's, and one installed here would
        # shadow the project's own (the runtime packages need none).
        error = _uv(
            notebook_dir,
            [
                "pip",
                "install",
                "--no-deps",
                "--python",
                str(python),
                *(str(wanted[name]) for name in sorted(missing - held)),
            ],
            "uv pip install",
        )
        if error is not None:
            return error

    try:
        own_site = _run(
            [str(python), "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"]
        ).stdout.strip()
        # After the overlay's own site-packages, so it fills gaps and shadows nothing.
        lines = [f"import site; site.addsitedir({str(s)!r})\n" for s in probed["site"]]
        (Path(own_site) / _PTH).write_text("".join(lines))
        state = {
            "base": probed["base"],
            "installed": sorted(missing),
            "project_scripts": str(project_python.parent),
        }
        state_path.write_text(json.dumps(state, indent=2) + "\n")
        identity = _probe_identity(notebook_dir, probed["site"])
    except (
        OSError,
        subprocess.SubprocessError,
        ValueError,
        KeyError,
        LocalExecutionRefused,
    ) as exc:
        return f"the scratchpad's overlay environment could not be set up: {exc}"
    return Overlay(python=python, site=[Path(s) for s in probed["site"]], identity=identity)


def _identity_dir(notebook_dir: Path, owned: bool) -> Path:
    return notebook_dir / (_OWNED if owned else OVERLAY_DIR)


def _cell_python(notebook_dir: Path, owned: bool) -> Path:
    return venv_python(notebook_dir / (".venv" if owned else OVERLAY_DIR))


def _cell_env(notebook_dir: Path) -> tuple[dict[str, str], dict[str, Any]]:
    """The environment a cell starts with, and how it is spawned: as the cells' user."""
    from strata.notebook.harness_env import configured_allowlist, harness_env
    from strata.notebook.harness_user import identity_env, resolve_harness_user, spawn_kwargs

    user = resolve_harness_user()
    env = identity_env(harness_env(configured_allowlist()), user, notebook_dir)
    return dict(os.environ if env is None else env), spawn_kwargs(user)


# Raised when a probe would find another E with nothing observed changing, so a record
# from before is probed again. 2: the probe starts with -P, as a cell does. 3: a conda
# environment's packages.
_PROBE_FORMAT = 3


def _probe_identity(notebook_dir: Path, sites: list[str], *, owned: bool = False) -> str:
    """Probe E in the cells' interpreter (the overlay, or an owned scratchpad's ``.venv``),
    as a cell started there would find it, and record it with what proves it. The old
    identity goes first and the new one comes last, so a failure leaves none keying cells.
    """
    overlay = _identity_dir(notebook_dir, owned)
    overlay.mkdir(parents=True, exist_ok=True)
    (overlay / ATTACHED_IDENTITY).unlink(missing_ok=True)
    import time

    env, spawn = _cell_env(notebook_dir)
    warm: list[str] | None = None
    # One deadline for every round: each waits under E's lock, which every key takes.
    deadline = time.monotonic() + _PROBE_TIMEOUT
    # A warm entry that loads tracked code is dropped; a later one may have loaded it too,
    # unseen while the dropped one held it, so the rest are tried again in a fresh process.
    # A list still unsettled after that many rounds is given up: none always settles.
    for round_ in range(_WARM_ROUNDS + 1):
        if round_ == _WARM_ROUNDS:
            warm = []
        done = subprocess.run(
            [
                str(_cell_python(notebook_dir, owned)),
                "-P",  # the path a cell finds: this package's directory is not on it
                str(_HARNESS),
                "--probe-environment",
                str(notebook_dir.parent),
                "-" if warm is None else json.dumps(warm),
                *sites,
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=max(deadline - time.monotonic(), 1.0),
            cwd=notebook_dir,
            env=env,
            **spawn,
        )
        # The last line: what a ``.pth`` or an import prints comes before it.
        lines = done.stdout.strip().splitlines()
        probed = json.loads(lines[-1] if lines else "")
        if not probed["warm_dropped"]:
            break
        warm = probed["warm"]
    identity = hashlib.sha256(json.dumps(probed["identity"], sort_keys=True).encode()).hexdigest()
    record = {
        "probe": _PROBE_FORMAT,
        "sites": sites,
        "variables": probed["identity"]["variables"],
        "observed": probed["observed"],
        "anchor_listing": probed["anchor_listing"],
        "base_names": probed["base_names"],
        "base": probed["identity"]["base"],
        "roots": probed["roots"],
        "warm": probed["warm"],
    }
    _write(overlay / _OBSERVED, json.dumps(record, indent=2) + "\n")
    _write(overlay / ATTACHED_IDENTITY, identity)
    _failed.pop((Path(notebook_dir), owned), None)
    return identity


def _write(path: Path, text: str) -> None:
    import tempfile

    fd, partial = tempfile.mkstemp(prefix=path.name + ".", suffix=".partial", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(text)
        os.replace(partial, path)
    except BaseException:
        Path(partial).unlink(missing_ok=True)
        raise


def read_observed(notebook_dir: Path, *, owned: bool = False) -> dict[str, Any] | None:
    try:
        found = json.loads((_identity_dir(notebook_dir, owned) / _OBSERVED).read_text())
    except (OSError, ValueError):
        return None
    return found if isinstance(found, dict) else None


_identity_locks: dict[tuple[Path, bool], threading.Lock] = {}
_identity_locks_lock = threading.Lock()
# A probe that failed, per notebook: what it was tried against, the identity it gave, when.
_failed: dict[tuple[Path, bool], tuple[str, bytes, float]] = {}
# How long a failure stands with nothing it could see changed, before one more try.
_RETRY_SECONDS = 300.0


def _owned(notebook_dir: Path) -> bool:
    record = read_record(notebook_dir)
    return record is not None and record.get("mode") == "owned"


def environment_record(notebook_dir: Path) -> dict[str, Any] | None:
    """What a scratchpad's E was last probed from: the attached overlay's, or the owned
    environment's."""
    return read_observed(notebook_dir, owned=_owned(notebook_dir))


def base_image(notebook_dir: Path) -> tuple[str, list[str]] | None:
    """What a scratchpad's warm worker spawned now is built from: E as last found (its
    stamp) and the warm list probed with it; ``None`` before any probe, or for a notebook.
    """
    stamp = _identity_dir(notebook_dir, _owned(notebook_dir)) / ATTACHED_IDENTITY
    try:
        # The identity, the list, the identity: a probe writes the list then the
        # identity, so one between the reads cannot pair its list with the old identity.
        identity = stamp.read_text()
        record = environment_record(notebook_dir)
        again = stamp.read_text()
    except OSError:
        return None
    if record is None or again != identity:
        return None
    return identity, [str(m) for m in record.get("warm") or []]


def base_image_holds(notebook_dir: Path, stamp: str | None) -> bool:
    """Whether a warm worker built on *stamp* may run a cell now: E is the
    one it was built on, and that E's base record B still holds. Stats, so off the loop.
    """
    from strata.notebook.code_reads import base_candidates

    found = base_image(notebook_dir)
    if found is None or stamp is None:
        # Built with no E, it may run only while there is none.
        return found is None and stamp is None
    if found[0] != stamp:
        return False
    record = environment_record(notebook_dir) or {}
    base = record.get("base") or {}
    now = base_candidates(str(notebook_dir.parent), record.get("base_names") or [])
    if all(base.get(path) == seen for path, seen in now.items()):
        return True
    # E's B no longer holds: found again now, so the replacement is built on the new one.
    current_identity(notebook_dir, owned=_owned(notebook_dir))
    return False


def _identity_lock(notebook_dir: Path, *, owned: bool) -> threading.Lock:
    with _identity_locks_lock:
        return _identity_locks.setdefault((Path(notebook_dir), owned), threading.Lock())


def owned_identity(notebook_dir: Path, *, check: bool = True) -> bytes | None:
    """An owned scratchpad's E, which its ``uv.lock`` does not hold (where imports resolve,
    what would shadow a preloaded module); ``None`` for any other notebook, and for one
    whose environment is not built yet, where no cell runs. Without *check*, the last one
    found, never probing (on the event loop)."""
    record = read_record(notebook_dir)
    if record is None or record.get("mode") != "owned":
        return None
    if not _cell_python(notebook_dir, owned=True).exists():
        return None
    if not check:
        try:
            return (_identity_dir(notebook_dir, True) / ATTACHED_IDENTITY).read_bytes()
        except OSError:
            return None
    return current_identity(notebook_dir, owned=True)


def current_identity(notebook_dir: Path, *, owned: bool = False) -> bytes:
    """E, once its observations show it still holds, else probed again:
    before any key is computed, so a changed environment never meets an old result.
    It may start a probe, so never on the event loop.

    A probe that fails gives an identity nothing matches: a rerun, never a stale hit. The
    same one while nothing it could see changes, so the keys it gives agree, and no probe
    for a while.
    """
    import time

    from strata.notebook.harness_user import LocalExecutionRefused

    key = (Path(notebook_dir), owned)
    where = _identity_dir(notebook_dir, owned)
    with _identity_lock(notebook_dir, owned=owned):
        env, _ = _cell_env_or_none(notebook_dir)
        record = read_observed(notebook_dir, owned=owned)
        if env is not None and record is not None and _holds(notebook_dir, record, where, env):
            try:
                found = (where / ATTACHED_IDENTITY).read_bytes()
            except OSError:
                pass
            else:
                _failed.pop(key, None)
                return found
        state = _state(notebook_dir, record, env)
        before = _failed.get(key)
        if before is not None and before[0] == state:
            if time.monotonic() - before[2] < _RETRY_SECONDS:
                return before[1]
        sites = list(record.get("sites") or []) if record is not None else []
        try:
            if env is None:
                raise LocalExecutionRefused("no cell may start here")
            identity = _probe_identity(notebook_dir, sites, owned=owned).encode()
        except (
            OSError,
            subprocess.SubprocessError,
            ValueError,
            KeyError,
            LocalExecutionRefused,
        ) as exc:
            logger.warning("Could not probe %s's environment: %s", notebook_dir, exc)
            token = (
                before[1]
                if before is not None and before[0] == state
                else b"unprobed:" + os.urandom(16).hex().encode()
            )
            _failed[key] = (state, token, time.monotonic())
            return token
        _failed.pop(key, None)
        return identity


def _cell_env_or_none(notebook_dir: Path) -> tuple[dict[str, str] | None, dict[str, Any]]:
    from strata.notebook.harness_user import LocalExecutionRefused

    try:
        return _cell_env(notebook_dir)
    except LocalExecutionRefused:
        # No cell can start, nor the probe; nothing holds.
        return None, {}


def _state(notebook_dir: Path, record: dict[str, Any] | None, env: dict[str, str] | None) -> str:
    """All a probe could see change, observed now: what a failed one is remembered by."""
    from strata.notebook.code_reads import IMPORT_VARIABLES, base_candidates, observe, watch_state

    anchor = str(notebook_dir.parent)
    record = record or {}
    return json.dumps(
        [
            None if env is None else {k: env.get(k) for k in IMPORT_VARIABLES},
            {p: watch_state(p, mode) for p, (mode, _) in (record.get("observed") or {}).items()},
            observe(anchor, listing=True)[0],
            base_candidates(anchor, record.get("base_names") or []),
        ],
        sort_keys=True,
    )


def _holds(notebook_dir: Path, record: dict[str, Any], where: Path, env: dict[str, str]) -> bool:
    """Whether what E was probed from is as it was: a few hundred stats and small reads."""
    from strata.notebook.code_reads import (
        IMPORT_VARIABLES,
        base_candidates,
        base_names_to_check,
        observe,
        watch_state,
    )

    if record.get("probe") != _PROBE_FORMAT:
        return False
    # The cells' environment, not the server's: an allowlist may leave a variable out.
    if {k: env.get(k) for k in IMPORT_VARIABLES} != record.get("variables"):
        return False
    for path, (mode, seen) in (record.get("observed") or {}).items():
        if watch_state(path, mode) != seen:
            return False
    anchor = str(notebook_dir.parent)
    names = record.get("base_names") or []
    base = record.get("base") or {}
    listing = observe(anchor, listing=True)[0]
    moved = listing != record.get("anchor_listing")
    if not moved:
        # Unchanged names; what is already there can change within (an edit, a new
        # ``__init__.py`` in a folder).
        names = base_names_to_check(anchor, names, base)
    if any(base.get(p) != seen for p, seen in base_candidates(anchor, names).items()):
        return False
    if moved:
        # Something in the project folder changed, but nothing that shadows.
        record["anchor_listing"] = listing
        try:
            _write(where / _OBSERVED, json.dumps(record, indent=2) + "\n")
        except OSError as exc:
            logger.debug("Could not update %s's observations: %s", notebook_dir, exc)
    return True


def remove_overlay(notebook_dir: Path) -> None:
    """Drop the overlay of a scratchpad that now owns its environment."""
    shutil.rmtree(notebook_dir / OVERLAY_DIR, ignore_errors=True)


def _refused(command: str, error: str) -> _UvCommandResult:
    from strata.notebook.dependencies import EnvironmentOperationLog, _UvCommandResult

    return _UvCommandResult(
        success=False, error=error, operation_log=EnvironmentOperationLog(command=command)
    )


class ProjectEnvBackend:
    """A scratchpad that runs in its project's environment, through the overlay.

    The environment is the project's to change, so this changes nothing in it: one uv says
    is behind runs as it is, with a note (a sync there rebuilt an editable package in a
    build environment uv then deleted), and one that does not exist yet is left to the user.
    """

    name = "project"
    supports_mutations = False

    def __init__(self, notebook_dir: Path, env: ProjectEnv | None = None) -> None:
        self.notebook_dir = Path(notebook_dir)
        self._env = env
        # The project's site-packages, as the last sync found them.
        self._site: list[Path] = []
        self._seen: tuple[Any, ...] | None = None

    @property
    def env(self) -> ProjectEnv:
        """Detected when first needed, which runs uv: off the event loop."""
        if self._env is None:
            self._env = detect(self.notebook_dir.parent, scratchpad=self.notebook_dir)
        return self._env

    def described(self) -> dict[str, str]:
        """Where its cells run, as last detected; never detects."""
        if self._env is not None:
            return self._env.record()
        return read_record(self.notebook_dir) or {"mode": "attached"}

    def python_executable(self) -> Path:
        return venv_python(self.notebook_dir / OVERLAY_DIR)

    def changed(self) -> bool:
        """Whether the project's files or installed packages changed since the last sync,
        or none succeeded yet."""
        return self._seen is None or self._seen != self._observe()

    def _observe(self) -> tuple[Any, ...]:
        return fingerprint(self.env.watched), fingerprint(self._site)

    def sync(self, *, python_version: str | None, timeout: int) -> _UvCommandResult:
        """Reconcile the overlay with the project's environment, which it never syncs.

        *python_version* is the scratchpad's own pin, which the project's interpreter
        replaces.
        """
        from strata.notebook.dependencies import EnvironmentOperationLog, _UvCommandResult
        from strata.notebook.writer import _notebook_runtime_specifiers

        env = self.env
        assert env.python is not None  # attached
        if env.unplanned is not None:
            return _refused("uv sync", env.unplanned)
        if env.behind and not env.python.exists():
            return _refused(
                "uv sync",
                f"the project's environment ({env.python.parent.parent}) does not exist yet, "
                f"and the scratchpad never creates it: run `uv sync` in {env.anchor}",
            )
        overlay = reconcile(self.notebook_dir, env.python, _notebook_runtime_specifiers())
        if isinstance(overlay, str):
            return _refused("uv sync", overlay)
        self._site = overlay.site
        self._seen = self._observe()
        return _UvCommandResult(
            success=True, error=None, operation_log=EnvironmentOperationLog(command="uv sync")
        )

    def behind(self) -> str | None:
        """Why cells run in an environment uv says is behind the project, as last
        detected; ``None`` when it is not, or before detection. Never detects."""
        if self._env is None or not self._env.behind:
            return None
        return (
            "uv says the project's environment is behind its pyproject.toml or uv.lock; "
            "cells run in it as it is, never synced by the scratchpad. If they need what "
            f"changed, run `uv sync` in {self._env.anchor}"
        )

    def _mutation(self, verb: str, packages: Sequence[str]) -> _UvCommandResult:
        package = " ".join(packages)
        described = self.described()
        if described.get("found_by") in ("uv", "pixi"):
            where = described.get("project") or self.notebook_dir.parent
            fix = f"`{described['found_by']} {verb} {package}` in {where}"
        elif described.get("attach"):
            fix = f"{verb} it there ({described['attach']})"
        else:
            fix = f"{verb} it with the tool that manages it"
        return _refused(
            f"uv {verb}",
            f"this scratchpad runs in your project's environment; {verb} it in the project: {fix}",
        )

    def add(self, *packages: str, timeout: int, dev: bool = False) -> _UvCommandResult:
        return self._mutation("add", packages)

    def remove(self, *packages: str, timeout: int) -> _UvCommandResult:
        return self._mutation("remove", packages)

    async def sync_streaming(
        self,
        *,
        python_version: str | None,
        timeout: int,
        on_update: _StreamCallback | None,
    ) -> _UvCommandResult:
        import asyncio

        return await asyncio.to_thread(self.sync, python_version=python_version, timeout=timeout)

    async def add_streaming(
        self, *packages: str, timeout: int, on_update: _StreamCallback | None
    ) -> _UvCommandResult:
        return self._mutation("add", packages)

    async def remove_streaming(
        self, package: str, *, timeout: int, on_update: _StreamCallback | None
    ) -> _UvCommandResult:
        return self._mutation("remove", [package])

    async def lock_streaming(
        self, *, timeout: int, on_update: _StreamCallback | None
    ) -> _UvCommandResult:
        return _refused(
            "uv lock",
            "this scratchpad runs in your project's environment; its lock is the project's",
        )
