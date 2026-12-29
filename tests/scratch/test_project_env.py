"""A scratchpad runs in its project's environment when it has one."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import sysconfig
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from strata import cli, scratch
from strata.notebook import mcp_server
from strata.notebook.annotation_validation import validate_cell_annotations
from strata.notebook.env import (
    ATTACHED_IDENTITY,
    OVERLAY_DIR,
    compute_lockfile_hash,
    environment_hash,
)
from strata.notebook.env_backend import UvBackend, get_backend
from strata.notebook.models import CellState, DiagnosticSeverity
from strata.notebook.parser import parse_notebook
from strata.notebook.project_env import (
    PYTHON_OVERRIDE,
    ProjectEnvBackend,
    detect,
    parse_dry_run,
    read_record,
    reconcile,
    venv_python,
)
from strata.notebook.session import SessionManager
from strata.notebook.writer import _notebook_runtime_specifiers, create_notebook
from strata.scratch import SCRATCH_DIR
from tests.shim_helpers import write_interpreter_shim

_PYPROJECT = """\
[project]
name = "{name}"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = {deps}
"""


def _pyproject(directory: Path, name: str = "proj", deps: str = "[]", extra: str = "") -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "pyproject.toml").write_text(_PYPROJECT.format(name=name, deps=deps) + extra)


def _venv(path: Path) -> Path:
    """An empty venv on the test's base interpreter; its site-packages."""
    subprocess.run(
        ["uv", "venv", "-q", "--python", sys._base_executable, str(path)],
        check=True,
        env={k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"},
    )
    return _site(path)


def _site(path: Path) -> Path:
    """A venv's site-packages, which Windows lays out apart."""
    return Path(
        subprocess.run(
            [
                str(venv_python(path)),
                "-c",
                "import sysconfig; print(sysconfig.get_path('purelib'))",
            ],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    )


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project whose environment holds a module of its own, and reaches the test's
    packages (the runtime ones among them) through a ``.pth``, so nothing is installed."""
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.delenv("VIRTUAL_ENV", raising=False)
    root = tmp_path / "proj"
    root.mkdir()
    site = _venv(root / ".venv")
    (site / "projmod.py").write_text("VALUE = 7\n")
    (site / "test_packages.pth").write_text(sysconfig.get_path("purelib") + "\n")
    return root


def _record(notebook: Path) -> dict | None:
    return read_record(notebook)


def _scratchpad(anchor: Path) -> Path:
    return create_notebook(
        anchor,
        "scratch",
        directory=SCRATCH_DIR,
        initialize_environment=False,
        write_gitignore_file=False,
        scratchpad=True,
    )


def _no_warm_pool(monkeypatch) -> None:
    """Sessions start no warm pool of their own."""
    from strata.notebook import session as session_module

    real = session_module._session_setting
    monkeypatch.setattr(
        session_module,
        "_session_setting",
        lambda name: 0 if name == "notebook_warm_pool_size" else real(name),
    )


@pytest.fixture
async def manager():
    """Sessions whose warm processes are released before the test's loop closes."""
    sm = SessionManager()
    yield sm
    for session_id in list(sm._sessions):
        await asyncio.gather(*sm.close_session(session_id))


@pytest.fixture
def _server(monkeypatch):
    config = SimpleNamespace(
        host="0.0.0.0",
        port=8765,
        public_base_url=None,
        public_base_path="",
        principal_auth_enabled=False,
    )
    monkeypatch.setattr(mcp_server, "_server_config", lambda: config)


# --- the dry run ---


def _dry(sync_action="check", changes=(), lock_action="check") -> str:
    return json.dumps(
        {
            "schema": {"version": "preview"},
            "project": {"path": "/w/services/api", "workspace": {"path": "/w"}},
            "sync": {
                "environment": {"path": "/w/.venv"},
                "action": sync_action,
                "changes": list(changes),
            },
            "lock": {"path": "/w/uv.lock", "action": lock_action},
            "dry_run": True,
        }
    )


@pytest.mark.parametrize(
    ("output", "pending"),
    [
        (_dry(), False),
        (_dry(sync_action="create"), True),
        (_dry(changes=[{"name": "six", "action": "installed"}]), True),
        (_dry(lock_action="update"), True),
    ],
)
def test_the_dry_run_names_the_workspace_the_environment_and_whether_it_is_behind(output, pending):
    assert parse_dry_run(output, "", Path("/w/services/api")) == (
        Path("/w"),
        Path("/w/.venv"),
        pending,
    )


def test_without_its_json_the_text_line_names_the_environment_and_a_sync_runs():
    stderr = "Using CPython 3.14.5\nWould create project environment at: .venv\nResolved 3\n"
    assert parse_dry_run("", stderr, Path("/w")) == (Path("/w"), Path("/w/.venv"), True)
    assert parse_dry_run("not json", "nothing useful", Path("/w")) is None


def test_uv_reports_a_members_workspace_and_environment_and_creates_nothing(tmp_path):
    """The fields read, on the uv the suite runs: the JSON is marked preview."""
    root = tmp_path / "w"
    build = '\n[build-system]\nrequires = ["uv_build>=0.8,<1"]\nbuild-backend = "uv_build"\n'
    _pyproject(root, "w", extra='\n[tool.uv.workspace]\nmembers = ["packages/*", "services/*"]\n')
    _pyproject(root / "packages" / "common", "common", extra=build)
    (root / "packages/common/src/common").mkdir(parents=True)
    (root / "packages/common/src/common/__init__.py").write_text("")
    api = root / "services" / "api"
    _pyproject(
        api, "api", deps='["common"]', extra="\n[tool.uv.sources]\ncommon = { workspace = true }\n"
    )
    before = sorted(p.relative_to(root) for p in root.rglob("*"))

    found = detect(api, {})

    assert found.mode == "attached" and found.how == "uv" and found.behind
    assert found.python == venv_python(root / ".venv")
    assert root / "pyproject.toml" in found.watched
    assert sorted(p.relative_to(root) for p in root.rglob("*")) == before


# --- detection ---


def test_a_lock_at_the_workspace_root_makes_it_uv_managed_and_watches_each_member(tmp_path):
    root = tmp_path / "w"
    build = '\n[build-system]\nrequires = ["uv_build>=0.8,<1"]\nbuild-backend = "uv_build"\n'
    _pyproject(
        root,
        "w",
        deps='["lib"]',
        extra='\n[tool.uv.sources]\nlib = { path = "libs/lib", editable = true }\n',
    )
    _pyproject(root / "libs" / "lib", "lib", extra=build)
    subprocess.run(["uv", "lock", "-q", "--offline"], cwd=root, check=True)
    (root / "pyproject.toml").write_text(
        (root / "pyproject.toml").read_text().replace("[tool.uv.sources]", "[tool.other]")
    )
    assert "[tool.uv" not in (root / "pyproject.toml").read_text()

    found = detect(root, {})

    assert (found.mode, found.how) == ("attached", "uv")
    assert root / "libs" / "lib" / "pyproject.toml" in found.watched
    assert root / "uv.lock" in found.watched


def test_a_uv_project_uv_cannot_plan_is_still_its_own_and_uvs_error_says_why(tmp_path):
    _pyproject(tmp_path, extra="\n[tool.uv]\n")
    (tmp_path / "uv.lock").write_text("not a lock")
    found = detect(tmp_path, {})
    assert (found.mode, found.how, found.behind) == ("attached", "uv", True)
    assert found.python == venv_python(tmp_path / ".venv")
    assert "uv.lock" in (found.unplanned or "")


def test_a_uv_project_uv_cannot_plan_runs_no_cell_even_with_an_environment(project):
    _pyproject(project, extra="\n[tool.uv]\n")
    (project / "uv.lock").write_text("not a lock")
    backend = ProjectEnvBackend(_scratchpad(project), detect(project, {}))

    result = backend.sync(python_version=None, timeout=60)

    assert not result.success
    assert (result.error or "").startswith("uv cannot plan the project's environment: ")
    # uv's own words, not a `uv sync` that would fail the same way.
    assert "uv.lock" in (result.error or "")


def test_a_tool_uv_table_alone_makes_it_uv_managed(tmp_path):
    _pyproject(tmp_path, extra="\n[tool.uv]\npackage = false\n")
    found = detect(tmp_path, {})
    assert (found.mode, found.how, found.behind) == ("attached", "uv", True)


def test_a_project_uv_does_not_manage_and_has_no_environment_gets_its_own(tmp_path):
    _pyproject(tmp_path)
    found = detect(tmp_path, {})
    assert (found.mode, found.python) == ("owned", None)
    # The dry run ran, and made nothing: no lock, no environment.
    assert sorted(p.name for p in tmp_path.iterdir()) == ["pyproject.toml"]


def test_a_poetry_projects_environment_is_attached_as_it_is(tmp_path):
    _pyproject(tmp_path, extra='\n[tool.poetry]\nname = "proj"\n')
    _venv(tmp_path / ".venv")
    found = detect(tmp_path, {})
    assert (found.mode, found.how, found.behind) == ("attached", ".venv", False)
    assert found.python == venv_python(tmp_path / ".venv")


def test_an_active_environment_is_attached_unless_it_is_stratas_own(tmp_path):
    active = tmp_path / "elsewhere"
    _venv(active)
    found = detect(tmp_path, {"VIRTUAL_ENV": str(active)})
    assert (found.mode, found.how, found.python) == ("attached", "VIRTUAL_ENV", venv_python(active))
    # What `uv run` and uvx set for the process Strata runs in.
    assert detect(tmp_path, {"VIRTUAL_ENV": sys.prefix}).mode == "owned"


def _pixi_project(root: Path, *installed: str, table: bool = False) -> Path:
    """A pixi project with *installed* environments, as `pixi install` lays them out."""
    root.mkdir(parents=True, exist_ok=True)
    if table:
        _pyproject(root, extra="\n[tool.pixi.workspace]\nchannels = []\nplatforms = []\n")
    else:
        (root / "pixi.toml").write_text('[workspace]\nname = "proj"\nchannels = []\n')
    for name in installed:
        (root / ".pixi" / "envs" / name / "conda-meta").mkdir(parents=True)
    return root


def _pixi_python(root: Path, name: str) -> Path:
    prefix = root / ".pixi" / "envs" / name
    return prefix / ("python.exe" if sys.platform == "win32" else "bin/python")


def test_a_pixi_project_runs_in_default_whatever_uv_files_it_kept(tmp_path):
    """pandas moved to pixi and kept a uv.lock and a .venv from before."""
    root = _pixi_project(tmp_path, "default", "py312")
    (root / "uv.lock").write_text("version = 1\n")
    _venv(root / ".venv")

    found = detect(root, {})

    assert (found.mode, found.how, found.unplanned) == ("attached", "pixi", None)
    assert found.python == _pixi_python(root, "default")
    # A new environment, or a changed manifest or lock, is detected again.
    assert {root / "pixi.toml", root / "pixi.lock", root / ".pixi" / "envs"} <= set(found.watched)


def test_a_pixi_table_with_one_environment_installed_runs_in_it(tmp_path):
    root = _pixi_project(tmp_path, "py314", table=True)
    (root / ".pixi" / "envs" / "py315").mkdir()  # listed, never installed

    found = detect(root, {})

    assert (found.how, found.python, found.unplanned) == (
        "pixi",
        _pixi_python(root, "py314"),
        None,
    )


def test_the_active_pixi_shell_chooses_unless_it_is_another_projects(tmp_path):
    root = _pixi_project(tmp_path / "proj", "default", "py313")
    shell = {"PIXI_PROJECT_ROOT": str(root), "PIXI_ENVIRONMENT_NAME": "py313"}
    assert detect(root, shell).python == _pixi_python(root, "py313")
    # pixi's newer name for it.
    newer = {"PIXI_WORKSPACE_ROOT": str(root), "PIXI_ENVIRONMENT_NAME": "py313"}
    assert detect(root, newer).python == _pixi_python(root, "py313")
    other = {**shell, "PIXI_PROJECT_ROOT": str(tmp_path / "other")}
    assert detect(root, other).python == _pixi_python(root, "default")


@pytest.mark.parametrize(
    ("installed", "environ", "says"),
    [
        (
            (),
            {},
            "pixi environment default is not installed, and the scratchpad never "
            "installs it: run `pixi install` in {root}",
        ),
        (
            ("py312", "py313"),
            {},
            "pixi environments py312, py313 are installed and none is `default`, so the "
            "scratchpad cannot choose: choose one with `strata scratch env <name> --root "
            "{root}`, or start the agent from `pixi shell -e <name>` in {root}",
        ),
        (
            ("default",),
            {"PIXI_ENVIRONMENT_NAME": "py313"},
            "pixi environment py313 is not "
            "installed, and the scratchpad never installs it: run `pixi install -e py313` in "
            "{root}",
        ),
    ],
    ids=["none installed", "several, none default", "the shell's not installed"],
)
def test_a_pixi_environment_that_cannot_be_chosen_runs_no_cell_and_says_why(
    tmp_path, installed, environ, says
):
    root = _pixi_project(tmp_path / "proj", *installed)
    if environ:
        environ = {**environ, "PIXI_PROJECT_ROOT": str(root)}
    notebook = _scratchpad(root)
    found = detect(root, environ, notebook)
    assert (found.mode, found.how) == ("attached", "pixi")
    assert found.unplanned == says.format(root=root)

    result = ProjectEnvBackend(notebook, found).sync(python_version=None, timeout=60)

    assert not result.success
    assert result.error == found.unplanned
    # Nothing installed by the scratchpad.
    envs = root / ".pixi" / "envs"
    listed = sorted(p.name for p in envs.iterdir()) if envs.exists() else []
    assert listed == sorted(installed)


def test_the_scratchpads_choice_picks_a_pixi_environment_over_the_daemons_shell(tmp_path):
    """The daemon keeps the shell of whoever started it; the choice is made now."""
    root = _pixi_project(tmp_path / "proj", "default", "py314", "typing")
    notebook = _scratchpad(root)
    scratch.choose_pixi_environment(root, "py314")

    found = detect(root, {}, notebook)

    assert (found.python, found.unplanned) == (_pixi_python(root, "py314"), None)
    # A backend opened from its record detects when first needed, with the choice too.
    assert ProjectEnvBackend(notebook).env.python == _pixi_python(root, "py314")
    # Watched: a choice made or changed later is detected again.
    assert notebook / ".strata" / "pixi_environment" in found.watched
    shell = {"PIXI_PROJECT_ROOT": str(root), "PIXI_ENVIRONMENT_NAME": "typing"}
    assert detect(root, shell, notebook).python == _pixi_python(root, "py314")
    scratch.choose_pixi_environment(root, "py313")
    assert detect(root, {}, notebook).unplanned == (
        "pixi environment py313 is not installed, and the scratchpad never installs it: "
        f"run `pixi install -e py313` in {root}"
    )
    scratch.choose_pixi_environment(root, None)
    assert detect(root, {}, notebook).python == _pixi_python(root, "default")
    assert detect(root, shell, notebook).python == _pixi_python(root, "typing")


def test_a_pixi_manifest_above_the_project_is_found_as_pixi_finds_it(tmp_path):
    """repo/pixi.toml, the package in repo/python with a stale .venv of its own."""
    repo = _pixi_project(tmp_path / "repo", "default")
    (repo / ".git").mkdir()
    _pyproject(repo / "python")
    _venv(repo / "python" / ".venv")

    found = detect(repo / "python", {})

    assert (found.how, found.python, found.anchor) == ("pixi", _pixi_python(repo, "default"), repo)
    assert repo / "pixi.toml" in found.watched
    # Never past the repository.
    outer = _pixi_project(tmp_path / "outer", "default")
    (outer / "inner" / ".git").mkdir(parents=True)
    _venv(outer / "inner" / ".venv")
    assert detect(outer / "inner", {}).how == ".venv"


def test_a_pixi_project_with_none_installed_runs_in_the_venv_it_has_until_one_is(tmp_path):
    """A [tool.pixi] table in a project its developers run with uv or a .venv."""
    root = _pixi_project(tmp_path / "proj", table=True)
    _venv(root / ".venv")

    found = detect(root, {})

    assert (found.how, found.python, found.unplanned) == (
        ".venv",
        venv_python(root / ".venv"),
        None,
    )
    # A pixi environment installed later is detected again, and wins.
    assert root / ".pixi" / "envs" in found.watched
    (root / ".pixi" / "envs" / "default" / "conda-meta").mkdir(parents=True)
    assert detect(root, {}).python == _pixi_python(root, "default")


def test_one_named_but_not_installed_is_refused_even_with_a_venv(tmp_path):
    root = _pixi_project(tmp_path / "proj", table=True)
    _venv(root / ".venv")
    notebook = _scratchpad(root)
    scratch.choose_pixi_environment(root, "py314")
    found = detect(root, {}, notebook)
    assert (found.how, found.unplanned) == (
        "pixi",
        "pixi environment py314 is not installed, and the scratchpad never installs it: "
        f"run `pixi install -e py314` in {root}",
    )


def test_the_shells_prefix_is_used_wherever_pixi_keeps_it(tmp_path):
    """`detached-environments`: the environment is not under .pixi/envs."""
    root = _pixi_project(tmp_path / "proj")
    detached = tmp_path / "cache" / "proj-hash" / "envs" / "py314"
    (detached / "conda-meta").mkdir(parents=True)
    shell = {
        "PIXI_PROJECT_ROOT": str(root),
        "PIXI_ENVIRONMENT_NAME": "py314",
        "CONDA_PREFIX": str(detached),
    }

    found = detect(root, shell)

    python = detached / ("python.exe" if sys.platform == "win32" else "bin/python")
    assert (found.how, found.python, found.unplanned) == ("pixi", python, None)
    # Another one chosen is not the shell's: its prefix is not that one.
    (root / ".pixi" / "envs" / "py313" / "conda-meta").mkdir(parents=True)
    notebook = _scratchpad(root)
    scratch.choose_pixi_environment(root, "py313")
    assert detect(root, shell, notebook).python == _pixi_python(root, "py313")


def test_scratch_env_chooses_only_an_installed_environment(tmp_path, capsys):
    root = _pixi_project(tmp_path / "proj", "py314", "typing")
    (root / ".git").mkdir()

    assert cli.main(["scratch", "env", "py313", "--root", str(root)]) == 2
    assert capsys.readouterr().err == (
        f"error: py313 is not installed in {root} (installed: py314, typing); "
        "install it with `pixi install -e py313`\n"
    )
    assert cli.main(["scratch", "env", "py314", "--root", str(root)]) == 0
    # A scratchpad made for it, which git ignores.
    assert (root / SCRATCH_DIR / ".gitignore").read_text() == "*\n"
    assert (root / SCRATCH_DIR / ".strata" / "pixi_environment").read_text() == "py314\n"
    capsys.readouterr()
    assert cli.main(["scratch", "env", "--root", str(root)]) == 0
    assert capsys.readouterr().out == "chosen: py314; installed: py314, typing\n"
    assert cli.main(["scratch", "env", "--unset", "--root", str(root)]) == 0
    assert not (root / SCRATCH_DIR / ".strata" / "pixi_environment").exists()


def test_scratch_env_takes_a_name_or_unset_not_both(tmp_path):
    with pytest.raises(SystemExit) as raised:
        cli.main(["scratch", "env", "py314", "--unset", "--root", str(tmp_path)])
    assert raised.value.code == 2


def test_scratch_env_refuses_a_project_pixi_does_not_manage(tmp_path, capsys):
    _pyproject(tmp_path)
    assert cli.main(["scratch", "env", "py314", "--root", str(tmp_path)]) == 2
    assert capsys.readouterr().err == f"error: {tmp_path} is not a pixi project\n"


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
@pytest.mark.skipif(sys.platform == "win32", reason="a venv stands in for the conda environment")
async def test_a_choice_made_after_a_refusal_runs_the_next_cell_there(project, manager):
    """pandas: py314 and typing installed, none `default`."""
    _pixi_project(project)
    for name, value in (("py314", 314), ("typing", 1)):
        environment = project / ".pixi" / "envs" / name
        site = _venv(environment)
        (environment / "conda-meta").mkdir()
        (site / "projmod.py").write_text(f"VALUE = {value}\n")
        (site / "test_packages.pth").write_text(sysconfig.get_path("purelib") + "\n")
    manager.open_notebook(_scratchpad(project))
    refused = await mcp_server._scratch_run(manager, "import projmod\nprint(projmod.VALUE)")
    assert refused["status"] == "error"
    assert "`strata scratch env <name>" in refused["error"]

    scratch.choose_pixi_environment(project, "py314")
    out = await mcp_server._scratch_run(manager, "import projmod\nprint(projmod.VALUE)")

    assert out["status"] == "ok", str(out)
    assert out["stdout"].strip() == "314"


def test_a_pixi_projects_dependency_change_is_refused_with_pixis_command(tmp_path):
    root = _pixi_project(tmp_path, "default")
    backend = ProjectEnvBackend(_scratchpad(root), detect(root, {}))
    result = backend.add("polars", timeout=60)
    assert not result.success
    assert (result.error or "").endswith(f"`pixi add polars` in {root}")


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
@pytest.mark.skipif(sys.platform == "win32", reason="a venv stands in for the conda environment")
async def test_a_pixi_projects_cells_run_in_its_environment_not_the_old_venv(project, manager):
    """The project fixture's .venv holds projmod at 7; the pixi environment, at 8."""
    _pixi_project(project)
    (project / "uv.lock").write_text("version = 1\n")
    environment = project / ".pixi" / "envs" / "default"
    site = _venv(environment)
    (environment / "conda-meta").mkdir()
    (site / "projmod.py").write_text("VALUE = 8\n")
    (site / "test_packages.pth").write_text(sysconfig.get_path("purelib") + "\n")
    # What an editable meson build started by an import runs (cython, ninja).
    tool = environment / "bin" / "envtool"
    tool.write_text("#!/bin/sh\n")
    tool.chmod(0o755)
    session = manager.open_notebook(_scratchpad(project))

    out = await mcp_server._scratch_run(
        manager,
        "import os, shutil, projmod\n"
        "print(projmod.VALUE, shutil.which('envtool'), os.environ.get('CONDA_PREFIX'))",
    )

    assert out["status"] == "ok", str(out)
    assert out["stdout"].split() == ["8", str(tool), str(environment)]
    assert _record(session.path) == {
        "mode": "attached",
        "attach": str(environment / "bin" / "python"),
        "found_by": "pixi",
        "project": str(project),
    }


def _repo(root: Path, *projects: str) -> Path:
    """A repository with no Python project at its root, and *projects* as folders."""
    (root / ".git").mkdir(parents=True)
    for name in projects:
        _pyproject(root / name, name, extra="\n[tool.poetry]\n")
    return root


def test_a_repository_whose_python_project_is_one_folder_runs_in_its_environment(tmp_path):
    root = _repo(tmp_path / "repo", "backend")
    (root / "frontend").mkdir()
    (root / "frontend" / "package.json").write_text("{}")
    _venv(root / "backend" / ".venv")

    found = detect(root, {})

    assert (found.mode, found.how) == ("attached", ".venv")
    assert found.python == venv_python(root / "backend" / ".venv")
    # A project made at the root later, or a second folder project, is detected again.
    assert root / "pyproject.toml" in found.watched
    assert root in found.watched
    assert root / "backend" / "pyproject.toml" in found.watched


def test_a_uv_folder_project_is_planned_and_named_from_its_folder(tmp_path):
    root = _repo(tmp_path / "repo")
    backend = root / "backend"
    _pyproject(backend, "backend", extra="\n[tool.uv]\npackage = false\n")
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    subprocess.run(["uv", "sync", "-q", "--offline"], cwd=backend, check=True, env=env)

    found = detect(root, {})

    assert (found.mode, found.how, found.anchor) == ("attached", "uv", backend)
    assert found.python == venv_python(backend / ".venv")
    assert backend / "uv.lock" in found.watched
    # A refused install names the folder, where `uv add` works.
    refused = ProjectEnvBackend(_scratchpad(root), found).add("numpy", timeout=1)
    assert f"`uv add numpy` in {backend}" in (refused.error or "")


@pytest.mark.parametrize(
    ("projects", "notebook", "at_root"),
    [
        (("backend", "worker"), None, None),
        (("analysis",), "analysis", None),
        (("benchmarks",), None, "setup.py"),
        (("benchmarks",), None, "requirements.txt"),
    ],
    ids=["two projects", "a notebook", "setup.py at the root", "requirements at the root"],
)
def test_no_single_python_folder_leaves_the_scratchpad_its_own(
    tmp_path, projects, notebook, at_root
):
    root = _repo(tmp_path / "repo", *projects)
    for name in projects:
        _venv(root / name / ".venv")
    if notebook is not None:
        (root / notebook / "notebook.toml").write_text("")
    if at_root is not None:
        (root / at_root).write_text("")

    assert detect(root, {}).mode == "owned"


def test_a_folder_project_without_an_environment_leaves_the_scratchpad_its_own(tmp_path):
    root = _repo(tmp_path / "repo", "backend")
    found = detect(root, {})
    assert (found.mode, found.anchor) == ("owned", root)


def test_the_override_wins_and_is_never_synced(tmp_path):
    _pyproject(tmp_path, extra="\n[tool.uv]\n")
    found = detect(tmp_path, {PYTHON_OVERRIDE: "/opt/py/bin/python"})
    assert (found.mode, found.how, found.behind) == ("attached", PYTHON_OVERRIDE, False)
    assert found.python == Path("/opt/py/bin/python")


# --- the overlay ---


def test_the_overlay_runs_the_projects_code_and_installs_nothing_the_project_has(project):
    notebook = _scratchpad(project)
    overlay = reconcile(notebook, venv_python(project / ".venv"), _notebook_runtime_specifiers())

    assert not isinstance(overlay, str)
    assert overlay.python == venv_python(notebook / OVERLAY_DIR)
    ran = subprocess.run(
        [
            str(overlay.python),
            "-c",
            "import projmod, pyarrow, sys; print(projmod.VALUE, sys.prefix)",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert ran == ["7", str(notebook / OVERLAY_DIR)]
    state = json.loads((notebook / OVERLAY_DIR / ".strata-overlay.json").read_text())
    assert state["installed"] == []


def test_the_overlay_fills_a_gap_until_the_project_has_it_then_the_projects_wins(
    tmp_path, monkeypatch
):
    """Bare names, after the project's site-packages: nothing shadows the project."""
    from strata.notebook import project_env

    # Without the runtime packages no harness starts to probe E; this is about the overlay.
    monkeypatch.setattr(
        project_env, "_probe_identity", lambda notebook_dir, sites, owned=False: "e"
    )
    project_site = _venv(tmp_path / "proj" / ".venv")
    project_python = venv_python(tmp_path / "proj" / ".venv")
    notebook = _scratchpad(tmp_path / "proj")
    where = "import toolz; print(toolz.__file__)"

    first = reconcile(notebook, project_python, ["toolz"])
    assert not isinstance(first, str)
    overlay_site = Path(
        subprocess.run(
            [str(first.python), "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    )
    assert subprocess.run(
        [str(first.python), "-c", where], capture_output=True, text=True, check=True
    ).stdout.startswith(str(overlay_site))

    subprocess.run(
        ["uv", "pip", "install", "-q", "--python", str(project_python), "toolz"], check=True
    )
    second = reconcile(notebook, project_python, ["toolz"])

    assert not isinstance(second, str)
    assert subprocess.run(
        [str(second.python), "-c", where], capture_output=True, text=True, check=True
    ).stdout.startswith(str(project_site))


def test_the_identity_is_the_key_basis_until_the_scratchpad_owns_its_environment(project):
    notebook = _scratchpad(project)
    owned = compute_lockfile_hash(notebook)
    overlay = reconcile(notebook, venv_python(project / ".venv"), _notebook_runtime_specifiers())
    assert not isinstance(overlay, str)
    attached = compute_lockfile_hash(notebook)
    assert attached != owned

    (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).write_text("another environment")
    assert compute_lockfile_hash(notebook) not in (owned, attached)
    (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).unlink()
    assert compute_lockfile_hash(notebook) == owned


def test_a_reconcile_that_fails_leaves_no_identity_keying_cells(project, tmp_path):
    notebook = _scratchpad(project)
    assert not isinstance(
        reconcile(notebook, venv_python(project / ".venv"), _notebook_runtime_specifiers()), str
    )
    failed = reconcile(notebook, tmp_path / "gone" / "python", _notebook_runtime_specifiers())
    assert isinstance(failed, str) and "does not exist" in failed
    assert not (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).exists()


# --- the backend ---


def test_a_dependency_change_is_refused_with_the_projects_command(tmp_path):
    _pyproject(tmp_path, extra="\n[tool.uv]\n")
    backend = ProjectEnvBackend(_scratchpad(tmp_path), detect(tmp_path, {}))
    added = backend.add("numpy", timeout=10)
    assert not added.success
    assert "runs in your project's environment" in (added.error or "")
    assert f"`uv add numpy` in {tmp_path}" in (added.error or "")
    removed = backend.remove("numpy", timeout=10)
    assert "`uv remove numpy`" in (removed.error or "")

    streamed = asyncio.run(backend.add_streaming("numpy", "scipy", timeout=10, on_update=None))
    assert f"`uv add numpy scipy` in {tmp_path}" in (streamed.error or "")
    streamed = asyncio.run(backend.remove_streaming("numpy", timeout=10, on_update=None))
    assert "`uv remove numpy`" in (streamed.error or "")


def test_a_project_change_or_an_install_means_syncing_again(project):
    _pyproject(project, extra="\n[tool.poetry]\n")
    backend = ProjectEnvBackend(_scratchpad(project), detect(project, {}))
    assert backend.changed()  # never synced
    assert backend.sync(python_version=None, timeout=60).success
    assert not backend.changed()

    (project / "pyproject.toml").write_text((project / "pyproject.toml").read_text() + "\n")
    assert backend.changed()
    assert backend.sync(python_version=None, timeout=60).success
    assert not backend.changed()

    site = _site(project / ".venv")
    (site / "installed_later.py").write_text("")
    assert backend.changed()


def test_the_record_chooses_the_backend(tmp_path):
    notebook = _scratchpad(tmp_path)
    assert isinstance(get_backend(notebook), UvBackend)
    record = notebook / ".strata" / "scratchpad_environment.json"
    record.parent.mkdir(exist_ok=True)
    record.write_text(json.dumps({"mode": "attached", "attach": "/p/bin/python"}))
    assert isinstance(get_backend(notebook), ProjectEnvBackend)
    # Runtime state: never the committed notebook.toml.
    assert "/p/bin/python" not in (notebook / "notebook.toml").read_text()


# --- the session ---


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_module_a_uv_projects_environment_lacks_names_uv_add_there(
    tmp_path, monkeypatch, manager
):
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.delenv("VIRTUAL_ENV", raising=False)
    _pyproject(tmp_path, extra="\n[tool.uv]\npackage = false\n")
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    subprocess.run(["uv", "sync", "-q", "--offline"], cwd=tmp_path, check=True, env=env)
    # The test's packages, the runtime ones among them, so the overlay installs nothing.
    (_site(tmp_path / ".venv") / "test_packages.pth").write_text(
        sysconfig.get_path("purelib") + "\n"
    )
    manager.open_notebook(_scratchpad(tmp_path))

    out = await mcp_server._scratch_run(manager, "import strata_no_such_module_anywhere")

    assert out["fix"] == (
        "`strata_no_such_module_anywhere` is not installed in the project's environment "
        f"({venv_python(tmp_path / '.venv')}); add the package that provides it to the "
        f"project (`uv add <package>` in {tmp_path}), then call `run` again"
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_the_projects_own_code_is_never_a_package_to_add(project, manager):
    """`uv add` of that name would fetch whatever PyPI has under it."""
    (project / "src" / "mypkg").mkdir(parents=True)
    (project / "src" / "mypkg" / "__init__.py").write_text("")
    manager.open_notebook(_scratchpad(project))

    out = await mcp_server._scratch_run(manager, "import mypkg")

    assert out["fix"].startswith(
        f"`mypkg` is the project's own code ({project / 'src' / 'mypkg'}), not installed"
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_module_another_tools_environment_lacks_is_left_to_that_tool(project, manager):
    manager.open_notebook(_scratchpad(project))

    out = await mcp_server._scratch_run(manager, "import strata_no_such_module_anywhere")

    assert out["fix"] == (
        "`strata_no_such_module_anywhere` is not installed in the project's environment "
        f"({venv_python(project / '.venv')}); install the package that provides it there, "
        "with the tool that manages it, then call `run` again"
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_scratchpad_at_a_repositorys_root_imports_its_folder_project(
    tmp_path, monkeypatch, manager
):
    """logicbuild's shape: the agent starts at the root, the package is in ``backend/``."""
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.delenv("VIRTUAL_ENV", raising=False)
    root = _repo(tmp_path / "repo", "backend")
    site = _venv(root / "backend" / ".venv")
    (site / "projmod.py").write_text("VALUE = 7\n")
    (site / "test_packages.pth").write_text(sysconfig.get_path("purelib") + "\n")
    manager.open_notebook(_scratchpad(root))

    out = await mcp_server._scratch_run(manager, "import projmod\nprint(projmod.VALUE)")

    assert out["status"] == "ok", str(out)
    assert out["stdout"].split() == ["7"]
    assert mcp_server._scratchpad(manager)["environment"]["project_python"] == str(
        venv_python(root / "backend" / ".venv")
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_folder_project_that_will_not_sync_is_named_in_the_fix(
    tmp_path, monkeypatch, manager
):
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    root = _repo(tmp_path / "repo")
    backend = root / "backend"
    _pyproject(backend, "backend", extra="\n[tool.uv]\n")
    (backend / "uv.lock").write_text("not a lock")
    manager.open_notebook(_scratchpad(root))

    out = await mcp_server._scratch_run(manager, "x = 1")

    assert out["status"] == "error"
    assert out["fix"].startswith(f"fix the project's environment in {backend} ")


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_scratchpad_runs_its_cells_in_its_projects_environment(project, manager):
    sm = manager
    session = sm.open_notebook(_scratchpad(project))

    assert isinstance(session.backend, ProjectEnvBackend)
    assert session.venv_python == venv_python(session.path / OVERLAY_DIR)
    record = _record(session.path)
    assert record == {
        "mode": "attached",
        "attach": str(venv_python(project / ".venv")),
        "found_by": ".venv",
        "project": str(project),
    }
    assert "scratchpad_environment" not in (session.path / "notebook.toml").read_text()

    out = await mcp_server._scratch_run(sm, "import projmod, sys\nprint(projmod.VALUE, sys.prefix)")
    assert out["status"] == "ok", str(out)
    assert out["stdout"].split() == ["7", str(session.path / OVERLAY_DIR)]
    # Never the scratchpad's own environment.
    assert not (session.path / ".venv").exists()
    assert mcp_server._scratchpad(sm)["environment"] == {
        "mode": "attached",
        "project_python": str(venv_python(project / ".venv")),
        "found_by": ".venv",
    }


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_uv_project_with_no_environment_runs_no_cell_and_gets_none_made(
    tmp_path, monkeypatch, manager
):
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.setenv("UV_OFFLINE", "1")
    _pyproject(tmp_path, extra="\n[tool.uv]\npackage = false\n")
    sm = manager
    session = sm.open_notebook(_scratchpad(tmp_path))

    assert session.environment_sync_state == "failed"
    assert session.venv_python is None
    assert f"run `uv sync` in {tmp_path}" in (session.environment_sync_error or "")
    out = await mcp_server._scratch_run(sm, "x = 1")
    assert out["status"] == "error"
    assert out["error"].startswith("Notebook environment is not ready. The project's environment")
    assert out["fix"].startswith(f"fix the project's environment in {tmp_path}")
    assert session.notebook_state.cells == []
    # The project's to make: no environment, and no lock.
    assert sorted(p.name for p in tmp_path.iterdir()) == [SCRATCH_DIR, "pyproject.toml"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_uv_project_that_is_behind_runs_as_it_is_and_is_never_synced(project, manager):
    """A sync there once rebuilt an editable package in a build environment uv deleted."""
    # No lock yet: uv's dry run says a sync would write one.
    _pyproject(project, extra="\n[tool.uv]\npackage = false\n")
    assert detect(project, {}).behind

    def contents() -> list[Path]:
        # Bytecode an import writes is not a change to the project.
        skip = {SCRATCH_DIR, "__pycache__"}
        return sorted(p.relative_to(project) for p in project.rglob("*") if not skip & set(p.parts))

    before = contents()
    notebook = _scratchpad(project)
    session = manager.open_notebook(notebook)
    out = await mcp_server._scratch_run(manager, "import projmod\nprint(projmod.VALUE)")

    assert out["status"] == "ok", str(out)
    assert out["stdout"].split() == ["7"]
    assert contents() == before
    assert out["environment_note"].endswith(f"run `uv sync` in {project}")
    # Nobody installed what the project declares, so nothing attests it.
    assert session.environment_attestation_error() is not None
    # The import's bytecode is a change in the environment: this run probes it again.
    assert (await mcp_server._scratch_run(manager, "y = 2"))["status"] == "ok"
    # What a reopen of the cached session runs clears the session's notices; not this.
    session.refresh_environment_runtime()
    again = await mcp_server._scratch_run(manager, "z = 3")
    assert again["environment_note"] == out["environment_note"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_changed_project_is_synced_again_before_the_next_run(project, monkeypatch, manager):
    manager.open_notebook(_scratchpad(project))
    synced: list[bool] = []

    async def sync_environment(**_):
        synced.append(True)
        return {}

    session = next(iter(manager._sessions.values()))
    monkeypatch.setattr(session, "sync_environment", sync_environment)
    first = await mcp_server._scratch_run(manager, "x = 1")
    assert first["status"] == "ok", str(first)
    assert synced == []
    (project / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0.2.0"\n')
    second = await mcp_server._scratch_run(manager, "y = 2")
    assert second["status"] == "ok", str(second)
    assert synced == [True]


@pytest.mark.asyncio
async def test_the_first_sync_of_a_deferred_open_finds_the_project(project, manager):
    """How the daemon opens a scratchpad: the sync is a background job."""
    session = manager.open_notebook(_scratchpad(project), defer_initial_venv_sync=True)
    assert isinstance(session.backend, UvBackend)
    await session.environment_jobs.submit(action="sync")
    await session.environment_jobs.wait()
    assert isinstance(session.backend, ProjectEnvBackend)
    assert session.environment_sync_state == "ready"
    assert session.venv_python == venv_python(session.path / OVERLAY_DIR)


def test_a_service_never_runs_a_notebooks_project_environment(project, monkeypatch):
    """Its probe would run that interpreter as the server, not as the harness user."""
    from strata.notebook import session as session_module

    real = session_module._session_setting
    monkeypatch.setattr(
        session_module,
        "_session_setting",
        lambda name: "service" if name == "deployment_mode" else real(name),
    )
    session = SessionManager().open_notebook(_scratchpad(project), defer_initial_venv_sync=True)
    session.detect_scratchpad_environment()
    assert isinstance(session.backend, UvBackend)
    assert _record(session.path) is None


def test_a_project_that_loses_its_environment_gives_the_scratchpad_its_own(project):
    session = SessionManager().open_notebook(_scratchpad(project))
    assert (session.path / OVERLAY_DIR).exists()
    import shutil

    shutil.rmtree(project / ".venv")
    session.detect_scratchpad_environment()

    assert isinstance(session.backend, UvBackend)
    assert not (session.path / OVERLAY_DIR).exists()
    assert _record(session.path) == {"mode": "owned", "found_by": "no project environment"}


# --- cells may not move imports ---


@pytest.mark.parametrize("scratchpad", [True, False])
def test_a_scratchpad_cell_may_not_set_where_imports_resolve(tmp_path, scratchpad):
    notebook = (
        _scratchpad(tmp_path)
        if scratchpad
        else create_notebook(tmp_path, "nb", initialize_environment=False)
    )
    state = parse_notebook(notebook)
    source = "# @env FOO=1\n# @env PYTHONPATH=/elsewhere\nimport x\n"
    cell = CellState(id="c1", source=source)
    errors = [
        d for d in validate_cell_annotations(cell, state) if d.severity == DiagnosticSeverity.ERROR
    ]
    if not scratchpad:
        assert errors == []
        return
    assert [(d.code, d.line) for d in errors] == [("env_moves_imports", 2)]
    assert "`@env PYTHONPATH`" in errors[0].message


# --- the daemon ---


def test_python_reaches_the_daemon_as_given(tmp_path, monkeypatch):
    """Not resolved: a venv's python is often a link to its base interpreter."""
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.chdir(tmp_path)
    seen = []
    monkeypatch.setattr(
        scratch,
        "ensure_daemon",
        lambda anchor, progress=None: (
            seen.append(os.environ.get(PYTHON_OVERRIDE))
            or scratch.Daemon(url="u", session_id="s", pid=1, version="v")
        ),
    )
    (tmp_path / "env" / "bin").mkdir(parents=True)
    (tmp_path / "env" / "bin" / "python").symlink_to(sys.executable)
    cli.main(["scratch", "start", "--root", str(tmp_path), "--python", "env/bin/python"])
    assert seen == [str(tmp_path / "env" / "bin" / "python")]


def test_a_daemon_on_another_interpreter_is_replaced_once_idle(tmp_path, monkeypatch):
    from importlib.metadata import version

    running = scratch.Daemon(url="u", session_id="s", pid=1, version=version("strata-notebook"))
    stopped: list[scratch.Daemon] = []
    monkeypatch.setattr(scratch, "find_daemon", lambda anchor: running)
    monkeypatch.setattr(scratch, "_busy", lambda url: False)
    monkeypatch.setattr(scratch, "_stop", stopped.append)
    monkeypatch.setattr(
        scratch, "_start", lambda anchor, step, python, cancel=None: (2, "u2", "s2")
    )

    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    assert scratch.ensure_daemon(tmp_path) is running
    monkeypatch.setenv(PYTHON_OVERRIDE, "/p/bin/python")
    started = scratch.ensure_daemon(tmp_path)

    assert stopped == [running]
    assert (started.url, started.python) == ("u2", "/p/bin/python")
    record = json.loads((tmp_path / SCRATCH_DIR / ".strata" / "server.json").read_text())
    assert record["python"] == "/p/bin/python"


def test_a_busy_daemon_on_another_interpreter_is_refused_naming_both(tmp_path, monkeypatch):
    from importlib.metadata import version

    running = scratch.Daemon(
        url="u", session_id="s", pid=1, version=version("strata-notebook"), python="/a/python"
    )
    monkeypatch.setattr(scratch, "find_daemon", lambda anchor: running)
    monkeypatch.setattr(scratch, "_busy", lambda url: True)
    monkeypatch.setenv(PYTHON_OVERRIDE, "/b/python")
    with pytest.raises(scratch.ScratchError, match="runs cells on /a/python, not /b/python"):
        scratch.ensure_daemon(tmp_path)
    # A client not asking for one keeps the daemon's.
    monkeypatch.delenv(PYTHON_OVERRIDE)
    assert scratch.ensure_daemon(tmp_path) is running
    monkeypatch.setenv(PYTHON_OVERRIDE, "/a/python")
    assert scratch.ensure_daemon(tmp_path) is running
    plain = scratch.Daemon(url="u", session_id="s", pid=1, version=running.version)
    monkeypatch.setattr(scratch, "find_daemon", lambda anchor: plain)
    with pytest.raises(scratch.ScratchError, match="on the environment it found, not /a/python"):
        scratch.ensure_daemon(tmp_path)


def test_a_daemon_replaced_for_its_version_keeps_the_interpreter_it_was_given(
    tmp_path, monkeypatch
):
    running = scratch.Daemon(url="u", session_id="s", pid=1, version="0.0.1", python="/a/python")
    started: list[str | None] = []
    monkeypatch.delenv(PYTHON_OVERRIDE, raising=False)
    monkeypatch.setattr(scratch, "find_daemon", lambda anchor: running)
    monkeypatch.setattr(scratch, "_busy", lambda url: False)
    monkeypatch.setattr(scratch, "_stop", lambda daemon: None)
    monkeypatch.setattr(
        scratch,
        "_start",
        lambda anchor, step, python, cancel=None: started.append(python) or (2, "u2", "s2"),
    )
    assert scratch.ensure_daemon(tmp_path).python == "/a/python"
    assert started == ["/a/python"]


def test_the_daemon_is_told_the_interpreter(tmp_path, monkeypatch):
    seen = {}

    def run(args, *, env, **kwargs):
        seen.update(env)
        raise OSError("not launched")

    monkeypatch.setattr(scratch.subprocess, "run", run)
    (tmp_path / SCRATCH_DIR / ".strata").mkdir(parents=True)
    with pytest.raises(scratch.ScratchError):
        scratch._spawn(tmp_path, 1, "/a/python")
    assert seen["STRATA_SCRATCH_PYTHON"] == "/a/python"


# --- review fixes ---


@pytest.mark.asyncio
async def test_a_refresh_waits_for_a_run_in_progress(project, monkeypatch, manager):
    """A sync rebuilds the overlay: never beneath a cell running on it."""
    session = manager.open_notebook(_scratchpad(project))
    synced: list[bool] = []

    async def sync_environment(**_):
        synced.append(True)
        return {}

    monkeypatch.setattr(session, "sync_environment", sync_environment)
    (project / "pyproject.toml").write_text('[project]\nname = "proj"\nversion = "0.2.0"\n')
    monkeypatch.setattr(session, "_has_active_execution", lambda: True)
    await session.refresh_project_environment()
    assert synced == []
    monkeypatch.setattr(session, "_has_active_execution", lambda: False)
    await session.refresh_project_environment()
    assert synced == [True]


def _fake_dist(site: Path, name: str, version: str, *, record: str, direct_url: dict | None):
    dist = site / f"{name.replace('-', '_')}-{version}.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n")
    (dist / "RECORD").write_text(record)
    if direct_url is not None:
        (dist / "direct_url.json").write_text(json.dumps(direct_url))


def test_a_package_from_a_url_is_keyed_on_what_it_installed_not_its_version(project):
    """One version string can be any commit of a git dependency."""
    site = _site(project / ".venv")
    url = {"url": "https://example.com/mylib.git", "vcs_info": {"vcs": "git", "commit_id": "a"}}
    _fake_dist(site, "mylib", "0.1.0", record="mylib.py,sha256=a,1\n", direct_url=url)
    notebook = _scratchpad(project)
    project_python = venv_python(project / ".venv")
    first = reconcile(notebook, project_python, _notebook_runtime_specifiers())
    (site / "mylib-0.1.0.dist-info" / "RECORD").write_text("mylib.py,sha256=b,1\n")
    second = reconcile(notebook, project_python, _notebook_runtime_specifiers())
    assert not isinstance(first, str) and not isinstance(second, str)
    assert second.identity != first.identity

    # A package from an index is keyed on its version alone.
    _fake_dist(site, "plainlib", "1.0", record="plainlib.py,sha256=a,1\n", direct_url=None)
    third = reconcile(notebook, project_python, _notebook_runtime_specifiers())
    (site / "plainlib-1.0.dist-info" / "RECORD").write_text("plainlib.py,sha256=b,1\n")
    fourth = reconcile(notebook, project_python, _notebook_runtime_specifiers())
    assert not isinstance(third, str) and not isinstance(fourth, str)
    assert fourth.identity == third.identity != second.identity


def test_a_runtime_package_older_than_strata_needs_is_refused_not_shadowed(project):
    site = _site(project / ".venv")
    (site / "orjson").mkdir()
    (site / "orjson" / "__init__.py").write_text("")
    _fake_dist(site, "orjson", "3.0.0", record="", direct_url=None)
    notebook = _scratchpad(project)

    refused = reconcile(notebook, venv_python(project / ".venv"), _notebook_runtime_specifiers())

    assert isinstance(refused, str)
    assert "the project's orjson is 3.0.0" in refused and "orjson>=" in refused


def test_a_missing_runtime_package_is_installed_with_stratas_floor_and_no_dependencies(
    tmp_path, monkeypatch
):
    from strata.notebook import project_env

    _venv(tmp_path / "proj" / ".venv")
    notebook = _scratchpad(tmp_path / "proj")
    calls: list[list[str]] = []
    real = project_env._uv

    def uv(notebook_dir, args, what):
        calls.append(args)
        if args[:2] == ["pip", "install"]:
            return "stopped here"
        return real(notebook_dir, args, what)

    monkeypatch.setattr(project_env, "_uv", uv)
    assert reconcile(notebook, venv_python(tmp_path / "proj" / ".venv"), ["toolz>=0.10"]) == (
        "stopped here"
    )
    install = calls[-1]
    assert "--no-deps" in install and install[-1] == "toolz>=0.10"


def test_a_member_whose_workspace_uv_cannot_plan_is_its_workspaces(tmp_path):
    root = tmp_path / "w"
    _pyproject(root, "w", extra='\n[tool.uv.workspace]\nmembers = ["api"]\n')
    (root / "uv.lock").write_text("not a lock")
    _pyproject(root / "api", "api")
    found = detect(root / "api", {})
    assert (found.mode, found.how, found.behind) == ("attached", "uv", True)
    assert found.python == venv_python(root / ".venv")
    elsewhere = detect(root / "api", {"UV_PROJECT_ENVIRONMENT": "envs/main"})
    assert elsewhere.python == venv_python(root / "envs" / "main")


def test_a_package_the_lock_does_not_name_leaves_a_synced_project_current(tmp_path):
    """The dry run is inexact, as the sync it plans."""
    _pyproject(tmp_path, extra="\n[tool.uv]\npackage = false\n")
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    subprocess.run(["uv", "sync", "-q", "--offline"], cwd=tmp_path, check=True, env=env)
    assert not detect(tmp_path, {}).behind
    site = _site(tmp_path / ".venv")
    _fake_dist(site, "extra-tool", "1.0", record="", direct_url=None)
    assert not detect(tmp_path, {}).behind


def test_the_environment_is_reported_from_the_record_without_detecting(
    project, monkeypatch, _server
):
    sm = SessionManager()
    sm.open_notebook(_scratchpad(project))
    session = next(iter(sm._sessions.values()))
    from strata.notebook import project_env

    def refuse(*args, **kwargs):
        raise AssertionError("detected on the event loop")

    session.backend = get_backend(session.path)
    monkeypatch.setattr(project_env, "detect", refuse)
    assert mcp_server._scratchpad(sm)["environment"] == {
        "mode": "attached",
        "project_python": str(venv_python(project / ".venv")),
        "found_by": ".venv",
    }
    removed = session.backend.remove("x", timeout=1)
    assert "`remove it there" not in (removed.error or "")


@pytest.mark.asyncio
async def test_leaving_the_projects_environment_is_reported_as_a_change(
    project, monkeypatch, manager
):
    from strata.notebook.dependencies import EnvironmentOperationLog, _UvCommandResult

    session = manager.open_notebook(_scratchpad(project))
    assert isinstance(session.backend, ProjectEnvBackend)

    async def synced(self, **_):
        return _UvCommandResult(
            success=True, error=None, operation_log=EnvironmentOperationLog(command="uv sync")
        )

    monkeypatch.setattr(UvBackend, "sync_streaming", synced)
    import shutil

    shutil.rmtree(project / ".venv")
    await session.environment_jobs.submit(action="sync")
    await session.environment_jobs.wait()
    assert isinstance(session.backend, UvBackend)
    assert session.environment_jobs.serialize_state()["lockfile_changed"] is True


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_the_projects_packages_are_its_environment_and_an_editable_source_is_not(
    project, manager
):
    """The identity keys what is installed; an editable source is keyed by what runs read,
    so neither is an undeclared read."""
    site = _site(project / ".venv")
    (site / "projdata.txt").write_text("x")
    src = project / "src"
    src.mkdir()
    (src / "editmod.py").write_text("VALUE = 1\n")
    (site / "_editable_proj.pth").write_text(str(src) + "\n")
    session = manager.open_notebook(_scratchpad(project))

    out = await mcp_server._scratch_run(
        manager,
        "import pathlib, projmod, pyarrow\n"
        "text = (pathlib.Path(projmod.__file__).parent / 'projdata.txt').read_text()",
    )
    assert out["status"] == "ok", str(out)
    assert "diagnostics" not in out, str(out)

    edited = await mcp_server._scratch_run(manager, "import editmod")
    assert edited["status"] == "ok", str(edited)
    assert "diagnostics" not in edited, str(edited)
    index = (session.path / ".strata" / "reads" / "code.json").read_text()
    assert json.dumps(str(src / "editmod.py")) in index


# --- environment identity E ---


def _attached(project: Path) -> Path:
    """A scratchpad on *project*'s environment, its overlay reconciled and E probed."""
    notebook = _scratchpad(project)
    overlay = reconcile(notebook, venv_python(project / ".venv"), _notebook_runtime_specifiers())
    assert not isinstance(overlay, str), overlay
    return notebook


def _probes(monkeypatch) -> list[Path]:
    from strata.notebook import project_env

    seen: list[Path] = []
    real = project_env._probe_identity

    def counted(notebook_dir, sites, owned=False):
        seen.append(notebook_dir)
        return real(notebook_dir, sites, owned=owned)

    monkeypatch.setattr(project_env, "_probe_identity", counted)
    return seen


def test_e_holds_while_nothing_it_was_probed_from_changes(project, monkeypatch):
    from strata.notebook.project_env import current_identity

    notebook = _attached(project)
    probes = _probes(monkeypatch)
    first = current_identity(notebook)
    # A file that shadows nothing preloaded: B is checked again, not probed.
    (project / "notes.txt").write_text("x")
    assert current_identity(notebook) == first
    assert probes == []


def test_e_is_probed_on_the_path_a_cell_finds(project):
    """Started with -P, as a cell is: Strata's own directory, whose datasets.py would
    shadow the user's, is not on it, so nothing there is watched."""
    from strata.notebook.project_env import environment_record

    package = str(Path(mcp_server.__file__).parent)
    record = environment_record(_attached(project))

    assert record is not None
    assert [p for p in record["observed"] if p.startswith(package)] == []


def test_a_record_from_an_older_probe_is_probed_again(project, monkeypatch):
    """One probed before -P listed Strata's directory on the path, with nothing observed
    that would change."""
    from strata.notebook.project_env import current_identity

    notebook = _attached(project)
    observed = notebook / OVERLAY_DIR / ".strata-observed.json"
    record = json.loads(observed.read_text())
    del record["probe"]
    observed.write_text(json.dumps(record))
    probes = _probes(monkeypatch)

    current_identity(notebook)

    assert probes == [notebook]


def test_a_module_in_the_project_that_would_shadow_a_preloaded_one_changes_e(project, monkeypatch):
    """The harness loaded orjson before the cell; under `python -c` here the project's
    would win, and no import of the cell's would record it."""
    from strata.notebook.project_env import current_identity

    notebook = _attached(project)
    first = current_identity(notebook)
    (project / "orjson.py").write_text("")
    assert current_identity(notebook) != first


def test_pythonpath_changes_e(project, monkeypatch, tmp_path):
    from strata.notebook.project_env import current_identity

    notebook = _attached(project)
    first = current_identity(notebook)
    (tmp_path / "elsewhere").mkdir()
    monkeypatch.setenv("PYTHONPATH", str(tmp_path / "elsewhere"))
    assert current_identity(notebook) != first


def test_an_install_into_the_project_changes_e_before_the_next_lookup(project):
    """No sync in between: the observation list sees the new distribution."""
    from strata.notebook.project_env import current_identity

    notebook = _attached(project)
    first = current_identity(notebook)
    _fake_dist(_site(project / ".venv"), "newlib", "1.0", record="", direct_url=None)
    assert current_identity(notebook) != first


def test_a_conda_environments_packages_are_part_of_e(tmp_path, monkeypatch):
    """pixi's: a library with no Python metadata (BLAS) changes what a cell computes."""
    from strata.notebook import code_reads

    prefix = tmp_path / "env"
    (prefix / "conda-meta").mkdir(parents=True)
    (prefix / "conda-meta" / "python-3.14.0-h0_cp314.json").write_text("{}")
    (tmp_path / "anchor").mkdir()
    monkeypatch.setattr(sys, "base_prefix", str(prefix))
    anchor = str(tmp_path / "anchor")

    first = code_reads.probe_environment(anchor, [], None, [])
    assert first["identity"]["conda"] == ["python-3.14.0-h0_cp314"]
    meta = str(prefix / "conda-meta")
    (prefix / "conda-meta" / "libopenblas-0.3.30-h1_0.json").write_text("{}")
    # The record's observation sees it before any probe: E no longer holds.
    mode, seen = first["observed"][meta]
    assert code_reads.watch_state(meta, mode) != seen
    second = code_reads.probe_environment(anchor, [], None, [])
    assert second["identity"]["conda"] == [
        "libopenblas-0.3.30-h1_0",
        "python-3.14.0-h0_cp314",
    ]


def test_an_environment_that_is_not_condas_keeps_its_identity(tmp_path, monkeypatch):
    """No `conda` entry at all, so no scratchpad outside conda reruns its cells."""
    from strata.notebook import code_reads

    monkeypatch.setattr(sys, "base_prefix", str(tmp_path))
    probed = code_reads.probe_environment(str(tmp_path), [], None, [])
    assert "conda" not in probed["identity"]


def test_repointing_an_editable_changes_e(project, tmp_path):
    """Same name, same version, another checkout: different code under one D."""
    from strata.notebook.project_env import current_identity

    site = _site(project / ".venv")
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    url = {"url": (tmp_path / "a").as_uri(), "dir_info": {"editable": True}}
    record = "edlib-1.0.dist-info/direct_url.json,,\n"
    _fake_dist(site, "edlib", "1.0", record=record, direct_url=url)
    notebook = _attached(project)
    first = current_identity(notebook)
    url["url"] = (tmp_path / "b").as_uri()
    (site / "edlib-1.0.dist-info" / "direct_url.json").write_text(json.dumps(url))
    assert current_identity(notebook) != first


def test_a_probe_that_fails_gives_an_identity_nothing_matches(project, monkeypatch):
    from strata.notebook import project_env

    notebook = _attached(project)
    _fake_dist(_site(project / ".venv"), "newlib", "1.0", record="", direct_url=None)

    probes = []

    def fails(notebook_dir, sites, owned=False):
        probes.append(notebook_dir)
        raise subprocess.CalledProcessError(1, "probe")

    monkeypatch.setattr(project_env, "_probe_identity", fails)
    first = project_env.current_identity(notebook)
    assert first.startswith(b"unprobed:")
    # The same while nothing it could see changes, and not probed again for it.
    assert project_env.current_identity(notebook) == first
    assert len(probes) == 1
    _fake_dist(_site(project / ".venv"), "otherlib", "1.0", record="", direct_url=None)
    assert project_env.current_identity(notebook) not in (first, b"")
    assert len(probes) == 2


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_cell_imports_a_module_beside_it_in_the_project(project, manager):
    """The anchor is first on the path, as under `python -c` in the project."""
    (project / "localmod.py").write_text("VALUE = 1\n")
    manager.open_notebook(_scratchpad(project))
    out = await mcp_server._scratch_run(manager, "import localmod\nv = localmod.VALUE")
    assert out["status"] == "ok", str(out)
    cell = out["cell"]
    again = await mcp_server._scratch_run(manager, "import localmod\nv = localmod.VALUE", cell)
    assert again["cache_hit"] is True, str(again)
    (project / "localmod.py").write_text("VALUE = 2\n")
    edited = await mcp_server._scratch_run(manager, "import localmod\nv = localmod.VALUE", cell)
    assert edited["cache_hit"] is False, str(edited)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_changed_environment_misses_with_no_sync_and_no_refresh(
    project, manager, monkeypatch
):
    """Before every key, not only before an MCP run: the executor's own path."""
    session = manager.open_notebook(_scratchpad(project))
    out = await mcp_server._scratch_run(manager, "x = 1")
    assert out["status"] == "ok", str(out)

    async def no_refresh():
        return None

    monkeypatch.setattr(session, "refresh_project_environment", no_refresh)
    hit = await mcp_server._scratch_run(manager, "x = 1", out["cell"])
    assert hit["cache_hit"] is True, str(hit)
    monkeypatch.setenv("PYTHONPATH", str(project))
    again = await mcp_server._scratch_run(manager, "x = 1", out["cell"])
    assert again["status"] == "ok", str(again)
    assert again["cache_hit"] is False, str(again)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_the_projects_installed_code_is_not_recorded_as_a_read(project, manager):
    """E covers it: recording every file of numpy on each run would be the cost."""
    session = manager.open_notebook(_scratchpad(project))
    out = await mcp_server._scratch_run(manager, "import projmod\nv = projmod.VALUE")
    assert out["status"] == "ok", str(out)
    index = (session.path / ".strata" / "reads" / "code.json").read_text()
    assert str(_site(project / ".venv")) not in index
    # Looked for first in the project, as `python -c` there would.
    assert json.dumps(str(project / "projmod.py")) in index


def _owned(anchor: Path) -> Path:
    """An owned scratchpad whose `.venv` runs this interpreter, as its record says."""
    from strata.notebook.project_env import ProjectEnv, write_record

    notebook = _scratchpad(anchor)
    python = venv_python(notebook / ".venv")
    python.parent.mkdir(parents=True)
    if os.name == "nt":
        pytest.skip("a wrapper script is no Windows interpreter")
    write_interpreter_shim(python)
    write_record(notebook, ProjectEnv(anchor, "owned", None, "no project environment"))
    return notebook


def test_an_owned_scratchpad_is_keyed_on_a_module_that_would_shadow_a_preloaded_one(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("PYTHONPATH", raising=False)
    notebook = _owned(tmp_path)
    lock = compute_lockfile_hash(notebook)
    first = environment_hash(notebook)
    assert environment_hash(notebook) == first
    (tmp_path / "orjson.py").write_text("")
    shadowed = environment_hash(notebook)
    assert shadowed != first
    (tmp_path / "orjson.py").write_text("X = 1\n")
    # An edit to a file already there leaves the project folder's listing as it was.
    edited = environment_hash(notebook)
    assert edited not in (first, shadowed)
    (tmp_path / "elsewhere").mkdir()
    monkeypatch.setenv("PYTHONPATH", str(tmp_path / "elsewhere"))
    assert environment_hash(notebook) not in (first, shadowed, edited)
    # What a sync changed and a publish attests is the lock's alone.
    assert compute_lockfile_hash(notebook) == lock
    assert environment_hash(notebook, check=False) == environment_hash(notebook)


def test_a_notebook_and_an_unbuilt_owned_scratchpad_key_on_their_lock_alone(tmp_path):
    from strata.notebook.project_env import ProjectEnv, write_record

    plain = create_notebook(tmp_path, "plain", initialize_environment=False)
    before = environment_hash(plain)
    assert before == compute_lockfile_hash(plain)
    (plain.parent / "orjson.py").write_text("")
    assert environment_hash(plain) == before
    assert not (plain / ".strata" / "environment").exists()

    unbuilt = _scratchpad(tmp_path / "unbuilt")
    write_record(unbuilt, ProjectEnv(tmp_path / "unbuilt", "owned", None, "none"))
    empty = create_notebook(tmp_path / "empty", "empty", initialize_environment=False)
    assert environment_hash(unbuilt) == environment_hash(empty)

    # Owned once, attached now with no overlay built: its old `.venv` keys nothing, and
    # with no identity yet it is probed (failing here) rather than keyed on its lock.
    moved = _owned(tmp_path / "moved")
    write_record(moved, ProjectEnv(tmp_path / "moved", "attached", Path("/p/python"), ".venv"))
    unprobed = environment_hash(moved)
    assert unprobed != environment_hash(empty)
    assert environment_hash(moved) == unprobed


def test_a_probe_that_left_no_identity_leaves_it_attached_everywhere(project):
    """Its record still runs its cells in the overlay, so nothing reads the environment it
    ran in before: its own `.venv`, its own lock and the local package it held."""
    from strata.notebook.env import audit_scope, local_packages
    from strata.notebook.project_env import ProjectEnv, write_record
    from strata.notebook.runtime_state import load_runtime_state
    from strata.notebook.writer import update_environment_metadata

    notebook = _attached(project)
    write_record(notebook, ProjectEnv(project, "attached", venv_python(project / ".venv"), ".venv"))
    scope = audit_scope(notebook)
    (project / "mylib" / "mylib").mkdir(parents=True)
    (project / "mylib" / "mylib" / "__init__.py").write_text("")
    (notebook / "uv.lock").write_text(
        'version = 1\nrequires-python = ">=3.12"\n\n'
        '[[package]]\nname = "scratch"\nversion = "0.1.0"\nsource = { virtual = "." }\n'
        'dependencies = [{ name = "mylib" }]\n\n'
        '[[package]]\nname = "mylib"\nversion = "0.1.0"\nsource = { editable = "../mylib" }\n'
    )
    (notebook / ".venv" / "bin").mkdir(parents=True)
    (notebook / ".venv" / "bin" / "python").write_text("")
    (notebook / ".venv" / "pyvenv.cfg").write_text("version_info = 9.9.9\n")
    (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).unlink()

    assert compute_lockfile_hash(notebook) == environment_hash(notebook, check=False)
    assert local_packages(notebook, check=False).key is None
    assert audit_scope(notebook) == scope
    update_environment_metadata(notebook)
    environment = load_runtime_state(notebook).environment
    assert environment.runtime_python_version != "9.9.9"
    assert environment.lockfile_hash == compute_lockfile_hash(notebook)


def test_the_lockfile_hash_never_probes_and_the_key_does(project, monkeypatch):
    """A sync's 'before' is E as last found (else it sees no change), and the event loop's
    staleness pass starts no probe."""
    from strata.notebook.env import local_packages

    notebook = _attached(project)
    before = compute_lockfile_hash(notebook)
    probes = _probes(monkeypatch)
    _fake_dist(_site(project / ".venv"), "newlib", "1.0", record="", direct_url=None)
    assert compute_lockfile_hash(notebook) == before
    assert local_packages(notebook, check=False).lockfile_hash == before
    assert probes == []
    assert environment_hash(notebook) != before
    assert len(probes) == 1


def test_the_import_variables_are_compared_as_the_cells_get_them(project, monkeypatch):
    """A variable the cells' environment leaves out is not one the server's has changed."""
    from strata.notebook import harness_env, project_env

    real = harness_env.harness_env

    def without_pythonpath(allowlist, extra=None):
        return {k: v for k, v in real(allowlist, extra).items() if k != "PYTHONPATH"}

    monkeypatch.setattr(harness_env, "harness_env", without_pythonpath)
    notebook = _attached(project)
    (project / "elsewhere").mkdir()
    monkeypatch.setenv("PYTHONPATH", str(project / "elsewhere"))
    probes = _probes(monkeypatch)
    first = project_env.current_identity(notebook)
    assert project_env.current_identity(notebook) == first
    assert probes == []


def test_a_warm_workers_preloads_are_in_b(tmp_path, monkeypatch):
    """A warm worker imports the declared dependencies before its cell: a project file
    that would shadow one of them is never an import the run records."""
    monkeypatch.delenv("PYTHONPATH", raising=False)
    notebook = _owned(tmp_path)
    pyproject = notebook / "pyproject.toml"
    text = pyproject.read_text()
    assert text.count("dependencies = [") == 1
    pyproject.write_text(text.replace("dependencies = [", 'dependencies = ["colorsys", '))
    first = environment_hash(notebook)
    (tmp_path / "colorsys.py").write_text("")
    assert environment_hash(notebook) != first


def test_an_edited_sitecustomize_probes_again(project, monkeypatch):
    """It can rewrite the path at startup, and editing it leaves every listing as it was."""
    from strata.notebook.project_env import current_identity

    custom = _site(project / ".venv") / "sitecustomize.py"
    custom.write_text("")
    notebook = _attached(project)
    probes = _probes(monkeypatch)
    current_identity(notebook)
    assert probes == []
    custom.write_text("import sys\n")
    current_identity(notebook)
    assert len(probes) == 1


def test_a_reinstall_from_a_path_at_the_same_version_changes_e(project):
    from strata.notebook.project_env import current_identity

    site = _site(project / ".venv")
    url = {"url": "file:///src/mylib", "dir_info": {}}
    listed = "mylib-0.1.0.dist-info/RECORD,,\n"
    _fake_dist(site, "mylib", "0.1.0", record="mylib.py,sha256=a,1\n" + listed, direct_url=url)
    notebook = _attached(project)
    first = current_identity(notebook)
    (site / "mylib-0.1.0.dist-info" / "RECORD").write_text("mylib.py,sha256=b,1\n" + listed)
    assert current_identity(notebook) != first


def test_a_failed_write_leaves_no_old_identity_beside_new_observations(project, monkeypatch):
    from strata.notebook import project_env

    notebook = _attached(project)
    identity = notebook / OVERLAY_DIR / ATTACHED_IDENTITY
    old = identity.read_bytes()
    real = project_env._write

    def fails_on_identity(path, text):
        if path.name == ATTACHED_IDENTITY:
            raise OSError("disk full")
        real(path, text)

    monkeypatch.setattr(project_env, "_write", fails_on_identity)
    _fake_dist(_site(project / ".venv"), "newlib", "1.0", record="", direct_url=None)
    assert project_env.current_identity(notebook) != old
    assert not identity.exists()
    project_env._failed.clear()
    monkeypatch.setattr(project_env, "_write", real)
    assert project_env.current_identity(notebook) not in (old, b"")


def test_a_reconcile_holds_es_lock(project, monkeypatch):
    """A key checked meanwhile waits, rather than probe a half-built overlay."""
    from strata.notebook import project_env

    notebook = _scratchpad(project)
    held = []

    def body(notebook_dir, project_python, runtime):
        held.append(project_env._identity_lock(notebook_dir, owned=False).locked())
        return "refused"

    monkeypatch.setattr(project_env, "_reconcile", body)
    assert reconcile(notebook, venv_python(project / ".venv"), []) == "refused"
    assert held == [True]


def test_a_notebook_marked_a_scratchpad_outside_one_gets_no_anchor(tmp_path):
    """Only a scratchpad in a project runs with the project first on its path."""
    from types import SimpleNamespace

    from strata.notebook.executor import CellExecutor

    def fields(path):
        executor = CellExecutor.__new__(CellExecutor)
        executor.session = SimpleNamespace(
            path=path, notebook_state=SimpleNamespace(scratchpad=True)
        )
        return executor._harness_fields()["code_reads"]

    marked = create_notebook(tmp_path / "plain", "plain", initialize_environment=False)
    assert "anchor" not in fields(marked)
    assert fields(_scratchpad(tmp_path / "proj"))["anchor"] == str(tmp_path / "proj")


def test_a_pth_that_prints_does_not_fail_the_probe(project):
    """What runs at startup may print before the probe's own line."""
    (_site(project / ".venv") / "noisy.pth").write_text("import sys; print('noise')\n")
    notebook = _attached(project)
    assert not (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).read_bytes().startswith(b"unprobed")


def _declare(project: Path, *deps: str) -> None:
    """*project*'s declared dependencies: a PEP 621 project with no uv.lock is never synced."""
    listed = ", ".join(json.dumps(d) for d in deps)
    (project / "pyproject.toml").write_text(
        f'[project]\nname = "proj"\nversion = "0"\ndependencies = [{listed}]\n'
    )


def test_the_warm_list_is_the_modules_the_declared_distributions_install(tmp_path):
    from strata.notebook.code_reads import scratch_warm_list

    _declare(tmp_path, "PyYAML>=6", "attrs")
    notebook = tmp_path / "nb"
    notebook.mkdir()
    warm = scratch_warm_list(str(tmp_path), str(notebook))
    assert {"yaml", "attr", "attrs"} <= set(warm)
    assert "PyYAML" not in warm and "_yaml" not in warm


def test_a_warm_entry_that_loads_tracked_code_is_dropped_and_so_is_one_reaching_it(project):
    """An editable sibling in the base image would be invisible to every run's record."""
    from strata.notebook.project_env import environment_record

    site = _site(project / ".venv")
    source = project / "packages" / "localdep"
    source.mkdir(parents=True)
    (source / "localdep.py").write_text("VALUE = 1\n")
    (site / "localdep.pth").write_text(f"{source}\n")
    # Installed, but it imports the sibling: seen only once the sibling is not loaded first.
    (site / "wrapper.py").write_text("import localdep\n")
    _declare(project, "localdep", "wrapper", "projmod")
    warm = (environment_record(_attached(project)) or {})["warm"]
    assert "projmod" in warm
    assert "localdep" not in warm and "wrapper" not in warm


def test_a_worker_built_before_a_shadowing_file_no_longer_holds(project):
    from strata.notebook.project_env import base_image, base_image_holds

    _declare(project, "projmod")
    notebook = _attached(project)
    found = base_image(notebook)
    assert found is not None and "projmod" in found[1]
    stamp = found[0]
    assert base_image_holds(notebook, stamp)
    assert not base_image_holds(notebook, None)
    (project / "projmod.py").write_text("")
    # Before any key checked E again: the worker's own B. Found failing, E is probed
    # again, so the worker replacing it is built on the new one.
    assert not base_image_holds(notebook, stamp)
    now = base_image(notebook)
    assert now is not None and now[0] != stamp
    assert base_image_holds(notebook, now[0])
    # The new E's B holds, but the worker was built on the old one.
    assert not base_image_holds(notebook, stamp)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_cold_run_and_a_warm_worker_preload_the_same_base_image(
    project, manager, monkeypatch
):
    from tests.conftest import LIVE_SERVER_TIMEOUT
    from tests.notebook.pool_helpers import warm_again

    # No pool of the session's own: the cold run is cold, and the one below is the only
    # one, which the manager drains.
    _no_warm_pool(monkeypatch)
    _declare(project, "projmod")
    session = manager.open_notebook(_scratchpad(project))
    assert session.warm_pool is None
    probe = "import os, sys\nf\"{os.path.basename(sys.argv[0])} {'projmod' in sys.modules}\""
    cold = await mcp_server._scratch_run(manager, probe)
    assert cold["status"] == "ok", str(cold)
    assert "harness.py" in cold["value"] and "True" in cold["value"], cold["value"]

    pool = session._python_warm_pool()
    pool.pool_size = 1
    pool.ready_timeout_seconds = LIVE_SERVER_TIMEOUT
    session.warm_pool = pool
    await pool.start()
    await warm_again(pool)
    warm = await mcp_server._scratch_run(manager, "x = 1\n" + probe)
    assert warm["status"] == "ok", str(warm)
    assert "pool_worker.py" in warm["value"] and "True" in warm["value"], warm["value"]

    # An env override reaches a library only if it is imported after: no base image,
    # and no warm worker, whose base came before any override.
    await warm_again(pool)
    overridden = await mcp_server._scratch_run(manager, "# @env FLAG=1\n" + probe)
    assert overridden["status"] == "ok", str(overridden)
    assert "harness.py False" in overridden["value"], overridden["value"]


def test_declaring_a_dependency_in_the_project_changes_the_base_image(project):
    from strata.notebook.project_env import current_identity, environment_record

    _declare(project)
    notebook = _attached(project)
    first = current_identity(notebook)
    assert "projmod" not in (environment_record(notebook) or {})["warm"]
    _declare(project, "projmod")
    assert current_identity(notebook) != first
    assert "projmod" in (environment_record(notebook) or {})["warm"]


def test_a_chain_of_editable_siblings_settles_in_one_round(project):
    """Each loaded by the one before: all are dropped together, not one per round."""
    from strata.notebook.project_env import environment_record

    site = _site(project / ".venv")
    names = ["sib_a", "sib_b", "sib_c", "sib_d", "sib_e", "sib_f"]
    for name, after in zip(names, [*names[1:], None], strict=True):
        source = project / "packages" / name
        source.mkdir(parents=True)
        (source / f"{name}.py").write_text(f"import {after}\n" if after else "")
        (site / f"{name}.pth").write_text(f"{source}\n")
    _declare(project, *names, "projmod")
    warm = (environment_record(_attached(project)) or {})["warm"]
    assert "projmod" in warm
    assert not set(names) & set(warm)


def test_a_warm_entry_a_project_file_shadows_is_left_to_the_cell(project):
    """Under `python -c` in the project its own file is what an import finds."""
    from strata.notebook.project_env import environment_record

    _declare(project, "projmod")
    (project / "projmod.py").write_text("")
    assert "projmod" not in (environment_record(_attached(project)) or {})["warm"]


def test_a_probe_between_the_reads_gives_no_base_image(project, monkeypatch):
    """Never an older list beside a newer identity."""
    from strata.notebook import project_env

    _declare(project, "projmod")
    notebook = _attached(project)
    real = project_env.environment_record
    identity = notebook / OVERLAY_DIR / ATTACHED_IDENTITY

    def probed_meanwhile(notebook_dir):
        found = real(notebook_dir)
        identity.write_text("another")
        return found

    monkeypatch.setattr(project_env, "environment_record", probed_meanwhile)
    assert project_env.base_image(notebook) is None


def test_a_cold_run_loads_the_base_image_only_while_e_is_known(project, tmp_path):
    """After a failed probe no identity stands, and workers spawn with none: so cold too."""
    from types import SimpleNamespace

    from strata.notebook.executor import CellExecutor

    _declare(project, "projmod")
    notebook = _attached(project)
    executor = CellExecutor.__new__(CellExecutor)
    executor.session = SimpleNamespace(
        path=notebook, notebook_state=SimpleNamespace(scratchpad=True)
    )
    assert "projmod" in executor._harness_fields()["code_reads"]["warm"]
    (notebook / OVERLAY_DIR / ATTACHED_IDENTITY).unlink()
    assert executor._harness_fields()["code_reads"]["warm"] == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_scratchpad_run_keeps_its_project_code_compiled(project, manager, monkeypatch):
    _no_warm_pool(monkeypatch)
    (project / "helper.py").write_text("VALUE = 5\n")
    session = manager.open_notebook(_scratchpad(project))
    got = await mcp_server._scratch_run(manager, "import helper\nx = helper.VALUE")
    assert got["status"] == "ok", str(got)
    # The project's module, and nothing of the interpreter's or the environment's.
    assert len(list((session.path / ".strata" / "pycache").iterdir())) == 1


def test_with_a_harness_user_no_code_is_kept_between_runs(project, monkeypatch):
    """Code a cell could write would run in later runs: the cache is off."""
    from strata.notebook import executor as executor_module
    from strata.notebook.executor import CellExecutor

    notebook = _attached(project)
    executor = CellExecutor.__new__(CellExecutor)
    executor.session = SimpleNamespace(
        path=notebook, notebook_state=SimpleNamespace(scratchpad=True)
    )
    monkeypatch.setattr(executor_module, "prepare_work_dir", lambda *_args: None)
    monkeypatch.setattr(executor_module, "resolve_harness_user", lambda: None)
    assert executor._harness_fields()["code_reads"]["pycache"] == str(
        notebook / ".strata" / "pycache"
    )
    monkeypatch.setattr(executor_module, "resolve_harness_user", object)
    assert "pycache" not in executor._harness_fields()["code_reads"]


def test_a_notebook_runs_as_before_the_scratchpad_profile(tmp_path, monkeypatch):
    """No recorder, base image, code cache, probe or claim-time check outside a scratchpad:
    a notebook's key never depends on what was preloaded (4.9.2)."""
    from strata.notebook import project_env
    from strata.notebook.env import _lockfile_hash
    from strata.notebook.executor import CellExecutor
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import create_notebook

    path = create_notebook(tmp_path, "plain", initialize_environment=False)
    (path / "uv.lock").write_text("version = 1\n")

    def probed(*_args, **_kwargs):
        raise AssertionError("a notebook's environment was probed")

    monkeypatch.setattr(project_env, "_probe_identity", probed)
    state = SimpleNamespace(scratchpad=False)
    executor = CellExecutor.__new__(CellExecutor)
    executor.session = SimpleNamespace(path=path, notebook_state=state)
    assert "code_reads" not in executor._harness_fields()
    pool = NotebookSession._python_warm_pool(
        SimpleNamespace(path=path, notebook_state=state, venv_python=None)
    )
    assert pool.base_image is None and pool.base_image_holds is None
    assert environment_hash(path) == _lockfile_hash(path, None, None)


# --- a scratchpad runs on this machine (4.9.3) ---

_WORKER_URL = "http://127.0.0.1:9000/v1/execute"


@pytest.mark.parametrize("scratchpad", [True, False])
@pytest.mark.parametrize("by", ["annotation", "default"])
def test_a_scratchpad_cell_runs_on_this_machine_only(tmp_path, scratchpad, by):
    from strata.notebook.writer import update_notebook_worker

    notebook = (
        _scratchpad(tmp_path)
        if scratchpad
        else create_notebook(tmp_path, "nb", initialize_environment=False)
    )
    if by == "default":
        update_notebook_worker(notebook, "gpu")
    state = parse_notebook(notebook)

    def errors(source: str) -> list:
        cell = CellState(id="c1", source=source)
        found = validate_cell_annotations(cell, state)
        return [d for d in found if d.severity == DiagnosticSeverity.ERROR]

    found = errors("# @worker gpu\nx = 1\n" if by == "annotation" else "x = 1\n")
    # Kept local by its own annotation, whatever the default.
    assert errors("# @worker local\nx = 1\n") == []
    if not scratchpad:
        assert found == []
        return
    line = 1 if by == "annotation" else None
    assert [(d.code, d.line) for d in found] == [("scratchpad_remote_worker", line)]
    assert "runs on this machine" in found[0].message
    assert "use a notebook" in found[0].message


def test_a_scratchpad_takes_no_worker(tmp_path):
    from strata.notebook.ops import LocalNotebookOps, NotebookOpsError

    notebook = _scratchpad(tmp_path)
    ops = LocalNotebookOps(notebook)
    with pytest.raises(NotebookOpsError, match="runs on this machine"):
        ops.add_worker("gpu", url=_WORKER_URL)
    with pytest.raises(NotebookOpsError, match="runs on this machine"):
        ops.set_default_worker("gpu")
    ops.set_default_worker("local")
    state = parse_notebook(notebook)
    assert state.workers == []
    assert state.worker is None


def test_a_scratchpad_connects_no_ssh_worker_before_provisioning(tmp_path):
    from strata.notebook.ops import NotebookOpsError
    from strata.notebook.ssh_worker_service import establish_ssh_worker

    class Untouched:
        def establish(self, *_args, **_kwargs):
            raise AssertionError("provisioned a box the scratchpad cannot use")

    session = SimpleNamespace(notebook_state=parse_notebook(_scratchpad(tmp_path)))
    with pytest.raises(NotebookOpsError, match="runs on this machine"):
        establish_ssh_worker(session, Untouched(), ssh_target="user@gpu-box")


@pytest.mark.asyncio
async def test_a_scratchpads_worker_routes_refuse(tmp_path):
    from fastapi import HTTPException

    from strata.notebook.models import WorkerBackendType, WorkerConfig, WorkerSpec
    from strata.notebook.routes import (
        WorkerConfigRequest,
        WorkersConfigRequest,
        update_notebook_worker_endpoint,
        update_notebook_workers_endpoint,
    )

    notebook = _scratchpad(tmp_path)
    session = SimpleNamespace(notebook_state=parse_notebook(notebook), path=notebook)
    spec = WorkerSpec(
        name="gpu", backend=WorkerBackendType.EXECUTOR, config=WorkerConfig(url=_WORKER_URL)
    )
    with pytest.raises(HTTPException, match="runs on this machine"):
        await update_notebook_workers_endpoint("nb", session, WorkersConfigRequest(workers=[spec]))
    with pytest.raises(HTTPException, match="runs on this machine") as refused:
        await update_notebook_worker_endpoint("nb", session, WorkerConfigRequest(worker="gpu"))
    assert refused.value.status_code == 400
    assert parse_notebook(notebook).workers == []


@pytest.mark.asyncio
async def test_a_scratchpads_listed_workers_can_still_go(tmp_path, manager):
    """One written before scratchpads took none: removed one at a time, never added to."""
    from fastapi import HTTPException

    from strata.notebook.models import WorkerBackendType, WorkerConfig, WorkerSpec
    from strata.notebook.routes import WorkersConfigRequest, update_notebook_workers_endpoint
    from strata.notebook.writer import update_notebook_workers

    def spec(name: str) -> WorkerSpec:
        config = WorkerConfig(url=_WORKER_URL)
        return WorkerSpec(name=name, backend=WorkerBackendType.EXECUTOR, config=config)

    notebook = _scratchpad(tmp_path)
    update_notebook_workers(notebook, [spec("gpu"), spec("cpu")])
    session = manager.open_notebook(notebook)
    with pytest.raises(HTTPException, match="worker 'new'"):
        await update_notebook_workers_endpoint(
            "nb", session, WorkersConfigRequest(workers=[spec("cpu"), spec("new")])
        )
    await update_notebook_workers_endpoint(
        "nb", session, WorkersConfigRequest(workers=[spec("cpu")])
    )
    assert [w.name for w in parse_notebook(notebook).workers] == ["cpu"]


def test_a_cells_own_worker_is_named_as_its_own(tmp_path):
    state = parse_notebook(_scratchpad(tmp_path))
    cell = CellState(id="c1", source="x = 1\n", worker="gpu")
    state.cells.append(cell)
    (found,) = [
        d for d in validate_cell_annotations(cell, state) if d.severity == DiagnosticSeverity.ERROR
    ]
    assert found.message.startswith("The cell's worker `gpu` in notebook.toml")


def test_an_ssh_worker_named_local_is_refused_before_provisioning(tmp_path):
    from strata.notebook.ops import NotebookOpsError
    from strata.notebook.ssh_worker_service import establish_ssh_worker

    class Untouched:
        def establish(self, *_args, **_kwargs):
            raise AssertionError("provisioned a box for a name that is refused")

    notebook = create_notebook(tmp_path, "nb", initialize_environment=False)
    session = SimpleNamespace(notebook_state=parse_notebook(notebook))
    with pytest.raises(NotebookOpsError, match="reserved"):
        establish_ssh_worker(session, Untouched(), ssh_target="user@box", name="local")


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
async def test_a_scratchpad_run_on_a_remote_worker_is_refused_with_the_reason(
    project, manager, monkeypatch
):
    _no_warm_pool(monkeypatch)  # the refusal is over before a pool would be ready to drain
    manager.open_notebook(_attached(project))
    got = await mcp_server._scratch_run(manager, "# @worker gpu\nx = 1")
    assert got["status"] != "ok", str(got)
    assert "runs on this machine" in str(got), str(got)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
@pytest.mark.parametrize("path", ["cold", "warm"])
async def test_a_value_of_a_project_class_loads_and_its_code_keys_the_reader(
    project, manager, monkeypatch, path
):
    """A pickled instance imports its class's module as it loads: from the project, and
    recorded, since the reading cell runs that module's code."""
    from tests.conftest import LIVE_SERVER_TIMEOUT
    from tests.notebook.pool_helpers import warm_again

    _no_warm_pool(monkeypatch)
    shapes = project / "shapes.py"
    shapes.write_text(
        "class Box:\n    def __init__(self, n):\n        self.n = n\n"
        "    def size(self):\n        return self.n\n"
    )
    session = manager.open_notebook(_attached(project))
    if path == "warm":
        pool = session._python_warm_pool()
        # Two: the edit below reruns the maker too, each run on a warm worker.
        pool.pool_size = 2
        pool.ready_timeout_seconds = LIVE_SERVER_TIMEOUT
        session.warm_pool = pool
        await pool.start()
        await warm_again(pool)
    made = await mcp_server._scratch_run(manager, "from shapes import Box\nbox = Box(3)")
    assert made["status"] == "ok", str(made)
    if path == "warm":
        await warm_again(session.warm_pool)
    # Names the process that ran it: the warm case must not quietly run cold.
    reader = 'import os, sys\nf"{box.size()} {os.path.basename(sys.argv[0])}"'
    runner = "pool_worker.py" if path == "warm" else "harness.py"
    read = await mcp_server._scratch_run(manager, reader)
    assert read["status"] == "ok", str(read)
    assert read["value"] == f"3 {runner}", str(read)
    # Both runs recorded the module: the one that imported it, and the one whose input
    # loading did.
    index = json.loads((session.path / ".strata" / "reads" / "code.json").read_text())
    runs = [run for entries in index.values() for run in entries]
    assert sum(any(p.endswith(f"{os.sep}shapes.py") for p in run) for run in runs) == 2, index

    shapes.write_text(shapes.read_text().replace("return self.n", "return self.n * 10"))
    if path == "warm":
        await warm_again(session.warm_pool)
    again = await mcp_server._scratch_run(manager, reader, cell=read["cell"])
    assert again["status"] == "ok", str(again)
    assert again["value"] == f"30 {runner}", str(again)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
@pytest.mark.parametrize("path", ["cold", "warm"])
async def test_a_native_read_while_an_input_loads_keys_the_reader(
    project, manager, monkeypatch, path
):
    """Project code unpickling runs (``__setstate__``) is the cell's, its native reads too."""
    from tests.conftest import LIVE_SERVER_TIMEOUT
    from tests.notebook.pool_helpers import warm_again

    _no_warm_pool(monkeypatch)
    data = project / "rows.parquet"
    pq.write_table(pa.table({"x": [1, 2]}), data)
    (project / "shapes.py").write_text(
        "import pyarrow.parquet as pq\n"
        "class Rows:\n"
        "    def __init__(self, path):\n"
        "        self.path = path\n"
        "    def __getstate__(self):\n"
        "        return {'path': self.path}\n"
        "    def __setstate__(self, state):\n"
        "        self.path = state['path']\n"
        "        self.count = pq.read_table(self.path).num_rows\n"
    )
    session = manager.open_notebook(_attached(project))
    if path == "warm":
        pool = session._python_warm_pool()
        pool.pool_size = 1
        pool.ready_timeout_seconds = LIVE_SERVER_TIMEOUT
        session.warm_pool = pool
        await pool.start()
        await warm_again(pool)
    made = await mcp_server._scratch_run(
        manager, f"from shapes import Rows\nrows = Rows({str(data)!r})"
    )
    assert made["status"] == "ok", str(made)
    if path == "warm":
        await warm_again(session.warm_pool)
    reader = 'import os, sys\nf"{rows.count} {os.path.basename(sys.argv[0])}"'
    runner = "pool_worker.py" if path == "warm" else "harness.py"
    read = await mcp_server._scratch_run(manager, reader)
    assert read["status"] == "ok", str(read)
    assert read["value"] == f"2 {runner}", str(read)

    pq.write_table(pa.table({"x": [1, 2, 3]}), data)
    if path == "warm":
        await warm_again(session.warm_pool)
    again = await mcp_server._scratch_run(manager, reader, cell=read["cell"])
    assert again["status"] == "ok", str(again)
    assert again["value"] == f"3 {runner}", str(again)


@pytest.mark.asyncio
@pytest.mark.usefixtures("_server")
@pytest.mark.parametrize(
    ("maker", "reader"),
    [
        pytest.param(["import shapes"], "shapes.Box(3).size()", id="module"),
        pytest.param(
            ["from shapes import Box\ndef make(n):\n    return Box(n)"],
            "make(3).size()",
            id="cell-function",
        ),
        pytest.param(
            ["import shapes\nfns = {'mk': lambda n: shapes.Box(n)}"],
            "fns['mk'](3).size()",
            id="lambda-subimport",
        ),
        pytest.param(
            ["from shapes import Box\nclass Big(Box):\n    pass\nbig = Big(3)"],
            "big.size()",
            id="class-by-value",
        ),
        pytest.param(
            # A class one cell exports, its instance another's: module/cell-instance.
            [
                (
                    "class Lazy:\n"
                    "    def __init__(self, n):\n"
                    "        self.n = n\n"
                    "    def __getstate__(self):\n"
                    "        return {'n': self.n}\n"
                    "    def __setstate__(self, state):\n"
                    "        import shapes\n"
                    "        self.box = shapes.Box(state['n'])\n"
                ),
                "lazy = Lazy(3)",
            ],
            "lazy.box.size()",
            id="cell-instance-setstate",
        ),
    ],
)
async def test_each_way_a_value_imports_the_project_as_it_loads(
    project, manager, monkeypatch, maker, reader
):
    """Not only a class a pickle names: a module, a cell's own module, what a reduce
    callable imports. Each resolves against the project and keys the reader."""
    _no_warm_pool(monkeypatch)
    shapes = project / "shapes.py"
    shapes.write_text(
        "class Box:\n    def __init__(self, n):\n        self.n = n\n"
        "    def size(self):\n        return self.n\n"
    )
    manager.open_notebook(_attached(project))
    for source in maker:
        made = await mcp_server._scratch_run(manager, source)
        assert made["status"] == "ok", str(made)
    read = await mcp_server._scratch_run(manager, reader)
    assert read["status"] == "ok", str(read)
    assert read["value"] == 3, str(read)

    shapes.write_text(shapes.read_text().replace("return self.n", "return self.n * 10"))
    again = await mcp_server._scratch_run(manager, reader, cell=read["cell"])
    assert again["status"] == "ok", str(again)
    assert again["value"] == 30, str(again)
