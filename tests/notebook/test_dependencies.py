"""Tests for dependency management.

Covers the dependencies.py core operations, the REST and WebSocket endpoints, and lockfile
hash change detection.
"""

from __future__ import annotations

import asyncio
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from strata.notebook import dependencies
from strata.notebook.dependencies import (
    DependencyChangeResult,
    EnvironmentOperationLog,
    RPackageInfo,
    RPackageListing,
    add_dependency,
    ensure_dev_tool,
    export_requirements_text,
    import_environment_yaml_text,
    import_environment_yaml_text_streaming,
    import_requirements_text,
    import_requirements_text_streaming,
    is_valid_r_package_name,
    list_dependencies,
    list_r_packages,
    list_resolved_dependencies,
    parse_environment_yaml_text,
    parse_requirements_text,
    preview_environment_yaml_text,
    preview_requirements_text,
    remove_dependency,
    renv_add,
    renv_init,
)
from strata.notebook.executor import CellExecutor
from strata.notebook.models import CellStaleness, CellStatus
from strata.notebook.session import DependencyMutationOutcome
from strata.notebook.writer import create_notebook
from tests.notebook.e2e_fixtures import (
    NotebookBuilder,
    create_test_app,
    open_notebook_session,
    ws_connect,
)

pytestmark = pytest.mark.integration

# Core dependency operations


class TestListDependencies:
    """list_dependencies() parses pyproject.toml."""

    def test_empty_notebook(self, tmp_path: Path):
        """A new notebook ships the runtime baseline deps (pyarrow, orjson, cloudpickle), which the
        harness, pool worker and serializer import unconditionally.
        """
        nb_dir = create_notebook(tmp_path, "empty")
        deps = list_dependencies(nb_dir)
        names = sorted(d.name for d in deps)
        assert names == ["cloudpickle", "orjson", "pyarrow"]

    def test_after_add(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "with_dep")
        result = add_dependency(nb_dir, "six")
        assert result.success
        deps = list_dependencies(nb_dir)
        names = [d.name for d in deps]
        assert "six" in names

    def test_with_version_specifier(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "versioned")
        add_dependency(nb_dir, "six>=1.0")
        deps = list_dependencies(nb_dir)
        six_dep = next((d for d in deps if d.name == "six"), None)
        assert six_dep is not None
        assert six_dep.specifier is not None
        assert ">=" in str(six_dep.specifier)

    def test_no_pyproject(self, tmp_path: Path):
        deps = list_dependencies(tmp_path)
        assert deps == []


class TestAddDependency:
    """add_dependency() calls uv add."""

    def test_add_package(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "add_test")
        result = add_dependency(nb_dir, "six")
        assert result.success
        assert result.action == "add"
        assert result.package == "six"
        assert result.lockfile_changed is True

    def test_add_already_present(self, tmp_path: Path):
        """Adding an existing dependency is idempotent."""
        nb_dir = create_notebook(tmp_path, "double_add")
        add_dependency(nb_dir, "six")
        result = add_dependency(nb_dir, "six")
        # uv add is idempotent, so a repeat still succeeds.
        assert result.success

    def test_add_nonexistent_package(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "bad_pkg")
        result = add_dependency(nb_dir, "this-package-definitely-does-not-exist-xyz123")
        assert result.success is False
        assert result.error is not None

    def test_dev_flag_passes_uv_add_dev(self, tmp_path: Path):
        """``dev=True`` runs ``uv add --dev`` (so the tool lands in the dev group)."""
        nb_dir = create_notebook(tmp_path, "dev_arg")
        captured: dict = {}
        original = add_dependency.__globals__["_run_uv_command"]

        def _capture(notebook_dir, args, **kwargs):
            captured["args"] = args
            return original(notebook_dir, args, **kwargs)

        with patch("strata.notebook.dependencies._run_uv_command", side_effect=_capture):
            result = add_dependency(nb_dir, "iniconfig", dev=True)

        assert result.success
        assert captured["args"] == ["add", "--dev", "iniconfig"]

    def test_many_packages_are_one_uv_add(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "many")
        runs: list = []
        original = add_dependency.__globals__["_run_uv_command"]

        def _capture(notebook_dir, args, **kwargs):
            runs.append(args)
            return original(notebook_dir, args, **kwargs)

        with patch("strata.notebook.dependencies._run_uv_command", side_effect=_capture):
            result = add_dependency(nb_dir, "six", "iniconfig")

        assert result.success and result.package == "six iniconfig"
        assert runs == [["add", "six", "iniconfig"]]
        names = {d.name for d in result.dependencies}
        assert {"six", "iniconfig"} <= names

    def test_dev_dependency_not_in_runtime_deps(self, tmp_path: Path):
        """A dev add lands in [dependency-groups] dev, not [project.dependencies]."""
        import tomllib

        nb_dir = create_notebook(tmp_path, "dev_group")
        assert add_dependency(nb_dir, "iniconfig", dev=True).success

        data = tomllib.loads((nb_dir / "pyproject.toml").read_text())
        runtime = data.get("project", {}).get("dependencies", [])
        dev = data.get("dependency-groups", {}).get("dev", [])
        assert not any("iniconfig" in d for d in runtime)
        assert any("iniconfig" in d for d in dev)

    def test_ensure_dev_tool_installs_into_dev_group(self, tmp_path: Path):
        """``ensure_dev_tool`` is the generic provisioning entry (dev group)."""
        import tomllib

        nb_dir = create_notebook(tmp_path, "ensure_tool")
        result = ensure_dev_tool(nb_dir, "iniconfig")

        assert result.success
        data = tomllib.loads((nb_dir / "pyproject.toml").read_text())
        dev = data.get("dependency-groups", {}).get("dev", [])
        assert any("iniconfig" in d for d in dev)

    def test_add_when_uv_missing(self, tmp_path: Path):
        with patch(
            "strata.notebook.dependencies.subprocess.run",
            side_effect=FileNotFoundError,
        ):
            result = add_dependency(tmp_path, "requests")
            assert result.success is False
            assert result.error is not None
            assert "uv not found" in result.error

    def test_add_records_operation_log(self, tmp_path: Path):
        """Successful add operations should expose uv command details."""
        nb_dir = create_notebook(tmp_path, "add_log")
        with patch(
            "strata.notebook.dependencies.subprocess.run",
            return_value=subprocess.CompletedProcess(
                args=["uv", "add", "requests"],
                returncode=0,
                stdout="Resolved 1 package\nInstalled requests\n",
                stderr="Using cached wheels\n",
            ),
        ):
            result = add_dependency(nb_dir, "requests")

        assert result.success is True
        assert result.operation_log is not None
        assert result.operation_log.command == "uv add requests"
        assert "Resolved 1 package" in result.operation_log.stdout
        assert "Using cached wheels" in result.operation_log.stderr
        assert result.operation_log.duration_ms is not None


class TestRemoveDependency:
    """remove_dependency() calls uv remove."""

    def test_remove_package(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "remove_test")
        add_dependency(nb_dir, "six")
        result = remove_dependency(nb_dir, "six")
        assert result.success
        assert result.action == "remove"
        assert result.lockfile_changed is True

        deps = list_dependencies(nb_dir)
        names = [d.name for d in deps]
        assert "six" not in names

    def test_remove_nonexistent(self, tmp_path: Path):
        nb_dir = create_notebook(tmp_path, "remove_missing")
        result = remove_dependency(nb_dir, "this-package-not-installed")
        assert result.success is False
        assert result.error is not None


class TestRequirementsCompatibility:
    """requirements.txt export/import helpers."""

    def test_export_requirements_text(self, tmp_path: Path):
        """Export should preserve direct dependency specifiers."""
        nb_dir = create_notebook(tmp_path, "requirements_export")
        add_dependency(nb_dir, "six==1.17.0")

        exported = export_requirements_text(nb_dir)

        assert exported.endswith("\n")
        assert "pyarrow>=18.0.0" in exported
        assert "six==1.17.0" in exported

    def test_import_requirements_text_replaces_direct_dependencies(self, tmp_path: Path):
        """Import should replace the notebook's direct dependency set."""
        nb_dir = create_notebook(tmp_path, "requirements_import")
        add_dependency(nb_dir, "requests")

        result = import_requirements_text(
            nb_dir,
            "pyarrow>=18.0.0\nsix==1.17.0\n",
        )

        assert result.success is True
        assert result.imported_count == 2
        names = [dep.name for dep in result.dependencies]
        assert "pyarrow" in names
        assert "six" in names
        assert "requests" not in names

    def test_import_requirements_records_operation_log(self, tmp_path: Path):
        """requirements.txt imports should preserve the underlying uv sync details."""
        nb_dir = create_notebook(tmp_path, "requirements_log")

        with patch(
            "strata.notebook.dependencies.subprocess.run",
            return_value=subprocess.CompletedProcess(
                args=["uv", "sync"],
                returncode=0,
                stdout="Resolved 2 packages\n",
                stderr="Prepared environment\n",
            ),
        ):
            result = import_requirements_text(
                nb_dir,
                "pyarrow>=18.0.0\nsix==1.17.0\n",
            )

        assert result.success is True
        assert result.operation_log is not None
        assert result.operation_log.command == "uv sync"
        assert "Resolved 2 packages" in result.operation_log.stdout
        assert "Prepared environment" in result.operation_log.stderr

    @pytest.mark.asyncio
    async def test_import_requirements_text_streaming_records_live_output(
        self, tmp_path: Path, monkeypatch
    ):
        """Streaming requirements import should preserve command output and success state."""
        nb_dir = create_notebook(tmp_path, "requirements_streaming")

        async def _fake_run_uv_command_streaming(
            notebook_dir: Path,
            args: list[str],
            *,
            timeout: int,
            display_name: str,
            on_update=None,
        ):
            del notebook_dir
            del timeout
            del display_name
            if on_update is not None:
                await on_update("stdout", "Resolved 2 packages\n", False)
            return type(
                "FakeUvResult",
                (),
                {
                    "success": True,
                    "error": None,
                    "operation_log": EnvironmentOperationLog(
                        command=" ".join(["uv", *args]),
                        duration_ms=11,
                        stdout="Resolved 2 packages\n",
                        stderr="Prepared environment\n",
                        stdout_truncated=False,
                        stderr_truncated=False,
                    ),
                },
            )()

        monkeypatch.setattr(
            "strata.notebook.dependencies.run_uv_command_streaming",
            _fake_run_uv_command_streaming,
        )

        result = await import_requirements_text_streaming(
            nb_dir,
            "pyarrow>=18.0.0\nsix==1.17.0\n",
        )

        assert result.success is True
        assert result.operation_log is not None
        assert result.operation_log.command == "uv sync"
        assert "Resolved 2 packages" in result.operation_log.stdout
        assert "Prepared environment" in result.operation_log.stderr

    def test_parse_requirements_text_rejects_pip_flags(self):
        """Unsupported pip-style directives should fail clearly."""
        with pytest.raises(ValueError, match="Unsupported requirements entry"):
            parse_requirements_text("-r base.txt")

    def test_environment_yaml_import_needs_no_extra(self):
        """The base install ships PyYAML; a slim `uv tool install` can import environment.yaml."""
        import tomllib

        root = Path(__file__).resolve().parents[2]
        with open(root / "pyproject.toml", "rb") as f:
            dependencies = tomllib.load(f)["project"]["dependencies"]
        assert any(dep.startswith("pyyaml") for dep in dependencies)

    def test_parse_environment_yaml_text_extracts_pip_compatible_requirements(self):
        """environment.yaml import should translate a supported subset with warnings."""
        requirements, warnings = parse_environment_yaml_text(
            """
name: demo
channels:
  - conda-forge
dependencies:
  - python=3.13
  - python-dateutil=2.9.0
  - pyarrow=22.0.0
  - six=1.17.0
  - pip
  - pip:
      - requests==2.32.3
"""
        )

        assert requirements == [
            "python-dateutil==2.9.0",
            "pyarrow==22.0.0",
            "six==1.17.0",
            "requests==2.32.3",
        ]
        assert any("channels" in warning for warning in warnings)
        assert any("python version pin" in warning for warning in warnings)

    @pytest.mark.parametrize("pin", ["python[version='>=3.9']", "python >=3.11", "python"])
    def test_every_conda_python_pin_form_is_dropped(self, pin):
        """Conda match-spec brackets are an interpreter pin too, not a package named python."""
        requirements, warnings = parse_environment_yaml_text(
            f'dependencies:\n  - "{pin}"\n  - python-dateutil=2.9.0\n'
        )

        assert requirements == ["python-dateutil==2.9.0"]
        assert any("python version pin" in warning for warning in warnings)

    def test_import_environment_yaml_text_replaces_direct_dependencies(self, tmp_path: Path):
        """environment.yaml import should best-effort replace direct dependencies."""
        nb_dir = create_notebook(tmp_path, "environment_yaml_import")
        add_dependency(nb_dir, "requests")

        result = import_environment_yaml_text(
            nb_dir,
            """
name: demo
dependencies:
  - pyarrow=22.0.0
  - six=1.17.0
  - pip:
      - urllib3==2.5.0
""",
        )

        assert result.success is True
        assert result.imported_count == 3
        names = [dep.name for dep in result.dependencies]
        assert "pyarrow" in names
        assert "six" in names
        assert "urllib3" in names
        assert "requests" not in names

    @pytest.mark.asyncio
    async def test_import_environment_yaml_text_streaming_preserves_warnings(
        self, tmp_path: Path, monkeypatch
    ):
        """Streaming environment.yaml import should keep best-effort warnings."""
        nb_dir = create_notebook(tmp_path, "environment_yaml_streaming")

        async def _fake_run_uv_command_streaming(
            notebook_dir: Path,
            args: list[str],
            *,
            timeout: int,
            display_name: str,
            on_update=None,
        ):
            del notebook_dir
            del timeout
            del display_name
            if on_update is not None:
                await on_update("stderr", "Resolving translated environment\n", False)
            return type(
                "FakeUvResult",
                (),
                {
                    "success": True,
                    "error": None,
                    "operation_log": EnvironmentOperationLog(
                        command=" ".join(["uv", *args]),
                        duration_ms=13,
                        stdout="",
                        stderr="Resolving translated environment\n",
                        stdout_truncated=False,
                        stderr_truncated=False,
                    ),
                },
            )()

        monkeypatch.setattr(
            "strata.notebook.dependencies.run_uv_command_streaming",
            _fake_run_uv_command_streaming,
        )

        result = await import_environment_yaml_text_streaming(
            nb_dir,
            """
name: demo
channels:
  - conda-forge
dependencies:
  - python=3.13
  - pyarrow=22.0.0
  - six=1.17.0
""",
        )

        assert result.success is True
        assert any("channels" in warning for warning in result.warnings)
        assert any("python version pin" in warning for warning in result.warnings)
        assert result.operation_log is not None
        assert result.operation_log.command == "uv sync"

    def test_list_resolved_dependencies_reads_uv_lock(self, tmp_path: Path):
        """Resolved dependencies should be listed from uv.lock."""
        nb_dir = create_notebook(tmp_path, "resolved_list")
        add_dependency(nb_dir, "six==1.17.0")

        resolved = list_resolved_dependencies(nb_dir)

        names = [dep.name for dep in resolved]
        assert "pyarrow" in names
        assert "six" in names
        six_dep = next(dep for dep in resolved if dep.name == "six")
        assert str(six_dep.version) == "1.17.0"

    def test_preview_requirements_text_reports_diff(self, tmp_path: Path):
        """Requirements preview should report additions, removals, and unchanged deps."""
        nb_dir = create_notebook(tmp_path, "requirements_preview")
        add_dependency(nb_dir, "requests==2.32.3")

        preview = preview_requirements_text(
            nb_dir,
            "pyarrow>=18.0.0\norjson>=3.10.0\ncloudpickle>=3.0.0\nsix==1.17.0\n",
        )

        assert preview.imported_count == 4
        assert [dep.name for dep in preview.additions] == ["six"]
        assert [dep.name for dep in preview.removals] == ["requests"]
        assert sorted(dep.name for dep in preview.unchanged) == [
            "cloudpickle",
            "orjson",
            "pyarrow",
        ]

    def test_preview_environment_yaml_text_reports_warnings_and_diff(self, tmp_path: Path):
        """environment.yaml preview should translate, warn, and diff dependencies."""
        nb_dir = create_notebook(tmp_path, "environment_yaml_preview")
        add_dependency(nb_dir, "requests==2.32.3")

        preview = preview_environment_yaml_text(
            nb_dir,
            """
name: demo
channels:
  - conda-forge
dependencies:
  - python=3.13
  - pyarrow=22.0.0
  - six=1.17.0
""",
        )

        assert preview.imported_count == 2
        assert any("channels" in warning for warning in preview.warnings)
        assert any("python version pin" in warning for warning in preview.warnings)
        # Current notebook baseline (pyarrow, orjson, cloudpickle) +
        # requests. YAML pins pyarrow at a different version and adds
        # six. Version differences produce matching remove+add entries.
        # orjson and cloudpickle are runtime packages the YAML does not
        # name, so they stay.
        assert [dep.name for dep in preview.additions] == ["pyarrow", "six"]
        assert sorted(dep.name for dep in preview.removals) == ["pyarrow", "requests"]
        assert sorted(dep.name for dep in preview.unchanged) == ["cloudpickle", "orjson"]

    def test_an_import_that_omits_the_runtime_packages_keeps_them(self, tmp_path: Path):
        """The harness imports pyarrow/orjson/cloudpickle; a requirements file rarely lists them."""
        nb_dir = create_notebook(tmp_path, "requirements_keep_runtime")
        before = {dep.name: dep.specifier for dep in list_dependencies(nb_dir)}

        preview = preview_requirements_text(nb_dir, "pandas>=2.0\nnumpy>=2.0\n")

        assert [dep.name for dep in preview.removals] == []
        assert sorted(dep.name for dep in preview.unchanged) == ["cloudpickle", "orjson", "pyarrow"]
        assert preview.imported_count == 2

        with patch(
            "strata.notebook.dependencies.subprocess.run",
            return_value=subprocess.CompletedProcess(
                args=["uv", "sync"], returncode=0, stdout="", stderr=""
            ),
        ):
            result = import_requirements_text(nb_dir, "pandas>=2.0\npyarrow>=19\n")

        assert result.success is True
        assert result.imported_count == 2
        after = {dep.name: dep.specifier for dep in list_dependencies(nb_dir)}
        assert set(after) == {"pandas", "pyarrow", "orjson", "cloudpickle"}
        assert str(after["pyarrow"]) == ">=19", "a named runtime package takes the imported pin"
        assert after["orjson"] == before["orjson"]
        assert after["cloudpickle"] == before["cloudpickle"]


# REST API tests


class TestPackageSpecifierValidation:
    """REST, environment jobs and the WS frame take one PEP 508 requirement, as the CLI does."""

    @pytest.mark.parametrize(
        "package",
        [
            "pandas>=2.0",
            "pandas<3",
            "pandas>=2,<3",
            "requests[socks]",
            'numpy; python_version < "3.13"',
            "six @ https://example.com/six-1.0-py2.py3-none-any.whl",
        ],
    )
    def test_a_requirement_is_accepted(self, package):
        from strata.notebook.routes import (
            AddDependencyRequest,
            EnvironmentJobRequest,
            validate_package_name,
        )

        assert validate_package_name(f"  {package} ") == package
        assert AddDependencyRequest(package=package).package == package
        assert EnvironmentJobRequest(action="add", package=package).package == package

    @pytest.mark.parametrize(
        "package",
        ["pandas numpy", "pandas>=2 numpy", "--index-url=https://evil.example", "-e .", ""],
    )
    def test_several_packages_or_an_option_is_refused(self, package):
        from pydantic import ValidationError

        from strata.notebook.routes import AddDependencyRequest, validate_package_name

        with pytest.raises(ValueError, match="Not a single package requirement"):
            validate_package_name(package)
        with pytest.raises(ValidationError):
            AddDependencyRequest(package=package)

    def test_an_add_job_takes_several_packages(self):
        from pydantic import ValidationError

        from strata.notebook.routes import EnvironmentJobRequest

        both = ["scipy", "matplotlib>=3"]
        assert EnvironmentJobRequest(action="add", packages=both).packages == both
        for refused in (
            {"action": "add", "packages": ["scipy matplotlib"]},
            {"action": "add", "packages": both, "package": "six"},
            {"action": "remove", "packages": both},
            {"action": "sync", "packages": both},
        ):
            with pytest.raises(ValidationError):
                EnvironmentJobRequest(**refused)

    def test_names_typed_together_are_said_to_be_several(self):
        from strata.notebook.routes import validate_package_name

        with pytest.raises(ValueError, match="is several; send them as `packages`"):
            validate_package_name("scipy matplotlib")


class TestDependencyRESTEndpoints:
    """REST endpoints for dependency management."""

    @pytest.fixture
    def setup(self):
        app = create_test_app()
        client = TestClient(app)
        with tempfile.TemporaryDirectory() as tmpdir:
            yield client, Path(tmpdir)

    def test_list_dependencies_empty(self, setup):
        """GET /dependencies on a fresh notebook returns the list, resolved deps and env state."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.get(f"/v1/notebooks/{sid}/dependencies")
            assert resp.status_code == 200
            data = resp.json()
            assert "dependencies" in data
            assert isinstance(data["dependencies"], list)
            assert "resolved_dependencies" in data
            assert "environment" in data
            assert "sync_state" in data["environment"]

    def test_add_dependency_rest(self, setup):
        """POST /dependencies adds a package."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "six"},
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["success"] is True
            assert data["package"] == "six"
            assert data["operation_log"]["command"] == "uv add six"
            assert "environment" in data
            assert "declared_package_count" in data["environment"]
            assert "stale_cell_count" in data

            resp2 = client.get(f"/v1/notebooks/{sid}/dependencies")
            deps = resp2.json()["dependencies"]
            names = [d["name"] for d in deps]
            assert "six" in names

    def test_packages_are_added_in_one_uv_add(self, setup):
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(
                f"/v1/notebooks/{sid}/dependencies", json={"packages": ["six", "iniconfig"]}
            )

            assert resp.status_code == 200
            assert resp.json()["operation_log"]["command"] == "uv add six iniconfig"

    @pytest.mark.parametrize(
        "body", [{}, {"packages": []}, {"package": "six", "packages": ["iniconfig"]}]
    )
    def test_a_body_names_its_packages_one_way(self, setup, body):
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(f"/v1/notebooks/{sid}/dependencies", json=body)

            assert resp.status_code == 422

    def test_add_dependency_rest_returns_updated_cells(self, setup):
        """Dependency changes return refreshed cell statuses after env invalidation."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)
        nb.add_cell("c1", "x = 1")
        nb.add_cell("c2", "y = x + 1", after="c1")
        nb.add_cell("c3", "print(y)", after="c2")

        with open_notebook_session(client, nb.path) as (sid, session):

            async def _prime_cells():
                executor = CellExecutor(session)
                result1 = await executor.execute_cell("c1", "x = 1")
                result2 = await executor.execute_cell("c2", "y = x + 1")
                assert result1.success
                assert result2.success

            asyncio.run(_prime_cells())
            session.compute_staleness()
            statuses_before = {cell.id: cell.status for cell in session.notebook_state.cells}
            assert statuses_before["c1"] == CellStatus.READY
            assert statuses_before["c2"] == CellStatus.READY

            resp = client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "six"},
            )

            assert resp.status_code == 200
            data = resp.json()
            assert "cells" in data
            statuses = {cell["id"]: cell["status"] for cell in data["cells"]}
            assert statuses["c1"] == "stale"
            # The new dependency changed the env for the whole graph, so c2's cached
            # result is invalid via its stale upstream c1: STALE, not idle.
            assert statuses["c2"] == "stale"

    def test_remove_dependency_rest(self, setup):
        """DELETE /dependencies/{package} removes a package."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "six"},
            )

            resp = client.delete(f"/v1/notebooks/{sid}/dependencies/six")
            assert resp.status_code == 200
            data = resp.json()
            assert data["success"] is True
            assert "environment" in data
            assert data["operation_log"]["command"] == "uv remove six"
            assert "stale_cell_ids" in data

            resp2 = client.get(f"/v1/notebooks/{sid}/dependencies")
            deps = resp2.json()["dependencies"]
            names = [d["name"] for d in deps]
            assert "six" not in names

    def test_export_requirements_rest(self, setup):
        """GET /environment/requirements.txt exports direct dependencies."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "six==1.17.0"},
            )

            resp = client.get(f"/v1/notebooks/{sid}/environment/requirements.txt")
            assert resp.status_code == 200
            assert "pyarrow>=18.0.0" in resp.text
            assert "six==1.17.0" in resp.text

    def test_import_requirements_rest(self, setup):
        """POST /environment/requirements.txt imports a full dependency set."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(
                f"/v1/notebooks/{sid}/environment/requirements.txt",
                json={"requirements": "pyarrow>=18.0.0\nsix==1.17.0\n"},
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["success"] is True
            assert data["imported_count"] == 2
            assert data["operation_log"]["command"] == "uv sync"
            assert "environment" in data
            assert "resolved_dependencies" in data
            names = [dep["name"] for dep in data["dependencies"]]
            assert "pyarrow" in names
            assert "six" in names

    def test_import_environment_yaml_rest(self, setup):
        """POST /environment/environment.yaml imports a supported subset with warnings."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(
                f"/v1/notebooks/{sid}/environment/environment.yaml",
                json={
                    "environment_yaml": """
name: demo
channels:
  - conda-forge
dependencies:
  - python=3.13
  - pyarrow=22.0.0
  - six=1.17.0
  - pip:
      - requests==2.32.3
"""
                },
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["success"] is True
            assert data["imported_count"] == 3
            assert data["operation_log"]["command"] == "uv sync"
            assert any("channels" in warning for warning in data["warnings"])
            assert "resolved_dependencies" in data
            names = [dep["name"] for dep in data["dependencies"]]
            assert "pyarrow" in names
            assert "six" in names
            assert "requests" in names

    def test_preview_requirements_rest(self, setup):
        """POST /environment/requirements.txt/preview returns import diff."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "requests==2.32.3"},
            )

            resp = client.post(
                f"/v1/notebooks/{sid}/environment/requirements.txt/preview",
                json={
                    "requirements": (
                        "pyarrow>=18.0.0\norjson>=3.10.0\ncloudpickle>=3.0.0\nsix==1.17.0\n"
                    )
                },
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["imported_count"] == 4
            assert [dep["name"] for dep in data["additions"]] == ["six"]
            assert [dep["name"] for dep in data["removals"]] == ["requests"]
            assert sorted(dep["name"] for dep in data["unchanged"]) == [
                "cloudpickle",
                "orjson",
                "pyarrow",
            ]
            assert "resolved_dependencies" in data

    def test_preview_environment_yaml_rest(self, setup):
        """POST /environment/environment.yaml/preview returns warnings and import diff."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "requests==2.32.3"},
            )

            resp = client.post(
                f"/v1/notebooks/{sid}/environment/environment.yaml/preview",
                json={
                    "environment_yaml": """
name: demo
channels:
  - conda-forge
dependencies:
  - python=3.13
  - pyarrow=22.0.0
  - six=1.17.0
"""
                },
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["imported_count"] == 2
            assert any("channels" in warning for warning in data["warnings"])
            assert [dep["name"] for dep in data["additions"]] == ["pyarrow", "six"]
            assert sorted(dep["name"] for dep in data["removals"]) == ["pyarrow", "requests"]
            assert sorted(dep["name"] for dep in data["unchanged"]) == ["cloudpickle", "orjson"]

    def test_add_bad_package_rest(self, setup):
        """POST /dependencies with invalid package returns 400."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            resp = client.post(
                f"/v1/notebooks/{sid}/dependencies",
                json={"package": "this-pkg-does-not-exist-xyz123"},
            )
            assert resp.status_code == 400
            detail = resp.json()["detail"]
            assert "message" in detail
            assert "operation_log" in detail
            assert detail["operation_log"]["command"] == "uv add this-pkg-does-not-exist-xyz123"

    def test_list_dependencies_404(self, setup):
        client, tmp = setup
        resp = client.get("/v1/notebooks/nonexistent/dependencies")
        assert resp.status_code == 404


# WebSocket tests


class TestDependencyWebSocket:
    """WebSocket messages for dependency management."""

    @pytest.fixture
    def setup(self):
        app = create_test_app()
        client = TestClient(app)
        with tempfile.TemporaryDirectory() as tmpdir:
            yield client, Path(tmpdir)

    def test_dependency_add_via_ws(self, setup):
        """dependency_add message → environment_job_finished broadcast."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.send("dependency_add", {"package": "six"})
                msg = ws.receive_until("environment_job_finished")

                job = msg["payload"]["environment_job"]
                assert (job["action"], job["package"], job["status"]) == ("add", "six", "completed")
                assert msg["payload"]["lockfile_changed"] is True

    def test_dependency_remove_via_ws(self, setup):
        """dependency_remove message → environment_job_finished broadcast."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.send("dependency_add", {"package": "six"})
                ws.receive_until("environment_job_finished")
                ws.clear()

                ws.send("dependency_remove", {"package": "six"})
                msg = ws.receive_until("environment_job_finished")

                job = msg["payload"]["environment_job"]
                assert (job["action"], job["package"], job["status"]) == (
                    "remove",
                    "six",
                    "completed",
                )

    def test_dependency_add_missing_package(self, setup):
        """dependency_add without package field → error."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.send("dependency_add", {})
                msg = ws.receive_until("error")
                assert "package" in msg["payload"]["error"].lower()

    def test_a_finished_dependency_job_includes_the_dep_list(self, setup):
        """environment_job_finished includes the updated dependency list."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.send("dependency_add", {"package": "six"})
                msg = ws.receive_until("environment_job_finished")

                deps = msg["payload"]["dependencies"]
                assert isinstance(deps, list)
                names = [d["name"] for d in deps]
                assert "six" in names
                assert "resolved_dependencies" in msg["payload"]
                assert "environment" in msg["payload"]
                assert "declared_package_count" in msg["payload"]["environment"]

    def test_dependency_add_via_ws_broadcasts_cell_status_updates(self, setup, monkeypatch):
        """Lockfile-changing dependency updates broadcast refreshed cell status."""
        client, tmp = setup
        nb = NotebookBuilder(tmp)
        nb.add_cell("c1", "x = 1")
        nb.add_cell("c2", "y = x + 1", after="c1")

        with open_notebook_session(client, nb.path) as (sid, session):

            async def fake_mutate_dependency(self, package, *, action):
                assert action == "add"
                result = DependencyChangeResult(
                    success=True,
                    package=package,
                    action=action,
                    lockfile_changed=True,
                    dependencies=[],
                )
                staleness_map = {
                    "c1": CellStaleness(status=CellStatus.IDLE),
                    "c2": CellStaleness(status=CellStatus.IDLE),
                }
                return DependencyMutationOutcome(
                    result=result,
                    staleness_map=staleness_map,
                )

            monkeypatch.setattr(type(session), "mutate_dependency", fake_mutate_dependency)

            with ws_connect(client, sid) as ws:
                ws.send("dependency_add", {"package": "six"})
                changed = ws.receive_until("environment_job_finished")
                assert changed["payload"]["lockfile_changed"] is True
                assert changed["payload"]["environment_job"]["package"] == "six"
                assert "cells" in changed["payload"]
                assert changed["payload"]["stale_cell_count"] == 2
                assert "environment" in changed["payload"]

                status1 = ws.receive_until("cell_status", cell_id="c1")
                status2 = ws.receive_until("cell_status", cell_id="c2")
                assert status1["payload"]["status"] == "idle"
                assert status2["payload"]["status"] == "idle"


# R package listing


class TestCommandOutputForThePanel:
    """What a long or coloured command's output keeps."""

    def test_a_long_outputs_end_is_kept_with_its_start(self, monkeypatch):
        monkeypatch.setattr(dependencies, "_MAX_OPERATION_LOG_CHARS", 30)
        monkeypatch.setattr(dependencies, "_HEAD_CHARS", 10)
        buffer = dependencies._BoundedOutputBuffer()
        for chunk in ("(1/16) start ", "x" * 40, " ld: cannot find -lxml2"):
            buffer.append(chunk)

        assert buffer.truncated
        assert buffer.text.startswith("(1/16) sta")
        assert buffer.text.endswith("cannot find -lxml2")
        cut = len("(1/16) start ") + 40 + len(" ld: cannot find -lxml2") - 30
        assert f"[{cut} characters cut]" in buffer.text

    def test_a_trimmed_outputs_end_is_kept(self, monkeypatch):
        monkeypatch.setattr(dependencies, "_MAX_OPERATION_LOG_CHARS", 30)
        monkeypatch.setattr(dependencies, "_HEAD_CHARS", 10)

        text, truncated = dependencies._trim_output_for_ui("y" * 100 + " the reason")

        assert truncated
        assert text.endswith("the reason")

    def test_terminal_escapes_are_stripped(self):
        buffer = dependencies._BoundedOutputBuffer()
        buffer.append(
            "\x1b[?25l\x1b[32m✔\x1b[0m rlang 1.3.0\x1b]8;;https://x\x07link\x1b]8;;\x07\n"
        )

        assert buffer.text == "✔ rlang 1.3.0link"

    def test_an_unterminated_sequence_takes_no_text_after_it(self):
        buffer = dependencies._BoundedOutputBuffer()
        buffer.append("a\x1b]0;title kept\nreal line 1\nreal line 2")

        assert "kept\nreal line 1\nreal line 2" in buffer.text

    def test_a_cut_inside_a_sequence_keeps_the_marker_and_the_end(self, monkeypatch):
        """A hyperlink across the head's end ran into the marker and the whole tail."""
        monkeypatch.setattr(dependencies, "_MAX_OPERATION_LOG_CHARS", 60)
        monkeypatch.setattr(dependencies, "_HEAD_CHARS", 10)
        buffer = dependencies._BoundedOutputBuffer()
        buffer.append("x" * 5 + "\x1b]8;;https://cran.r-project.org/x\x07arrow\x1b]8;;\x07")
        buffer.append("y" * 80 + "\nERROR: compilation failed for package 'arrow'")

        assert buffer.text.startswith("xxxxx\n… [")
        assert buffer.text.endswith("ERROR: compilation failed for package 'arrow'")
        assert "\x1b" not in buffer.text

    async def test_a_character_split_across_reads_is_read_whole(self):
        stream = asyncio.StreamReader()
        stream.feed_data(b"a" * 4095 + "✔".encode()[:1])
        stream.feed_data("✔".encode()[1:] + b" done")
        stream.feed_eof()
        buffer = dependencies._BoundedOutputBuffer()

        async def nothing() -> None:
            return None

        await dependencies._read_output(stream, buffer, nothing)

        assert buffer.text.endswith("a✔ done")

    @pytest.mark.r(packages=[])
    async def test_an_rscript_runs_without_colour(self, tmp_path):
        result = await dependencies.run_rscript_command_streaming(
            tmp_path,
            'cat(Sys.getenv("NO_COLOR"), "\\033[31mred\\033[0m")',
            timeout=60,
            display_name="probe",
        )

        assert result.success, result.operation_log
        assert result.operation_log.stdout == "1 red"

    @pytest.mark.r(packages=[])
    @pytest.mark.parametrize(
        ("sysname", "repos", "chosen"),
        [
            ("Linux", "https://cloud.r-project.org", "https://packagemanager.posit.co/cran/latest"),
            ("Linux", "@CRAN@", "https://packagemanager.posit.co/cran/latest"),
            ("Linux", "https://cran.example.org", "https://cran.example.org"),
            ("Darwin", "https://cloud.r-project.org", "https://cloud.r-project.org"),
        ],
    )
    def test_linux_installs_binaries_unless_a_mirror_was_chosen(self, sysname, repos, chosen):
        snippet = dependencies.PPM_ON_LINUX.replace('Sys.info()[["sysname"]]', repr(sysname))
        done = subprocess.run(
            [
                shutil.which("Rscript") or "Rscript",
                "-e",
                f'options(repos = c(CRAN = "{repos}"))\n{snippet}\n'
                'cat(getOption("repos")[["CRAN"]])',
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        assert done.stdout == chosen

    @pytest.mark.r(packages=[])
    def test_no_cran_repository_set_is_left_alone(self):
        snippet = dependencies.PPM_ON_LINUX.replace('Sys.info()[["sysname"]]', '"Linux"')
        done = subprocess.run(
            [shutil.which("Rscript") or "Rscript", "-e", f"options(repos = NULL)\n{snippet}"],
            capture_output=True,
            text=True,
        )

        assert done.returncode == 0, done.stderr

    @pytest.mark.r(packages=[])
    def test_only_the_cran_entry_changes(self):
        snippet = dependencies.PPM_ON_LINUX.replace('Sys.info()[["sysname"]]', '"Linux"')
        done = subprocess.run(
            [
                shutil.which("Rscript") or "Rscript",
                "-e",
                'options(repos = c(CRAN = "@CRAN@", BioCsoft = "https://bioc.example/soft"))\n'
                f"{snippet}\n"
                'cat(names(getOption("repos")), getOption("repos")[["BioCsoft"]])',
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        assert done.stdout == "CRAN BioCsoft https://bioc.example/soft"

    def test_renv_init_asks_for_binaries_before_it_installs(self):
        import inspect

        source = inspect.getsource(dependencies._renv_init_locked)
        assert source.index("PPM_ON_LINUX") < source.index('"renv::init(bare = TRUE)"')


class TestListRPackages:
    """``list_r_packages`` parses ``installed.packages()`` output for the UI.

    Its ``RPackageListing`` tells "the probe failed" apart from "the project library is
    empty", so the UI does not show "no packages installed" when the probe failed.
    """

    def test_rscript_missing_returns_status(self, monkeypatch, tmp_path):
        """No Rscript on PATH → ``status='rscript_missing'``, no spawn."""
        monkeypatch.setattr(shutil, "which", lambda name: None)
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **kw: pytest.fail("Rscript missing → must not invoke subprocess.run"),
        )
        result = list_r_packages(tmp_path)
        assert result == RPackageListing(packages=[], status="rscript_missing", error=None)

    def test_parses_installed_packages_output(self, monkeypatch, tmp_path):
        """Two-column tab output → ``RPackageInfo`` entries, sorted by name,
        with ``status='ok'``."""
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        sample_stdout = "tibble\t3.2.1\narrow\t14.0.0\njsonlite\t1.8.7\n"

        def fake_run(args, **kwargs):
            assert args[0] == "/fake/Rscript"
            # Scope to the project library via renv; a bare ``installed.packages()``
            # would enumerate every ``.libPaths()`` entry.
            assert "renv::paths$library" in args[2]
            assert "lib.loc = lib" in args[2]
            return SimpleNamespace(returncode=0, stdout=sample_stdout, stderr="")

        monkeypatch.setattr(subprocess, "run", fake_run)

        result = list_r_packages(tmp_path)

        assert result.status == "ok"
        assert result.error is None
        assert result.packages == [
            RPackageInfo(name="arrow", version="14.0.0"),
            RPackageInfo(name="jsonlite", version="1.8.7"),
            RPackageInfo(name="tibble", version="3.2.1"),
        ]

    def test_renv_not_active_sentinel(self, monkeypatch, tmp_path):
        """When the R snippet cannot load renv (pre-bootstrap notebook, broken activator) it emits
        ``RENV_NOT_ACTIVE`` and exits 0; that becomes ``status='renv_not_active'`` for a UI hint.
        """
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="RENV_NOT_ACTIVE\n", stderr=""),
        )

        result = list_r_packages(tmp_path)

        assert result == RPackageListing(packages=[], status="renv_not_active", error=None)

    def test_empty_library_status_ok(self, monkeypatch, tmp_path):
        """An empty project library is ``ok`` with no packages, the only case where the UI shows
        "no packages installed".
        """
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
        )

        result = list_r_packages(tmp_path)

        assert result == RPackageListing(packages=[], status="ok", error=None)

    def test_nonzero_exit_returns_failed_status(self, monkeypatch, tmp_path):
        """Rscript exiting non-zero (a corrupt R install) gives ``status='failed'`` with stderr,
        distinct from a healthy empty library.
        """
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **kw: SimpleNamespace(
                returncode=1, stdout="", stderr="cannot find R installation"
            ),
        )

        result = list_r_packages(tmp_path)

        assert result.status == "failed"
        assert result.packages == []
        assert result.error == "cannot find R installation"

    def test_timeout_returns_failed_status(self, monkeypatch, tmp_path):
        """Hanging Rscript → ``status='failed'`` with a timeout message."""
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")

        def fake_run(*a, **kw):
            raise subprocess.TimeoutExpired(cmd="Rscript", timeout=30)

        monkeypatch.setattr(subprocess, "run", fake_run)

        result = list_r_packages(tmp_path)

        assert result.status == "failed"
        assert result.packages == []
        assert result.error and "timed out" in result.error

    def test_skips_malformed_lines(self, monkeypatch, tmp_path):
        """Lines without name and version columns are dropped without losing the rest; the status
        stays ``ok``.
        """
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        sample_stdout = (
            "arrow\t14.0.0\n"
            "garbage-line-no-tab\n"
            "\t\n"  # empty fields
            "tibble\t3.2.1\n"
        )
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *a, **kw: SimpleNamespace(returncode=0, stdout=sample_stdout, stderr=""),
        )

        result = list_r_packages(tmp_path)

        assert result.status == "ok"
        assert result.packages == [
            RPackageInfo(name="arrow", version="14.0.0"),
            RPackageInfo(name="tibble", version="3.2.1"),
        ]

    def test_runs_with_notebook_cwd(self, monkeypatch, tmp_path):
        """Rscript runs with cwd=notebook_dir so ``.Rprofile`` activates
        renv and ``renv::paths$library(project = getwd())`` resolves
        to the project's library, not the system library."""
        monkeypatch.setattr(shutil, "which", lambda name: "/fake/Rscript")
        captured: dict[str, str | None] = {}

        def fake_run(args, **kwargs):
            captured["cwd"] = kwargs.get("cwd")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr(subprocess, "run", fake_run)
        list_r_packages(tmp_path)

        assert captured["cwd"] == str(tmp_path)


# R package install + bootstrap (renv::init / renv::install)


class TestIsValidRPackageName:
    """Reject anything outside CRAN's ``[A-Za-z][A-Za-z0-9.]*`` shape.

    The name is concatenated into an Rscript ``-e`` body, so the
    validator is the only line of defence against shell or R-code
    injection. ``ggplot2`` is fine; ``ggplot2; system('rm -rf /')``
    is not.
    """

    @pytest.mark.parametrize(
        "name",
        ["arrow", "ggplot2", "data.table", "R6", "rmarkdown"],
    )
    def test_accepts_valid_names(self, name):
        assert is_valid_r_package_name(name)

    @pytest.mark.parametrize(
        "name",
        [
            "",  # empty
            "2arrow",  # starts with digit
            "ggplot-2",  # dash (not allowed by CRAN)
            "arrow; rm",  # shell metacharacter
            'arrow"; system("ls"); "',  # quote injection
            "package/with/slashes",
            "package\nname",  # newline
        ],
    )
    def test_rejects_invalid_names(self, name):
        assert not is_valid_r_package_name(name)


def _make_fake_rscript_streaming(
    *,
    success: bool,
    stdout: str = "",
    stderr: str = "",
    error: str | None = None,
    side_effect=None,
    captured_snippets: list[str] | None = None,
):
    """Build a stand-in for ``run_rscript_command_streaming``.

    Records the snippet and fires ``on_update``, so the streaming to
    ``environment_job_progress`` wiring is covered without mocking subprocesses.
    """
    from strata.notebook.dependencies import _RscriptCommandResult

    async def fake(notebook_dir, snippet, *, timeout, display_name, on_update=None):
        del notebook_dir, timeout
        if captured_snippets is not None:
            captured_snippets.append(snippet)
        if on_update is not None:
            if stdout:
                await on_update("stdout", stdout, False)
            if stderr:
                await on_update("stderr", stderr, False)
        if side_effect is not None:
            side_effect()
        return _RscriptCommandResult(
            success=success,
            error=error or (f"{display_name} failed (exit 1)" if not success else None),
            operation_log=EnvironmentOperationLog(
                command=f"Rscript -e {snippet!r}",
                duration_ms=11,
                stdout=stdout,
                stderr=stderr,
                stdout_truncated=False,
                stderr_truncated=False,
            ),
        )

    return fake


class TestRenvInit:
    """``renv_init`` streams ``Rscript -e <bootstrap snippet>`` and
    surfaces lockfile-change + operation log to the env-panel."""

    @pytest.mark.asyncio
    async def test_rscript_missing(self, monkeypatch, tmp_path):
        """Without Rscript on PATH the real streaming helper fails fast with a clear error, before
        spawning anything.
        """
        monkeypatch.setattr(shutil, "which", lambda name: None)

        result = await renv_init(tmp_path)

        assert result.success is False
        assert result.action == "r_init"
        assert "Rscript not found" in (result.error or "")

    @pytest.mark.asyncio
    async def test_success_writes_lockfile_change_signal(self, monkeypatch, tmp_path):
        """A successful init creates ``renv.lock``, so it reports ``lockfile_changed=True``."""
        from strata.notebook import dependencies as deps_module

        captured: list[str] = []

        def write_lockfile():
            (tmp_path / "renv.lock").write_text('{"R": {"Version": "4.4.1"}}', encoding="utf-8")

        monkeypatch.setattr(
            deps_module,
            "run_rscript_command_streaming",
            _make_fake_rscript_streaming(
                success=True,
                stdout="renv 1.0.7 initialised\n",
                side_effect=write_lockfile,
                captured_snippets=captured,
            ),
        )

        result = await renv_init(tmp_path)

        assert result.success is True
        assert result.action == "r_init"
        assert result.lockfile_changed is True
        assert result.operation_log is not None
        snippet = captured[0]
        assert "renv::init(bare = TRUE)" in snippet
        assert 'renv::install(c("jsonlite", "arrow"))' in snippet
        assert "renv::snapshot" in snippet

    @pytest.mark.asyncio
    async def test_progress_callback_fires_during_streaming(self, monkeypatch, tmp_path):
        """``on_update`` fires while the subprocess runs, so ``environment_job_progress`` frames go
        out live during a multi-minute arrow compile.
        """
        from strata.notebook import dependencies as deps_module

        monkeypatch.setattr(
            deps_module,
            "run_rscript_command_streaming",
            _make_fake_rscript_streaming(
                success=True,
                stdout="installing arrow\n",
                stderr="compiling C++\n",
                side_effect=lambda: (tmp_path / "renv.lock").write_text("{}", encoding="utf-8"),
            ),
        )

        seen: list[tuple[str, str, bool]] = []

        async def on_update(stream, text, truncated):
            seen.append((stream, text, truncated))

        result = await renv_init(tmp_path, on_update=on_update)

        assert result.success is True
        # Both stdout and stderr chunks should have been forwarded.
        streams = {stream for stream, _, _ in seen}
        assert streams == {"stdout", "stderr"}

    @pytest.mark.asyncio
    async def test_failure_surfaces_stderr(self, monkeypatch, tmp_path):
        """When ``renv::init`` exits non-zero the error + stderr are
        captured for the env-panel render."""
        from strata.notebook import dependencies as deps_module

        monkeypatch.setattr(
            deps_module,
            "run_rscript_command_streaming",
            _make_fake_rscript_streaming(
                success=False,
                stderr="renv error: corrupted .Rprofile",
                error="renv::init failed (exit 1)",
            ),
        )

        result = await renv_init(tmp_path)

        assert result.success is False
        assert result.action == "r_init"
        assert "exit 1" in (result.error or "")
        assert result.operation_log is not None
        assert "corrupted .Rprofile" in result.operation_log.stderr


class TestRenvAdd:
    """``renv_add`` streams ``renv::install + renv::snapshot`` for one
    package."""

    @pytest.mark.asyncio
    async def test_rejects_invalid_package_name(self, monkeypatch, tmp_path):
        """Bad name short-circuits before any subprocess. The package
        name lands inside the snippet body, so the validator is
        load-bearing for safety, not just polish."""
        from strata.notebook import dependencies as deps_module

        async def must_not_run(*a, **kw):
            pytest.fail("must not spawn for invalid package name")

        monkeypatch.setattr(deps_module, "run_rscript_command_streaming", must_not_run)

        result = await renv_add(tmp_path, "ggplot2; rm -rf /")

        assert result.success is False
        assert result.action == "r_add"
        assert "Invalid R package name" in (result.error or "")

    @pytest.mark.asyncio
    async def test_success_calls_install_and_snapshot(self, monkeypatch, tmp_path):
        """The snippet calls both ``renv::install`` (library) and ``renv::snapshot`` (lockfile);
        dropping snapshot would let the two drift.
        """
        from strata.notebook import dependencies as deps_module

        (tmp_path / "renv.lock").write_text('{"Packages": {}}', encoding="utf-8")
        captured: list[str] = []

        def write_new_lockfile():
            (tmp_path / "renv.lock").write_text(
                '{"Packages": {"arrow": {"Version": "14.0.0"}}}', encoding="utf-8"
            )

        monkeypatch.setattr(
            deps_module,
            "run_rscript_command_streaming",
            _make_fake_rscript_streaming(
                success=True,
                stdout="installed arrow\n",
                side_effect=write_new_lockfile,
                captured_snippets=captured,
            ),
        )

        result = await renv_add(tmp_path, "arrow")

        assert result.success is True
        assert result.action == "r_add"
        assert result.package == "arrow"
        assert result.lockfile_changed is True
        snippet = captured[0]
        assert 'renv::install("arrow")' in snippet
        assert "renv::snapshot" in snippet
        assert 'type = "all"' in snippet
        assert "prompt = FALSE" in snippet

    @pytest.mark.asyncio
    async def test_failure_surfaces_error(self, monkeypatch, tmp_path):
        """CRAN package doesn't exist / network failure: error +
        stderr land in the operation_log, lockfile_changed is False."""
        from strata.notebook import dependencies as deps_module

        (tmp_path / "renv.lock").write_text('{"Packages": {}}', encoding="utf-8")
        monkeypatch.setattr(
            deps_module,
            "run_rscript_command_streaming",
            _make_fake_rscript_streaming(
                success=False,
                stderr="package 'nonexistent' is not available",
                error="renv::install failed (exit 1)",
            ),
        )

        result = await renv_add(tmp_path, "nonexistent")

        assert result.success is False
        assert result.action == "r_add"
        assert "exit 1" in (result.error or "")
        assert result.operation_log is not None
        assert "not available" in result.operation_log.stderr


def test_uv_not_found_message_is_actionable():
    from strata.notebook.dependencies import UV_NOT_FOUND_MESSAGE

    assert "uv not found" in UV_NOT_FOUND_MESSAGE
    assert "STRATA_UV" in UV_NOT_FOUND_MESSAGE


# uv runs on the notebook's environment, not the server's


@pytest.mark.skipif(sys.platform == "win32", reason="the recording uv is a shell script")
class TestUvCommandsIgnoreTheServersEnvironment:
    """uv commands for a notebook drop the server's UV_PROJECT_ENVIRONMENT, VIRTUAL_ENV
    and UV_PYTHON.

    A server started with them (``uv run`` sets VIRTUAL_ENV) would otherwise make uv sync
    and add to that environment instead of the notebook's ``.venv``, or on an
    interpreter other than the one the notebook's requires-python names.
    """

    @pytest.fixture
    def recorded(self, tmp_path, monkeypatch):
        """Point STRATA_UV at a ``uv`` that writes its environment to a file."""
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        record = tmp_path / "uv-env.txt"
        fake_uv = bin_dir / "uv"
        fake_uv.write_text(f"#!/bin/sh\nenv > {shlex.quote(str(record))}\n")
        fake_uv.chmod(0o755)
        monkeypatch.setenv("STRATA_UV", str(fake_uv))
        monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", "/server/env")
        monkeypatch.setenv("VIRTUAL_ENV", "/server/venv")
        monkeypatch.setenv("UV_PYTHON", "3.99")

        def read() -> dict[str, str]:
            lines = record.read_text().splitlines()
            return dict(line.split("=", 1) for line in lines if "=" in line)

        return read

    @staticmethod
    def _assert_notebook_environment(env: dict[str, str]) -> None:
        assert "UV_PROJECT_ENVIRONMENT" not in env
        assert "VIRTUAL_ENV" not in env
        assert "UV_PYTHON" not in env

    def test_a_uv_command(self, tmp_path, recorded):
        from strata.notebook.dependencies import _run_uv_command

        result = _run_uv_command(tmp_path, ["sync"], timeout=30, display_name="uv sync")
        assert result.success
        self._assert_notebook_environment(recorded())

    def test_an_environment_the_caller_chooses_is_kept(self, tmp_path, recorded):
        """The shared-environment backend points uv at its store on purpose."""
        from strata.notebook.dependencies import _run_uv_command

        _run_uv_command(
            tmp_path,
            ["sync"],
            timeout=30,
            display_name="uv sync",
            env={"UV_PROJECT_ENVIRONMENT": "/shared/key"},
        )
        env = recorded()
        assert env["UV_PROJECT_ENVIRONMENT"] == "/shared/key"
        assert "VIRTUAL_ENV" not in env

    async def test_a_streamed_uv_command(self, tmp_path, recorded):
        from strata.notebook.dependencies import run_uv_command_streaming

        result = await run_uv_command_streaming(
            tmp_path, ["add", "rich"], timeout=30, display_name="uv add"
        )
        assert result.success
        self._assert_notebook_environment(recorded())

    def test_the_sync_at_notebook_creation(self, tmp_path, recorded):
        from strata.notebook.writer import _uv_sync

        assert _uv_sync(tmp_path)
        self._assert_notebook_environment(recorded())

    def test_the_lock_a_jupyter_import_checks(self, tmp_path, recorded):
        from strata.notebook.jupyter_import import ImportResult, _check_resolvable

        _check_resolvable(tmp_path, ImportResult(notebook_dir=tmp_path))
        self._assert_notebook_environment(recorded())


# Service mode installs wheels only


@pytest.mark.skipif(sys.platform == "win32", reason="the recording uv is a shell script")
class TestServiceModeInstallsWheelsOnly:
    """In service mode, notebook ``uv`` commands install wheels only (``UV_NO_BUILD``).

    Building a source distribution runs its backend as the server's user, with the server's
    environment.
    """

    @pytest.fixture
    def recorded(self, tmp_path, monkeypatch):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        record = tmp_path / "uv-env.txt"
        fake_uv = bin_dir / "uv"
        fake_uv.write_text(f"#!/bin/sh\nenv > {shlex.quote(str(record))}\n")
        fake_uv.chmod(0o755)
        monkeypatch.setenv("STRATA_UV", str(fake_uv))
        monkeypatch.delenv("UV_NO_BUILD", raising=False)

        def read() -> dict[str, str]:
            lines = record.read_text().splitlines()
            return dict(line.split("=", 1) for line in lines if "=" in line)

        return read

    @staticmethod
    def _server_in(mode: str, monkeypatch) -> None:
        from strata.notebook import dependencies

        monkeypatch.setattr(
            dependencies, "server_config", lambda: SimpleNamespace(deployment_mode=mode)
        )

    def test_a_service_mode_sync_installs_wheels_only(self, tmp_path, recorded, monkeypatch):
        from strata.notebook.dependencies import _run_uv_command

        self._server_in("service", monkeypatch)
        _run_uv_command(tmp_path, ["sync"], timeout=30, display_name="uv sync")
        assert recorded()["UV_NO_BUILD"] == "1"

    def test_personal_mode_still_builds(self, tmp_path, recorded, monkeypatch):
        from strata.notebook.dependencies import _run_uv_command

        self._server_in("personal", monkeypatch)
        _run_uv_command(tmp_path, ["sync"], timeout=30, display_name="uv sync")
        assert "UV_NO_BUILD" not in recorded()

    def test_outside_a_server_still_builds(self, tmp_path, recorded, monkeypatch):
        """The CLI on a laptop has no server, and no reason to refuse a build."""
        from strata.notebook import dependencies

        monkeypatch.setattr(dependencies, "server_config", lambda: None)
        dependencies._run_uv_command(tmp_path, ["sync"], timeout=30, display_name="uv sync")
        assert "UV_NO_BUILD" not in recorded()
