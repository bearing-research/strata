"""An environment change has the time a large package takes on a slow line with an empty cache."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from strata.notebook import writer
from strata.notebook.dependencies import EnvironmentOperationLog, _UvCommandResult
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import _uv_sync

HALF_AN_HOUR = 1800


@pytest.fixture
def session(tmp_path):
    notebook_dir = writer.create_notebook(tmp_path, "Big", initialize_environment=False)
    return NotebookSession(parse_notebook(notebook_dir), notebook_dir)


@pytest.mark.parametrize(
    "asked",
    [
        {"action": "add", "package": "torch"},
        {"action": "remove", "package": "torch"},
        {"action": "sync"},
        {"action": "import", "requirements_text": "torch\n"},
        {"action": "import", "environment_yaml_text": "dependencies:\n  - pytorch\n"},
        {"action": "change_python", "python_version": "3.13"},
    ],
    ids=["add", "remove", "sync", "requirements", "conda", "python"],
)
async def test_an_environment_job_has_half_an_hour(session, monkeypatch, asked):
    allowed: list[int] = []

    async def uv(notebook_dir: Path, args: list[str], *, timeout: int, **_kwargs):
        allowed.append(timeout)
        return _UvCommandResult(
            success=False, error="stopped here", operation_log=EnvironmentOperationLog(command="uv")
        )

    monkeypatch.setattr("strata.notebook.dependencies.run_uv_command_streaming", uv)

    job = await session.environment_jobs.submit(**asked)
    await session.environment_jobs.wait()

    assert (job.status, job.error) == ("failed", "stopped here")
    assert allowed
    assert set(allowed) == {HALF_AN_HOUR}


def test_the_first_sync_has_half_an_hour(session, monkeypatch):
    allowed: list[int] = []

    def run(command: list[str], *, timeout: int, **_kwargs):
        allowed.append(timeout)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(writer.subprocess, "run", run)

    assert _uv_sync(session.path)
    assert allowed == [HALF_AN_HOUR]
