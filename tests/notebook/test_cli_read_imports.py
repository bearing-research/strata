"""A read command does not import the server to ask whether it is the server (#1730).

Importing ``strata.server`` builds every route, most of what ``strata status`` took, and
agents call these commands between every edit.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

_PROBE = """
import contextlib, io, sys
from strata.cli import main
with contextlib.redirect_stdout(io.StringIO()):
    try:
        code = main(sys.argv[1:])
    except SystemExit as exit:
        code = exit.code
print(code, [m for m in ("strata.server", "fastapi") if m in sys.modules])
"""


@pytest.fixture(scope="module")
def notebook(tmp_path_factory) -> Path:
    path = create_notebook(tmp_path_factory.mktemp("nb"), "reads", initialize_environment=False)
    add_cell_to_notebook(path, "c1")
    write_cell(path, "c1", "x = 1")
    return path


@pytest.mark.parametrize("command", [["status"], ["validate"], ["cell", "list"], ["dag"]])
def test_a_read_command_imports_neither_the_server_nor_fastapi(notebook, command):
    probe = subprocess.run(
        [sys.executable, "-c", _PROBE, *command, str(notebook)],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )
    assert probe.stdout.strip().splitlines()[-1] == "0 []", probe.stderr
