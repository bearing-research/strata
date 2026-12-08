"""What a ``strata run`` process loads and how it ends (#1848).

Each test runs the CLI in a fresh process: pytest's own has loaded everything already,
and a quick exit would end it.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from tests.notebook.test_cli import _build_notebook, _mk_fake_venv

# Exit handlers run, interpreter teardown does not: a module global's ``__del__`` is
# called only when the interpreter finalizes its modules.
_WATCHED = """
import atexit, json, sys, threading, time
from pathlib import Path
import strata.cli
import strata.notebook.cli
from strata.cli import main

marks = Path({marks!r})

class Teardown:
    def __del__(self):
        (marks / "teardown").write_text("ran")

kept = Teardown()
atexit.register(lambda: (marks / "atexit").write_text("ran"))

# A thread still working once the command returns, so only the exit waits for it.
returned = threading.Event()

def finish_later():
    returned.wait()
    time.sleep(0.2)
    (marks / "thread").write_text("ran")

def noting_return(command):
    def run(args):
        try:
            return command(args)
        finally:
            returned.set()
    return run

for module, name in (
    (strata.cli, "_dispatch_run"),
    (strata.cli, "_dispatch_validate"),
    (strata.notebook.cli, "cell_run_main"),
):
    setattr(module, name, noting_return(getattr(module, name)))

threading.Thread(target=finish_later).start()
# Kept and never shut down, as pyiceberg's: its idle workers stop only when told at exit.
from concurrent.futures import ThreadPoolExecutor
pool = ThreadPoolExecutor(2)
pool.submit(int).result()
code = main({argv!r}, exiting=True)
print(json.dumps({{"returned": code}}), file=sys.stderr)
sys.exit(code)
"""


def _run(argv: list[str], marks: Path) -> subprocess.CompletedProcess[str]:
    marks.mkdir()
    return subprocess.run(
        [sys.executable, "-c", _WATCHED.format(marks=str(marks), argv=argv)],
        capture_output=True,
        text=True,
        timeout=120,
    )


def _marks(marks: Path) -> set[str]:
    return {path.name for path in marks.iterdir()}


@pytest.fixture
def notebook(tmp_path: Path) -> Path:
    nb = _build_notebook(tmp_path / "nb", cells=[("a", "x = 1\n", None)])
    _mk_fake_venv(nb)
    return nb


def test_a_run_ends_without_teardown_after_its_exit_handlers_and_threads(
    notebook: Path, tmp_path: Path
):
    done = _run(["run", str(notebook), "--no-sync", "--format", "json"], tmp_path / "marks")

    assert done.returncode == 0, done.stderr
    # Flushed before the exit: the whole report is there.
    assert [cell["id"] for cell in json.loads(done.stdout)["cells"]] == ["a"]
    assert _marks(tmp_path / "marks") == {"atexit", "thread"}


def test_a_failed_run_exits_with_its_code(tmp_path: Path):
    nb = _build_notebook(tmp_path / "nb", cells=[("a", "raise ValueError('no')\n", None)])
    _mk_fake_venv(nb)

    done = _run(["run", str(nb), "--no-sync", "--format", "json"], tmp_path / "marks")

    assert done.returncode == 1, done.stderr
    assert _marks(tmp_path / "marks") == {"atexit", "thread"}


def test_a_cell_run_ends_the_same_way(notebook: Path, tmp_path: Path):
    done = _run(["cell", "run", str(notebook), "a", "--no-sync"], tmp_path / "marks")

    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout)["cell_id"] == "a"
    assert _marks(tmp_path / "marks") == {"atexit", "thread"}


def test_other_commands_exit_normally(notebook: Path, tmp_path: Path):
    done = _run(["validate", str(notebook)], tmp_path / "marks")

    assert done.returncode == 0, done.stderr
    assert _marks(tmp_path / "marks") == {"atexit", "thread", "teardown"}


def test_the_cli_path_does_not_load_fastapi():
    """The worker's HTTP app is FastAPI; the CLI needs only two of its constants."""
    script = (
        "import sys\n"
        "import strata.cli\n"
        "import strata.notebook.cli, strata.notebook.run_all, strata.notebook.parser\n"
        "import strata.notebook.session, strata.notebook.executor\n"
        "print(sorted(m for m in ('fastapi', 'starlette', 'strata.notebook.remote_executor')"
        " if m in sys.modules))\n"
    )

    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )

    assert done.stdout.strip() == "[]", done.stderr


def test_output_lost_to_a_closed_pipe_exits_120():
    """As the interpreter's own exit does when its last flush fails."""
    script = (
        "import os, sys\n"
        "from strata.cli import _exit_now\n"
        "read, write = os.pipe()\n"
        "os.close(read)\n"
        "sys.stdout = os.fdopen(write, 'w')\n"
        "print('report')\n"
        "_exit_now(0)\n"
    )

    done = subprocess.run([sys.executable, "-c", script], capture_output=True, timeout=120)

    assert done.returncode == 120, done.stderr


def test_a_session_outside_a_server_does_not_load_the_websocket_module(notebook: Path):
    """Asking whether a run is active loaded ``ws`` and with it FastAPI (#1848)."""
    script = (
        "import sys\n"
        "from pathlib import Path\n"
        "from strata.notebook.parser import parse_notebook\n"
        "from strata.notebook.session import NotebookSession\n"
        f"nb = Path({str(notebook)!r})\n"
        "session = NotebookSession(parse_notebook(nb), nb)\n"
        "assert session._has_active_execution() is False\n"
        "print(sorted(m for m in ('fastapi', 'strata.notebook.ws') if m in sys.modules))\n"
    )

    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=120
    )

    assert done.stdout.strip() == "[]", done.stderr
