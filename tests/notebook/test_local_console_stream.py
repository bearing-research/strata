"""What a cell run by this server prints shows while it runs, and is kept if it is killed.

A cell here waits after each print for a line in a file, which the test writes only once
that print has reached the notebook's sockets: a console that comes with the result never
lets it end.
"""

from __future__ import annotations

import asyncio
import io
import os
import sys
import threading
from pathlib import Path

import pytest

from strata.notebook import console_relay
from strata.notebook.executor import CellExecutor
from strata.notebook.local_runs import LocalRuns
from strata.notebook.parser import parse_notebook
from strata.notebook.run_channel import LineWriter, LiveConsole
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

no_event_pipe = pytest.mark.skipif(sys.platform == "win32", reason="no event pipe on Windows")

WAITS = """
import pathlib, sys, time
print("careful", file=sys.stderr)
for epoch in (1, 2):
    print("epoch", epoch)
    for _ in range(600):
        if pathlib.Path({go!r}).read_text().count("shown") >= epoch:
            break
        time.sleep(0.05)
    else:
        raise RuntimeError("nobody saw it")
"""


@pytest.fixture(autouse=True)
def _clean_relay():
    yield
    console_relay._runs.clear()
    console_relay._streamed.clear()


@pytest.fixture
def go(tmp_path: Path) -> Path:
    path = tmp_path / "go"
    path.write_text("")
    return path


@pytest.fixture
def sent(go: Path, monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    """The console frames sent; *go* gets a line for each epoch shown."""
    frames: list[dict] = []

    async def capture(notebook_id, message):
        frames.append({"notebook_id": notebook_id, **message["payload"]})
        go.write_text("shown\n" * _shown(frames, "stdout").count("\n"))

    monkeypatch.setattr("strata.notebook.ws._broadcast_message", capture)
    return frames


def _session(tmp_path: Path, **sources: str) -> NotebookSession:
    notebook_dir = create_notebook(tmp_path, "Live")
    previous = None
    for cell_id, source in sources.items():
        add_cell_to_notebook(notebook_dir, cell_id, previous)
        write_cell(notebook_dir, cell_id, source)
        previous = cell_id
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


def _shown(sent: list[dict], stream: str) -> str:
    return "".join(f["text"] for f in sent if f["stream"] == stream)


def _check_live(session: NotebookSession, sent: list[dict], stdout: str) -> None:
    assert _shown(sent, "stdout") == "epoch 1\nepoch 2\n"
    assert _shown(sent, "stderr") == "careful\n"
    assert {(f["notebook_id"], f["cell_id"]) for f in sent} == {(session.id, "train")}
    first = [f["chunk_seq"] for f in sent if f["stream"] == "stdout"]
    assert first == list(range(len(first)))
    assert stdout == "epoch 1\nepoch 2\n", "the result has the whole console"


@no_event_pipe
@pytest.mark.asyncio
async def test_a_cold_runs_console_shows_while_it_runs(tmp_path, go, sent):
    source = WAITS.format(go=str(go))
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert result.success, result.error
    assert result.execution_method == "cold"
    _check_live(session, sent, result.stdout)


@pytest.mark.warm_pool
@pytest.mark.asyncio
async def test_a_warm_runs_console_shows_while_it_runs(tmp_path, go, sent, warm_pool):
    source = WAITS.format(go=str(go))
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session, await warm_pool(session)).execute_cell("train", source)
    assert result.success, result.error
    assert result.execution_method == "warm"
    _check_live(session, sent, result.stdout)


def _specs(session: NotebookSession) -> list[dict]:
    return [
        {
            "cell_id": cell.id,
            "source": cell.source,
            "consumed_vars": [],
            "env": {},
            "source_hash": "",
            "env_hash": "",
        }
        for cell in session.notebook_state.cells
    ]


@no_event_pipe
@pytest.mark.asyncio
async def test_a_batched_cells_console_shows_while_it_runs(tmp_path, go, sent):
    session = _session(tmp_path, quiet="x = 1", train=WAITS.format(go=str(go)))
    batch = await CellExecutor(session).execute_batch(_specs(session))
    assert batch.completed, batch.cell_results
    _check_live(session, sent, batch.cell_results[1].stdout)


KILLED = WAITS + "import os, signal\nos.kill(os.getpid(), signal.SIGKILL)\n"
HANGS = WAITS + "time.sleep(600)\n"


@no_event_pipe
@pytest.mark.asyncio
async def test_a_killed_cell_keeps_what_it_printed(tmp_path, go, sent):
    source = KILLED.format(go=str(go))
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert not result.success
    assert result.stdout.startswith("epoch 1\n")
    assert result.stderr == "careful\n"


@no_event_pipe
@pytest.mark.asyncio
async def test_a_cell_that_times_out_keeps_what_it_printed(tmp_path, go, sent):
    source = HANGS.format(go=str(go))
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session).execute_cell("train", source, timeout_seconds=6)
    assert not result.success
    assert "timed out" in result.error
    assert result.stdout.startswith("epoch 1\n")
    assert result.stderr == "careful\n"


@no_event_pipe
@pytest.mark.asyncio
async def test_a_batched_cell_that_times_out_keeps_what_it_printed(tmp_path, go, sent):
    session = _session(tmp_path, train=HANGS.format(go=str(go)))
    batch = await CellExecutor(session).execute_batch(_specs(session), cell_timeout_seconds=6)
    (cell,) = batch.cell_results
    assert batch.end_reason == "cell_timeout"
    assert cell.stdout.startswith("epoch 1\n")
    assert cell.stderr == "careful\n"


@no_event_pipe
@pytest.mark.asyncio
async def test_an_instances_console_waits_for_its_cells(tmp_path, sent):
    """The cell's console says whose each part is, which a bare chunk would not."""
    source = """# @each n in items
import time
print("item", n)
time.sleep(0.6)
"""
    session = _session(tmp_path, items="items = [1, 2]", train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert result.success, result.error
    assert result.stdout.count("item") >= 2
    assert sent == []


def test_a_stopped_runs_count_is_not_the_next_ones():
    """The result sends what streaming did not show, counted from the run's own start."""

    async def two_runs() -> dict[str, int] | None:
        console_relay.register("b1", "nb", "c1")
        console_relay.feed("b1", "stdout", "epoch 1\n")
        await asyncio.sleep(0)
        console_relay.unregister("b1")
        console_relay.register("b2", "nb", "c1")
        console_relay.feed("b2", "stdout", "e\n")
        await asyncio.sleep(0)
        return console_relay.streamed("nb", "c1")

    assert asyncio.run(two_runs()) == {"stdout": 2}


async def test_a_browser_that_stopped_reading_holds_up_nothing(monkeypatch):
    """The run's checkpoints and result come after its console on the same pipe."""
    frames: list[str] = []

    async def asleep(notebook_id, message):
        frames.append(message["payload"]["text"])
        await asyncio.Event().wait()

    monkeypatch.setattr("strata.notebook.ws._broadcast_message", asleep)
    run = console_relay.register("b1", "nb", "c1")
    console_relay.feed("b1", "stdout", "epoch 1\n")
    await asyncio.sleep(0)
    console_relay.feed("b1", "stdout", "epoch 2\n")
    console_relay.unregister("b1")
    with pytest.raises(asyncio.CancelledError):
        await run.shower
    assert frames == ["epoch 1\n"], "none after the run's end"
    assert run.received() == {"stdout": "epoch 1\nepoch 2\n"}, "all of it is kept"


@no_event_pipe
@pytest.mark.asyncio
async def test_closing_the_client_closes_nothing_of_the_runs(tmp_path, go, sent):
    source = "strata.close()\n" + WAITS.format(go=str(go)) + "strata.checkpoint(x=1)\n"
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert result.success, result.error
    _check_live(session, sent, result.stdout)


@no_event_pipe
@pytest.mark.asyncio
async def test_a_run_that_ends_by_a_failure_here_keeps_what_it_printed(
    tmp_path, go, sent, monkeypatch
):
    def disk_full(self, run, payload, run_dir):
        raise OSError("disk full")

    monkeypatch.setattr(LocalRuns, "handle", disk_full)
    source = WAITS.format(go=str(go)) + "strata.checkpoint(x=1)\ntime.sleep(600)\n"
    session = _session(tmp_path, train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert result.error == "Execution failed: disk full"
    assert result.stdout == "epoch 1\nepoch 2\n"


def test_text_with_no_utf8_is_sent_as_it_can_be():
    got: list[tuple[str, str]] = []
    arrived = threading.Event()

    def send(stream: str, text: str) -> None:
        got.append((stream, text))
        arrived.set()

    console = LiveConsole(send)
    print("caf\udce9", file=console.stdout)
    assert arrived.wait(10)
    console.close()
    assert got == [("stdout", "caf?\n")]
    assert console.stdout.getvalue() == "caf\udce9\n"


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork")
@pytest.mark.filterwarnings("ignore:.*use of fork:DeprecationWarning")
def test_a_fork_while_the_console_writes_leaves_the_child_able_to():
    writing, finish = threading.Event(), threading.Event()

    class Slow(io.StringIO):
        def write(self, text: str) -> int:
            writing.set()
            finish.wait(10)
            return len(text)

    lines = LineWriter(Slow())
    console = threading.Thread(target=lines.write, args=("console\n",))
    console.start()
    assert writing.wait(10)
    threading.Timer(0.3, finish.set).start()
    pid = os.fork()
    if pid == 0:
        os._exit(0 if lines._lock.acquire(timeout=2) else 1)
    _, status = os.waitpid(pid, 0)
    console.join()
    assert os.waitstatus_to_exitcode(status) == 0
