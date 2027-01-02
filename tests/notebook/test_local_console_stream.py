"""What a cell run by this server prints shows while it runs, and is kept if it is killed.

A cell here waits after each print for a line in a file, which the test writes only once
that print has reached the notebook's sockets: a console that comes with the result never
lets it end.
"""

from __future__ import annotations

import asyncio
import io
import os
import shutil
import sys
import threading
from pathlib import Path

import pytest

from strata.notebook import console_relay
from strata.notebook.executor import CellExecutor
from strata.notebook.local_runs import LocalRuns
from strata.notebook.parser import parse_notebook
from strata.notebook.pool import WarmProcessPool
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


# As the loop's below: each instance ends on a line too late for the pipe to carry.
INSTANCE = """{annotation}
import pathlib, sys, time
print("careful", n, file=sys.stderr)
print("start", n)
for _ in range(600):
    if f"start {{n}}" in pathlib.Path({go!r}).read_text():
        break
    time.sleep(0.05)
else:
    raise RuntimeError("nobody saw it")
{tail}
print("end", n)
"""


@pytest.fixture
def seen(go: Path, monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    """The console frames sent; *go* holds the standard output shown so far."""
    frames: list[dict] = []

    async def capture(notebook_id, message):
        frames.append(message["payload"])
        go.write_text(_shown(frames, "stdout"))

    monkeypatch.setattr("strata.notebook.ws._broadcast_message", capture)
    return frames


@no_event_pipe
@pytest.mark.asyncio
async def test_each_items_console_shows_under_its_name_while_it_runs(tmp_path, go, seen):
    source = INSTANCE.format(annotation="# @each n in items", go=str(go), tail="")
    session = _session(tmp_path, items="items = [1, 2, 3]", train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert result.success, result.error
    assert result.stdout == "\n".join(f"[item={n}]\nstart {n}\nend {n}\n" for n in (1, 2, 3))
    assert result.stderr == "\n".join(f"[item={n}]\ncareful {n}\n" for n in (1, 2, 3))
    # What is not shown yet as the cell ends goes with its result: the rest of the same text.
    for stream, whole in (("stdout", result.stdout), ("stderr", result.stderr)):
        assert whole.startswith(_shown(seen, stream))
        chunks = [f["chunk_seq"] for f in seen if f["stream"] == stream]
        assert chunks == list(range(len(chunks))), "one console, never begun again"
        assert console_relay.streamed(session.id, "train")[stream] == len(_shown(seen, stream))
    assert "[item=3]\nstart 3\n" in _shown(seen, "stdout")


@no_event_pipe
@pytest.mark.asyncio
async def test_an_item_that_is_killed_keeps_what_it_printed(tmp_path, go, seen):
    kill = "import os, signal\nif n == 2:\n    os.kill(os.getpid(), signal.SIGKILL)"
    source = INSTANCE.format(annotation="# @each n in items", go=str(go), tail=kill)
    session = _session(tmp_path, items="items = [1, 2]", train=source)
    result = await CellExecutor(session).execute_cell("train", source)
    assert not result.success
    assert result.stdout == "[item=1]\nstart 1\nend 1\n\n[item=2]\nstart 2\n"


@pytest.mark.asyncio
async def test_a_workers_chunks_are_shown_as_their_instances_part(seen):
    """A signed worker numbers each instance's chunks from 0, and may send them out of turn."""
    async with console_relay.in_parts("nb", "train", ["[item=a]", "[item=b]"]) as console:
        for name, part in zip("ab", console.parts, strict=True):
            relaying = console_relay.relaying(f"build-{name}", "nb", "train")
            with part.printing():
                async with relaying as run:
                    await console_relay.deliver(f"build-{name}", "stdout", 1, f"{name}2\n")
                    await console_relay.deliver(f"build-{name}", "stdout", 0, f"{name}1\n")
                    assert run.received() == {"stdout": f"{name}1\n{name}2\n"}
                    await asyncio.wait_for(_until(lambda: f"{name}2" in _shown(seen, "stdout")), 5)
                    live = console_relay.live_console("nb", "train")
                    assert live == {"stdout": _shown(seen, "stdout")}, "with the headings"
            part.finish("stdout", f"{name}1\n{name}2\n{name}3\n")
            part.end()
        await asyncio.wait_for(_until(lambda: "b3" in _shown(seen, "stdout")), 5)
    assert _shown(seen, "stdout") == "[item=a]\na1\na2\na3\n\n[item=b]\nb1\nb2\nb3\n"
    # The next plain run of the cell is on its own again.
    assert console_relay.register("later", "nb", "train").part is None


@pytest.mark.asyncio
async def test_of_instances_that_run_at_once_the_first_to_print_is_shown_first(seen):
    """One at a time, so what was shown is the start of the result, whichever ends first."""

    async def one(part, name, before, after):
        with part.printing():
            async with console_relay.relaying(f"build-{name}", "nb", "train"):
                await console_relay.deliver(f"build-{name}", "stdout", 0, f"{name}1\n")
                before.set()
                await after.wait()
            part.finish("stdout", f"{name}1\n{name}2\n")
            part.end()

    async with console_relay.in_parts("nb", "train", ["[c]", "[a]", "[b]", "[d]"]) as console:
        # The fourth prints nothing, and the one before them all is the last to.
        last, *parts = console.parts[:3]
        parts.append(last)
        console.parts[3].end()
        begun = [asyncio.Event() for _ in parts]
        go = [asyncio.Event() for _ in parts]
        async with asyncio.TaskGroup() as tasks:
            for part, name, *events in zip(parts, "abc", begun, go, strict=True):
                tasks.create_task(one(part, name, *events))
            for event in begun:
                await event.wait()
            go[1].set()  # the second ends first
            await asyncio.wait_for(_until(lambda: "a1" in _shown(seen, "stdout")), 5)
            await asyncio.wait_for(_until(lambda: parts[1].ended), 5)
            assert console_relay.live_console("nb", "train") == {"stdout": "[a]\na1\n"}
            go[0].set()
            await asyncio.wait_for(_until(lambda: "c1" in _shown(seen, "stdout")), 5)
            go[2].set()
        await asyncio.wait_for(_until(lambda: "c2" in _shown(seen, "stdout")), 5)
    assert _shown(seen, "stdout") == "[a]\na1\na2\n\n[b]\nb1\nb2\n\n[c]\nc1\nc2\n"
    assert console.whole("stdout") == _shown(seen, "stdout")


@pytest.mark.asyncio
async def test_a_lost_instances_last_words_follow_a_long_console(seen):
    """Its result has only the end of what it printed, then what its process wrote."""
    epochs = "".join(f"epoch {n}\n" for n in range(20_000))
    async with console_relay.in_parts("nb", "train", ["[item=a]"]) as console:
        (part,) = console.parts
        with part.printing():
            async with console_relay.relaying("build", "nb", "train") as run:
                console_relay.feed("build", "stderr", epochs)
                kept = run.received()["stderr"]
        assert len(kept) < len(epochs)
        part.finish("stderr", kept + "Fatal\n")
        part.end()
        await asyncio.wait_for(_until(lambda: "Fatal" in _shown(seen, "stderr")), 5)
    assert _shown(seen, "stderr") == f"[item=a]\n{epochs}Fatal\n" == console.whole("stderr")


async def _until(done) -> None:
    while not done():
        await asyncio.sleep(0.01)


# Each iteration ends on a line too late for the pipe to carry.
LOOP = """# @loop max_iter=3 carry=n
import pathlib, sys, time
n = n + 1
print("careful", n, file=sys.stderr)
print("epoch", n)
for _ in range(600):
    if pathlib.Path({go!r}).read_text().count("shown") >= 2 * n - 1:
        break
    time.sleep(0.05)
else:
    raise RuntimeError("nobody saw it")
"""
LOOP_PRINTS = "".join(f"epoch {n}\nend {n}\n" for n in (1, 2, 3))


async def _run_loop(tmp_path: Path, go: Path, tail: str, pool=None, **kwargs):
    source = LOOP.format(go=str(go)) + tail
    session = _session(tmp_path, seed="n = 0", loop=source)
    executor = CellExecutor(session, pool and await pool(session))
    assert (await executor.execute_cell("seed", "n = 0")).success
    go.write_text("")
    return await executor.execute_cell("loop", source, **kwargs)


@no_event_pipe
@pytest.mark.asyncio
async def test_a_loops_console_shows_each_iteration_while_it_runs(tmp_path, go, sent):
    result = await _run_loop(tmp_path, go, 'print("end", n)\n')
    assert result.success, result.error
    assert result.stdout == LOOP_PRINTS
    # In order, the end of each iteration ahead of the next one's start; what is not
    # shown yet as the loop ends goes with its result.
    assert LOOP_PRINTS.startswith(_shown(sent, "stdout"))
    assert "epoch 3\n" in _shown(sent, "stdout")
    chunks = [f["chunk_seq"] for f in sent if f["stream"] == "stdout"]
    assert chunks == list(range(len(chunks))), "one console, never begun again"
    assert result.stderr == "careful 1\ncareful 2\ncareful 3\n"


@pytest.mark.warm_pool
@pytest.mark.asyncio
async def test_a_loops_console_shows_from_a_warm_worker(tmp_path, go, sent, warm_pool):
    result = await _run_loop(tmp_path, go, 'print("end", n)\n', warm_pool)
    assert result.success, result.error
    assert result.stdout == LOOP_PRINTS


@no_event_pipe
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ends", "timeout"),
    [("import os, signal\nos.kill(os.getpid(), signal.SIGKILL)\n", 60), ("time.sleep(600)\n", 15)],
    ids=["killed", "timed-out"],
)
async def test_a_loop_whose_iteration_is_lost_keeps_what_it_printed(
    tmp_path, go, sent, ends, timeout
):
    tail = 'print("end", n)\nif n == 2:\n' + "".join(f"    {line}\n" for line in ends.splitlines())
    result = await _run_loop(tmp_path, go, tail, timeout_seconds=timeout)
    assert not result.success
    assert result.stdout.startswith("epoch 1\nend 1\nepoch 2\n")
    assert result.stderr.startswith("careful 1\ncareful 2\n")


@pytest.mark.asyncio
async def test_a_loop_cell_still_has_no_checkpoints(tmp_path, sent):
    source = "# @loop max_iter=2 carry=n\nn = n + 1\nstrata.checkpoint(n=n)\n"
    session = _session(tmp_path, seed="n = 0", loop=source)
    executor = CellExecutor(session)
    assert (await executor.execute_cell("seed", "n = 0")).success
    result = await executor.execute_cell("loop", source)
    assert not result.success
    assert "checkpoint" in result.error, result.error


R_WAITS = """
message("careful")
for (epoch in 1:2) {{
  cat("epoch", epoch, "\\n", sep = " ")
  for (i in 1:600) {{
    if (length(readLines({go!r})) >= epoch) break
    Sys.sleep(0.05)
  }}
  if (i == 600) stop("nobody saw it")
}}
"""
R_PRINTS = "epoch 1 \nepoch 2 \n"


async def _run_r(r_notebook, go: Path, tail: str = "", **kwargs):
    source = R_WAITS.format(go=go.as_posix()) + tail
    _, session = r_notebook(cells=[("train", None, source, "r")])
    return await CellExecutor(session).execute_cell("train", source, **kwargs)


@pytest.mark.r
@pytest.mark.asyncio
async def test_an_r_cells_console_shows_while_it_runs(r_notebook, go, sent):
    result = await _run_r(r_notebook, go)
    assert result.success, result.error
    assert _shown(sent, "stdout") == R_PRINTS
    assert _shown(sent, "stderr") == "careful\n"
    # What is still to be sent is counted from what was shown.
    assert (result.stdout, result.stderr) == (R_PRINTS.rstrip("\n"), "careful")


@pytest.mark.r
@pytest.mark.warm_pool
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_warm_r_cells_console_shows_while_it_runs(r_notebook, go, sent):
    source = R_WAITS.format(go=go.as_posix())
    _, session = r_notebook(cells=[("train", None, source, "r")])
    worker = Path(console_relay.__file__).parent / "languages" / "r" / "pool_worker.R"
    session.r_warm_pool = WarmProcessPool(
        notebook_dir=session.path,
        pool_size=1,
        worker_command=[shutil.which("Rscript") or "", str(worker), str(session.path)],
        ready_timeout_seconds=60.0,
    )
    await session.r_warm_pool.start()
    try:
        result = await CellExecutor(session).execute_cell("train", source)
    finally:
        await session.r_warm_pool.drain()
    assert result.success, result.error
    assert result.execution_method == "warm"
    assert _shown(sent, "stdout") == R_PRINTS


@pytest.mark.r
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tail", "timeout"),
    [('quit(status = 3, save = "no")\n', 60), ("Sys.sleep(600)\n", 20)],
    ids=["quits", "timed-out"],
)
async def test_an_r_cell_that_is_lost_keeps_what_it_printed(r_notebook, go, sent, tail, timeout):
    result = await _run_r(r_notebook, go, tail, timeout_seconds=timeout)
    assert not result.success
    assert result.stdout == R_PRINTS
    assert result.stderr == "careful\n"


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
