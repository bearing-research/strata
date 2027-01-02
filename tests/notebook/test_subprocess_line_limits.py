"""Subprocess line-limit handling.

asyncio's StreamReader raises ValueError past 64 KiB, but harness frames and warm-pool result lines
embed stdout captures and base64 displays. Readers need a far larger limit, and must fail the run
cleanly when even that is exceeded. Also: a warm-pool cell timeout raises TimeoutError instead of a
cold re-execution, and a warm run whose hand-over raises still releases its worker.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
from types import SimpleNamespace

import pytest

from strata.notebook.pool import PooledCellExecutor
from strata.notebook.process_tree import SUBPROCESS_LINE_LIMIT
from strata.notebook.run_channel import EVENT_KEY


@pytest.mark.asyncio
async def test_stream_reader_limit_accepts_large_frames():
    """A 1 MiB frame line (a cached PNG display) must survive readline."""
    reader = asyncio.StreamReader(limit=SUBPROCESS_LINE_LIMIT)
    payload = b"x" * (1024 * 1024) + b"\n"
    reader.feed_data(payload)
    reader.feed_eof()
    line = await reader.readline()
    assert len(line) == len(payload)


class _FakeStdin:
    def write(self, data):
        return None

    async def drain(self):
        return None


class _FakeProcess:
    def __init__(self, stdout, returncode=0):
        self.stdin = _FakeStdin()
        self.stdout = stdout
        self.pid = 12345
        self.returncode = returncode

    async def wait(self):
        return self.returncode


class _FakePool:
    worker_command: list[str] | None = None

    def __init__(self, stdout, returncode=0):
        self._stdout = stdout
        self._returncode = returncode
        self.releases = 0

    async def acquire(self):
        return SimpleNamespace(process=_FakeProcess(self._stdout, self._returncode))

    async def release_and_replace(self, warm_proc):
        self.releases += 1


@pytest.mark.asyncio
async def test_pool_timeout_raises_instead_of_cold_fallback(tmp_path):
    """Returning None would rerun the whole cell cold: the timeout paid twice and side effects
    repeated.
    """

    class _NeverStdout:
        async def readline(self):
            await asyncio.sleep(3600)

    pool = _FakePool(_NeverStdout())
    with pytest.raises(TimeoutError):
        await PooledCellExecutor.execute_with_pool(
            pool, tmp_path / "manifest.json", tmp_path, timeout_seconds=0.05
        )
    assert pool.releases == 1  # the hung worker was still recycled


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["raised", "cancelled"])
async def test_a_hand_over_that_raises_still_releases_the_worker(tmp_path, monkeypatch, ending):
    """Its sweep can fail (a /proc it cannot read), or the run be cancelled (Ctrl-C) while
    it runs: the run's error, and the pool keeps its slot."""
    import threading

    entered, release = threading.Event(), threading.Event()

    def handing_over(path, user):
        if ending == "raised":
            raise IndexError("a stat that does not parse")
        entered.set()
        release.wait(30)

    monkeypatch.setattr("strata.notebook.pool.hand_over", handing_over)
    pool = _FakePool(None)
    run = asyncio.create_task(
        PooledCellExecutor.execute_with_pool(
            pool, tmp_path / "manifest.json", tmp_path, timeout_seconds=1
        )
    )

    if ending == "raised":
        with pytest.raises(IndexError):
            await run
    else:
        await asyncio.to_thread(entered.wait, 30)
        run.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await run
    assert pool.releases == 1


@pytest.mark.asyncio
async def test_batch_service_loop_survives_oversized_frame(tmp_path):
    """A frame past even the raised limit ends the batch as subprocess_died instead of aborting
    run-all and leaking the harness subprocess.
    """
    from strata.notebook.cell_paths import batch

    class _OverflowReader:
        async def readline(self):
            raise ValueError("Separator is found, but chunk is longer than limit")

    end_reason, failed_cell_id = await batch.batch_service_loop(
        # Only the host's DAG is read before the overflow abort.
        SimpleNamespace(dag=None),
        SimpleNamespace(),
        _OverflowReader(),
        lambda payload: None,
        {},
        tmp_path,
        executed_sources={},
        provenance={},
        use_cache=True,
        inputs=batch.BatchInputs(directory=tmp_path, other_user=False, link=False),
    )
    assert end_reason == "subprocess_died"
    assert failed_cell_id is None


def _lines(data: bytes) -> asyncio.StreamReader:
    reader = asyncio.StreamReader(limit=SUBPROCESS_LINE_LIMIT)
    reader.feed_data(data)
    reader.feed_eof()
    return reader


async def _pooled(tmp_path, data: bytes, returncode: int = 0, on_event=None):
    return await PooledCellExecutor.execute_with_pool(
        _FakePool(_lines(data), returncode),
        tmp_path / "manifest.json",
        tmp_path,
        timeout_seconds=30,
        on_event=on_event,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "torn",
    [b'{"success": true, "varia', b'{"' + EVENT_KEY.encode() + b'": "checkpoint", "par'],
    ids=["result", "event"],
)
async def test_a_torn_line_is_skipped_for_the_next(tmp_path, torn):
    """An interrupt mid-write leaves a line that is not JSON; the worker starts the next
    on a line of its own. None ("pool unavailable") would run the cell again cold."""
    events = []

    async def on_event(event):
        events.append(event)

    event = b'{"' + EVENT_KEY.encode() + b'": "head", "name": "best", "sequence": 1}'
    result = await _pooled(
        tmp_path,
        torn + b"\n" + event + b'\n{"success": false, "error": "interrupted"}\n',
        on_event=on_event,
    )

    assert result == {"success": False, "error": "interrupted"}
    # The event after the torn one still counts.
    assert events == [json.loads(event)]


@pytest.mark.asyncio
async def test_an_event_that_fails_is_the_run_s_error_not_a_pool_miss(tmp_path):
    """The worker has the cell by then: None would run it again cold."""

    async def on_event(event):
        raise OSError("the store is gone")

    event = b'{"' + EVENT_KEY.encode() + b'": "head", "name": "best", "sequence": 1}'
    pool = _FakePool(_lines(event + b'\n{"success": true}\n'))

    with pytest.raises(OSError, match="the store is gone"):
        await PooledCellExecutor.execute_with_pool(
            pool, tmp_path / "manifest.json", tmp_path, on_event=on_event
        )
    assert pool.releases == 1  # the worker, still running the cell, was recycled


@pytest.mark.asyncio
async def test_a_worker_that_never_got_the_manifest_is_a_pool_miss(tmp_path):
    class _ClosedStdin(_FakeStdin):
        async def drain(self):
            # Where asyncio says it: write() only buffers.
            raise ConnectionResetError("the worker exited")

    pool = _FakePool(_lines(b""))
    process = _FakeProcess(_lines(b""))
    process.stdin = _ClosedStdin()

    async def acquire():
        return SimpleNamespace(process=process)

    pool.acquire = acquire

    assert (
        await PooledCellExecutor.execute_with_pool(pool, tmp_path / "manifest.json", tmp_path)
        is None
    )
    assert pool.releases == 1


@pytest.mark.asyncio
async def test_a_worker_that_died_waiting_is_a_pool_miss(tmp_path):
    """The kernel can kill an idle one: it had no cell, which runs cold."""
    worker = await asyncio.create_subprocess_exec(
        sys.executable, "-c", "import time; time.sleep(60)", stdin=-1, stdout=-1
    )
    worker.kill()
    await worker.wait()
    pool = _FakePool(None)

    async def acquire():
        return SimpleNamespace(process=worker)

    pool.acquire = acquire

    assert (
        await PooledCellExecutor.execute_with_pool(pool, tmp_path / "manifest.json", tmp_path)
        is None
    )


@pytest.mark.asyncio
async def test_a_line_past_the_limit_is_a_failed_cell_not_a_pool_miss(tmp_path):
    class _Overrun:
        async def readline(self):
            raise ValueError("Separator is found, but chunk is longer than limit")

    pool = _FakePool(_Overrun())

    result = await PooledCellExecutor.execute_with_pool(pool, tmp_path / "manifest.json", tmp_path)

    assert result is not None and result["success"] is False
    assert "256 MiB" in result["error"]
    assert pool.releases == 1


@pytest.mark.asyncio
async def test_a_cold_run_whose_event_fails_is_stopped():
    """As a warm worker is: a run that failed does not go on."""
    from strata.notebook.local_runs import relay_events
    from strata.notebook.process_tree import subprocess_kwargs_for_new_group

    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", "import time; time.sleep(60)", **subprocess_kwargs_for_new_group()
    )
    read_fd, write_fd = os.pipe()
    event = {EVENT_KEY: "head", "name": "best", "sequence": 1}
    with os.fdopen(write_fd, "wb") as pipe:
        pipe.write(json.dumps(event).encode() + b"\n")

    async def on_event(payload):
        raise OSError("the store is gone")

    with pytest.raises(OSError, match="the store is gone"):
        await relay_events(read_fd, on_event, proc)

    assert proc.returncode is not None


@pytest.mark.asyncio
async def test_a_line_a_child_wrote_is_dropped_never_the_result(tmp_path):
    """R's worker shares its fd 1 with the cell's children: their lines are dropped, as
    the cold path drops them, and none passes for the result."""
    data = (
        b'42\nnull\n{"items": [1]}\n{"success": tr\n'
        b'\n{"success": true, "variables": {}, "stdout": "own\\n"}\n'
    )

    result = await _pooled(tmp_path, data)

    assert result == {"success": True, "variables": {}, "stdout": "own\n"}


@pytest.mark.skipif(sys.platform == "win32", reason="no SIGKILL there")
@pytest.mark.asyncio
async def test_a_killed_r_worker_says_so_through_its_wrapper(tmp_path):
    """The wrapper exits like a shell, 128 and the signal; a Python worker's 137 is its own."""
    pool = _FakePool(_lines(b""), 128 + signal.SIGKILL)
    pool.worker_command = ["Rscript", "pool_worker.R"]

    result = await PooledCellExecutor.execute_with_pool(pool, tmp_path / "manifest.json", tmp_path)

    assert "killed (SIGKILL), probably for running out of memory" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("returncode", "error"),
    # A kill as itself and under the lifeline wrapper; SIGKILL is 9, which Windows' signal
    # module does not name.
    [
        (-signal.SIGINT, "KeyboardInterrupt"),
        (128 + signal.SIGINT, "KeyboardInterrupt"),
        (0, "exited (code 0) before the cell finished"),
        (1, "exited (code 1) before the cell finished"),
        pytest.param(
            -9,
            "killed (SIGKILL), probably for running out of memory",
            marks=pytest.mark.skipif(sys.platform == "win32", reason="no SIGKILL there"),
        ),
        (137, "exited (code 137) before the cell finished"),
    ],
)
async def test_a_worker_that_died_with_the_cell_is_a_failed_cell_not_a_pool_miss(
    tmp_path, returncode, error
):
    """A pool miss runs the cell cold: a training run out of memory trained again."""
    result = await _pooled(tmp_path, b'{"success": true, "va', returncode)

    assert result is not None
    assert result["success"] is False
    assert error in result["error"]


def test_an_uncaught_interrupt_ends_python_with_the_status_the_pool_reads():
    from strata.notebook import pool

    done = subprocess.run([sys.executable, "-c", "raise KeyboardInterrupt"], capture_output=True)

    assert done.returncode in pool._INTERRUPT_EXITS


@pytest.mark.asyncio
async def test_the_blank_line_before_a_result_is_not_logged(tmp_path, caplog):
    with caplog.at_level("WARNING", logger="strata.notebook.pool"):
        result = await _pooled(tmp_path, b'\n{"success": true}\n')

    assert result == {"success": True}
    assert [r for r in caplog.records if r.name == "strata.notebook.pool"] == []


@pytest.mark.asyncio
async def test_the_cold_relay_reads_past_a_torn_event_line(caplog):
    from strata.notebook.local_runs import relay_events

    read_fd, write_fd = os.pipe()
    event = {EVENT_KEY: "head", "name": "best", "sequence": 1}
    with os.fdopen(write_fd, "wb") as pipe:
        pipe.write(b'{"' + EVENT_KEY.encode() + b'": "checkp\n\n' + json.dumps(event).encode())
    events = []

    async def on_event(payload):
        events.append(payload)

    with caplog.at_level("WARNING", logger="strata.notebook.local_runs"):
        assert await relay_events(read_fd, on_event, None) is None

    assert events == [event]
    # The torn line is said; the blank one before every event is not.
    said = [r for r in caplog.records if r.name == "strata.notebook.local_runs"]
    assert len(said) == 1


def test_an_event_starts_its_own_line_after_a_torn_one(tmp_path):
    from strata.notebook.run_channel import RunChannel

    written = ['{"event": "checkp']
    channel = RunChannel(
        written.append, tmp_path, serialize=lambda *a: {}, deserialize=lambda *a: None
    )
    channel.head("best", 1)

    assert json.loads("".join(written).splitlines()[-1])["name"] == "best"
