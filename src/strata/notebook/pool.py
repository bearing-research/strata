"""Warm process pool: pre-spawned Python processes with common imports loaded.

Cuts per-execution startup from ~1.5s to ~50ms.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from strata.notebook.harness_env import configured_allowlist, harness_env, in_environment
from strata.notebook.harness_user import (
    LocalExecutionRefused,
    hand_over,
    identity_env,
    resolve_harness_user,
    spawn_kwargs,
)
from strata.notebook.lifeline import child_returncode, lifeline_command, lifeline_handoff
from strata.notebook.local_runs import RunFenced
from strata.notebook.process_tree import (
    HARNESS_DIED,
    SUBPROCESS_LINE_LIMIT,
    ended_early_message,
    is_a_deadline,
    kill_subprocess_tree_nowait,
    subprocess_kwargs_for_new_group,
    terminate_subprocess_tree,
)
from strata.notebook.run_channel import is_event_line
from strata.notebook.run_scope import in_thread

if TYPE_CHECKING:
    import asyncio.subprocess

logger = logging.getLogger(__name__)


@dataclass
class WarmProcess:
    """A pre-spawned Python process ready for work."""

    process: asyncio.subprocess.Process
    created_at: float
    ready: bool = False
    # A scratchpad worker's base image: the environment identity it was built on.
    stamp: str | None = None


class WarmProcessPool:
    """Pool of pre-spawned processes for fast cell execution.

    Each worker is single-shot: it runs one manifest and is killed by
    ``release_and_replace``, which spawns a replacement in the background. The win
    is imports loaded ahead of time, not interpreter reuse; single-shot keeps cells
    isolated (no ``sys.path``, ``os.environ`` or module state leaks between them).
    """

    def __init__(
        self,
        notebook_dir: Path,
        pool_size: int = 2,
        python_executable: str | Path = "python",
        worker_command: list[str] | None = None,
        ready_timeout_seconds: float = 60.0,
        base_image: Callable[[], tuple[str, list[str]] | None] | None = None,
        base_image_holds: Callable[[str | None], bool] | None = None,
    ):
        """Initialize the warm process pool.

        Args:
            python_executable: Ignored when ``worker_command`` is given.
            worker_command: Full worker argv; defaults to the Python pool worker. The
                R pool passes ``[Rscript, pool_worker.R, notebook_dir]``.
            ready_timeout_seconds: Wait for the worker's "ready" line. Long, because nothing
                waits on it and a first start is slow: Python compiles a fresh environment's
                modules, R activates renv.
            base_image: A scratchpad's: what a worker spawned now imports
                before its cell, and the stamp it is built on (``None``: nothing, unstamped).
            base_image_holds: Whether a worker on a stamp may still run a cell; one that
                may not is killed when claimed, and replaced.
        """
        self.notebook_dir = Path(notebook_dir)
        self.pool_size = pool_size
        self.python_executable = str(python_executable)
        self.worker_command = list(worker_command) if worker_command else None
        self.ready_timeout_seconds = ready_timeout_seconds
        self.base_image = base_image
        self.base_image_holds = base_image_holds
        self._available: asyncio.Queue[WarmProcess] = asyncio.Queue()
        self._warming: int = 0  # Processes currently starting up
        self._started: bool = False
        self._lock = asyncio.Lock()
        # So drain() can cancel them
        self._background_tasks: set[asyncio.Task] = set()

    async def start(self) -> None:
        """Spawn the initial ``pool_size`` warm processes in parallel."""
        async with self._lock:
            if self._started:
                return
            self._started = True

        tasks = [self._spawn_warm_process() for _ in range(self.pool_size)]
        await asyncio.gather(*tasks, return_exceptions=True)

    def track_background_task(self, task: asyncio.Task) -> None:
        """Track a task so shutdown paths can cancel it."""
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _spawn_warm_process(self) -> None:
        """Spawn a process that imports common deps and waits for one manifest on stdin."""
        try:
            harness_user = resolve_harness_user()
        except LocalExecutionRefused as exc:
            # The cold path tells the user why.
            logger.debug("Not spawning a warm worker: %s", exc)
            return
        self._warming += 1
        try:
            stamp: str | None = None
            if self.worker_command is not None:
                command = lifeline_command(self.worker_command)
            else:
                worker_script = Path(__file__).parent / "pool_worker.py"
                command = [
                    self.python_executable,
                    "-P",  # as run_harness: no shadowing by this package's modules
                    str(worker_script),
                    str(self.notebook_dir),
                ]
                if self.base_image is not None:
                    found = await asyncio.to_thread(self.base_image)
                    stamp, warm = found if found is not None else (None, [])
                    # The base image a cold run of the scratchpad imports too.
                    command += ["--warm", json.dumps(warm)]

            # Process-group leader so cancel/drain kills the whole tree
            # (DataLoader children, fork servers, ...).
            # limit= lifts the 64 KiB line cap: the one result line embeds the
            # cell's full stdout, and readline() raises on a longer line.
            # The env allowlist applies here too: this is the default path, so
            # skipping it would expose server secrets to most cells.
            allowlist = configured_allowlist()
            lifeline_fds, lifeline_vars = lifeline_handoff()
            env = identity_env(
                harness_env(allowlist, lifeline_vars), harness_user, self.notebook_dir
            )
            if self.worker_command is None:
                env = in_environment(env, self.python_executable)
            spawn = asyncio.create_task(
                asyncio.create_subprocess_exec(
                    *command,
                    stdout=asyncio.subprocess.PIPE,
                    stdin=asyncio.subprocess.PIPE,
                    # Nothing reads it: as a pipe, asyncio would buffer what a cell's
                    # children write there in the server's memory, for nothing.
                    stderr=asyncio.subprocess.DEVNULL,
                    cwd=str(self.notebook_dir),
                    limit=SUBPROCESS_LINE_LIMIT,
                    env=env,
                    pass_fds=lifeline_fds,
                    **spawn_kwargs(harness_user),
                    **subprocess_kwargs_for_new_group(),
                )
            )
            try:
                process = await asyncio.shield(spawn)
            except asyncio.CancelledError:
                # Cancelled mid-spawn, asyncio would kill only the direct child (a
                # lifeline_command wrapper) and orphan the worker under it.
                await asyncio.wait([spawn])
                if not spawn.cancelled() and spawn.exception() is None:
                    await terminate_subprocess_tree(spawn.result())
                raise

            try:
                assert process.stdout is not None
                ready_line = await asyncio.wait_for(
                    process.stdout.readline(), timeout=self.ready_timeout_seconds
                )
                if ready_line and b"ready" in ready_line.lower():
                    warm_proc = WarmProcess(
                        process=process,
                        created_at=time.time(),
                        ready=True,
                        stamp=stamp,
                    )
                    await self._available.put(warm_proc)
                    logger.debug(f"Warm process spawned and ready (pid={process.pid})")
                else:
                    logger.warning("Warm process did not send ready signal, killing")
                    await terminate_subprocess_tree(process)
            except TimeoutError:
                logger.warning("Warm process startup timed out, killing process")
                await terminate_subprocess_tree(process)
            except asyncio.CancelledError:
                # drain() cancels a spawn waiting for "ready"; the worker it started is ours.
                await terminate_subprocess_tree(process)
                raise

        except Exception as e:
            logger.error(f"Failed to spawn warm process: {e}")
        finally:
            self._warming -= 1

    async def acquire(self) -> WarmProcess | None:
        """Return a warm process, or None: the pool is empty, not started or drained
        meanwhile, or the worker checked could not be (the cell then runs cold)."""
        # A background spawn finishing just after drain() could otherwise be
        # handed out and then killed by the next invalidate cycle.
        if not self._started:
            return None
        while True:
            try:
                warm_proc = self._available.get_nowait()
            except asyncio.QueueEmpty:
                return None
            if self.base_image_holds is None:
                return warm_proc
            # Off the queue, a worker is handed out or released, a cancel included: kept,
            # it would run on outside the pool, which would stay one short.
            try:
                holds = await asyncio.to_thread(self.base_image_holds, warm_proc.stamp)
            except Exception:
                # Unchecked, it runs nothing; the cold path needs no check. One discard per
                # run: a check that keeps failing would fail every worker queued behind it.
                logger.exception("Discarding a warm worker whose base image could not be checked")
                await asyncio.shield(self.release_and_replace(warm_proc))
                return None
            except BaseException:
                await asyncio.shield(self.release_and_replace(warm_proc))
                raise
            if not self._started:
                # Drained while it was checked, off the queue where the drain looked.
                await asyncio.shield(terminate_subprocess_tree(warm_proc.process))
                return None
            if holds:
                return warm_proc
            # Its preloaded modules predate the environment, or a project file now
            # shadows one of them: what it runs would not be what the key says.
            logger.info("Discarding a warm worker whose base image no longer holds")
            await asyncio.shield(self.release_and_replace(warm_proc))

    async def release_and_replace(self, process: WarmProcess) -> None:
        """Kill a used process and spawn a replacement in the background."""
        if process.process and process.process.returncode is None:
            await terminate_subprocess_tree(process.process)
        if not self._started:
            # Drained meanwhile: a spawn now would refill the pool behind it.
            return

        task = asyncio.create_task(self._spawn_warm_process())
        self.track_background_task(task)

    async def drain(self) -> None:
        """Cancel pending spawns and kill every queued process."""
        async with self._lock:
            self._started = False

        # Cancel spawns first so they don't refill the queue after the drain.
        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)
        self._background_tasks.clear()

        while True:
            try:
                proc = self._available.get_nowait()
                if proc.process and proc.process.returncode is None:
                    await terminate_subprocess_tree(proc.process)
            except asyncio.QueueEmpty:
                break

    async def invalidate(self) -> None:
        """Drain and respawn after the environment changed (``uv.lock`` moved)."""
        logger.info("Invalidating warm process pool due to env change")
        await self.drain()
        await self.start()

    def shutdown_nowait(self) -> None:
        """Best-effort synchronous shutdown for non-async callers."""
        self._started = False
        for task in list(self._background_tasks):
            task.cancel()
        self._background_tasks.clear()

        while True:
            try:
                proc = self._available.get_nowait()
            except asyncio.QueueEmpty:
                break
            if proc.process and proc.process.returncode is None:
                kill_subprocess_tree_nowait(proc.process)


# An uncaught KeyboardInterrupt ends Python by SIGINT; on Windows, STATUS_CONTROL_C_EXIT;
# under the lifeline wrapper (R's worker), the shell's 128 + SIGINT. The pool's own
# terminations (cancel, fence) happen after it stops reading, not here.
_INTERRUPT_EXITS = {-signal.SIGINT, 128 + signal.SIGINT, 0xC000013A}


async def _dead_worker_result(process: Any, *, wrapped: bool) -> dict[str, Any]:
    """The result of a cell whose worker ended its protocol. It had the cell, so a cold run
    would run it twice: a training run the OOM killer ended would train, and be killed,
    again. The worker is exiting by then: the wait is past the cell's deadline only when it
    was all but up. *wrapped* says the process is R's lifeline wrapper."""
    try:
        returncode = await asyncio.wait_for(process.wait(), timeout=5)
    except TimeoutError:
        returncode = None
    if returncode in _INTERRUPT_EXITS:
        return _interrupted_result()
    return {
        HARNESS_DIED: True,
        "success": False,
        "error": ended_early_message(child_returncode(returncode) if wrapped else returncode),
        "variables": {},
        "stdout": "",
        "stderr": "",
        "mutation_warnings": [],
    }


def _oversized_result() -> dict[str, Any]:
    return {
        "success": False,
        "error": (
            f"Pool worker error: its result line is over {SUBPROCESS_LINE_LIMIT >> 20} MiB, "
            "mostly what the cell printed; print less of it"
        ),
        "variables": {},
        "stdout": "",
        "stderr": "",
        "mutation_warnings": [],
    }


def _interrupted_result() -> dict[str, Any]:
    return {
        "success": False,
        "error": (
            "Pool worker error: KeyboardInterrupt (the worker was interrupted, and the "
            "cell's own output with it)"
        ),
        "variables": {},
        "stdout": "",
        "stderr": "",
        "mutation_warnings": [],
    }


class PooledCellExecutor:
    """Runs cells on the warm pool for ``CellExecutor`` when one is available."""

    @staticmethod
    async def execute_with_pool(
        pool: WarmProcessPool,
        manifest_path: Path,
        notebook_dir: Path,
        timeout_seconds: float = 30,
        *,
        run_token: str | None = None,
        on_event: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> dict | None:
        """Execute a cell using a warm process from the pool.

        Returns None when no warm process is available; the caller then cold-spawns. A
        *run_token* follows the manifest path on the worker's stdin. Event lines the
        worker writes ahead of its result (``run_channel``) go to *on_event*, in order.

        Raises:
            TimeoutError: the cell exceeded ``timeout_seconds`` in the worker. This is
                a real cell timeout, not a pool miss, so there is no cold re-run.
            RunFenced: the run's attempt lost the build; the worker is killed, and a cold run
                would run the cell twice.
            BaseException: whatever handing the run directory over raised, an interrupt
                included, as a cold run would; the worker it took is recycled (killed
                and replaced).
            Exception: whatever failed once the worker had the manifest, *on_event*
                included: the cell has started, so a cold run would run it twice. Only
                the worker's protocol ending is a miss, and a line past the limit is a
                failed cell.
        """
        try:
            harness_user = resolve_harness_user()
        except LocalExecutionRefused:
            # Fall through to the cold path, which refuses with the reason.
            return None

        warm_proc = await pool.acquire()
        if warm_proc is None:
            return None
        try:
            # Outputs land beside the manifest, in a run dir private to the server; its sweep
            # runs just before the worker is handed the manifest.
            await in_thread(hand_over, manifest_path.parent, harness_user)
        except BaseException:
            # The run's error, as on a cold run, an interrupt included: the worker got
            # nothing, and the pool keeps its slot.
            await asyncio.shield(pool.release_and_replace(warm_proc))
            raise

        delivered = False
        try:
            assert warm_proc.process.stdin is not None
            assert warm_proc.process.stdout is not None
            manifest_str = (str(manifest_path) + "\n").encode()
            if run_token is not None:
                manifest_str += f"{run_token}\n".encode()
            warm_proc.process.stdin.write(manifest_str)
            await warm_proc.process.stdin.drain()
            delivered = True

            deadline = asyncio.get_running_loop().time() + timeout_seconds
            while True:
                try:
                    result_json = await asyncio.wait_for(
                        warm_proc.process.stdout.readline(),
                        timeout=deadline - asyncio.get_running_loop().time(),
                    )
                except ValueError:
                    # Past the line limit. The cell ran, so not a miss.
                    return _oversized_result()
                if not result_json:
                    # Wherever it ended (a torn line, the worker's own report).
                    logger.warning("Warm process ended before its result")
                    return await _dead_worker_result(
                        warm_proc.process, wrapped=pool.worker_command is not None
                    )
                text = result_json.decode(errors="replace")
                if not text.strip():
                    # The worker starts each line on its own, after any an interrupt tore.
                    continue
                try:
                    value = json.loads(text)
                except ValueError:
                    value = None
                if is_event_line(text) and value is not None:
                    if on_event is not None:
                        await on_event(value)
                    continue
                if isinstance(value, dict) and "success" in value:
                    return value
                # A protocol line an interrupt tore (None would run the cell again cold),
                # or what a child of an R cell printed: R's worker shares its fd 1 with
                # them. Dropped, as the cold paths drop a child's output.
                logger.debug("Warm process line dropped: %.200r", text)

        except asyncio.CancelledError:
            logger.info(
                "Warm process execution cancelled; killing worker pid=%s",
                warm_proc.process.pid,
            )
            if warm_proc.process.returncode is None:
                try:
                    await asyncio.shield(terminate_subprocess_tree(warm_proc.process))
                except Exception:
                    logger.exception(
                        "Failed terminating cancelled warm worker tree pid=%s",
                        warm_proc.process.pid,
                    )
            raise
        except RunFenced:
            # Nothing the cell does now counts; cold would run it twice, so not None.
            if warm_proc.process.returncode is None:
                await asyncio.shield(terminate_subprocess_tree(warm_proc.process))
            raise
        except Exception as e:
            if isinstance(e, TimeoutError) and is_a_deadline(e):
                # A real cell timeout. Returning None ("pool unavailable") would make
                # the caller re-run the cell cold: twice the timeout, and side
                # effects run twice.
                logger.warning("Warm process execution timed out")
                raise
            if delivered:
                # The cell has started: a cold run would run it twice.
                logger.exception("Warm run failed once its worker had the cell")
                raise
            logger.error(f"Error executing with warm process: {e}")
            return None
        finally:
            await asyncio.shield(pool.release_and_replace(warm_proc))
