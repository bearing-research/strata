"""A loop cell's iterations run on the warm pool, each in a process of its own (#1729)."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from tests.notebook.pool_helpers import warm_again

pytestmark = [pytest.mark.integration, pytest.mark.warm_pool]

SEED = "state = {'n': 0, 'ran': []}\n"
# Which process ran the iteration: the warm worker's script or the cold harness's.
RECORD = (
    "import os, sys\n"
    "state = {'n': state['n'] + 1,\n"
    "         'ran': state['ran'] + [(os.getpid(), os.path.basename(sys.argv[0]))]}\n"
    "state['ran']\n"
)


def _session(tmp_path: Path, loop_source: str) -> NotebookSession:
    notebook_dir = create_notebook(tmp_path, "Warm loop")
    add_cell_to_notebook(notebook_dir, "seed")
    write_cell(notebook_dir, "seed", SEED)
    add_cell_to_notebook(notebook_dir, "loop", after_cell_id="seed")
    write_cell(notebook_dir, "loop", loop_source)
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


async def _ran(tmp_path: Path, warm_pool, loop_source: str) -> list[tuple[int, str]]:
    session = _session(tmp_path, loop_source)
    pool = await warm_pool(session)
    executor = CellExecutor(session, pool)
    await executor.execute_cell("seed", SEED)
    # The seed took the pool's worker; the loop starts once its replacement is ready.
    await warm_again(pool)
    result = await executor.execute_cell("loop", loop_source)
    assert result.success, result.error
    [display] = result.display_outputs
    return ast.literal_eval(display["preview"])


async def test_each_iteration_runs_in_a_process_of_its_own(tmp_path, warm_pool):
    ran = await _ran(tmp_path, warm_pool, "# @loop max_iter=3 carry=state\n" + RECORD)

    assert len(ran) == 3
    # Never one process for two iterations, warm or cold: nothing leaks between them.
    assert len({pid for pid, _ in ran}) == 3
    # The pool was warm as the loop started, so its first iteration ran there.
    assert ran[0][1] == "pool_worker.py", ran


async def test_loop_until_stops_an_iteration_on_a_warm_worker(tmp_path, warm_pool):
    source = "# @loop max_iter=5 carry=state\n# @loop_until state['n'] >= 1\n" + RECORD

    ran = await _ran(tmp_path, warm_pool, source)

    assert [script for _, script in ran] == ["pool_worker.py"]


async def test_a_checkpoint_in_a_warm_iteration_refuses_as_a_cold_one_does(tmp_path, warm_pool):
    source = "# @loop max_iter=2 carry=state\nstrata.checkpoint(state=state)\n"
    session = _session(tmp_path, source)
    pool = await warm_pool(session)
    executor = CellExecutor(session, pool)
    await executor.execute_cell("seed", SEED)
    await warm_again(pool)

    result = await executor.execute_cell("loop", source)

    # Nothing reads a loop's events; a warm worker dropped them, and the run went on.
    assert not result.success
    # Iteration 0 is the warm one: the pool's one worker is ready as the loop starts.
    assert (result.error or "").startswith(
        "Loop cell iter 0 failed: RuntimeError: strata.checkpoint() needs a local Python cell run"
    ), result.error
