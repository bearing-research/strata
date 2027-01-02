"""A cell's mutation warnings are the same whether it runs alone or in a Run All batch.

The warm pool's half of this is ``test_warm_execution_reports_same_mutation_warnings_as_cold``
in ``test_executor.py``; the batch harness is a third copy of the same check.
"""

from __future__ import annotations

from pathlib import Path
from unittest import mock

import pytest

from strata.notebook import ws
from strata.notebook.executor import CellExecutor
from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

pytestmark = pytest.mark.asyncio

CASES = [
    pytest.param("x = 1", "del x\ny = 2", "z = y", ["x"], [], id="a deleted input"),
    # Exported, so downstream gets the mutated list: nothing to warn.
    pytest.param("xs = [1, 2]", "xs[0] = 9", "y = xs[0]", [], [], id="an exported mutated input"),
    # The pair is recorded on the producer; its reader is the one warned.
    pytest.param(
        "x = 1",
        "params = [1.0, 2.0]\ntrainer = {'params': params}",
        "z = (params, trainer)",
        [],
        [["params", "trainer", "list"]],
        id="two outputs sharing a list",
    ),
]


def _session(path: Path, cells: dict[str, str]) -> NotebookSession:
    notebook_dir = create_notebook(path, "Mutations")
    after = None
    for cell_id, source in cells.items():
        add_cell_to_notebook(notebook_dir, cell_id, after)
        write_cell(notebook_dir, cell_id, source)
        after = cell_id
    session = NotebookSession(parse_notebook(notebook_dir), notebook_dir)
    session.refresh_environment_runtime()
    return session


def _warned(warnings: list) -> list[str]:
    return [w["var_name"] if isinstance(w, dict) else w.var_name for w in warnings]


@pytest.mark.parametrize(("up", "mid", "down", "warned", "shared"), CASES)
async def test_run_all_batch_warns_as_a_single_run_does(tmp_path, up, mid, down, warned, shared):
    cells = {"up": up, "mid": mid, "down": down}

    single = _session(tmp_path / "single", cells)
    executor = CellExecutor(single)
    assert (await executor.execute_cell("up", up)).success
    alone = await executor.execute_cell("mid", mid)
    assert alone.success, alone.error
    assert _warned(alone.mutation_warnings) == warned
    assert alone.shared_outputs == shared

    batched = _session(tmp_path / "batch", cells)
    results: dict[str, object] = {}
    real_apply = batched.apply_execution_result_metadata

    def apply(cell_id: str, result, **kwargs) -> None:
        results.setdefault(cell_id, result)
        real_apply(cell_id, result, **kwargs)

    try:
        with mock.patch.object(batched, "apply_execution_result_metadata", apply):
            await ws._execute_run_all(
                None,
                batched,
                ["up", "mid", "down"],
                ws._ensure_execution_state(batched.id),
                batched.id,
            )
    finally:
        ws.forget_notebook_execution_state(batched.id)

    in_batch = results["mid"]
    assert in_batch.success, in_batch.error
    assert in_batch.execution_method == "batch"
    assert _warned(in_batch.mutation_warnings) == warned
    assert in_batch.shared_outputs == shared


def _stored(session: NotebookSession, cell_id: str, var: str):
    import json

    uri = session.notebook_state.get_cell(cell_id).artifact_uris[var]
    artifact_id, _, version = uri.removeprefix("strata://artifact/").partition("@v=")
    store = session.get_artifact_manager().artifact_store
    return json.loads(store.read_blob(artifact_id, int(version), note_use=False))


async def test_a_batched_cell_after_an_input_mutation_reads_the_stored_value(tmp_path):
    """A single-cell run changes only its own copy of an input, and the next cell loads the
    stored one. In a batch the next cell read the change from the shared namespace, and
    its result was cached under the unchanged input's key (finding 21)."""
    cells = {"up": "xs = [0]", "mid": "xs.append(0)\nn = len(xs)", "down": "m = len(xs)"}
    sink = {"sink": "out = (n, m)"}

    single = _session(tmp_path / "single", {**cells, **sink})
    executor = CellExecutor(single)
    for cell_id, source in cells.items():
        assert (await executor.execute_cell(cell_id, source)).success

    batched = _session(tmp_path / "batch", {**cells, **sink})
    try:
        await ws._execute_run_all(
            None, batched, list(cells), ws._ensure_execution_state(batched.id), batched.id
        )
    finally:
        ws.forget_notebook_execution_state(batched.id)

    assert _stored(single, "down", "m") == 1
    assert _stored(batched, "mid", "n") == _stored(single, "mid", "n") == 2
    assert _stored(batched, "down", "m") == 1


async def _run_all(session: NotebookSession, cell_ids: list[str]) -> None:
    try:
        await ws._execute_run_all(
            None, session, cell_ids, ws._ensure_execution_state(session.id), session.id
        )
    finally:
        ws.forget_notebook_execution_state(session.id)


@pytest.mark.parametrize(
    "cells",
    [
        pytest.param(
            {
                "up": "xs = [0]",
                "f": "def f(x):\n    xs.append(x)\n    return len(xs)",
                "mid": "n = f(0)",
                "down": "m = len(xs)",
            },
            id="through a function's globals",
        ),
        pytest.param(
            {
                "up": "xs = [0]",
                "box": "box = [xs]",
                "mid": "box[0].append(0)\nn = len(box[0])",
                "down": "m = len(xs)",
            },
            id="through a container holding it",
        ),
    ],
)
async def test_a_batched_cell_changing_an_input_it_does_not_name(tmp_path, cells):
    """A cell can change an upstream value it never names; a single run changes only its
    own copy, so a later cell reads the stored value (finding 28)."""
    sink = {"sink": "out = (n, m)"}
    single = _session(tmp_path / "single", {**cells, **sink})
    executor = CellExecutor(single)
    for cell_id, source in cells.items():
        assert (await executor.execute_cell(cell_id, source)).success

    batched = _session(tmp_path / "batch", {**cells, **sink})
    await _run_all(batched, list(cells))

    assert _stored(single, "down", "m") == 1
    assert _stored(batched, "mid", "n") == _stored(single, "mid", "n") == 2
    assert _stored(batched, "down", "m") == 1


async def test_a_stored_function_called_twice_in_a_batch(tmp_path):
    """A function from a cell run on its own is loaded with the stored values it reads
    (finding 29), and a call that changes one does not reach the next call (finding 30)."""
    cells = {
        "up": "xs = [0]",
        "f": "# @timeout 60\ndef f(x):\n    xs.append(x)\n    return len(xs)",
        "a": "a = f(1)",
        "b": "b = f(2)",
    }
    session = _session(tmp_path, {**cells, "sink": "out = (a, b)"})
    await _run_all(session, list(cells))

    for cell_id in cells:
        cell = session.notebook_state.get_cell(cell_id)
        assert cell.status.value == "ready", cell.error
    assert _stored(session, "a", "a") == _stored(session, "b", "b") == 2


async def test_a_batch_cache_hit_loads_a_function_with_what_it_reads(tmp_path):
    """On a second Run All the function's cell is a cache hit in the batch, and the cell
    calling it runs (finding 29)."""
    cells = {
        "up": "xs = [0]",
        "f": "def f(x):\n    xs.append(x)\n    return len(xs)",
        "a": "a = f(1)",
    }
    session = _session(tmp_path, {**cells, "sink": "out = a"})
    await _run_all(session, list(cells))
    write_cell(session.path, "a", "a = f(2)")
    session.reload()
    await _run_all(session, list(cells))

    cell = session.notebook_state.get_cell("a")
    assert cell.status.value == "ready", cell.error
    assert _stored(session, "a", "a") == 2


@pytest.mark.parametrize(
    ("alone", "change", "read"),
    [
        pytest.param(
            {"code": 'CONFIG = {"k": 1}\ndef get():\n    return CONFIG["k"]'},
            'CONFIG["k"] = 5\nn = get()',
            "m = get()",
            id="a constant",
        ),
        pytest.param(
            {"code": "class Grid:\n    size = 1\ndef size():\n    return Grid.size"},
            "Grid.size = Grid.other = 5\nn = size()",
            "m = [size(), Grid.size, hasattr(Grid, 'other')]",
            id="a class's attribute",
        ),
        pytest.param(
            {
                "code": "class Grid:\n    made = []\n    def __init__(self):\n"
                "        self.made.append(1)\ndef made():\n    return len(Grid.made)",
            },
            "Grid()\nn = made()",
            "m = made()",
            id="what a class counts",
        ),
        pytest.param(
            {
                "code": "base = [int('1')]\nclass Grid:\n    def add(self):\n"
                "        base.append(1)\ndef total():\n    return sum(base)",
                "grid": "grid = Grid()",
            },
            "grid.add()\nn = 1",
            "m = total()",
            id="a value, through an instance",
        ),
        pytest.param(
            {
                "code": "base = [int('1')]\nclass Grid:\n    def add(self):\n"
                "        base.append(1)\ndef total():\n    return sum(base)",
                "grid": "grid = [Grid()]",
            },
            "grid[0].add()\nn = 1",
            "grid[0].add()\nm = total()",
            id="a value, through an instance in a list",
        ),
        pytest.param(
            {
                "code": "base = [int('1')]\ndef put():\n    global base\n    base = [5]\n"
                "def total():\n    return sum(base)",
            },
            "put()\nn = total()",
            "m = total()",
            id="a value its function replaces",
        ),
        pytest.param(
            {
                "code": "def put():\n    global count\n    count = 5\n"
                "def known():\n    return 'count' in globals()",
            },
            "put()\nn = known()",
            "m = known()",
            id="a name its function makes",
        ),
        pytest.param(
            {
                "code": "SIZE = 3\nbase = [int('1')]\ndef put():\n    base.append(1)\n"
                "def total():\n    return SIZE * sum(base)",
            },
            "n = SIZE\nput()",
            "m = [SIZE, total()]",
            id="a value, beside a constant read on its own",
        ),
    ],
)
async def test_a_batched_cell_changing_shared_code(tmp_path, alone, change, read):
    """What a cell changes in another cell's code is its own, in a batch as alone."""
    cells = {**alone, "change": change, "read": read}
    single = _session(tmp_path / "single", {**cells, "sink": "out = (n, m)"})
    batched = _session(tmp_path / "batch", {**cells, "sink": "out = (n, m)"})
    for session, run_alone in ((single, cells), (batched, alone)):
        executor = CellExecutor(session)
        for cell_id in run_alone:
            result = await executor.execute_cell(cell_id, cells[cell_id])
            assert result.success, result.error
    await _run_all(batched, list(cells))

    assert _stored(batched, "change", "n") == _stored(single, "change", "n")
    assert _stored(batched, "read", "m") == _stored(single, "read", "m")
