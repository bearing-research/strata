"""Tests for the cell-test runner wrapper.

Covers staging, the pytest-missing probe, and the collection-error fallback when pytest
exits before writing ``results.json``. The conftest plugin is covered by
``test_cell_test_conftest.py``.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from strata.notebook.cell_test_runner import (
    PytestUnavailableError,
    require_pytest,
    run_cell_tests_in_dir,
)
from strata.notebook.serializer import serialize_value

_PY = Path(sys.executable)


def test_pass_and_fail_totals(tmp_path):
    res = run_cell_tests_in_dir(
        rundir=tmp_path / "run",
        venv_python=_PY,
        cell_source="def add(a, b):\n    return a + b\n",
        test_source=(
            "def test_pass(cell):\n    assert cell.add(1, 2) == 3\n"
            "def test_fail(cell):\n    assert cell.add(1, 2) == 5\n"
        ),
        inputs={},
        input_dir=tmp_path,
    )
    assert res["passed"] == 1
    assert res["failed"] == 1
    assert res["errored"] == 0


def test_a_failed_tests_message_names_the_cell_not_its_values(tmp_path):
    """The fixture's repr opened the message, with every value's repr (#1731)."""
    res = run_cell_tests_in_dir(
        rundir=tmp_path / "run",
        venv_python=_PY,
        cell_source="table = list(range(1000))\nlimit = 1\n",
        test_source="def test_max(cell):\n    assert max(cell.table) < cell.limit\n",
        inputs={},
        input_dir=tmp_path,
    )

    (test,) = res["tests"]
    assert "<cell: table, limit>" in test["message"]
    assert "999, " not in test["message"]
    assert "assert 999 < 1" in test["message"]


def test_inputs_are_injected(tmp_path):
    # `factor` is an upstream input, not cell-defined; the test process deserializes it.
    spec = serialize_value(10, tmp_path / "inputs", "factor")
    res = run_cell_tests_in_dir(
        rundir=tmp_path / "run",
        venv_python=_PY,
        cell_source="def scale(x):\n    return x * factor\n",
        test_source="def test_scale(cell):\n    assert cell.scale(3) == 30\n",
        inputs={"factor": {"content_type": spec["content_type"], "file": spec["file"]}},
        input_dir=tmp_path / "inputs",
    )
    assert res["passed"] == 1


def test_a_cell_using_the_strata_style_runs_under_its_tests(tmp_path):
    """The cell runs as in a run, so ``plt.style.use("strata")`` finds the style."""
    pytest.importorskip("matplotlib.pyplot")
    res = run_cell_tests_in_dir(
        rundir=tmp_path / "run",
        venv_python=_PY,
        cell_source=(
            "import matplotlib\nmatplotlib.use('Agg')\nimport matplotlib.pyplot as plt\n\n"
            "plt.style.use('strata')\nfig, ax = plt.subplots()\nax.bar([1, 2], [3, 4])\n"
        ),
        test_source="def test_two_bars(cell):\n    assert len(cell.ax.patches) == 2\n",
        inputs={},
        input_dir=tmp_path,
    )
    assert (res["passed"], res["failed"], res["errored"]) == (1, 0, 0), res


def test_collection_error_becomes_one_error(tmp_path):
    # A syntax error means pytest never reaches sessionfinish, so results.json is
    # absent; the wrapper synthesizes a single error carrying the captured output.
    res = run_cell_tests_in_dir(
        rundir=tmp_path / "run",
        venv_python=_PY,
        cell_source="x = 1\n",
        test_source="def test_broken(cell):\n    assert (\n",  # unbalanced paren
        inputs={},
        input_dir=tmp_path,
    )
    assert res["errored"] == 1
    assert res["passed"] == 0
    assert res["tests"][0]["outcome"] == "error"


def test_pytest_unavailable_raises(tmp_path):
    # A nonexistent interpreter can't import pytest → the actionable error.
    with pytest.raises(PytestUnavailableError):
        require_pytest(tmp_path / "no-such-python")
