"""What an R cell's values are to the cells that read them, frames aside."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from strata.notebook.executor import CellExecutor
from strata.notebook.prompt_executor import _parse_output
from strata.notebook.serializer import deserialize_value, has_json_beside_rds, json_beside_rds
from strata.notebook.sql.cell_executor import _deserialize_blob

pytestmark = pytest.mark.r


async def _r_reads(r_notebook, define: str, ask: str) -> str:
    """What *ask* prints in the R cell after the one that ran *define*."""
    _, session = r_notebook(cells=[("c1", None, define, "r"), ("c2", "c1", ask, "r")])
    result = await CellExecutor(session).execute_cell("c2", ask)
    assert result.success, result.error
    return result.stdout.strip()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        "0.000012345",
        "1 / 3",
        "c(1.5, NA, 0.1 + 0.2)",
        "100000",
        'c("a", NA, "NA")',
        "c(TRUE, NA)",
        'c(control = "grey", treated = "red")',
        "c(a = 1e-12, a = 2)",
        'as.Date("2026-12-29")',
        'as.POSIXct("2026-12-29 10:00:00", tz = "UTC")',
        'factor(c("b", "a"), levels = c("b", "a"))',
        "NA",
        "NULL",
        "c(1, Inf)",
        "character(0)",
        "list(alpha = 0.05, cut = c(low = 1, high = 2), n = 3L)",
        "list(table = data.frame(p = c(1e-9, 1)), on = TRUE)",
        "list(NULL, 1)",
        'list(1, "a")',
        "list(1, 2, 3)",
        "3L",
        "50000",
        "seq(0, 1, length.out = 20000)",
    ],
)
async def test_the_next_r_cell_gets_the_value_itself(r_notebook, value):
    # Named twice, so the reader depends on `x` alone.
    out = await _r_reads(r_notebook, f"x <- {value}", f"cat(identical(x, {value}))")
    assert out == "TRUE"


@pytest.mark.asyncio
async def test_a_list_from_python_is_a_vector_in_r(r_notebook):
    ask = "cat(mean(xs), cfg$cols[2], is.list(mixed), is.null(none), n)"
    define = (
        "xs = [1, 2.5, 4]\ncfg = {'cols': ['a', 'b']}\nmixed = [1, 'a']\nnone = None\nn = 100000"
    )
    _, session = r_notebook(cells=[("c1", None, define, "python"), ("c2", "c1", ask, "r")])

    result = await CellExecutor(session).execute_cell("c2", ask)

    assert result.success, result.error
    # As a double, n would print as 1e+05.
    assert result.stdout.strip() == "2.5 b TRUE TRUE 100000"


@pytest.mark.asyncio
async def test_python_reads_the_plain_form(r_notebook):
    define = (
        "p <- 0.000012345\n"
        "day <- c(as.Date('2026-12-29'), NA)\n"
        "gaps <- c(0.1 + 0.2, NA)\n"
        "last <- c(a = 'x', b = '')\n"
        "fit <- list(coef = c(slope = 2e-9, `a\",\"b` = NA), n = 3L, tags = c('x\",\"y', ''))\n"
    )
    ask = "print(repr((p, day, gaps, last, fit)))"
    _, session = r_notebook(cells=[("c1", None, define, "r"), ("c2", "c1", ask, "python")])
    executor = CellExecutor(session)

    result = await executor.execute_cell("c2", ask)

    assert result.success, result.error
    fit = {"coef": {"slope": 2e-9, 'a","b': None}, "n": 3, "tags": ['x","y', ""]}
    plain = (1.2345e-05, ["2026-12-29", None], [0.1 + 0.2, None], {"a": "x", "b": ""}, fit)
    assert result.stdout.strip() == repr(plain)


def _with_json_after(tmp_path: Path, plain: object) -> Path:
    beside = json.dumps(plain).encode()
    path = tmp_path / "x.rds"
    path.write_bytes(b"\x1f\x8bnot json" + beside + b"%016dSTRATAJSON" % len(beside))
    return path


def test_every_reader_that_is_not_r_takes_the_json_beside_an_rds(tmp_path):
    path = _with_json_after(tmp_path, ["2026-12-29"])
    blob, rds = path.read_bytes(), "application/x-r-rds"

    assert deserialize_value(rds, path) == ["2026-12-29"]
    assert _parse_output(blob, rds) == ["2026-12-29"]
    assert _deserialize_blob(blob, rds) == ["2026-12-29"]
    assert has_json_beside_rds(path)
    assert json_beside_rds(b"\x1f\x8bno json") is None
    path.write_bytes(b"\x1f\x8b")
    assert not has_json_beside_rds(path)


@pytest.mark.asyncio
async def test_text_in_another_encoding_is_kept_for_r_alone(r_notebook):
    define = 'x <- c("caf\\xe9", "b")\nn <- 1'
    _, session = r_notebook(cells=[("c1", None, define, "r"), ("c2", "c1", "cat(x[2])", "r")])

    result = await CellExecutor(session).execute_cell("c2", "cat(x[2])")

    assert result.success, result.error
    assert result.stdout.strip() == "b"


@pytest.mark.asyncio
async def test_each_runs_over_an_r_named_vector(r_notebook):
    each_cell = "# @each arm in doses\nprint(arm)\nseen = arm"
    cells = [
        ("c1", None, "doses <- c(low = 1.5, high = 2)", "r"),
        ("c2", "c1", each_cell, "python"),
    ]
    _, session = r_notebook(cells=cells)

    result = await CellExecutor(session).execute_cell("c2", each_cell)

    assert result.success, result.error
    assert "1.5" in result.stdout
    assert "2" in result.stdout.replace("1.5", "")
