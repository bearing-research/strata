"""What an R cell shows: its errors, its warnings and its tables."""

from __future__ import annotations

import sys

import pytest

from strata.notebook.executor import CellExecutionResult, CellExecutor
from strata.notebook.provenance import compute_source_hash

pytestmark = pytest.mark.r


async def _run(r_notebook, source: str) -> CellExecutionResult:
    _, session = r_notebook(cells=[("c1", None, source, "r")])
    return await CellExecutor(session).execute_cell("c1", source)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "shown"),
    [
        ("x <- 1\nstop('no data')", "Error at line 2:\nno data"),
        (
            # `f` is called below where it fails, and the call that failed is in it.
            "f <- function(x) {\n  y <- x\n  g(y)\n}\ng <- function(y) stop('no: ', y)\nf(3)",
            "Error at line 3 in g(y):\nno: 3\nCalls: f -> g",
        ),
        (
            "n <- 2\nfor (i in 1:n) {\n  log(i)\n  nowhere_defined(i)\n}",
            'Error at line 4 in nowhere_defined(i):\ncould not find function "nowhere_defined"',
        ),
        # The same call twice, and the first ran.
        (
            "ok <- TRUE\nf <- function() if (ok) 1 else stop('off')\na <- f()\nok <- FALSE\nf()",
            "Error at line 5 in f():\noff",
        ),
    ],
)
async def test_an_error_is_rs_own_and_names_its_line(r_notebook, source, shown):
    result = await _run(r_notebook, source)

    assert not result.success
    assert result.traceback == shown


@pytest.mark.asyncio
async def test_a_syntax_error_names_its_line(r_notebook):
    result = await _run(r_notebook, "x <- c(1, 2\ny <- 3")

    assert result.error.startswith("line 2: unexpected symbol")
    assert result.traceback.startswith("Error at line 2: unexpected symbol")


@pytest.mark.asyncio
async def test_a_missing_function_names_the_package_it_is_in(r_notebook):
    # `library()` in one cell attaches nothing in the next.
    _, session = r_notebook(
        cells=[("c1", None, "library(splines)", "r"), ("c2", "c1", "b <- bs(1:10)", "r")]
    )
    executor = CellExecutor(session)
    assert (await executor.execute_cell("c1", "library(splines)")).success

    result = await executor.execute_cell("c2", "b <- bs(1:10)")

    assert result.error == (
        'could not find function "bs"\n'
        "It is in splines. An R cell loads its own packages: put library(splines) in this one."
    )


@pytest.mark.asyncio
async def test_a_missing_package_is_offered_and_still_is_after_a_reload(r_notebook):
    source = "library(notapackage)"
    _, session = r_notebook(cells=[("c1", None, source, "r")])

    result = await CellExecutor(session).execute_cell("c1", source)

    assert result.suggest_install == "notapackage"
    cell = session.notebook_state.cells[0]
    cell.error = result.traceback
    cell.error_source_hash = compute_source_hash(source)
    assert cell.serialize()["suggest_install"] == "notapackage"


@pytest.mark.asyncio
async def test_a_warning_shows_where_it_is_raised(r_notebook):
    source = (
        "x <- as.numeric('oops')\nmessage('after')\nf <- function() warning('mine')\nf()\n"
        "suppressWarnings(as.numeric('quiet'))"
    )

    result = await _run(r_notebook, source)

    assert result.success, result.error
    assert result.stderr.splitlines() == [
        "Warning: NAs introduced by coercion",
        "after",
        "Warning in f() : mine",
    ]


@pytest.mark.asyncio
async def test_a_visible_frame_is_a_table(r_notebook):
    source = (
        "data.frame(p = c(0.000012345, NA, Inf), day = as.Date('2026-12-28') + 0:2,\n"
        "  arm = factor(c('drug', NA, 'none')), on = c(TRUE, NA, FALSE))"
    )

    result = await _run(r_notebook, source)

    assert result.success, result.error
    assert result.stdout == ""
    [table] = result.display_outputs
    assert table["content_type"] == "arrow/ipc"
    assert (table["rows"], table["columns"]) == (3, ["p", "day", "arm", "on"])
    assert table["preview"] == [
        [0.000012345, "2026-12-28", "drug", True],
        [None, "2026-12-29", None, None],
        ["Inf", "2026-12-30", "none", False],
    ]


@pytest.mark.asyncio
async def test_tables_and_plots_keep_the_cells_order(r_notebook):
    source = (
        "data.frame(a = 1)\npar(mfrow = c(1, 2))\nplot(1)\nplot(2)\ndata.frame(b = 1)\n"
        "par(mfrow = c(1, 1))\nplot(3)\ngrid::grid.newpage()\ngrid::grid.rect()\ndata.frame(c = 1)"
    )

    result = await _run(r_notebook, source)

    assert result.success, result.error
    shown = [d.get("columns") or d["content_type"] for d in result.display_outputs]
    assert shown == [["a"], "image/png", ["b"], "image/png", "image/png", ["c"]]


@pytest.mark.asyncio
async def test_a_frame_keeps_row_names_that_are_text(r_notebook):
    result = await _run(r_notebook, "head(mtcars[1], 1)\nsubset(data.frame(a = 1:3), a > 2)")

    named, numbered = result.display_outputs
    assert (named["columns"], named["preview"]) == (["rowname", "mpg"], [["Mazda RX4", 21]])
    assert (numbered["columns"], numbered["preview"]) == (["a"], [[3]])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "printed"),
    [
        ("anova(lm(mpg ~ wt, mtcars))", "Analysis of Variance Table"),
        ("aggregate(mpg ~ cyl, mtcars, range)", "mpg.1 mpg.2"),
        # Arrow has no complex numbers.
        ("data.frame(z = 1i)", "0+1i"),
        ("print(data.frame(a = 1))", "1 1"),
    ],
)
async def test_what_is_no_table_prints(r_notebook, source, printed):
    result = await _run(r_notebook, source)

    assert result.success, result.error
    assert result.display_outputs == []
    assert printed in result.stdout


@pytest.mark.asyncio
async def test_a_failed_cell_keeps_the_frame_it_showed(r_notebook):
    result = await _run(r_notebook, "data.frame(dose = 5)\nstop('no data')")

    assert result.stdout.split() == ["dose", "1", "5"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "error"),
    [
        (r"stop(simpleError('caf\xe9 is closed'))", "caf<e9> is closed"),
        ("stop(structure(class = c('http_404', 'error', 'condition'), list()))", "http_404"),
    ],
)
async def test_an_error_without_a_readable_message_is_still_reported(r_notebook, raised, error):
    result = await _run(r_notebook, raised)

    assert (result.success, result.error) == (False, error)


@pytest.mark.asyncio
async def test_a_long_cells_error_is_quick(r_notebook):
    lines = [f"x{i} <- {i} + sqrt({i})" for i in range(1500)]
    result = await _run(r_notebook, "\n".join([*lines, "log('a')"]))

    assert result.traceback.startswith("Error at line 1501 in log(")
    # It took half a minute, with a look at the whole source for each expression.
    assert result.duration_ms < 15_000


@pytest.mark.asyncio
async def test_a_cells_own_warn_option_holds(r_notebook):
    quiet = await _run(r_notebook, "options(warn = -1)\nx <- as.numeric('oops')")
    assert (quiet.success, quiet.stderr) == (True, "")

    strict = await _run(r_notebook, "options(warn = 2)\nx <- as.numeric('oops')")
    assert "converted from warning" in strict.error


@pytest.mark.asyncio
async def test_columns_of_one_name_keep_their_own_values(r_notebook):
    result = await _run(r_notebook, "cbind(data.frame(a = 1), data.frame(a = 2))")

    [table] = result.display_outputs
    assert (table["columns"], table["preview"]) == (["a", "a.1"], [[1, 2]])


@pytest.mark.asyncio
async def test_a_cells_globals_are_not_the_harnesss(r_notebook):
    # Neither to write nor to read.
    result = await _run(r_notebook, "tables <<- 'mine'\nexists('output_dir')\ndata.frame(a = 1)")

    assert result.success, result.error
    assert result.stdout == "[1] FALSE"
    assert [table["columns"] for table in result.display_outputs] == [["a"]]


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform == "darwin", reason="Quartz writes a page's file at its end")
async def test_a_plot_drawn_without_a_new_page_comes_before_the_table(r_notebook):
    result = await _run(r_notebook, "grid::grid.rect()\ndata.frame(a = 1)")

    assert [d["content_type"] for d in result.display_outputs] == ["image/png", "arrow/ipc"]
