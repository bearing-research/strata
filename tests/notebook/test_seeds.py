"""A random draw whose seed is in another cell, which never reaches it."""

from __future__ import annotations

import pytest

from strata.notebook.annotation_validation import validate_cell_annotations
from strata.notebook.models import CellLanguage, CellState, NotebookState


def _warned(first: str, second: str, language: str = "python") -> list[tuple[str, int | None]]:
    """What the second cell is told about its seed, with the line."""
    cells = [
        CellState(id=f"c{i}", source=source, language=CellLanguage(language), order=i)
        for i, source in enumerate((first, second))
    ]
    notebook = NotebookState(id="n", name="N", cells=cells)
    return [
        (d.message, d.line)
        for d in validate_cell_annotations(cells[1], notebook)
        if d.code == "seed_in_another_cell"
    ]


NUMPY = "import numpy as np\nnp.random.seed(0)\nn = 3"


def test_the_drawing_cell_is_told_which_seed_does_not_reach_it():
    [(message, line)] = _warned(
        f"# @name Setup\n{NUMPY}", "import numpy as np\n\nx = np.random.normal(size=n)"
    )

    assert line == 3
    assert message.startswith(
        "`np.random.normal` draws random numbers here, and the `np.random.seed` in cell "
        "`Setup` does not reach this cell"
    )


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("import random\nrandom.seed(1)", "from random import shuffle\nshuffle(xs)"),
        ("import torch\ntorch.manual_seed(0)", "import torch\nw = torch.randn(3)"),
        (
            "import torch\ntorch.manual_seed(0)",
            "from torch import nn\nclass Net(nn.Module):\n    def __init__(self):\n"
            "        self.out = nn.Linear(2, 1)\nmodel = Net()",
        ),
        (
            NUMPY,
            "from sklearn.model_selection import train_test_split\na, b = train_test_split(rows)",
        ),
        (
            "from transformers import set_seed\nset_seed(7)",
            "import numpy.random as npr\ni = npr.choice(9)",
        ),
        (NUMPY, "import numpy as np\ndef draw():\n    return np.random.rand()\ny = draw()"),
        (
            "import tensorflow as tf\ntf.keras.utils.set_random_seed(0)",
            "x = tf.random.normal([2])",
        ),
        # Seeded only in a function the cell does not call.
        (NUMPY, "def again():\n    np.random.seed(0)\nx = np.random.rand()"),
        # Imported by the cell above, whose module reaches this one.
        (NUMPY, "x = np.random.rand()"),
    ],
)
def test_a_librarys_own_generator_is_told_by_its_imports(first, second):
    assert len(_warned(first, second)) == 1


@pytest.mark.parametrize(
    ("first", "second"),
    [
        # Seeded here too.
        (NUMPY, f"{NUMPY}\nx = np.random.rand()"),
        # Another library's seed.
        ("import random\nrandom.seed(1)", "import numpy as np\nx = np.random.rand()"),
        # No seed anywhere: nobody expects the same numbers.
        ("n = 3", "import numpy as np\nx = np.random.rand()"),
        # Its own generator.
        (NUMPY, "import numpy as np\nrng = np.random.default_rng(0)\nx = rng.normal()"),
        (
            NUMPY,
            "from sklearn.model_selection import train_test_split\n"
            "a, b = train_test_split(rows, random_state=0)",
        ),
        (
            "import torch\ntorch.manual_seed(0)",
            "import torch\nw = torch.randn(3, generator=torch.Generator().manual_seed(1))",
        ),
        # Drawn where it is called, which may seed.
        (NUMPY, "import numpy as np\ndef draw():\n    return np.random.rand()"),
        # No module of that name is imported.
        ("from random import seed\nseed(1)", "x = random.choice(xs)"),
        (NUMPY, "# @stochastic\nimport numpy as np\nx = np.random.rand()"),
        (NUMPY, "x = ("),
        (NUMPY, "y = q" + ".a(1)" * 3000),
        # Only defined, whoever names it.
        (
            NUMPY,
            "import numpy as np\ndef a():\n    return np.random.rand()\ndef b():\n    return a()",
        ),
        # Seeded by a function of the notebook's own.
        (
            "import numpy as np\ndef seed_all():\n    np.random.seed(0)\nseed_all()",
            "seed_all()\nx = np.random.rand()",
        ),
        # Another meaning of the name, here or in a cell between.
        ("from random import sample, seed\nseed(0)", "def sample(x):\n    return x\ny = sample(3)"),
        ("import random\nrandom.seed(0)\nrandom = Picker()", "x = random.choice(xs)"),
        (
            "import random\nrandom.seed(0)",
            "def pick(random):\n    return random.choice(xs)\nx = pick(mine)",
        ),
        (
            "import tensorflow as tf\ntf.random.set_seed(0)",
            "tf.keras.utils.set_random_seed(0)\nx = tf.random.normal([2])",
        ),
        ("import tensorflow as tf\ntf.random.set_seed(0)", "x = tf.random.normal([2], seed=3)"),
        (NUMPY, "np.random.set_state(kept)\nx = np.random.rand()"),
        (
            NUMPY,
            "from sklearn.model_selection import train_test_split\n"
            "a, b = train_test_split(rows, shuffle=False)",
        ),
    ],
)
def test_a_cell_that_can_repeat_its_numbers_is_left_alone(first, second):
    assert _warned(first, second) == []


def test_the_seed_and_the_import_may_be_in_cells_further_up():
    sources = [NUMPY, "n = 4", "x = np.random.rand()"]
    cells = [CellState(id=f"c{i}", source=s, order=i) for i, s in enumerate(sources)]
    notebook = NotebookState(id="n", name="N", cells=cells)

    codes = {d.code for d in validate_cell_annotations(cells[2], notebook)}
    assert "seed_in_another_cell" in codes


def test_a_seed_below_is_not_the_one_meant():
    draws = CellState(id="a", source="import numpy as np\nx = np.random.rand()", order=0)
    seeds = CellState(id="b", source=NUMPY, order=1)
    notebook = NotebookState(id="n", name="N", cells=[draws, seeds])

    codes = {d.code for d in validate_cell_annotations(draws, notebook)}
    assert "seed_in_another_cell" not in codes


@pytest.mark.parametrize(
    ("second", "line"),
    [
        ("n <- 3\nx <- rnorm(n)", 2),
        ("# don't\ni <- sample(9)", 2),
        ("set.seed(2)\nx <- rnorm(3)", None),
        ("x <- 'rnorm(3)' # sample(9)", None),
        ("f <- function(n = c(1, 2)) {\n  rnorm(n)\n}\ny <- 1", None),
        ("f <- function() rnorm(3)", None),
        ("f <- function() rnorm(3)\ny <- f()", 1),
        ("f <- function() rnorm(3)\ny <- sample(9)", 2),
        ("f <- function() set.seed(1)\ny <- sample(9)", 2),
        ("x <- sapply(1:3, function(i) rnorm(1))", 1),
        ("x <- sapply(1:3, FUN = function(i) rnorm(1))", 1),
        ("f <- function(n)\n{\n  rnorm(n)\n}\ny <- 1", None),
        ("y <- local({ f <- function() 1 }) + rnorm(1)", 1),
        ("rt <- function(x) x\ny <- rt(2)", None),
        ("x <- withr::with_seed(1, rnorm(3))", None),
        ("x <- my.sample(9)\ny <- df$sample(2)", None),
    ],
)
def test_an_r_cell_too(second, line):
    assert [found for _, found in _warned("set.seed(1)", second, "r")] == (
        [] if line is None else [line]
    )


def test_a_seed_is_its_own_languages():
    r = CellState(id="r", source="set.seed(1)", language=CellLanguage.R, order=0)
    py = CellState(id="p", source="import random\nx = random.random()", order=1)
    notebook = NotebookState(id="n", name="N", cells=[r, py])

    assert "seed_in_another_cell" not in {d.code for d in validate_cell_annotations(py, notebook)}


def test_an_r_seed_in_a_function_of_the_notebooks_own():
    helper = "again <- function() set.seed(1)\nagain()"

    assert _warned(helper, "again()\nx <- rnorm(3)", "r") == []
    [(message, _)] = _warned(helper, "x <- rnorm(3)", "r")
    assert "the `set.seed` in cell" in message


@pytest.mark.parametrize(
    ("directive", "own"),
    [
        ("# @loop max_iter=5 carry=state", "the step's own"),
        ("# @each path in folder", "the item's own"),
        ("# @name Draw", "call `np.random.seed` in this cell too"),
    ],
)
def test_a_cell_run_many_times_is_not_told_to_repeat_one_seed(directive, own):
    [(message, _)] = _warned(NUMPY, f"{directive}\nstate = state + np.random.normal()")

    assert own in message
