"""Random draws whose seed is in another cell.

A cell runs in a process of its own, so ``np.random.seed(0)`` in one reaches no other. A
Run All batch is one process, where it does: the numbers then hold until a cell runs alone.
"""

from __future__ import annotations

import ast
import functools
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field

from strata.notebook.models import CellLanguage, CellState

# What a name means: the dotted name of what was imported, or, for a function or value of
# the notebook's own, the libraries that calling it seeds.
type Names = dict[str, str | tuple[str, ...]]

# What seeds a library's own generator, by dotted name, and the libraries it seeds.
_SEEDS: Mapping[str, tuple[str, ...]] = {
    "numpy.random.seed": ("numpy",),
    "numpy.random.set_state": ("numpy",),
    "random.seed": ("random",),
    "random.setstate": ("random",),
    "torch.manual_seed": ("torch",),
    "torch.random.manual_seed": ("torch",),
    "torch.set_rng_state": ("torch",),
    "torch.random.set_rng_state": ("torch",),
    "tensorflow.random.set_seed": ("tensorflow",),
    "keras.utils.set_random_seed": ("numpy", "random", "tensorflow"),
    "tensorflow.keras.utils.set_random_seed": ("numpy", "random", "tensorflow"),
    **dict.fromkeys(
        (
            "transformers.set_seed",
            "accelerate.utils.set_seed",
            "lightning.seed_everything",
            "lightning.pytorch.seed_everything",
            "pytorch_lightning.seed_everything",
        ),
        ("numpy", "random", "torch"),
    ),
}

# Of `numpy.random` and `random`: what makes a generator, or handles its state.
_NO_DRAW = frozenset(
    {"default_rng", "Generator", "RandomState", "SeedSequence", "BitGenerator"}
    | {"PCG64", "PCG64DXSM", "MT19937", "Philox", "SFC64", "get_state"}
    | {"get_bit_generator", "set_bit_generator"}
    | {"Random", "SystemRandom", "getstate"}
)

_TORCH_DRAWS = re.compile(
    r"torch\.(rand|randn|randint|randperm|normal|bernoulli|multinomial|poisson"
    r"|rand_like|randn_like|randint_like"
    # Layers whose weights start random.
    r"|nn\.(Linear|Bilinear|Conv\w*|Embedding\w*|LSTM|GRU|RNN|Transformer\w*|MultiheadAttention))"
)

_TENSORFLOW_DRAWS = frozenset(
    f"tensorflow.random.{draw}" for draw in ("normal", "uniform", "truncated_normal", "shuffle")
)

# scikit-learn draws from numpy's generator where no `random_state` is given.
_SKLEARN_DRAWS = re.compile(
    r"sklearn\.(model_selection\.(train_test_split|ShuffleSplit|StratifiedShuffleSplit)"
    r"|utils\.(shuffle|resample)|cluster\.KMeans|manifold\.TSNE|neural_network\.MLP\w+"
    r"|ensemble\.(RandomForest|ExtraTrees|GradientBoosting)\w+)"
)

_R_SEED = re.compile(r"(?<![\w.$@])set\.seed\s*\(")
# Draws inside these have a seed of their own.
_R_LOCAL_SEED = re.compile(r"(?<![\w.$@])(with_seed|local_seed|with_preserve_seed)\s*\(")
_R_CALL = re.compile(r"(?<![\w.$@])([A-Za-z.][\w.]*)\s*\(")
_R_FUNCTION = re.compile(r"(?<![\w.$@])([A-Za-z.][\w.]*)\s*<-\s*function\s*\(")
_R_DRAW = re.compile(
    r"(?<![\w.$@])(sample|sample\.int|rnorm|runif|rbinom|rpois|rexp|rgamma|rbeta|rt|rchisq"
    r"|rweibull|rlogis|rlnorm|rgeom|rnbinom|rmultinom|mvrnorm|kmeans|slice_sample|sample_n"
    r"|sample_frac|createDataPartition)\s*\("
)
# A string, or a comment to the line's end. Matched together, so neither opens in the other.
_R_QUIET = re.compile(r"\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|#[^\n]*")


@dataclass(frozen=True)
class Draw:
    library: str
    name: str
    line: int


@dataclass(frozen=True)
class Randomness:
    """What one cell seeds, by library and with the call that does, what it draws, and the
    names it gives the cells after it."""

    seeds: Mapping[str, str] = field(default_factory=dict)
    draws: tuple[Draw, ...] = ()
    names: Names = field(default_factory=dict)


def draws_seeded_elsewhere(
    cell: CellState, cells: list[CellState]
) -> tuple[Draw, str, CellState] | None:
    """*cell*'s first draw from a generator that only a cell above it seeds, with that
    seed's call and cell; None without one."""
    ids = [c.id for c in cells]
    above = cells[: ids.index(cell.id)] if cell.id in ids else []
    # What a cell imports or defines reaches the cells after it.
    names: Names = {}
    seeded: dict[str, tuple[str, CellState]] = {}
    for other in above:
        found = _randomness(other.source, other.language, frozenset(names.items()))
        names = {**names, **found.names}
        seeded.update({library: (call, other) for library, call in found.seeds.items()})
    if not seeded:
        return None
    own = _randomness(cell.source, cell.language, frozenset(names.items()))
    for draw in own.draws:
        if draw.library in seeded and draw.library not in own.seeds:
            return draw, *seeded[draw.library]
    return None


@functools.lru_cache(maxsize=2048)
def _randomness(
    source: str, language: CellLanguage, names: frozenset[tuple[str, str | tuple[str, ...]]]
) -> Randomness:
    if language == CellLanguage.PYTHON:
        return _python_randomness(source, dict(names))
    if language == CellLanguage.R:
        return _r_randomness(source, dict(names))
    return Randomness()


def _r_randomness(source: str, names: Names) -> Randomness:
    code = _R_QUIET.sub(lambda quiet: _blank(quiet.group()), source)
    functions: Names = {}
    for found in _R_FUNCTION.finditer(code):
        name = found.group(1)
        end = _r_body_end(code, found.end())
        functions[name] = ("R",) if _R_SEED.search(code, found.end(), end) else ()
        # One the cell only defines draws nothing, and its caller may seed.
        if not re.search(rf"(?<![\w.$@]){re.escape(name)}(?![\w.])", code[end:]):
            code = code[: found.end()] + _blank(code[found.end() : end]) + code[end:]
    known = {**names, **functions}
    seeds = [name for name, libraries in known.items() if libraries == ("R",)]
    calls = {found.group(1) for found in _R_CALL.finditer(code)}
    seed = "set.seed" if _R_SEED.search(code) else next((n for n in seeds if n in calls), None)
    draws = [found for found in _R_DRAW.finditer(code) if found.group(1) not in known]
    return Randomness(
        seeds={"R": seed} if seed else {},
        draws=()
        if _R_LOCAL_SEED.search(code)
        else tuple(
            Draw("R", found.group(1), code.count("\n", 0, found.start()) + 1) for found in draws
        ),
        names=functions,
    )


def _blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def _r_body_end(code: str, start: int) -> int:
    """Where a function ends whose argument list opens just before *start*: at the first
    line's end outside every bracket, once its body has begun."""
    depth, body = 1, False
    for at in range(start, len(code)):
        character = code[at]
        if character in "([{":
            depth += 1
        elif character in ")]}":
            depth -= 1
            if depth < 0:
                return at
        elif character == "\n" and depth == 0 and body:
            return at
        body = body or (depth == 0 and character not in " \t\r\n)") or character == "{"
    return len(code)


def _python_randomness(source: str, names: Names) -> Randomness:
    from cellgraph.python import UNPARSEABLE

    try:
        tree = ast.parse(source)
    except UNPARSEABLE:
        return Randomness()
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    }
    own: Names = _imported(tree)
    # A name the cell gives another meaning is no library's any more.
    own.update({name: () for name in _bound(tree) if name in names or name in own})
    known = {**names, **own}
    for name, node in functions.items():
        known[name] = own[name] = tuple(_seeds(ast.walk(node), known))
    ran = list(_ran(tree, functions))
    draws = [
        Draw(library, called, node.lineno)
        for node in ran
        if isinstance(node, ast.Call)
        and (called := _dotted(node.func))
        and isinstance(name := _stands_for(called, known), str)
        and (library := _drawn_from(name, node))
    ]
    draws.sort(key=lambda draw: draw.line)
    return Randomness(_seeds(ran, known), tuple(draws), own)


def _imported(tree: ast.Module) -> Names:
    names: Names = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.partition(".")[0]
                names[alias.asname or top] = alias.name if alias.asname else top
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for alias in node.names:
                names[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return names


def _bound(tree: ast.Module) -> Iterator[str]:
    """The names the cell gives a value in any scope: assigned, looped over, a parameter."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            yield node.id
        elif isinstance(node, ast.arg):
            yield node.arg


def _ran(tree: ast.Module, functions: Mapping[str, ast.stmt]) -> Iterator[ast.AST]:
    """The nodes the cell runs: its own statements, and the functions they lead to. One it
    only defines draws nothing, and its caller may seed."""
    left = dict(functions)
    pending: list[ast.AST] = [node for node in tree.body if node not in functions.values()]
    while pending:
        node = pending.pop()
        yield node
        pending.extend(ast.iter_child_nodes(node))
        if isinstance(node, ast.Name) and node.id in left:
            pending.append(left.pop(node.id))


def _dotted(node: ast.expr) -> str | None:
    """``a.b.c`` as written; None for a call on anything but a plain name."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    return ".".join([node.id, *reversed(parts)]) if isinstance(node, ast.Name) else None


def _stands_for(called: str, names: Names) -> str | tuple[str, ...]:
    """The library's name for what is called, or the libraries a function here seeds."""
    head, dot, rest = called.partition(".")
    meant = names.get(head, ())
    if isinstance(meant, str):
        return f"{meant}{dot}{rest}"
    return () if rest else meant


def _seeds(nodes: Iterable[ast.AST], names: Names) -> dict[str, str]:
    """The libraries the calls among *nodes* seed, each with the call that does."""
    seeds: dict[str, str] = {}
    for node in nodes:
        if isinstance(node, ast.Call) and (called := _dotted(node.func)):
            meant = _stands_for(called, names)
            for library in _SEEDS.get(meant, ()) if isinstance(meant, str) else meant:
                seeds.setdefault(library, called)
    return seeds


def _drawn_from(name: str, call: ast.Call) -> str | None:
    """The library whose own generator a call of *name* draws from."""
    module, _, function = name.rpartition(".")
    given = {keyword.arg: keyword.value for keyword in call.keywords}
    if module in ("numpy.random", "random") and function not in _NO_DRAW:
        return "numpy" if module == "numpy.random" else "random"
    if _TORCH_DRAWS.fullmatch(name) and "generator" not in given:
        return "torch"
    if name in _TENSORFLOW_DRAWS and "seed" not in given:
        return "tensorflow"
    # `**options` may hold one. A split in order draws nothing.
    if _SKLEARN_DRAWS.fullmatch(name) and not given.keys() & {"random_state", None}:
        shuffle = given.get("shuffle")
        in_order = isinstance(shuffle, ast.Constant) and shuffle.value is False
        return None if in_order else "numpy"
    return None
