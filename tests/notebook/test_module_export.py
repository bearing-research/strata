"""Tests for notebook module-export planning.

The planner slices a cell to imports, defs, classes and literal constants so
downstream cells can import them, and blocks export when the slice is not
self-contained.
"""

import pytest

from strata.notebook.module_export import build_module_export_plan, runtime_binding_names

# Pure module cells: no drops, exactly the pre-slicing behavior.


def test_literal_int_assignment_is_exportable() -> None:
    plan = build_module_export_plan("STEP_SIZE = 5")
    assert plan.is_exportable is True
    assert plan.exported_symbols["STEP_SIZE"].kind == "constant"
    assert plan.sliced is False


def test_literal_float_string_bool_none_are_exportable() -> None:
    plan = build_module_export_plan("RATE = 0.5\nLABEL = 'prod'\nDEBUG = True\nFALLBACK = None")
    assert plan.is_exportable is True
    assert set(plan.exported_symbols) == {"RATE", "LABEL", "DEBUG", "FALLBACK"}
    assert plan.sliced is False


def test_negative_literal_is_exportable() -> None:
    plan = build_module_export_plan("OFFSET = -1\nBITS = ~0")
    assert plan.is_exportable is True
    assert set(plan.exported_symbols) == {"OFFSET", "BITS"}


def test_literal_container_is_exportable() -> None:
    plan = build_module_export_plan(
        """
CLASSES = ["cat", "dog", "fish"]
CONFIG = {"lr": 1e-3, "batch": 32, "shuffle": True}
DIMS = (128, 128)
""".strip()
    )
    assert plan.is_exportable is True
    assert set(plan.exported_symbols) == {"CLASSES", "CONFIG", "DIMS"}


def test_literal_constants_coexist_with_defs_and_classes() -> None:
    plan = build_module_export_plan(
        """
import math

RATE = 0.5
CLASSES = ("a", "b")

def scale(x):
    return x * RATE

class Config:
    debug = True
""".strip()
    )
    assert plan.is_exportable is True
    assert plan.exported_symbols["RATE"].kind == "constant"
    assert plan.exported_symbols["CLASSES"].kind == "constant"
    assert plan.exported_symbols["scale"].kind == "function"
    assert plan.exported_symbols["Config"].kind == "class"
    assert plan.sliced is False


def test_annotated_literal_assignment_is_exportable() -> None:
    plan = build_module_export_plan("STEP_SIZE: float = 0.5")
    assert plan.is_exportable is True
    assert plan.exported_symbols["STEP_SIZE"].kind == "constant"


def test_annotated_assignment_beside_def_is_exportable() -> None:
    # Python 3.14 symtable adds ``__conditional_annotations__`` to these scopes.
    plan = build_module_export_plan("def f():\n    return 1\n\nCACHE: dict | None = None\n")
    assert plan.unsupported_reasons == []
    assert plan.is_exportable is True
    assert set(plan.exported_symbols) == {"f", "CACHE"}


def test_class_with_conditional_annotation_is_exportable() -> None:
    plan = build_module_export_plan(
        "class C:\n    if True:\n        x: int = 1\n    def m(self):\n        return 1\n"
    )
    assert plan.unsupported_reasons == []
    assert plan.is_exportable is True


def test_tuple_unpacking_of_literals_is_exportable() -> None:
    plan = build_module_export_plan("MIN, MAX = 0, 100")
    assert plan.is_exportable is True
    assert set(plan.exported_symbols) == {"MIN", "MAX"}


def test_pure_cell_keeps_original_source_bytes() -> None:
    """Pure cells round-trip verbatim, without ast.unparse reformatting."""
    src = "import math\n\ndef pi():\n    # the ratio\n    return math.pi\n"
    plan = build_module_export_plan(src)
    assert plan.is_exportable is True
    assert plan.module_source == src
    assert plan.sliced is False


# Sliced cells: runtime statements coexist with shareable defs/classes. The def
# exports while the runtime statement flows through the regular artifact path.


def test_runtime_statement_alongside_self_contained_def_is_exportable() -> None:
    """A setup line beside a self-contained def: the def exports, the setup line is dropped."""
    plan = build_module_export_plan(
        """
df = load_data()

def double(x):
    return x * 2
""".strip()
    )
    assert plan.is_exportable is True
    assert plan.sliced is True
    assert "double" in plan.exported_symbols
    assert plan.exported_symbols["double"].kind == "function"
    # The runtime line is dropped, not exported as a "constant".
    assert "df" not in plan.exported_symbols


def test_runtime_statement_alongside_def_using_literal_const_is_exportable() -> None:
    """A def closing over a literal-const sibling exports; the constant is in the slice."""
    plan = build_module_export_plan(
        """
df = load_data()
THRESHOLD = 0.8

def is_outlier(x):
    return x > THRESHOLD
""".strip()
    )
    assert plan.is_exportable is True
    assert "is_outlier" in plan.exported_symbols
    assert "THRESHOLD" in plan.exported_symbols
    assert "df" not in plan.exported_symbols


def test_def_with_unresolved_free_var_blocks_export() -> None:
    """A def referencing a runtime-only name would NameError at call time; the error names it."""
    plan = build_module_export_plan(
        """
x = compute()

def add(y):
    return x + y
""".strip()
    )
    assert plan.is_exportable is False
    # Specific error pinpoints the failing symbol and the unresolved var.
    assert "function `add`" in plan.format_error()
    assert "x" in plan.format_error()
    # `add` is blocking: it would break the moment downstream calls it.
    assert "add" in plan.blocking_symbols
    # Not in exported_symbols since it can't be safely shared.
    assert "add" not in plan.exported_symbols


def test_class_with_unresolved_base_blocks_export() -> None:
    """An unresolved base class would make the synthetic module's import itself raise."""
    plan = build_module_export_plan(
        """
Parent = build_parent()

class Child(Parent):
    pass
""".strip()
    )
    assert plan.is_exportable is False
    assert "Parent" in plan.format_error()
    assert "Child" in plan.blocking_symbols


def test_decorator_resolved_in_slice_is_exportable() -> None:
    plan = build_module_export_plan(
        """
from functools import lru_cache

df = load_data()

@lru_cache(maxsize=8)
def compute(n):
    return n * n
""".strip()
    )
    assert plan.is_exportable is True
    assert "compute" in plan.exported_symbols


REGISTRY = """
from functools import partial, singledispatch

class Row:
    size = 3

@singledispatch
def flow(x):
    return x

def there(x):
    return x

def back(x):
    return x
"""


@pytest.mark.parametrize(
    "code",
    [
        "flow.defvjp(there, back)",
        "flow.defvjp(there, partial(back, 2))",
        "flow.register(int, func=back)",
        "flow.register(Row, back)",
    ],
)
def test_what_a_cell_registers_on_its_function_stays_in_the_slice(code) -> None:
    plan = build_module_export_plan(f"{REGISTRY}\n{code}\nvalues = load()\n")
    assert plan.is_exportable
    assert code in plan.module_source


@pytest.mark.parametrize(
    "code",
    [
        # The cell's own work: it must not run again in each consumer.
        "flow.delay(3)",
        "flow.remote(back)",
        "partial.register(back)",
        # What the cell computed, by its name, a builtin's or an attribute.
        "flow.register(int, values)",
        "flow.register(input, back)",
        "flow.table = values\nflow.register(int, flow.table)",
    ],
)
def test_what_a_cell_runs_or_computes_stays_out_of_the_slice(code) -> None:
    plan = build_module_export_plan(f"values = input = load()\n{REGISTRY}\n{code}\n")
    assert plan.is_exportable
    assert code.splitlines()[-1] not in plan.module_source


def test_a_registration_calls_nothing_that_reads_a_changed_constant() -> None:
    source = f"{REGISTRY}\nseen = {{}}\ndef note(x):\n    return seen\n"
    source += "flow.register(int, note)\nseen['a'] = 1\n"
    plan = build_module_export_plan(source, injectable=frozenset({"seen"}))
    assert plan.is_exportable
    assert "flow.register(int, note)" in plan.module_source
    assert plan.injected_inputs == {"seen"}


def test_decorator_unresolved_blocks_export() -> None:
    plan = build_module_export_plan(
        """
my_decorator = make_decorator()

@my_decorator
def f():
    return 1
""".strip()
    )
    assert plan.is_exportable is False
    # ``my_decorator`` is referenced at module load, so it surfaces in the
    # top-level reasons.
    assert "my_decorator" in plan.format_error()


def test_def_using_builtin_is_exportable() -> None:
    plan = build_module_export_plan(
        """
df = load_data()

def count(items):
    return len(items)
""".strip()
    )
    assert plan.is_exportable is True
    assert "count" in plan.exported_symbols


def test_def_with_inner_closure_over_parameter_is_exportable() -> None:
    """A nested lambda closing over the outer parameter is free, not an unbound global."""
    plan = build_module_export_plan(
        """
def sort_by_score(items):
    return sorted(items, key=lambda i: items[i]["score"])
""".strip()
    )
    assert plan.is_exportable is True
    assert "sort_by_score" in plan.exported_symbols


def test_control_flow_alongside_self_contained_def_is_exportable() -> None:
    """Module-scope control flow is dropped; a def that does not depend on it still exports."""
    plan = build_module_export_plan(
        """
if True:
    x = 1

def add(y):
    return y + 1
""".strip()
    )
    assert plan.is_exportable is True
    assert "add" in plan.exported_symbols
    assert plan.sliced is True


def test_def_referencing_control_flow_assigned_name_blocks() -> None:
    plan = build_module_export_plan(
        """
if some_cond():
    state = make_state()

def use():
    return state.value
""".strip()
    )
    assert plan.is_exportable is False
    assert "state" in plan.format_error()


# Hard blockers: not even slicing makes these safe.


def test_top_level_lambda_assignment_is_blocking() -> None:
    """Lambda assignments are dropped from the slice and flagged as blocking."""
    plan = build_module_export_plan("add = lambda y: y + 1")
    assert plan.is_exportable is False
    assert "top-level lambdas are not shareable across cells" in plan.format_error()
    assert "add" in plan.blocking_symbols


def test_kept_def_rebound_at_runtime_blocks_export() -> None:
    """f = wrap(f) after def f would make the slice's bare f diverge from runtime."""
    plan = build_module_export_plan(
        """
def f():
    return 1

f = wrap(f)
""".strip()
    )
    assert plan.is_exportable is False
    assert "diverge" in plan.format_error()
    assert "f" in plan.blocking_symbols
    assert "f" not in plan.exported_symbols


def test_kept_constant_rebound_at_runtime_blocks_export() -> None:
    """A literal const reassigned at runtime would snapshot the wrong value in the slice."""
    plan = build_module_export_plan(
        """
THRESHOLD = 0.5
THRESHOLD = compute_threshold()

def is_outlier(x):
    return x > THRESHOLD
""".strip()
    )
    assert plan.is_exportable is False
    assert "diverge" in plan.format_error()


def test_a_rebound_constant_is_hydrated_where_the_caller_can() -> None:
    source = """
best, start = None, 0
start = resume()

class Net:
    pass

def is_done(epoch):
    return epoch > start
""".strip()
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert plan.is_exportable, plan.format_error()
    assert plan.injected_inputs == {"start"}
    assert "start = " not in plan.module_source
    assert set(plan.exported_symbols) == {"Net", "is_done"}


def test_a_rebound_constant_hides_no_later_binding() -> None:
    """The slice's ``x = 5`` is not what the cell ended with."""
    source = "x = 5\nx, y = 0, 0\ny = f()\ndef g():\n    return x"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert plan.injected_inputs == {"x"}
    assert "x = 5" not in plan.module_source


@pytest.mark.parametrize(
    "code",
    [
        "def f(x=n):\n    return x",
        "class f:\n    rate = n",
        "class f:\n    def m(self, x=n):\n        return x",
        "class f:\n    class Inner:\n        rate = n",
        "def deco(g):\n    g.n = n\n    return g\n@deco\ndef f():\n    return 1",
        "def rate():\n    return n\ndef two():\n    return rate()\ndef f(x=two()):\n    return x",
        "def f(x=sum(n for _ in 'ab')):\n    return x",
    ],
)
def test_code_that_read_a_constant_before_it_was_rebound_blocks_export(code) -> None:
    source = f"n = 1\n{code}\nn = g()"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert "f" in plan.blocking_symbols
    assert "reassigns or changes: n" in plan.format_error()


@pytest.mark.parametrize(
    "code",
    [
        "for i in range(3):\n    x[i] = 1",
        "del x['a']",
        "x['a'].append(1)",
        "fill(x)",
        "lib.fill(into=x)",
        "y = x\ny.append(1)",
        "def add():\n    x.append(1)\nadd()",
    ],
)
def test_a_constant_changed_in_place_is_hydrated(code) -> None:
    source = f"x = {{'a': []}}\n{code}\ndef f():\n    return x"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert plan.is_exportable, plan.format_error()
    assert plan.injected_inputs == {"x"}
    assert "x = {" not in plan.module_source


@pytest.mark.parametrize(
    "source",
    [
        "x = [1]\nprint(len(x), x[0])\ndef f():\n    return x",
        "x = 5\ng(x)\ndef f():\n    return x",
        "x = {}\ndef g(n):\n    x = {}\n    x[n] = 1\ng(1)\ndef f(o=x):\n    return x",
        "x = {}\ndef g(x):\n    x[1] = 1\ng({})\ndef f():\n    return x",
        # Hydrated, ``x`` would hold ``f`` twice: the decorator runs again as the slice loads.
        "x = []\ndef keep(g):\n    x.append(g)\n    return g\n@keep\ndef f():\n    return x\ng(x)",
    ],
)
def test_a_constant_that_is_only_read_stays_in_the_slice(source) -> None:
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert plan.is_exportable, plan.format_error()
    assert plan.exported_symbols["x"].kind == "constant"


def test_a_default_may_read_what_shares_a_line_with_a_changed_constant() -> None:
    source = "log, size = [], 5\nlog.append(1)\ndef f(n=size):\n    return n"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert plan.is_exportable, plan.format_error()
    assert plan.injected_inputs == {"size"}


def test_code_the_compiler_refuses_is_reported_not_raised() -> None:
    source = "x = []\nshow(x)\ndef f(a, a):\n    return 1"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert "did not re-parse" in plan.format_error()


def test_code_that_reads_a_constant_changed_in_place_as_it_loads_blocks_export() -> None:
    source = "x = {}\nclass f:\n    count = len(x)\nx['a'] = 1"
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert "f" in plan.blocking_symbols
    assert "reassigns or changes: x" in plan.format_error()


@pytest.mark.parametrize(
    "source",
    ["f = None\ndef f():\n    return 1\nf = wrap(f)", "f = None\nimport f\nf = wrap(f)"],
)
def test_a_def_or_import_rebound_after_a_constant_still_blocks_export(source) -> None:
    plan = build_module_export_plan(source, injectable=runtime_binding_names(source))
    assert "diverge" in plan.format_error()


def test_augmented_assignment_to_kept_name_blocks_export() -> None:
    """x = 1; x += 1: the slice's x is 1 but the cell's is 2."""
    plan = build_module_export_plan("x = 1\nx += 1")
    assert plan.is_exportable is False


# Cells with pure runtime: nothing to share, no error.


def test_runtime_only_cell_has_empty_slice_and_no_error() -> None:
    """A runtime-only cell exports nothing, and that is not an error."""
    plan = build_module_export_plan("STEP = some_fn()")
    assert plan.is_exportable is True
    assert plan.module_source == ""
    assert plan.exported_symbols == {}
    assert plan.sliced is True


def test_nested_non_literal_in_container_drops_silently() -> None:
    plan = build_module_export_plan("ITEMS = [1, 2, x]")
    assert plan.is_exportable is True
    assert plan.exported_symbols == {}
    assert plan.sliced is True


def test_annotated_without_value_drops_silently() -> None:
    plan = build_module_export_plan("x: int")
    assert plan.is_exportable is True
    assert plan.exported_symbols == {}


# Single-cell scope limits: the slicer treats each cell as an island (the
# documented contract). If module export ever composes across cells, revisit
# these first.


def test_def_referencing_cross_cell_import_blocks_export() -> None:
    """Limitation: an import in another cell does not count; the def's own cell needs it."""
    plan = build_module_export_plan(
        """
def pi():
    return math.pi
""".strip()
    )
    assert plan.is_exportable is False
    assert "math" in plan.format_error()
    assert "pi" in plan.blocking_symbols


def test_def_referencing_cross_cell_helper_blocks_export() -> None:
    """Limitation: the slice comes from this cell only, with no composition across cells."""
    plan = build_module_export_plan(
        """
def use_helper(x):
    return helper(x) + 1
""".strip()
    )
    assert plan.is_exportable is False
    assert "helper" in plan.format_error()
    assert "use_helper" in plan.blocking_symbols


def test_annotation_reference_blocks_without_future_import() -> None:
    """Unbound annotation references block on every Python version.

    Before 3.14 they NameError at def time; on 3.14+ (PEP 749) the deferred
    __annotations__ access still NameErrors.
    """
    plan = build_module_export_plan(
        """
def transform(x: Df) -> Df:
    return x
""".strip()
    )
    assert plan.is_exportable is False
    assert "Df" in plan.format_error()


def test_future_annotations_relaxes_annotation_check() -> None:
    """With PEP 563 annotations stringified, an unbound annotation name does not block.

    Otherwise cross-cell types would force duplicate imports just for type names.
    """
    plan = build_module_export_plan(
        """
from __future__ import annotations

def transform(x: Df) -> Df:
    return x
""".strip()
    )
    assert plan.is_exportable is True
    assert "transform" in plan.exported_symbols


def test_sliced_source_loses_comments_in_synthetic_module() -> None:
    """Limitation: a sliced cell loses its comments; a pure cell keeps its bytes."""
    plan = build_module_export_plan(
        """
df = load()  # runtime setup, will be dropped

def helper(x):
    # this comment is lost in the slice
    return x + 1
""".strip()
    )
    assert plan.is_exportable is True
    assert plan.sliced is True
    assert "this comment is lost" not in plan.module_source
    # The function still exports; comments are cosmetic.
    assert "helper" in plan.exported_symbols


def test_star_import_is_blocked() -> None:
    """Limitation: a star import binds names the slicer cannot enumerate, so export is refused."""
    plan = build_module_export_plan(
        """
from math import *

def circle(r):
    return pi * r * r
""".strip()
    )
    assert plan.is_exportable is False
    assert "star imports are not supported" in plan.format_error()


# --- injectable upstream names (runtime-hydrated module export) --------------


def test_injectable_upstream_name_unblocks_and_records_injection() -> None:
    """An upstream name that is injectable unblocks export and is recorded for hydration."""
    src = "def add(y):\n    return x + y"
    assert build_module_export_plan(src).is_exportable is False  # baseline blocks
    plan = build_module_export_plan(src, injectable=frozenset({"x"}))
    assert plan.is_exportable is True
    assert "add" in plan.exported_symbols
    assert "add" not in plan.blocking_symbols
    assert plan.injected_inputs == {"x"}


def test_injectable_only_covers_named_upstreams() -> None:
    """An injectable name does not unblock a def that also references an unknown name."""
    src = "def add(y):\n    return x + y + z"
    plan = build_module_export_plan(src, injectable=frozenset({"x"}))
    assert plan.is_exportable is False
    assert "z" in plan.format_error()
    assert "`x`" not in plan.format_error()
    assert "add" in plan.blocking_symbols


def test_injectable_module_load_default_unblocks() -> None:
    """A default value referencing an upstream name (evaluated at load) is injectable too."""
    src = "def add(y, base=BASE):\n    return base + y"
    assert build_module_export_plan(src).is_exportable is False
    plan = build_module_export_plan(src, injectable=frozenset({"BASE"}))
    assert plan.is_exportable is True
    assert "BASE" in plan.injected_inputs


def test_injectable_class_base_unblocks() -> None:
    src = "class Child(Parent):\n    pass"
    plan = build_module_export_plan(src, injectable=frozenset({"Parent"}))
    assert plan.is_exportable is True
    assert "Parent" in plan.injected_inputs
    assert "Child" in plan.exported_symbols


def test_injectable_ignored_when_name_already_bound_in_slice() -> None:
    """A literal bound in-cell is not recorded for hydration even when passed as injectable."""
    src = "x = 1\n\ndef add(y):\n    return x + y"
    plan = build_module_export_plan(src, injectable=frozenset({"x"}))
    assert plan.is_exportable is True
    assert plan.injected_inputs == set()


def test_no_injectable_arg_is_backward_compatible() -> None:
    plan = build_module_export_plan("def add(y):\n    return x + y")
    assert plan.is_exportable is False
    assert plan.injected_inputs == set()


# --- same-cell runtime bindings ---


def test_runtime_binding_names_identifies_dropped_assignments() -> None:
    from strata.notebook.module_export import runtime_binding_names

    src = "import os\nCONST = 5\nx = compute()\nfor i in range(3):\n    y = i\n\ndef f():\n    pass"
    names = runtime_binding_names(src)
    assert "x" in names and "y" in names  # runtime bindings the slicer drops
    assert "os" not in names  # import: kept
    assert "CONST" not in names  # literal constant: kept
    assert "f" not in names  # def: kept


def test_same_cell_runtime_binding_is_injectable() -> None:
    from strata.notebook.module_export import runtime_binding_names

    src = "data = list(range(5))\n\ndef total(e):\n    return sum(data) + e"
    plan = build_module_export_plan(src, injectable=runtime_binding_names(src))
    assert plan.is_exportable is True
    assert "total" in plan.exported_symbols
    assert plan.injected_inputs == {"data"}
