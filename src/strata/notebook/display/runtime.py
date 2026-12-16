"""Runtime helpers for notebook display side effects.

``harness.py`` and ``pool_worker.py`` load this file by path, not as a package,
so it must have no relative imports (they would break those loaders silently).
"""

from __future__ import annotations

import gc
import importlib.util
import itertools
import sys
import weakref
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import BuiltinFunctionType, FunctionType, ModuleType
from typing import Any

# ``plt.style.use("strata")``: a transparent background and neutral ink, so a chart
# reads on the notebook's light and dark themes alike.
STYLE_NAME = "strata"
STYLE_PATH = Path(__file__).with_name("strata.mplstyle")


@dataclass(frozen=True)
class Markdown:
    """Explicit markdown display wrapper for notebook cells."""

    text: str

    def _repr_markdown_(self) -> str:
        return self.text

    def __str__(self) -> str:
        return self.text


# Callers exclude these from mutation fingerprinting (``display`` accumulates
# captured values, so it "changes" every run) and clear them between batch cells.
DISPLAY_HELPER_NAMES = ("display", "Markdown")


class DisplayCapture:
    """Capture explicit display side effects during cell execution, in order."""

    def __init__(self) -> None:
        self._values: list[Any] = []
        # Figures the cell left open and did not show, shown after its last expression.
        self._open_figures: list[Any] = []

    def capture(self, value: Any) -> Any:
        """Record *value* as a visible display output and return it."""
        if value is not None:
            self._values.append(value)
        return value

    def display(self, value: Any) -> Any:
        """Notebook-visible display helper injected into cell globals."""
        self.capture(value)
        # Side-effecting, like IPython.display.display(); no separate value.
        return None

    def install(self, namespace: dict[str, Any]) -> None:
        """Inject display helpers into the execution namespace."""
        namespace.setdefault("display", self.display)
        namespace.setdefault("Markdown", Markdown)

    def resolve(self, last_expression_value: Any | None) -> list[Any]:
        """Return ordered visible outputs after one cell execution."""
        if last_expression_value is not None:
            self.capture(last_expression_value)
        shown = {id(value) for value in self._values}
        self._values.extend(fig for fig in self._open_figures if id(fig) not in shown)
        self._open_figures = []
        return list(self._values)

    @contextmanager
    def capture_side_effects(self):
        """Capture ``plt.show()`` and ``Figure.show()`` as display outputs.

        As Jupyter's inline backend does, a figure the cell made and did not show is
        shown once the cell ends (:meth:`resolve`). One its inputs brought (loaded from
        the store, or put back by :func:`reopen_figures`) is not the cell's to show then.

        Also registers the ``strata`` matplotlib style, and starts the cell from the
        process's first matplotlib settings. Imports nothing itself: each happens now
        if matplotlib is loaded, else when the cell imports it. Importing it for every
        cell costs time and, on a fresh install, prints matplotlib's font-cache notice
        into whichever cell ran first.
        """
        restore: list[tuple[Any, str, Any]] = []
        pyplot: list[Any] = []
        # Open before the cell's code ran (its inputs'): shown by plt.show(), but not
        # the cell's own to show when it ends.
        before: set[int] = set()
        shown: set[int] = set()

        def _show(figure: Any) -> None:
            if id(figure) not in shown:
                shown.add(id(figure))
                self.capture(figure)

        def _patch(plt: Any) -> None:
            figure_cls = getattr(sys.modules.get("matplotlib.figure"), "Figure", None)
            original_show = getattr(plt, "show", None)
            original_figure_show = getattr(figure_cls, "show", None) if figure_cls else None
            pyplot.append(plt)
            before.update(id(fig) for fig in _open_figures())

            def _patched_show(*_args: Any, **_kwargs: Any) -> None:
                for figure in _open_figures():
                    _show(figure)
                return None

            def _patched_figure_show(fig_self: Any, *_args: Any, **_kwargs: Any) -> None:
                _show(fig_self)
                return None

            # ``setattr`` bypasses static typing: the patched callables have looser
            # signatures than ``plt.show`` / ``Figure.show``.
            if callable(original_show):
                setattr(plt, "show", _patched_show)
                restore.append((plt, "show", original_show))
            if figure_cls is not None and callable(original_figure_show):
                setattr(figure_cls, "show", _patched_figure_show)
                restore.append((figure_cls, "show", original_figure_show))

        hooks: list[_AfterImport] = []
        for name, callback in (
            ("matplotlib", _start_from_baseline_rc),
            ("matplotlib.style", register_style),
            ("matplotlib.pyplot", _patch),
        ):
            if name in sys.modules:
                callback(sys.modules[name])
            else:
                hook = _AfterImport(name, callback)
                sys.meta_path.insert(0, hook)
                hooks.append(hook)

        try:
            yield
            if pyplot:  # a cell without pyplot made no figure through it
                self._open_figures = [
                    fig for fig in _open_figures() if id(fig) not in before | shown
                ]
        finally:
            for hook in hooks:
                if hook in sys.meta_path:
                    sys.meta_path.remove(hook)
            for owner, attr, original in reversed(restore):
                setattr(owner, attr, original)


def _open_figures() -> list[Any]:
    """The figures pyplot holds open, by number as ``plt.get_fignums()`` lists them,
    without making one current (``plt.figure(n)`` would)."""
    gcf = getattr(sys.modules.get("matplotlib._pylab_helpers"), "Gcf", None)
    if gcf is None:
        return []
    try:
        managers = sorted(gcf.get_all_fig_managers(), key=lambda manager: manager.num)
        return [manager.canvas.figure for manager in managers]
    except Exception:
        return []


# Figures close_figures() closed and nothing has put back; weak, so one nothing holds
# is not kept for it.
_closed: weakref.WeakSet[Any] = weakref.WeakSet()
# Objects reopen_figures() looks through for one, at most: a cell's inputs, not a heap.
_WALK_LIMIT = 100_000


def close_figures() -> None:
    """Close every figure pyplot holds, as Jupyter's inline backend does after a cell.

    For cells sharing a process (Run All's batch), once a cell's outputs are stored, so
    a figure stored while open still comes back open where it is loaded. Left open, it
    would be the next cell's current figure, and ``plt.plot`` there would draw on it.
    """
    plt = sys.modules.get("matplotlib.pyplot")
    if plt is None:
        return
    for figure in _open_figures():
        try:
            plt.close(figure)
            _closed.add(figure)
        except Exception:
            continue


def reopen_figures(values: Iterable[Any]) -> None:
    """Put back into pyplot each figure close_figures() closed that *values* (a cell's
    inputs) reach, as unpickling one stored open does (``Figure.__setstate__``): what
    the cell would have run alone. Before its inputs are fingerprinted, which this
    changes. Best effort: a figure not found is left closed, as before Run All closed it.
    """
    plt = sys.modules.get("matplotlib.pyplot")
    helpers = sys.modules.get("matplotlib._pylab_helpers")
    if not _closed or plt is None or helpers is None:
        return
    wanted = {id(figure): figure for figure in _closed}
    found: list[Any] = []
    seen: set[int] = set()
    try:
        for value in values:
            # Each input its own budget, so a large one does not hide the next.
            stack, walked = [value], 0
            while stack and wanted and walked < _WALK_LIMIT:
                item = stack.pop()
                if id(item) in seen:
                    continue
                seen.add(id(item))
                if id(item) in wanted:
                    found.append(wanted.pop(id(item)))
                # ``type()``, not ``isinstance``, which reads a lazy proxy's ``__class__``.
                # A function's globals are its cell's, not what this cell reads; an
                # object the collector does not track holds no figure.
                elif not issubclass(type(item), _NOT_WALKED):
                    if type(item).__name__ == "ndarray" and item.dtype.kind == "O":
                        refs = item.flat  # numpy's arrays are not the collector's
                    else:
                        refs = gc.get_referents(item)
                    # The budget counts every reference looked at, so a large object
                    # column costs no more than a small one.
                    for ref in itertools.islice(refs, _WALK_LIMIT - walked):
                        walked += 1
                        if _walked(ref):
                            stack.append(ref)
            if not wanted:
                break
    except Exception:
        pass  # what it found so far is still put back
    for figure in found:
        try:
            numbers = plt.get_fignums()
            manager = plt._get_backend_mod().new_figure_manager_given_figure(
                max(numbers) + 1 if numbers else 1, figure
            )
            helpers.Gcf._set_new_active_manager(manager)
            _closed.discard(figure)
        except Exception:
            continue


_NOT_WALKED = (type, ModuleType, FunctionType, BuiltinFunctionType)


def _walked(value: Any) -> bool:
    """Whether *value* can hold a figure: an object the collector tracks, or an object
    array (``plt.subplots(2, 2)``'s axes), which it does not."""
    return gc.is_tracked(value) or type(value).__name__ == "ndarray"


# matplotlib's settings as this process first had them. Cells that share a process
# (Run All's batch, a warm worker) each start from these, as a cell run alone does,
# so ``plt.style.use("strata")`` in one cell does not restyle the next one's figure.
_baseline_rc: dict[str, Any] | None = None


def _start_from_baseline_rc(mpl: Any) -> None:
    """Remember matplotlib's settings the first time, and put them back every later time.

    The backend is left alone, as ``matplotlib.rc_context`` leaves it: switching it
    would close the figures pyplot holds.
    """
    global _baseline_rc
    try:
        if _baseline_rc is None:
            baseline = dict(mpl.rcParams.copy())
            baseline.pop("backend", None)
            _baseline_rc = baseline
            return
        update_raw = getattr(mpl.rcParams, "_update_raw", None)
        if update_raw is not None:
            update_raw(_baseline_rc)
        else:
            dict.update(mpl.rcParams, _baseline_rc)
    except Exception:
        return


def register_style(style: Any) -> None:
    """Add the Strata style to matplotlib's library, so ``plt.style.use("strata")`` finds it.

    Registers it the way matplotlib loads its own styles. A matplotlib that cannot
    read the file simply has no ``strata`` style; the cell is not failed for it.
    """
    try:
        from matplotlib import rc_params_from_file

        params = rc_params_from_file(str(STYLE_PATH), use_default_template=False)
        style.library[STYLE_NAME] = params
        if STYLE_NAME not in style.available:
            style.available.append(STYLE_NAME)
            style.available.sort()
    except Exception:
        return


class _AfterImport:
    """A one-shot ``sys.meta_path`` finder that runs *callback* on *name* once it is imported."""

    def __init__(self, name: str, callback: Callable[[ModuleType], None]) -> None:
        self.name = name
        self.callback = callback

    def find_spec(self, fullname: str, path: Any = None, target: Any = None) -> ModuleSpec | None:
        if fullname != self.name:
            return None
        # Out of the way first, so the real lookup below does not find this finder again.
        if self in sys.meta_path:
            sys.meta_path.remove(self)
        spec = importlib.util.find_spec(fullname)
        loader = spec.loader if spec is not None else None
        if loader is None or not hasattr(loader, "exec_module"):
            return spec
        exec_module = loader.exec_module

        def _exec_then_callback(module: ModuleType) -> None:
            exec_module(module)
            self.callback(module)

        setattr(loader, "exec_module", _exec_then_callback)
        return spec
