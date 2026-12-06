"""Template pytest plugin for per-cell unit tests.

Named ``cell_test_conftest`` so the project's own pytest run does not load it;
the cell-test runner copies it to ``<rundir>/conftest.py``. The run dir also
holds ``inputs.json`` (the serializer's path, the input dir, a
``{var_name: {content_type, file}}`` map, a ``{name: local_path}`` map of
mounts and fetches and a ``{name: {uri, snapshot_id}}`` map of tables),
``cell_source.py``, the
user's tests staged as ``test_<cell>.py`` (so pytest rewrites their asserts),
and the ``results.json`` this plugin writes on session finish. ``inputs.json``
may name a ``work_dir``, relative to where pytest started, for the cell to run in.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

import pytest

_RUNDIR = Path(__file__).resolve().parent

# A run's ``strata`` is the server's client; a test run has none.
_NO_CLIENT = "NameError: name 'strata' is not defined"
# A ``strata.put`` handle read here (notebook_client.Artifact.to_arrow).
_NO_CLIENT_TO_READ = "has no strata client to read it with"
_NO_CLIENT_HINT = (
    "A cell's tests have no ambient `strata` client, so they cannot scan or read "
    "artifacts through the notebook's server. Do that in an upstream cell and test "
    "with its result here."
)


def _display_runtime() -> types.ModuleType | None:
    """The harness's display runtime, beside the serializer, so the cell runs as in a run:
    ``plt.style.use("strata")`` finds the style. Without it the cell still runs."""
    manifest = json.loads((_RUNDIR / "inputs.json").read_text())
    path = Path(manifest["serializer"]).parent / "display" / "runtime.py"
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location("_nb_display_runtime", path)
    if spec is None or spec.loader is None:
        return None
    runtime = importlib.util.module_from_spec(spec)
    sys.modules["_nb_display_runtime"] = runtime
    spec.loader.exec_module(runtime)
    return runtime


def _load_inputs() -> dict[str, object]:
    """Deserialize the upstream inputs here, in the notebook venv, never in the server."""
    manifest = json.loads((_RUNDIR / "inputs.json").read_text())
    spec = importlib.util.spec_from_file_location("_nb_serializer", manifest["serializer"])
    assert spec is not None and spec.loader is not None
    serializer = importlib.util.module_from_spec(spec)
    sys.modules["_nb_serializer"] = serializer
    spec.loader.exec_module(serializer)

    input_dir = Path(manifest["input_dir"])
    inputs: dict[str, object] = {}
    for name, item in manifest["inputs"].items():
        try:
            inputs[name] = serializer.deserialize_value(
                item["content_type"], input_dir / item["file"]
            )
        except Exception as exc:  # noqa: BLE001 - e.g. R-only; a test reading it fails on the name
            print(f"Input {name} was not loaded: {type(exc).__name__}: {exc}", file=sys.stderr)
    # Mounts and fetches are bound as ``Path`` objects, as in a run.
    for name, local_path in manifest.get("mounts", {}).items():
        inputs[name] = Path(local_path)
    # ``@table`` binds the URI and its snapshot id, as the harness does.
    for name, table in manifest.get("tables", {}).items():
        inputs[name] = table["uri"]
        inputs[f"{name}_snapshot"] = table["snapshot_id"]
    return inputs


class _Cell(types.SimpleNamespace):
    """The namespace, shown by its names: a failed test's message opens with the
    fixture's repr, and its values' reprs (a whole table) buried the assertion."""

    def __repr__(self) -> str:
        names = list(vars(self))
        more = f", ... ({len(names) - 10} more)" if len(names) > 10 else ""
        return f"<cell: {', '.join(names[:10])}{more}>"


@pytest.fixture(scope="session")
def cell():
    """The cell's executed namespace, attribute-accessible.

    The cell body runs once per test run. A failure in the cell source surfaces
    as a setup error on every test that requests ``cell``, not a collection error.
    """
    namespace: dict[str, object] = {}
    namespace.update(_load_inputs())

    cell_source = (_RUNDIR / "cell_source.py").read_text()
    work_dir = json.loads((_RUNDIR / "inputs.json").read_text()).get("work_dir")
    if work_dir:
        os.chdir(work_dir)
    runtime = _display_runtime()
    side_effects = (
        runtime.DisplayCapture().capture_side_effects() if runtime else contextlib.nullcontext()
    )
    try:
        with side_effects:
            exec(compile(cell_source, "cell_source.py", "exec"), namespace)  # noqa: S102
    except Exception as exc:  # noqa: BLE001 - any cell error → a readable setup error
        pytest.fail(f"Cell did not execute (cannot test it): {type(exc).__name__}: {exc}")

    # Hide exec machinery (__builtins__, dunders) from the cell namespace.
    public = {k: v for k, v in namespace.items() if not k.startswith("__")}
    return _Cell(**public)


# Per-test outcome accumulation: nodeid -> {phase: (outcome, longrepr_text)}.
_phase_reports: dict[str, dict[str, tuple[str, str]]] = {}


def pytest_runtest_logreport(report) -> None:  # noqa: ANN001 - pytest Report
    text = str(report.longrepr) if report.longrepr is not None else ""
    # ``report.longrepr`` is only the traceback; captured stdout/stderr live in
    # ``capstdout``/``capstderr``, so append them or a failing test's prints are lost.
    if report.failed:
        if report.capstdout:
            text = f"{text}\n\n--- Captured stdout ---\n{report.capstdout.rstrip()}"
        if report.capstderr:
            text = f"{text}\n\n--- Captured stderr ---\n{report.capstderr.rstrip()}"
        if _NO_CLIENT in text or _NO_CLIENT_TO_READ in text:
            text = f"{text}\n\n{_NO_CLIENT_HINT}"
    _phase_reports.setdefault(report.nodeid, {})[report.when] = (report.outcome, text)


def pytest_collectreport(report) -> None:  # noqa: ANN001 - pytest CollectReport
    """Record collection failures (e.g. a syntax error in the test file).

    A module that fails to import never produces a runtest report, so without
    this ``results.json`` would read as "no tests". Filed as a failed ``setup``
    phase so ``_final_outcome`` reports ``error``.
    """
    if report.failed:
        nodeid = report.nodeid or "<collection>"
        text = str(report.longrepr) if report.longrepr is not None else ""
        _phase_reports.setdefault(nodeid, {}).setdefault("setup", ("failed", text))


def _final_outcome(phases: dict[str, tuple[str, str]]) -> tuple[str, str]:
    """Collapse a test's setup/call/teardown phases into one outcome and message.

    Setup failure is error, a skip is skipped, call failure is failed, and a
    teardown failure on an otherwise-passing test is error.
    """
    setup_outcome, setup_text = phases.get("setup", ("passed", ""))
    call = phases.get("call")
    teardown_outcome, teardown_text = phases.get("teardown", ("passed", ""))

    if setup_outcome == "failed":
        return "error", setup_text
    if setup_outcome == "skipped" or (call is not None and call[0] == "skipped"):
        return "skipped", (call[1] if call else setup_text)
    if call is None:
        return "error", "test did not run"
    if call[0] == "failed":
        return "failed", call[1]
    if teardown_outcome == "failed":
        return "error", teardown_text
    return "passed", ""


def pytest_sessionfinish(session, exitstatus) -> None:  # noqa: ANN001, ARG001
    tests = []
    totals = {"passed": 0, "failed": 0, "error": 0, "skipped": 0}
    for nodeid, phases in _phase_reports.items():
        outcome, message = _final_outcome(phases)
        totals[outcome] = totals.get(outcome, 0) + 1
        tests.append(
            {
                "name": nodeid.split("::", 1)[-1],
                "nodeid": nodeid,
                "outcome": outcome,
                "message": message,
            }
        )

    (_RUNDIR / "results.json").write_text(
        json.dumps(
            {
                "passed": totals["passed"],
                "failed": totals["failed"],
                "errored": totals["error"],
                "skipped": totals["skipped"],
                "tests": tests,
            }
        )
    )
