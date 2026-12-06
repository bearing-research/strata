"""``scripts/junit_failures.py``: what a failed main CI job prints of its tests."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "junit_failures.py"

_JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest" timestamp="{stamp}">
<testcase classname="tests.test_x" name="test_ok"/>
<testcase classname="tests.test_x" name="test_bad%">
<failure message="assert 1 == 2">line one
::endgroup::
::error::not a real annotation</failure>
</testcase>
</testsuite></testsuites>
"""


def _run(path: Path, tests_start: float) -> str:
    done = subprocess.run(
        [sys.executable, str(_SCRIPT), str(path), str(tests_start)],
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout


def test_this_runs_failures_print_with_their_output_inert(tmp_path):
    junit = tmp_path / "baseline.xml"
    junit.write_text(_JUNIT.format(stamp="2026-12-05T10:00:05.000000+00:00"))

    out = _run(junit, 1796464800)  # 2026-12-05T10:00:00Z

    lines = out.splitlines()
    assert "::group::failure: tests.test_x::test_bad%25" in lines, out
    assert "test_ok" not in out
    start = next(i for i, line in enumerate(lines) if line.startswith("::stop-commands::"))
    token = lines[start].removeprefix("::stop-commands::")
    # The failure's own command lines sit between the stop and its resume.
    assert lines[start + 1 :] == [
        "assert 1 == 2",
        "line one",
        "::endgroup::",
        "::error::not a real annotation",
        f"::{token}::",
        "::endgroup::",
    ], out


def test_an_earlier_runs_junit_is_named_not_printed(tmp_path):
    junit = tmp_path / "baseline.xml"
    junit.write_text(_JUNIT.format(stamp="2026-12-04T10:00:00.000000+00:00"))

    out = _run(junit, 1796464800)

    assert "not this run's" in out
    assert "test_bad" not in out


def test_a_junit_cut_short_is_said_to_be(tmp_path):
    junit = tmp_path / "baseline.xml"
    junit.write_text(_JUNIT.format(stamp="2026-12-05T10:00:05+00:00")[:200])

    assert "could not be read" in _run(junit, 1796464800)


def test_no_junit_is_said_to_be(tmp_path):
    assert "No JUnit" in _run(tmp_path / "baseline.xml", 1796464800)
