"""Print each failed or errored test in a JUnit file, with its message and traceback.

diffcone's record step keeps pytest's output out of a job's log; the JUnit it writes
still has every failure. Usage: ``junit_failures.py <junit.xml> <tests-start-epoch>``.
A JUnit from before that start is an earlier run's (the record step restores one, and
a pytest that died wrote none over it), so it is named, not printed.
"""

from __future__ import annotations

import secrets
import sys
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

# Enough for a traceback; a log line count is not unlimited.
_MAX_CHARS = 8000


def _title(text: str) -> str:
    # A workflow command's value: these would end or alter the command.
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _started(root: ET.Element) -> float | None:
    """When the run that wrote *root* started, or None when it does not say."""
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    try:
        return min(datetime.fromisoformat(s.get("timestamp", "")).timestamp() for s in suites)
    except ValueError:
        return None


def main(path: str, tests_start: float) -> None:
    junit = Path(path)
    if not junit.is_file():
        print(f"No JUnit at {path}: the job failed before pytest wrote one.")
        return
    try:
        root = ET.parse(junit).getroot()
    except ET.ParseError as exc:
        print(f"The JUnit at {path} could not be read ({exc}); pytest may have died writing it.")
        return
    started = _started(root)
    if started is None or started < tests_start:
        print(f"The JUnit at {path} is not this run's: this run's pytest wrote none.")
        return
    print("Failures in the full run (diffcone's check re-runs them; its verdict has the misses):")
    # Test output may hold workflow commands (``::endgroup::``, ``::error::``).
    token = secrets.token_hex(16)
    for case in root.iter("testcase"):
        for outcome in case:
            if outcome.tag not in ("failure", "error"):
                continue
            name = f"{case.get('classname', '')}::{case.get('name', '')}"
            print(f"::group::{_title(f'{outcome.tag}: {name}')}")
            print(f"::stop-commands::{token}")
            print(outcome.get("message", ""))
            print((outcome.text or "")[-_MAX_CHARS:])
            print(f"::{token}::")
            print("::endgroup::")


if __name__ == "__main__":
    main(sys.argv[1], float(sys.argv[2]))
