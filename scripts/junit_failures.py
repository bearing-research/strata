"""Print each failed or errored test in a JUnit file, with its message and traceback.

diffcone's record step keeps pytest's output out of a job's log; the JUnit it writes
still has every failure. Usage: ``junit_failures.py <junit.xml>``; a missing file prints
nothing (the job failed before the tests ran).
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

# Enough for a traceback; a log line count is not unlimited.
_MAX_CHARS = 8000


def main(path: str) -> None:
    junit = Path(path)
    if not junit.is_file():
        return
    for case in ET.parse(junit).iter("testcase"):
        for outcome in case:
            if outcome.tag not in ("failure", "error"):
                continue
            name = f"{case.get('classname', '')}::{case.get('name', '')}"
            print(f"::group::{outcome.tag}: {name}")
            print(outcome.get("message", ""))
            print((outcome.text or "")[-_MAX_CHARS:])
            print("::endgroup::")


if __name__ == "__main__":
    main(sys.argv[1])
