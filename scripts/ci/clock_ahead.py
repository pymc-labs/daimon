"""Shift pytest's process clock and compare JUnit failures from two runs."""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

_clocks: list[Any] = []


def pytest_load_initial_conftests(early_config: object, parser: object, args: list[str]) -> None:
    """Start the clock before conftest files and test modules are imported."""
    import time_machine

    days = int(os.environ["CLOCK_AHEAD_DAYS"])
    if days < 1:
        raise ValueError("CLOCK_AHEAD_DAYS must be positive")
    clock = time_machine.travel(datetime.now(UTC) + timedelta(days=days), tick=True)
    clock.start()
    _clocks.append(clock)


def stop_clock() -> None:
    """Stop a shift started in this process (also useful to isolated tests)."""
    if _clocks:
        _clocks.pop().stop()


def failing_ids(report: Path) -> set[str]:
    """Read failed and errored pytest cases from a JUnit report."""
    root = ElementTree.parse(report).getroot()
    return {
        f"{case.get('file') or case.get('classname')}::{case.get('name')}"
        for case in root.iter("testcase")
        if case.find("failure") is not None or case.find("error") is not None
    }


def compare(real: Path, ahead: Path) -> int:
    today = failing_ids(real)
    future = failing_ids(ahead)
    new = sorted(future - today)
    lines = [
        "## Clock ahead",
        "",
        f"Real date: {len(today)} failing or erroring tests.",
        f"Shifted date: {len(future)} failing or erroring tests.",
        f"New on shifted date: {len(new)}.",
        "",
    ]
    if new:
        lines += ["Tests that pass today and fail with the clock ahead:", ""]
        lines += [f"- `{test_id}`" for test_id in new]
    else:
        lines += ["No new failures or errors with the clock ahead."]
    summary = "\n".join(lines) + "\n"
    print(summary)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a") as output:
            output.write(summary)
    return int(bool(new))


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "compare":
        raise SystemExit("usage: clock_ahead.py compare REAL_XML AHEAD_XML")
    raise SystemExit(compare(Path(sys.argv[2]), Path(sys.argv[3])))
