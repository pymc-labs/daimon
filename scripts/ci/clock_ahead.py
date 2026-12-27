"""Shift pytest's process clock and compare JUnit failures from two runs."""

from __future__ import annotations

import json
import os
import runpy
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from xml.etree import ElementTree

_clocks: list[Any] = []

# These pytest jobs use fixed paths in ci.yml rather than plan.MATRICES.
EXTRA_LEGS: tuple[dict[str, str | int], ...] = (
    {"suite": "discord", "paths": "packages/adapters/discord", "shard": 0, "shards": 2},
    {"suite": "discord", "paths": "packages/adapters/discord", "shard": 1, "shards": 2},
    {"suite": "notebook-host", "paths": "apps/notebook-host", "shard": 0, "shards": 1},
)

# Python issues a short-lived credential under the shifted clock; another process checks it today.
NOT_JUDGED_MIXED_CLOCK: dict[str, str] = {
    (
        "apps.harness.tests.test_repository_git::"
        "test_real_git_clones_fetches_and_pushes_only_as_the_grant_allows"
    ): ("Git checks a Python-generated certificate against the real clock."),
    (
        "packages.core.tests.artifacts.test_azurite::"
        "test_private_upload_sas_read_headers_and_tamper_rejection"
    ): ("Azurite checks a Python-signed link's start time against the real clock."),
}


def legs() -> list[dict[str, str | int]]:
    """Use CI's suite paths and file shards, plus its separately declared pytest jobs."""
    matrices = cast(
        dict[str, list[dict[str, str | int]]],
        runpy.run_path(str(Path(__file__).with_name("plan.py")))["MATRICES"],
    )

    return [
        {
            "suite": leg["suite"],
            "paths": leg["paths"],
            "shard": leg.get("shard", 0),
            "shards": leg.get("shards", 1),
        }
        for matrix in matrices.values()
        for leg in matrix
    ] + [dict(leg) for leg in EXTRA_LEGS]


def write_matrix() -> None:
    matrix = json.dumps({"include": legs()}, separators=(",", ":"))
    if path := os.environ.get("GITHUB_OUTPUT"):
        with Path(path).open("a") as output:
            output.write(f"matrix={matrix}\n")
    else:
        print(matrix)


def pytest_load_initial_conftests(early_config: object, parser: object, args: list[str]) -> None:
    """Start the clock before conftest files and test modules are imported."""
    import time_machine

    days = int(os.environ.get("CLOCK_AHEAD_DAYS") or "30")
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
    cases = list(root.iter("testcase"))
    if not cases:
        raise ValueError(f"{report} contains no test cases")
    return {
        f"{case.get('classname')}::{case.get('name')}"
        for case in cases
        if case.find("failure") is not None or case.find("error") is not None
    }


def compare(real: Path, ahead: Path, suite: str) -> int:
    today = failing_ids(real)
    future = failing_ids(ahead)
    new = sorted((future - today) - NOT_JUDGED_MIXED_CLOCK.keys())
    not_judged = sorted(future & NOT_JUDGED_MIXED_CLOCK.keys())
    lines = [
        f"## Clock ahead: {suite}",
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
    if not_judged:
        lines += ["", "### Not judged: mixed clock", ""]
        lines += [f"- `{test_id}` — {NOT_JUDGED_MIXED_CLOCK[test_id]}" for test_id in not_judged]
    summary = "\n".join(lines) + "\n"
    print(summary)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a") as output:
            output.write(summary)
    return int(bool(new))


if __name__ == "__main__":
    if sys.argv[1:] == ["matrix"]:
        write_matrix()
    elif len(sys.argv) == 5 and sys.argv[1] == "compare":
        raise SystemExit(compare(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4]))
    else:
        raise SystemExit("usage: clock_ahead.py matrix | compare REAL_XML AHEAD_XML SUITE")
