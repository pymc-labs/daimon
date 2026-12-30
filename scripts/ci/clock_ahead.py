"""Shift pytest's process clock and compare JUnit failures from two runs."""

from __future__ import annotations

import json
import os
import runpy
import sys
from dataclasses import dataclass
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

# The light inventory leg selects a file already selected by the core clock leg.
CLOCK_COVERED_BY_CORE = frozenset({"rule-inventory"})


@dataclass(frozen=True)
class MixedClockCase:
    reason: str
    failure_text: tuple[str, ...]


# Python issues a short-lived credential under the shifted clock; another clock checks it today.
# Signatures are failure text observed in run 52156241954, never test IDs alone.
# The forwarder discards the TLS error, so any clone failure at that step gives the same text.
# Azurite gives every signed-link authentication failure the same reason phrase, and the test
# does not print the response body, so an expired link at that step gives the same text too.
NOT_JUDGED_MIXED_CLOCK: dict[str, MixedClockCase] = {
    (
        "apps.harness.tests.test_repository_git::"
        "test_real_git_clones_fetches_and_pushes_only_as_the_grant_allows"
    ): MixedClockCase(
        "The Python forwarder's OpenSSL checks its test certificate against the real OS clock.",
        (
            '\n>               await grant("turn-1", WRITE_TOKEN, "owner/name")\n',
            '\n>       assert (await asyncio.to_thread(prepare, work, payload))["failed"] == []\n',
            "\nE       AssertionError: assert ['owner/name'] == []\n",
        ),
    ),
    (
        "packages.core.tests.artifacts.test_azurite::"
        "test_private_upload_sas_read_headers_and_tamper_rejection"
    ): MixedClockCase(
        "Azurite checks a Python-signed link's start time against the real clock.",
        (
            "\n>           assert response.status_code == 200\n",
            "\nE           assert 403 == 200\n",
            "\nE            +  where 403 = <Response [403 Server failed to authenticate "
            "the request. Make sure the value of the Authorization header is formed "
            "correctly including the signature.]>.status_code\n",
        ),
    ),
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
        if leg["suite"] not in CLOCK_COVERED_BY_CORE
    ] + [dict(leg) for leg in EXTRA_LEGS]


def write_matrix() -> None:
    days_ahead()
    matrix = json.dumps({"include": legs()}, separators=(",", ":"))
    if path := os.environ.get("GITHUB_OUTPUT"):
        with Path(path).open("a") as output:
            output.write(f"matrix={matrix}\n")
    else:
        print(matrix)


def days_ahead() -> int:
    days = int(os.environ.get("CLOCK_AHEAD_DAYS") or "30")
    if days < 1:
        raise ValueError("CLOCK_AHEAD_DAYS must be positive")
    return days


def pytest_load_initial_conftests(early_config: object, parser: object, args: list[str]) -> None:
    """Start the clock before conftest files and test modules are imported."""
    import time_machine

    clock = time_machine.travel(datetime.now(UTC) + timedelta(days=days_ahead()), tick=True)
    clock.start()
    _clocks.append(clock)


def stop_clock() -> None:
    """Stop a shift started in this process (also useful to isolated tests)."""
    if _clocks:
        _clocks.pop().stop()


def failed_cases(report: Path) -> dict[str, list[tuple[str, str]]]:
    """Read each failure's kind and text, retaining duplicate JUnit IDs."""
    root = ElementTree.parse(report).getroot()
    cases = list(root.iter("testcase"))
    if not cases:
        raise ValueError(f"{report} contains no test cases")
    failed: dict[str, list[tuple[str, str]]] = {}
    for case in cases:
        test_id = f"{case.get('classname')}::{case.get('name')}"
        for kind in ("failure", "error"):
            for outcome in case.findall(kind):
                failed.setdefault(test_id, []).append((kind, outcome.text or ""))
    return failed


def failing_ids(report: Path) -> set[str]:
    """Read failed and errored pytest IDs from a JUnit report."""
    return set(failed_cases(report))


def report_timestamp(report: Path) -> datetime:
    """Read the pytest suite's start time, treating a zone-free CI timestamp as UTC."""
    suites = list(ElementTree.parse(report).getroot().iter("testsuite"))
    if len(suites) != 1 or not (value := suites[0].get("timestamp")):
        raise ValueError(f"{report} must contain one timestamped test suite")
    timestamp = datetime.fromisoformat(value)
    return timestamp.replace(tzinfo=UTC) if timestamp.tzinfo is None else timestamp.astimezone(UTC)


def compare(real: Path, ahead: Path, suite: str) -> int:
    days = days_ahead()
    observed_shift = report_timestamp(ahead) - report_timestamp(real)
    # The shifted run starts after the real one, so the gap is the asked days plus that run's time.
    clock_ok = -timedelta(minutes=5) <= observed_shift - timedelta(days=days) <= timedelta(hours=1)
    today = failed_cases(real)
    future = failed_cases(ahead)
    shifted_only = future.keys() - today.keys()
    not_judged = sorted(
        test_id
        for test_id in shifted_only & NOT_JUDGED_MIXED_CLOCK.keys()
        if all(
            kind == "failure"
            and all(part in failure_text for part in NOT_JUDGED_MIXED_CLOCK[test_id].failure_text)
            for kind, failure_text in future[test_id]
        )
    )
    new = sorted(shifted_only - set(not_judged))
    lines = [
        f"## Clock ahead: {suite}",
        "",
        f"Real date: {len(today)} failing or erroring tests.",
        f"Shifted date: {len(future)} failing or erroring tests.",
        f"New on shifted date: {len(new)}.",
        f"Clock shift: {observed_shift.total_seconds() / 86400:.2f} days; asked for {days} days.",
        "",
    ]
    if not clock_ok:
        lines += ["Clock shift outside the allowed window (5 minutes under to 1 hour over).", ""]
    if new:
        lines += ["Tests that pass today and fail with the clock ahead:", ""]
        lines += [f"- `{test_id}`" for test_id in new]
    elif clock_ok:
        lines += ["No new failures or errors with the clock ahead."]
    else:
        lines += ["No new failure or error IDs in these reports."]
    if not_judged:
        lines += ["", "### Not judged: mixed clock", ""]
        lines += [
            f"- `{test_id}` — {NOT_JUDGED_MIXED_CLOCK[test_id].reason}" for test_id in not_judged
        ]
    summary = "\n".join(lines) + "\n"
    print(summary)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(path).open("a") as output:
            output.write(summary)
    return int(bool(new) or not clock_ok)


if __name__ == "__main__":
    if sys.argv[1:] == ["matrix"]:
        write_matrix()
    elif len(sys.argv) == 5 and sys.argv[1] == "compare":
        raise SystemExit(compare(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4]))
    else:
        raise SystemExit("usage: clock_ahead.py matrix | compare REAL_XML AHEAD_XML SUITE")
