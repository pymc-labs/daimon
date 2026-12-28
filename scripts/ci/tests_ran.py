"""Whether the test jobs this change selected succeeded and ran at least one test.

    tests_ran.py JUNIT_DIR     reads `NEEDS` (`toJSON(needs)` of the tests-ran job)

JUNIT_DIR holds the downloaded `<suite>[-shard-<n>]-junit` artifacts. The action extracts a
lone artifact directly into JUNIT_DIR. Each report must contain a test that ran.
A shard may be empty when another shard of its suite ran a test.
"""

from __future__ import annotations

import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plan

#: The jobs whose reports are not named after the plan's suites.
REPORTS = {job: {job} for job in ("mux-standalone", "image-smoke", "eval-sandbox-image")} | {
    "journeys-offline": {"journeys"}
}
_SHARD = re.compile(r"-shard-\d+$")


def ran(root: Path) -> tuple[Counter[str], list[str]]:
    """Return tests run per suite and errors from invalid or empty reports."""
    counts: Counter[str] = Counter()
    errors: list[str] = []
    for report in sorted(root.glob("*.xml")) + sorted(root.glob("*-junit/*.xml")):
        # A suite can upload its extra runs in the same artifact as its main run.
        name = (
            re.sub(r"-(browser|jail|unicode)$", "", report.stem)
            if report.parent == root
            else report.parent.name.removesuffix("-junit")
        )
        suite = _SHARD.sub("", name)
        suite = re.sub(r"^(staging-config|journeys)-.*", r"\1", suite)
        try:
            count = sum(
                int(found.get("tests", 0)) - int(found.get("skipped", 0))
                for found in ET.parse(report).getroot().iter("testsuite")
            )
        except (ET.ParseError, ValueError) as error:
            errors.append(f"invalid JUnit report {report.relative_to(root)}: {error}")
            continue
        if count <= 0 and not _SHARD.search(report.stem):
            errors.append(f"{report.relative_to(root)} ran no test")
        counts[suite] += count
    return counts, errors


def problems(needs: dict[str, Any], counts: Counter[str]) -> list[str]:
    changes = needs["changes"]
    if changes["result"] != "success":
        return [f"changes ended {changes['result']}, so nobody knows which tests were needed"]
    jobs = set(json.loads(changes["outputs"]["jobs"]))
    suites = set(json.loads(changes["outputs"]["suites"]))
    if "journeys" in suites:  # it always starts, and gates its own steps
        jobs.add("journeys-offline")
    found: list[str] = []
    for job in sorted(jobs & set(needs)):
        if needs[job]["result"] != "success":
            found.append(f"{job} was selected and ended {needs[job]['result']}")
            continue
        reports = REPORTS.get(job) or suites & set(plan.JOBS[job])
        found += [f"{r} was selected and ran no test" for r in sorted(reports) if counts[r] <= 0]
    return found


def main() -> int:
    needs = json.loads(os.environ["NEEDS"])
    counts, report_errors = ran(Path(sys.argv[1]))
    found = report_errors + problems(needs, counts)
    lines = [f"{suite}: {count}" for suite, count in sorted(counts.items())]
    total = sum(counts.values())
    if reused := needs["changes"].get("outputs", {}).get("reused"):
        lines.append(f"tests reused from {reused}")
    else:
        lines.append(f"{total} tests ran" if total or found else "no tests selected")
    print("\n".join(lines))
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as handle:
            handle.writelines(f"- {line}\n" for line in [*lines, *found])
    for problem in found:
        print(f"::error title=tests ran::{problem}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
