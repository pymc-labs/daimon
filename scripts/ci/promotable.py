"""Whether main's tests and staging deploy let this commit's images go to production.

    promotable.py    reads `NEEDS` (`toJSON(needs)` of ci.yml's mark-promotable job)

The deploy no longer waits for the tests, so this is where a red test stops a commit. Each job
is named here: one that ci.yml no longer reports refuses the commit.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

#: Run for every commit. `tests-ran` also checks that each selected suite ran a test.
ALWAYS = ("changes", "conventions", "tests-ran")
#: Run when `changes` selects them.
SELECTED = (
    "lint",
    "shard-check",
    "pytest-db",
    "pytest-db-settled",
    "pytest-discord",
    "pytest-light",
    "pytest-light-settled",
    "pytest-notebook-host",
    "pytest-staging-config",
    "mux-standalone",
    "journeys-offline",
    "image-smoke",
    "migration-upgrade",
)


def refusals(needs: dict[str, Any]) -> list[str]:
    results = {name: job["result"] for name, job in needs.items()}
    selected = json.loads(needs.get("changes", {}).get("outputs", {}).get("jobs") or "null")
    if selected is None:
        return ["changes gave no list of jobs"]
    found = [
        f"{name} ended {results.get(name, 'missing')}"
        for name in ("deploy-staging", *ALWAYS, *SELECTED)
        if results.get(name) != "success"
        and not (name in SELECTED and name not in selected and results.get(name) == "skipped")
    ]
    if not needs.get("deploy-staging", {}).get("outputs", {}).get("images", "").strip():
        found.append("deploy-staging returned no images")
    return found


if __name__ == "__main__":
    found = refusals(json.loads(os.environ["NEEDS"]))
    for refusal in found:
        print(f"::error::Not promotable: {refusal}")
    sys.exit(1 if found else 0)
