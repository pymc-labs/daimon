"""Whether main's tests and staging deploy let this commit's images go to production.

    promotable.py    reads `NEEDS` (`toJSON(needs)` of ci.yml's mark-promotable job)

The deploy no longer waits for the tests, so this is where a red test stops a commit. Every job
in that `needs` list has a say.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plan


def refusals(needs: dict[str, Any]) -> list[str]:
    selected = json.loads(needs["changes"].get("outputs", {}).get("jobs") or "null")
    if selected is None:
        return ["changes gave no list of jobs"]
    # Skipped is fine only for a job that the plan can select and did not.
    found = [
        f"{name} ended {job['result']}"
        for name, job in needs.items()
        if job["result"] != "success"
        and not (job["result"] == "skipped" and name in plan.JOBS and name not in selected)
    ]
    if not needs["deploy-staging"].get("outputs", {}).get("images", "").strip():
        found.append("deploy-staging returned no images")
    return found


if __name__ == "__main__":
    found = refusals(json.loads(os.environ["NEEDS"]))
    for refusal in found:
        print(f"::error::Not promotable: {refusal}")
    sys.exit(1 if found else 0)
