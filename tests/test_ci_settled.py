"""The pull-request summary reports the selected clean jobs' actual results."""

import json
import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.ci import plan

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml"
SETTLED = {
    "pytest-db-settled",
    "pytest-light-settled",
    "pytest-staging-config",
    "web",
    "mux-standalone",
    "door-standalone",
    "migration-upgrade",
    "docker-build",
    "shard-check",
}


def _jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text())["jobs"]


@pytest.mark.parametrize(
    ("selected_state", "extra_state", "changes_state", "bad_name"),
    [
        ("success", "success", "success", None),
        ("failure", "skipped", "success", "pytest-db-settled"),
        ("skipped", "skipped", "success", "pytest-db-settled"),
        ("success", "cancelled", "success", "pytest-light-settled"),
        ("success", "skipped", "failure", "changes"),
        ("success", "skipped", "missing-jobs", "changes"),
        ("success", "skipped", "success", None),
    ],
    ids=[
        "selected-pass",
        "selected-failure",
        "selected-skipped",
        "cancelled",
        "changes-failure",
        "missing-jobs-output",
        "unselected-skipped",
    ],
)
def test_settled_script_verdict(selected_state, extra_state, changes_state, bad_name):
    job = _jobs()["settled-tests"]
    script = job["steps"][0]["run"]
    match = re.fullmatch(r"\s*python3 - <<'PY'\n(.*)\nPY\n?", script, re.DOTALL)
    assert match, "run the exact Python heredoc from the workflow"
    needs = {name: {"result": "skipped"} for name in SETTLED}
    needs["changes"] = {
        "result": "success" if changes_state == "missing-jobs" else changes_state,
        "outputs": (
            {
                "jobs": json.dumps(
                    ["pytest-db-settled", "pytest-light-settled"]
                    if extra_state == "success"
                    else ["pytest-db-settled"]
                )
            }
            if changes_state == "success"
            else {}
        ),
    }
    needs["pytest-db-settled"]["result"] = selected_state
    needs["pytest-light-settled"]["result"] = extra_state
    result = subprocess.run(
        ["python3", "-c", match[1]],
        env={**os.environ, "NEEDS": json.dumps(needs)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert (result.returncode != 0) == (bad_name is not None), result.stderr
    if bad_name:
        assert f"::error::{bad_name}" in result.stdout


def test_settled_job_is_advisory_and_waits_for_clean_work():
    jobs = _jobs()
    # A single-string dependency must be compared as a job name, not a substring.
    jobs["synthetic-dependency"] = {"needs": "before-settled-tests-after"}
    settled = jobs["settled-tests"]
    assert set(settled["needs"]) == SETTLED | {"changes"}
    assert "always()" in settled["if"]
    assert "github.event_name == 'pull_request'" in settled["if"]
    assert settled["timeout-minutes"] == 5
    assert len(settled["steps"]) == 1
    assert settled["steps"][0]["if"] == "always()"
    for name, job in jobs.items():
        if name != "settled-tests":
            needs = job.get("needs", [])
            assert "settled-tests" not in ([needs] if isinstance(needs, str) else needs)
    for name in ("tests-ran", "mark-promotable"):
        assert {"pytest-db-settled", "pytest-light-settled"} <= set(jobs[name]["needs"])


def test_each_matrix_suite_belongs_to_one_job():
    owners: dict[str, set[str]] = {}
    for name, legs in plan.MATRICES.items():
        for leg in legs:
            owners.setdefault(str(leg["suite"]), set()).add(name)
    assert all(len(jobs) == 1 for jobs in owners.values()), owners
    assert {suite for suite, jobs in owners.items() if "pytest-db-settled" in jobs} == {
        "web",
        "recorded",
    }
    assert owners["simulated"] == {"pytest-db"}
    assert owners["slack"] == {"pytest-db"}
    assert owners["teams"] == {"pytest-db"}
    assert {suite for suite, jobs in owners.items() if "pytest-light-settled" in jobs} == {
        "mux",
    }
    assert owners["door"] == {"pytest-light"}
