"""scripts/ci/tested_tree.py: when main reuses the tests of the pull request it came from."""

import json
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts.ci import plan, tested_tree, tests_ran

_NOW = datetime(2026, 1, 2, 12, tzinfo=UTC)
_CI: dict[str, Any] = yaml.safe_load(
    (Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml").read_text()
)["jobs"]


def _job(name: str, conclusion: str | None, at: str = "2026-01-02T11:00:00Z") -> dict[str, Any]:
    return {"name": name, "conclusion": conclusion, "completed_at": at}


_JOBS = [
    _job("changes", "success"),
    _job("pytest-core (0/2)", "success"),
    _job("web", "skipped"),
    _job("tests-ran", "success"),
]
_RUN = tested_tree.PullRequestRun(
    url="https://github.test/runs/7",
    fork=False,
    conclusion="success",
    jobs=_JOBS,
    tree="t1",
    base="main1",
    # Staging's deploy may be running or red: it says nothing about the tests.
    base_jobs=[
        *_JOBS,
        _job("Deploy to GCP (staging) / Deploy to GCP (staging)", None),
        _job("mark-promotable", "failure"),
    ],
)
_NO_VERDICT = _JOBS[:-1]


@pytest.mark.parametrize(
    ("change", "changed", "reason"),
    [
        ({}, ["packages/core/daimon/core/x.py"], ""),
        ({"fork": True}, [], "from a fork"),
        ({"tree": "t2"}, [], "other files"),
        ({"conclusion": None}, [], "did not pass completely"),
        ({"conclusion": "cancelled"}, [], "did not pass completely"),
        ({"jobs": [_job("lint", "failure"), *_JOBS]}, [], "did not pass completely"),
        ({"jobs": [_job("lint", None), *_JOBS]}, [], "did not pass completely"),
        # A second job of one name does not hide the first.
        ({"jobs": [_job("web", "failure"), *_JOBS]}, [], "did not pass completely"),
        ({"jobs": _NO_VERDICT}, [], "did not pass completely"),
        ({"jobs": [*_NO_VERDICT, _job("tests-ran", "skipped")]}, [], "did not pass completely"),
        # One result kept from an earlier attempt.
        ({"jobs": [*_JOBS, _job("lint", "success", "2026-01-01T12:00:00Z")]}, [], "too old"),
        ({"base_jobs": [_job("lint", "failure"), *_JOBS]}, [], "commit before it"),
        ({"base_jobs": [_job("lint", None), *_JOBS]}, [], "commit before it"),
        ({"base_jobs": _NO_VERDICT}, [], "commit before it"),
        ({}, ["README.md", ".github/actions/setup-daimon/action.yml"], "how CI runs"),
        ({}, ["scripts/ci/plan.py"], "how CI runs"),
        ({}, None, "how CI runs"),
    ],
)
def test_any_doubt_runs_every_test(
    change: dict[str, Any], changed: list[str] | None, reason: str
) -> None:
    found = tested_tree.doubt(replace(_RUN, **change), "t1", changed, _NOW)
    assert (reason in found) if reason else found == ""


def _ci_run(number: int, sha: str, ref: str) -> dict[str, Any]:
    return {
        "id": number,
        "run_number": number,
        "conclusion": "success",
        "html_url": f"https://github.test/runs/{number}",
        "referenced_workflows": [
            {"path": f"o/r/.github/workflows/deploy.yml@{sha}", "sha": sha, "ref": ref}
        ],
    }


def _pull(number: int, merged_at: str | None, merge: str) -> dict[str, Any]:
    head = {"sha": "head1", "repo": {"full_name": "o/r"}}
    return {"number": number, "merged_at": merged_at, "merge_commit_sha": merge, "head": head}


#: Observed answers of GitHub's REST API, cut to the fields read here; ids and names replaced.
_ANSWERS: dict[str, Any] = {
    "commits/main2/pulls": [
        _pull(12, "2026-01-02T10:59:00Z", "main2"),
        _pull(13, None, "other"),
    ],
    # The newest run belongs to another pull request with the same head.
    "actions/workflows/ci.yml/runs?event=pull_request&head_sha=head1": {
        "workflow_runs": [
            _ci_run(8, "merge8", "refs/pull/13/merge"),
            _ci_run(7, "merge7", "refs/pull/12/merge"),
            _ci_run(6, "merge6", "refs/pull/12/merge"),
        ]
    },
    "commits/merge7": {
        "commit": {"tree": {"sha": "t1"}},
        "parents": [{"sha": "main1"}, {"sha": "head1"}],
    },
    "actions/workflows/ci.yml/runs?event=push&branch=main&head_sha=main1": {
        "workflow_runs": [_ci_run(5, "main1", "refs/heads/main")]
    },
    "actions/runs/7/jobs?filter=latest&per_page=100": {"total_count": 4, "jobs": _JOBS},
    "actions/runs/5/jobs?filter=latest&per_page=100": {"total_count": 6, "jobs": _RUN.base_jobs},
}


def test_the_run_is_found_through_the_merged_pull_request() -> None:
    assert tested_tree.find(_ANSWERS.__getitem__, "o/r", "main2") == _RUN
    assert tested_tree.find(_ANSWERS.__getitem__, "another/r", "main2").fork
    cut = {"actions/runs/7/jobs?filter=latest&per_page=100": {"total_count": 101, "jobs": _JOBS}}
    with pytest.raises(ValueError, match="not every job"):
        tested_tree.find((_ANSWERS | cut).__getitem__, "o/r", "main2")


def test_the_jobs_that_do_not_count_are_the_deploy_and_what_waits_for_it() -> None:
    assert set(tested_tree.DEPLOY_JOBS) == {
        job.get("name", key)
        for key, job in _CI.items()
        if key == "deploy-staging" or "deploy-staging" in job.get("needs", [])
    }


def test_only_a_push_to_main_reuses_tests_and_it_skips_them_all() -> None:
    changes = _CI["changes"]
    steps = {step["id"]: step for step in changes["steps"] if "id" in step}
    assert steps["tested"]["if"] == "github.event_name == 'push'"
    run = "${{ steps.tested.outputs.run }}"
    assert changes["outputs"]["reused"] == steps["plan"]["env"]["REUSED"] == run
    assert '--reused "$REUSED"' in steps["plan"]["run"]

    outputs = plan.plan_tests((), ())
    assert json.loads(outputs["jobs"]) == json.loads(outputs["suites"]) == []
    needs: dict[str, Any] = {name: {"result": "skipped"} for name in _CI["tests-ran"]["needs"]}
    needs["changes"] = {"result": "success", "outputs": outputs}
    assert tests_ran.problems(needs, Counter()) == []
