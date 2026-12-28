"""Whether main's tests already passed on this very tree, in the pull request that brought it.

    tested_tree.py     in a checkout of the pushed commit; reads GITHUB_SHA, GITHUB_REPOSITORY
                       and GH_TOKEN (actions and pull requests, read only)

Writes `run=<link>` to $GITHUB_OUTPUT when they did. With any doubt or error it writes nothing,
so everything runs. Stdlib and `gh` only: it runs before any setup step.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import plan

Job = Mapping[str, Any]

MAX_AGE = timedelta(hours=24)
#: ci.yml's jobs that act on staging: how they end says nothing about the tree.
DEPLOY_JOBS = ("Deploy to GCP (staging)", "mark-promotable")


@dataclass(frozen=True)
class PullRequestRun:
    """What GitHub says about the last CI run of the pull request a commit came from."""

    url: str
    fork: bool
    conclusion: str | None
    jobs: list[Job]
    tree: str
    base: str
    #: The jobs of the push run of `base`, the main commit the pull request was merged into.
    base_jobs: list[Job]


def _passed(jobs: Iterable[Job]) -> bool:
    ended = [(j["name"], j["conclusion"]) for j in jobs if not j["name"].startswith(DEPLOY_JOBS)]
    return ("tests-ran", "success") in ended and all(
        conclusion in ("success", "skipped") for _, conclusion in ended
    )


def doubt(run: PullRequestRun, tree: str, changed: list[str] | None, now: datetime) -> str:
    """Why the run does not stand for main's `tree`, or nothing when it does.

    `changed` holds the paths that differ between the run's base and main.
    """
    if run.fork:
        return "the pull request came from a fork"
    if run.tree != tree:
        return "the pull request's run tested other files than main has"
    if run.conclusion != "success" or not _passed(run.jobs):
        return "the pull request's run did not pass completely"
    # A re-run of the failed jobs keeps the other jobs' first results, so each one is checked.
    if any(now - datetime.fromisoformat(job["completed_at"]) >= MAX_AGE for job in run.jobs):
        return "the pull request's run is too old"
    # The pull request ran only the suites its paths select; the others passed on its base.
    if not _passed(run.base_jobs):
        return "the tests did not pass, or have not finished, on the commit before it"
    if changed is None or any(path.startswith((".github/", "scripts/ci/")) for path in changed):
        return "it changes how CI runs, or that cannot be told"
    return ""


def find(get: Callable[[str], Any], repo: str, sha: str) -> PullRequestRun:
    """Raises when an answer is missing or not as expected."""

    def last(query: str, ref: str) -> tuple[Mapping[str, Any], str]:
        """The newest run of `query` that calls deploy.yml at `ref`, and the commit it tested."""
        runs = get(f"actions/workflows/ci.yml/runs?{query}")["workflow_runs"]
        found = [(r, w["sha"]) for r in runs for w in r["referenced_workflows"] if w["ref"] == ref]
        return max(found, key=lambda pair: pair[0]["run_number"])

    def jobs(run: Mapping[str, Any]) -> list[Job]:
        answer = get(f"actions/runs/{run['id']}/jobs?filter=latest&per_page=100")
        if len(answer["jobs"]) != answer["total_count"]:
            raise ValueError("not every job is listed")
        return answer["jobs"]

    (pull,) = [
        p for p in get(f"commits/{sha}/pulls") if p["merged_at"] and p["merge_commit_sha"] == sha
    ]
    # GitHub records the merge commit a run tested; a pull request cannot choose it.
    run, merge = last(
        f"event=pull_request&head_sha={pull['head']['sha']}", f"refs/pull/{pull['number']}/merge"
    )
    commit = get(f"commits/{merge}")
    base = commit["parents"][0]["sha"]
    base_run, _ = last(f"event=push&branch=main&head_sha={base}", "refs/heads/main")
    return PullRequestRun(
        url=run["html_url"],
        fork=pull["head"]["repo"]["full_name"] != repo,
        conclusion=run["conclusion"],
        jobs=jobs(run),
        tree=commit["commit"]["tree"]["sha"],
        base=base,
        base_jobs=jobs(base_run),
    )


def main() -> int:
    repo = os.environ["GITHUB_REPOSITORY"]

    def get(path: str) -> Any:  # noqa: ANN401 (an object or a list)
        command = ["gh", "api", f"repos/{repo}/{path}"]
        return json.loads(
            subprocess.run(command, stdout=subprocess.PIPE, check=True, timeout=20).stdout
        )

    url = ""
    try:
        run = find(get, repo, os.environ["GITHUB_SHA"])
        tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
        reason = doubt(run, tree, plan.changed_paths(run.base, "HEAD"), datetime.now(UTC))
        url = "" if reason else run.url
    except Exception as error:  # whatever went wrong, the answer is to run the tests
        reason = f"cannot look up the pull request's run ({type(error).__name__}: {error})"
    line = (
        f"Tests reused from {url}, which ran on the same files."
        if url
        else f"Every test runs: {reason}."
    )
    print(f"::notice title=Tests::{line}")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        summary.write(f"{line}\n")
    if url:
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write(f"run={url}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
