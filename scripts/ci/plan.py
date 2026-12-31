#!/usr/bin/env python3
"""Which CI jobs and legs a change needs, and what a deploy refreshes and migrates.

Each changed path maps to one area: FILES by exact path, then prose (*.md outside
the code trees), then the first prefix in RULES that matches. A path nothing
names maps to "all", so a new top-level file fails safe.
Stdlib only: it runs before any setup step.

    plan.py tests [--base REV]   a pull request; no REV selects every job
    plan.py tests --reused RUN   main, when that run already passed on the same tree
    plan.py deploy [--base REV]  REV is the deployed commit; none or unreadable deploys all
    plan.py migrate [--base REV] REV is the commit whose migrations ran last; none runs them

Writes key=value lines to $GITHUB_OUTPUT when it is set, else to stdout.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Iterable, Mapping
from typing import Any

#: Files outside the code that tests read or lint regenerates and compares.
FILES: dict[str, str] = {
    ".env.example": "generated",
    # Its claims test checks the page against the limits and roles in code.
    "docs/artifacts.md": "parity",
    "docs/slack-app-manifest.yaml": "slack-manifest",
    "docs/teams-app-manifest.yaml": "teams-manifest",
    # Read like a docs page, and the harness service in it is what the harness-pool job runs.
    "docker-compose.yml": "compose",
    "LICENSE": "prose",
    # Ruff and the wheel builds lint runs honour it.
    ".gitignore": "tooling",
    # The core repo test checks the hook that runs the deadline ratchet.
    ".pre-commit-config.yaml": "repo",
    "azure.yaml": "repo",
    "Makefile": "repo",
    # The conventions tests check that each message names a section of these.
    "AGENTS.md": "repo",
    "CONTRIBUTING.md": "repo",
    "scripts/setup-test-db.sh": "repo",
    "scripts/lint_anti_patterns.sh": "repo",
    "scripts/check_test_patches.py": "repo",
    "scripts/check_new_sleeps.py": "repo",
    "scripts/check_short_deadlines.py": "repo",
    "scripts/short_deadlines.jsonl": "repo",
    "scripts/timing_constants.json": "repo",
    "scripts/never_patch.txt": "repo",
    "scripts/ci/tests_ran.py": "repo",
    "scripts/ci/tested_tree.py": "repo",
    "scripts/ci/promotable.py": "repo",
    "scripts/ci/mark_promotable.sh": "repo",
    "scripts/ci/tests_changed.py": "repo",
    "scripts/check_probe_line.py": "repo",
    "scripts/ci/rules_check.py": "repo",
    "scripts/ci/clock_ahead.py": "repo",
    "scripts/dockerfile_lines.py": "repo",
    # The core contract reads both mixed-clock test IDs from their real JUnit reports.
    "apps/harness/tests/test_repository_git.py": "harness-clock-contract",
    "packages/core/tests/artifacts/test_azurite.py": "core",
    "scripts/nightly_probes.py": "repo",
    "scripts/dev_setup.sh": "repo",
    # The workflow pytest-run parser, read only by the repo tests (tests/test_ci_*.py).
    "tests/workflow_pytest_runs.py": "repo",
    # The scripts the migration-upgrade and image-smoke jobs run.
    "scripts/ci/migration_upgrade.py": "migration-check",
    "scripts/ci/image_tls_check.py": "image-check",
    ".github/workflows/ci.yml": "all",
    # Their contract tests are repo tests, but a change deploys everything it can break.
    ".github/workflows/deploy.yml": "deploy-workflow",
    ".github/workflows/promote.yml": "deploy-workflow",
    "scripts/ci/copy_image.sh": "deploy-workflow",
    "scripts/ci/hand_over.sh": "deploy-workflow",
    "scripts/ci/iap-ssh-key.sh": "deploy-workflow",
    "scripts/ci/on_vm.sh": "deploy-workflow",
    "scripts/ci/record.sh": "deploy-workflow",
    "scripts/ci/refresh_harness.sh": "deploy-workflow",
    "scripts/ci/refresh_notebook.sh": "deploy-workflow",
    "scripts/ci/refresh_workers.sh": "deploy-workflow",
    "scripts/ci/select_harness.sh": "deploy-workflow",
    "scripts/ci/select_image.sh": "deploy-workflow",
    # The web adapter's links parity test reads it.
    "web/src/lib/deep-links.json": "web-links",
    # The browser mock and web adapter tests share these deletion previews.
    "web/src/mock/fixtures/delete-place-names.json": "delete-place-names",
    # The core workflow tests check the doc's claims and run the validation fixture the SPA
    # tests also replay.
    "docs/workflows.md": "workflow-docs",
    "docs/workflow-access.md": "workflow-docs",
    "docs/workflows-advanced.md": "workflow-docs",
    "web/src/modules/workflows/fixtures/validation.json": "workflow-validation",
}
#: Root and tooling prose no test or image reads (`docs/` is read: area `docs`); code trees
#: keep their own (skills, fixtures).
_PROSE = re.compile(r"^(?!defaults/|docs/|packages/|tests/|qa/)\S*\.md$")
#: Prose the lint job checks (scripts/lint_designators.sh runs on every change in the changes job).
_LINTED_PROSE = re.compile(r"^(?:apps|scripts|\.github)/\S*\.md$")
#: First match wins, so narrower prefixes come first.
RULES: tuple[tuple[str, str], ...] = (
    # The example servers, which the mcp suite replays the recorded examples through.
    ("docs/examples/", "door"),
    ("docs/", "docs"),
    ("mkdocs.yml", "docs"),
    (".github/ISSUE_TEMPLATE/", "tooling"),
    ("typings/", "tooling"),
    # Read only by the repo tests (tests/test_*.py), which run in the core suite.
    (".github/workflows/", "repo"),
    ("deploy/azure/", "repo"),
    # The lane proxy tests (sidecar suite) read the lane files as well.
    ("deploy/lanes/", "lanes"),
    ("scripts/azure/", "repo"),
    # The Teams package builder is tested beside the manifest it fills in.
    ("scripts/teams/", "teams-builder"),
    ("tests/test_", "repo"),
    ("web/", "spa"),
    ("tests/parity/", "parity"),
    ("tests/harness_conformance/", "harness"),
    ("tests/golden/", "golden"),
    ("tests/simulated/", "simulated"),
    ("tests/", "tests"),
    ("qa/", "tests"),
    # Live probes: no CI job runs them; their contract is a repo test.
    ("probes/", "repo"),
    ("packages/mux/", "mux"),
    ("packages/door/daimon_door/", "door-runtime"),
    ("packages/door/", "door"),
    ("packages/adapters/web/", "web"),
    ("packages/adapters/discord/", "discord"),
    ("packages/adapters/slack/", "slack"),
    ("packages/adapters/teams/", "teams"),
    ("packages/adapters/mcp/", "mcp"),
    ("packages/adapters/scheduler/", "scheduler"),
    # The contract and its examples, read by path by the door and mcp suites.
    ("packages/testing/daimon/testing/door_fixtures/", "door"),
    ("packages/testing/", "testing"),
    # Only a migration or a change to the table models needs the migrate job; any other
    # core change skips it.
    ("packages/core/daimon/core/evals/sandbox/", "eval-sandbox-runtime"),
    ("packages/core/alembic/", "migrations"),
    ("packages/core/daimon/core/_models.py", "migrations"),
    # Core and the CLI, which migrations and the smoke turn run through.
    ("packages/", "core"),
    ("defaults/", "core"),
    ("alembic.ini", "migrations"),
    ("docker/", "core"),
    ("assets/", "core"),
    ("apps/harness/", "harness"),
    ("apps/compute-session/", "compute-session"),
    ("apps/eval-sandbox/", "eval-sandbox"),
    ("apps/notebook-host/", "notebook-host"),
    ("apps/report-host/", "report-host"),
    ("scripts/check_report_host_lock.py", "host-lock-check"),
    ("scripts/check_notebook_host_image.py", "notebook-host"),
    # The Discord card tests replay this model.
    ("formal/", "formal"),
)

#: The suites of every job that tests the daimon packages. Their shared helpers
#: (daimon.testing) import every adapter but web, so those adapters select them all.
DAIMON = (
    "core", "mcp", "slack", "teams", "web", "parity", "discord",
    "staging-config", "journeys", "lint", "shard-check", "simulated", "recorded",
)  # fmt: skip
_HOSTS = (*DAIMON, "image-daimon")
_DOOR = ("door", "door-standalone", "core", "mcp", "lint")

#: Suites (matrix `suite` values, or the job's own key) each area needs.
#: tests/test_ci_plan.py checks the leaf areas against what the tests import.
SUITES: dict[str, tuple[str, ...]] = {
    # tests/test_docs_knowledge.py reads docs/, docker-compose.yml and .env.example; some
    # parity tests read the pages whose claims they hold.
    "docs": ("core", "parity"),
    "compose": ("core", "parity", "image-harness-pool"),
    "prose": (),
    "generated": ("lint", "core"),
    "tooling": ("lint",),
    "repo": ("core", "lint", "shard-check"),
    "deploy-workflow": ("core", "lint", "shard-check"),
    "lanes": ("core", "lint", "shard-check"),
    "slack-manifest": ("slack", "parity"),
    "teams-manifest": ("teams", "parity"),
    # A script, so ruff and the public-repo scan run on it as well.
    "teams-builder": ("teams", "parity", "lint"),
    "formal": ("discord", "lint"),
    # tests/parity reads web/src for the plain-words rules.
    "spa": ("spa", "parity", "image-daimon"),
    "web": ("web", "parity", "lint", "shard-check", "image-daimon"),
    "web-links": ("spa", "web", "parity", "image-daimon"),
    "delete-place-names": ("spa", "web"),
    "workflow-docs": ("core",),
    "workflow-validation": ("spa", "core", "parity", "image-daimon"),
    "parity": ("parity", "staging-config", "lint", "shard-check"),
    "tests": DAIMON,
    "simulated": ("simulated", "lint"),
    # The mux tests read the golden scenarios, defaults/ (core) and the agent-chat tool (mcp).
    "golden": (*DAIMON, "mux"),
    "testing": (
        *DAIMON,
        "mux",
        "harness",
        "harness-conformance",
        "report-host",
        "notebook-host",
        "compute-session",
        # Every pytest run loads daimon.testing.pytest_plugin (a pytest11 entry point).
        "door",
    ),
    # The compute-session tests drive the server with core's own caller and task scripts.
    "core": (*_HOSTS, "mux", "compute-session"),
    "migrations": (*_HOSTS, "mux", "migration-upgrade"),
    # A script, so ruff runs on it as well.
    "migration-check": ("lint", "migration-upgrade"),
    # tests/test_ci_workflow_contract.py runs the image's TLS check against a fake store.
    "image-check": ("lint", "image-daimon", "core"),
    "discord": _HOSTS,
    "slack": _HOSTS,
    "teams": _HOSTS,
    "mcp": (*_HOSTS, "mux"),
    "scheduler": _HOSTS,
    "mux": (*_HOSTS, "mux", "harness", "harness-conformance", "image-harness"),
    # The mux tests drive the harness service; the self-hosted parity tests import the package
    # and read its fake pi and workspace setup.
    "harness": (
        "harness",
        "harness-conformance",
        "mux",
        "parity",
        "image-harness",
        "image-harness-pool",
        "lint",
    ),
    "eval-sandbox": ("eval-sandbox", "image-eval-sandbox", "lint"),
    # The pod runtimes, whose end-to-end test runs against the built image.
    "eval-sandbox-runtime": (*_HOSTS, "mux", "image-eval-sandbox"),
    # Core's tests and daimon.testing import both hosts.
    "notebook-host": (*DAIMON, "notebook-host", "image-notebook-host"),
    "report-host": (*DAIMON, "report-host", "image-report-host"),
    "host-lock-check": (
        *DAIMON,
        "notebook-host",
        "report-host",
        "image-notebook-host",
        "image-report-host",
    ),
    "compute-session": ("compute-session", "image-compute-session", "lint"),
    "door": _DOOR,
    # Core settings import the receiver package when the image starts.
    "door-runtime": (*_DOOR, "discord", "image-daimon"),
}
# A change to this harness test also runs the core JUnit-ID contract that reads it.
SUITES["harness-clock-contract"] = (*SUITES["harness"], "core")
#: Suites every change runs, whatever its paths. Servers outside this repository are built against
#: the door's contract and examples, so their replay and the cards' hash test run on every pull
#: request and no route to changing them goes unseen. They take seconds.
ALWAYS = ("door",)

Leg = dict[str, str | int]


def _shards(suite: str, count: int, paths: str, **extra: str | int) -> list[Leg]:
    return [
        {"suite": suite, "shard": i, "shards": count, **extra, "paths": paths} for i in range(count)
    ]


_CORE = (
    "qa/live/tests packages/core packages/adapters/cli packages/adapters/scheduler"
    " packages/adapters/sidecar packages/testing tests/integration tests/platform_contract"
    " tests/test_*.py tests/write_workflows"
)
#: The legs of the ci.yml jobs whose matrix the plan fills in: a pull request gets only
#: the legs of its selected suites, so an unselected leg never starts. Add a shard here;
#: a full run now has 50 jobs, and the organisation runs 60 at once.
MATRICES: dict[str, list[Leg]] = {
    "pytest-db": [
        *_shards("core", 9, _CORE, **{"fetch-depth": 0}),
        *_shards("mcp", 4, "packages/adapters/mcp", **{"fetch-depth": 1}),
        *_shards("parity", 2, "tests/parity", **{"fetch-depth": 1}),
        # These suites have had intermittent failures in the database job.
        *_shards("simulated", 1, "tests/simulated", **{"fetch-depth": 1}),
        *_shards("slack", 1, "packages/adapters/slack", **{"fetch-depth": 1}),
        *_shards("teams", 1, "packages/adapters/teams", **{"fetch-depth": 1}),
    ],
    "pytest-db-settled": [
        *(
            leg
            for suite, paths in (
                ("web", "packages/adapters/web"),
                # The offline checks of the recorded goldens, the judge's catalog and the
                # telemetry baselines; their conftests name the tests known to fail.
                ("recorded", "tests/golden tests/judge tests/baselines"),
            )
            for leg in _shards(suite, 1, paths, **{"fetch-depth": 1})
        ),
    ],
    "pytest-light": [
        {
            "suite": "rule-inventory",
            "paths": "packages/core/tests/test_switch_rule_callers_contract.py",
        },
        {"suite": "report-host", "paths": "apps/report-host"},
        {"suite": "harness", "paths": "apps/harness"},
        {"suite": "compute-session", "paths": "apps/compute-session"},
        {"suite": "eval-sandbox", "paths": "apps/eval-sandbox"},
        {"suite": "harness-conformance", "paths": "tests/harness_conformance"},
        {"suite": "door", "paths": "packages/door"},
    ],
    "pytest-light-settled": [
        {"suite": "mux", "paths": "packages/mux"},
    ],
}

#: Every ci.yml job that can be skipped whole, with the suites it runs.
#: journeys-offline is a required check, so it always runs and gates its steps.
JOBS: dict[str, tuple[str, ...]] = {
    "lint": ("lint",),
    "web": ("spa",),
    **{
        job: tuple(dict.fromkeys(str(leg["suite"]) for leg in legs))
        for job, legs in MATRICES.items()
    },
    "pytest-staging-config": ("staging-config",),
    "pytest-discord": ("discord",),
    "mux-standalone": ("mux",),
    "door-standalone": ("door-standalone",),
    "pytest-notebook-host": ("notebook-host",),
    "shard-check": ("shard-check",),
    "docker-build": (
        "image-daimon",
        "image-notebook-host",
        "image-report-host",
        "image-compute-session",
    ),
    # The simulated turns run inside the built image.
    "image-smoke": ("image-daimon", "simulated"),
    "migration-upgrade": ("migration-upgrade",),
    "harness-image": ("image-harness",),
    "harness-pool": ("image-harness-pool",),
    "eval-sandbox-image": ("image-eval-sandbox",),
}
ALL_SUITES = tuple(sorted({s for suites in (*SUITES.values(), *JOBS.values()) for s in suites}))

#: Deploy components each area changes. The workers run the daimon image, so a new one always
#: refreshes them; `mcp` is apart because an adapter's change does not need its restart.
COMPONENTS: dict[str, tuple[str, ...]] = {
    "core": ("daimon", "mcp"),
    "migrations": ("daimon", "mcp"),
    # The harness image builds the mux package as well.
    "mux": ("daimon", "mcp", "harness"),
    "door-runtime": ("daimon", "mcp"),
    "deploy-workflow": ("daimon", "notebook", "report", "harness", "mcp"),
    "discord": ("daimon",),
    "slack": ("daimon",),
    "teams": ("daimon",),
    "scheduler": ("daimon",),
    "web": ("daimon",),
    "spa": ("daimon",),
    "mcp": ("daimon", "mcp"),
    "eval-sandbox-runtime": ("daimon",),
    "notebook-host": ("notebook",),
    "report-host": ("report",),
    "host-lock-check": ("notebook", "report"),
    "harness": ("harness",),
}
VERSIONS = "packages/core/alembic/versions"
_JOURNEY = re.compile(r"(^|/)test_j[0-9]+_[^/]*\.py$")
_PRODUCTION_PYTHON = re.compile(r"^(?:packages|apps)/.*\.py$")
_NON_PRODUCTION_PYTHON = re.compile(r"(^|/)(?:tests|testing|alembic|migrations|__pycache__)/")


def scans_provider_rules(path: str) -> bool:
    """The inventory reads production Python in both code roots."""
    return bool(_PRODUCTION_PYTHON.match(path) and not _NON_PRODUCTION_PYTHON.search(path))


def is_dockerfile_name(path: str) -> bool:
    name = path.rsplit("/", 1)[-1].lower()
    return name == "dockerfile" or name.startswith("dockerfile.") or name.endswith(".dockerfile")


def area(path: str) -> str:
    if path in FILES:
        return FILES[path]
    if _LINTED_PROSE.match(path):
        return "tooling"
    if _PROSE.match(path):
        return "prose"
    return next((name for prefix, name in RULES if path.startswith(prefix)), "all")


def _fetched(rev: str) -> bool:
    """Whether a commit is here; one that a shallow checkout lacks is fetched."""
    here = ["git", "cat-file", "-e", f"{rev}^{{commit}}"]
    fetch = ["git", "fetch", "--quiet", "--no-tags", "--depth=1", "origin", rev]
    return any(
        subprocess.run(command, stderr=subprocess.DEVNULL, check=False).returncode == 0
        for command in (here, fetch)
    )


def changed_paths(base: str | None, head: str) -> list[str] | None:
    """Paths that differ between two trees; None when either is unreadable."""
    if not base or not _fetched(base):
        return None
    result = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", base, head],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        print(f"plan: cannot diff {base}..{head}: {result.stderr.strip()}", file=sys.stderr)
        return None
    return [line for line in result.stdout.splitlines() if line]


def plan_tests(paths: Iterable[str] | None, always: Iterable[str] = ALWAYS) -> dict[str, str]:
    suites = set(always)
    for path in paths or ():
        name = area(path)
        suites.update(ALL_SUITES if name == "all" else SUITES[name])
        if _JOURNEY.search(path):
            suites.add("journeys")
        if scans_provider_rules(path):
            suites.add("rule-inventory")
        if is_dockerfile_name(path):
            suites.add("core")
    if paths is None:
        suites.update(ALL_SUITES)
    jobs = sorted(job for job, owned in JOBS.items() if suites & set(owned))
    matrices = {
        job: json.dumps({"include": [leg for leg in legs if leg["suite"] in suites]})
        for job, legs in MATRICES.items()
    }
    return {"suites": json.dumps(sorted(suites)), "jobs": json.dumps(jobs), **matrices}


def matrix_legs(job: Mapping[str, Any]) -> list[Leg]:
    """A ci.yml job's legs: its matrix, or the MATRICES entry its matrix expression names."""
    matrix = job.get("strategy", {}).get("matrix", {})
    if not isinstance(matrix, str):
        return list(matrix.get("include", []))
    planned = re.search(r"needs\.changes\.outputs\.([\w-]+)", matrix)
    if not planned:
        raise ValueError(f"unknown matrix expression: {matrix}")
    return list(MATRICES[planned[1]])


def _shipped(path: str) -> bool:
    """False for test files, which no image copies (.dockerignore, app Dockerfiles)."""
    return not path.startswith("tests/") and not (
        path.startswith(("packages/", "apps/")) and "/tests/" in path
    )


def plan_deploy(paths: Iterable[str] | None) -> dict[str, str]:
    paths = None if paths is None else list(paths)
    if paths is None or any(area(path) == "all" for path in paths):
        parts = {"daimon", "notebook", "report", "harness", "mcp"}
    else:
        parts = {
            part for path in paths if _shipped(path) for part in COMPONENTS.get(area(path), ())
        }
    images = {f"{name}_image": {name} for name in ("daimon", "notebook", "report", "harness")}
    wanted = {**images, "mcp": {"mcp"}, "notebook_vm": {"notebook", "report"}}
    return {key: "true" if names & parts else "false" for key, names in wanted.items()}


def plan_migrate(
    applied: Mapping[str, str] | None, target: Mapping[str, str]
) -> tuple[bool, list[str]]:
    """Whether the target's migrations (path to blob) must run, and the applied ones it lacks.

    An older target must not run them: Alembic refuses a database that is ahead of its files.
    """
    if applied is None:
        return True, []
    return not target.items() <= applied.items(), sorted(applied.keys() - target.keys())


def _migrations(rev: str) -> dict[str, str]:
    listed = subprocess.run(
        ["git", "ls-tree", "-r", rev, "--", VERSIONS], capture_output=True, text=True, check=True
    ).stdout
    return {
        path: meta.split()[2] for meta, path in (line.split("\t") for line in listed.splitlines())
    }


def _migrate_report(base: str, head: str) -> dict[str, str]:
    applied = _migrations(base) if base and _fetched(base) else None
    run, staying = plan_migrate(applied, _migrations(head))
    if applied is None:
        lines = ["No record of the migrations that ran last."]
    else:
        brings = "new ones" if run else "no new ones"
        lines = [f"The migrations of `{base}` ran last; `{head}` brings {brings}."]
    if staying:
        lines.append(f"Applied, and not in `{head}`, so they stay applied:\n")
    for path in staying:
        source = subprocess.run(
            ["git", "show", f"{base}:{path}"], capture_output=True, text=True, check=True
        ).stdout
        contract = re.search(r"^schema:\s*contract\b", source, re.MULTILINE)
        mark = " **schema: contract, older code may not run on it**" if contract else ""
        lines.append(f"- `{path.rsplit('/', 1)[-1]}`{mark}")
    print("\n".join(lines), file=sys.stderr)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n\n")
    return {"migrate": "true" if run else "false"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("mode", choices=("tests", "deploy", "migrate"))
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="HEAD")
    parser.add_argument("--reused", default="")
    args = parser.parse_args(argv)
    if args.mode == "migrate":
        plan = _migrate_report(args.base, args.head)
    elif args.reused:
        plan = plan_tests((), ())
    else:
        paths = changed_paths(args.base, args.head)
        if paths is not None:
            areas = " ".join(sorted({area(path) for path in paths})) or "none"
            print(f"plan: {len(paths)} changed paths, areas: {areas}", file=sys.stderr)
        else:
            print("plan: no comparable base, selecting everything", file=sys.stderr)
        plan = plan_tests(paths) if args.mode == "tests" else plan_deploy(paths)
    lines = "".join(f"{key}={value}\n" for key, value in plan.items())
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(lines)
    print(lines, end="", file=sys.stderr if output else sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
