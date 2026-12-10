#!/usr/bin/env python3
"""Which CI jobs and legs a change needs, and which staging components a deploy refreshes.

Each changed path maps to one area: FILES by exact path, then prose (*.md outside
the code trees), then the first prefix in RULES that matches. A path nothing
names maps to "all", so a new top-level file fails safe.
Stdlib only: it runs before any setup step.

    plan.py tests [--base REV]   a pull request; no REV selects every job
    plan.py deploy [--base REV]  REV is the deployed commit; none or unreadable deploys all
    plan.py formal [--base REV]  which model-checking jobs run; no REV selects both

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
from pathlib import Path
from typing import Any

#: Files outside the code that tests read or lint regenerates and compares.
FILES: dict[str, str] = {
    ".env.example": "generated",
    "docs/slack-app-manifest.yaml": "slack-manifest",
    "docs/teams-app-manifest.yaml": "teams-manifest",
    "docker-compose.yml": "docs",
    "LICENSE": "prose",
    # Ruff and the wheel builds lint runs honour it.
    ".gitignore": "tooling",
    ".pre-commit-config.yaml": "tooling",
    # Lint compares the area guides with it (scripts/generate_architecture.py --check).
    "architecture.toml": "tooling",
    # Lint runs it; its test (tests/test_type_ratchet.py) runs in the core suite. The
    # ratchet's own scripts stay "all": the testing package's tests run it too.
    "scripts/type_ratchet.py": "repo",
    "azure.yaml": "repo",
    # The scripts the migration-upgrade and image-smoke jobs run.
    "scripts/ci/migration_upgrade.py": "migration-check",
    "scripts/ci/image_tls_check.py": "image-check",
    ".github/workflows/ci.yml": "all",
    # Their contract tests are repo tests, but a change deploys everything it can break.
    ".github/workflows/deploy.yml": "deploy-workflow",
    ".github/workflows/promote.yml": "deploy-workflow",
    # The web adapter's links parity test reads it.
    "web/src/lib/deep-links.json": "web-links",
    # The core workflow tests check the doc's claims and run the validation fixture the SPA
    # tests also replay.
    "docs/workflows.md": "workflow-docs",
    "docs/workflows-advanced.md": "workflow-docs",
    # A parity test maps each of its sentences that promises Undo to the test that runs it.
    "docs/isolation.md": "undo-docs",
    "web/src/modules/workflows/fixtures/validation.json": "workflow-validation",
}
#: Root and tooling prose no test or image reads (`docs/` is read: area `docs`); code trees
#: keep their own (skills, fixtures).
_PROSE = re.compile(r"^(?!defaults/|docs/|packages/|tests/|qa/)\S*\.md$")
#: Prose the lint job checks (scripts/lint_designators.sh runs on every change in the changes job).
_LINTED_PROSE = re.compile(r"^(?:apps|scripts|\.github)/\S*\.md$")
#: An area's generated guide and its link, which lint compares with architecture.toml. The
#: root CLAUDE.md is not an area guide: it is prose.
_AREA_GUIDE = re.compile(r"/(?:AGENTS|CLAUDE)\.md$")
#: First match wins, so narrower prefixes come first.
RULES: tuple[tuple[str, str], ...] = (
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
    ("packages/mux/", "mux"),
    ("packages/adapters/web/", "web"),
    ("packages/adapters/discord/", "discord"),
    ("packages/adapters/slack/", "slack"),
    ("packages/adapters/teams/", "teams"),
    ("packages/adapters/mcp/", "mcp"),
    ("packages/adapters/scheduler/", "scheduler"),
    ("packages/testing/", "testing"),
    ("packages/data/", "data"),
    # Only a migration or a change to the table models needs the migrate job; any other
    # core change skips it.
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
    ("apps/notebook-host/", "notebook-host"),
    ("apps/report-host/", "report-host"),
    ("scripts/check_report_host_lock.py", "report-host"),
    # The data store's tests replay the copy's models.
    ("formal/data_copy/", "formal-data"),
    # The Discord card tests replay this model.
    ("formal/", "formal"),
)

#: The suites of every job that tests the daimon packages. Their shared helpers
#: (daimon.testing) import every adapter but web, so those adapters select them all.
DAIMON = (
    "core", "mcp", "slack", "teams", "web", "parity", "discord", "data", "data-vector",
    "data-booted", "staging-config", "journeys", "lint", "shard-check", "simulated",
)  # fmt: skip
_HOSTS = (*DAIMON, "image-daimon")

#: Suites (matrix `suite` values, or the job's own key) each area needs.
#: tests/test_ci_plan.py checks the leaf areas against what the tests import.
SUITES: dict[str, tuple[str, ...]] = {
    # tests/test_docs_knowledge.py reads docs/, docker-compose.yml and .env.example.
    "docs": ("core",),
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
    "formal-data": ("data", "discord", "lint"),
    # tests/parity reads web/src for the plain-words rules.
    "spa": ("spa", "parity", "image-daimon"),
    "web": ("web", "parity", "lint", "shard-check", "image-daimon"),
    "web-links": ("spa", "web", "parity", "image-daimon"),
    "workflow-docs": ("core",),
    "undo-docs": ("core", "parity"),
    "workflow-validation": ("spa", "core", "parity", "image-daimon"),
    "parity": ("parity", "staging-config", "lint", "shard-check"),
    "tests": DAIMON,
    # Only the data package's own tests and the shared test set-up import it.
    "data": ("data", "data-vector", "data-booted", "lint", "shard-check"),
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
    ),
    # The compute-session tests drive the server with core's own caller and task scripts.
    "core": (*_HOSTS, "mux", "compute-session"),
    "migrations": (*_HOSTS, "mux", "migration-upgrade"),
    # A script, so ruff runs on it as well.
    "migration-check": ("lint", "migration-upgrade"),
    "image-check": ("lint", "image-daimon"),
    "discord": _HOSTS,
    "slack": _HOSTS,
    "teams": _HOSTS,
    "mcp": (*_HOSTS, "mux"),
    "scheduler": _HOSTS,
    "mux": (*_HOSTS, "mux", "harness", "harness-conformance", "image-harness"),
    # The mux tests drive the harness service.
    "harness": ("harness", "harness-conformance", "mux", "image-harness", "lint"),
    # Core's tests and daimon.testing import both hosts.
    "notebook-host": (*DAIMON, "notebook-host", "image-notebook-host"),
    "report-host": (*DAIMON, "report-host", "image-report-host"),
    "compute-session": ("compute-session", "image-compute-session", "lint"),
}

Leg = dict[str, str | int]


def _shards(suite: str, count: int, paths: str, **extra: str | int) -> list[Leg]:
    return [
        {"suite": suite, "shard": i, "shards": count, **extra, "paths": paths} for i in range(count)
    ]


#: The data tests again on a server that offers pgvector, pinned by digest, where a search
#: by meaning that would skip fails the leg instead (``DAIMON_REQUIRE_VECTOR``). The plain
#: ``data`` leg proves the other half: without the extension the upgrade succeeds and search
#: is by words. ci.yml's ``pytest-data-booted`` job runs the booted tests on it too.
PGVECTOR_IMAGE = (
    "pgvector/pgvector:pg18@sha256:63e9cea029fb69c2afb405eadc3e39e40d0619028d7745d203c04fd3352d3f2d"
)

_CORE = (
    "qa/live/tests packages/core packages/adapters/cli packages/adapters/scheduler"
    " packages/adapters/sidecar packages/testing tests/integration tests/platform_contract"
    " tests/test_*.py tests/performance tests/write_workflows"
)
#: The legs of the ci.yml jobs whose matrix the plan fills in: a pull request gets only
#: the legs of its selected suites, so an unselected leg never starts. Add a shard here.
MATRICES: dict[str, list[Leg]] = {
    "pytest-db": [
        *_shards("core", 4, _CORE, **{"fetch-depth": 0}),
        *_shards("mcp", 2, "packages/adapters/mcp", **{"fetch-depth": 1}),
        *(
            leg
            for suite, paths in (
                ("slack", "packages/adapters/slack"),
                ("teams", "packages/adapters/teams"),
                ("web", "packages/adapters/web"),
                # The store's tests migrate a template database of their own on the server.
                ("data", "packages/data"),
                ("parity", "tests/parity"),
                # Whole turns on each provider, from a fresh install, over faked HTTP.
                ("simulated", "tests/simulated"),
            )
            for leg in _shards(suite, 1, paths, **{"fetch-depth": 1})
        ),
        *_shards(
            "data-vector",
            1,
            "packages/data",
            **{"fetch-depth": 1, "image": PGVECTOR_IMAGE, "require-vector": "1"},
        ),
    ],
    "pytest-light": [
        {"suite": "report-host", "paths": "apps/report-host"},
        {"suite": "harness", "paths": "apps/harness"},
        {"suite": "compute-session", "paths": "apps/compute-session"},
        {"suite": "mux", "paths": "packages/mux"},
        {"suite": "harness-conformance", "paths": "tests/harness_conformance"},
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
    "pytest-data-booted": ("data-booted",),
    "pytest-staging-config": ("staging-config",),
    "pytest-discord": ("discord",),
    "mux-standalone": ("mux",),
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
}
ALL_SUITES = tuple(sorted({s for suites in (*SUITES.values(), *JOBS.values()) for s in suites}))

#: Worker VM compose services one area's change can restart on its own.
SERVICES = ("discord", "slack", "teams", "scheduler", "web")
#: Staging components each area changes. "all" in workers means every compose service.
COMPONENTS: dict[str, tuple[str, ...]] = {
    "core": ("daimon", "mcp", "workers:all"),
    "migrations": ("daimon", "migrate", "mcp", "workers:all"),
    "mux": ("daimon", "mcp", "workers:all"),
    "deploy-workflow": ("daimon", "notebook", "report", "migrate", "mcp", "workers:all"),
    "discord": ("daimon", "workers:discord"),
    "slack": ("daimon", "workers:slack"),
    "teams": ("daimon", "workers:teams"),
    "scheduler": ("daimon", "workers:scheduler"),
    "web": ("daimon", "workers:web"),
    "spa": ("daimon", "workers:web"),
    "mcp": ("daimon", "mcp"),
    "notebook-host": ("notebook",),
    "report-host": ("report",),
}
_JOURNEY = re.compile(r"(^|/)test_j[0-9]+_[^/]*\.py$")


def area(path: str) -> str:
    if path in FILES:
        return FILES[path]
    if _LINTED_PROSE.match(path) or _AREA_GUIDE.search(path):
        return "tooling"
    if _PROSE.match(path):
        return "prose"
    return next((name for prefix, name in RULES if path.startswith(prefix)), "all")


def changed_paths(base: str | None, head: str) -> list[str] | None:
    """Paths that differ between two trees; None when either is unreadable."""
    if not base:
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


def plan_tests(paths: Iterable[str] | None) -> dict[str, str]:
    suites: set[str] = set()
    for path in paths or ():
        name = area(path)
        suites.update(ALL_SUITES if name == "all" else SUITES[name])
        if _JOURNEY.search(path):
            suites.add("journeys")
    if paths is None:
        suites.update(ALL_SUITES)
    jobs = sorted(job for job, owned in JOBS.items() if suites & set(owned))
    matrices = {
        job: json.dumps({"include": [leg for leg in legs if leg["suite"] in suites]})
        for job, legs in MATRICES.items()
    }
    return {"suites": json.dumps(sorted(suites)), "jobs": json.dumps(jobs), **matrices}


_REPO = Path(__file__).resolve().parents[2]
#: The data copy's models, which run in a job of their own.
DATA_COPY_MODELS = "formal/data_copy/"
#: The model folders whose README maps each model action to the code it describes, and the
#: job that checks each: a change to that code re-checks the folder's models.
MAPPED_MODELS: Mapping[str, str] = {
    DATA_COPY_MODELS: "data_copy",
    "formal/data_lifecycle/": "models",
}
#: Files every model check reads: a change to one runs both jobs.
_FORMAL_SHARED = frozenset({
    "formal/check.sh", "formal/expected.tsv", ".github/workflows/formal-models.yml",
    "scripts/ci/plan.py",
})  # fmt: skip
_CODE_PATH = re.compile(r"`((?:packages|apps|scripts)/[^`\s]+)`")


def mapped_code(folder: str, readme: str | None = None) -> dict[str, tuple[str, ...]]:
    """The code a folder of `MAPPED_MODELS` describes, by model action: every path named in the
    "Action to code" table of its README (a glob where a name changes, as a migration's number
    does). A change to any of them re-checks the folder's models."""
    text = readme if readme is not None else (_REPO / folder / "README.md").read_text()
    section = text.split("## Action to code", 1)[1].split("\n## ", 1)[0]
    rows: dict[str, tuple[str, ...]] = {}
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) < 2 or set(cells[0]) <= {"-", " "} or cells[0] == "Model action":
            continue
        rows[cells[0]] = tuple(_CODE_PATH.findall(cells[1]))
    return rows


def _glob(pattern: str) -> re.Pattern[str]:
    parts = re.split(r"(\*\*|\*)", pattern)
    body = "".join(
        ".*" if part == "**" else "[^/]*" if part == "*" else re.escape(part) for part in parts
    )
    return re.compile(body)


def matches(pattern: str, path: str) -> bool:
    """Whether `path` is `pattern`, where `*` stands for part of one name and `**` for any
    number of them."""
    return _glob(pattern).fullmatch(path) is not None


def plan_formal(paths: Iterable[str] | None) -> dict[str, str]:
    """Which model-checking jobs a change needs: `models`, every model but the data copy's;
    `data_copy`, the data copy's; each also for a change to the code a README of its
    `MAPPED_MODELS` maps. A job not needed still runs and reports success, so a required check
    never waits."""
    if paths is None:
        return {"models": "true", "data_copy": "true"}
    changed = list(paths)

    def maps(job: str) -> bool:
        code = {
            pattern
            for folder, runs in MAPPED_MODELS.items()
            if runs == job
            for row in mapped_code(folder).values()
            for pattern in row
        }
        return any(matches(pattern, p) for pattern in code for p in changed)

    models = maps("models") or any(
        p in _FORMAL_SHARED or (p.startswith("formal/") and not p.startswith(DATA_COPY_MODELS))
        for p in changed
    )
    data_copy = maps("data_copy") or any(
        p in _FORMAL_SHARED or p.startswith(DATA_COPY_MODELS) for p in changed
    )
    return {"models": str(models).lower(), "data_copy": str(data_copy).lower()}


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
    return not (path.startswith(("packages/", "apps/")) and "/tests/" in path)


def plan_deploy(paths: Iterable[str] | None) -> dict[str, str]:
    paths = None if paths is None else list(paths)
    full = paths is None or any(area(path) == "all" for path in paths)
    if paths is None or full:
        parts = {"daimon", "notebook", "report", "migrate", "mcp", "workers:all"}
    else:
        parts = {
            part for path in paths if _shipped(path) for part in COMPONENTS.get(area(path), ())
        }
    every = "workers:all" in parts
    refreshed = set(SERVICES) if every else {s for s in SERVICES if f"workers:{s}" in parts}
    turn = {"migrate", "mcp"} & parts or {"discord", "slack", "teams", "scheduler"} & refreshed

    def flag(value: object) -> str:
        return "true" if value else "false"

    notebook_vm = {"notebook", "report"} & parts
    return {
        "full": flag(full),
        "daimon_image": flag("daimon" in parts),
        "notebook_image": flag("notebook" in parts),
        "report_image": flag("report" in parts),
        "migrate": flag("migrate" in parts),
        "mcp": flag("mcp" in parts),
        "workers": "all" if every else " ".join(s for s in SERVICES if s in refreshed),
        "reconcile": " ".join(s for s in ("discord", "slack", "teams") if s in refreshed),
        "smoke": flag(turn),
        "notebook_vm": flag(notebook_vm),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("mode", choices=("tests", "deploy", "formal"))
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="HEAD")
    args = parser.parse_args(argv)
    paths = changed_paths(args.base, args.head)
    if paths is not None:
        areas = " ".join(sorted({area(path) for path in paths})) or "none"
        print(f"plan: {len(paths)} changed paths, areas: {areas}", file=sys.stderr)
    else:
        print("plan: no comparable base, selecting everything", file=sys.stderr)
    plans = {"tests": plan_tests, "deploy": plan_deploy, "formal": plan_formal}
    plan = plans[args.mode](paths)
    lines = "".join(f"{key}={value}\n" for key, value in plan.items())
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(lines)
    print(lines, end="", file=sys.stderr if output else sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
