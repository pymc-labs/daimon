"""scripts/ci/plan.py: which CI jobs a change runs and what a staging deploy refreshes."""

import ast
import fnmatch
import functools
import importlib.util
import io
import itertools
import json
import os
import re
import shlex
import subprocess
import sys
import tokenize
import tomllib
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("ci_plan", _ROOT / "scripts/ci/plan.py")
assert _spec and _spec.loader
plan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(plan)
_runs_spec = importlib.util.spec_from_file_location(
    "workflow_pytest_runs", _ROOT / "tests/workflow_pytest_runs.py"
)
assert _runs_spec and _runs_spec.loader
_runs = importlib.util.module_from_spec(_runs_spec)
_runs_spec.loader.exec_module(_runs)
pytest_runs = _runs.pytest_runs
pytest_targets = _runs.pytest_targets


def _ci() -> dict[str, Any]:
    return yaml.safe_load((_ROOT / ".github/workflows/ci.yml").read_text())["jobs"]


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("README.md", "prose"),
        ("docs/quickstart.md", "docs"),
        ("docs/mcp-tools.md", "docs"),
        ("docker-compose.yml", "compose"),
        ("defaults/skills/x/SKILL.md", "core"),
        ("packages/adapters/web/daimon/adapters/web/app.py", "web"),
        ("packages/adapters/web/README.md", "web"),
        ("web/src/App.tsx", "spa"),
        ("web/src/mock/fixtures/delete-place-names.json", "delete-place-names"),
        ("tests/parity/test_x.py", "parity"),
        ("tests/simulated/test_x.py", "simulated"),
        ("tests/golden/turn.json", "golden"),
        ("packages/testing/daimon/testing/asgi.py", "testing"),
        ("packages/testing/daimon/testing/door_fixtures/CONTRACT.md", "door"),
        ("packages/door/daimon_door/_door.py", "door-runtime"),
        ("docs/examples/signed_server.py", "door"),
        ("docs/door-package.md", "docs"),
        ("packages/core/daimon/core/x.py", "core"),
        ("packages/core/alembic/versions/0100_x.py", "migrations"),
        ("packages/core/daimon/core/_models.py", "migrations"),
        ("alembic.ini", "migrations"),
        ("tests/test_ci_plan.py", "repo"),
        ("scripts/check_probe_line.py", "repo"),
        ("scripts/check_report_host_lock.py", "host-lock-check"),
        ("scripts/check_notebook_host_image.py", "notebook-host"),
        ("scripts/nightly_probes.py", "repo"),
        ("tests/conftest.py", "tests"),
        (".github/workflows/docs.yml", "repo"),
        (".github/workflows/deploy.yml", "deploy-workflow"),
        ("deploy/azure/main.bicep", "repo"),
        ("scripts/teams/build_package.py", "teams-builder"),
        ("typings/pydub/__init__.pyi", "tooling"),
        (".github/ISSUE_TEMPLATE/bug.md", "tooling"),
        (".github/ISSUE_TEMPLATE/config.yml", "tooling"),
        (".github/PULL_REQUEST_TEMPLATE.md", "tooling"),
        ("apps/harness/README.md", "tooling"),
        (".gitignore", "tooling"),
        ("LICENSE", "prose"),
        ("README.md", "prose"),
        ("AGENTS.md", "repo"),
        ("CONTRIBUTING.md", "repo"),
        ("apps/report-host/src/report_host/app.py", "report-host"),
        ("apps/compute-session/src/compute_session/server.py", "compute-session"),
        ("apps/compute-session/README.md", "tooling"),
        ("pyproject.toml", "all"),
        ("uv.lock", "all"),
        (".github/workflows/ci.yml", "all"),
        ("scripts/ci/plan.py", "all"),
        ("scripts/lint_anti_patterns.sh", "repo"),
        ("scripts/check_test_patches.py", "repo"),
        ("scripts/check_new_sleeps.py", "repo"),
        ("scripts/never_patch.txt", "repo"),
        ("scripts/ci/tests_ran.py", "repo"),
        ("scripts/ci/tests_changed.py", "repo"),
        ("newfile", "all"),
    ],
)
def test_area(path: str, expected: str) -> None:
    assert plan.area(path) == expected


def test_shared_host_lock_check_routes_both_image_builds() -> None:
    suites, jobs = _tests(["scripts/check_report_host_lock.py"])
    assert {"image-notebook-host", "image-report-host"} <= suites
    assert "docker-build" in jobs
    deploy = plan.plan_deploy(["scripts/check_report_host_lock.py"])
    assert deploy["notebook_image"] == deploy["report_image"] == "true"


def _tests(paths: list[str] | None) -> tuple[set[str], set[str]]:
    result = plan.plan_tests(paths)
    return set(json.loads(result["suites"])), set(json.loads(result["jobs"]))


def test_unknown_base_or_root_file_runs_everything() -> None:
    every = (set(plan.ALL_SUITES), set(plan.JOBS))
    assert _tests(None) == every
    assert _tests(["docs/x.md", "pyproject.toml"]) == every


def test_prose_runs_only_the_door() -> None:
    assert _tests(["README.md", "CHANGELOG.md"]) == ({"door"}, {"pytest-light"})


def test_a_docs_page_runs_the_tests_that_read_the_docs() -> None:
    suites, jobs = _tests(["docs/self-hosting.md"])
    assert suites == {"core", "parity", "door"}, "the docs knowledge and parity tests"
    assert jobs == {"pytest-db", "pytest-light"}


def test_delete_place_names_runs_both_readers() -> None:
    paths = ["web/src/mock/fixtures/delete-place-names.json"]
    suites, jobs = _tests(paths)
    assert suites == {"spa", "web", "door"}
    assert jobs == {"web", "pytest-db-settled", "pytest-light"}
    legs = json.loads(plan.plan_tests(paths)["pytest-db-settled"])["include"]
    assert [leg["suite"] for leg in legs] == ["web"]


def test_web_adapter_change_runs_only_its_suites() -> None:
    paths = ["packages/adapters/web/daimon/adapters/web/app.py"]
    suites, jobs = _tests(paths)
    assert suites == {"web", "parity", "lint", "shard-check", "image-daimon", "door"}
    assert jobs == {
        "lint",
        "pytest-db",
        "pytest-db-settled",
        "pytest-light",
        "shard-check",
        "docker-build",
        "image-smoke",
    }
    # Only the selected legs start, and the door's whatever the change.
    result = plan.plan_tests(paths)
    legs = {job: json.loads(result[job])["include"] for job in plan.MATRICES}
    assert [leg["suite"] for leg in legs["pytest-db"]] == ["parity"]
    assert [leg["suite"] for leg in legs["pytest-db-settled"]] == ["web"]
    assert legs["pytest-light"] == [{"suite": "door", "paths": "packages/door"}]


def test_a_workflow_change_runs_the_repo_tests_and_the_door() -> None:
    suites, jobs = _tests([".github/workflows/deploy.yml", "tests/test_ci_plan.py"])
    assert suites == {"core", "lint", "shard-check", "door"}
    assert jobs == {"lint", "pytest-db", "pytest-light", "shard-check"}
    legs = json.loads(plan.plan_tests([".github/workflows/deploy.yml"])["pytest-db"])["include"]
    assert {leg["suite"] for leg in legs} == {"core"}


def test_without_a_base_every_leg_runs() -> None:
    result = plan.plan_tests(None)
    for job, legs in plan.MATRICES.items():
        assert json.loads(result[job]) == {"include": legs}


def test_test_helpers_run_every_pytest_job() -> None:
    _, jobs = _tests(["packages/testing/daimon/testing/asgi.py"])
    assert jobs == set(plan.JOBS) - {
        "web",
        "docker-build",
        "harness-image",
        "harness-pool",
        "eval-sandbox-image",
        "migration-upgrade",
        # It installs the door's wheel alone: no test helper is there.
        "door-standalone",
    }


def test_the_pool_job_runs_for_the_harness_and_its_compose_service_only() -> None:
    for path in ("apps/harness/src/daimon_harness/pool.py", "docker-compose.yml"):
        assert "harness-pool" in _tests([path])[1], path
    for path in ("docs/quickstart.md", "packages/core/daimon/core/x.py"):
        assert "harness-pool" not in _tests([path])[1], path


def test_a_migration_runs_the_upgrade_check_and_nothing_else_does() -> None:
    _, jobs = _tests(["packages/core/alembic/versions/0220_x.py"])
    assert "migration-upgrade" in jobs
    _, jobs = _tests(["packages/core/daimon/core/_models.py"])
    assert "migration-upgrade" in jobs, "a change to the table models can need a migration"
    _, jobs = _tests(["packages/core/daimon/core/stores/domain.py"])
    assert "migration-upgrade" not in jobs
    _, jobs = _tests(["packages/adapters/slack/daimon/adapters/slack/app.py"])
    assert "migration-upgrade" not in jobs
    _, jobs = _tests(["scripts/ci/migration_upgrade.py"])
    assert jobs == {"lint", "migration-upgrade", "pytest-light"}
    _, jobs = _tests(["tests/simulated/test_discord.py"])
    assert "image-smoke" in jobs
    _, jobs = _tests(["scripts/ci/image_tls_check.py"])
    assert jobs == {"lint", "docker-build", "image-smoke", "pytest-db", "pytest-light"}, (
        "the check's own test"
    )


_DOOR_SUITES = {"door", "door-standalone", "core", "mcp", "lint"}


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("packages/door/daimon_door/_door.py", _DOOR_SUITES | {"discord", "image-daimon"}),
        ("packages/testing/daimon/testing/door_fixtures/CONTRACT.md", _DOOR_SUITES),
        ("docs/examples/fastmcp_server.py", _DOOR_SUITES),
    ],
)
def test_a_door_change_runs_the_door_and_its_importers(path: str, expected: set[str]) -> None:
    suites, _ = _tests([path])
    assert suites == expected, path


def test_a_journey_file_runs_the_journeys() -> None:
    suites, _ = _tests(["tests/parity/test_j3_handover_e2e.py"])
    assert "journeys" in suites


def test_jobs_match_ci_yml() -> None:
    jobs = _ci()
    for name, owned in plan.JOBS.items():
        job = jobs[name]
        assert job["needs"] == "changes"
        assert f"contains(fromJSON(needs.changes.outputs.jobs), '{name}')" in job["if"]
        legs = plan.matrix_legs(job)
        if legs and "suite" in legs[0]:
            assert {leg["suite"] for leg in legs} == set(owned), name
    selected = {
        "changes",
        "conventions",
        "tests-changed",
        "journeys-offline",
        "tests-ran",
        "settled-tests",
        "docker-publish-candidate",
        "staging-quiet",
        "deploy-gcp",
    }
    assert set(jobs) == set(plan.JOBS) | selected


def test_planned_matrices_come_from_the_changes_job() -> None:
    jobs = _ci()
    for name in plan.MATRICES:
        expression = f"needs.changes.outputs.{name}"
        assert jobs[name]["strategy"]["matrix"] == f"${{{{ fromJSON({expression}) }}}}"
        assert jobs["changes"]["outputs"][name] == f"${{{{ steps.plan.outputs.{name} }}}}"
    # A required check: it always runs and skips its steps instead.
    assert "if" not in jobs["journeys-offline"]
    for step in jobs["journeys-offline"]["steps"]:
        assert "contains(fromJSON(needs.changes.outputs.suites), 'journeys')" in step["if"], step


# Test files must not import a leaf area's package unless the planner selects their
# suite for that area, or a change there would skip the tests that cover it.
_LEAVES = {
    "web": "daimon.adapters.web",
    "harness": "daimon_harness",
    "notebook-host": "notebook_host",
    "report-host": "report_host",
    "compute-session": "compute_session",
    "door-runtime": "daimon_door",
}


def _suite_files() -> dict[str, set[Path]]:
    files: dict[str, set[Path]] = {}
    for job in _ci().values():
        for leg in plan.matrix_legs(job):
            if "suite" not in leg or "paths" not in leg:
                continue
            found = files.setdefault(leg["suite"], set())
            for pattern in str(leg["paths"]).split():
                for match in _ROOT.glob(pattern):
                    found.update([match] if match.is_file() else match.rglob("*.py"))
    testing = set((_ROOT / "packages/testing").rglob("*.py"))
    for suite in plan.DAIMON:
        files.setdefault(suite, set()).update(testing)
    return files


def _imports(source: str) -> set[str]:
    """Every absolute module a source imports, anywhere in it: `from a.b import c` imports
    `a.b` and `a.b.c`, since `c` may be a module."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            found.add(node.module)
            found.update(f"{node.module}.{alias.name}" for alias in node.names)
    return found


def _within(module: str, package: str) -> bool:
    return module == package or module.startswith(f"{package}.")


def _imports_leaf(path: Path, leaf: str) -> bool:
    text = path.read_text(encoding="utf-8")
    if not all(part in text for part in leaf.split(".")):
        return False  # cannot import it: skip the parse
    return any(_within(module, leaf) for module in _imports(text))


@pytest.mark.parametrize("leaf", sorted(_LEAVES))
def test_leaf_packages_are_imported_only_by_selected_suites(leaf: str) -> None:
    offenders = sorted(
        f"{suite}: {path.relative_to(_ROOT)}"
        for suite, paths in _suite_files().items()
        if suite not in plan.SUITES[leaf]
        for path in paths
        if _imports_leaf(path, _LEAVES[leaf])
    )
    assert not offenders


def test_the_import_scan_finds_every_form_of_import() -> None:
    source = """
from daimon.adapters.web.app import create_app
from daimon.adapters import web
import daimon_harness.runner as runner
from . import notebook_host

def later():
    import report_host
"""
    found = _imports(source)
    assert {"daimon.adapters.web.app", "daimon.adapters.web", "daimon_harness.runner"} <= found
    assert "report_host" in found, "an import inside a function counts"
    assert not any(_within(m, "notebook_host") for m in found), "a relative import is local"
    assert not _within("daimon.adapters.webhooks", "daimon.adapters.web")


#: The shared repository root the source scans import, and the module it comes from.
_SHARED_ROOT = ("daimon.testing.source_scan", "REPO_ROOT")


class _PathReads:
    """The repository paths a source reads through `Path(__file__)` or the shared
    `REPO_ROOT`: chains of `/` and `.joinpath` over string constants that start at
    `Path(__file__)` (with `.resolve()`, `.parent` and `.parents[N]` as they come), at the
    imported `REPO_ROOT` (under any name), or at a name assigned one. An f-string part ends
    the chain at its first placeholder. Only paths that exist inside the repository
    count."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.names: dict[str, tuple[Path, bool]] = {}

    def _parts(self, node: ast.expr) -> tuple[str, bool] | None:
        """A string constant, or an f-string's text before its first placeholder (and that
        the chain stops there)."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value, False
        if isinstance(node, ast.JoinedStr):
            head = itertools.takewhile(lambda v: isinstance(v, ast.Constant), node.values)
            return "".join(str(cast("ast.Constant", v).value) for v in head), True
        return None

    def target(self, node: ast.expr) -> tuple[Path, bool] | None:
        """Where `node` points, and whether its chain stopped at a placeholder."""
        match node:
            case ast.Call(func=ast.Name(id="Path"), args=[ast.Name(id="__file__")]):
                return self.path, False
            case ast.Name(id=name):
                return self.names.get(name)
            case ast.Call(func=ast.Attribute(value=base, attr="resolve"), args=[]):
                return self.target(base)
            case ast.Attribute(value=base, attr="parent"):
                found = self.target(base)
                return found and (found[0].parent, found[1])
            case ast.Subscript(
                value=ast.Attribute(value=base, attr="parents"), slice=ast.Constant(value=int(up))
            ):
                found = self.target(base)
                if found is None or up >= len(found[0].parents):
                    return None
                return found[0].parents[up], found[1]
            case ast.BinOp(left=base, op=ast.Div(), right=part):
                return self._joined(base, [part])
            case ast.Call(func=ast.Attribute(value=base, attr="joinpath"), args=parts):
                return self._joined(base, parts)
            case _:
                return None

    def _joined(self, base: ast.expr, parts: list[ast.expr]) -> tuple[Path, bool] | None:
        found = self.target(base)
        if found is None:
            return None
        at, stopped = found
        for part in parts:
            text = None if stopped else self._parts(part)
            if text is None:
                return at, True
            at, stopped = at / text[0], text[1]
        return at, stopped

    def reads(self, source: str) -> set[str]:
        tree = ast.parse(source)
        module, name = _SHARED_ROOT
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == module and not node.level:
                for alias in node.names:
                    if alias.name == name:
                        self.names[alias.asname or name] = (_ROOT, False)
        assigns = sorted(
            (n for n in ast.walk(tree) if isinstance(n, ast.Assign | ast.AnnAssign)),
            key=lambda n: (n.lineno, n.col_offset),
        )
        for node in assigns:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            found = node.value and self.target(node.value)
            for name in (t.id for t in targets if isinstance(t, ast.Name)):
                if found:
                    self.names[name] = found
        inner = {
            id(child)
            for node in ast.walk(tree)
            for child in (
                [node.left]
                if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)
                else [node.func.value]
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "joinpath"
                else []
            )
        }
        out: set[str] = set()
        for node in ast.walk(tree):
            chain = isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)
            chain = chain or (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "joinpath"
            )
            if not chain or id(node) in inner or (found := self.target(node)) is None:
                continue
            at = found[0].resolve()
            if at.is_relative_to(_ROOT) and at.exists() and at != _ROOT:
                out.add(at.relative_to(_ROOT).as_posix() + ("/" if at.is_dir() else ""))
        return out


@functools.cache
def _reads(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    scanned = "__file__" in text or _SHARED_ROOT[0] in text
    return _PathReads(path).reads(text) if scanned else set()


_SAMPLE = _ROOT / "packages/core/tests/test_sample.py"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ('ROOT = Path(__file__).parents[3]\nROOT / "docs" / "self-hosting.md"', {"docs/self-hosting.md"}),
        (
            "REPO = Path(__file__).resolve().parents[3]\n"
            'def _page():\n    return REPO / "docs" / "self-hosting.md"',
            {"docs/self-hosting.md"},
        ),
        ('Path(__file__).parents[3].joinpath("docs", "self-hosting.md")', {"docs/self-hosting.md"}),
        ('DOCS = Path(__file__).parents[3] / "docs"\nDOCS / "self-hosting.md"', {"docs/", "docs/self-hosting.md"}),
        ('Path(__file__).parent.parent.parent.parent / "mkdocs.yml"', {"mkdocs.yml"}),
        ('Path(__file__).parents[3] / f"docs/{name}.md" / "x"', {"docs/"}),
        ('Path(__file__).parents[3] / "docs" / "no-such-page.md"', set()),
        ('Path("elsewhere") / "docs" / "self-hosting.md"', set()),
        (
            "from daimon.testing.source_scan import REPO_ROOT\n"
            'REPO_ROOT / "docs" / "self-hosting.md"',
            {"docs/self-hosting.md"},
        ),
        (
            "from daimon.testing.source_scan import REPO_ROOT as _REPO\n"
            'def _page():\n    return _REPO.joinpath("docs", "self-hosting.md")',
            {"docs/self-hosting.md"},
        ),
        ('REPO_ROOT / "docs" / "self-hosting.md"', set()),
    ],
    ids=["named", "renamed-in-a-function", "joinpath", "through-a-name", "parent", "f-string",
         "missing", "not-from-the-file", "shared-root", "shared-root-renamed",
         "a-root-not-imported"],
)  # fmt: skip
def test_the_read_scan_finds_reads_in_sample_source(source: str, expected: set[str]) -> None:
    assert _PathReads(_SAMPLE).reads(source) == expected


def test_files_a_suite_reads_select_it() -> None:
    offenders = sorted(
        f"{suite}: {path.relative_to(_ROOT)} reads {read}"
        for suite, paths in _suite_files().items()
        for path in paths
        for read in _reads(path)
        if (name := plan.area(read)) != "all" and suite not in plan.SUITES[name]
    )
    assert not offenders


def test_deploy_without_a_base_refreshes_everything() -> None:
    full = plan.plan_deploy(None)
    assert full["full"] == "true"
    assert full["workers"] == "all"
    assert plan.plan_deploy(["Dockerfile"]) == full


def test_deploy_yml_inline_full_plan_matches() -> None:
    steps = yaml.safe_load((_ROOT / ".github/workflows/deploy.yml").read_text())["jobs"]["deploy"][
        "steps"
    ]
    run = next(step["run"] for step in steps if step.get("id") == "plan")
    printf = run[run.index("printf '%s\\n'") : run.index("| tee")].replace("\\\n", " ")
    inline = dict(arg.split("=", 1) for arg in shlex.split(printf)[2:])
    assert inline == plan.plan_deploy(None)


_NO_DEPLOY = {
    "daimon_image": "false",
    "notebook_image": "false",
    "report_image": "false",
    "harness_image": "false",
    "mcp": "false",
    "workers": "",
    "reconcile": "",
    "smoke": "false",
    "notebook_vm": "false",
}


@pytest.mark.parametrize(
    ("paths", "expected"),
    [
        (["packages/door/daimon_door/_door.py"], {
            "daimon_image": "true", "notebook_image": "false", "report_image": "false",
            "mcp": "true", "workers": "all", "reconcile": "discord slack teams",
            "smoke": "true", "notebook_vm": "false",
        }),
        (["docs/examples/fastmcp_server.py"], _NO_DEPLOY),
        (["packages/testing/daimon/testing/door_fixtures/CONTRACT.md"], _NO_DEPLOY),
        (["packages/door/tests/test_document.py"], _NO_DEPLOY),
        (["web/src/mock/fixtures/delete-place-names.json"], _NO_DEPLOY),
        (["docs/x.md", "packages/core/tests/test_x.py", "tests/parity/test_y.py"], {
            "daimon_image": "false", "workers": "", "smoke": "false", "notebook_vm": "false",
        }),
        (["packages/adapters/web/daimon/adapters/web/app.py", "web/src/App.tsx"], {
            "daimon_image": "true", "mcp": "false", "workers": "web",
            "reconcile": "", "smoke": "false",
        }),
        (["packages/adapters/slack/daimon/adapters/slack/app.py"], {
            "workers": "slack", "reconcile": "slack", "smoke": "true", "notebook_vm": "false",
        }),
        (["packages/adapters/mcp/daimon/adapters/mcp/server.py"], {
            "mcp": "true", "workers": "", "smoke": "true",
        }),
        (["packages/core/daimon/core/x.py"], {
            "mcp": "true", "workers": "all", "reconcile": "discord slack teams",
            "notebook_image": "false",
        }),
        (["packages/core/daimon/core/evals/sandbox/kubernetes.py"], {
            "daimon_image": "true", "mcp": "false", "workers": "all",
        }),
        (["packages/core/alembic/versions/0100_x.py"], {
            "mcp": "true", "workers": "all", "smoke": "true",
        }),
        ([".github/workflows/deploy.yml"], {
            "full": "false", "workers": "all", "notebook_vm": "true",
            "report_image": "true", "harness_image": "true",
        }),
        (["tests/test_ci_plan.py", ".github/workflows/docs.yml", "deploy/azure/main.bicep"], {
            "daimon_image": "false", "workers": "", "notebook_vm": "false",
        }),
        (["apps/report-host/src/report_host/app.py"], {
            "report_image": "true", "notebook_image": "false", "daimon_image": "false",
            "notebook_vm": "true", "smoke": "false",
        }),
        (["apps/harness/src/daimon_harness/pool.py"], {**_NO_DEPLOY, "harness_image": "true"}),
        # The harness image builds mux too.
        (["packages/mux/mux/drivers/selfhosted/wire.py"], {
            "harness_image": "true", "daimon_image": "true", "workers": "all",
        }),
        (["apps/harness/tests/test_pool.py", "tests/harness_conformance/test_x.py"], _NO_DEPLOY),
    ],
)  # fmt: skip
def test_deploy_refreshes_only_changed_components(
    paths: list[str], expected: dict[str, str]
) -> None:
    result = plan.plan_deploy(paths)
    assert result["full"] == "false"
    assert result == result | expected


_OLD, _NEW = "versions/0001_a.py", "versions/0002_b.py"


@pytest.mark.parametrize(
    ("applied", "target", "run", "staying"),
    [
        ({_OLD: "1"}, {_OLD: "1"}, False, []),
        ({_OLD: "1"}, {_OLD: "1", _NEW: "2"}, True, []),
        ({_OLD: "1"}, {_OLD: "changed"}, True, []),
        ({_OLD: "1", _NEW: "2"}, {_OLD: "1"}, False, [_NEW]),
        ({_OLD: "1", _NEW: "2"}, {_OLD: "1", "versions/0002_c.py": "3"}, True, [_NEW]),
        (None, {_OLD: "1"}, True, []),
    ],
    ids=["same", "new", "changed", "rollback", "both", "no-record"],
)
def test_migrations_run_only_for_a_target_that_brings_some(
    applied: dict[str, str] | None, target: dict[str, str], run: bool, staying: list[str]
) -> None:
    assert plan.plan_migrate(applied, target) == (run, staying)


def test_a_rollback_in_a_shallow_checkout_names_the_migrations_that_stay(tmp_path: Path) -> None:
    def git(*args: str, cwd: Path) -> str:
        identity = ("-c", "user.name=t", "-c", "user.email=t@example.test")
        return subprocess.run(
            ["git", *identity, *args], cwd=cwd, check=True, capture_output=True, text=True
        ).stdout.strip()

    origin = tmp_path / "origin"
    versions = origin / plan.VERSIONS
    versions.mkdir(parents=True)
    git("init", "-q", "-b", "main", cwd=origin)
    git("config", "uploadpack.allowAnySHA1InWant", "true", cwd=origin)
    shas = []
    for name, schema in (
        ("0001_a.py", "expand"),
        ("0002_b.py", "expand"),
        ("0003_c.py", "contract"),
    ):
        (versions / name).write_text(f'"""x\n\nschema: {schema}\n"""\n')
        git("add", "-A", cwd=origin)
        git("commit", "-qm", name, cwd=origin)
        shas.append(git("rev-parse", "HEAD", cwd=origin))
    git("clone", "-q", "--depth=1", origin.as_uri(), "clone", cwd=tmp_path)
    git("fetch", "-q", "--depth=1", "origin", shas[0], cwd=tmp_path / "clone")

    def decide(base: str) -> tuple[str, str]:
        output, summary = tmp_path / "output", tmp_path / "summary"
        output.write_text("")
        summary.write_text("")
        subprocess.run(
            [sys.executable, str(_ROOT / "scripts/ci/plan.py"), "migrate", "--base", base,
             "--head", shas[0]],
            cwd=tmp_path / "clone", check=True, capture_output=True,
            env={**os.environ, "GITHUB_OUTPUT": str(output), "GITHUB_STEP_SUMMARY": str(summary)},
        )  # fmt: skip
        return output.read_text(), summary.read_text()

    # The middle commit is in neither the shallow clone nor its fetch.
    output, summary = decide(shas[1])
    assert output == "migrate=false\n"
    assert "- `0002_b.py`\n" in summary and "0003_c.py" not in summary
    output, summary = decide(shas[2])
    assert output == "migrate=false\n"
    assert "- `0003_c.py` **schema: contract" in summary
    assert decide("")[0] == decide("f" * 40)[0] == "migrate=true\n"


def _executable(path: Path, body: str) -> None:
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o700)


@pytest.mark.parametrize(
    ("recorded", "have", "fetch", "base"),
    [
        ("a" * 40, True, True, "a" * 40),
        ("a" * 40, False, True, "a" * 40),
        ("a" * 40, False, False, ""),
        ("", True, True, ""),
        ("main", True, True, ""),
        ("a" * 40 + "; true", True, True, ""),
    ],
)
def test_deploy_plan_falls_back_to_a_full_deploy(
    tmp_path: Path, recorded: str, have: bool, fetch: bool, base: str
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _executable(bin_dir / "gcloud", f"printf '%s\\n' {shlex.quote(recorded)}\n")
    _executable(
        bin_dir / "git",
        f'case "$1" in cat-file) exit {0 if have else 1} ;; fetch) exit {0 if fetch else 1} ;; esac\n',
    )
    _executable(bin_dir / "python3", 'printf "%s\\n" "$@"\n')
    output = tmp_path / "outputs"
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/ci/deploy_plan.sh"), "vm", "zone"],
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "GITHUB_OUTPUT": str(output)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    *notice, script, mode, flag, passed = result.stdout.splitlines()
    assert [script, mode, flag, passed] == ["scripts/ci/plan.py", "deploy", "--base", base]
    assert bool(notice) is not bool(base)
    assert output.read_text() == f"base={base}\n", "deploy.yml checks the harness VM against it"


#: Test folders no CI job runs, and why. Each folder that holds a test module is found from
#: the tree: every top `tests` folder under `packages/`, `apps/` and `qa/`, and each folder
#: of the top `tests`, whose own `test_*.py` files count one by one.
_NOT_IN_CI: dict[str, str] = {}


def _test_units() -> set[str]:
    """Every test folder and top-level test file a CI job has to run."""
    units: set[str] = set()
    for tree in ("packages", "apps", "qa"):
        for folder in sorted((_ROOT / tree).rglob("tests")):
            rel = folder.relative_to(_ROOT)
            if (
                folder.is_dir()
                and not {"node_modules", ".venv"} & set(rel.parts)
                and "tests" not in rel.parts[:-1]
                and any(folder.rglob("test_*.py"))
            ):
                units.add(rel.as_posix())
    for path in (_ROOT / "tests").iterdir():
        if (
            path.is_dir()
            and any(path.rglob("test_*.py"))
            or path.is_file()
            and path.name.startswith("test_")
            and path.suffix == ".py"
        ):
            units.add(path.relative_to(_ROOT).as_posix())
    return units


def _destinations() -> set[str]:
    """Every path a ci.yml job hands pytest, globs expanded: a planned leg's `paths`, or the
    paths of a fixed pytest run."""
    named: set[str] = set()
    for job in _ci().values():
        for leg in plan.matrix_legs(job):
            named.update(str(leg.get("paths", "")).split())
        for step in job.get("steps", []):
            for command in pytest_runs(step.get("run", "")):
                named.update(pytest_targets(command))
    return {
        match.relative_to(_ROOT).as_posix()
        for pattern in named
        if "${{" not in pattern and not pattern.startswith(("matrix.", "}}"))
        for match in _ROOT.glob(pattern)
    }


def _run(path: str, destinations: set[str]) -> bool:
    return any(path == d or path.startswith(f"{d}/") for d in destinations)


def test_every_test_folder_has_a_destination() -> None:
    """A test folder or top-level test file no CI job runs is a suite nobody runs: give it a
    leg in `plan.MATRICES`, or name it above with its reason."""
    units, destinations = _test_units(), _destinations()
    assert {"packages/adapters/web/tests", "tests/parity", "tests/test_ci_plan.py"} <= units
    unrun = sorted(path for path in units - set(_NOT_IN_CI) if not _run(path, destinations))
    assert not unrun, f"no CI job runs {unrun}"
    named = sorted(p for p in _NOT_IN_CI if p not in units or _run(p, destinations))
    assert not named, f"named as not run, but gone or run: {named}"


#: Test files no pytest run in ci.yml reaches, and why. Tests marked `contract` are
#: contract.yml's, which a person starts.
_FILES_NOT_IN_CI: dict[str, str] = {
    "defaults/skills/pymc-artifact-style/lint/test_publish_lint.py": (
        "a script, not pytest: the lint job runs it"
    ),
    "tests/judge/test_manual.py": "replays recorded transcripts through a paid judge, by hand",
    "tests/platform_contract/test_platform_validators.py": (
        "sends payloads to the real Slack and Discord with QA bot tokens, by hand"
    ),
}


def _decorator(node: ast.expr) -> ast.expr:
    return node.func if isinstance(node, ast.Call) else node


def _marks(node: ast.expr) -> set[str]:
    """Read the mark itself, leaving decorator arguments to pytest."""
    if isinstance(node, ast.List | ast.Tuple):
        return set().union(*(_marks(item) for item in node.elts))
    mark = _decorator(node)
    if (
        isinstance(mark, ast.Attribute)
        and isinstance(mark.value, ast.Attribute)
        and mark.value.attr == "mark"
    ):
        return {mark.attr}
    return set()


def _scope_marks(body: list[ast.stmt]) -> set[str]:
    marks: set[str] = set()
    for node in body:
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        else:
            continue
        if node.value is not None and any(
            isinstance(target, ast.Name) and target.id == "pytestmark" for target in targets
        ):
            marks = _marks(node.value)
    return marks


def _is_fixture(node: ast.expr) -> bool:
    decorator = _decorator(node)
    if isinstance(decorator, ast.Name):
        return decorator.id == "fixture"
    return isinstance(decorator, ast.Attribute) and decorator.attr == "fixture"


def _test_marks(body: list[ast.stmt], inherited: set[str]) -> list[set[str]]:
    return [
        inherited.union(*(_marks(d) for d in node.decorator_list))
        for node in body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
        and node.name.startswith("test")
        and not any(_is_fixture(d) for d in node.decorator_list)
    ]


@functools.cache
def _deselected_marks() -> set[str]:
    """The marks the default pytest options leave out, bar `contract`: contract.yml runs those."""
    options = tomllib.loads((_ROOT / "pyproject.toml").read_text())
    addopts = options["tool"]["pytest"]["ini_options"]["addopts"]
    return set(re.findall(r"\bnot (\w+)", addopts)) - {"contract"}


def _why_not_run(path: str, text: str, destinations: set[str], slow: set[str]) -> str | None:
    """Why no CI job runs a test of this file; None when one does."""
    unlisted = None if _run(path, destinations) else "no ci.yml job names its folder"
    if "pytestmark" not in text and _has_undecorated_test(text):
        return unlisted

    hidden = _deselected_marks() - ({"slow"} if _run(path, slow) else set())
    tree = ast.parse(text)
    whole = _scope_marks(tree.body)
    tests = _test_marks(tree.body, whole)
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
            class_marks = whole.union(
                _scope_marks(node.body), *(_marks(d) for d in node.decorator_list)
            )
            tests.extend(_test_marks(node.body, class_marks))
    if not tests:
        return "holds no test"
    if unlisted:
        return unlisted
    if all(marks & hidden for marks in tests):
        return _DESELECTED
    return None


def _has_undecorated_test(text: str) -> bool:
    """Fast path for a top-level test with no decorators."""
    decorated = False
    tokens = tokenize.generate_tokens(io.StringIO(text).readline)
    for token in tokens:
        if token.start[1] != 0:
            continue
        word = token.string
        if word == "async":
            word = next(tokens).string
        if word == "def":
            if next(tokens).string.startswith("test") and not decorated:
                return True
            decorated = False
        elif word == "class":
            decorated = False
        elif word == "@":
            decorated = True
    return False


def _slow_targets(jobs: dict[str, Any]) -> set[str]:
    return {
        Path(target).as_posix()
        for job in jobs.values()
        for step in job.get("steps", [])
        for command in pytest_runs(step.get("run", ""))
        if _selects_slow(command)
        for target in pytest_targets(command)
    }


def _selects_slow(command: str) -> bool:
    try:
        words = shlex.split(command)
    except ValueError:
        # The pytest fragment can end with the closing quote of a shell script.
        words = shlex.split(command.rstrip().removesuffix("'").removesuffix('"'))
    return any(word in {"-mslow", "-m=slow"} for word in words) or any(
        option == "-m" and value.strip() == "slow" for option, value in itertools.pairwise(words)
    )


_DESELECTED = "every test has a mark the default options leave out, and no ci.yml run asks for it"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        pytest.param(
            '@pytest.mark.parametrize("n", [1, pytest.param(100, marks=pytest.mark.slow)])\n'
            "def test_sizes(n): ...",
            None,
            id="parameter-mark",
        ),
        pytest.param(
            "@pytest.mark.slow()\nclass TestGroup:\n    async def test_case(self): ...",
            _DESELECTED,
            id="class-mark",
        ),
        pytest.param(
            "pytestmark: list[pytest.MarkDecorator] = [pytest.mark.slow]\ndef test_case(): ...",
            _DESELECTED,
            id="annotated-list",
        ),
        pytest.param(
            "pytestmark: pytest.MarkDecorator = pytest.mark.slow\ndef test_case(): ...",
            _DESELECTED,
            id="annotated-single",
        ),
        pytest.param(
            "@pytest.fixture()\ndef test_client(): ...\n@pytest.mark.slow\ndef test_actual(): ...",
            _DESELECTED,
            id="fixture",
        ),
        pytest.param(
            "@pytest.mark.slow\ndef test_actual():\n    def test_helper(): ...",
            _DESELECTED,
            id="nested-helper",
        ),
        pytest.param(
            "class Helper:\n    def test_helper(self): ...\n"
            "@pytest.mark.slow\ndef test_actual(): ...",
            _DESELECTED,
            id="non-test-class",
        ),
        pytest.param("# def test_old(): ...", "holds no test", id="comment-only"),
        pytest.param('"""\ndef test_example(): ...\n"""', "holds no test", id="docstring-only"),
    ],
)
def test_why_not_run_uses_collected_functions_and_their_marks(
    source: str, expected: str | None
) -> None:
    assert _why_not_run("tests/unit/test_sample.py", source, {"tests/unit"}, set()) == expected


@pytest.mark.parametrize("option", ["-m 'slow'", '-m "slow"', "-mslow", "-m=slow"])
def test_slow_target_understands_shell_spellings(option: str) -> None:
    jobs = {"tests": {"steps": [{"run": f"uv run pytest {option} tests/unit"}]}}
    assert _slow_targets(jobs) == {"tests/unit"}


def test_a_slow_run_of_a_folder_covers_its_files() -> None:
    path = "tests/unit/test_sample.py"
    source = "pytestmark = pytest.mark.slow\ndef test_case(): ..."
    assert _why_not_run(path, source, {"tests"}, {"tests/unit"}) is None


def test_lint_job_runs_the_artifact_self_test() -> None:
    path = "defaults/skills/pymc-artifact-style/lint/test_publish_lint.py"
    assert path in _FILES_NOT_IN_CI
    assert any(path in step.get("run", "").split() for step in _ci()["lint"]["steps"])


def test_every_test_file_is_run_or_named() -> None:
    """The folder test above cannot see an empty file or one whose tests are all deselected.
    Delete the file, name it in a run, or name it above with its reason."""
    listed = subprocess.run(
        ["git", "-C", str(_ROOT), "ls-files", "-co", "--exclude-standard", "*test_*.py"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    files = {p for p in listed if Path(p).name.startswith("test_") and (_ROOT / p).is_file()}
    slow = _slow_targets(_ci())
    destinations = _destinations()
    unrun = {
        path: why
        for path in sorted(files - set(_FILES_NOT_IN_CI))
        if (why := _why_not_run(path, (_ROOT / path).read_text(), destinations, slow))
    }
    assert not unrun, "no CI job runs these:\n" + "\n".join(f"{p}: {w}" for p, w in unrun.items())
    named = sorted(
        path
        for path in _FILES_NOT_IN_CI
        if path not in files
        or not _why_not_run(path, (_ROOT / path).read_text(), destinations, slow)
    )
    assert not named, f"named as not run, but gone or run: {named}"


_ran_spec = importlib.util.spec_from_file_location("tests_ran", _ROOT / "scripts/ci/tests_ran.py")
assert _ran_spec and _ran_spec.loader
tests_ran = importlib.util.module_from_spec(_ran_spec)
_ran_spec.loader.exec_module(tests_ran)


def test_the_final_check_waits_for_every_job_that_reports_tests() -> None:
    jobs = _ci()
    reporting = {
        name
        for name, job in jobs.items()
        for step in job.get("steps", [])
        if str(step.get("with", {}).get("name", "")).endswith("-junit")
    }
    assert set(jobs["tests-ran"]["needs"]) == {"changes"} | reporting
    assert jobs["tests-ran"]["if"] == "${{ !cancelled() }}"
    assert "tests-ran" not in jobs["deploy-gcp"]["needs"]


def test_junit_uploads_require_a_fresh_report_on_reruns() -> None:
    uploads = [
        step["with"]
        for job in _ci().values()
        for step in job.get("steps", [])
        if str(step.get("with", {}).get("name", "")).endswith("-junit")
    ]
    assert uploads
    assert [
        upload["name"]
        for upload in uploads
        if upload.get("overwrite") is not True or upload.get("if-no-files-found") != "error"
    ] == []


def test_each_ci_pytest_run_uploads_its_own_report() -> None:
    for name, job in _ci().items():
        steps = job.get("steps", [])
        paths = [
            step["with"]["path"]
            for step in steps
            if str(step.get("with", {}).get("name", "")).endswith("-junit")
        ]
        reports = set()
        for step in steps:
            for command in pytest_runs(step.get("run", "")):
                found = re.search(r"--junitxml=([^'\n]+?\.xml)", command)
                assert found, (name, command)
                report = Path(found[1]).name
                assert report not in reports, (name, report)
                suite = re.fullmatch(r"matrix\.suite == '([\w-]+)'", step.get("if", ""))
                assert any(
                    fnmatch.fnmatchcase(
                        report, path.replace("${{ matrix.suite }}", suite[1]) if suite else path
                    )
                    for path in paths
                ), (name, report)
                reports.add(report)
        if name == "door-standalone":
            assert "door-standalone-unicode.xml" in reports


def _junit(root: Path, reports: dict[str, tuple[int, int]]) -> Path:
    # Synthetic pytest XML. The artifact name identifies the suite or shard.
    for name, (tests, skipped) in reports.items():
        folder = root / f"{name}-junit"
        folder.mkdir()
        (folder / f"{name}.xml").write_text(
            f'<testsuites><testsuite tests="{tests}" skipped="{skipped}"/></testsuites>'
        )
    return root


@pytest.mark.parametrize(
    ("paths", "results", "reports", "expected"),
    [
        (["README.md"], {}, {"door": (9, 0)}, []),
        (["README.md"], {}, {"door": (9, 9)}, ["door was selected and ran no test"]),
        (["README.md"], {}, {"door": (1, 2)}, ["door was selected and ran no test"]),
        (["README.md"], {}, {}, ["door was selected and ran no test"]),
        (["README.md"], {"pytest-light": "cancelled"}, {"door": (9, 0)},
         ["pytest-light was selected and ended cancelled"]),
        (["README.md"], {"pytest-db": "skipped"}, {"door": (9, 0)}, []),
        (["README.md"], {"changes": "failure"}, {},
         ["changes ended failure, so nobody knows which tests were needed"]),
        (["packages/core/tests/test_x.py"], {}, None, []),
        (["packages/core/tests/test_x.py"], {}, {"core-shard-0": (0, 0)}, []),
        (["packages/core/tests/test_x.py"], {}, {"core-shard-0": (0, 0), "core-shard-1": (0, 0)},
         ["core was selected and ran no test"]),
        (["packages/core/tests/test_x.py"], {}, {"mux-standalone": (4, 4)},
         ["mux-standalone was selected and ran no test"]),
    ],
    ids=["docs-only", "all-skipped", "negative-count", "no-report", "cancelled", "not-selected", "changes-failed", "everything",
         "one-empty-part", "every-part-empty", "standalone"],
)  # fmt: skip
def test_selected_tests_must_succeed_and_run(
    tmp_path: Path,
    paths: list[str],
    results: dict[str, str],
    reports: dict[str, tuple[int, int]] | None,
    expected: list[str],
) -> None:
    needs: dict[str, Any] = {name: {"result": "success"} for name in _ci()["tests-ran"]["needs"]}
    needs["changes"]["outputs"] = plan.plan_tests(paths)
    needs |= {name: {"result": result} for name, result in results.items()}
    full = {
        "core-shard-0": (3, 1), "core-shard-1": (5, 0), "mcp-shard-0": (1, 0), "slack-shard-0": (1, 0),
        "teams-shard-0": (1, 0), "web-shard-0": (1, 0), "parity-shard-0": (1, 0),
        "simulated-shard-0": (1, 0), "recorded-shard-0": (1, 0), "discord-shard-1": (1, 0),
        "staging-config-enabled": (1, 0), "journeys-mux": (1, 0), "mux": (1, 0),
        "mux-standalone": (1, 0), "compute-session": (1, 0), "door": (1, 0),
        "image-smoke": (1, 0),
    }  # fmt: skip
    given = (reports or {}) if paths == ["README.md"] else full | (reports or {})
    counts, errors = tests_ran.ran(_junit(tmp_path, given))
    assert errors == [
        f"{name}-junit/{name}.xml ran no test"
        for name, (tests, skipped) in sorted(given.items())
        if tests <= skipped and "-shard-" not in name
    ]
    assert tests_ran.problems(needs, counts) == expected


@pytest.mark.parametrize("flat", [False, True], ids=["several-artifacts", "lone-artifact"])
@pytest.mark.parametrize("skipped", [0, 2], ids=["ran", "all-skipped"])
def test_reports_in_one_artifact_count_toward_the_same_suite(
    tmp_path: Path, flat: bool, skipped: int
) -> None:
    folder = tmp_path if flat else tmp_path / "report-host-junit"
    folder.mkdir(exist_ok=True)
    (folder / "report-host.xml").write_text('<testsuite tests="4" skipped="1"/>')
    browser = folder / "report-host-browser.xml"
    browser.write_text(f'<testsuite tests="2" skipped="{skipped}"/>')
    counts, errors = tests_ran.ran(tmp_path)
    assert counts == {"report-host": 5 - skipped}
    assert errors == ([f"{browser.relative_to(tmp_path)} ran no test"] if skipped else [])


@pytest.mark.parametrize("flat", [False, True], ids=["several-artifacts", "lone-artifact"])
def test_door_unicode_report_counts_toward_standalone(tmp_path: Path, flat: bool) -> None:
    folder = tmp_path if flat else tmp_path / "door-standalone-junit"
    folder.mkdir(exist_ok=True)
    (folder / "door-standalone.xml").write_text('<testsuite tests="4" skipped="1"/>')
    (folder / "door-standalone-unicode.xml").write_text('<testsuite tests="18" skipped="0"/>')
    counts, errors = tests_ran.ran(tmp_path)
    assert counts == {"door-standalone": 21}
    assert errors == []


@pytest.mark.parametrize(
    ("with_report", "lines"),
    [(False, ["no tests selected"]), (True, ["door: 8", "8 tests ran"])],
    ids=["nothing-selected", "lone-door-artifact"],
)
def test_tests_ran_cli_reports_totals_in_the_job_summary(
    tmp_path: Path, with_report: bool, lines: list[str]
) -> None:
    # The downloader writes a lone artifact directly to the target directory.
    outputs = {"suites": "[]", "jobs": "[]"}
    if with_report:
        (tmp_path / "door.xml").write_text('<testsuite tests="9" skipped="1"/>')
        outputs = plan.plan_tests(["README.md"])
    summary = tmp_path / "summary.md"
    summary.write_text("Earlier summary\n")
    needs = {
        "changes": {"result": "success", "outputs": outputs},
        "pytest-light": {"result": "success" if with_report else "skipped"},
    }
    result = subprocess.run(
        [sys.executable, str(_ROOT / "scripts/ci/tests_ran.py"), str(tmp_path)],
        env={**os.environ, "NEEDS": json.dumps(needs), "GITHUB_STEP_SUMMARY": str(summary)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.splitlines() == lines
    assert summary.read_text().splitlines() == ["Earlier summary", *(f"- {line}" for line in lines)]


@pytest.mark.parametrize(
    "xml",
    [
        "<testsuites><testsuite",
        "",
        '<testsuites><testsuite tests="3"/><testsuite tests="invalid"/></testsuites>',
    ],
    ids=["truncated", "empty", "non-numeric"],
)
def test_tests_ran_cli_reports_bad_xml_alongside_other_findings(tmp_path: Path, xml: str) -> None:
    # Synthetic reports, including a bad file that sorts before the valid one.
    (tmp_path / "bad.xml").write_text(xml)
    (tmp_path / "door.xml").write_text('<testsuite tests="9" skipped="1"/>')
    summary = tmp_path / "summary.md"
    needs = {
        "changes": {
            "result": "success",
            "outputs": {
                "jobs": '["pytest-light", "pytest-db"]',
                "suites": '["door", "core"]',
            },
        },
        "pytest-light": {"result": "success"},
        "pytest-db": {"result": "skipped"},
    }
    result = subprocess.run(
        [sys.executable, str(_ROOT / "scripts/ci/tests_ran.py"), str(tmp_path)],
        env={**os.environ, "NEEDS": json.dumps(needs), "GITHUB_STEP_SUMMARY": str(summary)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert result.stderr == ""
    assert result.stdout.splitlines()[:2] == ["door: 8", "8 tests ran"]
    for finding in ("bad.xml", "pytest-db was selected and ended skipped"):
        assert any(
            line.startswith("::error ") and finding in line for line in result.stdout.splitlines()
        )
        assert finding in summary.read_text()
