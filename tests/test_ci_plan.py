"""scripts/ci/plan.py: which CI jobs a change runs and what a staging deploy refreshes."""

import importlib.util
import json
import os
import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("ci_plan", _ROOT / "scripts/ci/plan.py")
assert _spec and _spec.loader
plan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(plan)


def _ci() -> dict[str, Any]:
    return yaml.safe_load((_ROOT / ".github/workflows/ci.yml").read_text())["jobs"]


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("README.md", "prose"),
        ("docs/quickstart.md", "docs"),
        ("docs/mcp-tools.md", "docs"),
        ("defaults/skills/x/SKILL.md", "core"),
        ("packages/adapters/web/daimon/adapters/web/app.py", "web"),
        ("packages/adapters/web/README.md", "web"),
        ("web/src/App.tsx", "spa"),
        ("tests/parity/test_x.py", "parity"),
        ("tests/simulated/test_x.py", "simulated"),
        ("tests/golden/turn.json", "golden"),
        ("packages/testing/daimon/testing/asgi.py", "testing"),
        ("packages/core/daimon/core/x.py", "core"),
        ("packages/core/alembic/versions/0100_x.py", "migrations"),
        ("packages/core/daimon/core/_models.py", "migrations"),
        ("alembic.ini", "migrations"),
        ("tests/test_ci_plan.py", "repo"),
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
        ("architecture.toml", "tooling"),
        ("packages/core/daimon/core/turn/AGENTS.md", "tooling"),
        ("packages/core/daimon/core/turn/CLAUDE.md", "tooling"),
        ("packages/mux/mux/CLAUDE.md", "tooling"),
        ("CLAUDE.md", "prose"),
        ("LICENSE", "prose"),
        ("apps/report-host/src/report_host/app.py", "report-host"),
        ("apps/compute-session/src/compute_session/server.py", "compute-session"),
        ("apps/compute-session/README.md", "tooling"),
        ("pyproject.toml", "all"),
        ("uv.lock", "all"),
        (".github/workflows/ci.yml", "all"),
        ("scripts/ci/plan.py", "all"),
        ("newfile", "all"),
    ],
)
def test_area(path: str, expected: str) -> None:
    assert plan.area(path) == expected


def _tests(paths: list[str] | None) -> tuple[set[str], set[str]]:
    result = plan.plan_tests(paths)
    return set(json.loads(result["suites"])), set(json.loads(result["jobs"]))


def test_unknown_base_or_root_file_runs_everything() -> None:
    every = (set(plan.ALL_SUITES), set(plan.JOBS))
    assert _tests(None) == every
    assert _tests(["docs/x.md", "pyproject.toml"]) == every


def test_prose_runs_nothing() -> None:
    assert _tests(["README.md", "CHANGELOG.md"]) == (set(), set())


def test_a_docs_page_runs_the_docs_knowledge_tests() -> None:
    suites, jobs = _tests(["docs/self-hosting.md"])
    assert suites == {"core"} and jobs == {"pytest-db"}, "tests/test_docs_knowledge.py reads docs/"


def test_web_adapter_change_runs_only_its_suites() -> None:
    paths = ["packages/adapters/web/daimon/adapters/web/app.py"]
    suites, jobs = _tests(paths)
    assert suites == {"web", "parity", "lint", "shard-check", "image-daimon"}
    assert jobs == {"lint", "pytest-db", "shard-check", "docker-build", "image-smoke"}
    # Only the selected legs start.
    result = plan.plan_tests(paths)
    legs = {job: json.loads(result[job])["include"] for job in plan.MATRICES}
    assert [leg["suite"] for leg in legs["pytest-db"]] == ["web", "parity"]
    assert legs["pytest-light"] == []


def test_a_workflow_change_runs_only_the_repo_tests() -> None:
    suites, jobs = _tests([".github/workflows/deploy.yml", "tests/test_ci_plan.py"])
    assert suites == {"core", "lint", "shard-check"}
    assert jobs == {"lint", "pytest-db", "shard-check"}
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
        "migration-upgrade",
    }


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
    assert jobs == {"lint", "migration-upgrade"}
    _, jobs = _tests(["tests/simulated/test_discord.py"])
    assert "image-smoke" in jobs
    _, jobs = _tests(["scripts/ci/image_tls_check.py"])
    assert jobs == {"lint", "docker-build", "image-smoke"}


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
        "journeys-offline",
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
    "web": r"daimon\.adapters\.web\b",
    "harness": r"\bdaimon_harness\b",
    "notebook-host": r"\bnotebook_host\b",
    "report-host": r"\breport_host\b",
    "compute-session": r"\bcompute_session\b",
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


@pytest.mark.parametrize("leaf", sorted(_LEAVES))
def test_leaf_packages_are_imported_only_by_selected_suites(leaf: str) -> None:
    pattern = re.compile(rf"^\s*(from|import)\s+{_LEAVES[leaf]}", re.M)
    offenders = sorted(
        f"{suite}: {path.relative_to(_ROOT)}"
        for suite, paths in _suite_files().items()
        if suite not in plan.SUITES[leaf]
        for path in paths
        if pattern.search(path.read_text(encoding="utf-8"))
    )
    assert not offenders


# Reads through `Path(__file__).parents[N] / "..."`, directly or through a name bound to it.
_ANCHOR = re.compile(r"^(\w+)\s*=\s*Path\(__file__\)(?:\.resolve\(\))?\.parents\[(\d+)\]\s*$", re.M)
_READ = re.compile(
    r"(?:Path\(__file__\)(?:\.resolve\(\))?\.parents\[(\d+)\]|\b(\w+))((?:\s*/\s*f?\"[^\"{]*\"?)+)"
)
_PART = re.compile(r"\"([^\"{]*)")


def _reads(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    anchors = {name: int(level) for name, level in _ANCHOR.findall(text)}
    found: set[str] = set()
    for level, name, chain in _READ.findall(text):
        up = int(level) if level else anchors.get(name)
        if up is None or up >= len(path.parents):
            continue
        target = (path.parents[up] / "/".join(_PART.findall(chain))).resolve()
        if target.is_relative_to(_ROOT) and target.exists():
            found.add(target.relative_to(_ROOT).as_posix() + ("/" if target.is_dir() else ""))
    return found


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


@pytest.mark.parametrize(
    ("paths", "expected"),
    [
        (["docs/x.md", "packages/core/tests/test_x.py", "tests/parity/test_y.py"], {
            "daimon_image": "false", "workers": "", "smoke": "false", "notebook_vm": "false",
        }),
        (["packages/adapters/web/daimon/adapters/web/app.py", "web/src/App.tsx"], {
            "daimon_image": "true", "migrate": "false", "mcp": "false", "workers": "web",
            "reconcile": "", "smoke": "false",
        }),
        (["packages/adapters/slack/daimon/adapters/slack/app.py"], {
            "workers": "slack", "reconcile": "slack", "smoke": "true", "notebook_vm": "false",
        }),
        (["packages/adapters/mcp/daimon/adapters/mcp/server.py"], {
            "mcp": "true", "migrate": "false", "workers": "", "smoke": "true",
        }),
        (["packages/core/daimon/core/x.py"], {
            "migrate": "false", "mcp": "true", "workers": "all", "reconcile": "discord slack teams",
            "notebook_image": "false",
        }),
        (["packages/core/alembic/versions/0100_x.py"], {
            "migrate": "true", "mcp": "true", "workers": "all", "smoke": "true",
        }),
        ([".github/workflows/deploy.yml"], {
            "full": "false", "migrate": "true", "workers": "all", "notebook_vm": "true",
            "report_image": "true",
        }),
        (["tests/test_ci_plan.py", ".github/workflows/docs.yml", "deploy/azure/main.bicep"], {
            "daimon_image": "false", "migrate": "false", "workers": "", "notebook_vm": "false",
        }),
        (["apps/report-host/src/report_host/app.py"], {
            "report_image": "true", "notebook_image": "false", "daimon_image": "false",
            "notebook_vm": "true", "smoke": "false",
        }),
    ],
)  # fmt: skip
def test_deploy_refreshes_only_changed_components(
    paths: list[str], expected: dict[str, str]
) -> None:
    result = plan.plan_deploy(paths)
    assert result["full"] == "false"
    assert result == result | expected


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
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/ci/deploy_plan.sh"), "vm", "zone"],
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    *notice, script, mode, flag, passed = result.stdout.splitlines()
    assert [script, mode, flag, passed] == ["scripts/ci/plan.py", "deploy", "--base", base]
    assert bool(notice) is not bool(base)


#: Files a mapped model README maps to an action that are not in the repo yet, by folder, and
#: which code will put them there. Remove an entry when its file lands.
NOT_YET_IN_REPO = {
    "formal/data_copy/": {
        "packages/adapters/discord/daimon/adapters/discord/data_changes.py": "the chat "
        "process's marks",
    },
}


@pytest.mark.parametrize("folder", sorted(plan.MAPPED_MODELS))
def test_every_action_the_mapped_models_map_names_its_code(folder: str) -> None:
    """Each row of a mapped folder's README "Action to code" names a file, and each named file
    exists (a glob matches one) unless listed as not built yet; a listed one that exists must
    leave the list. `plan formal` reads the same table, so the job's trigger cannot drift from
    it."""
    rows = plan.mapped_code(folder)
    assert rows
    assert [action for action, paths in rows.items() if not paths] == []
    named = {p for paths in rows.values() for p in paths}
    pending = set(NOT_YET_IN_REPO.get(folder, {}))
    assert pending <= named
    files = [f.relative_to(_ROOT).as_posix() for f in _ROOT.glob("packages/**/*.py")]
    found = {p for p in named if any(plan.matches(p, f) for f in files)}
    assert sorted(named - found - pending) == []
    assert sorted(found & pending) == []


def _formal(paths: list[str] | None) -> tuple[str, str]:
    got = plan.plan_formal(paths)
    return got["models"], got["data_copy"]


@pytest.mark.parametrize(
    ("paths", "expected"),
    [
        (None, ("true", "true")),
        ([], ("false", "false")),
        (["docs/quickstart.md", "packages/core/daimon/core/turn/run.py"], ("false", "false")),
        (["formal/discord_install/Install.tla"], ("true", "false")),
        (["formal/data_copy/CopyDebt.tla"], ("false", "true")),
        (["formal/expected.tsv"], ("true", "true")),
        ([".github/workflows/formal-models.yml"], ("true", "true")),
        (["packages/data/daimon/data/copy/store.py"], ("true", "true")),
        (["packages/data/daimon/data/sources/lifecycle.py"], ("true", "false")),
        (["packages/data/daimon/data/store/read.py"], ("false", "true")),
        (["packages/core/alembic/versions/0301_copy_work.py"], ("false", "true")),
        (["packages/data/daimon/data/connectors/discord/run.py"], ("false", "true")),
        (["packages/adapters/discord/daimon/adapters/discord/audience_sync.py"], ("false", "true")),
        (["packages/core/alembic/versions/0260_discord_audience_changes.py"], ("false", "true")),
        (["packages/data/daimon/data/store/write.py"], ("false", "false")),
        (["packages/data/daimon/data/connectors/chat.py"], ("false", "false")),
    ],
)
def test_plan_formal_runs_a_model_job_only_for_what_it_checks(
    paths: list[str] | None, expected: tuple[str, str]
) -> None:
    assert _formal(paths) == expected


@pytest.mark.parametrize(("folder", "job"), sorted(plan.MAPPED_MODELS.items()))
def test_every_file_the_mapped_models_map_runs_their_job(folder: str, job: str) -> None:
    for paths in plan.mapped_code(folder).values():
        for path in paths:
            example = path.replace("**", "/run.py").replace("*", "0300")
            assert plan.plan_formal([example])[job] == "true", path


def test_the_mapped_paths_come_from_the_readme_table() -> None:
    readme = "## Action to code\n\n| Model action | Code |\n| --- | --- |\n| `A` | `f` (`packages/x/y.py`) |\n| `B` | none |\n\n## Next\n| `C` | `packages/z.py` |\n"
    assert plan.mapped_code("formal/data_copy/", readme) == {"`A`": ("packages/x/y.py",), "`B`": ()}
