"""Keep the CI verdict and image-promotion gates linked as workflows evolve."""

import glob
import importlib.util
import json
import os
import re
import shlex
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts import canary
from scripts.ci import plan, promotable
from scripts.release import proposal

_WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"
_ROOT = _WORKFLOWS.parents[1]

#: deploy.yml appends this to every step after its freshness check
#: (`test_a_superseded_deploy_skips_every_later_step`); its own condition is the rest.
_FRESHNESS = " && steps.fresh.outputs.superseded != 'true'"


def without_freshness(condition: str) -> str:
    own = condition.removesuffix(_FRESHNESS)
    return own[1:-1] if own != condition and own.startswith("(") and own.endswith(")") else own


def _workflow(name: str) -> dict[str, Any]:
    return yaml.safe_load((_WORKFLOWS / name).read_text())


_spec = importlib.util.spec_from_file_location("ci_plan", _ROOT / "scripts/ci/plan.py")
assert _spec and _spec.loader
_plan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_plan)
_runs_spec = importlib.util.spec_from_file_location(
    "workflow_pytest_runs", _ROOT / "tests/workflow_pytest_runs.py"
)
assert _runs_spec and _runs_spec.loader
_runs = importlib.util.module_from_spec(_runs_spec)
_runs_spec.loader.exec_module(_runs)
pytest_runs = _runs.pytest_runs
pytest_targets = _runs.pytest_targets


def _legs(job: dict[str, Any]) -> list[dict[str, Any]]:
    return _plan.matrix_legs(job)


def _pytest_commands(job: dict[str, Any]) -> list[str]:
    """Every `uv run pytest` command of a job, once per matrix leg with the leg's values filled in."""
    legs = _legs(job) or [{}]
    commands: list[str] = []
    for leg in legs:
        for step in job.get("steps", []):
            command = " ".join(step.get("run", "").split())
            if "uv run pytest" not in command:
                continue
            for key, value in leg.items():
                command = command.replace(f"${{{{ matrix.{key} }}}}", str(value))
            commands.append(command)
    return commands


def test_ci_pytest_commands_collect_top_level_tests() -> None:
    """Expand the paths passed to pytest, so newly added tests remain selected."""
    selected: set[Path] = set()
    for job in _workflow("ci.yml")["jobs"].values():
        for command in _pytest_commands(job):
            tokens = shlex.split(command)
            paths = tokens[tokens.index("pytest") + 1 :]
            for token in paths:
                if token.startswith("-"):
                    break
                for match in glob.glob(str(_ROOT / token)):
                    path = Path(match)
                    if path.is_dir():
                        selected.update(path.rglob("test_*.py"))
                    elif path.is_file():
                        selected.add(path)

    expected = {
        *(_ROOT / "tests").glob("test_*.py"),
    }
    assert expected, "the selection check needs test files to inspect"
    assert expected <= selected, f"CI omits: {sorted(expected - selected)}"


def test_every_suite_runs_all_its_shards() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    legs = _legs(jobs["pytest-db"])
    settled_legs = _legs(jobs["pytest-db-settled"])
    discord_legs = _legs(jobs["pytest-discord"])
    for suite, count in (("core", 9), ("mcp", 4), ("parity", 2), ("discord", 2)):
        suite_legs = [leg for leg in legs + discord_legs if leg["suite"] == suite]
        shards = [leg["shard"] for leg in suite_legs]
        assert shards == list(range(count)), f"{suite} must run every shard exactly once"
        assert {leg["shards"] for leg in suite_legs} == {count}
    # The sharded legs of one suite select the same paths, or a shard would skip tests.
    for suite in {leg["suite"] for leg in legs + settled_legs + discord_legs}:
        assert (
            len(
                {
                    leg["paths"]
                    for leg in legs + settled_legs + discord_legs
                    if leg["suite"] == suite
                }
            )
            == 1
        )
    assert {leg["suite"] for leg in legs} == {
        "core", "mcp", "parity", "simulated", "slack", "teams",
    }  # fmt: skip
    assert {leg["suite"] for leg in settled_legs} == {
        "web",
        "recorded",
    }
    assert {leg["suite"] for leg in discord_legs} == {"discord"}
    for name in ("pytest-db", "pytest-db-settled", "pytest-discord"):
        shard_options = [
            " ".join(step["run"].split())
            for step in jobs[name]["steps"]
            if "uv run pytest" in step.get("run", "")
        ]
        assert len(shard_options) == 1
        assert "-p daimon.testing.ci_shard" in shard_options[0]
        assert "--ci-shard-index=${{ matrix.shard }}" in shard_options[0]
        assert "--ci-shard-count=${{ matrix.shards }}" in shard_options[0]
        assert "--ci-shard-by=file" in shard_options[0]
        assert "--ci-shard-suite=${{ matrix.suite }}" in shard_options[0]
    assert {leg["suite"] for leg in _legs(jobs["pytest-light"])} == {
        "rule-inventory",
        "report-host",
        "harness",
        "eval-sandbox",
        "harness-conformance",
        # Core's compute caller and task scripts against the session server. The image
        # build itself is a docker-build step.
        "compute-session",
        # The door package and its frozen contract gate production like any leg.
        "door",
    }
    assert {leg["suite"] for leg in _legs(jobs["pytest-light-settled"])} == {"mux"}
    assert "vars.GCP_WIF_PROVIDER == ''" in jobs["docker-build"]["if"]


def test_pytest_jobs_use_four_workers_with_worksteal_except_discord() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    pytest_jobs = {name: job for name, job in jobs.items() if _pytest_commands(job)}
    assert set(pytest_jobs) == {
        "pytest-db",
        "pytest-db-settled",
        "pytest-discord",
        "pytest-staging-config",
        "pytest-light",
        "pytest-light-settled",
        "pytest-notebook-host",
        "journeys-offline",
        "eval-sandbox-image",
    }
    for name, job in pytest_jobs.items():
        for command in _pytest_commands(job):
            assert "-n auto" not in command
            if name in (
                "pytest-discord",
                "pytest-staging-config",
                "journeys-offline",
            ):
                assert " -n 2 " in command
            elif "-m slow" not in command:
                assert " -n 4 --dist worksteal " in command
            if "-m slow" not in command:
                assert "--junitxml=" in command


def test_the_pytest_run_scan_finds_each_spelling() -> None:
    assert pytest_runs("uv run pytest a -n 2 \\\n  --durations=50 && echo done") == [
        "uv run pytest a -n 2    --durations=50 "
    ]
    assert pytest_runs("uv pip install pytest pytest-xdist && exec python -m pytest b") == [
        "-m pytest b"
    ]
    assert pytest_runs("uv run --with playwright==1.63.0 pytest c") != []
    assert pytest_runs("uv run python scripts/ci/plan.py") == []
    assert pytest_targets(
        "python -m pytest -c x.ini --rootdir . packages/mux/tests -n 4 --timeout=300 -p no:x t"
    ) == ["packages/mux/tests", "t"]


def test_every_pytest_run_in_every_workflow_lists_its_fifty_slowest_tests() -> None:
    """So a slow test shows in every log: CI's jobs, the standalone mux run, the image's own
    Python and the other workflows that run pytest."""
    runs = [
        (path.name, name, command)
        for path in sorted(_WORKFLOWS.glob("*.yml"))
        for name, job in _workflow(path.name).get("jobs", {}).items()
        for step in job.get("steps", [])
        for command in pytest_runs(step.get("run", ""))
    ]
    assert {workflow for workflow, _, _ in runs} >= {"ci.yml", "azure-infra.yml", "contract.yml"}
    assert {job for workflow, job, _ in runs if workflow == "ci.yml"} >= {
        "pytest-db",
        "mux-standalone",
        "image-smoke",
    }
    missing = [run for run in runs if "--durations=50" not in run[2]]
    assert not missing, missing


def test_core_legs_check_out_full_history() -> None:
    """Core's credential-equivalence and native-bounds tests need old commits and branches.

    In a GitHub expression `0` is falsy, so `cond && 0 || 1` quietly yields 1; the depth
    therefore comes from an explicit per-leg key.
    """
    job = _workflow("ci.yml")["jobs"]["pytest-db"]
    checkout = next(step for step in job["steps"] if "actions/checkout" in step.get("uses", ""))
    assert checkout["with"]["fetch-depth"] == "${{ matrix.fetch-depth }}"
    legs = _legs(job)
    core = [leg for leg in legs if leg["suite"] == "core"]
    assert len(core) == 9
    assert all(leg["fetch-depth"] == 0 for leg in core), "core must fetch every branch and commit"
    assert all(isinstance(leg["fetch-depth"], int) for leg in legs)


@pytest.mark.parametrize("name", ["ci.yml", "contract.yml", "docs.yml", "formal-models.yml"])
def test_no_fetch_depth_uses_a_falsy_zero_in_an_expression(name: str) -> None:
    for line in (_WORKFLOWS / name).read_text().splitlines():
        if "fetch-depth" in line and "${{" in line:
            assert not re.search(r"&&\s*0\s*\|\|", line), line


def test_shard_check_runs_the_checker_against_the_matrix() -> None:
    steps = _workflow("ci.yml")["jobs"]["shard-check"]["steps"]
    assert any(step.get("run") == "uv run python scripts/check_ci_shards.py" for step in steps)


def test_every_sharded_job_loads_the_plugin_the_checker_discovers() -> None:
    """check_ci_shards.py proves the jobs whose pytest loads the plugin; a matrix
    with `shards` but no plugin would run every test on every leg, unchecked."""
    jobs = _workflow("ci.yml")["jobs"]
    with_plugin = {
        name
        for name, job in jobs.items()
        if any("-p daimon.testing.ci_shard" in command for command in _pytest_commands(job))
    }
    with_shards = {name for name, job in jobs.items() if any("shards" in leg for leg in _legs(job))}
    assert (
        with_plugin
        == with_shards
        == {
            "pytest-db",
            "pytest-db-settled",
            "pytest-discord",
        }
    )


def test_every_discord_leg_keeps_the_hang_diagnostics() -> None:
    job = _workflow("ci.yml")["jobs"]["pytest-discord"]
    assert job["strategy"]["fail-fast"] is False
    pytest_step = next(step for step in job["steps"] if step.get("id") == "discord-pytest")
    assert pytest_step["env"]["DAIMON_PYTEST_HANG_DIR"] == "${{ runner.temp }}"
    assert "-o faulthandler_timeout=300" in pytest_step["run"]
    assert "discord-postgres-diagnostics.sh" in pytest_step["run"]
    diagnostics = next(
        step for step in job["steps"] if step.get("name") == "Discord hang diagnostics"
    )
    assert diagnostics["if"] == "always() && steps.discord-pytest.outcome != 'success'"


@pytest.mark.parametrize("name", ["ci.yml", "contract.yml", "docs.yml", "formal-models.yml"])
def test_third_party_actions_are_pinned_to_commit_shas(name: str) -> None:
    text = (_WORKFLOWS / name).read_text()
    uses = re.findall(r"^\s*(?:-\s+)?uses:\s*(\S+)", text, flags=re.MULTILINE)
    assert uses
    for action in uses:
        if action.startswith("./"):
            continue
        assert re.fullmatch(r"[\w.-]+/[\w./-]+@[0-9a-f]{40}", action), action


def test_main_pushes_and_deploys_are_never_cancelled() -> None:
    concurrency = _workflow("ci.yml")["concurrency"]
    assert concurrency["cancel-in-progress"] == "${{ github.event_name == 'pull_request' }}"
    # Only a pull request shares a group (its ref) with the run it supersedes.
    assert concurrency["group"] == (
        "ci-${{ github.event_name == 'pull_request' && github.ref || github.run_id }}"
    )


def test_a_pull_request_never_writes_a_build_cache() -> None:
    """All branches share one quota, and the next deploy needs main's entries still in it."""
    writes = [
        line.strip()
        for path in _WORKFLOWS.glob("*.yml")
        if "pull_request" in _workflow(path.name)[True]
        for line in path.read_text().splitlines()
        if "cache-to:" in line
    ]
    assert writes
    for line in writes:
        assert line.startswith("cache-to: ${{ github.event_name != 'pull_request' && "), line


def _each(steps: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """The steps in order, a `parallel` group's in its place."""
    for step in steps:
        yield from step.get("parallel", [step])


def _deploy_steps() -> list[dict[str, Any]]:
    return list(_each(_workflow("deploy.yml")["jobs"]["deploy"]["steps"]))


def _deploy_step(name: str) -> dict[str, Any]:
    (step,) = [s for s in _deploy_steps() if s.get("name") == name]
    return step


@pytest.mark.parametrize("name", ["ci.yml", "deploy.yml", "promote.yml"])
def test_every_workflow_reference_names_something_that_exists(name: str) -> None:
    """GitHub reads a wrong name as an empty string. A background step's outputs exist only
    after a `wait` for it."""
    jobs = _workflow(name)["jobs"]
    for job_name, job in jobs.items():
        needs = job.get("needs", [])
        needs = [needs] if isinstance(needs, str) else needs
        assert set(needs) <= set(jobs), job_name
        text = str(job)
        assert set(re.findall(r"needs\.([\w-]+)\.", text)) <= set(needs), job_name
        for needed, output in re.findall(r"needs\.([\w-]+)\.outputs\.([\w-]+)", text):
            called = jobs[needed].get("uses")
            source = (
                _workflow(called.rsplit("/", 1)[1])[True]["workflow_call"]
                if called
                else jobs[needed]
            )
            assert output in source["outputs"], f"{job_name}: {needed}.{output}"

        ready: set[str] = set()
        background: set[str] = set()
        for step in job.get("steps", []):
            waited = step.get("wait", [])
            waited = {waited} if isinstance(waited, str) else set(waited)
            assert waited <= background, f"{job_name}: waits for {waited - background}"
            background -= waited
            ready |= waited
            group = list(_each([step]))
            for each in group:
                used = set(re.findall(r"steps\.([\w-]+)\.", str(each)))
                assert used <= ready, f"{job_name}: {each.get('name')} reads {used - ready}"
            ids = {each["id"] for each in group if "id" in each}
            (background if step.get("background") else ready).update(ids)
        assert not background, f"{job_name}: nothing waits for {background}"
        for output in re.findall(r"steps\.([\w-]+)\.", str(job.get("outputs", ""))):
            assert output in ready, f"{job_name}: outputs read {output}"


def test_a_superseded_deploy_skips_every_later_step() -> None:
    _, start, *later = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    fresh, *beside = start["parallel"]
    assert fresh["id"] == "fresh"
    # Only a main CI push: promote.yml and a manual dispatch deploy what they name.
    assert fresh["if"] == "github.event_name == 'push' && github.ref == 'refs/heads/main'"
    # Beside it runs only what changes nothing, and nothing can use the cloud yet. Asked
    # once: later, skipping would leave a half-deployed staging.
    assert [step.get("uses", "").split("@")[0] or step["run"] for step in beside] == [
        "actions/checkout",
        "gcloud version",
    ]
    for step in _each(later):
        # Waiting for a step that was skipped passes; a `wait` takes no condition.
        assert "wait" in step or _FRESHNESS.removeprefix(" && ") in step["if"], step


def test_every_deploy_script_comes_from_the_workflow_commit() -> None:
    """A rollback targets commits that lack these scripts, so the target is build context only."""
    steps = _deploy_steps()
    (checkout,) = [s for s in steps if s.get("uses", "").startswith("actions/checkout@")]
    assert "with" not in checkout, "the workflow's own commit"
    for step in steps:
        run = step.get("run", "")
        assert not re.search(r"\bgit (checkout|switch|reset)\b", run), step["name"]
        assert "RUNNER_TEMP" not in run or "git worktree add" in run, step["name"]
        if "runner.temp" in str(step):
            assert step["uses"].startswith("docker/build-push-action@"), step["name"]
        for script in re.findall(r"scripts/ci/[\w.-]+", run):
            assert (_ROOT / script).is_file(), script
            assert script.endswith(".py") or os.access(_ROOT / script, os.X_OK), script


_LIVE = "Hand over to the new release"
_RECORDS = ("Record the workers VM's image and commit", "Record the notebook VM's images")


def test_a_deploy_touches_and_records_things_in_order() -> None:
    steps = _deploy_steps()
    names = [step.get("name") for step in steps]
    order = [
        "Plan the components to refresh",
        "Refuse migrations that are not on main",
        "Forget the deployed commit until this deploy passes",
        # A failed build or copy leaves everything as it was.
        "Pin the images by digest",
        "Run migrations (blocking gate)",
        "Wait for the IAP SSH key",
        _LIVE,
        "Refresh the notebook VM",
        "Seed the defaults and run a smoke turn",
        "Verify deployed installs match shipped defaults",
        "Wait for the notebook VM",
        *_RECORDS,
        # The harness VM records itself, and does not hold the others back.
        "Wait for the harness VM",
        "Write the daimon build cache",
    ]
    assert [name for name in names if name in order] == order
    before = names[: names.index("Forget the deployed commit until this deploy passes")]
    for name in before:
        run = _deploy_step(name).get("run", "") if name else ""
        assert not re.search(r"add-metadata|remove-metadata|jobs execute|services update", run), (
            name
        )


def test_what_runs_in_a_deploy_depends_on_what_it_changes() -> None:
    conditions = {
        step["name"]: without_freshness(step["if"])
        for step in _deploy_steps()
        if "name" in step and "if" in step
    }
    always = "steps.fresh.outputs.superseded != 'true'"
    # Every deploy refreshes each VM's settings; the scripts restart what they changed.
    for name in (_LIVE, "Refresh the notebook VM", *_RECORDS):
        assert conditions[name] == always
    assert conditions["Refresh the harness VM"] == "steps.images.outputs.harness != ''"
    handed_over = "steps.hand_over.outputs.workers == 'handed over'"
    # Not only after a hand-over: a red deploy that is run again finds its image in place.
    for name in (
        "Seed the defaults and run a smoke turn",
        "Verify deployed installs match shipped defaults",
    ):
        assert conditions[name] == f"steps.plan.outputs.daimon_image == 'true' || {handed_over}"
    forget = "Forget the deployed commit until this deploy passes"
    assert conditions[forget] == "inputs.environment == 'staging'"
    assert conditions["Copy the soaked images"] == "inputs.source_registry != ''"
    for step in _deploy_steps():
        if not step.get("uses", "").startswith("docker/build-push-action@"):
            continue
        if step.get("background"):  # test_the_early_image_build_is_only_a_head_start
            continue
        built = re.fullmatch(
            r"(inputs\.selective && )?steps\.(\w+)\.outputs\.build == 'true'",
            conditions[step["name"]],
        )
        assert built, step["name"]
        assert bool(built[1]) is ("cache-to" in step["with"]), step["name"]
        assert step.get("id", f"build_{built[2]}") == f"build_{built[2]}"


def test_the_early_image_build_is_only_a_head_start() -> None:
    """It starts before the plan knows whether the image is needed, so nothing may depend on it."""
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    (early,) = [
        step
        for step in steps
        if step.get("background") and step.get("uses", "").startswith("docker/build-push-action@")
    ]
    real = _deploy_step("Build + push daimon image")
    # The same build, or the real one would start over instead of joining it.
    assert early["uses"] == real["uses"]
    shared = {name: value for name, value in early["with"].items() if name != "outputs"}
    assert shared == {k: v for k, v in real["with"].items() if k not in ("tags", "push", "sbom")}
    assert early["with"]["outputs"] == "type=cacheonly", "keeps the result, pushes nothing"

    assert without_freshness(early["if"]) == "inputs.source_registry == ''", "a deploy that builds"
    assert early["continue-on-error"] is True
    assert early["timeout-minutes"] <= 5
    ids = [step.get("id") for step in steps]
    assert ids.index("early_build") < ids.index("auth"), "no cloud credentials yet"
    for step in steps[: ids.index("hand_over") + 1]:
        assert "wait-all" not in step
        assert early["id"] not in str(step.get("wait", "")), step["name"]


@pytest.mark.parametrize("name", ["ci.yml", "deploy.yml", "promote.yml"])
def test_a_stalled_git_download_is_tried_again_in_time(name: str) -> None:
    """git itself waits forever; actions/checkout tries three times, at most 20 s apart."""
    workflow = _workflow(name)
    assert workflow["env"]["GIT_HTTP_LOW_SPEED_LIMIT"] > 0
    stalled = workflow["env"]["GIT_HTTP_LOW_SPEED_TIME"]
    assert stalled > 0
    for job in workflow["jobs"].values():
        for step in _each(job.get("steps", [])):
            if step.get("uses", "").startswith("actions/checkout@") and "timeout-minutes" in step:
                assert 3 * stalled + 2 * 20 < 60 * step["timeout-minutes"]


def test_a_deploy_uses_images_by_digest_only() -> None:
    steps = _deploy_steps()
    pin = next(i for i, step in enumerate(steps) if step.get("id") == "images")
    for step in steps[pin + 1 :]:
        assert not re.search(r"outputs\.(ref|digest)\b", str(step)), step.get("name")
    # Nothing but the pins and the tags for promote.yml carries a commit's tag.
    for step in steps:
        if "tags" in step.get("with", {}):
            assert step["with"]["tags"].endswith(".outputs.ref }}"), "a run tag, chosen above"


def test_production_promotes_the_soaked_digests() -> None:
    crane = next(
        s for s in _deploy_steps() if s.get("uses", "").startswith("imjasonh/setup-crane@")
    )
    assert without_freshness(crane["if"]) == "inputs.source_registry != ''"
    registry = _deploy_step("Configure Docker for Artifact Registry")["run"]
    assert "Soaked digests are promoted only to production" in registry

    promote = _workflow("promote.yml")
    assert promote["run-name"] == "Promote ${{ inputs.sha }}", "the release proposal reads the SHA"
    validate, deploy = promote["jobs"]["validate"], promote["jobs"]["deploy"]
    assert deploy["needs"] == "validate"
    assert deploy["with"]["environment"] == "production"
    digests = ("daimon_digest", "notebook_digest", "report_digest", "harness_digest")
    for name in digests:
        assert deploy["with"][name] == f"${{{{ needs.validate.outputs.{name} }}}}"
    assert deploy["with"]["source_registry"] == "${{ needs.validate.outputs.registry }}"
    assert set(validate["outputs"]) == {*digests, "registry"}


def test_every_promote_ends_with_a_production_canary_judged_by_the_reply() -> None:
    """The canary's production identity has no VM access, so it must skip the outcome read."""
    verify = _workflow("promote.yml")["jobs"]["verify"]
    assert verify["needs"] == "deploy"
    assert verify["uses"] == "./.github/workflows/canary.yml"
    assert verify["with"]["environments"] == '["production-canary"]'
    # GitHub would create a missing environment with no branch policy.
    assert verify["if"] == "vars.PRODUCTION_CANARY == 'true'"
    job = _workflow("canary.yml")["jobs"]["canary"]
    assert job["environment"] == "${{ matrix.environment }}", "auth comes from the environment"
    assert "vars.PRODUCTION_CANARY != 'true'" in job["strategy"]["matrix"]["environment"]
    for step in job["steps"][1:]:
        assert "steps.ready.outputs.ready == 'true'" in step["if"], (
            f"{step.get('name') or step['uses']}: a leg without its variables must skip, not page"
        )
    ready = job["steps"][0]
    assert ready["env"]["CALLED"] == "${{ inputs.environments && 'true' || '' }}"
    assert 'if [ -n "$CALLED" ]' in ready["run"], "a promote's canary must fail, not skip"
    assert ready["run"].index('if [ -n "$CALLED" ]') < ready["run"].index("::warning::")
    run = next(step for step in job["steps"] if step.get("name") == "One turn per backend")
    assert run["env"]["NO_OUTCOMES"] == (
        "${{ matrix.environment != 'staging' && '--no-outcomes' || '' }}"
    )
    assert "$NO_OUTCOMES" in run["run"]
    assert job["permissions"]["actions"] == verify["permissions"]["actions"] == "read"
    assert job["timeout-minutes"] == "${{ matrix.environment == 'staging' && 45 || 10 }}"
    assert (
        run["env"]["GITHUB_TOKEN"] == "${{ matrix.environment == 'staging' && github.token || '' }}"
    )
    assert (
        run["env"]["DEPLOY_REPO"]
        == "${{ matrix.environment == 'staging' && github.repository || '' }}"
    )
    assert '--wait-for-deploys "$DEPLOY_REPO"' in run["run"]


def test_staging_deploys_at_the_merge_and_only_tested_images_reach_production() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    deploy, mark = jobs["deploy-staging"], jobs["mark-promotable"]
    main = "github.ref == 'refs/heads/main' && github.event_name == 'push' && vars.GCP_WIF_PROVIDER != ''"
    assert deploy["if"] == main
    assert "needs" not in deploy, "a merge does not wait for the tests"
    # Every waiting merge gets its turn: GitHub keeps only the newest one by default.
    assert deploy["concurrency"] == {"group": "staging-deploys", "queue": "max"}
    assert deploy["with"] == {
        "environment": "staging",
        "sha": "${{ github.sha }}",
        "selective": True,
    }

    # Every job has a say, but for two that run on pull requests only and one whose images the
    # deploy builds itself.
    assert set(mark["needs"]) == set(jobs) - {
        "mark-promotable", "tests-changed", "settled-tests", "docker-build",
    }  # fmt: skip
    assert mark["if"] == (
        f"always() && {main} && needs.deploy-staging.outputs.superseded != 'true'"
    )
    assert mark["environment"] == {"name": "staging", "deployment": False}
    # The refusal comes first; a failed step stops the job before the tags.
    runs = [step.get("run") for step in mark["steps"]]
    decide = runs.index("python3 scripts/ci/promotable.py")
    assert mark["steps"][decide]["env"] == {"NEEDS": "${{ toJSON(needs) }}"}
    tag = next(step for step in mark["steps"] if step.get("name") == proposal.PROMOTABLE_STEP)
    assert mark["steps"].index(tag) > decide
    assert not any("if" in step or "continue-on-error" in step for step in mark["steps"])
    # promote.yml reads daimon's tag as "all are there", so it is the last one written.
    images = _workflow("deploy.yml")["jobs"]["deploy"]["outputs"]["images"]
    assert re.findall(r"images\.outputs\.(\w+)", images) == [
        "notebook", "report", "harness", "daimon",
    ]  # fmt: skip
    for workflow in _WORKFLOWS.glob("*.yml"):
        if workflow.name != "ci.yml":
            assert "mark_promotable" not in workflow.read_text(), workflow.name


@pytest.mark.parametrize(
    ("change", "refused"),
    [
        ({}, []),
        ({"lint": "failure"}, ["lint ended failure"]),
        ({"pytest-db": "cancelled"}, ["pytest-db ended cancelled"]),
        ({"pytest-db": "skipped"}, ["pytest-db ended skipped"]),
        # Not selected: it may be skipped, but not fail.
        ({"mux-standalone": "skipped"}, []),
        ({"mux-standalone": "failure"}, ["mux-standalone ended failure"]),
        # The plan never skips these two.
        ({"tests-ran": "skipped"}, ["tests-ran ended skipped"]),
        ({"journeys-offline": "skipped"}, ["journeys-offline ended skipped"]),
        ({"conventions": "failure"}, ["conventions ended failure"]),
        ({"deploy-staging": "failure"}, ["deploy-staging ended failure"]),
    ],
)
def test_a_commit_is_promotable_only_when_every_selected_test_passed(
    change: dict[str, str], refused: list[str]
) -> None:
    jobs = _workflow("ci.yml")["jobs"]["mark-promotable"]["needs"]
    selected = sorted(set(plan.JOBS) - {"mux-standalone"})

    def needs(selected: list[str], images: str = "a@sha256:1") -> dict[str, Any]:
        found: dict[str, Any] = {name: {"result": "success", "outputs": {}} for name in jobs}
        found["changes"]["outputs"] = {"jobs": json.dumps(selected)}
        found["deploy-staging"]["outputs"] = {"images": images}
        return found

    given = needs(selected)
    for name, result in change.items():
        given[name]["result"] = result
    assert promotable.refusals(given) == refused

    # A main run that reuses its pull request's tests: the jobs that never skip still decide.
    reused = needs([])
    for name in set(jobs) & set(plan.JOBS):
        reused[name]["result"] = "skipped"
    assert promotable.refusals(reused) == []
    reused["tests-ran"]["result"] = "failure"
    assert promotable.refusals(reused) == ["tests-ran ended failure"]
    assert promotable.refusals(needs(selected, images="   ")) == [
        "deploy-staging returned no images"
    ]
    unplanned = needs([])
    unplanned["changes"] = {"result": "failure", "outputs": {}}
    assert promotable.refusals(unplanned) == ["changes gave no list of jobs"]


def test_only_migrations_that_ran_are_recorded_and_promote_can_find_them() -> None:
    steps = _deploy_steps()
    (migrate,) = [s for s in steps if "gcloud run jobs execute" in str(s.get("run"))]
    lines = migrate["run"].splitlines()
    assert "execute" in lines[-2] and "--wait" in lines[-2]
    assert 'migrated-sha=$SHA"' in lines[-1]
    assert "steps.migrations.outputs.migrate == 'true'" in migrate["if"]
    lookup = next(
        s["run"] for s in _workflow("promote.yml")["jobs"]["validate"]["steps"]
        if "promote.yml/runs" in str(s.get("run"))
    )  # fmt: skip
    assert f'.name == "{migrate["name"]}" and .conclusion == "success"' in lookup


def test_canary_deploy_job_names_match_the_workflows() -> None:
    ci_name = _workflow("ci.yml")["jobs"]["deploy-staging"]["name"]
    manual_name = _workflow("deploy.yml")["jobs"]["deploy"]["name"]
    environment = "${{ inputs.environment }}"
    assert ci_name == manual_name.replace(environment, "staging") == canary.STAGING_DEPLOY
    assert manual_name.replace(environment, "production") == canary.PRODUCTION_DEPLOY


_DIGEST = {
    name: "sha256:" + char * 64
    for name, char in (("daimon", "a"), ("notebook", "b"), ("report", "c"))
}
_SOURCE = "example.test/staging-project/images"


_SHA = "abc1234" + "0" * 33
_MAIN = "1" * 40
_HARNESS = "sha256:" + "9" * 64


#: What gcloud prints for a tag that does not exist.
_NOT_FOUND = (
    'echo "ERROR: (gcloud.artifacts.docker.images.describe) Image not found." >&2; return 1'
)
_ALL = ("daimon", "notebook-host", "report-host")


@pytest.mark.parametrize(
    ("tagged", "release", "untagged", "expected"),
    [
        (_ALL, _MAIN, _NOT_FOUND, {
            **{f"{name}_digest": _DIGEST[name] for name in _DIGEST}, "harness_digest": "",
            "registry": _SOURCE,
        }),
        ((*_ALL, "daimon-harness"), _MAIN, _NOT_FOUND, {
            **{f"{name}_digest": _DIGEST[name] for name in _DIGEST}, "harness_digest": _HARNESS,
            "registry": _SOURCE,
        }),
        (("daimon", "notebook-host"), _MAIN, _NOT_FOUND, None),
        # A tag pushed by hand onto a build from a branch, or with no release at all.
        (_ALL, "2" * 40, _NOT_FOUND, None),
        (_ALL, "", _NOT_FOUND, None),
        # Only a missing harness tag skips the harness: any other error, or a malformed
        # digest, fails.
        (_ALL, _MAIN, 'echo "ERROR: PERMISSION_DENIED" >&2; return 1', None),
        (_ALL, _MAIN, "echo sha256:not-a-digest", None),
    ],
)  # fmt: skip
def test_promote_resolves_the_soaked_digests_of_main_builds(
    tmp_path: Path,
    tagged: tuple[str, ...],
    release: str,
    untagged: str,
    expected: dict[str, str] | None,
) -> None:
    """A SHA without all three full-SHA tags, or a daimon image main did not build, fails
    before reviewers are paged. The harness tag is optional."""
    steps = _workflow("promote.yml")["jobs"]["validate"]["steps"]
    step = next(step for step in steps if step.get("id") == "soaked")
    assert step["if"] == "inputs.rebuild != true", "rebuild needs no staging image"
    digests = {"daimon": _DIGEST["daimon"], "notebook-host": _DIGEST["notebook"],
               "report-host": _DIGEST["report"], "daimon-harness": _HARNESS}  # fmt: skip
    cases = "".join(
        f'    *"{_SOURCE}/{package}:{_SHA} "*) echo "{digests[package]}" ;;\n' for package in tagged
    )
    fake = (
        f'gcloud() {{\n  case "$* " in\n    *configure-docker*) ;;\n{cases}    *) {untagged} ;;\n  esac\n}}\n'
        f'crane() {{ echo \'{{"config": {{"Env": ["DAIMON_RELEASE={release}"]}}}}\'; }}\n'
        f'git() {{ [ "$*" = "merge-base --is-ancestor {_MAIN} {_SHA}" ]; }}\n'
    )
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "RUNNER_TEMP": str(tmp_path),
        "SHA": _SHA,
        "REGISTRY": _SOURCE,
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake + step["run"]],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if expected is None:
        assert result.returncode != 0, "a SHA main CI never tagged after its gates must not promote"
        assert "registry=" not in (output.read_text() if output.exists() else "")
        return
    assert result.returncode == 0, result.stderr
    assert dict(line.split("=", 1) for line in output.read_text().splitlines()) == expected


def test_deploys_leave_turn_switches_to_the_environment_config() -> None:
    """Deploys never pin turn switches; each environment's own config sets them."""
    assert "DAIMON_TURN__" not in (_WORKFLOWS / "deploy.yml").read_text()


def test_staging_configuration_matrix_runs_real_paths() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    job = jobs["pytest-staging-config"]
    assert not job.get("continue-on-error")
    legs = job["strategy"]["matrix"]["include"]
    assert legs == [
        {
            "configuration": "enabled",
            "channel_backends": "true",
            "agent_backends": "true",
        },
        {
            "configuration": "mux-only",
            "channel_backends": "false",
            "agent_backends": "false",
        },
    ]
    for flag, matrix_key in (
        ("DAIMON_TURN__CHANNEL_BACKENDS", "channel_backends"),
        ("DAIMON_TURN__AGENT_BACKENDS", "agent_backends"),
        ("DAIMON_CI_CONFIGURATION", "configuration"),
    ):
        assert job["env"][flag] == f"${{{{ matrix.{matrix_key} }}}}"
    command = " ".join(_pytest_commands(job))
    assert "packages/core/tests/turn/test_staging_configuration_paths.py" in command
    for path in command.split():
        if path.endswith(".py") or ".py::" in path:
            assert (_WORKFLOWS.parents[1] / path.split("::")[0]).is_file(), f"{path} must exist"


def test_journeys_run_with_backends_on_and_off() -> None:
    """mux runs the code defaults (backends on); stop pins both off, the emergency stop."""
    job = _workflow("ci.yml")["jobs"]["journeys-offline"]
    assert job["strategy"]["matrix"]["include"] == [
        {"leg": "mux", "backends": "true"},
        {"leg": "stop", "backends": "false"},
    ]
    step = next(step for step in job["steps"] if "journey" in step.get("name", ""))
    assert step["env"] == {
        "DAIMON_TURN__CHANNEL_BACKENDS": "${{ matrix.backends }}",
        "DAIMON_TURN__AGENT_BACKENDS": "${{ matrix.backends }}",
    }


def test_guard_jobs_run_the_checks_in_parallel() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    runs = lambda job: " ".join(s.get("run", "") for s in jobs[job]["steps"])  # noqa: E731
    assert "scripts/ci/image_tls_check.py" in runs("image-smoke")
    assert "daimon:smoke" in runs("image-smoke")
    assert "tests/simulated" in runs("image-smoke")
    # The tooling added to the image is what the lock pins.
    lock = (_ROOT / "uv.lock").read_text()
    for pin in re.findall(r"\b(pytest[\w-]*|hypothesis)==([\d.]+)", runs("image-smoke")):
        assert f'name = "{pin[0]}"\nversion = "{pin[1]}"' in lock, pin
    assert any(s.get("with", {}).get("load") for s in jobs["image-smoke"]["steps"])
    assert "scripts/ci/migration_upgrade.py" in runs("migration-upgrade")
    # The release tag and the parent commit come from history.
    assert jobs["migration-upgrade"]["steps"][0]["with"]["fetch-depth"] == 0
    for name in ("image-smoke", "migration-upgrade"):
        assert jobs[name]["needs"] == "changes"
        assert jobs[name]["timeout-minutes"] <= 15


def test_the_tls_check_retries_a_blip_and_fails_a_stale_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import runpy
    import time

    import httpx

    def no_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(time, "sleep", no_sleep)
    answers = {"calls": 0, "blips": 1}

    def get(_client: httpx.Client, url: str) -> httpx.Response:
        answers["calls"] += 1
        if answers["blips"] > 0 and answers["calls"] == 1 or answers["blips"] < 0:
            raise httpx.ConnectError("handshake")
        return httpx.Response(401, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.Client, "get", get)
    script = str(_ROOT / "scripts/ci/image_tls_check.py")

    with pytest.raises(SystemExit) as one_blip:
        runpy.run_path(script, run_name="__main__")
    assert one_blip.value.code == 0, "one blip at one provider must not fail the run"
    answers.update(calls=0, blips=-1)
    with pytest.raises(SystemExit) as stale:
        runpy.run_path(script, run_name="__main__")
    assert stale.value.code == 1, "a store that never handshakes still fails"


def test_anti_pattern_lint_finds_a_new_app_test_folder(tmp_path: Path) -> None:
    test = tmp_path / "apps/x/tests/test_shape.py"
    test.parent.mkdir(parents=True)
    constructor = "MagicMock"
    test.write_text(f'fake = {constructor}(id="agent_example")\n')
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/lint_anti_patterns.sh")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout
    assert "apps/x/tests/test_shape.py:1:" in result.stdout


@pytest.mark.parametrize(
    ("path", "source"),
    [
        (
            "packages/adapters/teams/daimon/adapters/teams/support.py",
            "class Example:\n    missing_capability_error: str | None = None\n",
        ),
        (
            "packages/door/daimon_door/_document.py",
            "from elsewhere import error as missing_capability_error\n",
        ),
        (
            "apps/report-host/report_host/_document.py",
            "refuse_missing_capabilities = None\n",
        ),
    ],
)
def test_anti_pattern_lint_rejects_driver_builder_name_outside_its_packages(
    tmp_path: Path, path: str, source: str
) -> None:
    target = tmp_path / path
    target.parent.mkdir(parents=True)
    target.write_text(source)
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/lint_anti_patterns.sh")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout
    assert f"{path}:" in result.stdout
    assert "[T11]" in result.stdout


def test_anti_pattern_lint_accepts_driver_builder_names_in_this_tree() -> None:
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/lint_anti_patterns.sh")],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    assert "[T11]" in result.stdout


@pytest.mark.parametrize("source", ["from module import *\n", "from module import \\\n    *\n"])
def test_anti_pattern_lint_rejects_production_star_imports(tmp_path: Path, source: str) -> None:
    target = tmp_path / "packages/mux/mux/drivers/example.py"
    target.parent.mkdir(parents=True)
    target.write_text(source)
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/lint_anti_patterns.sh")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout
    assert "[T12]" in result.stdout
    assert "packages/mux/mux/drivers/example.py:1:" in result.stdout


def test_anti_pattern_lint_accepts_production_named_imports(tmp_path: Path) -> None:
    target = tmp_path / "packages/mux/mux/drivers/example.py"
    target.parent.mkdir(parents=True)
    target.write_text("from module import name\n")
    result = subprocess.run(
        ["bash", str(_ROOT / "scripts/lint_anti_patterns.sh")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    assert "[T12]" in result.stdout


@pytest.mark.parametrize(
    ("title", "accepted"),
    [
        ("fix: keep the reply", True),
        ("feat(core)!: drop it", True),
        ("chore: bump the vendor-sdks group with 5 updates", True),
        ("Enforce room access", False),
        ("feature: add it", False),
        ("fix(core: add it", False),
        ("fix: ", False),
        ("plain\nfix: second line", False),
        ('"; exit 0; #', False),
    ],
)
def test_the_title_check_accepts_only_conventional_commits(title: str, accepted: bool) -> None:
    [step] = _workflow("pr-title.yml")["jobs"]["pr-title"]["steps"]
    # The title reaches the script only as a variable, so it can never run as code.
    assert step["env"] == {"TITLE": "${{ github.event.pull_request.title }}"}
    assert "${{" not in step["run"]
    ran = subprocess.run(
        ["bash", "-e", "-c", step["run"]], env={"TITLE": title}, capture_output=True, text=True
    )
    assert (ran.returncode == 0) is accepted, ran.stdout
