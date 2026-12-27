"""Keep the CI verdict and image-promotion gates linked as workflows evolve."""

import glob
import importlib.util
import os
import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts import canary

_WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"
_ROOT = _WORKFLOWS.parents[1]

#: deploy.yml appends this to every step after its freshness check
#: (tests/test_deploy_superseded.py proves it); a step's own condition is the rest.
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


def test_shards_and_candidate_are_all_deploy_prerequisites() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    deploy = jobs["deploy-gcp"]
    legs = _legs(jobs["pytest-db"])
    settled_legs = _legs(jobs["pytest-db-settled"])
    discord_legs = _legs(jobs["pytest-discord"])
    for suite, count in (("core", 6), ("mcp", 3), ("discord", 2)):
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
    assert set(deploy["needs"]) == {
        "lint",
        "conventions",
        "staging-quiet",
        "shard-check",
        "pytest-db",
        "pytest-db-settled",
        "pytest-discord",
        "pytest-light",
        "pytest-light-settled",
        "mux-standalone",
        "pytest-notebook-host",
        "pytest-staging-config",
        # A red offline journey (J1-J10) blocks the staging deploy.
        "journeys-offline",
        "docker-publish-candidate",
    }
    assert {leg["suite"] for leg in _legs(jobs["pytest-light"])} == {
        "report-host",
        "harness",
        "eval-sandbox",
        "harness-conformance",
        # Core's compute caller and task scripts against the session server. The image
        # build itself is a docker-build step, which a deploy does not wait for.
        "compute-session",
        # The door package and its frozen contract gate the deploy like any leg.
        "door",
    }
    assert {leg["suite"] for leg in _legs(jobs["pytest-light-settled"])} == {"mux"}
    # No status override: GitHub's default needs gate skips after failure/skip.
    assert not any(status in deploy["if"] for status in ("always()", "failure()", "cancelled()"))
    assert "github.event_name == 'push'" in jobs["docker-publish-candidate"]["if"]
    assert "refs/heads/main" in jobs["docker-publish-candidate"]["if"]
    assert "vars.GCP_WIF_PROVIDER == ''" in jobs["docker-build"]["if"]
    assert "docker-publish-candidate" not in jobs["docker-build"].get("needs", [])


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
    assert len(core) == 6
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


def test_candidate_is_not_promotable_until_staging_gates_pass() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    candidate = jobs["docker-publish-candidate"]
    steps = candidate["steps"]
    tag_script = next(step["run"] for step in steps if step.get("name") == "Compute candidate tags")
    assert 'TAG="ci-${{ github.run_id }}-${{ github.run_attempt }}"' in tag_script
    assert "$SHORT" not in tag_script
    for image in ("daimon", "notebook", "report"):
        assert candidate["outputs"][f"{image}-digest"].endswith(".outputs.digest }}")
        assert jobs["deploy-gcp"]["with"][f"{image}_digest"] == (
            f"${{{{ needs.docker-publish-candidate.outputs.{image}-digest }}}}"
        )

    deploy = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    names = [step.get("name") for step in deploy]
    promotable = names.index("Mark tested staging images promotable")
    for gate in (
        "Run migrations (blocking gate)",
        "Deploy MCP registered minters",
        "Drain legacy MCP turns before first verifier cutover",
        "Refresh worker VM containers (recreate in place)",
        "Wait for notebook-host VM refresh",
        "Health gate",
        "Post-deploy smoke turn",
        "Let the adapters' boot reconcile settle",
        "Verify deployed installs match shipped defaults",
    ):
        assert names.index(gate) < promotable
    script = deploy[promotable]["run"]
    assert "gcloud artifacts tags create" in script
    assert "gcloud artifacts docker tags add" not in script
    assert script.rfind("steps.tags.outputs.daimon") > script.rfind("steps.tags.outputs.report")
    assert script.rfind("steps.tags.outputs.daimon") > script.rfind("promote_tag daimon-harness")
    assert without_freshness(deploy[promotable]["if"]) == "steps.images.outputs.prebuilt == 'true'"


def test_defaults_verify_qa_exception_is_staging_only() -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    verify = next(
        step
        for step in steps
        if step.get("name") == "Verify deployed installs match shipped defaults"
    )
    assert verify["env"]["STAGING_QA_TENANT"] == "${{ vars.STAGING_QA_TENANT }}"
    script = verify["run"]
    assert (
        'if [ "${{ inputs.environment }}" = staging ] && [ -n "$STAGING_QA_TENANT" ]; then'
        in script
    )
    assert "--warn-tenant $STAGING_QA_TENANT" in script
    assert "defaults verify $verify_tenant_arg" in script


def test_prebuilt_staging_is_pinned_and_production_promotes_the_soaked_digests() -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    select = next(step for step in steps if step.get("id") == "images")
    assert "Prebuilt digests are restricted to staging" in select["run"]
    assert "Soaked digests are promoted only to production" in select["run"]
    assert "^sha256:[0-9a-f]{64}$" in select["run"]
    assert "gcloud artifacts docker images describe" in select["run"]
    assert "Prebuilt digests need the selective main CI path" in select["run"]
    assert select["env"]["SOURCE_REGISTRY"] == "${{ inputs.source_registry }}"
    builds = {
        step["name"]: without_freshness(step["if"])
        for step in steps
        if step.get("name", "").startswith("Build + push")
    }
    # A build lands on the tag the images step chose, never straight on the SHA tag.
    assert {
        step["with"]["tags"] for step in steps if step.get("name", "").startswith("Build + push")
    } == {
        f"${{{{ steps.images.outputs.{name} }}}}"
        for name in ("daimon", "notebook", "report", "harness")
    }
    assert builds == {
        f"Build + push {name} image": f"steps.images.outputs.build_{output} == 'true'"
        for name, output in (
            ("daimon", "daimon"),
            ("notebook-host", "notebook"),
            ("report-host", "report"),
            ("harness", "harness"),
        )
    }
    crane = next(step for step in steps if step.get("uses", "").startswith("imjasonh/setup-crane@"))
    assert steps.index(crane) < steps.index(select), "crane must be on the path before the copy"
    assert without_freshness(crane["if"]) == (
        "inputs.environment == 'production' && inputs.source_registry != ''"
    )
    smoke = next(step for step in steps if step.get("name") == "Post-deploy smoke turn")
    assert "inputs.environment" not in smoke["if"], "production promotes run the smoke turn too"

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


def test_only_migrations_that_ran_are_recorded_and_promote_can_find_them() -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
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
    ci_name = _workflow("ci.yml")["jobs"]["deploy-gcp"]["name"]
    manual_name = _workflow("deploy.yml")["jobs"]["deploy"]["name"]
    environment = "${{ inputs.environment }}"
    assert ci_name == manual_name.replace(environment, "staging") == canary.STAGING_DEPLOY
    assert manual_name.replace(environment, "production") == canary.PRODUCTION_DEPLOY


_DIGEST = {
    name: "sha256:" + char * 64
    for name, char in (("daimon", "a"), ("notebook", "b"), ("report", "c"))
}
_RECORDED = {
    "daimon": "example.test/test-project/images/daimon@sha256:" + "d" * 64,
    "notebook": "example.test/test-project/images/notebook-host@sha256:" + "e" * 64,
    "report": "example.test/test-project/images/report-host@sha256:" + "f" * 64,
}
_TAGS = {name: f"example/{name}:abc1234" for name in ("daimon", "notebook", "report")}
_RUN_TAG = "deploy-7-1"
_BUILT = {
    name: f"example.test/test-project/images/{pkg}:{_RUN_TAG}"
    for name, pkg in (("daimon", "daimon"), ("notebook", "notebook-host"), ("report", "report-host"))
}  # fmt: skip


@pytest.mark.parametrize(
    ("selective", "tagged", "failure"),
    [
        (True, ("daimon", "notebook-host", "report-host", "daimon-harness"), ""),
        (False, ("daimon", "notebook-host", "report-host", "daimon-harness"), ""),
        # A previous run can stop after tagging the other images, before daimon.
        (True, ("notebook-host", "report-host", "daimon-harness"), ""),
        (True, (), "lookup"),
        (True, (), "harness_lookup"),
        (False, (), "harness_lookup"),
        (True, (), "package_missing"),
        (True, (), "repository_missing"),
        (True, ("daimon",), "malformed"),
        (True, ("daimon",), "unserved"),
    ],
)
def test_staging_reuses_each_existing_commit_tag_before_any_build(
    tmp_path: Path, selective: bool, tagged: tuple[str, ...], failure: str
) -> None:
    step = next(step for step in _deploy_steps() if step.get("id") == "images")
    script = step["run"].replace("${{ inputs.environment }}", "staging")
    script = script.replace("${{ vars.GCP_PROJECT_ID }}", "test-project")
    packages = {"daimon": "daimon", "notebook": "notebook-host", "report": "report-host",
                "harness": "daimon-harness"}  # fmt: skip
    for name, package in packages.items():
        script = script.replace(
            f"${{{{ steps.tags.outputs.{name} }}}}",
            f"example.test/test-project/images/{package}:{'a' * 40}",
        )
    tagged_digests = {
        package: "sha256:" + char * 64
        for package, char in zip(packages.values(), "def8", strict=True)
    }
    cases = "\n".join(
        f'    *"--package={package} "*) echo "'
        f'{"sha256:invalid" if failure == "malformed" else tagged_digests[package]}" ;;'
        for package in tagged
    )
    # Observed gcloud 589 response for a never-pushed package on a public registry;
    # its response headers and filter query are trimmed, and the project, repository
    # and package names differ in this test.
    missing_package = (
        "ERROR: (gcloud.artifacts.tags.list) HttpError accessing "
        "<https://artifactregistry.googleapis.com/v1/projects/test-project/locations/region-a/"
        "repositories/images/packages/daimon-harness/tags?alt=json>: response: "
        "<{'status': 404}>, content <{\n"
        '  "error": {\n    "code": 404,\n    "message": "Requested entity was not found.",\n'
        '    "status": "NOT_FOUND"\n  }\n}\n>'
    )
    harness_failure = (
        f'    *"--package=daimon-harness "*) printf "%s\\n" {shlex.quote(missing_package)} >&2; return 1 ;;\n'
        if failure in {"package_missing", "repository_missing"}
        else '    *"--package=daimon-harness "*) echo permission-denied >&2; return 1 ;;\n'
    )
    repository_failure = (
        '    *"artifacts repositories describe "*) echo "404 NOT_FOUND: repository not found" >&2; return 1 ;;\n'
        if failure == "repository_missing"
        else '    *"artifacts repositories describe "*) ;;\n'
    )
    fake = (
        'gcloud() { printf "%s\\n" "$*" >> "$FAKE_LOG"; case "$* " in\n'
        + (
            '    *"artifacts tags list "*) echo permission-denied >&2; return 1 ;;\n'
            if failure == "lookup"
            else (
                harness_failure
                if failure in {"harness_lookup", "package_missing", "repository_missing"}
                else ""
            )
            + cases
            + "\n"
        )
        + repository_failure
        + '    *"extract(deployed-sha)"*) echo "'
        + "b" * 40
        + '" ;;\n'
        + '    *"extract("*) ;;\n'
        + (
            f'    *"artifacts docker images describe example.test/test-project/images/daimon@{tagged_digests["daimon"]} "*) return 1 ;;\n'
            if failure == "unserved"
            else ""
        )
        + '    *"artifacts docker images describe "*) ;;\n'
        + "  esac; }\n"
    )
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "FAKE_LOG": str(tmp_path / "calls"),
        "RUNNER_TEMP": str(tmp_path),
        "AR_HOST": "example.test",
        "REPO": "images",
        "PROJECT_ID": "test-project",
        "REGION": "region-a",
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "SELECTIVE": str(selective).lower(),
        "RUN_TAG": _RUN_TAG,
        "HARNESS_VM": "env-daimon-harness",
        "PLAN_BASE": "a" * 40,
        **{
            f"{name.upper()}_DIGEST": _DIGEST.get(name, "") if selective else ""
            for name in packages
        },
        **{f"{name.upper()}_CHANGED": "true" for name in packages},
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if failure and failure != "package_missing":
        assert result.returncode != 0
        assert "build_harness=" not in (output.read_text() if output.exists() else "")
        if failure == "harness_lookup":
            assert (
                "artifacts tags list --package=daimon-harness" in (tmp_path / "calls").read_text()
            )
        if failure == "repository_missing":
            assert "artifacts repositories describe images" in (tmp_path / "calls").read_text()
            assert "404 NOT_FOUND: repository not found" in result.stderr
        return
    assert result.returncode == 0, result.stderr
    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    if failure == "package_missing":
        assert result.stderr == ""
        assert "artifacts repositories describe images" in (tmp_path / "calls").read_text()
        assert outputs["build_harness"] == "true"
        assert outputs["harness"] == f"example.test/test-project/images/daimon-harness:{_RUN_TAG}"
        return
    for name, package in packages.items():
        if package in tagged:
            assert (
                outputs[name]
                == f"example.test/test-project/images/{package}@{tagged_digests[package]}"
            )
            assert outputs[f"build_{name}"] == "false"
        elif selective:
            assert outputs[name] == f"example.test/test-project/images/{package}@{_DIGEST[name]}"
            assert outputs[f"build_{name}"] == "false"


@pytest.mark.parametrize(
    ("environment", "selective", "digests", "changed", "expected"),
    [
        # Manual and rebuild deploys build every image from source, under a run tag:
        # only the post-gate step may write the SHA tag promote.yml trusts.
        ("staging", False, {}, (), {"prebuilt": "false", **_BUILT}),
        ("production", False, {}, (), {"prebuilt": "false", **_BUILT}),
        ("staging", False, _DIGEST, (), None),
        ("production", True, _DIGEST, (), None),
        # Main CI: this run's candidates, else the deployed image, else a build.
        ("staging", True, _DIGEST, ("daimon", "notebook", "report"), {
            "prebuilt": "true",
            **{name: f"example.test/test-project/images/{pkg}@{_DIGEST[name]}"
               for name, pkg in (("daimon", "daimon"), ("notebook", "notebook-host"), ("report", "report-host"))},
        }),
        ("staging", True, {"daimon": _DIGEST["daimon"]}, ("daimon",), {
            "daimon": f"example.test/test-project/images/daimon@{_DIGEST['daimon']}",
            "notebook": _RECORDED["notebook"],
            "report": _RECORDED["report"],
            "build_notebook": "false",
        }),
        ("staging", True, {}, ("report",), {
            "daimon": _RECORDED["daimon"],
            "report": f"example.test/test-project/images/report-host:{_RUN_TAG}",
            "build_daimon": "false",
            "build_report": "true",
        }),
        ("staging", True, {"daimon": "sha256:" + "A" * 64}, (), None),
        ("staging", True, {"daimon": _DIGEST["daimon"] + "\nextra"}, (), None),
    ],
)  # fmt: skip
def test_image_selection_shell_validation(
    tmp_path: Path,
    environment: str,
    selective: bool,
    digests: dict[str, str],
    changed: tuple[str, ...],
    expected: dict[str, str] | None,
) -> None:
    """Execute the workflow's Bash, including its full-value digest check."""
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "images")
    for expression, value in {
        "${{ inputs.environment }}": environment,
        "${{ vars.GCP_PROJECT_ID }}": "test-project",
        **{f"${{{{ steps.tags.outputs.{name} }}}}": tag for name, tag in _TAGS.items()},
    }.items():
        script = script.replace(expression, value)
    # Reads the image a VM boots, and accepts any manifest it is asked about.
    fake_gcloud = "\n".join(
        [
            "gcloud() {",
            '  case "$*" in',
            *(['    *"artifacts tags list"*) return 1 ;;'] if environment == "production" else []),
            *(f'    *"extract({key}-image)"*) echo "$REC_{key.upper()}" ;;' for key in ("daimon", "notebook", "report")),
            "  esac",
            "}",
            "",
        ]
    )  # fmt: skip
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "RUNNER_TEMP": str(tmp_path),
        "AR_HOST": "example.test",
        "REPO": "images",
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "SELECTIVE": str(selective).lower(),
        "RUN_TAG": _RUN_TAG,
        **{f"{name.upper()}_DIGEST": digests.get(name, "") for name in _TAGS},
        **{f"{name.upper()}_CHANGED": str(name in changed).lower() for name in _TAGS},
        **{f"REC_{name.upper()}": ref for name, ref in _RECORDED.items()},
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake_gcloud + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if expected is None:
        assert result.returncode != 0
        assert not output.exists() or "prebuilt=true" not in output.read_text().splitlines()
        return
    assert result.returncode == 0, result.stderr
    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert outputs == outputs | expected


@pytest.mark.parametrize(
    ("recorded", "served"),
    [
        # From another registry path: never reused.
        ("elsewhere/daimon@sha256:" + "d" * 64, True),
        # Deleted from the registry since it was deployed.
        (_RECORDED["daimon"], False),
    ],
)
def test_unusable_deployed_image_is_rebuilt(tmp_path: Path, recorded: str, served: bool) -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "images")
    script = script.replace("${{ inputs.environment }}", "staging")
    script = script.replace("${{ vars.GCP_PROJECT_ID }}", "test-project")
    for name, tag in _TAGS.items():
        script = script.replace(f"${{{{ steps.tags.outputs.{name} }}}}", tag)
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "RUNNER_TEMP": str(tmp_path),
        "AR_HOST": "example.test",
        "REPO": "images",
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "SELECTIVE": "true",
        "RUN_TAG": _RUN_TAG,
        **{f"{name.upper()}_CHANGED": "false" for name in _TAGS},
    }
    fake = (
        f'gcloud() {{ case "$*" in *extract*) echo "{recorded}" ;; '
        f"*images\\ describe*) return {0 if served else 1} ;; esac; }}\n"
    )
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert outputs["build_daimon"] == "true"
    assert outputs["daimon"] == f"example.test/test-project/images/daimon:{_RUN_TAG}"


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
            **{f"{name}_digest": _DIGEST[name] for name in _TAGS}, "harness_digest": "",
            "registry": _SOURCE,
        }),
        ((*_ALL, "daimon-harness"), _MAIN, _NOT_FOUND, {
            **{f"{name}_digest": _DIGEST[name] for name in _TAGS}, "harness_digest": _HARNESS,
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


@pytest.mark.parametrize(
    ("environment", "served", "ok"),
    [("production", True, True), ("production", False, False), ("staging", True, False)],
)
def test_production_copies_the_soaked_digests_instead_of_building(
    tmp_path: Path, environment: str, served: bool, ok: bool
) -> None:
    """Each soaked image is copied under the SHA tag and used by the digest it soaked as."""
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    script = next(step["run"] for step in steps if step.get("id") == "images")
    script = script.replace("${{ inputs.environment }}", environment)
    script = script.replace("${{ vars.GCP_PROJECT_ID }}", "test-project")
    for name, tag in _TAGS.items():
        script = script.replace(f"${{{{ steps.tags.outputs.{name} }}}}", tag)
    log = tmp_path / "calls"
    fake = (
        f'crane() {{ echo "crane $*" >> "{log}"; }}\n'
        f'gcloud() {{ echo "gcloud $*" >> "{log}"; case "$*" in *images\\ describe*) '
        f"{'echo ${5#*@}' if served else 'return 1'} ;; esac; }}\n"
    )
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "AR_HOST": "example.test",
        "REPO": "images",
        "SELECTIVE": "false",
        "SOURCE_REGISTRY": _SOURCE,
        **{f"{name.upper()}_DIGEST": digest for name, digest in _DIGEST.items()},
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    outputs = output.read_text() if output.exists() else ""
    if not ok:
        assert result.returncode != 0, "only production takes soaked digests, and only served ones"
        assert "prebuilt=" not in outputs
        return
    assert result.returncode == 0, result.stderr
    assert dict(line.split("=", 1) for line in outputs.splitlines()) == {
        "prebuilt": "false",
        **{f"build_{name}": "false" for name in _TAGS},
        **{name: f"example.test/test-project/images/{pkg}@{_DIGEST[name]}"
           for name, pkg in (("daimon", "daimon"), ("notebook", "notebook-host"), ("report", "report-host"))},
    }  # fmt: skip
    copies = [line for line in log.read_text().splitlines() if line.startswith("crane")]
    assert copies == [
        f"crane copy {_SOURCE}/{pkg}@{_DIGEST[name]} {_TAGS[name]}"
        for name, pkg in (("daimon", "daimon"), ("notebook", "notebook-host"), ("report", "report-host"))
    ]  # fmt: skip


def _deploy_steps() -> list[dict[str, Any]]:
    return _workflow("deploy.yml")["jobs"]["deploy"]["steps"]


@pytest.mark.parametrize(
    ("has_pool", "describe", "vm"),
    [
        (True, "echo RUNNING", "env-daimon-harness"),
        (True, "echo TERMINATED", ""),
        (True, "echo \"The resource 'x' was not found\" >&2; return 1", ""),
        # A rollback to a SHA from before the harness.
        (False, "echo RUNNING", ""),
        # Any other failure is loud, never a silent skip.
        (True, "echo permission denied >&2; return 1", None),
    ],
)
def test_the_harness_runs_only_on_a_running_vm_at_a_sha_that_has_it(
    tmp_path: Path, has_pool: bool, describe: str, vm: str | None
) -> None:
    step = next(step for step in _deploy_steps() if step.get("id") == "harness_vm")
    if has_pool:
        pool = tmp_path / "apps/harness/src/daimon_harness/pool.py"
        pool.parent.mkdir(parents=True)
        pool.touch()
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "RUNNER_TEMP": str(tmp_path),
        "ZONE": "zone-a",
        "VM": "env-daimon-harness",
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", f"gcloud() {{ {describe}; }}\n" + step["run"]],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if vm is None:
        assert result.returncode != 0
        return
    assert result.returncode == 0, result.stderr
    assert (output.read_text() if output.exists() else "") == (f"vm={vm}\n" if vm else "")


_PLAN_BASE = "a" * 40


@pytest.mark.parametrize(
    ("environment", "selective", "harness_vm", "digest", "changed", "took", "expected"),
    [
        # Main CI: the VM's image when unchanged since the commit the VM last took, else a
        # build under a run tag.
        ("staging", True, "env-daimon-harness", "", False, _PLAN_BASE, {
            "harness": "example.test/test-project/images/daimon-harness@sha256:" + "8" * 64,
            "build_harness": "false",
        }),
        ("staging", True, "env-daimon-harness", "", True, _PLAN_BASE, {
            "harness": f"example.test/test-project/images/daimon-harness:{_RUN_TAG}",
            "build_harness": "true",
        }),
        # A VM that was stopped through a deploy is behind: its recorded image is stale.
        ("staging", True, "env-daimon-harness", "", False, "b" * 40, {
            "harness": f"example.test/test-project/images/daimon-harness:{_RUN_TAG}",
            "build_harness": "true",
        }),
        ("staging", True, "env-daimon-harness", "", False, "", {
            "harness": f"example.test/test-project/images/daimon-harness:{_RUN_TAG}",
            "build_harness": "true",
        }),
        ("staging", False, "env-daimon-harness", "", False, _PLAN_BASE, {
            "harness": f"example.test/test-project/images/daimon-harness:{_RUN_TAG}",
            "build_harness": "true",
        }),
        ("production", False, "env-daimon-harness", _HARNESS, False, _PLAN_BASE, {
            "harness": f"example.test/test-project/images/daimon-harness@{_HARNESS}",
            "build_harness": "false",
        }),
        # No soaked harness, or no VM: the harness is left as it is.
        ("production", False, "env-daimon-harness", "", False, _PLAN_BASE, {}),
        ("production", False, "", _HARNESS, False, _PLAN_BASE, {}),
        ("staging", True, "", "", True, _PLAN_BASE, {}),
        ("staging", False, "", "", False, _PLAN_BASE, {}),
    ],
)  # fmt: skip
def test_harness_image_selection(
    tmp_path: Path,
    environment: str,
    selective: bool,
    harness_vm: str,
    digest: str,
    changed: bool,
    took: str,
    expected: dict[str, str],
) -> None:
    script = next(step["run"] for step in _deploy_steps() if step.get("id") == "images")
    for expression, value in {
        "${{ inputs.environment }}": environment,
        "${{ vars.GCP_PROJECT_ID }}": "test-project",
        "${{ steps.tags.outputs.harness }}": "example/harness:abc1234",
        **{f"${{{{ steps.tags.outputs.{name} }}}}": tag for name, tag in _TAGS.items()},
    }.items():
        script = script.replace(expression, value)
    recorded = "example.test/test-project/images/daimon-harness@sha256:" + "8" * 64
    fake = (
        "crane() { :; }\n"
        f'gcloud() {{ case "$*" in *"extract(harness-image)"*) echo "{recorded}" ;; '
        f'*"extract(deployed-sha)"*) echo "{took}" ;; '
        '*extract*) ;; *images\\ describe*) echo "${5#*@}" ;; esac; }\n'
    )
    promote = environment == "production"
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(output),
        "RUNNER_TEMP": str(tmp_path),
        "AR_HOST": "example.test",
        "REPO": "images",
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "SELECTIVE": str(selective).lower(),
        "RUN_TAG": _RUN_TAG,
        "SOURCE_REGISTRY": _SOURCE if promote else "",
        **{f"{name.upper()}_DIGEST": _DIGEST[name] if promote else "" for name in _TAGS},
        "HARNESS_DIGEST": digest,
        "HARNESS_CHANGED": str(changed).lower(),
        "HARNESS_VM": harness_vm,
        "PLAN_BASE": _PLAN_BASE if selective else "",
    }
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", fake + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert {k: v for k, v in outputs.items() if k.endswith("harness")} == expected


def test_every_harness_step_skips_without_a_harness_and_gates_before_promotion() -> None:
    steps = _deploy_steps()
    names = [step.get("name", "") for step in steps]
    by_name = dict(zip(names, steps, strict=True))
    assert without_freshness(by_name["Build + push harness image"]["if"]) == (
        "steps.images.outputs.build_harness == 'true'"
    )
    refresh = by_name["Refresh harness VM"]
    assert without_freshness(refresh["if"]) == "steps.images.outputs.harness != ''"
    position = names.index("Refresh harness VM")
    assert names.index("Register the IAP SSH key") < position
    assert names.index("Wait for staging IAP SSH key registration") < position
    # After Daimon's own services roll, pass the gates and record their digests.
    assert names.index("Refresh worker VM containers (recreate in place)") < position
    assert names.index("Wait for notebook-host VM refresh") < position
    assert names.index("Health gate") < names.index(_RECORD_STEP) < position
    assert names.index("Post-deploy smoke turn") < position
    assert (
        position
        < names.index(_RECORD_HARNESS_STEP)
        < names.index("Mark tested staging images promotable")
    )
    assert without_freshness(by_name[_RECORD_HARNESS_STEP]["if"]) == (
        "steps.images.outputs.harness != ''"
    )
    run = refresh["run"]
    skip = run.index('echo "harness config unchanged: nothing to recreate"')
    # First, a bounded wait for the VM's startup script (Docker, registry login).
    remote = run[run.index("set -euo pipefail") :]
    assert remote.index("systemctl is-active google-startup-scripts") < remote.index("config()")
    assert "for i in $(seq 1 60); do" in remote.split("config()")[0]
    assert run.index("before=$(config)") < run.index("daimon-refresh-env") < skip
    assert skip < run.index("compose pull") < run.index("/readiness") < run.index("image prune")
    # The gate wants a container that has not restarted, so a changed config always recreates it.
    assert 'if [ "$after" = "$before" ]; then\n' in run
    assert run.index("compose up -d --remove-orphans --force-recreate") < run.index("/readiness")
    assert "--env-file /etc/daimon/daimon.env -f /etc/daimon/compose.harness.yml" in run
    # The record and the promotable tag carry the harness only when it was refreshed.
    assert "HARNESS_IMAGE" not in by_name[_RECORD_STEP]["env"]
    assert "harness" not in by_name[_RECORD_STEP]["run"]
    recorded = by_name[_RECORD_HARNESS_STEP]
    assert recorded["env"]["HARNESS_IMAGE"] == "${{ steps.images.outputs.harness }}"
    promotable = by_name["Mark tested staging images promotable"]
    assert promotable["env"]["HARNESS_IMAGE"] == "${{ steps.record_harness.outputs.harness }}"
    assert 'if [ -n "$HARNESS_IMAGE" ]; then' in promotable["run"]


@pytest.mark.parametrize(
    ("ready", "restarts", "code"),
    [(False, "0", 1), (True, "0", 0), (True, "$(cat $S/tries)", 1), (True, "3", 0)],
    ids=["not_ready", "ready", "crash_loop", "restarted_long_ago"],
)
def test_a_rerun_with_the_harness_already_running_still_checks_it(
    tmp_path: Path, ready: bool, restarts: str, code: int
) -> None:
    """A deploy that failed at the readiness gate left its image running, so the rerun
    recreates nothing; it must not record that harness as deployed unless it works."""
    run = next(step for step in _deploy_steps() if step.get("name") == "Refresh harness VM")["run"]
    start = run.rindex("--command '\n") + len("--command '\n")
    remote = run[start : run.rindex("\n'")]
    remote = remote.replace("${{ steps.images.outputs.harness }}", "image@sha256:1")
    remote = remote.replace("${{ vars.GCP_AR_REPO }}", "vm")
    fakes = {
        "sudo": '[ "$1" = -E ] && shift; [ "$1" = docker ] || exit 0; exec "$@"',
        "docker": f"""case "$*" in
  *" ps "*) echo id ;;
  *" up "*|*" pull"*) echo "$*" >> $S/recreated ;;
  *Config.Image*) echo image@sha256:1 ;;
  *State.Running*) echo true ;;
  *RestartCount*) echo x >> $S/n; wc -l < $S/n | tr -d " " > $S/tries; echo {restarts} ;;
  "exec "*) exit {0 if ready else 1} ;;
esac""",
        "systemctl": "echo inactive",
        "sleep": ":",
        "sha256sum": "cat",
    }
    for name, body in fakes.items():
        path = tmp_path / name
        path.write_text(f"#!/bin/bash\n{body}\n")
        path.chmod(0o700)
    done = subprocess.run(
        ["bash", "-c", remote],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "S": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert "nothing to recreate" in done.stdout, done.stderr
    assert not (tmp_path / "recreated").exists()
    assert done.returncode == code, done.stdout + done.stderr


_RECORD_STEP = "Record deployed image digests for VM boot"
_RECORD_HARNESS_STEP = "Record deployed harness image for VM boot"
_FAKE_GCLOUD = r"""
gcloud() {
  printf '%s\n' "$*" >> "$FAKE_LOG"
  case "$*" in
    "artifacts docker images describe "*)
      case "$5" in
        *@sha256:*) printf '%s\n' "${5#*@}" ;;
        *) printf 'sha256:%s\n' "$(printf '%s' "$5" | sha256sum | cut -c1-64)" ;;
      esac ;;
    "compute instances add-metadata "*)
      [ -z "${FAKE_FAIL_WRITE:-}" ] || return 1
      printf '%s\n' "$4 ${8%%=*} ${8#*=}" >> "$FAKE_STATE" ;;
    "compute instances describe "*)
      key="${7#--format=value(metadata.items.extract(}"
      grep -F "$4 ${key%).flatten())} " "$FAKE_STATE" | tail -n 1 | cut -d' ' -f3 ;;
    *) return 1 ;;
  esac
}
"""


def _record_step() -> dict[str, Any]:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    return next(step for step in steps if step.get("name") == _RECORD_STEP)


def test_boot_digests_are_recorded_after_every_gate_and_before_promotion() -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    names = [step.get("name", "") for step in steps]
    record = names.index(_RECORD_STEP)
    assert names.index("Health gate") < record
    assert names.index("Wait for notebook-host VM refresh") < record
    assert names.index("Verify deployed installs match shipped defaults") < record
    assert record < names.index("Mark tested staging images promotable")
    assert _record_step()["if"] == "steps.fresh.outputs.superseded != 'true'"


def test_boot_digests_write_only_the_deploy_owned_keys() -> None:
    script = _record_step()["run"]
    assert "daimon-secret-env" not in script
    assert "startup-script" not in script
    keys = re.findall(r"record \"\$VM_PREFIX-\w+\" ([\w-]+)", script)
    assert keys == [
        "daimon-image",
        "notebook-image",
        "report-image",
        "deployed-sha",
    ]


@pytest.mark.parametrize("fail_write", [False, True])
def test_boot_digests_script_records_full_digest_references(
    tmp_path: Path, fail_write: bool
) -> None:
    step = _record_step()
    base = "example.test/proj/images"
    sha = "0123456789abcdef" * 2 + "01234567"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(tmp_path / "outputs"),
        "FAKE_LOG": str(tmp_path / "log"),
        "FAKE_STATE": str(tmp_path / "state"),
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "DAIMON_IMAGE": f"{base}/daimon:abc1234",
        "NOTEBOOK_IMAGE": f"{base}/notebook-host@sha256:{'b' * 64}",
        "REPORT_IMAGE": f"{base}/report-host:abc1234",
    }
    if fail_write:
        env["FAKE_FAIL_WRITE"] = "1"
    result = subprocess.run(
        [
            "bash",
            "-e",
            "-o",
            "pipefail",
            "-c",
            "sleep() { :; }\n" + _FAKE_GCLOUD + step["run"].replace("${{ inputs.sha }}", sha),
        ],  # fmt: skip
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if fail_write:
        assert result.returncode != 0
        assert "Could not record daimon-image on env-daimon-workers" in result.stderr
        return
    assert result.returncode == 0, result.stderr
    written: dict[tuple[str, str], str] = {}
    for line in (tmp_path / "state").read_text().splitlines():
        vm, key, value = line.split(" ")
        written[(vm, key)] = value
    assert written.pop(("env-daimon-workers", "deployed-sha")) == sha
    assert set(written) == {
        ("env-daimon-workers", "daimon-image"),
        ("env-daimon-notebook", "notebook-image"),
        ("env-daimon-notebook", "report-image"),
    }
    for value in written.values():
        assert re.fullmatch(rf"{re.escape(base)}/[a-z-]+@sha256:[0-9a-f]{{64}}", value)
    assert written[("env-daimon-notebook", "notebook-image")].endswith("b" * 64)
    assert "daimon:" not in "".join(written.values())
    # The promotion step tags these pinned references, never the build tags.
    outputs = dict(line.split("=", 1) for line in (tmp_path / "outputs").read_text().splitlines())
    assert outputs == {
        "daimon": written[("env-daimon-workers", "daimon-image")],
        "notebook": written[("env-daimon-notebook", "notebook-image")],
        "report": written[("env-daimon-notebook", "report-image")],
    }


@pytest.mark.parametrize("fail_write", [False, True])
def test_harness_boot_image_is_recorded_with_the_commit_it_took(
    tmp_path: Path, fail_write: bool
) -> None:
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    step = next(step for step in steps if step.get("name") == _RECORD_HARNESS_STEP)
    base = "example.test/proj/images"
    sha = "0123456789abcdef" * 2 + "01234567"
    env = {
        **os.environ,
        "GITHUB_OUTPUT": str(tmp_path / "outputs"),
        "FAKE_LOG": str(tmp_path / "log"),
        "FAKE_STATE": str(tmp_path / "state"),
        "ZONE": "zone-a",
        "VM_PREFIX": "env-daimon",
        "HARNESS_IMAGE": f"{base}/daimon-harness:abc1234",
    }
    if fail_write:
        env["FAKE_FAIL_WRITE"] = "1"
    result = subprocess.run(
        [
            "bash",
            "-e",
            "-o",
            "pipefail",
            "-c",
            "sleep() { :; }\n" + _FAKE_GCLOUD + step["run"].replace("${{ inputs.sha }}", sha),
        ],  # fmt: skip
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if fail_write:
        assert result.returncode != 0
        assert "Could not record harness-image on env-daimon-harness" in result.stderr
        return
    assert result.returncode == 0, result.stderr
    written = dict(
        (tuple(line.split(" ")[:2]), line.split(" ")[2])
        for line in (tmp_path / "state").read_text().splitlines()
    )
    recorded = written.pop(("env-daimon-harness", "harness-image"))
    assert written == {("env-daimon-harness", "deployed-sha"): sha}
    assert re.fullmatch(rf"{re.escape(base)}/daimon-harness@sha256:[0-9a-f]{{64}}", recorded)
    assert (tmp_path / "outputs").read_text() == f"harness={recorded}\n"


@pytest.mark.parametrize(
    "state",
    [
        "first",
        "repeat",
        "missing-minters",
        "missing-service",
        "resume-live",
        "resume-expired",
        "missing-cutoff",
    ],
)
def test_mcp_cutover_shell_drains_every_minter_before_strict_admission(
    tmp_path: Path, state: str
) -> None:
    """Execute both actual deploy phases offline, including old MCP requests."""
    import json

    from daimon.core.turn.ceiling import TURN_CEILING_S

    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    names = [step.get("name") for step in steps]
    assert names.index("Deploy MCP registered minters") < names.index(
        "Refresh worker VM containers (recreate in place)"
    )
    assert names.index("Wait for notebook-host VM refresh") < names.index(
        "Drain legacy MCP turns before first verifier cutover"
    )
    clock = tmp_path / "clock"
    clock.write_text("1000")
    env_rows = [{"name": "UNRELATED_SECRET", "value": "do-not-print"}]
    if state in {"repeat", "resume-live", "resume-expired", "missing-cutoff"}:
        env_rows += [
            {
                "name": "DAIMON_MCP__ALLOW_LEGACY_TOKENS",
                "value": "false" if state == "repeat" else "true",
            },
            {
                "name": "DAIMON_MCP__LEGACY_TOKEN_CUTOFF",
                "value": "2026-10-16T05:00:00Z"
                if state == "resume-live"
                else "2026-10-16T00:00:00Z",
            },
        ]
    if state == "missing-cutoff":
        env_rows = [row for row in env_rows if row["name"] != "DAIMON_MCP__LEGACY_TOKEN_CUTOFF"]
    receipt = {
        "spec": {"template": {"spec": {"timeoutSeconds": 300, "containers": [{"env": env_rows}]}}}
    }
    (tmp_path / "service.json").write_text(json.dumps(receipt))
    commands = {
        "gcloud": '#!/bin/sh\nif [ "$3" = describe ]; then [ "$STATE" != missing-service ] || exit 1; cat "$RUNNER_TEMP/service.json"; else echo "$*" >> "$RUNNER_TEMP/updates"; fi\n',
        "date": '#!/bin/sh\nif [ "$1" = +%s ]; then cat "$RUNNER_TEMP/clock"; elif [ "$3" = "+5 hours" ]; then echo 2026-10-16T05:00:00Z; elif [ "$3" = "2026-10-16T05:00:00Z" ]; then echo 19000; elif [ "$3" = "2026-10-16T00:00:00Z" ]; then echo 500; else echo 2026-10-16T01:00:00Z; fi\n',
        "sleep": '#!/bin/sh\necho "$(( $(cat "$RUNNER_TEMP/clock") + $1 ))" > "$RUNNER_TEMP/clock"\n',
    }
    for command, body in commands.items():
        executable = tmp_path / command
        executable.write_text(body)
        executable.chmod(0o700)
    output = tmp_path / "outputs"
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_OUTPUT": str(output),
        "REGION": "offline",
        "STATE": state,
    }

    def run(step_id: str, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
        script = next(step["run"] for step in steps if step.get("id") == step_id)
        script = script.replace("${{ vars.GCP_AR_REPO }}", "offline").replace(
            "${{ steps.images.outputs.daimon }}", "offline/image"
        )
        return subprocess.run(
            ["bash", "-euo", "pipefail", "-c", script],
            env=environment,
            capture_output=True,
            text=True,
            timeout=10,
        )

    first = run("mcp_minters", env)
    assert "do-not-print" not in first.stdout + first.stderr
    if state in {"missing-service", "missing-cutoff"}:
        assert first.returncode != 0 and not (tmp_path / "updates").exists()
        return
    assert first.returncode == 0, first.stderr
    strict = state in {"repeat", "resume-expired"}
    assert output.read_text() == ("window=false\n" if strict else "window=true\n")
    updates = (tmp_path / "updates").read_text()
    assert "ALLOW_LEGACY_TOKENS=" + ("false" if strict else "true") in updates
    if state == "resume-live":
        assert "LEGACY_TOKEN_CUTOFF=2026-10-16T05:00:00Z" in updates
        assert "+5 hours" not in first.stdout
    if state != "missing-minters":
        (tmp_path / "workers-refreshed-at").write_text("1100")
    second = run("mcp_cutover", {**env, "LEGACY_WINDOW": "false" if strict else "true"})
    assert "do-not-print" not in second.stdout + second.stderr
    if state == "missing-minters":
        assert second.returncode != 0
        assert len((tmp_path / "updates").read_text().splitlines()) == 1
    elif state in {"first", "resume-live"}:
        assert second.returncode == 0, second.stderr
        assert int(clock.read_text()) >= 1000 + 300 + TURN_CEILING_S + 60
        assert "ALLOW_LEGACY_TOKENS=false" in (tmp_path / "updates").read_text().splitlines()[-1]
    else:
        assert second.returncode == 0 and clock.read_text() == "1000"
        assert len((tmp_path / "updates").read_text().splitlines()) == 1


def test_deploys_leave_turn_switches_to_the_environment_config() -> None:
    """Deploys never pin turn switches; each environment's own config sets them."""
    assert "DAIMON_TURN__" not in (_WORKFLOWS / "deploy.yml").read_text()


def test_staging_configuration_matrix_blocks_deploy_and_runs_real_paths() -> None:
    jobs = _workflow("ci.yml")["jobs"]
    job = jobs["pytest-staging-config"]
    assert "pytest-staging-config" in jobs["deploy-gcp"]["needs"]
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


_CLEAR_STEP = "Forget the deployed commit until this deploy passes"


@pytest.mark.parametrize("removable", [True, False])
def test_staging_forgets_its_deployed_commit_before_any_change(
    tmp_path: Path, removable: bool
) -> None:
    """A deploy that stops midway leaves no record, so the next one is full."""
    steps = _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
    names = [step.get("name") for step in steps]
    assert names.index("Plan the components to refresh") < names.index(_CLEAR_STEP)
    assert names.index(_CLEAR_STEP) < names.index("Run migrations (blocking gate)")
    step = steps[names.index(_CLEAR_STEP)]
    assert without_freshness(step["if"]) == "inputs.environment == 'staging'"
    state = tmp_path / "deployed-sha"
    state.write_text("a" * 40)
    fake = (
        'gcloud() { case "$*" in *describe*) cat "$STATE" ;; '
        '*remove-metadata*) [ "$REMOVABLE" = 1 ] && : > "$STATE" ;; esac; }\n'
        "sleep() { :; }\n"
    )
    result = subprocess.run(
        ["bash", "-e", "-c", fake + step["run"]],
        env={
            **os.environ,
            "STATE": str(state),
            "REMOVABLE": str(int(removable)),
            "WORKERS_VM": "vm",
            "ZONE": "zone-a",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert (result.returncode == 0) is removable, result.stderr
    assert (state.read_text() == "") is removable


@pytest.mark.parametrize(
    ("name", "planned", "marker"),
    [
        ("Refresh worker VM containers (recreate in place)", "workers", "worker"),
        ("Start notebook-host VM refresh (in the background)", "notebook_vm", "notebook"),
    ],
)
def test_every_deploy_refreshes_vm_env_and_recreates_only_on_change(
    name: str, planned: str, marker: str
) -> None:
    """A secret change reaches both VMs with the next deploy, whatever it changed."""
    steps = {step.get("name"): step for step in _workflow("deploy.yml")["jobs"]["deploy"]["steps"]}
    assert steps[name]["if"] == "steps.fresh.outputs.superseded != 'true'"
    run = steps[name]["run"]
    skip = run.index(f'echo "{marker} config unchanged: nothing to recreate"')
    assert run.index("before=$(config)") < run.index("daimon-refresh-env") < skip
    assert run.index(f"steps.plan.outputs.{planned}") < skip < run.index(".yml pull")


def test_a_config_change_recreates_and_checks_every_worker() -> None:
    steps = {step.get("name"): step for step in _workflow("deploy.yml")["jobs"]["deploy"]["steps"]}
    run = steps["Refresh worker VM containers (recreate in place)"]["run"]
    marker = "config changed: recreating every service"
    assert run.index("before=$(config)") < run.index("daimon-refresh-env")
    assert run.index(f'echo "{marker}"') < run.index("wants() {")
    assert f'grep -q "^{marker}"' in run
    # Nothing restarted, so the refresh must not stamp the workers as refreshed.
    unchanged = "worker config unchanged"
    assert f'echo "{unchanged}: nothing to recreate"' in run
    assert run.index(f'grep -q "^{unchanged}"') < run.index("workers-refreshed-at")
    reconcile = "steps.refresh.outputs.reconcile || steps.plan.outputs.reconcile"
    settle = steps["Let the adapters' boot reconcile settle"]
    assert settle["env"]["SERVICES"] == f"${{{{ {reconcile} }}}}"
    for step in (settle, steps["Verify deployed installs match shipped defaults"]):
        assert without_freshness(step["if"]) == f"({reconcile}) != ''"
    assert "steps.refresh.outputs.smoke == 'true'" in steps["Post-deploy smoke turn"]["if"]


def test_guard_jobs_run_the_checks_in_parallel_and_stay_out_of_the_deploy_gate() -> None:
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
        assert name not in jobs["deploy-gcp"]["needs"]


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


def test_deploy_refuses_a_migration_main_never_added(tmp_path: Path) -> None:
    """A branch commit main reached through a merge can hold a pre-rechain migration id."""
    step = next(
        s
        for s in _workflow("deploy.yml")["jobs"]["deploy"]["steps"]
        if s.get("name") == "Refuse migrations that are not on main"
    )

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            cwd=tmp_path, check=True, capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip

    def commit(*names: str, rename: tuple[str, str] | None = None) -> str:
        versions = tmp_path / "packages/core/alembic/versions"
        versions.mkdir(parents=True, exist_ok=True)
        for name in names:
            (versions / name).write_text(name)
        if rename:
            git("mv", *(f"packages/core/alembic/versions/{n}" for n in rename))
        git("add", "-A")
        git("commit", "-qm", "c")
        return git("rev-parse", "HEAD")

    git("init", "-qb", "main")
    commit("0221_a.py")
    git("checkout", "-qb", "feature")
    stale = commit("0222_mine.py")
    commit(rename=("0222_mine.py", "0223_mine.py"))
    git("checkout", "-q", "main")
    commit("0222_other.py")
    git("merge", "-q", "--no-ff", "feature", "-m", "Merge pull request #1")
    git("update-ref", "refs/remotes/origin/main", "main")

    def guard(sha: str) -> int:
        env = {**os.environ, "SHA": sha}
        run = ["bash", "-e", "-c", step["run"]]
        return subprocess.run(run, cwd=tmp_path, env=env, capture_output=True).returncode

    assert guard(git("rev-parse", "main")) == 0, "main's own SHA deploys"
    assert guard(stale) != 0, "0222_mine was rechained before the merge; main never added it"


def test_staging_deploys_wait_out_a_quiet_window() -> None:
    """A burst of merges deploys once: deploy-gcp waits for a job that sleeps from push time."""
    jobs = _workflow("ci.yml")["jobs"]
    quiet, deploy = jobs["staging-quiet"], jobs["deploy-gcp"]
    assert quiet["if"] == deploy["if"], "the window runs exactly when the deploy does"
    assert "needs" not in quiet, "it must start with the push, in parallel with the tests"
    assert "staging-quiet" in deploy["needs"], "the deploy must wait for the window"
    assert quiet["timeout-minutes"] <= 35, "the wait is bounded"
    assert "cancel-in-progress" not in quiet.get("concurrency", {}), (
        "cancelling turns older runs cancelled"
    )
    script = quiet["steps"][0]["run"]
    assert "vars.STAGING_QUIET_MINUTES" in quiet["steps"][0]["env"]["QUIET"]
    assert "${QUIET:-5}" in script, "the default window is 5 minutes"
    assert jobs["docker-publish-candidate"].get("needs") is None, (
        "the candidate image is not delayed"
    )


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
