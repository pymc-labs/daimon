"""Run the deploy's shell offline: `scripts/ci/` and the steps written out in deploy.yml.

Every command that leaves the machine (gcloud, docker, crane, gh, curl) is a stub on PATH that
logs its call; git, jq, Python and Bash are real.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from scripts.ci import settle

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPTS = _ROOT / "scripts/ci"
_SHA = "a" * 40
_BASE = "b" * 40
_REGISTRY = "example.test/project/images"
_SOURCE = "example.test/staging/images"


def _digest(char: str) -> str:
    return "sha256:" + char * 64


def _step(name: str) -> str:
    workflow = yaml.safe_load((_ROOT / ".github/workflows/deploy.yml").read_text())
    for step in workflow["jobs"]["deploy"]["steps"]:
        for each in step.get("parallel", [step]):
            if each.get("name") == name:
                return each["run"]
    raise AssertionError(f"no step named {name}")


class Runner:
    """A stand-in for the GitHub runner, or for the VM a script is sent to."""

    def __init__(self, home: Path) -> None:
        self.home = home
        self.bin = home / "bin"
        self.bin.mkdir()
        self.log = home / "calls"
        self.output = home / "output"
        self.env = {
            "PATH": f"{self.bin}:{Path(sys.executable).parent}:{os.environ['PATH']}",
            "HOME": str(home),
            "S": str(home),
            "GITHUB_OUTPUT": str(self.output),
            "GITHUB_REPOSITORY": "o/r",
            "GITHUB_RUN_ID": "7",
            "GITHUB_RUN_ATTEMPT": "1",
            "ENVIRONMENT": "staging",
            "SHA": _SHA,
            "REGION": "region-a",
            "ZONE": "zone-a",
            "PROJECT_ID": "project",
            "REPO": "images",
            "REGISTRY": _REGISTRY,
            "SOURCE_REGISTRY": "",
        }
        self.stub("sleep", "")

    def stub(self, name: str, body: str) -> None:
        path = self.bin / name
        path.write_text(f'#!/bin/bash\necho "{name} $*" >> "$S/calls"\n{body}\n')
        path.chmod(0o755)

    def script(self, name: str, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
        return self.execute([str(_SCRIPTS / name), *args], env)

    def shell(self, text: str, cwd: Path = _ROOT, **env: str) -> subprocess.CompletedProcess[str]:
        """As Actions runs a step that names no shell."""
        return self.execute(["bash", "-e", "-c", text], env, cwd)

    def execute(
        self, command: list[str], env: dict[str, str], cwd: Path = _ROOT
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            command, cwd=cwd, env=self.env | env, capture_output=True, text=True, input="",
            check=False,
        )  # fmt: skip

    @property
    def outputs(self) -> dict[str, str]:
        text = self.output.read_text() if self.output.exists() else ""
        return dict(line.split("=", 1) for line in text.splitlines())

    def calls(self, start: str) -> list[str]:
        text = self.log.read_text() if self.log.exists() else ""
        return [line for line in text.splitlines() if line.startswith(start)]


@pytest.fixture
def runner(tmp_path: Path) -> Runner:
    return Runner(tmp_path)


# --- the start: superseded, plan, images ------------------------------------------------


@pytest.mark.parametrize(
    ("head", "status", "behind", "superseded"),
    [
        (_BASE, "ahead", 0, True),
        (_SHA, "identical", 0, False),  # main's head always deploys
        (_BASE, "diverged", 2, False),  # off main: never skipped on a guess
        (_BASE, "", 0, False),  # the comparison fails
        ("", "ahead", 0, False),  # main cannot be read
    ],
)
def test_only_a_commit_main_has_moved_past_is_superseded(
    runner: Runner, head: str, status: str, behind: int, superseded: bool
) -> None:
    compared = shlex.quote(json.dumps({"status": status, "behind_by": behind}))
    runner.stub(
        "gh",
        f"""case "$2" in
  repos/o/r/commits/main) [ -n "{head}" ] || exit 1; echo '{{"sha": "{head}"}}' | jq -r "$4" ;;
  repos/o/r/compare/{_SHA}...{head}) [ -n "{status}" ] || exit 1; echo {compared} | jq -r "$4" ;;
  *) exit 1 ;;
esac""",
    )
    done = runner.shell(_step("Skip a deploy main has already superseded"))
    assert done.returncode == 0, done.stderr
    assert runner.outputs == ({"superseded": "true"} if superseded else {})


@pytest.mark.parametrize(
    ("environment", "selective", "recorded", "base"),
    [
        ("staging", "true", _BASE, _BASE),
        ("staging", "true", "", ""),
        ("staging", "true", "main", ""),
        ("staging", "true", _BASE + "; true", ""),
        ("staging", "false", _BASE, ""),
        ("production", "true", _BASE, ""),
    ],
)
def test_only_a_selective_staging_deploy_plans_against_the_recorded_commit(
    runner: Runner, environment: str, selective: str, recorded: str, base: str
) -> None:
    runner.stub("gcloud", f"echo {shlex.quote(recorded)}")
    runner.stub("python3", "")
    done = runner.shell(
        _step("Plan the components to refresh"), ENVIRONMENT=environment, SELECTIVE=selective
    )
    assert done.returncode == 0, done.stderr
    assert runner.outputs == {"base": base}
    assert runner.calls("python3") == [
        f"python3 scripts/ci/plan.py deploy --base {base} --head {_SHA}"
    ]


@pytest.mark.parametrize(
    ("job", "applied"),
    [
        (f'{{"metadata": {{"labels": {{"migrated-sha": "{_BASE}"}}}}}}', _BASE),
        ('{"metadata": {}}', ""),
        ("", ""),  # the job cannot be read
    ],
)
def test_migrations_are_compared_with_the_commit_that_ran_last(
    runner: Runner, job: str, applied: str
) -> None:
    runner.stub("gcloud", f"[ -n '{job}' ] || exit 1; echo '{job}'")
    runner.stub("python3", "")
    done = runner.shell(_step("Decide whether migrations run"))
    assert done.returncode == 0, done.stderr
    assert runner.calls("python3") == [
        f"python3 scripts/ci/plan.py migrate --base {applied} --head {_SHA}"
    ]


# What gcloud prints when a package was never pushed, trimmed; its names are not real.
_NO_PACKAGE = """ERROR: (gcloud.artifacts.tags.list) HttpError accessing \
<https://example.test/v1/projects/project/locations/region-a/repositories/images/packages/\
daimon/tags?alt=json>: response: <{'status': 404}>, content <{
  "error": {
    "code": 404,
    "message": "Requested entity was not found.",
    "status": "NOT_FOUND"
  }
}
>"""
_RECORDED = f"{_REGISTRY}/daimon@{_digest('d')}"
_TO_BUILD = {"ref": f"{_REGISTRY}/daimon:deploy-7-1", "build": "true"}


def _reuse(char: str) -> dict[str, str]:
    return {"ref": f"{_REGISTRY}/daimon@{_digest(char)}", "build": "false"}


@pytest.mark.parametrize(
    ("changed", "registry", "expected"),
    [
        # A rerun, or a manual deploy of this commit after main's own: its tested image.
        ("true", {"tagged": _digest("e")}, _reuse("e")),
        ("true", {"tagged": "sha256:short"}, None),
        ("true", {"tagged": _digest("e"), "served": "no"}, None),
        ("true", {"tagged": "error"}, None),
        ("true", {"tagged": "no package"}, _TO_BUILD),
        ("true", {"tagged": "no package", "repository": "no"}, None),
        # Changed: built under a run tag, never under the tag promote.yml trusts.
        ("true", {"recorded": _RECORDED}, _TO_BUILD),
        # Unchanged: the image the VM boots, unless it is elsewhere or gone.
        ("false", {"recorded": _RECORDED}, _reuse("d")),
        ("false", {"recorded": f"elsewhere/daimon@{_digest('d')}"}, _TO_BUILD),
        ("false", {"recorded": _RECORDED, "served": "no"}, _TO_BUILD),
        ("false", {}, _TO_BUILD),
    ],
)
def test_image_selection_on_staging(
    runner: Runner, changed: str, registry: dict[str, str], expected: dict[str, str] | None
) -> None:
    runner.stub(
        "gcloud",
        f"""case "$*" in
  "artifacts tags list "*)
    case "$TAGGED" in
      error) echo "PERMISSION_DENIED" >&2; exit 1 ;;
      "no package") echo {shlex.quote(_NO_PACKAGE)} >&2; exit 1 ;;
      *) echo "$TAGGED" ;;
    esac ;;
  "artifacts repositories describe "*) [ "$REPOSITORY" != no ] ;;
  "artifacts docker images describe "*) [ "$SERVED" != no ] ;;
  "compute instances describe vm "*"extract(daimon-image)"*) echo "$RECORDED" ;;
  *) exit 90 ;;
esac""",
    )
    env = {name: "" for name in ("TAGGED", "REPOSITORY", "SERVED", "RECORDED")}
    env |= {name.upper(): value for name, value in registry.items()}
    done = runner.script("select_image.sh", "daimon", changed, "vm", "daimon-image", **env)
    assert (done.returncode == 0) is (expected is not None), done.stderr
    assert runner.outputs == (expected or {})


@pytest.mark.parametrize(
    ("digest", "ok"), [(_digest("c"), True), ("", False), (_digest("c") + "\nx", False)]
)
def test_a_promote_uses_exactly_the_soaked_digest(runner: Runner, digest: str, ok: bool) -> None:
    runner.stub("gcloud", "exit 90")
    done = runner.script(
        "select_image.sh", "daimon", "true", "vm", "daimon-image",
        ENVIRONMENT="production", SOURCE_REGISTRY=_SOURCE, DIGEST=digest,
    )  # fmt: skip
    assert (done.returncode == 0) is ok
    assert runner.outputs == (_reuse("c") if ok else {})


def test_a_production_deploy_without_soaked_images_builds_them(runner: Runner) -> None:
    runner.stub("gcloud", "exit 90")
    done = runner.script(
        "select_image.sh", "daimon", "true", "vm", "daimon-image", ENVIRONMENT="production"
    )
    assert done.returncode == 0, done.stderr
    assert runner.outputs == _TO_BUILD


_HARNESS = f"{_REGISTRY}/daimon-harness@{_digest('8')}"
_HARNESS_BUILD = {"ref": f"{_REGISTRY}/daimon-harness:deploy-7-1", "build": "true"}


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ({}, {"ref": _HARNESS, "build": "false"}),
        ({"changed": "true"}, _HARNESS_BUILD),
        # The VM missed the last deploy, so "unchanged since then" says nothing about it.
        ({"took": "c" * 40}, _HARNESS_BUILD),
        ({"base": "", "took": ""}, _HARNESS_BUILD),
        ({"source": _SOURCE, "digest": _digest("9")},
         {"ref": f"{_REGISTRY}/daimon-harness@{_digest('9')}", "build": "false"}),
        # Left as it is: no soaked harness, a commit from before it, no VM, a stopped VM.
        ({"source": _SOURCE}, {}),
        ({"pool": "no"}, {}),
        ({"vm": "missing"}, {}),
        ({"vm": "TERMINATED"}, {}),
        # Any other failure is loud, never a silent skip.
        ({"vm": "denied"}, None),
    ],
)  # fmt: skip
def test_harness_image_selection(
    runner: Runner, case: dict[str, str], expected: dict[str, str] | None
) -> None:
    case = {"changed": "false", "base": _BASE, "took": _BASE, "vm": "RUNNING"} | case
    runner.stub("git", '[ "$POOL" != no ]')
    runner.stub(
        "gcloud",
        """case "$*" in
  "compute instances describe images-harness "*"value(status)"*)
    case "$VM" in
      missing) echo "The resource 'x' was not found" >&2; exit 1 ;;
      denied) echo "permission denied" >&2; exit 1 ;;
      *) echo "$VM" ;;
    esac ;;
  *"extract(deployed-sha)"*) echo "$TOOK" ;;
  *"extract(harness-image)"*) echo "$HARNESS" ;;
  "artifacts "*) ;;
  *) exit 90 ;;
esac""",
    )
    done = runner.script(
        "select_harness.sh", case["changed"], case["base"], HARNESS=_HARNESS, VM=case["vm"],
        TOOK=case["took"], POOL=case.get("pool", ""), SOURCE_REGISTRY=case.get("source", ""),
        DIGEST=case.get("digest", ""),
    )  # fmt: skip
    assert (done.returncode == 0) is (expected is not None), done.stderr
    assert runner.outputs == (expected or {})


@pytest.mark.parametrize("served", [True, False])
def test_soaked_images_are_copied_and_checked_under_their_digest(
    runner: Runner, served: bool
) -> None:
    runner.stub("crane", "")
    runner.stub("gcloud", "ref=$5; echo ${ref#*@}" if served else "echo sha256:other")
    images = [f"{_REGISTRY}/daimon@{_digest('a')}", f"{_REGISTRY}/report-host@{_digest('b')}"]
    # Without a harness, its reference is empty.
    done = runner.shell(
        _step("Copy the soaked images"), IMAGES=f"{' '.join(images)} ", SOURCE_REGISTRY=_SOURCE
    )
    assert (done.returncode == 0) is served, done.stderr
    assert sorted(runner.calls("crane")) == [
        f"crane copy {_SOURCE}/daimon@{_digest('a')} {_REGISTRY}/daimon:{_SHA}",
        f"crane copy {_SOURCE}/report-host@{_digest('b')} {_REGISTRY}/report-host:{_SHA}",
    ]


@pytest.mark.parametrize(
    ("ref", "built", "pinned"),
    [
        (f"{_REGISTRY}/daimon:deploy-7-1", _digest("a"), f"{_REGISTRY}/daimon@{_digest('a')}"),
        (f"{_REGISTRY}/daimon@{_digest('b')}", "", f"{_REGISTRY}/daimon@{_digest('b')}"),
        (f"{_REGISTRY}/daimon:deploy-7-1", "", None),  # built, but it returned no digest
        (f"elsewhere/daimon@{_digest('b')}", "", None),
    ],
)
def test_every_image_is_pinned_by_digest(
    runner: Runner, ref: str, built: str, pinned: str | None
) -> None:
    other = f"{_REGISTRY}/report-host@{_digest('c')}"
    done = runner.shell(
        _step("Pin the images by digest"), DAIMON=ref, DAIMON_BUILT=built, NOTEBOOK=other,
        NOTEBOOK_BUILT="", REPORT=other, REPORT_BUILT="", HARNESS="", HARNESS_BUILT="",
    )  # fmt: skip
    assert (done.returncode == 0) is (pinned is not None)
    assert runner.outputs.get("daimon") == pinned
    assert "harness" not in runner.outputs


def test_a_migration_main_never_added_is_refused(runner: Runner, tmp_path: Path) -> None:
    """A branch commit main reached through a merge can hold a pre-rechain migration id."""
    origin, checkout = tmp_path / "origin", tmp_path / "checkout"
    origin.mkdir()
    versions = "packages/core/alembic/versions"

    def git(*args: str, cwd: Path = origin) -> str:
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            cwd=cwd, check=True, capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip

    def commit(name: str = "", rename: tuple[str, str] | None = None) -> str:
        (origin / versions).mkdir(parents=True, exist_ok=True)
        if name:
            (origin / versions / name).write_text(name)
        if rename:
            git("mv", *(f"{versions}/{n}" for n in rename))
        git("add", "-A")
        git("commit", "-qm", "c")
        return git("rev-parse", "HEAD")

    git("init", "-qb", "main")
    git("config", "uploadpack.allowAnySHA1InWant", "true")
    git("config", "uploadpack.allowFilter", "true")
    old = commit("0221_a.py")
    git("checkout", "-qb", "feature")
    stale = commit("0222_mine.py")
    commit(rename=("0222_mine.py", "0223_mine.py"))
    git("checkout", "-q", "main")
    commit("0222_other.py")
    git("merge", "-q", "--no-ff", "feature", "-m", "Merge pull request #1")
    commit(rename=("0223_mine.py", "0224_mine.py"))

    def refused(sha: str) -> bool:
        shutil.rmtree(checkout, ignore_errors=True)
        git("clone", "-q", "--depth=1", origin.as_uri(), str(checkout), cwd=tmp_path)
        fetched = runner.shell(_step("Fetch the commit to deploy"), cwd=checkout, SHA=sha)
        assert fetched.returncode == 0, fetched.stderr
        done = runner.shell(_step("Refuse migrations that are not on main"), checkout, SHA=sha)
        return done.returncode != 0

    assert not refused(git("rev-parse", "main"))
    assert not refused(git("rev-parse", "main~1")), "a name main later changed"
    assert not refused(old)
    assert refused(stale), "0222_mine was renumbered before the merge; main never added it"


# --- metadata ---------------------------------------------------------------------------

_METADATA = """[ "$3" = describe ] || [ -z "$FAIL" ] || exit 1
case "$*" in
  "compute instances describe "*) key=${7#*extract(}; cat "$S/meta-${key%).flatten())}" 2> /dev/null || true ;;
  "compute instances add-metadata "*)
    IFS=,; for pair in $8; do echo "${pair#*=}" > "$S/meta-${pair%%=*}"; done ;;
  "compute instances remove-metadata "*) rm "$S/meta-$8" ;;
esac"""


@pytest.mark.parametrize("fails", [False, True])
def test_the_deployed_commit_is_forgotten_before_a_staging_deploy(
    runner: Runner, fails: bool
) -> None:
    """A deploy that stops midway leaves no record, so the next one is full."""
    (runner.home / "meta-deployed-sha").write_text(_BASE)
    runner.stub("gcloud", _METADATA)
    done = runner.shell(
        _step("Forget the deployed commit until this deploy passes"), FAIL="1" if fails else ""
    )
    assert (done.returncode != 0) is fails
    assert (runner.home / "meta-deployed-sha").exists() is fails


@pytest.mark.parametrize("fails", [False, True])
def test_a_vm_record_is_one_write_and_read_back(runner: Runner, fails: bool) -> None:
    runner.stub("gcloud", _METADATA)
    done = runner.script(
        "record.sh", "vm", f"daimon-image={_RECORDED}", f"deployed-sha={_SHA}",
        FAIL="1" if fails else "",
    )  # fmt: skip
    assert (done.returncode != 0) is fails
    writes = runner.calls("gcloud compute instances add-metadata")
    assert len(writes) == (3 if fails else 1)
    if fails:
        assert "Could not record daimon-image" in done.stderr
    else:
        assert (runner.home / "meta-daimon-image").read_text().strip() == _RECORDED
        assert (runner.home / "meta-deployed-sha").read_text().strip() == _SHA


# --- the VMs ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "failures", "ok", "tries"),
    [("RUNNING", 2, True, 3), ("RUNNING", 9, False, 6), ("TERMINATED", 0, True, 0)],
)
def test_the_ssh_key_reaches_one_vm_and_then_the_other(
    runner: Runner, status: str, failures: int, ok: bool, tries: int
) -> None:
    runner.stub(
        "gcloud",
        f"""case "$*" in
  *"instances describe images-workers"*) echo {status} ;;
  "compute ssh images-workers "*)
    [ "$(grep -c "compute ssh images-workers" "$S/calls")" -gt {failures} ] ;;
esac""",
    )
    done = runner.script("iap-ssh-key.sh", "images", "zone-a")
    assert (done.returncode == 0) is ok
    connections = runner.calls("gcloud compute ssh")
    assert connections[0].startswith("gcloud compute ssh images-notebook ")
    assert len(connections) == 1 + tries


def test_a_script_reaches_the_vm_whole_with_its_settings_and_input(runner: Runner) -> None:
    runner.stub("gcloud", '[ "$3" = vm ] && [ "${@: -2:1}" = --command ] && exec sh -c "${@: -1}"')
    runner.stub("sudo", 'exec env "$@"')
    script = runner.home / "remote.sh"
    script.write_text("read -r word\necho \"it's $NAME: $word\" # it's a comment\n")
    done = subprocess.run(
        [str(_SCRIPTS / "on_vm.sh"), "vm", str(script), "NAME=a 'quoted' $value"],
        env=runner.env, input="go\n", capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert done.stdout == "it's a 'quoted' $value: go\n", done.stderr


@pytest.mark.parametrize(
    ("case", "outputs"),
    [
        ({}, {"workers": "handed over"}),
        ({"RESULT": "workers: unchanged"}, {"workers": "unchanged"}),
        # A failed MCP update never sends `go`, so the old release keeps running.
        ({"UPDATE": "fail"}, None),
        ({"READY": "no"}, None),
        ({"RESULT": "something else"}, None),
        # MCP not selected: only the workers.
        ({"UPDATE_MCP": "false", "UPDATE": "fail"}, {"workers": "handed over"}),
        # A stopped worker VM does not hold MCP back.
        ({"VM": "TERMINATED"}, {"workers": "stopped"}),
        ({"VM": "TERMINATED", "UPDATE": "fail"}, None),
    ],
)
def test_the_workers_take_over_only_when_mcp_answers(
    runner: Runner, case: dict[str, str], outputs: dict[str, str] | None
) -> None:
    scripts = runner.home / "scripts"
    scripts.mkdir()
    for name in ("hand_over.sh", "on_vm.sh"):
        shutil.copy(_SCRIPTS / name, scripts)
    (scripts / "refresh_workers.sh").write_text("# runs on the VM\n")
    runner.stub("curl", '[ "$READY" != no ]')
    runner.stub(
        "gcloud",
        """case "$*" in
  "compute instances describe images-workers "*) echo "$VM" ;;
  "run services update "*) [ "$UPDATE" != fail ] ;;
  "run services describe "*) echo https://mcp.example.test ;;
  "compute ssh images-workers "*)
    read -r word || true
    echo "input: $word" >> "$S/calls"
    echo loading
    [ "$word" = go ] || exit 1
    echo "$RESULT" ;;
  *) exit 90 ;;
esac""",
    )
    env = {"VM": "RUNNING", "UPDATE_MCP": "true", "UPDATE": "", "READY": "",
           "RESULT": "workers: handed over", "DAIMON_IMAGE": _RECORDED} | case  # fmt: skip
    done = runner.execute([str(scripts / "hand_over.sh")], env)
    assert (done.returncode == 0) is (outputs is not None), done.stderr
    written = runner.outputs
    if written.get("workers") != "stopped":
        assert written.pop("at", "0").isdigit()
    assert written == (outputs or {})
    went = case.get("VM") != "TERMINATED" and not (
        env["UPDATE_MCP"] == "true" and (env["UPDATE"] or env["READY"])
    )
    assert runner.calls("input:") == (
        ["input: go"] if went else [] if case.get("VM") else ["input: "]
    )
    updates = runner.calls("gcloud run services update")
    assert len(updates) == (env["UPDATE_MCP"] == "true")
    assert all(f"--image {_RECORDED}" in call for call in updates)


#: A VM: `docker` answers from the files in $S, `gcloud storage cp` brings the new assets.
_VM_DOCKER = """case "$*" in
  *" ps "*) echo id ;;
  *" up "*) echo "$*" >> "$S/recreated" ;;
  *Config.Image*) cat "$S/image" ;;
  *"State.Running}} {{"*) echo "true $RESTARTS" ;;
  *State.Running*) echo "$CADDY" ;;
  *RestartCount*) echo "$RESTARTS_BEFORE" ;;
  "exec "*) [ "$HEALTHY" = yes ] ;;
esac"""


def _on_vm(
    runner: Runner, script: str, assets: dict[str, str], settings: str, **env: str
) -> subprocess.CompletedProcess[str]:
    etc, bucket = runner.home / "etc", runner.home / "bucket"
    for folder in (etc, bucket):
        folder.mkdir()
    (etc / "daimon.env").write_text("SETTING=1")
    for name, text in assets.items():
        (etc / name).write_text("as before")
        (bucket / name).write_text(text)
    (bucket / "daimon-refresh-env").write_text(
        f'#!/bin/sh\nprintf %s "{settings}" > "{etc}/daimon.env"\n'
    )
    runner.stub("gcloud", 'src=$3 dst=$4; cp "$src" "$dst"')
    runner.stub("docker", _VM_DOCKER)
    runner.stub("systemctl", "echo inactive")
    runner.stub("sha256sum", 'cat ${1:+"$1"}')
    text = (_SCRIPTS / script).read_text()
    text = text.replace("/etc/daimon", str(etc)).replace("/usr/local/bin", str(runner.bin))
    defaults = {
        "RESTARTS": "0",
        "RESTARTS_BEFORE": "0",
        "HEALTHY": "yes",
        "CADDY": "true",
        "ASSETS": str(bucket),
    }
    return runner.execute(["bash", "-c", text], defaults | env)


@pytest.mark.parametrize(
    ("images", "settings", "caddyfile", "vm", "actions", "error"),
    [
        ("false", "SETTING=1", "as before", {}, [], ""),
        ("true", "SETTING=1", "as before", {}, ["up"], ""),
        ("false", "SETTING=2", "as before", {}, ["up"], ""),
        ("false", "SETTING=1", "changed", {}, ["up", "restart caddy"], ""),
        ("false", "SETTING=1", "changed", {"CADDY": "false"}, ["up", "restart caddy"], "caddy not"),
        ("true", "SETTING=1", "as before", {"HEALTHY": "no"}, ["up"], "report host not healthy"),
        ("true", "SETTING=1", "as before", {"RESTARTS": "3"}, ["up"], "report host not healthy"),
    ],
)
def test_the_notebook_vm_recreates_what_changed_and_checks_the_report_host(
    runner: Runner,
    images: str,
    settings: str,
    caddyfile: str,
    vm: dict[str, str],
    actions: list[str],
    error: str,
) -> None:
    done = _on_vm(
        runner, "refresh_notebook.sh",
        {"compose.notebook.yml": "as before", "Caddyfile": caddyfile}, settings,
        IMAGES_CHANGED=images, NOTEBOOK_IMAGE="n", NOTEBOOK_DOMAIN="n.example.test",
        REPORT_IMAGE="r", REPORT_DOMAIN="r.example.test", REPORT_MCP_URL="https://m/mcp",
        **vm,
    )  # fmt: skip
    ran = [a for a in ("up", "restart caddy") if any(f" {a}" in c for c in runner.calls("docker"))]
    assert ran == actions
    assert (done.returncode != 0) is bool(error)
    assert error in done.stderr
    assert ("nothing to recreate" in done.stdout) is (not actions)


@pytest.mark.parametrize(
    ("running", "settings", "vm", "up", "ok"),
    [
        ("new", "SETTING=1", {}, None, True),
        # A run that failed at the gate left its image running: it is still checked.
        ("new", "SETTING=1", {"HEALTHY": "no"}, None, False),
        ("new", "SETTING=1", {"RESTARTS": "3", "RESTARTS_BEFORE": "3"}, None, True),
        ("new", "SETTING=1", {"RESTARTS": "4", "RESTARTS_BEFORE": "3"}, None, False),
        ("old", "SETTING=1", {}, "up -d --remove-orphans", True),
        # Compose sees no change in an env file.
        ("new", "SETTING=2", {}, "up -d --remove-orphans --force-recreate", True),
        ("old", "SETTING=1", {"RESTARTS": "1"}, "up -d --remove-orphans", False),
    ],
)
def test_the_harness_vm_recreates_what_changed_and_checks_the_harness(
    runner: Runner, running: str, settings: str, vm: dict[str, str], up: str | None, ok: bool
) -> None:
    (runner.home / "image").write_text(f"{running}\n")
    done = _on_vm(
        runner, "refresh_harness.sh", {"compose.harness.yml": "as before"}, settings,
        HARNESS_IMAGE="new", **vm,
    )  # fmt: skip
    assert (done.returncode == 0) is ok, done.stdout + done.stderr
    recreated = runner.home / "recreated"
    if up is None:
        assert not recreated.exists()
    else:
        assert recreated.read_text().rstrip().endswith(up)


# --- after the hand-over ----------------------------------------------------------------


def _logged(*events: str) -> list[str]:
    """`service.start:slack` is slack's start; the rest are events with no fields we read."""
    lines = ["Attaching to workers", "[1, 2]"]
    for event in events:
        name, _, service = event.partition(":")
        lines.append(json.dumps({"event": name} | ({"service": service} if service else {})))
    return lines


_STARTS = ("service.start:discord", "service.start:slack", "service.start:teams")
_DONE = ("discord.boot_reconcile_complete", "slack.boot_sweep_complete", "teams.tenant_ready")


@pytest.mark.parametrize(
    ("events", "left"),
    [
        ((*_STARTS, *_DONE), set()),
        ((*_STARTS, *_DONE[:2], "teams.tenant_archived"), set()),
        (("service.start:slack", "slack.boot_sweep_skipped"), set()),
        # Services that check nothing at start, and adapters that are off, are not waited for.
        (("service.start:web", "service.start:scheduler"), set()),
        (_STARTS, {"discord", "slack", "teams"}),
        ((*_STARTS, *_DONE[1:]), {"discord"}),
        # Only what follows the adapter's own last start counts.
        (("service.start:slack", "slack.boot_sweep_complete", "service.start:slack"), {"slack"}),
        ((), {"every service"}),
    ],
)
def test_the_deploy_waits_for_the_adapters_that_started(
    events: tuple[str, ...], left: set[str]
) -> None:
    assert settle.unsettled(_logged(*events)) == left


@pytest.mark.parametrize("failure", sorted(settle.FAILED))
def test_a_failed_check_is_never_settled(failure: str) -> None:
    for events in ((*_STARTS, *_DONE, failure), (*_STARTS, failure, *_DONE)):
        with pytest.raises(RuntimeError, match=failure):
            settle.unsettled(_logged(*events))


def test_settle_reads_the_running_container(runner: Runner) -> None:
    (runner.home / "logs").write_text("\n".join(_logged(*_STARTS, *_DONE)))
    runner.stub("docker", 'cat "$S/logs"')
    command = [sys.executable, str(_SCRIPTS / "settle.py"), "0"]
    assert runner.execute(command, {}).returncode == 0
    assert runner.calls("docker") == ["docker compose logs --no-log-prefix workers"]
    (runner.home / "logs").write_text("\n".join(_logged(*_STARTS)))
    assert "still waiting for discord, slack, teams" in runner.execute(command, {}).stderr
    runner.stub("docker", "exit 1")  # one container per service, after a rollback
    assert runner.execute(command, {}).returncode != 0


@pytest.mark.parametrize(
    ("ago", "settled", "asked", "waited"),
    [
        (20, True, "60", []),
        (20, False, "60", ["sleep 70"]),
        (85, True, None, ["sleep 5"]),  # too little left to be worth a connection
        (95, True, None, []),
    ],
)
def test_the_settle_wait_ends_90_seconds_after_the_hand_over(
    runner: Runner, ago: int, settled: bool, asked: str | None, waited: list[str]
) -> None:
    runner.stub("date", "echo 1000")
    runner.stub("timeout", 'shift; exec "$@"')
    runner.stub("gcloud", f"[ {int(settled)} = 1 ]")
    done = runner.shell(
        _step("Let the adapters' boot reconcile settle"), HANDED_OVER_AT=str(1000 - ago)
    )
    assert done.returncode == 0, done.stderr
    remote = runner.calls("gcloud")
    assert [call.rsplit(" ", 1)[1] for call in remote] == ([asked] if asked else [])
    assert runner.calls("sleep") == waited


@pytest.mark.parametrize(
    ("environment", "tenant", "drift", "code", "commands"),
    [
        ("staging", "slack:T1", 0, 0, ["defaults verify --warn-tenant slack:T1"]),
        ("production", "slack:T1", 0, 0, ["defaults verify"]),
        ("staging", "", 1, 0, ["defaults verify"] * 2),  # a reconcile slower than the wait
        ("staging", "", 2, 1, ["defaults verify"] * 2),
        ("staging", "slack:T1; true", 0, 2, []),
    ],
)
def test_drift_fails_the_deploy_after_one_retry(
    runner: Runner, environment: str, tenant: str, drift: int, code: int, commands: list[str]
) -> None:
    runner.stub("gcloud", f'[ "$(grep -c "compute ssh" "$S/calls")" -gt {drift} ]')
    done = runner.shell(
        _step("Verify deployed installs match shipped defaults"),
        ENVIRONMENT=environment, STAGING_QA_TENANT=tenant,
    )  # fmt: skip
    assert done.returncode == code
    ran = [call.split("smoke ", 1)[1].rstrip() for call in runner.calls("gcloud")]
    assert ran == commands
