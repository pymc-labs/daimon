"""`scripts/ci/refresh_workers.sh` against a stand-in for docker and curl.

The stand-in keeps a list of containers and changes it as Compose 5.3 was seen to: it drops
the highest numbers when it scales down, and recreates only what differs from the release.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from daimon.testing.eventually import eventually

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/ci/refresh_workers.sh"
OLD_FILE, NEW_FILE = "compose.worker.yml", "compose.workers.yml"

TOOL = (
    f"#!{sys.executable}"
    + r"""
import json, os, pathlib, shutil, sys, time

here = pathlib.Path(os.environ["FAKE_VM"])
tool, args = pathlib.Path(sys.argv[0]).name, sys.argv[1:]
with (here / "calls").open("a") as calls:
    print(tool, *args, file=calls)
state = json.loads((here / "state.json").read_text())
containers, token = state["containers"], state["token"]
image, file = os.environ.get("DAIMON_IMAGE"), os.environ.get("COMPOSE_FILE")

def start(service):
    number = max([c["number"] for c in containers if c["service"] == service], default=0) + 1
    healthy = image not in state["broken_images"]
    containers.append({"service": service, "number": number, "image": image, "healthy": healthy})

def workers():
    return sorted((c for c in containers if c["service"] == "workers"), key=lambda c: c["number"])

if tool == "curl" and args[-1].startswith("http://metadata.google.internal/"):
    assert "Metadata-Flavor: Google" in args, args
    if "the machine's own token" in state["read_errors"]:
        sys.exit(22)
    answer = {"access_token": token, "expires_in": 3599, "token_type": "Bearer"}
    pathlib.Path(args[args.index("-o") + 1]).write_text(json.dumps(answer))
elif tool == "curl" and args[-1].startswith("https://storage.googleapis.com/assets/"):
    assert "-fsS" in args, "without -f an error page would be saved as the file"
    header = pathlib.Path(args[args.index("-H") + 1].removeprefix("@"))
    assert header.read_text() == f"Authorization: Bearer {token}\n"
    assert header.parent.stat().st_mode & 0o777 == 0o700, "others can read the token"
    (here / "token-folder").write_text(str(header.parent))
    name = args[-1].rsplit("/", 1)[1]
    file = here / "bucket" / name
    status = state["read_errors"].get(name, 200 if file.exists() else 404)
    print(status, end="")
    if status != 200:
        sys.exit(22)
    shutil.copy(file, args[args.index("-o") + 1])
elif tool == "curl":
    sys.exit(7 if args[-1] in state["silent_urls"] else 0)
elif tool == "sleep":
    pass
elif args[0] == "login":
    assert sys.stdin.read() == token
    (pathlib.Path(os.environ["DOCKER_CONFIG"]) / "config.json").write_text(token)
elif args[0] == "pull":
    time.sleep(0.05)  # it runs beside the script and may read its sign-in late
    assert (pathlib.Path(os.environ["DOCKER_CONFIG"]) / "config.json").read_text() == token
    sys.exit(1 if args[-1] in state["missing_images"] else 0)
elif args[:2] == ["image", "inspect"]:
    print(state["labels"].get(args[-1], ""))
elif args[:2] == ["image", "prune"]:
    print("Total reclaimed space: 1GB")
elif args[0] == "ps":
    assert "label=com.docker.compose.service=workers" in args, args
    asked = {a.removeprefix("health=") for a in args if a.startswith("health=")}
    for c in workers():
        if not asked or ("healthy" if c["healthy"] else "unhealthy") in asked:
            urls = "http://discord/ http://web/healthz"
            print(urls if "--format" in args else f"workers-{c['number']}")
elif args[0] == "logs":
    print(f"log of {args[-1]}")
elif args[:2] == ["compose", "exec"]:
    sys.exit(state["silent_services"].get(args[3]) is not None)
elif args[:2] == ["compose", "ps"]:
    print(state["silent_services"][args[-1]])
elif args[:2] == ["compose", "config"]:
    print(image, pathlib.Path(file).read_text(), pathlib.Path("daimon.env").read_text())
elif args[:2] == ["compose", "up"]:
    if "--scale" in args:
        assert "--no-recreate" in args and file == "compose.workers.yml", args
        wanted = int(args[args.index("--scale") + 1].removeprefix("workers="))
        for c in workers()[wanted:]:
            containers.remove(c)
        while len(workers()) < wanted:
            start("workers")
        failed = "--wait" in args and not all(c["healthy"] for c in workers())
    else:
        services = ["workers"] if file == "compose.workers.yml" else ["discord", "slack"]
        containers[:] = [c for c in containers if c["service"] in services and c["image"] == image]
        for service in services:
            if not any(c["service"] == service for c in containers):
                start(service)
        failed = False
    new = here / "state.new"  # a test may read the state at any moment
    new.write_text(json.dumps(state))
    new.replace(here / "state.json")
    sys.exit(failed)
else:
    sys.exit(f"unexpected: {tool} {args}")
"""
)


class Machine:
    """A worker VM's directories and containers, and the bucket with its files."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.etc, self.bin, self.bucket = root / "etc", root / "bin", root / "bucket"
        for directory in (self.etc, self.bin, self.bucket):
            directory.mkdir()
        for tool in ("docker", "curl", "sleep"):
            (self.bin / tool).write_text(TOOL)
            (self.bin / tool).chmod(0o755)
        (self.bucket / OLD_FILE).write_text("one container per service")
        (self.bucket / NEW_FILE).write_text("one container")
        self.set_secrets("first")
        self.write_state(
            containers=[],
            token="ya29.secret",
            read_errors={},
            labels={"old": NEW_FILE, "new": NEW_FILE},
            broken_images=[],
            missing_images=[],
            silent_urls=[],
            silent_services={},
        )

    def set_secrets(self, value: str) -> None:
        refresh = self.bucket / "daimon-refresh-env"
        refresh.write_text(f"#!/bin/sh\necho KEY={value} > '{self.etc}/daimon.env'\n")

    def state(self) -> dict[str, Any]:
        return json.loads((self.root / "state.json").read_text())

    def write_state(self, **changes: Any) -> None:
        path = self.root / "state.json"
        before = self.state() if path.exists() else {}
        path.write_text(json.dumps({**before, **changes}))

    def containers(self) -> list[tuple[str, int, str]]:
        return [(c["service"], c["number"], c["image"]) for c in self.state()["containers"]]

    def refresh(self, image: str, patience: int = 300) -> subprocess.Popen[str]:
        """Start the script as deploy.yml does, with this machine's directories."""
        script = SCRIPT.read_text()
        for real, ours in (("/etc/daimon", self.etc), ("/usr/local/bin/", f"{self.bin}/")):
            assert real in script, f"the script no longer uses {real}"
            script = script.replace(real, str(ours))
        return subprocess.Popen(
            ["bash", "-c", script.replace("-t 300", f"-t {patience}")],
            env={
                "PATH": f"{self.bin}:{os.environ['PATH']}",
                "FAKE_VM": str(self.root),
                "DAIMON_IMAGE": image,
                "ASSETS": "gs://assets",
            },
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def deploy(self, image: str, word: str = "go\n") -> tuple[int, str, str]:
        process = self.refresh(image)
        out, err = process.communicate(word, timeout=60)
        return process.returncode, out, err


@pytest.fixture
def machine(tmp_path: Path) -> Machine:
    return Machine(tmp_path)


@pytest.fixture
def running(machine: Machine) -> Machine:
    """The old release, in the one-container layout."""
    status, out, err = machine.deploy("old")
    assert (status, out.splitlines()[-1]) == (0, "workers: handed over"), err
    assert machine.containers() == [("workers", 1, "old")]
    return machine


def test_first_start_replaces_one_container_per_service(machine: Machine) -> None:
    machine.write_state(
        containers=[
            {"service": name, "number": 1, "image": "old", "healthy": True}
            for name in ("discord", "slack")
        ]
    )

    status, out, err = machine.deploy("new")

    assert (status, out.splitlines()[-1]) == (0, "workers: handed over"), err
    assert machine.containers() == [("workers", 1, "new")]
    assert (machine.etc / ".env").read_text().splitlines()[:2] == [
        f"COMPOSE_FILE={NEW_FILE}",
        "DAIMON_IMAGE=new",
    ], "a plain `docker compose` afterwards acts on this release"


def test_an_image_without_the_label_goes_back_to_one_container_per_service(
    running: Machine,
) -> None:
    running.write_state(labels={})

    status, out, err = running.deploy("new")

    assert (status, out.splitlines()[-1]) == (0, "workers: handed over"), err
    assert running.containers() == [("discord", 1, "new"), ("slack", 1, "new")]
    assert (running.etc / ".env").read_text().startswith(f"COMPOSE_FILE={OLD_FILE}\n")


def test_without_the_new_compose_file_in_the_bucket_the_old_layout_is_used(
    machine: Machine,
) -> None:
    (machine.bucket / NEW_FILE).unlink()

    status, out, err = machine.deploy("new")

    assert status == 0, err
    assert f"::warning::{NEW_FILE} is not in the assets bucket" in out
    assert machine.containers() == [("discord", 1, "new"), ("slack", 1, "new")]


@pytest.mark.parametrize(
    ("file", "status"),
    [
        (NEW_FILE, 403),
        (NEW_FILE, 503),
        (OLD_FILE, 404),
        ("daimon-refresh-env", 404),
        ("the machine's own token", 503),
    ],
)
def test_a_file_that_cannot_be_read_changes_nothing(
    running: Machine, file: str, status: int
) -> None:
    before = {path: path.read_text() for path in running.etc.iterdir()}
    running.set_secrets("second")
    running.write_state(read_errors={file: status})

    code, out, err = running.deploy("new")

    assert code != 0, "only a missing compose file has a fallback"
    assert f"could not read {file}" in err
    assert "Traceback" not in err
    assert "::warning::" not in out
    assert {path: path.read_text() for path in running.etc.iterdir()} == before
    assert running.containers() == [("workers", 1, "old")]


@pytest.mark.parametrize("image", ["new", "missing"])
def test_the_token_is_shown_nowhere_and_removed(running: Machine, image: str) -> None:
    running.write_state(missing_images=["missing"])

    _, out, err = running.deploy(image)

    calls = (running.root / "calls").read_text()
    assert "docker login" in calls
    assert running.state()["token"] not in out + err + calls, "the deploy log is public"
    assert not Path((running.root / "token-folder").read_text()).exists()


@pytest.mark.parametrize(
    ("service", "container", "answers"),
    [
        ("slack", "restarting 1", False),
        ("web", "running 0", False),
        ("web", "exited 0", True),  # not configured
    ],
)
def test_in_the_old_layout_slack_and_web_are_asked_as_well(
    running: Machine, service: str, container: str, answers: bool
) -> None:
    running.write_state(labels={}, silent_services={service: container})

    status, out, err = running.deploy("new")

    assert status == (0 if answers else 1), err
    assert (f"{service} does not answer" in err) is not answers
    assert ("workers: handed over" in out) is answers


async def test_the_new_release_waits_beside_the_old_one_until_go(running: Machine) -> None:
    before = (running.etc / ".env").read_text()
    process = running.refresh("new")

    async def side_by_side() -> bool:
        return running.containers() == [("workers", 1, "old"), ("workers", 2, "new")]

    assert await eventually(side_by_side), running.containers()
    assert (running.etc / ".env").read_text() == before, "a reboot now starts the old release"

    out, err = process.communicate("go\n", timeout=60)
    assert (process.returncode, out.splitlines()[-1]) == (0, "workers: handed over"), err
    assert running.containers() == [("workers", 2, "new")]
    assert "DAIMON_IMAGE=new" in (running.etc / ".env").read_text()


@pytest.mark.parametrize("closed", [True, False], ids=["closed input", "silence"])
def test_without_go_the_old_release_stays(running: Machine, closed: bool) -> None:
    before = (running.etc / ".env").read_text()
    process = running.refresh("new", patience=1)
    assert process.stdin and process.stderr
    if closed:
        process.stdin.close()

    assert process.wait(timeout=60) == 1
    assert "no go" in process.stderr.read()
    assert running.containers() == [("workers", 1, "old")], "the waiting container is removed"
    assert (running.etc / ".env").read_text() == before


def test_a_release_that_does_not_load_leaves_the_old_one(running: Machine) -> None:
    running.write_state(broken_images=["new"])

    status, _, err = running.deploy("new")

    assert status == 1
    assert "log of workers-2" in err
    assert "log of workers-1" not in err, "a public CI log shows no conversations"
    assert running.containers() == [("workers", 1, "old")]


def test_an_image_that_cannot_be_pulled_changes_nothing(running: Machine) -> None:
    running.write_state(missing_images=["new"])

    status, _, _ = running.deploy("new")

    assert status != 0
    assert running.containers() == [("workers", 1, "old")]


def test_a_container_left_waiting_by_a_deploy_that_was_cut_off_is_replaced(
    running: Machine,
) -> None:
    left = {"service": "workers", "number": 2, "image": "abandoned", "healthy": True}
    running.write_state(containers=[*running.state()["containers"], left])

    status, _, err = running.deploy("new")

    assert status == 0, err
    assert running.containers() == [("workers", 2, "new")]


def test_the_same_release_and_settings_are_left_running(running: Machine) -> None:
    status, out, err = running.deploy("old")

    assert (status, out.splitlines()[-1]) == (0, "workers: unchanged"), err
    assert running.containers() == [("workers", 1, "old")]


def test_a_changed_setting_alone_is_handed_over(running: Machine) -> None:
    running.set_secrets("second")

    status, out, err = running.deploy("old")

    assert (status, out.splitlines()[-1]) == (0, "workers: handed over"), err


def test_a_broken_release_is_replaced_without_waiting_beside_it(running: Machine) -> None:
    (broken,) = running.state()["containers"]
    running.write_state(containers=[{**broken, "healthy": False}])

    status, out, err = running.deploy("new")

    assert (status, out.splitlines()[-1]) == (0, "workers: handed over"), err
    assert running.containers() == [("workers", 1, "new")], "no second container was started"


def test_a_service_that_does_not_answer_fails_the_deploy(running: Machine) -> None:
    running.write_state(silent_urls=["http://web/healthz"])

    status, out, err = running.deploy("new")

    assert status == 1
    assert "http://web/healthz does not answer" in err
    assert "handed over" not in out
