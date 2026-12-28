"""`docker/services.py` with real processes and tiny services: hand-over, restart, stop, settings."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from daimon.testing.eventually import eventually

DOCKER = Path(__file__).resolve().parents[1] / "docker"

# Each test takes 5 to 15 s: every supervisor loads the real provider runtimes.
pytestmark = pytest.mark.skipif(
    not Path("/proc/self/task").exists(), reason="the supervisor counts its threads in /proc"
)

FAKES = """
import os, signal, sys, threading, time
from pathlib import Path
import structlog
from sqlalchemy import event
from sqlalchemy.orm import Mapper

log = structlog.get_logger()
HERE = Path(__file__).parent
event.listen(Mapper, "after_configured", lambda: log.info("mappers.configured"))

class Loaded:
    def __del__(self, write=os.write):
        write(1, b'{"event": "torn down", "process": "any"}\\n')

loaded = Loaded()

def serve(drained=HERE):
    def stop(*_):
        while not drained.exists():
            time.sleep(0.01)
        log.info("stopped", copy=os.environ["COPY"])
        sys.exit()
    signal.signal(signal.SIGTERM, stop)
    log.info("serving", copy=os.environ["COPY"], own=os.environ.get("OWN"))
    while True:
        signal.pause()

def serve_and_drain():
    serve(HERE / "drained")

def crash_once():
    crashed = HERE / "crashed"
    if not crashed.exists():
        crashed.touch()
        sys.exit(3)
    serve()
"""

RUN = """
import json, sys
from pathlib import Path
docker, here, copy, entry_points, settings = sys.argv[1:]
sys.path[:0] = [docker, here]
from services import main
main(
    {name: {"COPY": copy, **own} for name, own in json.loads(settings).items()},
    entry_points=json.loads(entry_points),
    locks=Path(here),
    loaded=Path(here, f"loaded-{copy}"),
)
"""


class Containers:
    """Supervisors that share their locks and one output, as two releases on a machine do."""

    def __init__(self, here: Path) -> None:
        self.here = here
        self.output = here / "output"
        self.processes: list[subprocess.Popen[bytes]] = []
        (here / "fakes.py").write_text(FAKES)

    def start(
        self, copy: str, entry_points: dict[str, str], **settings: dict[str, str]
    ) -> subprocess.Popen[bytes]:
        own = {name: settings.get(name, {}) for name in entry_points}
        arguments = [str(DOCKER), str(self.here), copy, json.dumps(entry_points), json.dumps(own)]
        with self.output.open("ab") as output:
            process = subprocess.Popen(
                [sys.executable, "-c", RUN, *arguments], stdout=output, stderr=output
            )
        self.processes.append(process)
        return process

    def lines(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.output.read_text().splitlines()]

    def events(self, service: str) -> list[tuple[str, str]]:
        return [
            (line["event"], line["copy"])
            for line in self.lines()
            if line["process"] == service and "copy" in line
        ]

    async def until(self, service: str, event: str, copy: str) -> None:
        async def happened() -> bool:
            return (event, copy) in self.events(service)

        assert await eventually(happened), f"{service} of {copy}: no {event} in {self.lines()}"

    async def until_loaded(self, copy: str) -> None:
        async def loaded() -> bool:
            return (self.here / f"loaded-{copy}").exists()

        assert await eventually(loaded), f"{copy} did not load: {self.lines()}"


@pytest.fixture
def containers(tmp_path: Path) -> Iterator[Containers]:
    containers = Containers(tmp_path)
    yield containers
    for process in containers.processes:
        process.terminate()
    (tmp_path / "drained").touch()
    for process in containers.processes:
        process.wait(timeout=60)


async def test_each_service_moves_to_the_new_container_when_the_old_one_lets_go(
    containers: Containers,
) -> None:
    services = {"quick": "fakes:serve", "busy": "fakes:serve_and_drain"}
    old = containers.start("old", services)
    await containers.until("quick", "serving", "old")
    await containers.until("busy", "serving", "old")

    unused = containers.start("unused", services)
    await containers.until_loaded("unused")
    unused.terminate()
    assert unused.wait(timeout=60) == 0, "a container that only waited stops at once"

    containers.start("new", services)
    await containers.until_loaded("new")
    old.terminate()
    await containers.until("quick", "serving", "new")
    assert old.poll() is None, "the old container still drains its busy service"
    assert containers.events("busy") == [("serving", "old")], "a busy service is not doubled"

    (containers.here / "drained").touch()
    await containers.until("busy", "serving", "new")
    assert old.wait(timeout=60) == 0, "a stopped container ends cleanly"
    for service in services:
        assert containers.events(service) == [
            ("serving", "old"),
            ("stopped", "old"),
            ("serving", "new"),
        ], f"{service}: one copy at a time, and none from the container that was dropped"
    assert "torn down" not in [line["event"] for line in containers.lines()]


async def test_a_crashed_service_starts_again_and_the_others_keep_running(
    containers: Containers,
) -> None:
    # Over a second long: the real delay before a restart.
    container = containers.start(
        "only", {"steady": "fakes:serve", "shaky": "fakes:crash_once"}, steady={"OWN": "setting"}
    )
    await containers.until("steady", "serving", "only")
    await containers.until("shaky", "serving", "only")
    container.terminate()

    assert container.wait(timeout=60) == 0, "the container ends once every service has"
    lines = containers.lines()
    exits = [
        (line["service"], line["code"], "shutting_down" in line)
        for line in lines
        if line["event"] == "service.exited" and line["process"] == "services"
    ]
    assert exits[0] == ("shaky", 3, False), "the crash is on record"
    assert sorted(exits[1:]) == [("shaky", 0, True), ("steady", 0, True)], "SIGTERM reached both"
    assert containers.events("steady") == [("serving", "only"), ("stopped", "only")]
    assert [(line["process"], line["own"]) for line in lines if line["event"] == "serving"] == [
        ("steady", "setting"),
        ("shaky", None),
    ], "only the service it names gets a setting"
    starts = [line["service"] for line in lines if line["event"] == "service.start"]
    assert sorted(starts) == ["shaky", "shaky", "steady"]
    mapped = [line["process"] for line in lines if line["event"] == "mappers.configured"]
    assert mapped == ["services"], "the services share the work instead of repeating it"


def test_code_that_starts_a_thread_when_it_loads_is_refused(containers: Containers) -> None:
    (containers.here / "threaded.py").write_text(
        "import threading\n"
        "threading.Thread(target=threading.Event().wait, daemon=True).start()\n"
        "def run(): ...\n"
    )
    loaded = containers.here / "loaded-only"
    loaded.touch()

    container = containers.start("only", {"threaded": "threaded:run"})

    assert container.wait(timeout=60) == 1
    (line,) = containers.lines()
    assert "2 threads run after loading" in line["exception"][0]["exc_value"]
    assert not loaded.exists(), "a restarted container does not look loaded from last time"


ENDING = """
import atexit, sys, threading
sys.path.insert(0, sys.argv[1])
from services import no_teardown

class Loaded:
    def __del__(self):
        print("torn down")

def outlive():
    threading.main_thread().join()
    print("thread ended")

def run():
    atexit.register(print, "handler ran")
    threading.Thread(target=outlive).start()
    print("not flushed yet")
    exec(sys.argv[2])

loaded = Loaded()
no_teardown()(run)() if sys.argv[3] == "fast" else run()
"""


@pytest.mark.parametrize(
    "ending", ["sys.exit()", "sys.exit(3)", "sys.exit(-1)", "sys.exit('why')", "1 / 0"]
)
def test_skipping_the_teardown_changes_nothing_else(ending: str) -> None:
    def end(how: str) -> tuple[int, list[str], str]:
        done = subprocess.run(
            [sys.executable, "-c", ENDING, str(DOCKER), ending, how],
            capture_output=True, text=True, check=False,
        )  # fmt: skip
        return done.returncode, done.stdout.splitlines(), "".join(done.stderr.splitlines()[-1:])

    code, output, error = end("as Python does")
    assert output.pop() == "torn down"
    assert end("fast") == (code, output, error)
