"""Run several Daimon services in one container: load the code once, then fork.

    python docker/services.py '{"discord": {}, "web": {"DAIMON_WEB__PORT": "8780"}}'

The argument names the services to run, each with the settings that only it gets.

Loading the code is most of a start and the same for every service, so five services
forked from one loaded process start in the time of one. Hand-written because a process
manager starts each program afresh and cannot share what is already loaded.

During a deploy two containers run side by side. A service takes a file lock before it
starts, so the new container loads and waits while the old one serves. The kernel frees a
lock when its holder exits, however it exits.
"""

from __future__ import annotations

import fcntl
import gc
import json
import os
import pkgutil
import signal
import sys
import time
from collections.abc import Iterable, Mapping
from pathlib import Path

import structlog
from daimon.core.logging_setup import configure_logging, is_shutting_down, mark_shutting_down

ENTRY_POINTS = {
    "discord": "daimon.adapters.discord.__main__:run",
    "slack": "daimon.adapters.slack.__main__:run",
    "teams": "daimon.adapters.teams.__main__:run",
    "web": "daimon.adapters.web.__main__:run",
    "scheduler": "daimon.adapters.scheduler.main:run_sync",
}
LOCKS = Path("/var/lib/daimon/locks")
#: Exists once the code is loaded; the container's health check looks for it.
LOADED = Path("/tmp/loaded")
SIGNALS = {signal.SIGTERM, signal.SIGCHLD}
MAX_RESTART_DELAY_S = 60

log = structlog.get_logger()


def fork_services(names: Iterable[str]) -> str:
    """Keep one child process per service. Returns only in a child, with its service's name."""
    # Taken one at a time with sigwait, so no signal lands between a fork and its record.
    signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    children: dict[int, tuple[str, float]] = {}
    delays = dict.fromkeys(names, 0)
    due = list(names)
    while due or children:
        for name in due:
            pid = os.fork()
            if pid == 0:
                signal.pthread_sigmask(signal.SIG_UNBLOCK, SIGNALS)
                time.sleep(delays[name])
                return name
            children[pid] = name, time.monotonic() + delays[name]
        due.clear()
        if signal.sigwait(SIGNALS) == signal.SIGTERM:
            mark_shutting_down()
            for pid in children:
                os.kill(pid, signal.SIGTERM)
        while children:
            pid, status = os.waitpid(-1, os.WNOHANG)
            if pid == 0:
                break
            name, started = children.pop(pid)
            log.warning("service.exited", service=name, code=os.waitstatus_to_exitcode(status))
            if not is_shutting_down():
                ran_well = time.monotonic() - started > MAX_RESTART_DELAY_S
                delays[name] = 1 if ran_well else min(max(1, delays[name] * 2), MAX_RESTART_DELAY_S)
                due.append(name)
    sys.exit(0)


def main(
    services: Mapping[str, Mapping[str, str]],
    *,
    entry_points: Mapping[str, str] = ENTRY_POINTS,
    locks: Path = LOCKS,
    loaded: Path = LOADED,
) -> None:
    loaded.unlink(missing_ok=True)  # a restarted container keeps its files
    configure_logging("INFO", process="services")
    # As Python's gc documentation advises before a fork: what is loaded stays shared memory
    # instead of being copied into every child.
    gc.disable()
    # NumPy's maths library otherwise starts a thread per extra CPU when it loads.
    os.environ["OPENBLAS_NUM_THREADS"] = "1"
    runs = {name: pkgutil.resolve_name(entry_points[name]) for name in services}
    from daimon.core.turn.runtimes import import_channel_runtimes

    import_channel_runtimes()
    threads = len(os.listdir("/proc/self/task"))  # also those Python did not start
    if threads > 1:
        # Only the forking thread lives on in a child; a lock another one held never opens.
        raise RuntimeError(f"{threads} threads run after loading: a service's import starts one")
    gc.freeze()
    loaded.touch()

    name = fork_services(services)
    gc.enable()
    os.environ.update(services[name])
    sys.argv = [name]
    configure_logging("INFO", process=name)
    with (locks / name).open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        log.info("service.start", service=name)
        sys.exit(runs[name]())


if __name__ == "__main__":
    main(json.loads(sys.argv[1]))
