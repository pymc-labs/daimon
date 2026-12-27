"""Wait until the adapters in the `workers` container have reconciled their installs.

    settle.py SECONDS    in the compose folder of the worker VM

After its start each adapter checks its installs against the shipped defaults in the
background, and `defaults verify` would read a check still in flight as drift. Exits
non-zero when it cannot tell, or when one failed: the deploy then keeps its fixed wait.
Stdlib only: it runs on the VM.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from collections.abc import Iterable

#: The log events that end each adapter's check, well or badly.
DONE = {
    "discord.boot_reconcile_complete": "discord",
    "slack.boot_sweep_complete": "slack",
    "slack.boot_sweep_skipped": "slack",
    "teams.tenant_ready": "teams",
    "teams.tenant_archived": "teams",
}
FAILED = {
    "discord.boot_reconcile_failed",
    "slack.boot_sweep_crashed",
    "slack.boot_sweep_tenant_failed",
    "slack.boot_sweep_reconcile_failed_ready_tenant",
    "slack.boot_sweep_status_flip_failed",
    "teams.tenant_reconcile_failed",
    "teams.task_failed",
}


def unsettled(lines: Iterable[str]) -> set[str]:
    """The adapters whose check since their last start has not ended; raises when one failed."""
    left = {"every service"}  # until one logs its start
    for line in lines:
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        event = entry.get("event") if isinstance(entry, dict) else None
        if event == "service.start":
            left.discard("every service")
            if entry.get("service") in DONE.values():
                left.add(entry["service"])
        elif event in DONE:
            left.discard(DONE[event])
        elif event in FAILED:
            raise RuntimeError(f"logged {event}")
    return left


def main() -> None:
    end = time.monotonic() + int(sys.argv[1])
    while True:
        logs = subprocess.run(
            ["docker", "compose", "logs", "--no-log-prefix", "workers"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        if logs.returncode != 0:
            sys.exit("boot reconcile: no workers container to read")
        try:
            left = unsettled(logs.stdout.splitlines())
        except RuntimeError as failure:
            sys.exit(f"boot reconcile: {failure}")
        if not left:
            print("boot reconcile complete in every adapter")
            return
        if time.monotonic() >= end:
            sys.exit(f"boot reconcile: still waiting for {', '.join(sorted(left))}")
        time.sleep(2)


if __name__ == "__main__":
    main()
