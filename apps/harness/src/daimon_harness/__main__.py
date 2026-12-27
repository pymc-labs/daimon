"""Run one process per persistent session sandbox, or the pool manager with `pool`."""

import importlib
import logging
import os
import sys
from pathlib import Path
from typing import Any

import uvicorn

DEFAULT_LISTEN = "0.0.0.0:8088"


def listen_options(value: str) -> dict[str, Any]:
    """Uvicorn bind options for `unix:<path>` or `<host>:<port>`."""
    if value.startswith("unix:"):
        path = value.removeprefix("unix:")
        if not path:
            raise ValueError("HARNESS_LISTEN needs a socket path after unix:")
        return {"uds": path}
    host, _, port = value.rpartition(":")
    if not host or not port.isdecimal():
        raise ValueError("HARNESS_LISTEN must be unix:<path> or <host>:<port>")
    return {"host": host, "port": int(port)}


def main(argv: list[str]) -> None:
    # Python shows only warnings until a handler is set; these lines go out as the audit ones do.
    logger = logging.getLogger("daimon_harness")
    logger.setLevel(logging.INFO)
    logger.addHandler(logging.StreamHandler())
    if argv == ["pool"]:
        importlib.import_module("daimon_harness.pool").main()
        return
    if argv:
        raise SystemExit("usage: python -m daimon_harness [pool]")
    options = listen_options(os.environ.get("HARNESS_LISTEN") or DEFAULT_LISTEN)
    importlib.import_module("daimon_harness.runtime").disk_limit()  # a bad value stops startup
    if "uds" in options:
        # A stale socket from an earlier run would make the bind fail.
        Path(options["uds"]).unlink(missing_ok=True)
    uvicorn.run(
        "daimon_harness.service:create_app",
        factory=True,
        loop="asyncio",
        timeout_graceful_shutdown=10,
        # Access lines carry the caller's address, which nothing here needs.
        access_log=False,
        **options,
    )


if __name__ == "__main__":
    main(sys.argv[1:])
