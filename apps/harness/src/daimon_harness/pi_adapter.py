"""pi agent loop: the pinned release binary and its startup version check."""

from __future__ import annotations

import asyncio
import os

from .errors import HarnessError

PI_VERSION = "1.10.0"


async def check_pi_version(binary: str = "pi") -> None:
    """Refuse to start unless `binary --version` prints exactly the pinned release."""
    try:
        process = await asyncio.create_subprocess_exec(
            binary,
            "--version",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            env={**os.environ, "PI_OFFLINE": "1"},
        )
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=10)
    except (OSError, TimeoutError) as error:
        raise HarnessError("pi_version", f"cannot run pi {PI_VERSION}: {error}") from error
    found = stdout.decode("utf-8", "replace").strip()
    if found != PI_VERSION:
        raise HarnessError("pi_version", f"pi {PI_VERSION} is required, found {found!r}")
