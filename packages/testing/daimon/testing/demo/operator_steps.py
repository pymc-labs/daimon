"""The operator's steps of a script: each runs the real `daimon` command as a process of its own,
as an operator types it, and checks its words and exit status.

The command is the `daimon` beside the running Python, so it is the stack's own: the image's in
the demo stack, and the developer's environment in the booted-server test. It runs in the
script's folder, so a workspace file the script names by a relative path is found, with the
environment it is given, which names the stack's database.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Mapping
from pathlib import Path

from daimon.testing.demo.checks import CallFailed, checked
from daimon.testing.demo.model import Operator

__all__ = ["run_operator"]

DAIMON = Path(sys.executable).with_name("daimon")


async def run_operator(
    step: Operator, folder: Path, env: Mapping[str, str], saved: dict[str, str]
) -> str:
    """Run one filled-in operator step in ``folder``; a line when it held, else ``CallFailed``."""
    where = f"daimon {' '.join(step.run)}"
    process = await asyncio.create_subprocess_exec(
        DAIMON,
        *step.run,
        cwd=folder,
        env=dict(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    out, _ = await process.communicate()
    said = out.decode()
    if process.returncode != step.exit:
        raise CallFailed(f"{where}: exit status {process.returncode}, not {step.exit}:\n{said}")
    checked(step.has, step.lacks, step.save, where, said, saved)
    return f"ok  {where}"
