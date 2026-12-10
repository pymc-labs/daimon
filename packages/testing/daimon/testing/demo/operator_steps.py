"""The operator's steps of a script: each runs the real command (`daimon`, or `python`) as a
process of its own, as an operator types it, and checks its words and exit status.

The command is the one beside the running Python, so it is the stack's own: the image's in the
demo stack, and the developer's environment in the booted-server test. It runs in the script's
folder, so a workspace file the script names by a relative path is found, and that folder holds
no `.env`. It gets the stack's settings (`OPERATOR_SETTINGS`) and nothing else of the
environment: never a bot token.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Final

from daimon.testing.demo.checks import CallFailed, checked
from daimon.testing.demo.model import Operator
from daimon.testing.demo.seeding import PREFIX_ENV

__all__ = ["OPERATOR_SETTINGS", "run_operator"]

#: The settings an operator's command gets from the stack's environment, and nothing else.
OPERATOR_SETTINGS: Final = (
    "DAIMON_DATABASE__URL",
    "DAIMON_DATA_STORE__URL",
    "DAIMON_CRYPTO__KEYS",
    "DAIMON_FEATURES__SERVER_HISTORY",
    "DAIMON_FEATURES__ADDON_TOOLS",
    PREFIX_ENV,
)
#: The longest an operator's command may run.
_OPERATOR_S = 120.0
_PROGRAMS: Final = {
    "daimon": str(Path(sys.executable).with_name("daimon")),
    "python": sys.executable,
}


def _operator_env(settings: Mapping[str, str]) -> dict[str, str]:
    """The stack's settings an operator's command may have, and where to find programs."""
    kept = {name: settings[name] for name in OPERATOR_SETTINGS if name in settings}
    return {**kept, "PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "")}


async def run_operator(
    step: Operator, folder: Path, env: Mapping[str, str], saved: dict[str, str]
) -> str:
    """Run one filled-in operator step in ``folder``; a line when it held, else ``CallFailed``."""
    where = f"operator: {' '.join(step.run)}"
    argv = list(step.run)
    argv[0] = _PROGRAMS.get(argv[0], argv[0])
    process = await asyncio.create_subprocess_exec(
        *argv,
        cwd=folder,
        env=_operator_env(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        out, _ = await asyncio.wait_for(process.communicate(), _OPERATOR_S)
    except TimeoutError:
        process.kill()
        _ = await process.wait()
        raise CallFailed(f"{where}: still running after {_OPERATOR_S:.0f} seconds") from None
    said = out.decode()
    if process.returncode != step.exit:
        raise CallFailed(f"{where}: exit status {process.returncode}, not {step.exit}:\n{said}")
    checked(step.has, step.lacks, step.save, where, said, saved)
    return f"ok  {where}"
