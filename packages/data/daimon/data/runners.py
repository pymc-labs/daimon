"""Each provider's runner of the copy, the tasks beside it, and the copy worker's process.

The worker's loop (`daimon.data.copy`) knows no provider; the runners are joined to it here,
above both, so the copy imports no connector. The side tasks (`daimon.data.service.SideTask`)
are listed here for the same reason: each lives in its own module. `main` is the console
script `daimon-data-worker`.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Final

from daimon.core.config import load_settings
from daimon.data.connectors.discord import DiscordRunner
from daimon.data.copy import ProviderKind, Runner
from daimon.data.service import SideTask, check, run_until_stopped
from daimon.data.sources.erased import ERASED

#: Each provider's runner, one per process: Discord's asks its bot's id once.
RUNNERS: Final[Mapping[ProviderKind, Runner]] = MappingProxyType({"discord": DiscordRunner()})
#: The tasks that run beside the copy loop, each one entry.
SIDE_TASKS: Final[tuple[SideTask, ...]] = (ERASED,)


class _Args(argparse.Namespace):
    check: bool = False


def main(argv: Sequence[str] | None = None) -> None:
    """Console script `daimon-data-worker`: the copy worker, or with `--check` whether it could
    run (`ready` and exit 0, else one line per problem and exit 1)."""
    parser = argparse.ArgumentParser(
        prog="daimon-data-worker", description="Run the copy worker of Server history."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="say whether the worker could run, and exit: 0 when ready, else 1",
    )
    args = parser.parse_args(argv, namespace=_Args())
    if not args.check:
        asyncio.run(run_until_stopped(RUNNERS, SIDE_TASKS))
        return
    problems = asyncio.run(check(load_settings()))
    print("\n".join(problems) or "ready")
    sys.exit(1 if problems else 0)
