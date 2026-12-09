"""Each provider's runner of the copy, and the copy worker's process.

The worker's loop (`daimon.data.copy`) knows no provider; the runners are joined to it here,
above both, so the copy imports no connector. `main` is the console script
`daimon-data-worker`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from daimon.data.connectors.discord import DiscordRunner
from daimon.data.copy import ProviderKind, Runner, run_until_stopped

#: Each provider's runner, one per process: Discord's asks its bot's id once.
RUNNERS: Final[Mapping[ProviderKind, Runner]] = MappingProxyType({"discord": DiscordRunner()})


def main() -> None:
    """Console script `daimon-data-worker`."""
    asyncio.run(run_until_stopped(RUNNERS))
