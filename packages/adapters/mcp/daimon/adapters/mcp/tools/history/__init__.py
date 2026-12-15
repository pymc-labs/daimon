"""The `daimon-mcp` tools and web routes that search and open the copied history.

The `history_search` switch's pack (`daimon.adapters.mcp.staged`): the server calls
`register_tools` and `routes` once. Name each tool in the switch's module under
`daimon.core.staged_tools` in the change that registers it here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from daimon.core.features.staged import StagedSwitch

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.staged import StagedRoute
    from fastmcp import FastMCP

SWITCH: Final[StagedSwitch] = "history_search"


def register_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Add the pack's tools to the server."""
    del mcp, runtime


def routes(runtime: McpRuntime) -> Sequence[StagedRoute]:
    """The pack's web routes."""
    del runtime
    return ()
