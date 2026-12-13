"""The `daimon-mcp` tools and web routes of the built-in integrations.

The `builtin_integrations` switch's pack (`daimon.adapters.mcp.staged`): the server calls
`register_tools` and `routes` once. Name each tool, and which of them write or ask first, in
its integration's row of `daimon.core.integration_registry` in the change that registers it
here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from daimon.core.features.staged import StagedSwitch

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.staged import StagedRoute
    from fastmcp import FastMCP

SWITCH: Final[StagedSwitch] = "builtin_integrations"


def register_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Add the pack's tools to the server."""
    del mcp, runtime


def routes(runtime: McpRuntime) -> Sequence[StagedRoute]:
    """The pack's web routes."""
    del runtime
    return ()
