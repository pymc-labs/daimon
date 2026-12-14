"""The `daimon-mcp` tools and web routes that search and open the copied history.

The `history_search` switch's pack (`daimon.adapters.mcp.staged`): the server calls
`register_tools` and `routes` once. Name each tool in the switch's module under
`daimon.core.staged_tools` in the change that registers it here. Every tool's first step is
`_host.begin` with its own name.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from daimon.adapters.mcp.tools.history import chat, meetings_webhook
from daimon.core import google_access
from daimon.core.features.staged import StagedSwitch

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.staged import StagedRoute
    from fastmcp import FastMCP

SWITCH: Final[StagedSwitch] = "history_search"


def register_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Add the pack's tools to the server, and name the operator's Google binding for the
    live Drive check (`history_copy.drive_person`)."""
    google_access.use_operator(lambda: runtime.settings.google_delegation)
    chat.register(mcp, runtime)


def routes(runtime: McpRuntime) -> Sequence[StagedRoute]:
    """The pack's web routes."""
    return meetings_webhook.routes(runtime)
