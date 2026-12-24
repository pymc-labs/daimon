"""Workspace totals for data tool calls."""

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._web_admin import web_admin_of
from daimon.core.db import read_only_snapshot
from daimon.core.stores.company_data_calls import (
    TOOL_USAGE_MAX_DAYS,
    TOOL_USAGE_MAX_TOOLS,
    ToolUsage,
    tool_usage,
)
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError


def register_tool_usage(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"admin"})
    async def get_tool_usage(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, days: int = 30, limit: int = 50
    ) -> ToolUsage:
        """Calls to the workspace's data tools over the last ``days`` days, most used first:
        people, places, chat or routine, outcomes with reasons, and typical and slow times in
        milliseconds, with the part spent waiting for the data server. ``limit`` caps the tools
        listed; ``total_tools`` says how many there were. Admin-only."""
        actor = await web_admin_of(runtime, await _auth(ctx))
        if not 1 <= days <= TOOL_USAGE_MAX_DAYS:
            raise ToolError(f"days must be from 1 to {TOOL_USAGE_MAX_DAYS}.")
        if not 1 <= limit <= TOOL_USAGE_MAX_TOOLS:
            raise ToolError(f"limit must be from 1 to {TOOL_USAGE_MAX_TOOLS}.")
        async with read_only_snapshot(runtime.session_factory) as session:
            return await tool_usage(session, tenant_id=actor.tenant_id, days=days, limit=limit)
