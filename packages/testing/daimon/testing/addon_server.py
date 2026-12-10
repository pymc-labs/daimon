"""An in-process MCP server with Server history's tools and add-on tools, registered and gated as
`create_mcp_app` does it, for tests that call it through a client.

One identity stands in for the identity middleware, on every request. The add-on families
are the ones the server finds: the image's installed add-ons, or ``found``, a stand-in.
"""

from __future__ import annotations

from collections.abc import Sequence

import mcp.types as mt
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware
from daimon.adapters.mcp.middleware.family_gate import FamilyGateMiddleware
from daimon.adapters.mcp.middleware.not_offered import NotOfferedMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.search_transform import AgentChatAwareBM25SearchTransform
from daimon.adapters.mcp.tools.addons import register_addon_tools
from daimon.adapters.mcp.tools.demo_workspace import register_demo_workspace_tools
from daimon.core.extend import Loaded
from fastmcp import Context, FastMCP
from fastmcp.client.client import CallToolResult
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool, ToolResult

__all__ = ["addon_server", "tool_text"]


class _SetAuth(Middleware):
    """Stands in for the identity middleware: one identity on every request."""

    def __init__(self, auth: AuthIdentity) -> None:
        self._auth = auth

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        await self._seed(context.fastmcp_context)
        return await call_next(context)

    async def on_list_tools(
        self,
        context: MiddlewareContext[mt.ListToolsRequest],
        call_next: CallNext[mt.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        await self._seed(context.fastmcp_context)
        return await call_next(context)

    async def _seed(self, ctx: Context | None) -> None:
        assert ctx is not None
        await ctx.set_state("auth", self._auth, serializable=False)


def addon_server(
    runtime: McpRuntime, auth: AuthIdentity, found: Loaded | None = None, *, search: bool = False
) -> FastMCP:
    """Server history's read and the add-on tools, with the not-offered answer and the family
    and capability gates in the order `create_mcp_app` adds them; with ``search``, behind the
    tool search."""
    mcp = FastMCP("daimon", on_duplicate="error")
    register_demo_workspace_tools(mcp, runtime)
    if search:
        mcp.add_transform(AgentChatAwareBM25SearchTransform(max_results=5))
    catalogue = register_addon_tools(mcp, runtime, found)
    mcp.add_middleware(NotOfferedMiddleware())
    mcp.add_middleware(_SetAuth(auth))
    mcp.add_middleware(FamilyGateMiddleware(runtime, catalogue))
    mcp.add_middleware(CapabilityGateMiddleware(runtime, catalogue))
    return mcp


def tool_text(result: CallToolResult | mt.CallToolResult) -> str:
    """A tool result's text, as the model reads it."""
    return "".join(block.text for block in result.content if isinstance(block, mt.TextContent))
