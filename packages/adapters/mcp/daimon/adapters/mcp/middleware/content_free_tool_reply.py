"""Keep a marked caller's tool errors free of tool and provider prose."""

from __future__ import annotations

import mcp_types
from daimon.adapters.mcp.middleware.content_free_request import REPLY_MARK_SCOPE
from fastmcp import FastMCP
from fastmcp.server.dependencies import get_http_request
from pydantic import BaseModel

from mcp.server.context import ServerRequestContext


def _failure(error: BaseException | None = None) -> str:
    # FastMCP converts handled tool failures to ToolError before this boundary.
    return f"Tool call failed ({type(error).__name__ if error is not None else 'ToolError'})."


class ContentFreeFastMCP(FastMCP):
    """Cut handled tool errors at wire dispatch, before the caller gets a reply."""

    async def _on_call_tool(
        self,
        ctx: ServerRequestContext,
        params: mcp_types.CallToolRequestParams,
    ) -> mcp_types.CallToolResult | mcp_types.InputRequiredResult | BaseModel:
        try:
            reply_mark = get_http_request().scope.get(REPLY_MARK_SCOPE) is True
        except RuntimeError:
            reply_mark = False
        if not reply_mark:
            return await super()._on_call_tool(ctx, params)
        try:
            result = await super()._on_call_tool(ctx, params)
        except Exception as error:
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=_failure(error))], is_error=True
            )
        if isinstance(result, mcp_types.CallToolResult) and result.is_error:
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=_failure())], is_error=True
            )
        return result
