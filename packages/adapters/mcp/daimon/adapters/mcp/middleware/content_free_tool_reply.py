"""Keep a marked caller's tool errors free of tool and provider prose."""

from __future__ import annotations

from typing import Any, Final

import mcp_types
from daimon.adapters.mcp.middleware.content_free_request import REPLY_MARK_SCOPE
from fastmcp import FastMCP
from fastmcp.server.dependencies import get_http_request
from pydantic import BaseModel

from mcp.server.context import ServerRequestContext

FIXED_REPLY_SCOPE: Final = "daimon.content_free_fixed_reply"


def offer_fixed_reply(text: str) -> None:
    try:
        scope = get_http_request().scope
    except RuntimeError:
        return
    scope[FIXED_REPLY_SCOPE] = text


def _failure(error: BaseException | None = None) -> str:
    # FastMCP converts handled tool failures to ToolError before this boundary.
    return f"Tool call failed ({type(error).__name__ if error is not None else 'ToolError'})."


class ContentFreeFastMCP(FastMCP):
    """Cut handled tool errors at wire dispatch, before the caller gets a reply."""

    def __init__(
        self,
        *args: Any,  # noqa: ANN401 - forwarded to FastMCP
        fixed_replies: frozenset[str] = frozenset(),
        **kwargs: Any,  # noqa: ANN401 - forwarded to FastMCP
    ) -> None:
        super().__init__(*args, **kwargs)
        self._fixed_replies = fixed_replies

    async def _on_call_tool(
        self,
        ctx: ServerRequestContext,
        params: mcp_types.CallToolRequestParams,
    ) -> mcp_types.CallToolResult | mcp_types.InputRequiredResult | BaseModel:
        try:
            scope = get_http_request().scope
        except RuntimeError:
            scope = None
        if scope is None or scope.get(REPLY_MARK_SCOPE) is not True:
            return await super()._on_call_tool(ctx, params)
        scope.pop(FIXED_REPLY_SCOPE, None)
        try:
            result = await super()._on_call_tool(ctx, params)
        except Exception as error:
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=_failure(error))], is_error=True
            )
        if isinstance(result, mcp_types.CallToolResult) and result.is_error:
            fixed = scope.get(FIXED_REPLY_SCOPE)
            text = fixed if isinstance(fixed, str) and fixed in self._fixed_replies else _failure()
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=text)], is_error=True
            )
        return result
