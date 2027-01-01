"""What the server class changes at the wire: a marked caller's tool errors carry no tool or
provider prose, and a list that could not be decided says so."""

from __future__ import annotations

from typing import Any

import mcp_types
from daimon.adapters.mcp.middleware.content_free_request import REPLY_MARK_SCOPE
from daimon.adapters.mcp.middleware.listing_mark import listing_marks
from daimon.core.contained_run import LISTING_UNDECIDED
from fastmcp import FastMCP
from fastmcp.server.dependencies import get_http_request
from pydantic import BaseModel

from mcp.server.context import ServerRequestContext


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

    async def _on_list_tools(
        self,
        ctx: ServerRequestContext,
        params: mcp_types.PaginatedRequestParams | None,
    ) -> mcp_types.ListToolsResult:
        with listing_marks() as marks:
            result = await super()._on_list_tools(ctx, params)
        if not marks:
            return result
        meta = {**(result.meta or {}), LISTING_UNDECIDED: marks[0]}
        return result.model_copy(update={"meta": meta})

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
            text = _failure()
            if (
                len(result.content) == 1
                and isinstance(item := result.content[0], mcp_types.TextContent)
                and item.text in self._fixed_replies
            ):
                text = item.text
            return mcp_types.CallToolResult(
                content=[mcp_types.TextContent(type="text", text=text)], is_error=True
            )
        return result
