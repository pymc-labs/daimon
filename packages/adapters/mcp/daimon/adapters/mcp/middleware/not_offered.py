"""How a call to a tool this caller is not offered reads, server-wide.

A name the server does not have, a tool hidden from this caller (by a token's scopes, a
platform, the agent's set of Daimon's tools) and an add-on tool whose family is not offered
(`family_gate`) all reach here as FastMCP's `NotFoundError`. `NotOfferedMiddleware`, added
first so it is outermost, answers each with the same whole response in plain words
(`NOT_OFFERED`), so a refusal never shows that a tool or an add-on family exists. It runs
outside the identity middleware, which audits each call as denied first.

Daimon's own tools that a feature turns off are not refused here: the capability gate names
the feature, because those tools are public.
"""

from __future__ import annotations

from typing import Final

from fastmcp.exceptions import NotFoundError, ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult

import mcp.types as mt

__all__ = ["NOT_OFFERED", "NotOfferedMiddleware"]

#: True for a tool that is hidden here and for one that does not exist, so it never sends a
#: person to an admin to turn on something that may not be there.
NOT_OFFERED: Final = "That tool isn't available here."


class NotOfferedMiddleware(Middleware):
    """Answers a call to a name this caller is not offered, for whatever reason, with
    ``NOT_OFFERED``: the same whole response for each."""

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        try:
            return await call_next(context)
        except NotFoundError:
            raise ToolError(NOT_OFFERED) from None
