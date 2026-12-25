"""The harness call a tool call is made for: its journal key, tool and arguments.

A self-hosted harness names, in each request's `_meta`, the call of its turn the request
runs (`mux.drivers.selfhosted.wire.CallRef`), as its `tool_use` event names that call;
the model never sets it. An approval check reads exactly that call from Daimon's journal
(`_conversation_calls`). `call_tool` re-enters the middleware, so inside the proxy the
call is the tool it runs, with that tool's arguments.
"""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass

from daimon.core.turn.selfhosted_state import requested_call_key
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from pydantic import JsonValue

import mcp.types as mt


@dataclass(frozen=True)
class HarnessCall:
    key: str
    tool: str
    arguments: dict[str, JsonValue]


harness_call: ContextVar[HarnessCall | None] = ContextVar("harness_call", default=None)


class HarnessCallMiddleware(Middleware):
    """Sets `harness_call` for the duration of each tool call."""

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        ctx = context.fastmcp_context
        request = ctx.request_context if ctx is not None else None
        meta = request.meta if request is not None else None
        # A model on FastMCP 3, a plain dict on FastMCP 4.
        extra = meta if meta is None or isinstance(meta, dict) else meta.model_extra
        key = requested_call_key(extra) if extra else None
        call = (
            None
            if key is None
            else HarnessCall(key, context.message.name, dict(context.message.arguments or {}))
        )
        token = harness_call.set(call)
        try:
            return await call_next(context)
        finally:
            harness_call.reset(token)
