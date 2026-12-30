"""A request names its harness call in `_meta`, through the `call_tool` proxy too."""

from __future__ import annotations

from typing import Any

from daimon.adapters.mcp.middleware.harness_call import (
    HarnessCall,
    HarnessCallMiddleware,
    harness_call,
)
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client, Context
from fastmcp.tools import ToolResult
from mux.drivers.selfhosted.wire import CALL_META


async def test_a_request_is_the_harness_call_its_meta_names() -> None:
    mcp = MCPTestServer("t")
    mcp.add_middleware(HarnessCallMiddleware())
    seen: list[HarnessCall | None] = []

    @mcp.tool
    def inner(value: str) -> str:
        seen.append(harness_call.get())
        return value

    @mcp.tool
    async def call_tool(name: str, arguments: dict[str, Any], ctx: Context) -> ToolResult:
        # As Daimon's proxy runs the tool it names.
        return await ctx.fastmcp.call_tool(name, arguments)

    named = {CALL_META: {"call_id": "c/1", "thread_id": "w1"}}
    async with Client(mcp) as client:
        await client.call_tool("inner", {"value": "a"}, meta=named)
        await client.call_tool(
            "call_tool", {"name": "inner", "arguments": {"value": "b"}}, meta=named
        )
        await client.call_tool("inner", {"value": "c"})
        await client.call_tool("inner", {"value": "d"}, meta={CALL_META: {"call_id": ""}})
    assert seen == [
        HarnessCall("w1/c%2F1", "inner", {"value": "a"}),
        HarnessCall("w1/c%2F1", "inner", {"value": "b"}),
        None,
        None,
    ]
    assert harness_call.get() is None
