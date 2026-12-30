"""The shared MCP test server preserves FastMCP's lifespan contract."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client, Context
from fastmcp.server.middleware import Middleware


async def test_default_lifespan_value_is_an_empty_dict() -> None:
    server = MCPTestServer("default-lifespan")

    @server.tool
    async def read(ctx: Context) -> bool:  # pyright: ignore[reportUnusedFunction]
        return ctx.lifespan_context == {}

    async with Client(server) as client:
        result = await client.call_tool("read", {})
    assert result.data is True


async def test_custom_lifespan_value_reaches_tools_and_drains_on_exit() -> None:
    closed = asyncio.Event()
    drains: list[str] = []

    @asynccontextmanager
    async def custom_lifespan(_server: MCPTestServer) -> AsyncIterator[dict[str, str]]:
        try:
            yield {"key": "from lifespan"}
        finally:
            closed.set()

    server = MCPTestServer("custom-lifespan", lifespan=custom_lifespan)

    class Writer(Middleware):
        async def drain_audit(self) -> None:
            assert not closed.is_set()
            drains.append("drained")

    server.add_middleware(Writer())

    @server.tool
    async def read(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        return ctx.lifespan_context["key"]

    async with Client(server) as client:
        result = await client.call_tool("read", {})
        assert result.data == "from lifespan"
    assert closed.is_set()
    assert drains == ["drained"]


async def test_nested_server_lifetime_drains_once_after_final_exit() -> None:
    server = MCPTestServer("nested")
    drains: list[str] = []

    class Writer(Middleware):
        async def drain_audit(self) -> None:
            drains.append("drained")

    server.add_middleware(Writer())
    with pytest.raises(ValueError, match="test exit"):
        async with server.server_lifetime():
            async with server.server_lifetime():
                async with Client(server):
                    pass
                assert drains == []
            assert drains == []
            raise ValueError("test exit")
    assert drains == ["drained"]


async def test_helper_drains_other_middleware_after_one_fails() -> None:
    server = MCPTestServer("drain-errors")
    drained: list[str] = []

    class Failing(Middleware):
        async def drain_audit(self) -> None:
            raise RuntimeError("first drain failed")

    class Following(Middleware):
        async def drain_audit(self) -> None:
            drained.append("following")

    server.add_middleware(Failing())
    server.add_middleware(Following())
    with pytest.raises(RuntimeError, match="first drain failed"):
        await server.drain_writers()
    assert drained == ["following"]
