"""The shared MCP test server closes writers on every entry path."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from daimon.testing.db import _drain_background_tasks  # pyright: ignore[reportPrivateUsage]
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import Client, Context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


class _SlowWriter(Middleware):
    def __init__(self, sm: async_sessionmaker[AsyncSession], method: str) -> None:
        self.sm = sm
        self.method = method
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.drain_started = asyncio.Event()
        self.task: asyncio.Task[None] | None = None

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        result = await call_next(context)
        if context.method == self.method:
            self.task = asyncio.create_task(self._write(), name="test-audit-writer")
        return result

    async def _write(self) -> None:
        async with self.sm() as session, session.begin():
            await session.execute(text("SELECT 1"))
            self.started.set()
            await self.release.wait()

    async def drain_audit(self) -> None:
        self.drain_started.set()
        if self.task is not None:
            await self.task


@pytest.mark.parametrize("method", ["tools/call", "tools/list"])
async def test_direct_call_writer_finishes_before_database_teardown(
    db_clean: None, db_engine: AsyncEngine, method: str
) -> None:
    server = MCPTestServer("direct-call")
    writer = _SlowWriter(async_sessionmaker(db_engine), method)
    server.add_middleware(writer)

    @server.tool
    async def ping() -> str:  # pyright: ignore[reportUnusedFunction]
        return "ok"

    if method == "tools/call":
        await server.call_tool("ping", {})
    else:
        await server.list_tools()
    await writer.started.wait()
    assert writer.task is not None and not writer.task.done()
    drain = asyncio.create_task(_drain_background_tasks())
    try:
        await writer.drain_started.wait()
        assert not drain.done(), "database teardown must await the direct-call writer"
    finally:
        writer.release.set()
        await drain
    assert writer.task.done()


async def test_custom_lifespan_value_reaches_tools_and_drains_on_exit() -> None:
    closed = asyncio.Event()

    @asynccontextmanager
    async def custom_lifespan(_server: MCPTestServer) -> AsyncIterator[dict[str, str]]:
        try:
            yield {"key": "from lifespan"}
        finally:
            closed.set()

    server = MCPTestServer("custom-lifespan", lifespan=custom_lifespan)

    @server.tool
    async def read(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        return ctx.lifespan_context["key"]

    async with Client(server) as client:
        result = await client.call_tool("read", {})
        assert result.data == "from lifespan"
    assert closed.is_set()


async def test_nested_server_lifetime_drains_once_after_final_exit() -> None:
    server = MCPTestServer("nested")
    drained: list[str] = []

    class Writer:
        async def drain_audit(self) -> None:
            drained.append("drained")

    server.add_middleware(Writer())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="test exit"):
        async with server.server_lifetime():
            async with server.server_lifetime():
                pass
            assert drained == []
            raise ValueError("test exit")
    assert drained == ["drained"]
