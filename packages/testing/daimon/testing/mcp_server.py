"""MCP server for tests, with the audit shutdown used by the real server."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, nullcontext
from typing import Any
from weakref import WeakSet

from daimon.testing.db import add_background_drain
from fastmcp import FastMCP

_servers: WeakSet[MCPTestServer] = WeakSet()
_pending_servers: set[MCPTestServer] = set()


async def _drain_test_servers() -> None:
    # Keep new servers alive through their first database teardown. Thereafter
    # the weak set covers servers reused by another test without retaining all
    # servers made during the suite.
    for server in tuple(_servers):
        await server.drain_writers()
        _pending_servers.discard(server)


add_background_drain(_drain_test_servers)


class MCPTestServer(FastMCP):
    """Drain middleware audit writers before lifespan and database teardown."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401 - vendor constructor
        original_lifespan: Callable[[FastMCP], Any] | None = kwargs.pop("lifespan", None)
        self._held_writers = 0

        @asynccontextmanager
        async def lifespan(server: FastMCP) -> AsyncIterator[Any]:
            context = original_lifespan(server) if original_lifespan else nullcontext()
            async with context as result:
                try:
                    yield result
                finally:
                    if not self._held_writers:
                        await self.drain_writers()

        super().__init__(*args, lifespan=lifespan, **kwargs)
        _servers.add(self)
        _pending_servers.add(self)

    async def drain_writers(self) -> None:
        """Use each middleware's production shutdown drain."""
        for middleware in self.middleware:
            if drain := getattr(middleware, "drain_audit", None):
                await drain()

    @asynccontextmanager
    async def server_lifetime(self) -> AsyncIterator[None]:
        """Keep a server alive across short ASGI calls, then drain once at its end."""
        self._held_writers += 1
        try:
            yield
        finally:
            self._held_writers -= 1
            if not self._held_writers:
                await self.drain_writers()
