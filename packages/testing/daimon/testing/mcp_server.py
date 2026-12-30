"""MCP server for tests, with the audit shutdown used by the real server."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, nullcontext
from typing import Any

from fastmcp import FastMCP


class MCPTestServer(FastMCP):
    """Drain middleware audit writers before a test server's lifespan ends."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401 - vendor constructor
        original_lifespan: Callable[[FastMCP], Any] | None = kwargs.pop("lifespan", None)
        self._held_writers = 0

        @asynccontextmanager
        async def lifespan(server: FastMCP) -> AsyncIterator[None]:
            context = original_lifespan(server) if original_lifespan else nullcontext()
            async with context:
                try:
                    yield
                finally:
                    if not self._held_writers:
                        await self.drain_writers()

        super().__init__(*args, lifespan=lifespan, **kwargs)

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
