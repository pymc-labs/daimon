"""MCP server for tests, with the audit shutdown used by the real server."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, nullcontext
from typing import Any

from fastmcp import FastMCP


class MCPTestServer(FastMCP):
    """Drain middleware writers at test server lifespan exit."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401 - vendor constructor
        original_lifespan: Callable[[FastMCP], Any] | None = kwargs.pop("lifespan", None)
        self._held_writers = 0

        @asynccontextmanager
        async def lifespan(server: FastMCP) -> AsyncIterator[Any]:
            context = original_lifespan(server) if original_lifespan else nullcontext({})
            async with context as result:
                try:
                    yield result
                finally:
                    if not self._held_writers:
                        await self.drain_writers()

        super().__init__(*args, lifespan=lifespan, **kwargs)

    async def drain_writers(self) -> None:
        """Use each middleware's production shutdown drain."""
        first_error: Exception | None = None
        for middleware in self.middleware:
            if drain := getattr(middleware, "drain_audit", None):
                try:
                    await drain()
                except Exception as exc:
                    if first_error is None:
                        first_error = exc
        if first_error is not None:
            raise first_error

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
