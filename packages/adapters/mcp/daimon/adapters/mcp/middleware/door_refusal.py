"""Refuse a reserved receiver before any relay authentication or body read."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType

from daimon.adapters.mcp.identity_relay import _refused  # pyright: ignore[reportPrivateUsage]
from daimon.core.config import DoorServer
from starlette.routing import Match, Route
from starlette.types import ASGIApp, Receive, Scope, Send


class DoorRefusalMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        *,
        routes: Sequence[Route],
        doors: Mapping[str, DoorServer],
    ) -> None:
        self.app = app
        self.routes = tuple(routes)
        self.doors = MappingProxyType(dict(doors))

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            for route in self.routes:
                match, child_scope = route.matches(scope)
                if match in (Match.FULL, Match.PARTIAL):
                    server = self.doors.get(child_scope["path_params"]["name"])
                    if server is not None:
                        await _refused(503, "receiver_not_ready", server=server)(
                            scope, receive, send
                        )
                        return
        await self.app(scope, receive, send)
