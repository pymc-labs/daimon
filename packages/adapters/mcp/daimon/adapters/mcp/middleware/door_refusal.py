"""Serve a reserved receiver's one signed POST and refuse every other request for it."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import MappingProxyType

from daimon.adapters.mcp.door_transport import canonical_door_path
from daimon.adapters.mcp.identity_relay import _refused  # pyright: ignore[reportPrivateUsage]
from daimon.core.config import DoorServer
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Match, Route
from starlette.types import ASGIApp, Receive, Scope, Send


class DoorRefusalMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        *,
        routes: Sequence[Route],
        doors: Mapping[str, DoorServer],
        signed_room: Callable[[Request], Awaitable[Response]] | None = None,
    ) -> None:
        self.app = app
        self.routes = tuple(routes)
        self.doors = MappingProxyType(dict(doors))
        self.signed_room = signed_room

    async def _answer(self, request: Request, server: DoorServer) -> Response:
        """Every answer but the signed POST's reads no bearer, body or database."""
        if self.signed_room is not None and canonical_door_path(request, server.name):
            if request.method == "POST":
                return await self.signed_room(request)
            if request.method in ("GET", "DELETE"):
                # MCP's answer from a server that keeps no stream and no session.
                return Response(status_code=405, headers={"allow": "POST"})
        return _refused(503, "receiver_not_ready", server=server)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            for route in self.routes:
                match, child_scope = route.matches(scope)
                if match in (Match.FULL, Match.PARTIAL):
                    server = self.doors.get(child_scope["path_params"]["name"])
                    if server is not None:
                        request = Request({**scope, **child_scope}, receive)
                        response = await self._answer(request, server)
                        await response(scope, receive, send)
                        return
        await self.app(scope, receive, send)
