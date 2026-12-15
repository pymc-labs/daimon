"""The tools and web routes of the staged switches, each from its switch's own package.

A pack is a package under `tools/` that a staged switch's build fills: `register_tools`
adds its tools to the server, and `routes` returns its web routes. The server calls every
pack here once, so a new tool or route needs no change to `server.py`.

Each tool is also named in its switch's module under `daimon.core.staged_tools`, so the
feature gate hides and refuses it until the switch is On (`CapabilityGateMiddleware`). A
route answers 404 until the switch is On for the workspace its request names
(`StagedRoute.tenant_of`), as if it did not exist.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import ModuleType
from typing import TYPE_CHECKING, Final

from daimon.adapters.mcp.tools import history, integrations
from daimon.core.features.staged import StagedSwitch, switch_on
from starlette.requests import Request
from starlette.responses import Response

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from fastmcp import FastMCP
    from starlette.applications import Starlette


@dataclass(frozen=True)
class StagedRoute:
    """A web route of a staged switch. `tenant_of` names the workspace a request is for (after
    checking it is genuine), or None to refuse it; `endpoint` runs only where that
    workspace's switch is On."""

    path: str
    endpoint: Callable[[Request], Awaitable[Response]]
    tenant_of: Callable[[Request], Awaitable[uuid.UUID | None]]
    methods: tuple[str, ...] = ("POST",)


PACKS: Final[tuple[ModuleType, ...]] = (history, integrations)
"""Each has `SWITCH` (a `StagedSwitch`), `register_tools(mcp, runtime)` and `routes(runtime)`."""


def register_staged_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    for pack in PACKS:
        pack.register_tools(mcp, runtime)


def mount_staged_routes(app: Starlette, runtime: McpRuntime) -> None:
    for pack in PACKS:
        for route in pack.routes(runtime):
            app.add_route(
                route.path,
                gated(pack.SWITCH, route, runtime),
                methods=list(route.methods),
            )


def gated(
    switch: StagedSwitch, route: StagedRoute, runtime: McpRuntime
) -> Callable[[Request], Awaitable[Response]]:
    """`route.endpoint` where `switch` is On for the request's workspace; 404 elsewhere."""

    async def endpoint(request: Request) -> Response:
        tenant = await route.tenant_of(request)
        if tenant is None:
            return Response(status_code=404)
        async with runtime.session_factory() as session:
            if not await switch_on(session, tenant, switch):
                return Response(status_code=404)
        return await route.endpoint(request)

    return endpoint
