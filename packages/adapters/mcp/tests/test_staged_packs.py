"""A staged switch's pack adds its tools and routes without a change to the server, and a
route answers 404 until the switch is On for the workspace its request names."""

from __future__ import annotations

import uuid
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.mcp import staged
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.staged import StagedRoute
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response


def _request(tenant: str) -> Request:
    return Request({"type": "http", "method": "POST", "path": "/hook", "headers": [], "t": tenant})


async def _tenant_of(request: Request) -> uuid.UUID | None:
    named = request.scope["t"]
    return uuid.UUID(named) if named else None


async def _answer(request: Request) -> Response:
    return PlainTextResponse("ran")


async def test_a_staged_route_runs_only_where_its_switch_is_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenants: dict[str, uuid.UUID] = {}
    for value in ("off", "shadow", "on"):
        tenants[value] = (await make_tenant(db_session, workspace_id=value)).id
        if value != "off":
            await set_feature_value(
                db_session,
                tenant_id=tenants[value],
                target=FeatureTarget("workspace"),
                key="history_search",
                value=value,
                set_by=None,
                surface="cli",
            )
    await db_session.commit()
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=db_session_factory))
    route = StagedRoute("/hook", _answer, _tenant_of)
    endpoint = staged.gated("history_search", route, runtime)
    statuses = {
        name: (await endpoint(_request(str(tenant)))).status_code
        for name, tenant in tenants.items()
    }
    assert statuses == {"off": 404, "shadow": 404, "on": 200}
    assert (await endpoint(_request(""))).status_code == 404, "a request for no workspace"


def test_the_server_adds_every_pack_s_tools_and_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    assert [p.SWITCH for p in staged.PACKS] == ["history_search", "builtin_integrations"]
    added: list[str] = []
    pack = ModuleType("pack")
    pack.SWITCH = "builtin_integrations"  # pyright: ignore[reportAttributeAccessIssue]
    pack.register_tools = lambda mcp, runtime: added.append("tools")  # pyright: ignore[reportAttributeAccessIssue]
    pack.routes = lambda runtime: [StagedRoute("/x", _answer, _tenant_of, ("GET",))]  # pyright: ignore[reportAttributeAccessIssue]
    monkeypatch.setattr(staged, "PACKS", (pack,))
    runtime: Any = SimpleNamespace(session_factory=None)
    staged.register_staged_tools(cast(Any, None), runtime)
    app = Starlette()
    staged.mount_staged_routes(app, runtime)
    assert added == ["tools"]
    assert [(r.path, r.methods) for r in app.routes] == [("/x", {"GET", "HEAD"})]  # pyright: ignore[reportAttributeAccessIssue]
