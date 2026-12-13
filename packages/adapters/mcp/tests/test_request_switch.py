"""One `spaces` switch per MCP request (`IdentityMiddleware._request_switch`): read once,
with the server's settings, kept in the request's own state, and read by every check and
tool of that request through its identity (`AuthIdentity.spaces`, `switch_for`)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any, cast

import pytest
import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.mcp_identity import IdentityMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import switch_for
from daimon.core.features import snapshot
from daimon.core.space_reads import Switch
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from fastmcp import Client, FastMCP
from fastmcp.server.context import Context
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _none(_ctx: object) -> str | None:
    return None


async def _user(_ctx: object) -> str:
    return "user"


def _server(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant: list[uuid.UUID],
    tool: Callable[[Context], Awaitable[str]],
) -> FastMCP:
    """A server with the identity middleware for whichever workspace `tenant[0]` names now,
    and one tool."""
    account = str(uuid.uuid4())

    async def subject(_ctx: object) -> str:
        return account

    async def workspace(_ctx: object) -> str:
        return str(tenant[0])

    mcp = FastMCP(name="request-switch")
    mcp.add_middleware(
        IdentityMiddleware(
            subject_resolver=subject,
            tenant_resolver=workspace,
            role_resolver=_user,
            agent_id_resolver=_none,
            is_admin_resolver=_none,
            internal_resolver=_none,
            sessionmaker=sessionmaker,
        )
    )
    mcp.tool(name="probe")(tool)
    return mcp


async def _switch_on(session: AsyncSession, tenant: uuid.UUID, value: str) -> None:
    await set_feature_value(
        session,
        tenant_id=tenant,
        target=FeatureTarget("workspace"),
        key="spaces",
        value=value,
        set_by=None,
        surface="cli",
    )


def _count_reads(monkeypatch: pytest.MonkeyPatch, *, fail: bool = False) -> list[uuid.UUID]:
    """Each resolution of the `spaces` switch alone, by workspace."""
    real = snapshot.resolve_features
    reads: list[uuid.UUID] = []

    async def counted(*args: Any, **kwargs: Any) -> Any:
        if tuple(kwargs.get("keys") or ()) == ("spaces",):
            reads.append(args[2].tenant_id)
            if fail:
                raise RuntimeError("the feature read failed")
        return await real(*args, **kwargs)

    monkeypatch.setattr(snapshot, "resolve_features", counted)
    return reads


async def test_consecutive_requests_read_their_own_workspace_s_switch_once_each(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two requests in a row, for two workspaces: each gets its own switch, read once
    though the request asks it three times, and a task the tool spawns sees the same one."""
    on, off = (await make_tenant(db_session)).id, (await make_tenant(db_session)).id
    await _switch_on(db_session, on, "on")
    reads = _count_reads(monkeypatch)
    tenant = [on]
    seen: list[tuple[uuid.UUID, Switch, bool, Switch]] = []
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=sessionmaker, settings=None))

    async def probe(ctx: Context) -> str:
        auth: AuthIdentity = await ctx.get_state("auth")
        first = await switch_for(runtime, auth).on()
        assert await switch_for(runtime, auth).on() == first

        async def spawned() -> Switch:
            inner: AuthIdentity = await ctx.get_state("auth")
            await switch_for(runtime, inner).on()
            return switch_for(runtime, inner)

        task_switch = await asyncio.create_task(spawned())
        seen.append((auth.tenant_id, switch_for(runtime, auth), first, task_switch))
        return "ok"

    async with Client(_server(sessionmaker, tenant, probe)) as client:
        await client.call_tool("probe", {})
        tenant[0] = off
        await client.call_tool("probe", {})

    assert [(t, value) for t, _, value, _ in seen] == [(on, True), (off, False)]
    assert seen[0][1] is not seen[1][1], "each request has its own switch"
    assert all(switch is spawned for _, switch, _, spawned in seen), "a spawned task sees it"
    assert reads == [on, off], "one read per request"


async def test_a_request_keeps_one_value_while_the_switch_changes(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The switch goes On in the middle of a request: the request keeps the value it read;
    the next request reads the new one."""
    workspace = (await make_tenant(db_session)).id
    reads = _count_reads(monkeypatch)
    values: list[tuple[bool, bool]] = []

    async def probe(ctx: Context) -> str:
        auth: AuthIdentity = await ctx.get_state("auth")
        assert auth.spaces is not None
        before = await auth.spaces.on()
        async with sessionmaker() as session:
            await _switch_on(session, workspace, "on" if not before else "off")
            await session.commit()
        values.append((before, await auth.spaces.on()))
        return "ok"

    async with Client(_server(sessionmaker, [workspace], probe)) as client:
        await client.call_tool("probe", {})
        await client.call_tool("probe", {})

    assert values[0] == (False, False), "one value throughout the request"
    assert values[1][0] is True, "the next request reads the switch again"
    assert len(reads) == 2


async def test_a_switch_that_cannot_be_read_logs_once_per_request(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed read counts as Off and logs once for the request, however often it asks."""
    workspace = (await make_tenant(db_session)).id
    _count_reads(monkeypatch, fail=True)

    async def probe(ctx: Context) -> str:
        auth: AuthIdentity = await ctx.get_state("auth")
        assert auth.spaces is not None
        assert [await auth.spaces.on() for _ in range(3)] == [False] * 3
        return "ok"

    with structlog.testing.capture_logs() as logs:
        async with Client(_server(sessionmaker, [workspace], probe)) as client:
            await client.call_tool("probe", {})
            await client.call_tool("probe", {})
    failed = [entry for entry in logs if entry["event"] == "space_reads.switch_read_failed"]
    assert len(failed) == 2, "once per request"
