"""A managed agent's direct chat handle follows the current memory switches."""

from __future__ import annotations

import pytest
from anthropic import NotFoundError
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.agent_chat import (
    _continue_turn_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.features.snapshot import CACHE
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    combine_handlers,
)
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity


@pytest.mark.parametrize(
    ("memory_off", "mounted", "readable", "active", "owner_known"),
    [
        (True, True, True, False, True),
        (True, False, True, False, True),
        (False, True, True, False, True),
        (True, True, False, False, True),
        (True, True, True, True, True),
        (True, True, True, False, False),
    ],
    ids=[
        "off-mounted",
        "off-empty",
        "on-mounted",
        "off-unreadable",
        "off-running",
        "off-owner-unknown",
    ],
)
async def test_direct_chat_replaces_only_a_known_store_disabled_here(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    memory_off: bool,
    mounted: bool,
    readable: bool,
    active: bool,
    owner_known: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    if memory_off:
        for key in ("memory_shared", "memory_personal", "memory_channel"):
            await set_feature_value(
                db_session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key=key,
                value="off",
                locked=True,
                set_by=None,
                surface="cli",
            )
    await db_session.commit()
    agent_id = "agent_memory"
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
    state = FakeSessionsState(ma=FakeMAState())
    agent = ma_agent(id=agent_id, tenant_id=tenant.id, name="helper")
    state.ma.agents[agent_id] = agent.model_dump(mode="json")
    environment = ma_environment(id="env_memory", name="default", tenant_id=tenant.id)
    router = resolved_agent_env_router(agent, environment)
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(state), router.dispatch)
    )
    old = await client.beta.sessions.create(
        agent=agent_id,
        environment_id="env_memory",
        metadata={
            "daimon_account": str(account.id) if owner_known else "",
            "daimon_agent_chat": "true",
        },
        resources=(
            [{"type": "memory_store", "memory_store_id": "memstore_old", "access": "read_write"}]
            if mounted
            else None
        ),
    )
    settings = Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://offline/db")),
        anthropic=AnthropicSettings(api_key=SecretStr("offline")),
    )
    runtime = McpRuntime(
        session_factory=db_session_factory,
        client=client,
        settings=settings,
        deployment_default=DeploymentDefault(environment_name="default"),
    )
    auth = auth_identity(account.id, tenant.id, agent_id=agent_uuid)
    try:
        if not readable:
            del state.sessions[old.id]
            with pytest.raises(NotFoundError, match="no such session"):
                await _continue_turn_impl(runtime, auth, old.id, "next")
            assert not state.sessions
            return
        if not owner_known:
            with pytest.raises(ToolError, match="conversation not found"):
                await _continue_turn_impl(runtime, auth, old.id, "next")
            assert len(state.sessions) == 1
            return
        if active:
            state.sessions[old.id] = state.sessions[old.id].model_copy(update={"status": "running"})
            with pytest.raises(ToolError, match="still answering"):
                await _continue_turn_impl(runtime, auth, old.id, "next")
            assert len(state.sessions) == 1
            state.sessions[old.id] = state.sessions[old.id].model_copy(update={"status": "idle"})
        result = await _continue_turn_impl(runtime, auth, old.id, "next")
        assert (result["handle"] != old.id) == (memory_off and mounted)
        if memory_off and mounted:
            assert not state.sessions[result["handle"]].resources
    finally:
        CACHE.clear()
        await client.close()
