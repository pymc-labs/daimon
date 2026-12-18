"""`find_executing_agent`: the agent behind a chat credential, read where that agent lives."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.middleware.capability_gate import ExecutingAgent, find_executing_agent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.anthropic_guard import without_anthropic
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity


def _runtime(sessionmaker: async_sessionmaker[AsyncSession]) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
        settings=Settings.model_validate({"database": {"url": "postgresql+asyncpg://x/unused"}}),
        deployment_default=DeploymentDefault(),
    )


async def test_a_self_hosted_reply_finds_its_agent_in_daimon_alone(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Under the guard or on a keyless install the record is read from Daimon's database:
    Anthropic is never called, and another team's credential finds nothing."""
    async with sessionmaker() as session, session.begin():
        tenant, other = await make_tenant(session), await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    spec = AgentSpec(name="analyst", model=ModelRef(provider="selfhosted", id="gateway/model-a"))
    record = await SelfHostedAgents(sessionmaker).create(
        owned_scope(tenant.id, account.id), spec, key="analyst"
    )
    runtime = _runtime(sessionmaker)
    mine = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=record.ref.id)
    keyless = auth_identity(account.id, tenant.id, Role.USER, anthropic_disabled=True)
    guarded = auth_identity(account.id, tenant.id, Role.USER)

    found = await find_executing_agent(runtime, keyless, mine)
    with without_anthropic():
        also = await find_executing_agent(runtime, guarded, mine)
        theirs = await find_executing_agent(
            runtime,
            auth_identity(account.id, other.id, Role.USER),
            derive_agent_uuid(tenant_id=other.id, ma_agent_id=record.ref.id),
        )

    assert found == also == ExecutingAgent(record.ref.id, "analyst")
    assert theirs is None, "another team's credential finds no record of this team"
    assert runtime.client.mock_calls == [], "a self-hosted reply never reaches Anthropic"  # type: ignore[attr-defined]


async def test_a_claude_agent_is_found_by_its_daimon_name(
    sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Outside the guard the provider listing answers, named as Daimon names the agent."""
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    listed = SimpleNamespace(id="agent_x", name="raw", metadata={MA_METADATA_KEY_NAME: "Analyst"})

    async def lookup(*_: object, **__: object) -> SimpleNamespace:
        return listed

    monkeypatch.setattr(capability_gate, "find_agent_by_derived_uuid_cached", lookup)
    auth = auth_identity(account.id, tenant.id, Role.USER)
    derived = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_x")

    found = await find_executing_agent(_runtime(sessionmaker), auth, derived)

    assert found == ExecutingAgent("agent_x", "Analyst")
