"""`find_executing_agent`: the agent behind a chat credential, read where that agent lives."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.middleware import capability_gate
from daimon.adapters.mcp.middleware.capability_gate import ExecutingAgent, find_executing_agent
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.defaults.owned import owned_scope
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import auth_identity


def _runtime(
    sessionmaker: async_sessionmaker[AsyncSession], client: AsyncAnthropic | None = None
) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=client or MagicMock(spec=AsyncAnthropic),  # type: ignore[arg-type]
        settings=Settings.model_validate({"database": {"url": "postgresql+asyncpg://x/unused"}}),
        deployment_default=DeploymentDefault(),
    )


def _refuse(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a keyless install reached Anthropic: {request.url.path}")


@pytest.mark.parametrize("keyed", [False, True], ids=["keyless", "keyed"])
async def test_a_self_hosted_reply_finds_its_agent_where_the_install_keeps_it(
    sessionmaker: async_sessionmaker[AsyncSession], keyed: bool
) -> None:
    """A self-hosted reply finds a Daimon record on any install, and a Claude record on one
    with an Anthropic key, as any other reply does. A keyless install never calls Anthropic,
    and another team's credential finds nothing."""
    async with sessionmaker() as session, session.begin():
        tenant, other = await make_tenant(session), await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    spec = AgentSpec(name="analyst", model=ModelRef(provider="selfhosted", id="gateway/model-a"))
    record = await SelfHostedAgents(sessionmaker).create(
        owned_scope(tenant.id, account.id), spec, key="analyst"
    )
    claude = ma_agent(id="agent_claude", name="Writer", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent_list(claude)
    router.add_agent(claude)
    client = build_fake_anthropic(router.dispatch if keyed else _refuse)
    if not keyed:
        client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    runtime = _runtime(sessionmaker, client)
    selfhosted = auth_identity(account.id, tenant.id, Role.USER, anthropic_disabled=True)

    with without_anthropic():
        found = await find_executing_agent(
            runtime, selfhosted, derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=record.ref.id)
        )
        writer = await find_executing_agent(
            runtime, selfhosted, derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=claude.id)
        )
        theirs = await find_executing_agent(
            runtime,
            auth_identity(account.id, other.id, Role.USER, anthropic_disabled=True),
            derive_agent_uuid(tenant_id=other.id, ma_agent_id=record.ref.id),
        )

    assert found == ExecutingAgent(record.ref.id, "analyst")
    assert writer == (ExecutingAgent(claude.id, "Writer") if keyed else None), (
        "a Claude record is found exactly where the install has a key"
    )
    assert theirs is None, "another team's credential finds no record of this team"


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
