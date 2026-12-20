"""A self-hosted operation lists the team's Claude-record agents where the install has a key."""

from __future__ import annotations

import httpx
import pytest
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.defaults.owned import owned_scope
from daimon.core.dm_access import list_dm_agents
from daimon.core.roster import load_roster
from daimon.core.rule_views import load_rule_viewer
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _refuse(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a keyless install reached Anthropic: {request.url.path}")


@pytest.mark.parametrize("keyed", [False, True], ids=["keyless", "keyed"])
async def test_a_self_hosted_operation_lists_claude_record_agents(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], keyed: bool
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    spec = AgentSpec(name="analyst", model=ModelRef(provider="selfhosted", id="gateway/model-a"))
    await SelfHostedAgents(db_session_factory).create(
        owned_scope(tenant.id, account.id), spec, key="analyst"
    )
    router = MARouter()
    router.add_agent_list(ma_agent(id="agent_claude", name="Writer", tenant_id=tenant.id))
    client = build_fake_anthropic(router.dispatch if keyed else _refuse)
    if not keyed:
        client.api_key = ANTHROPIC_UNCONFIGURED_PLACEHOLDER
    expected = {"analyst", "Writer"} if keyed else {"analyst"}

    with without_anthropic():
        roster = await load_roster(
            db_session,
            client,
            tenant_id=tenant.id,
            platform="slack",
            channel_id=None,
            thread_id=None,
            default=DeploymentDefault(),
            records=db_session_factory,
        )
        dm = await list_dm_agents(
            db_session, tenant_id=tenant.id, anthropic=client, records=db_session_factory
        )
        viewer = await load_rule_viewer(
            db_session,
            client,
            tenant_id=tenant.id,
            channel_id=None,
            is_admin=False,
            records=db_session_factory,
        )

    assert {row.name for row in roster.rows} == expected
    assert {agent.name for agent in dm} == expected
    assert viewer is not None
    assert {name for names in viewer.aliases.values() for name in names} >= expected
