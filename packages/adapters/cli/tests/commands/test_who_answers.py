"""The read-only answer command follows the applied rule for an unconfigured workspace."""

from __future__ import annotations

import pytest
from daimon.adapters.cli.commands.who_answers import inspect_answer
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.stores.access_policy import set_access_policy
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

pytestmark = pytest.mark.no_cli_local_seed


@pytest.mark.asyncio
async def test_a_workspace_without_a_role_rule_keeps_its_room_agent(
    schema_sessionmaker,
    db_nullpool_engine,
    db_preflight,
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1001")
    agent = ma_agent(tenant_id=tenant.id, name="agent-a")
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda *_: list_response([agent.model_dump(mode="json")]))
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )
    async with build_fake_anthropic(router.dispatch) as anthropic:
        answer = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="agent-a",
            kind="room",
            room="2001",
            user=None,
            roles=("3001",),
        )
    assert answer == 'Row 3: agent "agent-a" answers.'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("roles", "allowed"),
    [(("123",), True), (("456",), False)],
)
async def test_role_preview_checks_the_same_agent_role_gate_as_a_person(
    schema_sessionmaker, db_nullpool_engine, db_preflight, roles, allowed
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1002")
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(
                agent_rules={"agent-a": AgentRule(invoker_role_ids=("123",))}
            ),
        )
    agent = ma_agent(tenant_id=tenant.id, name="agent-a")
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda *_: list_response([agent.model_dump(mode="json")]))
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )
    async with build_fake_anthropic(router.dispatch) as anthropic:
        answer = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="agent-a",
            kind="room",
            room="2002",
            user=None,
            roles=roles,
        )
    assert ("refused" not in answer) is allowed, answer
    if not allowed:
        assert "invoker_not_allowed" in answer
