"""The read-only answer command follows the applied rule for an unconfigured workspace."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.who_answers import inspect_answer
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.web_workspace_settings import save_settings
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.admission import StandingRequest, admit
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_ledger_entry, make_tenant, make_tenant_config
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

pytestmark = pytest.mark.no_cli_local_seed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "roles", "user", "hold", "expected"),
    [
        ("room", ("123",), None, "off", 'Row 3: agent "agent-a" answers.'),
        ("room", ("456",), None, "off", "Turn refused: invoker_not_allowed."),
        ("room", (), "actual-person", "off", "Turn refused: invoker_not_allowed."),
        ("room", (), "unknown-person", "on", 'Row 3: agent "agent-a" answers.'),
        ("room", (), "unknown-person", "off", 'Row 3: agent "agent-a" answers.'),
        ("dm", (), "unknown-person", "on", "Turn refused: client_requester."),
        ("dm", (), "unknown-person", "off", "Turn refused: invoker_not_allowed."),
    ],
)
async def test_preview_agrees_with_admission_turn_start_table(
    schema_sessionmaker,
    db_nullpool_engine,
    db_preflight,
    tmp_path: Path,
    kind,
    roles,
    user,
    hold,
    expected,
) -> None:
    sessions = schema_sessionmaker
    policy = TenantAccessPolicy(
        invoker_role_ids=("123",) if kind == "room" and user != "unknown-person" else (),
        internal_role_ids=("999",) if kind != "room" else (),
    )
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1004")
        await make_tenant_config(
            session, tenant=tenant, agent_name="agent-a", environment_name="default"
        )
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
        await set_access_policy(session, tenant_id=tenant.id, policy=policy)
        if user == "actual-person":
            await upsert_member(
                session,
                tenant_id=tenant.id,
                platform_user_id="actual-person",
                is_admin=False,
                role_ids=roles,
                now=datetime.now(UTC),
            )
        if hold == "on":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="audience_hold",
                value="on",
                set_by=None,
                surface="cli",
            )
    agent = ma_agent(tenant_id=tenant.id, name="agent-a")
    environment = ma_environment(id="env_preview", name="default", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent_list(agent)
    router.add_agent(agent)
    router.add_environment_list(environment)
    router.add_environment(environment)
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )
    room = "2004" if kind == "room" else None
    async with build_fake_anthropic(router.dispatch) as anthropic:
        deps = plain_turn_deps(
            anthropic,
            sessions,
            deployment_default=DeploymentDefault(agent_name="agent-a", environment_name="default"),
            defaults_root=tmp_path,
        )
        try:
            admitted = await admit(
                deps,
                tenant_id=tenant.id,
                platform="discord",
                external_user_id=user or "role-preview",
                channel_id=room or "",
                thread_id=None,
                now=datetime.now(UTC),
                role_ids=roles,
                verified_membership=True if user is None else None,
                is_dm=kind == "dm",
                requester_org=RequesterOrg.HOST,
                event_role_ids=roles if user is None else None,
                standing=StandingRequest(roles if user is None else None),
                origin="chat",
            )
        except AdmissionDenied as exc:
            admission_decision = f"Turn refused: {exc.reason}."
        else:
            admission_decision = (
                f'Row {3 if kind == "room" else 4}: agent "{admitted.agent.name}" answers.'
            )
        preview = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="agent-a",
            kind=kind,
            room=room,
            user=user,
            roles=roles,
        )
    assert admission_decision == expected
    assert preview == admission_decision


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
        await upsert_member(
            session,
            tenant_id=tenant.id,
            platform_user_id="actual-person",
            is_admin=False,
            role_ids=roles,
            now=datetime.now(UTC),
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
        actual = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="agent-a",
            kind="room",
            room="2002",
            user="actual-person",
            roles=(),
        )
    assert answer == actual
    assert ("refused" not in answer) is allowed, answer
    if not allowed:
        assert "invoker_not_allowed" in answer


@pytest.mark.asyncio
async def test_missing_configured_web_agent_does_not_fall_through_to_the_workspace_default(
    schema_sessionmaker, db_nullpool_engine, db_preflight
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1003")
        await save_settings(
            session,
            tenant_id=tenant.id,
            default_agent="deleted-agent",
            now=datetime.now(UTC),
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
            kind="web",
            room=None,
            user=None,
            roles=(),
        )
    assert answer == "The configured web agent is not available."
