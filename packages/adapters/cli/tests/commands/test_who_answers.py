"""The read-only answer command follows the applied rule for an unconfigured workspace."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from daimon.adapters.cli.commands.who_answers import inspect_answer
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import build_subject, build_turn_place
from daimon.core.config import Settings
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.answering import answering, person_for_request
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.web_workspace_settings import save_settings
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.admission import require_turn_start
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.who_answers import Answers, Place, describe_no_answer
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

pytestmark = pytest.mark.no_cli_local_seed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "roles", "user", "expected"),
    [
        ("room", ("123",), None, 'Row 3: agent "agent-a" answers.'),
        ("room", ("456",), None, "Turn refused: invoker_not_allowed."),
        ("room", (), "actual-person", "Turn refused: invoker_not_allowed."),
        ("dm", (), "unknown-person", "Turn refused: invoker_not_allowed."),
        ("web", (), "unknown-person", "Turn refused: invoker_not_allowed."),
        ("mcp", (), "unknown-person", "Turn refused: invoker_not_allowed."),
    ],
)
async def test_preview_agrees_with_admission_turn_start_table(
    schema_sessionmaker, db_nullpool_engine, db_preflight, kind, roles, user, expected
) -> None:
    sessions = schema_sessionmaker
    policy = TenantAccessPolicy(
        invoker_role_ids=("123",) if kind == "room" else (),
        internal_role_ids=("999",) if kind != "room" else (),
    )
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1004")
        await set_access_policy(session, tenant_id=tenant.id, policy=policy)
        if kind == "room":
            await upsert_member(
                session,
                tenant_id=tenant.id,
                platform_user_id="actual-person",
                is_admin=False,
                role_ids=roles,
                now=datetime.now(UTC),
            )
        else:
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
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda *_: list_response([agent.model_dump(mode="json")]))
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )
    room = "2004" if kind == "room" else None
    async with sessions() as session:
        person = await person_for_request(
            session,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=room,
            user_id=user or "role-preview",
            event_role_ids=roles if user is None else None,
        )
        subject = build_subject(
            is_admin=False,
            platform_user_id=user or "role-preview",
            role_ids=tuple(person.role_ids or ()),
            verified_membership=person.internal is not None,
        )
        try:
            require_turn_start(
                policy, subject, build_turn_place(channel_id=room or "", thread_id=None), None
            )
        except AdmissionDenied as exc:
            admission_decision = f"Turn refused: {exc.reason}."
        else:
            answer = await answering(
                session,
                tenant_id=tenant.id,
                place=Place(kind, "discord" if kind in {"room", "dm"} else kind, room),
                person=person,
                deployment_agent="agent-a",
            )
            admission_decision = (
                f'Row {answer.row}: agent "{answer.agent_name}" answers.'
                if isinstance(answer, Answers)
                else describe_no_answer(answer)
            )
    assert admission_decision == expected
    async with build_fake_anthropic(router.dispatch) as anthropic:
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
