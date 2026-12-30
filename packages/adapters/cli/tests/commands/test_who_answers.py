"""The read-only answer command follows the applied rule for an unconfigured workspace."""

from __future__ import annotations

from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
import typer
from daimon.adapters.cli.commands.who_answers import (
    all_role_cases,
    inspect_answer,
    who_answers_command,
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import Place
from daimon.core.config import Settings
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.scope import DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import dm_access as dm_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.discord_raw_facts import Channel, RawFacts, replace_raw_facts
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.web_workspace_settings import save_settings
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.admission import StandingRequest, admit
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import (
    make_dm_conversation,
    make_ledger_entry,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

pytestmark = pytest.mark.no_cli_local_seed


def test_all_roles_excludes_the_server_everyone_role() -> None:
    assert all_role_cases({"456", "1004", "123"}, everyone_id="1004") == [("123",), ("456",)]


def test_preview_accounts_for_every_turn_place_field() -> None:
    # The command inspects a top-level room or DM, never an existing thread.
    # authorize fills permissions from policy; the remaining flags describe threads.
    assert {field.name for field in fields(Place)} == {
        "channel_id",
        "parent_channel_id",
        "category_id",
        "category_unresolved",
        "own_dm",
        "setup_thread",
        "parent_unresolved",
        "public_thread",
        "permissions",
    }


def test_user_and_role_cannot_be_combined() -> None:
    with pytest.raises(typer.BadParameter, match="--user cannot be combined with --role"):
        who_answers_command(
            None,
            room="room",
            dm=False,
            web=False,
            mcp=False,
            user="person",
            role=["role"],
            all_roles=False,
            tenant=None,
            guild=None,
        )  # pyright: ignore[reportArgumentType]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "roles", "user", "hold", "space_agent", "protection", "resolver", "expected"),
    [
        ("room", ("123",), None, "off", False, None, False, 'Row 3: agent "agent-a" answers.'),
        ("room", ("456",), None, "off", False, None, False, "Turn refused: invoker_not_allowed."),
        (
            "room",
            (),
            "actual-person",
            "off",
            False,
            None,
            False,
            "Turn refused: invoker_not_allowed.",
        ),
        ("room", (), "unknown-person", "on", False, None, False, 'Row 3: agent "agent-a" answers.'),
        (
            "room",
            (),
            "unknown-person",
            "off",
            False,
            None,
            False,
            'Row 3: agent "agent-a" answers.',
        ),
        (
            "room",
            (),
            "unknown-person",
            "on",
            True,
            None,
            False,
            "Turn refused: membership_unavailable.",
        ),
        ("dm", (), "unknown-person", "on", False, None, False, "Turn refused: client_requester."),
        (
            "dm",
            (),
            "unknown-person",
            "off",
            False,
            None,
            False,
            "Turn refused: invoker_not_allowed.",
        ),
        ("room", ("123",), None, "off", False, "category", False, "Turn refused: writers_none."),
        ("room", ("123",), None, "off", False, "unresolved", False, "Turn refused: writers_none."),
        ("room", ("123",), None, "off", False, "room", False, "Turn refused: writers_none."),
        (
            "room",
            (),
            "unknown-person",
            "off",
            False,
            None,
            True,
            "Turn refused: membership_unavailable.",
        ),
        (
            "room",
            ("456",),
            "actual-person",
            "on",
            True,
            None,
            False,
            'Row 1: agent "space-agent" answers.',
        ),
        (
            "room",
            (),
            "unmirrored-guest",
            "on",
            True,
            None,
            "guest",
            'Row 1: agent "space-agent" answers.',
        ),
        (
            "room",
            ("999", "456"),
            "foreign-person",
            "on",
            True,
            None,
            False,
            'Row 3: agent "agent-a" answers.',
        ),
        (
            "room",
            ("456",),
            "foreign-guest",
            "on",
            True,
            None,
            False,
            'Row 1: agent "space-agent" answers.',
        ),
        (
            "room",
            (),
            "foreign-unmirrored",
            "on",
            True,
            None,
            "guest",
            'Row 1: agent "space-agent" answers.',
        ),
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
    space_agent,
    protection,
    resolver,
    expected,
) -> None:
    sessions = schema_sessionmaker
    policy = TenantAccessPolicy.model_validate(
        {
            **(
                from_yaml_spaces(
                    {
                        "outside": {
                            "rooms": ["2004"],
                            "guest_roles": ["456"],
                            "agent": "space-agent",
                        }
                    },
                    strict_ids=False,
                )
                if space_agent
                else {}
            ),
            "invoker_role_ids": ("123",)
            if kind == "room" and user != "unknown-person" and not space_agent
            else (),
            "internal_role_ids": ("999",) if kind != "room" or space_agent else (),
            "protected_channel_ids": ("2004",) if protection == "room" else (),
            "protected_category_ids": ("cat-1",)
            if protection in {"category", "unresolved"}
            else (),
        }
    )
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1004")
        await make_tenant_config(
            session, tenant=tenant, agent_name="agent-a", environment_name="default"
        )
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
        await set_access_policy(session, tenant_id=tenant.id, policy=policy)
        if user == "actual-person" or user in {"foreign-person", "foreign-guest"}:
            await upsert_member(
                session,
                tenant_id=tenant.id,
                platform_user_id=user,
                is_admin=False,
                role_ids=roles,
                now=datetime.now(UTC),
            )
        if user is not None and user.startswith("foreign"):
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id=user
            )
            await mark_principal_foreign(session, principal_id=principal.id, home_id="other-org")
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
        if space_agent:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="spaces",
                value="on",
                set_by=None,
                surface="cli",
            )
        if protection in {"category", "unresolved"}:
            now = datetime.now(UTC)
            generation = await publish_facts(
                session,
                tenant_id=tenant.id,
                rooms={},
                now=now,
                fresh_until=now + timedelta(minutes=3),
            )
            await replace_raw_facts(
                session,
                tenant_id=tenant.id,
                facts=RawFacts(
                    guild_id="1004",
                    owner_id="owner",
                    channels=(
                        Channel(id="2004", type=0, parent_id="cat-1"),
                        *((Channel(id="cat-1", type=4),) if protection == "category" else ()),
                    ),
                ),
                generation=generation,
                now=now,
            )
    agent = ma_agent(id="ag_preview_room", tenant_id=tenant.id, name="agent-a")
    environment = ma_environment(id="env_preview", name="default", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent(agent)
    agents = [agent]
    if space_agent:
        space = ma_agent(id="ag_preview_space", tenant_id=tenant.id, name="space-agent")
        router.add_agent(space)
        agents.append(space)
    router.add_agent_list(*agents)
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

        async def membership(*_args, **_kwargs) -> Membership:
            return (
                Membership(is_member=True, role_ids=("456",))
                if resolver == "guest"
                else Membership()
            )

        membership_resolver = CachedMembershipResolver(membership) if resolver else None
        deps = plain_turn_deps(
            anthropic,
            sessions,
            deployment_default=DeploymentDefault(agent_name="agent-a", environment_name="default"),
            defaults_root=tmp_path,
            membership_resolver=membership_resolver,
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
                category_id="cat-1" if protection == "category" else None,
                category_unresolved=protection == "unresolved",
            )
        except AdmissionDenied as exc:
            admission_decision = f"Turn refused: {exc.reason}."
        else:
            admission_decision = (
                f"Row {1 if admitted.config.agent_name_tier == 'space' else 3 if kind == 'room' else 4}: "
                f'agent "{admitted.agent.name}" answers.'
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
            membership_resolver=membership_resolver,
        )
    assert admission_decision == expected
    evidence = (
        "For a member with these roles. "
        if user is None and roles
        else "From a live membership check. "
        if resolver == "guest" and user is not None
        else "A real DM asks Discord at that moment; this is the stored record. "
        if user is not None and kind == "dm"
        else "From the stored member record. "
        if user in {"actual-person", "foreign-person", "foreign-guest"}
        else "No stored record for this person: membership is not known. "
    )
    live_check = (
        " A live check decides at send time."
        if kind == "dm" and user is not None and admission_decision.startswith("Turn refused")
        else ""
    )
    assert preview == evidence + admission_decision + live_check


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
    assert answer == 'For a member with these roles. Row 3: agent "agent-a" answers.'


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

    async def membership(*_args, **_kwargs) -> Membership:
        return Membership(is_member=True, role_ids=roles)

    resolver = CachedMembershipResolver(membership)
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
            membership_resolver=resolver,
        )
    assert answer.startswith("For a member with these roles. ")
    assert actual.startswith("From the stored member record. ")
    assert answer.removeprefix("For a member with these roles. ") == actual.removeprefix(
        "From the stored member record. "
    )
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


@pytest.mark.asyncio
@pytest.mark.parametrize("locked", [True, False])
@pytest.mark.parametrize("live_resolver", [True, False])
@pytest.mark.parametrize("namesake", [True, False])
async def test_dm_preview_uses_the_new_chooser_and_preserves_an_existing_binding(
    schema_sessionmaker,
    db_nullpool_engine,
    db_preflight,
    locked: bool,
    live_resolver: bool,
    namesake: bool,
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="dm-preview")
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id="member"
        )
        await upsert_member(
            session,
            tenant_id=tenant.id,
            platform_user_id="member",
            is_admin=False,
            role_ids=(),
            now=datetime.now(UTC),
        )
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        await dm_store.add_rule(
            session,
            tenant_id=tenant.id,
            subject="user" if locked else "everyone",
            subject_id="member" if locked else None,
            agent_name="beta" if locked else None,
            locked=locked,
            set_by=None,
            now=datetime.now(UTC),
        )
        if not locked:
            await dm_store.set_pick(
                session,
                tenant_id=tenant.id,
                account_id=principal.account_id,
                agent_name="beta",
                now=datetime.now(UTC),
            )
        await make_dm_conversation(
            session,
            tenant=tenant,
            account_id=principal.account_id,
            external_user_id="member",
            route_key="dm-channel",
            scope_id="dm:existing",
        )
        await create_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="dm-channel",
            thread_id="dm:existing",
            responder_ma_agent_id="ag_alpha",
            responder_name="alpha",
            kind="handoff",
        )
    agents = [
        ma_agent(id="ag_new" if namesake else "ag_alpha", tenant_id=tenant.id, name="alpha"),
        ma_agent(id="ag_beta", tenant_id=tenant.id, name="beta"),
    ]
    router = MARouter()
    router.add_agent_list(*agents)
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )

    async def membership(*_args, **_kwargs) -> Membership:
        return Membership(is_member=True, role_ids=())

    async with build_fake_anthropic(router.dispatch) as anthropic:
        result = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="alpha",
            kind="dm",
            room=None,
            user="member",
            roles=(),
            membership_resolver=CachedMembershipResolver(membership) if live_resolver else None,
        )
    assert 'New DM: agent "beta" answers.' in result
    assert (
        "Existing DM: its bound agent is unavailable."
        if namesake
        else "Existing DM: access refused."
        if locked
        else 'Existing DM: agent "alpha" answers.'
    ) in result
    if not live_resolver:
        assert "A live check decides at send time." in result


@pytest.mark.asyncio
async def test_dm_preview_when_unrouted_ignores_saved_pick(
    schema_sessionmaker, db_nullpool_engine, db_preflight
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="dm-unrouted-preview")
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id="member"
        )
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        await dm_store.set_pick(
            session,
            tenant_id=tenant.id,
            account_id=principal.account_id,
            agent_name="beta",
            now=datetime.now(UTC),
        )
    agents = [
        ma_agent(id=f"ag_{name}", tenant_id=tenant.id, name=name) for name in ("alpha", "beta")
    ]
    router = MARouter()
    router.add_agent_list(*agents)
    settings = Settings.model_validate(
        {
            "database": {"url": str(db_nullpool_engine.url)},
            "anthropic": {"api_key": "offline-owned"},
        }
    )

    async def membership(*_args, **_kwargs) -> Membership:
        return Membership(is_member=True, role_ids=())

    async with build_fake_anthropic(router.dispatch) as anthropic:
        user_preview = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="alpha",
            kind="dm",
            room=None,
            user="member",
            roles=(),
            membership_resolver=CachedMembershipResolver(membership),
        )
        role_preview = await inspect_answer(
            tenant_id=tenant.id,
            sessions=sessions,
            anthropic=anthropic,
            settings=settings,
            deployment_agent="alpha",
            kind="dm",
            room=None,
            user=None,
            roles=("123",),
        )
    assert "New DM refused: unrouted." in user_preview
    assert "New DM refused: unrouted. No saved choice was used." in role_preview
