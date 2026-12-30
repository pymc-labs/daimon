"""The agent for a request follows the asker and the place."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from daimon.core._models import ChannelConfig, FeatureValue, TenantConfig
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.dm_debounce import DmAnswerIdentity, current_dm_answer_name
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.scope import DeploymentDefault, ScopeContext
from daimon.core.spaces import SpaceSpec, from_yaml_spaces
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.answering import current_answer_name, resolve_asking_person
from daimon.core.stores.identity import get_or_create_platform_principal, mark_principal_foreign
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.who_answers import (
    Answers,
    NoAnswer,
    Origin,
    Person,
    Place,
    Setup,
    may_carry,
    who_answers,
)
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.parametrize(
    ("place", "person", "spaces", "expected"),
    [
        (
            Place("room", "discord", "room-a"),
            Person(True, frozenset()),
            (),
            Answers("room-agent", 3),
        ),
        (
            Place("room", "discord", "room-a"),
            Person(False, frozenset({"outside"})),
            (SpaceSpec("group", rooms=("room-a",), guest_roles=("outside",), agent="agent-a"),),
            Answers("agent-a", 1),
        ),
        (
            Place("room", "discord", "room-b"),
            Person(False, frozenset({"outside"})),
            (SpaceSpec("group", guest_roles=("outside",), agent="agent-a"),),
            Answers("agent-a", 1),
        ),
        (
            Place("room", "discord", "thread", "room-a"),
            Person(False, frozenset({"outside"})),
            (SpaceSpec("group", rooms=("room-a",), guest_roles=("outside",), agent="agent-a"),),
            Answers("agent-a", 1),
        ),
        (
            Place("dm", "discord", "dm"),
            Person(False, frozenset({"outside"})),
            (SpaceSpec("group", guest_roles=("outside",), agent="agent-a"),),
            Answers("agent-a", 1),
        ),
        (
            Place("room", "discord", "room-a"),
            Person(False, frozenset({"outside"})),
            (),
            Answers("room-agent", 3),
        ),
        (
            Place("dm", "discord", "dm"),
            Person(False, frozenset({"outside"})),
            (),
            NoAnswer("no_private_agent"),
        ),
        (Place("room", "discord", "room-a"), Person(None, None), (), NoAnswer("not_known")),
        (
            Place("room", "discord", "room-a"),
            Person(True, frozenset({"outside"})),
            (SpaceSpec("group", guest_roles=("outside",), agent="agent-a"),),
            Answers("room-agent", 3),
        ),
        (
            Place("web", "web", "chat"),
            Person(False, frozenset({"outside"})),
            (),
            NoAnswer("outside_private_place"),
        ),
        (
            Place("mcp", "mcp", None),
            Person(False, frozenset({"outside"})),
            (),
            NoAnswer("outside_private_place"),
        ),
        (
            Place("room", "discord", "room-a"),
            Person(False, frozenset({"outside"})),
            (
                SpaceSpec("one", guest_roles=("outside",), agent="agent-a"),
                SpaceSpec("two", guest_roles=("outside",), agent="agent-b"),
            ),
            NoAnswer("several_agents"),
        ),
        (
            Place("room", "discord", "room-a"),
            Person(False, frozenset({"outside"})),
            (
                SpaceSpec("one", rooms=("room-a",), guest_roles=("outside",), agent="agent-a"),
                SpaceSpec("two", guest_roles=("outside",), agent="agent-b"),
            ),
            Answers("agent-a", 1),
        ),
    ],
)
def test_answer_rule(
    place: Place, person: Person, spaces: tuple[SpaceSpec, ...], expected: Answers | NoAnswer
) -> None:
    setup = Setup(
        spaces=spaces,
        room_agent="room-agent",
        workspace_agent="workspace-agent",
        deployment_agent="deployment-agent",
    )
    assert who_answers(place, person, setup) == expected


def test_no_space_rule_preserves_room_default() -> None:
    assert who_answers(
        Place("room", "slack", "room-a"),
        Person(True, frozenset()),
        Setup(workspace_agent="workspace-agent", deployment_agent="deployment-agent"),
    ) == Answers("workspace-agent", 3)


@pytest.mark.parametrize(
    ("source", "now", "allowed"),
    [
        (None, Origin("agent-a", None), False),
        (Origin(None, None), Origin("agent-a", None), False),
        (Origin("agent-a", None), Origin("agent-a", None), True),
        (Origin("agent-a", "north"), Origin("agent-a", None), True),
        (Origin("agent-a", None), Origin("agent-a", "north"), True),
        (Origin("agent-a", "north"), Origin("agent-a", "south"), False),
        (Origin("agent-a", "north"), Origin("agent-b", "north"), False),
        (Origin("agent-a", None, False), Origin("agent-a", None, True), False),
    ],
)
def test_carried_work_requires_a_recorded_matching_responder_and_known_space_boundary(
    source: Origin | None, now: Origin, allowed: bool
) -> None:
    assert may_carry(source, now) is allowed


async def test_applied_space_routes_an_outside_person_in_a_room_and_thread(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000001")
    room, role = "720000000000000001", "710000000000000001"
    db_session.add(ChannelConfig(tenant_id=tenant.id, channel_id=room, agent_name="room-agent"))
    db_session.add(TenantConfig(tenant_id=tenant.id, agent_name="workspace-agent"))
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy.model_validate(
            from_yaml_spaces(
                {"group": {"rooms": [room], "guest_roles": [role], "agent": "agent-a"}}
            )
        ),
    )
    db_session.add(
        FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli")
    )
    await db_session.flush()
    for thread in (None, "730000000000000001"):
        config = await resolve(
            db_session,
            context=ScopeContext(
                tenant_id=tenant.id,
                channel_id=room,
                platform="discord",
                thread_id=thread,
                requester_internal=False,
                requester_role_ids=(role,),
                requester_present=True,
            ),
            default=DeploymentDefault(agent_name="deployment-agent"),
        )
        assert config.agent_name == "agent-a"


async def test_without_an_applied_space_the_room_still_answers(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000001")
    room = "720000000000000001"
    db_session.add(ChannelConfig(tenant_id=tenant.id, channel_id=room, agent_name="room-agent"))
    await db_session.flush()
    config = await resolve(
        db_session,
        context=ScopeContext(
            tenant_id=tenant.id,
            channel_id=room,
            platform="discord",
            requester_internal=False,
            requester_role_ids=("710000000000000001",),
            requester_present=True,
        ),
        default=DeploymentDefault(agent_name="deployment-agent"),
    )
    assert config.agent_name == "room-agent"


async def test_steering_reads_the_current_answer_for_the_queued_writer(
    db_session: AsyncSession, db_session_factory
) -> None:
    tenant = await make_tenant(db_session, platform="slack", workspace_id="workspace-a")
    db_session.add(TenantConfig(tenant_id=tenant.id, agent_name="agent-a"))
    await db_session.flush()
    first = await current_answer_name(
        db_session_factory,
        tenant_id=tenant.id,
        platform="slack",
        channel_id="room-a",
        thread_id="thread-a",
        user_id="person-a",
        default=DeploymentDefault(),
    )
    assert first == "agent-a"
    db_session.add(ChannelConfig(tenant_id=tenant.id, channel_id="room-a", agent_name="agent-b"))
    await db_session.flush()
    changed = await current_answer_name(
        db_session_factory,
        tenant_id=tenant.id,
        platform="slack",
        channel_id="room-a",
        thread_id="thread-a",
        user_id="person-a",
        default=DeploymentDefault(),
    )
    assert changed == "agent-b"


async def test_dm_steering_reads_the_real_conversations_binding_not_the_discord_dm_channel(
    db_session: AsyncSession, db_session_factory
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="workspace-dm")
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="dm:account",
        thread_id="dm:account",
        responder_ma_agent_id="ag_private",
        responder_name="private-agent",
        kind="handoff",
    )
    await db_session.commit()
    identity = DmAnswerIdentity(tenant.id, "dm:account", "dm:account", "private-agent")
    assert (
        await current_dm_answer_name(
            db_session_factory,
            identity,
            user_id="person",
            default=DeploymentDefault(agent_name="default"),
        )
        == "private-agent"
    )
    assert (
        await current_answer_name(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            channel_id="physical-dm-channel",
            thread_id="dm:account",
            user_id="person",
            default=DeploymentDefault(agent_name="default"),
        )
        == "default"
    )


@pytest.mark.parametrize(
    ("event", "live", "mirror", "foreign", "expected", "verified", "source", "fetches"),
    [
        (
            ("guest",),
            ("internal",),
            ("internal",),
            False,
            Person(False, frozenset({"guest"})),
            True,
            "event",
            0,
        ),
        (
            None,
            ("guest",),
            ("internal",),
            False,
            Person(False, frozenset({"guest"})),
            True,
            "live",
            1,
        ),
        (None, None, ("guest",), False, Person(False, frozenset({"guest"})), True, "mirror", 0),
        (
            None,
            ("internal", "guest"),
            None,
            True,
            Person(False, frozenset({"internal", "guest"})),
            True,
            "live",
            1,
        ),
        (None, (), ("guest",), False, Person(False, frozenset()), True, "live", 1),
        (None, False, ("guest",), False, Person(None, None), False, "non_member", 1),
        (None, "failed", ("guest",), False, Person(None, None), None, "unknown", 1),
    ],
)
async def test_one_person_reader_orders_event_live_and_mirror_without_losing_unknown(
    db_session: AsyncSession, event, live, mirror, foreign, expected, verified, source, fetches
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="reader-workspace")
    if mirror is not None:
        await upsert_member(
            db_session,
            tenant_id=tenant.id,
            platform_user_id="person",
            is_admin=False,
            role_ids=mirror,
            now=datetime.now(UTC),
        )
    if foreign:
        principal = await get_or_create_platform_principal(
            db_session, tenant_id=tenant.id, platform="discord", external_id="person"
        )
        await mark_principal_foreign(db_session, principal_id=principal.id, home_id="other-org")
    calls = 0

    async def lookup(*_args, **_kwargs) -> Membership:
        nonlocal calls
        calls += 1
        return (
            Membership()
            if live == "failed"
            else Membership(is_member=False)
            if live is False
            else Membership(is_member=True, role_ids=live)
        )

    evidence = await resolve_asking_person(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="room",
        user_id="person",
        event_role_ids=event,
        resolver=CachedMembershipResolver(lookup) if live is not None else None,
        mode="on",
        internal_role_ids=("internal",),
    )
    assert (evidence.person, evidence.verified_membership, evidence.source) == (
        expected,
        verified,
        source,
    )
    assert calls == fetches


async def test_unknown_requester_keeps_the_room_answer_unless_roles_can_choose_an_agent(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    context = ScopeContext(
        tenant_id=tenant.id,
        platform="discord",
        channel_id="room",
        requester_present=True,
    )
    config = await resolve(
        db_session,
        context=context,
        default=DeploymentDefault(agent_name="deployment-agent"),
    )
    assert config.agent_name == "deployment-agent"
    assert config.answer_reason is None
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy.model_validate(
            from_yaml_spaces(
                {
                    "outside": {
                        "rooms": ["720000000000000001"],
                        "guest_roles": ["710000000000000001"],
                        "agent": "outside-agent",
                    }
                }
            )
        ),
    )
    db_session.add(
        FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli")
    )
    await db_session.flush()
    config = await resolve(
        db_session, context=context, default=DeploymentDefault(agent_name="deployment-agent")
    )
    assert config.agent_name is None
    assert config.answer_reason == "not_known"


async def test_requester_reader_gets_roles_and_outside_standing(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000001")
    role = "710000000000000001"
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(internal_role_ids=("710000000000000002",)),
    )
    db_session.add(
        FeatureValue(
            tenant_id=tenant.id,
            tier="workspace",
            key="audience_hold",
            value="on",
            surface="cli",
        )
    )
    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id="person-a",
        is_admin=False,
        role_ids=(role,),
        now=datetime.now(UTC),
    )
    await db_session.commit()
    assert (
        await resolve_asking_person(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            channel_id="room",
            user_id="person-a",
        )
    ).person == Person(False, frozenset({role}))
