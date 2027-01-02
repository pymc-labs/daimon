"""The agent for a request follows the asker and the place."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, get_args
from uuid import uuid4

import pytest
from daimon.core._models import ChannelConfig, FeatureValue, TenantConfig
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.dm_debounce import DmAnswerIdentity, current_dm_answer_name
from daimon.core.mcp_hold import hold_key
from daimon.core.scope import DeploymentDefault, ScopeContext
from daimon.core.spaces import SpaceSpec, from_yaml_spaces
from daimon.core.stores.answering import current_answer_name, resolve_asking_person
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.admission import require_known_answer
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import _REFUSALS
from daimon.core.turn.origin_now import credential_hold, origin_now
from daimon.core.turn_hold import TurnHold
from daimon.core.who_answers import (
    NO_HOLD,
    Answers,
    HoldRecord,
    NoAnswer,
    NoAnswerReason,
    Origin,
    Person,
    Place,
    Setup,
    hold_record,
    may_carry,
    who_answers,
)
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession


def test_every_no_answer_reason_has_a_turn_outcome() -> None:
    for reason in get_args(NoAnswerReason):
        if reason == "no_agent":
            require_known_answer(reason)
            continue
        with pytest.raises(AdmissionDenied) as denied:
            require_known_answer(reason)
        assert denied.value.reason == (
            "membership_unavailable" if reason == "not_known" else reason
        )
        assert denied.value.reason in _REFUSALS
    assert _REFUSALS["several_agents"].title == (
        "Daimon can't tell which agent should answer you here."
    )
    assert _REFUSALS["several_agents"].next_step == (
        "Ask an admin of this server to check your roles."
    )
    for reason in ("not_their_space", "no_private_agent", "outside_private_place"):
        assert _REFUSALS[reason].title == "Daimon isn't available to you here."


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
                SpaceSpec("one", guest_roles=("outside",), agent="Support"),
                SpaceSpec("two", guest_roles=("outside",), agent="support"),
            ),
            Answers("Support", 1),
        ),
        (
            Place("room", "discord", "room-a"),
            Person(False, frozenset({"outside"})),
            (
                SpaceSpec("two", guest_roles=("outside",), agent="support"),
                SpaceSpec("one", guest_roles=("outside",), agent="Support"),
            ),
            Answers("Support", 1),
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
        (None, Origin("agent-a", None, NO_HOLD), False),
        (Origin(None, None, NO_HOLD), Origin("agent-a", None, NO_HOLD), False),
        (Origin("agent-a", None, NO_HOLD), Origin("agent-a", None, NO_HOLD), True),
        (Origin("agent-a", "north", NO_HOLD), Origin("agent-a", None, NO_HOLD), True),
        (Origin("agent-a", None, NO_HOLD), Origin("agent-a", "north", NO_HOLD), True),
        (Origin("agent-a", "north", NO_HOLD), Origin("agent-a", "south", NO_HOLD), False),
        (Origin("agent-a", "north", NO_HOLD), Origin("agent-b", "north", NO_HOLD), False),
        (Origin("agent-a", None, NO_HOLD, False), Origin("agent-a", None, NO_HOLD, True), False),
    ],
)
def test_carried_work_requires_a_recorded_matching_responder_and_known_space_boundary(
    source: Origin | None, now: Origin, allowed: bool
) -> None:
    assert may_carry(source, now) is allowed


_HOLDS = {
    "none": None,
    "member": TurnHold("discord", "room", False),
    "client": TurnHold("discord", "room", True),
    "member in another room": TurnHold("discord", "elsewhere", False),
    "relay": TurnHold("discord", "room", False, relay=True),
}


@pytest.mark.parametrize("now", _HOLDS)
@pytest.mark.parametrize("source", [*_HOLDS, "not recorded"])
def test_carried_work_stays_under_the_hold_it_was_made_under(source: str, now: str) -> None:
    def origin(name: str) -> Origin:
        recorded = None if name == "not recorded" else hold_record(hold_key(_HOLDS[name]))
        return Origin("agent-a", "north", recorded)

    assert may_carry(origin(source), origin(now)) is (source == now)
    if source == "not recorded":
        assert not may_carry(origin(source), origin(source)), "an unknown hold matches nothing"


_ANY_HOLD = _HOLDS["client"]


@pytest.mark.parametrize(
    ("profile", "chosen_by", "shared", "expected"),
    [
        (None, None, False, _ANY_HOLD),
        ("openai.persistent_workspace", "channel", False, _ANY_HOLD),
        ("gemini.inline_reuse", "channel", False, _ANY_HOLD),
        ("selfhosted.loop", "channel", False, _ANY_HOLD),
        # A shared thread: only where each asker brings a credential is there a hold.
        (None, None, True, None),
        ("anthropic.managed_agents", "agent", True, None),
        ("openai.persistent_workspace", "channel", True, None),
        ("openai.persistent_workspace", "agent", True, _ANY_HOLD),
        ("gemini.inline_reuse", "channel", True, None),
        ("selfhosted.loop", "channel", True, _ANY_HOLD),
        ("selfhosted.loop", "agent", True, _ANY_HOLD),
    ],
)
def test_a_turns_origin_names_the_hold_of_the_credential_it_is_given(
    profile: str | None, chosen_by: str | None, shared: bool, expected: TurnHold | None
) -> None:
    admission: Any = SimpleNamespace(
        agent=SimpleNamespace(id="agent-a"),
        hold=_ANY_HOLD,
        shared_owner=uuid4() if shared else None,
        backend_revision=None if profile is None else SimpleNamespace(profile=profile),
        backend_revision_origin=chosen_by,
    )
    assert credential_hold(admission) == expected
    recorded = NO_HOLD if expected is None else "discord:room:client"
    assert origin_now(admission, "north") == Origin("agent-a", "north", HoldRecord(recorded))


async def test_applied_space_routes_an_outside_person_in_a_room_and_thread(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="700000000000000001")
    room, role = "720000000000000001", "710000000000000001"
    db_session.add(ChannelConfig(tenant_id=tenant.id, channel_id=room, agent_name="room-agent"))
    db_session.add(TenantConfig(tenant_id=tenant.id, agent_name="workspace-agent"))
    await seed_access_policy(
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
        assert config.answer_source == "space"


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
    assert config.answer_source == "place"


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


@pytest.mark.parametrize(
    ("platform", "channel_id"),
    [("slack", "D12345"), ("teams", "a:personal-chat")],
)
async def test_unbound_private_steering_uses_the_default_without_a_member_row(
    db_session: AsyncSession, db_session_factory, platform: str, channel_id: str
) -> None:
    tenant = await make_tenant(db_session, platform=platform, workspace_id=f"{platform}-workspace")
    await db_session.commit()
    assert (
        await current_answer_name(
            db_session_factory,
            tenant_id=tenant.id,
            platform=platform,
            channel_id=channel_id,
            thread_id=None,
            user_id="unmirrored-member",
            default=DeploymentDefault(agent_name="default-agent"),
        )
        == "default-agent"
    )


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
    identity = DmAnswerIdentity(tenant.id, "discord", "dm:account", "dm:account", "private-agent")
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
    ("event", "mirror", "expected", "source"),
    [
        (
            ("guest",),
            ("internal",),
            Person(False, frozenset({"guest"})),
            "event",
        ),
        (None, ("guest",), Person(False, frozenset({"guest"})), "mirror"),
        (
            ("internal", "guest"),
            None,
            Person(True, frozenset({"internal", "guest"})),
            "event",
        ),
        ((), ("guest",), Person(False, frozenset()), "event"),
        (None, None, Person(None, None), "unknown"),
    ],
)
async def test_one_person_reader_uses_given_roles_then_mirror_without_resolving(
    db_session: AsyncSession, event, mirror, expected, source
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
    evidence = await resolve_asking_person(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="room",
        user_id="person",
        event_role_ids=event,
        mode="on",
        internal_role_ids=("internal",),
    )
    assert (evidence.person, evidence.source) == (expected, source)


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
    await seed_access_policy(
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
    await seed_access_policy(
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
