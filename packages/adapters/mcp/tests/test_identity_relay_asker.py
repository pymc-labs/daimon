"""The relay signs `asker: internal` only while a person's own turn runs (or their agent
chat), for a person who holds an internal role when the call is signed, under the same room
facts bound as Daimon's own team-room decision. Every other signing path carries no claim,
with each claim setting on or off."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Awaitable, Callable
from typing import Literal

import pytest
from daimon.core.lead_intake_execution import lane_grant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import RelayBinding
from daimon.core.member_reloads import MemberState
from daimon.core.stores import audience_facts as facts_store
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.stores.workspace_members import (
    clear_platform_lists,
    forget_role_ids,
    replace_members,
)
from daimon.testing.factories import make_platform_principal, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    OWNER,
    SERVER,
    _agent_chat,
    _chat_session,
    _colleague,
    _dm_fire,
    _owner,
    _Person,
    _person,
    _token,
)
from .test_identity_relay_room import (
    BY_MARK,
    TEAM,
    _claims_of,
    _facts,
    _internal_role,
    _member,
    _routine_claims,
    _signed,
    _sql,
)
from .test_identity_relay_wake import _continuation, _dm_report, _report_world
from .test_identity_relay_workflow import _person as _world_person
from .test_identity_relay_workflow import _running

#: Every claim setting, off and on.
SWITCHES = {
    "none": SERVER,
    "wake": SERVER.model_copy(update={"wake_claims": True}),
    "routine": SERVER.model_copy(update={"routine_claims": True}),
    "dm-routine": SERVER.model_copy(update={"routine_claims": True, "dm_routine_claims": True}),
    "all": SERVER.model_copy(
        update={
            "wake_claims": True, "routine_claims": True, "dm_routine_claims": True,
            "agent_chat_claims": True,
        }
    ),
}  # fmt: skip
ME = "discord:user-1"
_Sub = str | None


async def _internal(
    factory: async_sessionmaker[AsyncSession], person: _Person, *, user: str = "user-1"
) -> None:
    """`user` holds the server's internal role, and the server's room facts are current."""
    await _internal_role(factory, person)
    await _member(factory, person, ("900",), user=user)
    await _facts(factory, person, {"chan-1": TEAM, "thr-1": TEAM})


async def _dm_turn(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    """The person's own live turn in their DM with the bot."""
    token, _ = await _chat_session(factory, person, "dm:user-1", dm=True)
    await _sql(factory, "UPDATE turn_origins SET platform_channel_id = 'dm-1'")
    return token


async def _seen(
    factory: async_sessionmaker[AsyncSession], token: str
) -> dict[str, tuple[_Sub, _Sub, _Sub]]:
    """(sub, room, asker) as each setting signs the call."""
    seen: dict[str, tuple[_Sub, _Sub, _Sub]] = {}
    for name, server in SWITCHES.items():
        claims, _ = await _signed(factory, token, server)
        seen[name] = _triple(claims)
    return seen


def _triple(claims: dict[str, object]) -> tuple[_Sub, _Sub, _Sub]:
    def text(key: str) -> _Sub:
        value = claims.get(key)
        return value if isinstance(value, str) else None

    return text("sub"), text("room"), text("asker")


def _every(sub: _Sub, room: _Sub, asker: _Sub) -> dict[str, tuple[_Sub, _Sub, _Sub]]:
    return dict.fromkeys(SWITCHES, (sub, room, asker))


async def _helper_in_dm(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    """A helper's turn in the asker's DM, found through its own session's thread."""
    token = await _dm_turn(factory, person)
    await _sql(
        factory, "UPDATE turn_origins SET helper_of = :p, helper_key = 'dm:user-1'", p=uuid.uuid4()
    )
    return token


async def _handoff_in_dm(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    """A continuation running in the person's existing DM, with no message."""
    token = await _continuation(factory, person, reason="task_handoff", thread="dm:user-1")
    await _sql(factory, "UPDATE turn_origins SET platform_channel_id = 'dm-1'")
    return token


async def _timer_in_thread(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    return await _continuation(factory, person, reason="timer")


async def _channel_turn(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    token, _ = await _chat_session(factory, person, "chan-1")
    return token


async def _turn_with_no_message(factory: async_sessionmaker[AsyncSession], person: _Person) -> str:
    token = await _dm_turn(factory, person)
    await _sql(factory, "UPDATE turn_origins SET human_invocation = false")
    return token


_Build = Callable[[async_sessionmaker[AsyncSession], _Person], Awaitable[str]]
#: Each signing path of a turn the relay finds, and what each setting signs for it.
PATHS: dict[str, tuple[_Build, dict[str, tuple[_Sub, _Sub, _Sub]]]] = {
    "person-dm": (_dm_turn, _every(ME, "dm", "internal")),
    "person-channel": (_channel_turn, _every(ME, "team", "internal")),
    "unattended-turn-in-dm": (_turn_with_no_message, _every(ME, "dm", None)),
    "helper-in-dm": (_helper_in_dm, _every(ME, "dm", None)),
    "handoff-in-dm": (_handoff_in_dm, _every(ME, "dm", None)),
    "timer-in-thread": (
        _timer_in_thread,
        {**_every(ME, "team", None), "wake": (None, "team", None), "all": (None, "team", None)},
    ),
}


@pytest.mark.parametrize("path", PATHS)
async def test_each_turn_path_signs_asker_only_for_a_person_asking_live(
    db_session_factory: async_sessionmaker[AsyncSession], path: str
) -> None:
    """With `room: dm` the `sub` is the DM's own person, under every setting; the claim
    follows the turn, never which other claims a server signs."""
    build, expected = PATHS[path]
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)
    assert await _seen(db_session_factory, await build(db_session_factory, person)) == expected


async def test_a_watch_report_in_the_owners_dm_carries_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)
    token = await _dm_report(db_session_factory, person)
    _report_world(monkeypatch, delivery="dm", session="sess_g-dm")
    assert await _seen(db_session_factory, token) == {
        **_every(ME, None, None),
        "all": (ME, "dm", None),  # the report's own DM, `555`, opened for its owner
    }


async def test_a_dm_routine_carries_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    owner = await _owner(db_session_factory)
    await _internal(db_session_factory, owner, user=OWNER)
    _, token, _ = await _dm_fire(db_session_factory, owner)
    me = f"discord:{OWNER}"
    assert await _seen(db_session_factory, token) == {
        **_every(me, None, None),
        "dm-routine": (me, "dm", None),
        "all": (me, "dm", None),
    }


async def test_a_private_workflow_step_carries_no_claim(db_session: AsyncSession) -> None:
    world, run_id, lane = await _running(db_session, {"memory": "personal"})
    person = _world_person(world)
    await _internal(world.sm, person, user=OWNER)
    step = RelayBinding(
        "helper", workflow_run_id=run_id, execution=lane_grant(run_id, lane), owner=OWNER,
        dm_channel="777",
    )  # fmt: skip
    me = f"discord:{OWNER}"
    assert await _seen(world.sm, await _token(world.sm, person, step)) == {
        **_every(None, None, None),
        "dm-routine": (me, "dm", None),
        "all": (me, "dm", None),
    }


async def test_calls_with_no_person_asking_carry_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Headless, a foreign sender, a channel routine: no `sub`, so no claim, in any setting."""
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)
    headless = await _token(db_session_factory, person, RelayBinding("Agent A"))
    foreign, _ = await _chat_session(db_session_factory, person, "chan-2", foreign=True)
    for token in (headless, foreign):
        assert await _seen(db_session_factory, token) == _every(None, None, None)
    _, routine = await _routine_claims(
        db_session_factory, person, {"destination_kind": "channel", "destination_id": "chan-1"}
    )
    assert routine["routine"] and not {"sub", "asker"} & routine.keys()


async def test_an_agent_chat_driver_carries_the_claim_only_where_they_are_signed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)
    token = await _agent_chat(db_session_factory, person, signed_in=True)
    assert await _seen(db_session_factory, token) == {
        **_every(None, None, None),
        "all": (ME, None, "internal"),
    }


# The person and the facts, read when the call is signed


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_the_mode_changes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], mode: str
) -> None:
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)
    async with db_session_factory() as db, db.begin():
        await set_feature_value(
            db, tenant_id=person.tenant_id, target=FeatureTarget("workspace"),
            key="audience_hold", value=mode, set_by=None, surface="chat",
        )  # fmt: skip
    claims, _ = await _signed(
        db_session_factory, await _dm_turn(db_session_factory, person), SERVER
    )
    assert claims["asker"] == "internal"


@pytest.mark.parametrize(
    ("roles", "policy"),
    [(("7",), True), (None, True), (("900",), False)],
    ids=["no-internal-role", "not-listed", "no-internal-roles-named"],
)
async def test_anyone_else_is_named_with_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
    roles: tuple[str, ...] | None,
    policy: bool,
) -> None:
    person = await _person(db_session_factory)
    if policy:
        await _internal_role(db_session_factory, person)
    if roles is not None:
        await _member(db_session_factory, person, roles)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    claims, _ = await _signed(
        db_session_factory, await _dm_turn(db_session_factory, person), SERVER
    )
    assert (claims["sub"], claims["room"]) == (ME, "dm") and "asker" not in claims


async def _asker(factory: async_sessionmaker[AsyncSession], token: str) -> object:
    claims, _ = await _signed(factory, token, SERVER)
    return claims.get("asker")


async def test_the_claim_follows_the_role_and_the_facts_on_every_call(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The room facts bound the role read as they bound Daimon's own team-room decision: a
    gateway disconnect retires them, a crashed bot lets them lapse, a lost members intent
    marks every server unknown; a new publish brings the claim back."""
    factory = db_session_factory
    person = await _person(factory)
    await _internal_role(factory, person)
    await _member(factory, person, ("900",))
    token = await _dm_turn(factory, person)
    assert await _asker(factory, token) is None, "no facts ever published"
    await _facts(factory, person, {"chan-1": TEAM})
    assert await _asker(factory, token) == "internal"
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        await facts_store.retire_facts(db, tenant_id=person.tenant_id, now=now)
    assert await _asker(factory, token) is None, "gateway disconnect"
    await _facts(factory, person, {"chan-1": TEAM})
    assert await _asker(factory, token) == "internal", "recovered"
    await _facts(factory, person, {"chan-1": TEAM}, fresh=dt.timedelta(seconds=-1))
    assert await _asker(factory, token) is None, "lapsed: nobody renews"
    await _facts(factory, person, {"chan-1": TEAM})
    async with factory() as db, db.begin():
        await clear_platform_lists(db, platform="discord")
        await facts_store.mark_all_unknown(db, now=now)
    assert await _asker(factory, token) is None, "members intent lost"
    await _member(factory, person, ("900",))
    await _facts(factory, person, {"chan-1": TEAM})
    assert await _asker(factory, token) == "internal"
    await _member(factory, person, ())
    assert await _asker(factory, token) is None, "role lost: the next call"


async def test_a_member_reload_that_has_not_landed_gives_no_claim_and_no_mark(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reload makes stored roles unknown (`forget_role_ids`) until the whole list lands:
    with the room facts current, neither `asker` nor Daimon's own marked-room rule trusts a
    role stored before it."""
    factory = db_session_factory
    person = await _person(factory)
    await _internal_role(factory, person)
    await _member(factory, person, ("900",))
    await _facts(factory, person, {"chan-1": BY_MARK})
    monkeypatch.setattr("daimon.core.signed_room.read_audience_mode", _on)
    dm = await _dm_turn(factory, person)
    room, _ = await _chat_session(factory, person, "chan-1")
    assert await _asker(factory, dm) == "internal"
    assert (await _signed(factory, room, SERVER))[0]["room"] == "team"
    async with factory() as db, db.begin():
        await forget_role_ids(db, tenant_ids=[person.tenant_id])
    assert await _asker(factory, dm) is None, "reloading, or the reload failed"
    assert (await _signed(factory, room, SERVER))[0]["room"] == "contained", "no mark either"
    async with factory() as db, db.begin():
        await replace_members(
            db, tenant_id=person.tenant_id, workspace_name="Guild", now=dt.datetime.now(dt.UTC),
            members={"user-1": MemberState(is_admin=False, role_ids=("900",))},
        )  # fmt: skip
    assert await _asker(factory, dm) == "internal", "the list landed"
    assert (await _signed(factory, room, SERVER))[0]["room"] == "team"


async def _on(*_args: object, **_kwargs: object) -> str:
    return "on"


async def test_a_failed_read_signs_no_claim_and_the_call_still_runs(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    person = await _person(db_session_factory)
    await _internal(db_session_factory, person)

    async def fails(*_args: object, **_kwargs: object) -> str:
        raise RuntimeError("down")

    monkeypatch.setattr("daimon.core.signed_room.person_standing", fails)
    claims, _ = await _signed(
        db_session_factory, await _dm_turn(db_session_factory, person), SERVER
    )
    assert claims["sub"] == ME and "asker" not in claims


async def test_two_people_in_one_thread_each_get_their_own_standing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first = await _person(db_session_factory)
    second = await _colleague(db_session_factory, first)
    await _internal(db_session_factory, first)
    await _member(db_session_factory, first, ("7",), user="user-2")
    token_1, _ = await _chat_session(db_session_factory, first, "thr-1", grant="g-1")
    token_2, _ = await _chat_session(db_session_factory, second, "thr-1", grant="g-2")
    one, _ = await _signed(db_session_factory, token_1, SERVER)
    two, _ = await _signed(db_session_factory, token_2, SERVER)
    assert (one["sub"], one["asker"]) == (ME, "internal")
    assert two["sub"] == "discord:user-2" and "asker" not in two


@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_slack_and_teams_turns_carry_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession], platform: Literal["slack", "teams"]
) -> None:
    """They have no internal roles (a Discord-only setting) and no room facts."""
    now, mapping = dt.datetime.now(dt.UTC), uuid.uuid4()
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db, platform=platform, workspace_id="ws-1")
        principal = await make_platform_principal(
            db, platform=platform, external_id="user-1", tenant=tenant
        )
        await create_thread_session(
            db, id=mapping, tenant_id=tenant.id, platform=platform, thread_id="C1",
            account_id=principal.account_id, ma_session_id="sess_c1", ma_agent_id="agent_a",
        )  # fmt: skip
        origin = await create_origin(
            db, tenant_id=tenant.id, account_id=principal.account_id, platform=platform,
            parent_channel_id="C1", thread_id="C1", responder_ma_agent_id="agent_a",
            responder_name="Helper", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + dt.timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, platform_channel_id="C1", platform_message_id="m-1",
        )  # fmt: skip
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id=None, human_invocation=True
        )
    agent = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_a")
    person = _Person(tenant.id, principal.account_id, agent)
    await _member(db_session_factory, person, ("900",))
    claims = await _claims_of(
        db_session_factory,
        await _token(db_session_factory, person, RelayBinding("Agent A", mapping)),
        SERVER,
    )
    assert claims["sub"] == f"{platform}:user-1" and "asker" not in claims
