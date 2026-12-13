"""The signed `room` claim: a room's kind from its facts, and only on Discord with a channel;
at On, the Spaces answer for the call's place."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import uuid
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
import structlog
from daimon.core import place_audience
from daimon.core.audience_facts import UNKNOWN_FACTS, RoomFacts
from daimon.core.call_place import CallPlace
from daimon.core.features import snapshot
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.mcp_identity import TurnPlace, caller_claims
from daimon.core.signed_room import SignedRoom, dm_room, room_of, routine_room, turn_room
from daimon.core.space_reads import Switch
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_space_reads import (
    ANA_D,
    BEN_D,
    CORE_ROOM,
    GENERAL,
    OPS_ROOM,
    _Named,
    named,  # noqa: F401  # pyright: ignore[reportUnusedImport]  # the named Spaces' world
)

NOW = dt.datetime(2026, 11, 26, 12, 0, tzinfo=dt.UTC)


@pytest.mark.parametrize(
    ("facts", "room"),
    [
        (RoomFacts(contained=False, narrow=False), "team"),
        (RoomFacts(contained=False, narrow=True), "narrow"),
        (RoomFacts(contained=True, narrow=False), "contained"),
        (RoomFacts(contained=True, narrow=True), "contained"),
        (UNKNOWN_FACTS, "contained"),
        (RoomFacts(contained=False, narrow=False, team_by_mark=True), "team_by_mark"),
        (RoomFacts(contained=False, narrow=True, team_by_mark=True), "team_by_mark"),
        (RoomFacts(contained=True, narrow=False, team_by_mark=True), "contained"),
        (RoomFacts(contained=False, narrow=False, known=False, team_by_mark=True), "contained"),
    ],
)
def test_room_of_puts_contained_and_unknown_first(facts: RoomFacts, room: str) -> None:
    assert room_of(facts) == room


async def test_a_turn_off_discord_has_no_room() -> None:
    origin = TurnOriginRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), account_id=uuid.uuid4(), platform="slack",
        parent_channel_id="C1", thread_id="C1", responder_ma_agent_id="agent_a",
        responder_name="Helper", configuration_target_ma_agent_id=None,
        configuration_target_name=None, role=Role.USER, created_at=NOW, expires_at=NOW,
    )  # fmt: skip
    # No database is reached: the sessionmaker would fail if it were called.
    off = Switch(False)
    found = await turn_room(None, origin, person="2", now=NOW, switch=off, held=None)  # pyright: ignore[reportArgumentType]
    assert found is None


def test_a_room_is_signed_only_with_a_channel() -> None:
    def claims(place: TurnPlace | None, room: SignedRoom = "team") -> dict[str, str | int]:
        return caller_claims(
            issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
            platform="discord", workspace_id="1", platform_user_id="2", agent_name="Helper",
            place=place, room=room,
        ).payload(now=NOW)  # fmt: skip

    assert claims(TurnPlace("3", "4"))["room"] == "team", "a place names its room"
    assert "room" not in claims(None), "no place, no room"
    assert "room" not in claims(TurnPlace(None, None)), "no channel, no room"
    marked = claims(TurnPlace("3", "4"), "team_by_mark")
    assert (marked["room"], marked["room_by"]) == ("team", "mark"), "a mark signs as team"
    others: tuple[SignedRoom, ...] = ("team", "narrow", "contained", "dm")
    for room in others:
        assert "room_by" not in claims(TurnPlace("3", "4"), room), room
    assert not {"room", "room_by"} & set(claims(None, "team_by_mark")), "no channel, neither"
    assert not {"room", "room_by"} & set(claims(TurnPlace(None, None), "team_by_mark"))


@pytest.mark.parametrize(
    ("place", "room", "routine"),
    [
        (TurnPlace("3", None), None, "r-1"),
        (TurnPlace("3", "4"), "dm", "r-1"),
        (None, "team", "r-1"),
        (TurnPlace("3", None), "team", ""),
        (TurnPlace("3", None), "team", "r" * 81),
    ],
    ids=["no-room", "dm-message", "no-channel", "blank", "too-long"],
)
def test_a_routine_claim_is_never_signed_without_its_room(
    place: TurnPlace | None, room: SignedRoom | None, routine: str
) -> None:
    with pytest.raises(ValueError):
        caller_claims(
            issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
            platform="discord", workspace_id="1", platform_user_id="2", agent_name="Helper",
            place=place, room=room, routine=routine,
        )  # fmt: skip


def test_a_routine_claim_names_no_person_even_when_its_credential_does() -> None:
    claims = caller_claims(
        issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
        platform="discord", workspace_id="1", platform_user_id="2", agent_name="Helper",
        place=TurnPlace("3", "4"), room="team", routine="r-1",
    ).payload(now=NOW)  # fmt: skip
    assert (claims["routine"], claims["channel"], claims["room"]) == ("r-1", "3", "team")
    assert not {"sub", "msg"} & set(claims), "the owner's account is not the asker"


def _wake(place: TurnPlace | None, room: SignedRoom | None, wake: str, routine: str | None = None):
    return caller_claims(
        issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
        platform="discord", workspace_id="1", platform_user_id="2", agent_name="Helper",
        place=place, room=room, routine=routine, wake=wake,  # pyright: ignore[reportArgumentType]
    )  # fmt: skip


@pytest.mark.parametrize(
    ("place", "room", "wake", "routine"),
    [
        (TurnPlace("3", None), "team", "timer", "r-1"),
        (TurnPlace("3", "4"), "team", "turn", "r-1"),
        (TurnPlace("3", None), "team", "routine", None),
        (TurnPlace("3", None), "team", "", None),
        (TurnPlace("3", None), "team", "turn", None),
        (None, None, "turn", None),
        (TurnPlace("3", "4"), "team", "timer", None),
        (TurnPlace("3", None), None, "timer", None),
        (TurnPlace("3", None), "dm", "timer", None),
        (None, "team", "timer", None),
    ],
    ids=[
        "with-routine", "turn-with-routine", "unknown", "blank", "turn-without-msg",
        "turn-without-place", "reason-with-msg", "reason-without-room", "reason-in-dm",
        "reason-without-channel",
    ],
)  # fmt: skip
def test_a_wake_claim_is_refused_in_any_mix_a_server_would_refuse(
    place: TurnPlace | None, room: SignedRoom | None, wake: str, routine: str | None
) -> None:
    with pytest.raises(ValueError):
        _wake(place, room, wake, routine)


def test_a_turn_wake_keeps_the_person_and_a_continuation_wake_names_none() -> None:
    turn = _wake(TurnPlace("3", "4"), "team", "turn").payload(now=NOW)
    assert (turn["wake"], turn["sub"], turn["msg"]) == ("turn", "discord:2", "4")
    reason = _wake(TurnPlace("3", None), "narrow", "watch_report").payload(now=NOW)
    assert (reason["wake"], reason["channel"], reason["room"]) == ("watch_report", "3", "narrow")
    assert not {"sub", "msg", "routine"} & set(reason), "the requester's account is not the asker"


# ---- At On: the Spaces answer for the call's place ---------------------------------------------

ON, OFF = Switch(True), Switch(False)
#: A Discord member with no role of any Space.
NOBODY_D = "750000000000000007"


def _turn(world: _Named, *, dm: bool, asker: str = ANA_D, room: str = CORE_ROOM) -> Any:
    return SimpleNamespace(
        tenant_id=world.tenant, platform="discord", account_id=world.ana,
        parent_channel_id="770000000000000001" if dm else room,
        thread_id=f"dm:{asker}" if dm else room, public_thread=False, own_dm_reach=False,
        attended=True,
    )  # fmt: skip


async def test_at_on_the_claim_is_the_place_decision_s_and_names_no_space_it_would_not_open(
    named: _Named,  # noqa: F811  # the fixture imported above
) -> None:
    """A named Space's room signs it; any other room, an outsider in the room, a DM of a
    person holding no Space's member role, a hold the person cannot read, an unknown place
    and stale facts sign `contained`. Off, the same calls sign today's claim."""
    sm, now = named.sessions, dt.datetime.now(dt.UTC)

    async def turn(origin: Any, asker: str, held: str | None = None, *, switch: Switch = ON):
        return await turn_room(sm, origin, person=asker, now=now, switch=switch, held=held)

    assert await turn(_turn(named, dm=False), ANA_D) == "team", "a member in the Space's room"
    assert await turn(_turn(named, dm=False), BEN_D) == "contained", "an outsider in it"
    assert await turn(_turn(named, dm=False, room=GENERAL), ANA_D) == "contained", "another room"
    assert await turn(_turn(named, dm=True), ANA_D) == "dm", "a member's own DM"
    nobody = _turn(named, dm=True, asker=NOBODY_D)
    assert await turn(nobody, NOBODY_D) == "contained", "a DM of nobody's member"
    assert await turn(nobody, NOBODY_D, switch=OFF) == "dm", "Off: today's DM"
    assert await turn(_turn(named, dm=True), ANA_D, CORE_ROOM) == "team", "held to her room"
    assert await turn(_turn(named, dm=True), ANA_D, OPS_ROOM) == "contained", "held elsewhere"
    later = now + dt.timedelta(hours=2)
    stale = await turn_room(
        sm, _turn(named, dm=False), person=ANA_D, now=later, switch=ON, held=None
    )
    assert stale == "contained", "facts gone stale"

    ops = CallPlace(named.tenant, "routine", "discord", "channel", None, BEN_D, OPS_ROOM)
    destination = {"place_type": "channel", "channel_id": OPS_ROOM, "parent_channel_id": None}

    async def routine(at: CallPlace, platform: str = "discord") -> object:
        return await routine_room(
            sm, tenant_id=named.tenant, platform=platform, destination=destination,
            person=None, now=now, switch=ON, at=at,
        )  # fmt: skip

    assert await routine(ops) == (OPS_ROOM, "team"), "a routine in its owner's Space room"
    assert await routine(replace(ops, asker_user_id=ANA_D)) == (OPS_ROOM, "contained")
    slack = replace(ops, platform="slack", asker_user_id="U1")
    assert await routine(slack, "slack") == (OPS_ROOM, "contained"), "a room with no facts"
    unknown = CallPlace.unknown(named.tenant, "discord")
    assert await routine(unknown) == (OPS_ROOM, "contained"), "a place not established"

    own = CallPlace(named.tenant, "run", "discord", "dm", named.ben, BEN_D, None)
    assert await dm_room(sm, own, switch=ON, now=now) == "dm"
    assert await dm_room(sm, replace(own, asker_user_id=NOBODY_D), switch=ON, now=now) == (
        "contained"
    )
    assert await dm_room(sm, replace(own, asker_user_id=NOBODY_D), switch=OFF, now=now) == "dm"


async def test_at_on_an_unreadable_answer_names_no_space(
    named: _Named,  # noqa: F811  # the fixture imported above
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def broken(*_: object, **__: object) -> None:
        raise RuntimeError("down")

    monkeypatch.setattr(place_audience, "place_facts", broken)
    now = dt.datetime.now(dt.UTC)
    origin = _turn(named, dm=True)
    found = await turn_room(named.sessions, origin, person=ANA_D, now=now, switch=ON, held=None)
    assert found == "contained"


async def test_a_switch_that_cannot_be_read_is_neither_on_nor_off_and_signs_contained() -> None:
    """Rule reads take a failed switch read as Off; the room claim takes it as `contained`."""

    async def failed() -> None:
        return None

    unreadable = Switch(None, failed)
    assert (await unreadable.state(), await unreadable.on()) == ("unreadable", False)
    assert (await Switch(False).state(), await Switch(True).state()) == ("off", "on")
    origin: Any = SimpleNamespace(
        tenant_id=uuid.uuid4(), platform="discord", account_id=uuid.uuid4(),
        parent_channel_id="770000000000000001", thread_id=f"dm:{ANA_D}", public_thread=False,
        own_dm_reach=False, attended=True,
    )  # fmt: skip
    # No database is reached: the sessionmaker would fail if it were called.
    no_db: Any = None
    found = await turn_room(no_db, origin, person=ANA_D, now=NOW, switch=unreadable, held=None)
    assert found == "contained"
    assert (
        await turn_room(no_db, origin, person=ANA_D, now=NOW, switch=Switch(False), held=None)
        == "dm"
    )


def _snapshot(value: str | None) -> FeatureSnapshot:
    found = {} if value is None else {"spaces": ResolvedFeature("spaces", value, "workspace")}
    return FeatureSnapshot(FeaturePlace(uuid.uuid4(), "discord"), 0, found)


async def test_only_a_value_read_is_on_or_off_and_every_missing_one_is_unreadable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each way to hold the switch. No snapshot (a hand-built admission), a snapshot without
    the switch (resolved by a release before it existed), a workspace not found and a read
    that fails give no value: `unreadable`, never On, so the room claim is `contained`, and
    each is logged. Report only is Off."""
    tenant = (await make_tenant(db_session)).id
    await db_session.flush()

    def read(tenant_id: uuid.UUID = tenant, platform: str | None = "discord") -> Switch:
        return Switch.read(db_session_factory, None, tenant_id=tenant_id, platform=platform)

    held = {
        "on": Switch.of(_snapshot("on")),
        "off": Switch.of(_snapshot("off")),
        "report only": Switch.of(_snapshot("shadow")),
        "read, never set": read(),
        "read, the workspace's own platform": read(platform=None),
    }
    with structlog.testing.capture_logs() as logs:
        missing = {
            "no snapshot": Switch.of(None),
            "a snapshot without the switch": Switch.of(_snapshot(None)),
            "unknown": Switch.unknown("a test"),
            "read, no such workspace": read(uuid.uuid4(), None),
        }
        states = {k: (await s.state(), await s.on()) for k, s in missing.items()}
    assert states == dict.fromkeys(missing, ("unreadable", False))
    assert [e["event"] for e in logs] == ["space_reads.switch_unknown"] * len(missing)
    assert {k: await s.state() for k, s in held.items()} == {
        "on": "on",
        "off": "off",
        "report only": "off",
        "read, never set": "off",
        "read, the workspace's own platform": "off",
    }

    real = snapshot.resolve_features

    async def without_the_switch(*args: Any, **kwargs: Any) -> FeatureSnapshot:
        return _snapshot(None)

    async def failing(*args: Any, **kwargs: Any) -> FeatureSnapshot:
        raise OSError("the database is away")

    for fake in (without_the_switch, failing):
        monkeypatch.setattr(snapshot, "resolve_features", fake)
        switch = read()
        assert (await switch.state(), await switch.state()) == ("unreadable", "unreadable")
        assert await switch.value() is None
    monkeypatch.setattr(snapshot, "resolve_features", real)

    no_db: Any = None
    origin: Any = SimpleNamespace(
        tenant_id=tenant, platform="discord", account_id=uuid.uuid4(),
        parent_channel_id="770000000000000001", thread_id=f"dm:{ANA_D}", public_thread=False,
        own_dm_reach=False, attended=True,
    )  # fmt: skip
    slack: Any = SimpleNamespace(
        **{**vars(origin), "platform": "slack", "parent_channel_id": "C01", "thread_id": "1.2"}
    )
    for switch in (Switch.of(None), Switch.of(_snapshot(None))):
        found = await turn_room(no_db, origin, person=ANA_D, now=NOW, switch=switch, held=None)
        assert found == "contained"
        # Off, a Slack call signs no room; with no value, it signs `contained` as well.
        found = await turn_room(no_db, slack, person="U01", now=NOW, switch=switch, held=None)
        assert found == "contained"
    assert (
        await turn_room(no_db, slack, person="U01", now=NOW, switch=Switch(False), held=None)
        is None
    )
