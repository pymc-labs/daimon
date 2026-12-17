"""The relay names the kind of place a turn's answer goes to in the signed `room` claim."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import pickle
import time
import uuid
from types import SimpleNamespace
from typing import Any, cast

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import pytest
import structlog
from daimon.adapters.mcp import identity_relay
from daimon.core import place_decision
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.call_place import CallPlace
from daimon.core.caller import VerifiedCaller
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.config import SignedIdentityServer
from daimon.core.mcp_identity import (
    RelayBinding,
    generate_signing_key,
    routine_destination_key,
    routine_revision,
)
from daimon.core.routine_approval import revision_now
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import audience_facts as audience_facts_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.discord_raw_facts import (
    Channel,
    Member,
    Overwrite,
    RawFacts,
    replace_raw_facts,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import get_routine
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn_hold import TurnHold
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_identity_relay import (
    _LIST,
    OWNER,
    SERVER,
    SLOW,
    _call,
    _chat_session,
    _dm_fire,
    _identity,
    _owner,
    _Person,
    _person,
    _post,
    _relay,
    _routine,
    _start_turn,
    _token,
    _tool_call,
    _Upstream,
)

TEAM = RoomFacts(contained=False, narrow=False)
NARROW = RoomFacts(contained=False, narrow=True)
CONTAINED = RoomFacts(contained=True, narrow=False)


async def _facts(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    rooms: dict[str, RoomFacts | StoredRoom],
    *,
    fresh: dt.timedelta = dt.timedelta(hours=1),
) -> None:
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        await publish_facts(
            db,
            tenant_id=person.tenant_id,
            rooms={k: v if isinstance(v, StoredRoom) else StoredRoom(v) for k, v in rooms.items()},
            now=now,
            fresh_until=now + fresh,
        )


async def _room(
    factory: async_sessionmaker[AsyncSession], token: str, *, calls: int = 1
) -> list[object]:
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key) as client:
        for _ in range(calls):
            await _call(client, token)
    return [_identity(request, key).get("room") for request in upstream.requests]


@pytest.mark.parametrize(
    ("facts", "room"),
    [
        (TEAM, "team"),
        (NARROW, "narrow"),
        (CONTAINED, "contained"),
        (RoomFacts(contained=True, narrow=True), "contained"),
    ],
)
async def test_a_channel_turn_names_its_rooms_kind_contained_first(
    db_session_factory: async_sessionmaker[AsyncSession], facts: RoomFacts, room: str
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    await _facts(db_session_factory, person, {"chan-1": facts})
    assert await _room(db_session_factory, token) == [room], (
        "the room's facts decide its kind, whatever the audience mode; contained wins"
    )


@pytest.fixture
def audience_mode(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The server's `audience_hold` mode as the room's kind reads it; `on` unless changed."""
    mode = ["on"]

    async def read(*_args: object, **_kwargs: object) -> str:
        return mode[0]

    monkeypatch.setattr("daimon.core.signed_room.read_audience_mode", read)
    return mode


BY_MARK = RoomFacts(contained=False, narrow=True, team_by_mark=True)
#: A private thread of a room that is team by mark, as a reconcile stores it.
THREAD = RoomFacts(contained=False, narrow=True)


async def _internal_role(factory: async_sessionmaker[AsyncSession], person: _Person) -> None:
    """Role 900 is the server's internal role. Before `_facts`: a role change retires them."""
    async with factory() as db, db.begin():
        await set_access_policy(
            db,
            tenant_id=person.tenant_id,
            policy=TenantAccessPolicy(internal_role_ids=("900",)),
        )


async def _member(
    factory: async_sessionmaker[AsyncSession], person: _Person, roles: tuple[str, ...], *,
    user: str = "user-1",
) -> None:  # fmt: skip
    """The member list says `user` holds `roles` now."""
    async with factory() as db, db.begin():
        await upsert_member(
            db, tenant_id=person.tenant_id, platform_user_id=user, is_admin=False,
            now=dt.datetime.now(dt.UTC), role_ids=roles,
        )  # fmt: skip


async def _signed_calls(factory: async_sessionmaker[AsyncSession], token: str) -> dict[str, object]:
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key) as client:
        await _call(client, token)
    return _identity(upstream.requests[0], key)


@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_a_room_that_is_team_by_mark_is_contained_unless_the_mode_is_on(
    db_session_factory: async_sessionmaker[AsyncSession], audience_mode: list[str], mode: str
) -> None:
    """Outside mode `on` nobody is held, so a person with no internal role would be named
    as a team member: the mark changes nothing there, for an internal person too."""
    audience_mode[0] = mode
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, ("900",))
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    signed = await _signed_calls(db_session_factory, token)
    assert signed["room"] == "contained" and "room_by" not in signed


async def test_a_room_that_is_team_by_mark_says_so_for_its_own_people_only(
    db_session_factory: async_sessionmaker[AsyncSession], audience_mode: list[str]
) -> None:
    """An admin's mark makes a room with outside people team, also when it is narrow. The
    turn of a person who is not internal there names no person and no room at all."""
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, ("900",))
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    internal, _ = await _chat_session(db_session_factory, person, "chan-1")
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key) as client:
        await _call(client, internal)
        outsider, _ = await _chat_session(db_session_factory, person, "chan-1", foreign=True)
        await _call(client, outsider)
    signed = [_identity(request, key) for request in upstream.requests]
    assert (signed[0]["sub"], signed[0]["room"], signed[0]["room_by"]) == (
        "discord:user-1",
        "team",
        "mark",
    )
    assert not {"sub", "room", "room_by"} & signed[1].keys(), "an outsider is vouched for nowhere"


@pytest.mark.parametrize("roles", [(), ("7",), None], ids=["no-role", "other-role", "not-listed"])
async def test_a_mark_counts_only_for_a_person_who_is_internal_when_the_call_is_signed(
    db_session_factory: async_sessionmaker[AsyncSession],
    audience_mode: list[str],
    roles: tuple[str, ...] | None,
) -> None:
    """A turn admitted in Report only is not held and not marked as an outsider's. When the
    mode is `on` at its next call, the room is read as it was before the mark."""
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    if roles is not None:
        await _member(db_session_factory, person, roles)
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    signed = await _signed_calls(db_session_factory, token)
    assert signed["room"] == "contained" and "room_by" not in signed


async def test_a_person_who_loses_their_internal_role_gets_the_room_as_before_the_mark(
    db_session_factory: async_sessionmaker[AsyncSession], audience_mode: list[str]
) -> None:
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, ("900",))
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    assert await _room(db_session_factory, token) == ["team"]
    await _member(db_session_factory, person, ())
    assert await _room(db_session_factory, token) == ["contained"], (
        "the roles are read again for each call, never taken from the turn's start"
    )


async def test_the_facts_the_mode_and_the_roles_of_a_signed_room_are_of_one_moment(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before: a team room, and a person with no internal role, so contained. After: the
    mark is cleared and the person holds the role, so contained too, as outside people still
    view the room. The facts from before with the roles from after would sign team. The
    change is written on its own connection, as another process writes it."""
    factory = committing_sessionmaker
    person = await _person(factory)
    await _internal_role(factory, person)
    await _member(factory, person, ())
    await _facts(factory, person, {"chan-1": BY_MARK})
    token, _ = await _chat_session(factory, person, "chan-1")
    written: list[bool] = []

    async def between_the_reads(*_args: object, **_kwargs: object) -> str:
        await _facts(factory, person, {"chan-1": CONTAINED})
        await _member(factory, person, ("900",))
        written.append(True)
        return "on"

    monkeypatch.setattr("daimon.core.signed_room.read_audience_mode", between_the_reads)
    with structlog.testing.capture_logs() as logs:
        assert await _room(factory, token) == ["contained"]
    assert written == [True], "the change was committed between the reads"
    assert not [line for line in logs if line["event"] == "signed_room.facts_unreadable"], (
        "contained from the facts and roles of one moment, not from a failed read"
    )


@pytest.mark.parametrize("stored", [True, False], ids=["stored", "no-fact"])
@pytest.mark.parametrize(
    ("mode", "roles", "room"),
    [("shadow", ("900",), "contained"), ("on", (), "contained"), ("on", ("900",), "narrow")],
    ids=["report-only", "not-internal", "internal"],
)
async def test_a_private_thread_of_a_team_room_is_contained_unless_the_mark_counts(
    db_session_factory: async_sessionmaker[AsyncSession],
    audience_mode: list[str],
    monkeypatch: pytest.MonkeyPatch,
    stored: bool,
    mode: str,
    roles: tuple[str, ...],
    room: str,
) -> None:
    """A private thread, and a thread of unknown kind, never takes the mark, but only the
    mark keeps it from being contained. So it is narrow where the mark counts, and
    contained, as before the mark, where it does not."""
    audience_mode[0] = mode
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, roles)
    rooms: dict[str, RoomFacts | StoredRoom] = {"chan-1": BY_MARK}
    if stored:
        rooms["thread-1"] = StoredRoom(THREAD, parent_id="chan-1")
    await _facts(db_session_factory, person, rooms)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    reads: list[object] = []
    read_rows = audience_facts_store.read_channel_rows

    async def counted(*args: Any, **kwargs: Any) -> dict[str, tuple[bool, bool, bool]]:
        reads.append(kwargs["channel_ids"])
        return await read_rows(*args, **kwargs)

    monkeypatch.setattr(audience_facts_store, "read_channel_rows", counted)
    signed = await _signed_calls(db_session_factory, token)
    assert signed["room"] == room and "room_by" not in signed
    assert reads == [["thread-1", "chan-1"]], (
        "the thread's facts and its room's mark come from one read: facts retired between "
        "two reads would say not contained from the first and not marked from the second"
    )


@pytest.mark.parametrize(
    ("roles", "room"), [(("900",), ("team", "mark")), ((), ("contained", None))], ids=str
)
async def test_a_routine_into_a_team_room_signs_the_mark_only_for_an_internal_owner(
    db_session_factory: async_sessionmaker[AsyncSession],
    audience_mode: list[str],
    roles: tuple[str, ...],
    room: tuple[str, str | None],
) -> None:
    """A run is signed for its owner, so the owner's roles now decide, as for a turn."""
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, roles)
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    _, signed = await _routine_claims(
        db_session_factory, person, {"destination_kind": "channel", "destination_id": "chan-1"}
    )
    assert (signed["room"], signed.get("room_by")) == room


@pytest.mark.parametrize(
    ("rooms", "fresh"),
    [({"chan-2": TEAM}, dt.timedelta(hours=1)), ({"chan-1": TEAM}, -dt.timedelta(seconds=1))],
    ids=["no-fact", "lapsed"],
)
async def test_a_room_with_no_fact_or_a_lapsed_one_is_contained(
    db_session_factory: async_sessionmaker[AsyncSession],
    rooms: dict[str, RoomFacts | StoredRoom],
    fresh: dt.timedelta,
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    await _facts(db_session_factory, person, rooms, fresh=fresh)
    assert await _room(db_session_factory, token) == ["contained"], "unknown counts as contained"


@pytest.mark.parametrize(("republished", "room"), [(TEAM, "team"), (CONTAINED, "contained")])
@pytest.mark.parametrize("lands", ["during_the_wait", "before_the_check"])
async def test_a_call_signed_while_the_facts_are_republished_waits_for_the_new_ones(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    republished: RoomFacts,
    room: str,
    lands: str,
) -> None:
    """A change withdrew the server's facts a moment before the call. The room is signed by
    the facts published next: not as contained for the gap, and never by the old ones. A
    publish between the first snapshot and the check for one is read, with no wait."""
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    async with db_session_factory() as db, db.begin():
        await audience_facts_store.retire_facts(
            db, tenant_id=person.tenant_id, now=dt.datetime.now(dt.UTC)
        )
    pauses: list[float] = []

    async def pause(seconds: float) -> None:  # no real sleep: the publish lands here
        pauses.append(seconds)
        if len(pauses) == 1:
            await _facts(db_session_factory, person, {"chan-1": republished})

    monkeypatch.setattr(audience_facts_store, "_pause", pause)
    if lands == "before_the_check":
        real_status = audience_facts_store.read_status

        async def published_first(*args: Any, **kwargs: Any) -> Any:
            await _facts(db_session_factory, person, {"chan-1": republished})
            return await real_status(*args, **kwargs)

        monkeypatch.setattr(audience_facts_store, "read_status", published_first)
    assert await _room(db_session_factory, token) == [room]
    assert len(pauses) == (1 if lands == "during_the_wait" else 0)


@pytest.mark.parametrize(("public", "room"), [(True, "team"), (False, "narrow")])
async def test_a_new_thread_takes_its_parents_kind_only_when_discord_says_it_is_public(
    db_session_factory: async_sessionmaker[AsyncSession], public: bool, room: str
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1")
    async with db_session_factory() as db, db.begin():
        await db.execute(
            text("UPDATE turn_origins SET public_thread = :public WHERE thread_id = 'thread-1'"),
            {"public": public},
        )
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    assert await _room(db_session_factory, token) == [room], (
        "a public thread with no fact yet reads as its parent; any other thread is narrow"
    )


async def test_a_dm_is_named_by_its_channel_type_before_any_room_fact(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "dm:user-1", dm=True)
    async with db_session_factory() as db, db.begin():
        await db.execute(
            text("UPDATE turn_origins SET platform_channel_id = 'dm-channel-1'"),
        )
    assert await _room(db_session_factory, token) == ["dm"], "no fact is needed for a DM"


async def test_a_room_that_turns_narrow_between_two_calls_carries_narrow_on_the_next(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    assert await _room(db_session_factory, token) == ["team"], "an open room"
    await _facts(db_session_factory, person, {"chan-1": NARROW})
    assert await _room(db_session_factory, token) == ["narrow"], "read again for each call"


async def test_a_call_with_no_channel_names_no_room(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    headless = await _token(db_session_factory, person, RelayBinding("Agent A"))
    stale, _ = await _chat_session(db_session_factory, person, "chan-1", turn=False)
    for token in (headless, stale):
        assert await _room(db_session_factory, token) == [None], (
            "a room is named only with the channel the server reads"
        )


# ---- Where Spaces is On: the one Spaces decision -----------------------------------------------

VR = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
#: Discord's own facts of guild-1: `chan-1` is open to the team role, which user-1 holds.
GUILD = RawFacts(
    "guild-1",
    "owner-1",
    {"guild-1": 0, "team-role": VR},
    (Channel("chan-1", 0, None, "general"),),
    (Member("user-1", ("guild-1", "team-role")),),
)
#: guild-1 where role 710, Space `north`'s member role, is held by user-1 and user-2, who
#: both view `chan-1`; in `NARROW_NORTH` user-2 is kept out of it.
NORTH = RawFacts(
    "guild-1",
    "owner-1",
    {"guild-1": 0, "710": VR},
    (Channel("chan-1", 0, None, "general"),),
    (Member("user-1", ("guild-1", "710")), Member("user-2", ("guild-1", "710"))),
)
NARROW_NORTH = dataclasses.replace(
    NORTH, channels=(Channel("chan-1", 0, None, "general", (Overwrite(1, "user-2", 0, VR),)),)
)


async def _spaces(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    switch: str | None,
    *,
    fresh: dt.timedelta = dt.timedelta(hours=1),
    room: RoomFacts = TEAM,
    guild: RawFacts = GUILD,
) -> None:
    """The room facts of `chan-1` (`room`), Discord's own facts of the guild (`guild`), and
    the workspace's `spaces` switch."""
    now = dt.datetime.now(dt.UTC)
    async with factory() as db, db.begin():
        generation = await publish_facts(
            db, tenant_id=person.tenant_id, rooms={"chan-1": StoredRoom(room)}, now=now,
            fresh_until=now + fresh,
        )  # fmt: skip
        await replace_raw_facts(
            db, tenant_id=person.tenant_id, facts=guild, generation=generation, now=now
        )
        if switch is not None:
            await set_feature_value(
                db, tenant_id=person.tenant_id, target=FeatureTarget("workspace"), key="spaces",
                value=switch, set_by=None, surface="cli",
            )  # fmt: skip


async def _dm(
    factory: async_sessionmaker[AsyncSession], person: _Person, held: str | None = None
) -> str:
    """A DM turn, in its DM channel as Discord sends it; with `held`, a credential held to
    that room."""
    token, mapping = await _chat_session(factory, person, "dm:user-1", dm=True)
    async with factory() as db, db.begin():
        await db.execute(
            text(
                "UPDATE turn_origins SET platform_channel_id = 'dm-channel-1'"
                " WHERE thread_id = 'dm:user-1'"
            )
        )
    if held is None:
        return token
    hold = TurnHold("discord", held, client=False)
    return await _token(factory, person, RelayBinding("Agent A", mapping), hold)


@pytest.mark.parametrize(
    ("switch", "place", "fresh", "room"),
    [
        (None, "chan-1", True, "team"),
        ("off", "chan-1", True, "team"),
        ("shadow", "chan-1", True, "team"),
        ("on", "chan-1", True, "team"),
        ("on", "chan-1", False, "contained"),  # facts lapsed: not known for now
        ("on", "chan-2", True, "contained"),  # a room the facts do not hold
        ("on", "dm", True, "dm"),
        ("on", "dm", False, "dm"),  # stale facts: a workspace naming no Space opens a DM anyway
        ("on", "dm held to chan-1", True, "team"),  # decided as from inside the room
        ("on", "dm held to chan-1", False, "contained"),
    ],
)
async def test_a_person_s_own_turn_on_discord_is_signed_from_the_spaces_decision_only_where_on(
    db_session_factory: async_sessionmaker[AsyncSession],
    switch: str | None,
    place: str,
    fresh: bool,
    room: str,
) -> None:
    person = await _person(db_session_factory)
    await _spaces(
        db_session_factory, person, switch,
        fresh=dt.timedelta(hours=1 if fresh else -1),
    )  # fmt: skip
    if place.startswith("dm"):
        token = await _dm(db_session_factory, person, "chan-1" if "held" in place else None)
    else:
        token, _ = await _chat_session(db_session_factory, person, place)
    assert await _room(db_session_factory, token) == [room]


def test_an_operation_is_named_as_the_agent_mounts_it() -> None:
    """The whole tool name, under the relay URL the agent mounts the server at."""
    origin = cast(VerifiedCaller, SimpleNamespace(agent="agent_a"))
    tool = "t" * 70
    call = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool}}
    found = identity_relay._operation(origin, SERVER, "https://d.test/mcp", call)
    listing = identity_relay._operation(origin, SERVER, "https://d.test/mcp", json.loads(_LIST))
    assert found == place_decision.Operation(
        "agent_a", SERVER.name, f"https://d.test/mcp-identity/{SERVER.name}", tool
    )
    assert (listing.tool, listing.listing) == (None, True)


@pytest.mark.parametrize("failure", ["statement timeout", "driver refusal"])
async def test_a_failed_switch_read_signs_a_person_s_discord_room_contained_and_drops_the_mark(
    db_session_factory: async_sessionmaker[AsyncSession],
    audience_mode: list[str],
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """Every read of the switch fails: the database ends a statement of it at the limit, or
    the driver refuses the connection with an error of its own (no primary server during a
    failover). Off is never
    inferred from that: a room, marked or not, and a DM are `contained`, and nothing else of
    the claims changes. The next call reads again and signs as before."""
    person = await _person(db_session_factory)
    await _internal_role(db_session_factory, person)
    await _member(db_session_factory, person, ("900",))
    await _facts(db_session_factory, person, {"chan-1": BY_MARK})
    room, _ = await _chat_session(db_session_factory, person, "chan-1")
    dm = await _dm(db_session_factory, person)
    read = {token: await _signed_calls(db_session_factory, token) for token in (room, dm)}

    async def refused(*_: object) -> bool:
        raise asyncpg.TargetServerAttributeNotMatched("no primary server")

    async def slow(session: AsyncSession, _tenant_id: uuid.UUID) -> bool:
        await session.execute(text("SELECT pg_sleep(1)"))
        return False

    with monkeypatch.context() as failing:
        if failure == "statement timeout":
            failing.setattr(place_decision, "SWITCH_STATEMENT_TIMEOUT_MS", 20)
            failing.setattr(place_decision, "spaces_on", slow)
        else:
            failing.setattr(place_decision, "spaces_on", refused)
        failed = {token: await _signed_calls(db_session_factory, token) for token in (room, dm)}
    again = {token: await _signed_calls(db_session_factory, token) for token in (room, dm)}
    assert (read[room]["room"], read[room]["room_by"], read[dm]["room"]) == ("team", "mark", "dm")
    stable = {"jti", "iat", "exp", "nbf"}
    for token, claims in failed.items():
        before = {k: v for k, v in read[token].items() if k not in stable | {"room", "room_by"}}
        assert claims["room"] == "contained"
        assert {k: v for k, v in claims.items() if k not in stable | {"room"}} == before
        after = {k: v for k, v in again[token].items() if k not in stable}
        assert after == {k: v for k, v in read[token].items() if k not in stable}


@pytest.mark.parametrize(("switch", "room"), [("off", "team"), ("on", "contained")])
async def test_a_turn_no_person_s_message_started_is_decided_where_on(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    switch: str,
    room: str,
) -> None:
    """A turn no person's message started (a continuation on a server that signs no wakes)
    signs its own room from the one decision too: Off keeps today's claim, and where the
    decision's reads fail it is `contained`, never today's room."""
    person = await _person(db_session_factory)
    await _spaces(db_session_factory, person, switch)
    token, _ = await _chat_session(db_session_factory, person, "chan-1", human=False)

    async def refused(*_: object) -> bool:
        raise asyncpg.TargetServerAttributeNotMatched("no primary server")

    if switch == "on":
        monkeypatch.setattr(place_decision, "raw_facts_in", refused)
    assert await _room(db_session_factory, token) == [room]


@pytest.mark.parametrize("human", [False, True], ids=["no message", "a person's message"])
async def test_the_decision_is_of_the_turn_that_holds_the_session_now(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    human: bool,
) -> None:
    """Discord's facts make `chan-1` a team room; the room facts today's claim reads call it
    narrow. The person's turn is decided. Its grant moves to another turn while the switch
    is being read, one no message started or another of the person's own: checked again in
    the snapshot, that call's turn is not the one it was verified as, so it is placed
    nowhere (`contained`) and never takes the new turn's place. The next call is the new
    turn's, decided as its own."""
    person = await _person(db_session_factory)
    await _spaces(db_session_factory, person, "on", room=NARROW)
    token, _ = await _chat_session(db_session_factory, person, "chan-1", grant="g-1")
    read = place_decision.spaces_on

    async def moved_while_read(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
        monkeypatch.setattr(place_decision, "spaces_on", read)
        async with db_session_factory() as db, db.begin():
            await _start_turn(db, person, "chan-1", grant="g-1", message="msg-b", human=human)
        return await read(session, tenant_id)

    monkeypatch.setattr(place_decision, "spaces_on", moved_while_read)
    during = await _room(db_session_factory, token)
    assert (during, await _room(db_session_factory, token)) == (["contained"], ["team"])


async def test_a_decision_made_outside_the_relay_changes_no_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A decision built by hand, copied with changes, pickled or subclassed is only a value:
    the relay decides each call itself, so the stale room stays `contained`."""
    person = await _person(db_session_factory)
    await _spaces(db_session_factory, person, "on", fresh=dt.timedelta(hours=-1))
    token, _ = await _chat_session(db_session_factory, person, "chan-1")
    caller = CallPlace(person.tenant_id, "turn", "discord", "channel", None, "user-1", "chan-1")
    operation = place_decision.Operation("agent_a", SERVER.name, SERVER.url)
    made = place_decision.Placed(
        caller, operation, "space",
        place_decision.Destination("discord", "channel", "chan-1", None, False),
        None, (), place_decision.History((), (), ()), "team",
        place_decision.Incomplete("made"), None, (), place_decision.Release(0, None), "made",
    )  # fmt: skip

    class Forged(place_decision.Placed):
        __slots__ = ()

    forged = [
        made,
        dataclasses.replace(made, room_claim="dm"),
        pickle.loads(pickle.dumps(made)),
        Forged(*(getattr(made, f.name) for f in dataclasses.fields(made))),
    ]
    assert len(forged) == 4
    assert await _room(db_session_factory, token) == ["contained"]


ROUTINE_SERVER = SERVER.model_copy(update={"routine_claims": True})


async def _routine_token(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    routine_id: uuid.UUID,
    *,
    owner: str,
    destination: str | None,
    fire: bool = True,
) -> str:
    """A run's credential; with `fire` and a destination, bound to a live fire of it that
    began under the routine's revision now, as a fire records it."""
    execution = uuid.uuid4() if fire and destination is not None else None
    if execution is not None:
        async with factory() as db:
            row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
            assert row is not None
            revision = await revision_now(db, row)
        await _sql(
            factory,
            "INSERT INTO lead_intake_executions (tenant_id, id, routine_id, expires_at,"
            " routine_revision) VALUES (:tenant, :id, :routine, now() + interval '5 minutes',"
            " :revision)",
            tenant=person.tenant_id,
            id=execution,
            routine=routine_id,
            revision=revision,
        )
    binding = RelayBinding(
        "Agent A", routine_id=routine_id, owner=owner, destination=destination, execution=execution
    )
    return await _token(factory, person, binding)


async def _claims_of(
    factory: async_sessionmaker[AsyncSession], token: str, server: SignedIdentityServer
) -> dict[str, object]:
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key, server) as client:
        await _call(client, token)
    return _identity(upstream.requests[0], key)


async def _routine_claims(
    factory: async_sessionmaker[AsyncSession],
    person: _Person,
    fields: dict[str, object],
    *,
    server: SignedIdentityServer = ROUTINE_SERVER,
    binding_owner: str | None = None,
) -> tuple[uuid.UUID, dict[str, object]]:
    """The claims a run of a new routine with `fields` signs. Its credential names the
    routine's owner unless `binding_owner` is given, and the destination it started with."""
    routine_id = await _routine(factory, person, **fields)
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    owner = binding_owner or str(fields.get("owner", "user-1"))
    token = await _routine_token(
        factory, person, routine_id, owner=owner, destination=routine_destination_key(row)
    )
    return routine_id, await _claims_of(factory, token, server)


@pytest.mark.parametrize(
    ("fields", "channel", "room"),
    [
        ({"destination_kind": "channel", "destination_id": "chan-1"}, "chan-1", "team"),
        ({"destination_kind": "channel", "destination_id": "chan-2"}, "chan-2", "narrow"),
        (
            {"destination_kind": "thread", "destination_id": "thr-1", "channel_id": "chan-1"},
            "thr-1",
            "narrow",
        ),
        ({"destination_kind": "channel", "destination_id": "chan-9"}, "chan-9", "contained"),
    ],
    ids=["team", "narrow", "thread-without-a-fact-is-narrow", "unknown"],
)
async def test_a_routine_run_names_its_routine_the_room_it_posts_to_and_its_kind(
    db_session_factory: async_sessionmaker[AsyncSession],
    fields: dict[str, object],
    channel: str,
    room: str,
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM, "chan-2": NARROW})
    routine_id, claims = await _routine_claims(db_session_factory, person, fields)
    assert (claims["routine"], claims["channel"], claims["room"]) == (
        str(routine_id),
        channel,
        room,
    )
    assert claims["ws"] == "discord:guild-1", "the workspace is named"
    assert not {"sub", "msg"} & set(claims), "a routine names no person and no message"
    assert claims["owner"] == "discord:user-1", "its owner, apart from `sub`"


@pytest.mark.parametrize(
    "ended",
    [
        "DELETE FROM lead_intake_executions",
        "UPDATE lead_intake_executions SET expires_at = now() - interval '1 second'",
        "UPDATE lead_intake_executions SET routine_id = :other",
        None,
    ],
    ids=["finished", "expired", "another-routines-fire", "no-fire"],
)
async def test_a_channel_routines_run_signs_its_routine_only_while_its_fire_runs(
    db_session_factory: async_sessionmaker[AsyncSession], ended: str | None
) -> None:
    """Finding: a finished run's credential still signed the routine. Now its fire must be
    live; once it ends the call signs what any call with no room signs."""
    factory = db_session_factory
    person = await _person(factory)
    await _facts(factory, person, {"chan-1": TEAM})
    routine_id = await _routine(factory, person, **_CHANNEL)
    other = await _routine(factory, person, **_CHANNEL)
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    token = await _routine_token(
        factory,
        person,
        routine_id,
        owner="user-1",
        destination=routine_destination_key(row),
        fire=ended is not None,
    )
    if ended is not None:
        live = await _claims_of(factory, token, ROUTINE_SERVER)
        assert live["routine"] == str(routine_id), "signed while the fire runs"
        await _sql(factory, ended, **({"other": other} if ":other" in ended else {}))
    after = await _claims_of(factory, token, ROUTINE_SERVER)
    assert not {"routine", "channel", "room", "rev", "routine_name", "owner"} & set(after), (
        "no routine authority outside its fire"
    )
    off = await _claims_of(factory, token, SERVER)
    fresh = {"jti", "iat", "exp"}
    assert {k: v for k, v in after.items() if k not in fresh} == {
        k: v for k, v in off.items() if k not in fresh
    }, "what it signs without the setting"


_CHANNEL = {"destination_kind": "channel", "destination_id": "chan-1"}


@pytest.mark.parametrize(
    ("case", "fields", "owner", "server"),
    [
        ("a DM destination", {"destination_kind": "dm", "owner": "1234"}, None, ROUTINE_SERVER),
        ("no destination", {}, None, ROUTINE_SERVER),
        ("the setting off", _CHANNEL, None, SERVER),
        ("another owner", _CHANNEL, "user-9", ROUTINE_SERVER),
        ("another agent", {**_CHANNEL, "agent_id": "agent_b"}, None, ROUTINE_SERVER),
    ],
    ids=["dm", "no-destination", "setting-off", "another-owner", "another-agent"],
)
async def test_a_routine_run_names_no_routine_or_room_unless_the_run_check_passes(
    db_session_factory: async_sessionmaker[AsyncSession],
    case: str,
    fields: dict[str, object],
    owner: str | None,
    server: SignedIdentityServer,
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    _, claims = await _routine_claims(
        db_session_factory, person, fields, server=server, binding_owner=owner
    )
    assert not {"routine", "channel", "room", "sub", "msg"} & set(claims), (
        f"{case}: the call reads as today"
    )


async def test_a_routine_run_signs_its_revision_and_name_and_no_revision_while_paused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`rev` binds a server's approval of the routine: kept across a pause, a resume, a new
    schedule and name; moved by a new prompt or agent name; never on a paused run, a
    person's turn, or a server without `routine_claims`."""
    factory = db_session_factory
    person = await _person(factory)
    await _facts(factory, person, {"chan-1": TEAM})
    routine_id = await _routine(factory, person, **_CHANNEL, name="Weekly links")
    async with factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    token = await _routine_token(
        factory, person, routine_id, owner="user-1", destination=routine_destination_key(row)
    )
    first = await _claims_of(factory, token, ROUTINE_SERVER)
    assert first["rev"] == routine_revision(row, workspace="discord:guild-1")
    assert first["routine_name"] == "Weekly links"
    await _sql(factory, "UPDATE routines SET enabled = false WHERE id = :r", r=routine_id)
    paused = await _claims_of(factory, token, ROUTINE_SERVER)
    assert paused["routine"] == str(routine_id) and "rev" not in paused, "paused: no revision"
    await _sql(
        factory,
        "UPDATE routines SET enabled = true, cron_expr = '0 8 * * 1', name = 'Links' WHERE id = :r",
        r=routine_id,
    )
    resumed = await _claims_of(factory, token, ROUTINE_SERVER)
    assert (resumed["rev"], resumed["routine_name"]) == (first["rev"], "Links")
    off = await _claims_of(factory, token, SERVER)
    assert not {"routine", "rev", "routine_name"} & set(off), "without the setting, nothing new"
    for edit in ("trigger_message = 'go now'", "agent_name = 'Agent B'"):
        await _sql(factory, f"UPDATE routines SET {edit} WHERE id = :r", r=routine_id)
        moved = await _claims_of(factory, token, ROUTINE_SERVER)
        assert moved["rev"] != first["rev"], edit
    await _sql(
        factory, "UPDATE routines SET created_by_user_id = 'user-2' WHERE id = :r", r=routine_id
    )
    handed = await _claims_of(factory, token, ROUTINE_SERVER)
    assert not {"routine", "rev"} & set(handed), "the old owner's run signs no routine"
    turn, _ = await _chat_session(factory, person, "chan-1", message="m-1")
    assert not {"rev", "routine_name"} & set(await _claims_of(factory, turn, ROUTINE_SERVER))


@pytest.mark.parametrize(
    ("started", "now"),
    [
        ("channel:chan-1:", {"destination_kind": "channel", "destination_id": "chan-2"}),
        ("channel:chan-1:", {"destination_kind": "dm", "destination_id": "1234"}),
        ("channel:chan-1:", {"destination_kind": None, "destination_id": None}),
        (None, {}),
    ],
    ids=["moved-to-another-room", "moved-to-a-dm", "destination-removed", "minted-before"],
)
async def test_a_run_whose_routine_now_posts_elsewhere_signs_no_routine_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
    started: str | None,
    now: dict[str, object],
) -> None:
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM, "chan-2": TEAM})
    routine_id = await _routine(db_session_factory, person, **_CHANNEL, owner="1234")
    if now:
        async with db_session_factory() as db, db.begin():
            await db.execute(
                text(
                    "UPDATE routines SET destination_kind = :kind, destination_id = :id"
                    " WHERE id = :routine"
                ),
                {
                    "kind": now.get("destination_kind"),
                    "id": now.get("destination_id"),
                    "routine": routine_id,
                },
            )
    token = await _routine_token(
        db_session_factory, person, routine_id, owner="1234", destination=started
    )
    claims = await _claims_of(db_session_factory, token, ROUTINE_SERVER)
    assert not {"routine", "channel", "room"} & set(claims), (
        "the run signs only the room it started for, and only with a credential that names it"
    )


@pytest.mark.parametrize("spaces", ["off", "on"])
async def test_a_thread_opened_for_the_answer_signs_the_message_channel_and_the_threads_kind(
    db_session_factory: async_sessionmaker[AsyncSession], spaces: str
) -> None:
    """A mention in chan-1 answered in a new public thread-1 that no facts hold yet:
    `channel` stays chan-1, where the server fetches the message, and `room` judges thread-1,
    which reads as chan-1. With Spaces On, chan-1 is narrow where a Space member cannot view
    it; a private thread the facts do not hold is not known, so it is `contained`."""
    person = await _person(db_session_factory)
    token, _ = await _chat_session(db_session_factory, person, "thread-1", message="m-1")
    async with db_session_factory() as db, db.begin():
        await db.execute(
            text(
                "UPDATE turn_origins SET platform_channel_id = 'chan-1', public_thread = true"
                " WHERE thread_id = 'thread-1'"
            )
        )
        if spaces == "on":
            policy = from_yaml_spaces({"north": {"member_roles": ["710"]}})
            await set_access_policy(
                db, tenant_id=person.tenant_id, policy=TenantAccessPolicy.model_validate(policy)
            )
    for facts, guild, room in ((TEAM, NORTH, "team"), (NARROW, NARROW_NORTH, "narrow")):
        if spaces == "on":
            await _spaces(db_session_factory, person, "on" if room == "team" else None, guild=guild)
        else:
            await _facts(db_session_factory, person, {"chan-1": facts})
        claims = await _claims_of(db_session_factory, token, SERVER)
        assert (claims["channel"], claims["msg"], claims["room"]) == ("chan-1", "m-1", room), (
            "the message's channel, with the kind of the thread the answer goes to"
        )
    if spaces == "on":
        async with db_session_factory() as db, db.begin():
            await db.execute(
                text("UPDATE turn_origins SET public_thread = false WHERE thread_id = 'thread-1'")
            )
        assert (await _claims_of(db_session_factory, token, SERVER))["room"] == "contained"


async def test_a_routine_reads_a_public_thread_with_no_fact_as_narrow_where_a_turn_reads_its_parent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A deliberate difference: a turn knows its thread is public from Discord, a routine
    does not record it, so with no fact of the thread's own the routine reads narrow. It
    only ever reads less (`daimon.core.signed_room.routine_room`)."""
    person = await _person(db_session_factory)
    await _facts(db_session_factory, person, {"chan-1": TEAM})
    token, _ = await _chat_session(db_session_factory, person, "thr-1")
    async with db_session_factory() as db, db.begin():
        await db.execute(text("UPDATE turn_origins SET public_thread = true"))
    assert await _room(db_session_factory, token) == ["team"], "a turn takes its parent's"
    _, claims = await _routine_claims(
        db_session_factory,
        person,
        {"destination_kind": "thread", "destination_id": "thr-1", "channel_id": "chan-1"},
    )
    assert (claims["channel"], claims["room"]) == ("thr-1", "narrow"), "a routine reads narrow"


# A routine posting to its owner's DM

DM_SERVER = SERVER.model_copy(update={"routine_claims": True, "dm_routine_claims": True})
#: Claims that differ on every token.
_PER_TOKEN = {"iat", "exp", "jti"}


async def _signed(
    factory: async_sessionmaker[AsyncSession],
    token: str,
    server: SignedIdentityServer,
    body: str | None = None,
) -> tuple[dict[str, object], bytes]:
    """The claims `server` is sent for `token`, less those every token has its own of, and
    the body it is sent."""
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(factory, upstream, key, server) as client:
        await (_call(client, token) if body is None else _post(client, token, body))
    (sent,) = upstream.requests
    claims = {k: v for k, v in _identity(sent, key).items() if k not in _PER_TOKEN}
    return claims, sent.content


async def _sql(factory: async_sessionmaker[AsyncSession], sql: str, **params: object) -> None:
    async with factory() as db, db.begin():
        await db.execute(text(sql), params)


async def test_a_live_dm_routine_fire_names_its_routine_owner_and_dm(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    person = await _owner(db_session_factory)
    routine_id, token, _ = await _dm_fire(db_session_factory, person)
    on, _ = await _signed(db_session_factory, token, DM_SERVER)
    off, _ = await _signed(db_session_factory, token, SERVER)
    async with db_session_factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    rev = routine_revision(row, workspace="discord:guild-1")
    assert on == {**off, "routine": str(routine_id), "channel": "555", "room": "dm", "rev": rev}, (
        "today's claims, with the routine, the owner's DM, room dm and the routine's revision"
    )
    assert (on["sub"], on["ws"]) == (f"discord:{OWNER}", "discord:guild-1"), "the owner"
    assert not {"msg", "wake"} & set(on), "no message and no wake"
    every, _ = await _signed(
        db_session_factory, token, DM_SERVER.model_copy(update={"wake_claims": True})
    )
    assert every == on, "wake claims on as well add no wake to a routine"
    upstream, key = _Upstream(), generate_signing_key()
    async with _relay(db_session_factory, upstream, key, DM_SERVER, turn_wait=SLOW) as client:
        started = time.monotonic()
        await _post(client, token, _LIST)
        elapsed = time.monotonic() - started
    (sent,) = upstream.requests
    listed = {k: v for k, v in _identity(sent, key).items() if k not in _PER_TOKEN}
    assert listed == on, "its tool listing signs the same routine claims"
    assert elapsed < 1.0, f"at once, the fire's turn already holding the grant: {elapsed:.2f}s"


_CHECKS = {
    "finished": "DELETE FROM lead_intake_executions",
    "expired": "UPDATE lead_intake_executions SET expires_at = now() - interval '1 second'",
    "another-routines-fire": "UPDATE lead_intake_executions SET routine_id = :other",
    "paused": "UPDATE routines SET enabled = false WHERE id = :routine",
    "edited": "UPDATE routines SET updated_at = updated_at + interval '1 microsecond'"
    " WHERE id = :routine",
    "handed-to-another-owner": "UPDATE routines SET created_by_user_id = '5678',"
    " destination_id = '5678' WHERE id = :routine",
    "another-agent": "UPDATE routines SET agent_id = 'agent_b' WHERE id = :routine",
    "now-to-a-channel": "UPDATE routines SET destination_kind = 'channel',"
    " destination_id = 'chan-1' WHERE id = :routine",
    "a-persons-dm-turn": "UPDATE turn_origins SET human_invocation = true, attended = true,"
    " platform_message_id = 'm-1'",
    "a-dm-watch-or-timer": "UPDATE turn_origins SET own_dm_reach = false",
    "a-helper": "UPDATE turn_origins SET helper_of = :parent, helper_key = 'k'",
    "grant-moved": "UPDATE turn_origins SET chat_session_id = 'g-other'",
    "foreign-sender": "UPDATE turn_origins SET sender_foreign = true",
    "another-signed-in-person": "UPDATE platform_principals SET external_id = '5678'"
    " WHERE account_id = :account",
}


@pytest.mark.parametrize("case", [*_CHECKS, "grant-less", "routine-claims-only", "both-off"])
async def test_a_dm_routine_call_any_check_fails_signs_what_it_signs_today(
    db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    person = await _owner(db_session_factory)
    routine_id, token, _ = await _dm_fire(db_session_factory, person, combined=case != "grant-less")
    if case in _CHECKS:
        other = await _routine(db_session_factory, person, destination_kind="dm", owner=OWNER)
        await _sql(
            db_session_factory, _CHECKS[case], routine=routine_id, other=other,
            parent=uuid.uuid4(), account=person.account_id,
        )  # fmt: skip
    server = {"routine-claims-only": ROUTINE_SERVER, "both-off": SERVER}.get(case, DM_SERVER)
    on, _ = await _signed(db_session_factory, token, server)
    off, _ = await _signed(db_session_factory, token, SERVER)
    assert "routine" not in on and on.get("room") != "dm", f"{case}: no DM routine claims"
    assert on == off, f"{case}: the call signs what it signs without the setting"


@pytest.mark.parametrize(
    "server",
    [
        SERVER.model_copy(update={"requester_meta": True}),
        ROUTINE_SERVER.model_copy(update={"requester_meta": True}),
        DM_SERVER.model_copy(update={"requester_meta": True}),
    ],
    ids=["signed", "routine-claims", "dm-routine-claims"],
)
async def test_a_dm_routines_credential_stamps_as_today_and_signs_more_only_with_the_setting(
    db_session_factory: async_sessionmaker[AsyncSession], server: SignedIdentityServer
) -> None:
    """The fields a fire adds to its credential change nothing a server gets unless it
    signs DM routines; the requester fields it is stamped with never change."""
    person = await _owner(db_session_factory)
    routine_id, combined, today = await _dm_fire(db_session_factory, person)
    async with db_session_factory() as db:
        row = await get_routine(db, routine_id, tenant_id=person.tenant_id)
    assert row is not None
    on_rev = routine_revision(row, workspace="discord:guild-1")
    body = _tool_call(requester_platform_user_id="666", requester_kind="person")
    new, new_body = await _signed(db_session_factory, combined, server, body)
    old, old_body = await _signed(db_session_factory, today, server, body)
    assert new_body == old_body, "byte for byte today's body and requester stamp"
    assert json.loads(new_body)["params"]["_meta"]["requester_kind"] == "routine"
    added = {"routine": str(routine_id), "channel": "555", "room": "dm", "rev": on_rev}
    assert new == ({**old, **added} if server.dm_routine_claims else old), (
        "only a server signing DM routines gets more"
    )
