"""The `room` claim of a signed MCP call: what kind of place the answer goes to.

A server that knows the claim can limit what it returns to what that place may read. The
claim states only the kind of place, from Daimon's own room facts
(`daimon.core.audience_facts`); it carries no rule of any one workspace:

- `dm`: a direct message with the person asking, known from the channel's type alone.
- `contained`: a person from outside can view the room, or its facts are unknown.
- `narrow`: the room shuts out several team members or someone by name, or is a
  private thread.
- `team`: any other room.

Contained wins over narrow. The facts are read when the call is signed, for the place the
answer is posted to, whatever the server's `audience_hold` mode says: a room that changed
between two turns carries its new kind on the next call. One thing depends on more than
the facts: an admin's mark of a team room. It keeps a room, and each thread of the room,
from being `contained` only in mode `on` and only for a call signed for a person who holds
an internal role now (`_mark_counts`). For any other call the place is `contained`, as it
was before the mark. Only Discord rooms have facts; below On, any other platform sends no
claim.

Where the workspace's `spaces` switch is On (`daimon.core.space_reads.Switch`), the claim
is the Spaces answer for the call's verified place (`daimon.core.space_access.SIGNED_ROOM`,
the place decision's `signed_room_of`), on any platform: `dm` only in a private place
where the person holds a Space's member role, `team` or `narrow` only in a room a Space is
open in, and `contained` anywhere else, or when it cannot be read. Each function below
takes that place, built by `daimon.core.call_place` from what Daimon verified, and the
switch the caller read once for its request. Off and Report only, the claim is the one
above.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal, Protocol

import structlog
from daimon.core.audience_facts import RoomFacts
from daimon.core.audience_gate import read_audience_mode
from daimon.core.call_place import CallPlace, of_turn
from daimon.core.channel_audience import requester_standing
from daimon.core.stores.audience_facts import read_place_facts, settle_facts
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import origin_place
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.space_reads import Switch

log = structlog.get_logger(__name__)

SignedRoom = Literal["dm", "team", "team_by_mark", "narrow", "contained"]
"""`team_by_mark` is a room an admin marked as a team room: signed as `team`, with the
mark beside it (`daimon.core.mcp_identity.caller_claims`)."""
#: Platforms whose rooms have facts, so a signed call there can name its room.
ROOM_PLATFORMS: Final = frozenset({"discord"})


class SpaceRooms(Protocol):
    """The Spaces answer: the claim for a call at `place`. Never `team_by_mark`."""

    async def room_at(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        place: CallPlace,
        *,
        now: datetime,
    ) -> SignedRoom: ...


async def spaces_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    place: CallPlace,
    *,
    switch: Switch,
    now: datetime,
) -> SignedRoom | None:
    """The one rule for the claim at On: the Spaces answer for `place`, or None where the
    switch is confirmed Off or Report only, or no answer is set (the claim is then
    today's). The switch is asked only when an answer is set. A switch or an answer that
    cannot be read is `contained`: a failed read never restores today's wider claim."""
    from daimon.core import space_access

    rooms = space_access.SIGNED_ROOM
    if rooms is None:
        return None
    state = await switch.state()
    if state == "off":
        return None
    if state == "unreadable":
        log.warning("signed_room.switch_unreadable")
        return "contained"
    try:
        return await rooms.room_at(sessionmaker, place, now=now)
    except Exception as err:  # boundary: an unreadable place names no Space
        log.warning("signed_room.spaces_unreadable", error_type=type(err).__name__)
        return "contained"


def room_of(facts: RoomFacts) -> SignedRoom:
    """The kind of a room that is not a DM: contained (or unknown) first, then team by an
    admin's mark, then narrow.

    A marked room is a team room for the people in it even when most of the team cannot
    read it: the kind tells a server how to treat the room's audience, and the mark says
    its audience counts as team. Daimon's own rules for a narrow room still read `narrow`.
    """
    if facts.contained or not facts.known:
        return "contained"
    if facts.team_by_mark:
        return "team_by_mark"
    return "narrow" if facts.narrow else "team"


async def _place_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    room: str,
    parent: str | None,
    public_thread: bool,
    person: str | None,
    now: datetime,
) -> SignedRoom:
    """The kind of a room or thread by its stored facts, for a call signed for `person`.

    A public thread with no fact of its own yet takes its parent's; any other thread with
    none is narrow (`read_place_facts`). Where only an admin's mark keeps the place from
    being contained (its own mark, or its room's for a private thread), the mark must count
    for this call (`_mark_counts`), or the place is contained. A fact, a mode or a person's
    roles that cannot be read make it contained.

    Every read here is of one moment (one snapshot of the database). Read at different
    moments, the facts of a room marked in Report only and the mode after an admin cleared
    the mark and turned the feature on would sign a team room that neither moment allows.

    Unknown facts are settled as `settled_audience` settles them (`settle_facts`, in a
    session of its own): when the facts are usable then, published since the snapshot or
    after a wait for a publish, the place is read again in a new snapshot, since one taken
    before the publish never sees it. Still unknown after that is `contained`.
    """
    thread_of = parent if parent != room else None

    async def snapshot() -> SignedRoom | None:
        return await _room_in_one_snapshot(
            sessionmaker,
            tenant_id=tenant_id,
            room=room,
            parent=thread_of,
            public_thread=public_thread,
            person=person,
            now=now,
        )

    try:
        kind = await snapshot()
        if kind is None:
            async with sessionmaker() as session:
                settled = await settle_facts(session, tenant_id=tenant_id)
            if settled.usable:  # published since the snapshot, at once or after a wait
                kind = await snapshot()
    except Exception as err:  # boundary: an unreadable room counts as contained
        log.warning("signed_room.facts_unreadable", error_type=type(err).__name__)
        return "contained"
    return kind or "contained"


async def _room_in_one_snapshot(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    room: str,
    parent: str | None,
    public_thread: bool,
    person: str | None,
    now: datetime,
) -> SignedRoom | None:
    """`_place_room`'s reads in one snapshot; None when the place's facts are unknown."""
    async with sessionmaker() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        facts, marked = await read_place_facts(
            session,
            tenant_id=tenant_id,
            channel_id=room,
            parent_id=parent,
            public_thread=public_thread,
            now=now,
        )
        if not facts.known:
            return None
        kind = room_of(facts)
        if kind == "contained":
            return kind
        if marked and not await _mark_counts(
            sessionmaker, session, tenant_id=tenant_id, room=room, parent=parent, person=person
        ):
            return "contained"
    return kind


async def _mark_counts(
    sessionmaker: async_sessionmaker[AsyncSession],
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    room: str,
    parent: str | None,
    person: str | None,
) -> bool:
    """Whether an admin's mark of a team room counts for a call signed for `person` now.

    Only in mode `on`, and only for a person who holds an internal role at this moment: the
    mode and the roles are read here, never taken from when the turn or the run began. So a
    turn admitted before the mode was `on`, and a person who lost their internal role since,
    get the room as it was before the mark. Roles come from the member list alone; a person
    it does not list does not count.
    """
    mode = await read_audience_mode(
        sessionmaker, tenant_id=tenant_id, platform="discord", channel_id=room,
        parent_id=parent, session=session,
    )  # fmt: skip
    if mode != "on" or not person:
        return False
    standing = await requester_standing(
        session, tenant_id=tenant_id, user_id=person, channel_id=room, mode="on"
    )
    return standing is RequesterOrg.HOST


async def turn_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    *,
    person: str | None,
    now: datetime,
    switch: Switch,
    held: str | None,
) -> SignedRoom | None:
    """The kind of place a turn's answer goes to, for a call signed for `person`: its
    thread, or its channel when they are the same. None off Discord.

    When Daimon opens a thread for the answer, the signed `channel` stays the channel the
    message was posted in, so the server can still fetch that message, while this judges
    the new thread. A new public thread takes its parent's facts, so the two agree.

    At On, the turn's own place (`call_place.of_turn`, for its requester and the room the
    credential is `held` to), as the MCP server places the same turn's tool calls.
    """
    place = of_turn(
        origin,
        person=origin.account_id,
        asker_user_id=None if origin.platform == "web" else person,
        held=held,
    )
    if (room := await spaces_room(sessionmaker, place, switch=switch, now=now)) is not None:
        return room
    if origin.platform not in ROOM_PLATFORMS:
        return None
    if origin_place(origin) == "dm":
        return "dm"
    return await _place_room(
        sessionmaker,
        tenant_id=origin.tenant_id,
        room=origin.thread_id,
        parent=origin.parent_channel_id,
        public_thread=origin.public_thread,
        person=person,
        now=now,
    )


async def routine_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    destination: Mapping[str, str | None] | None,
    person: str | None,
    now: datetime,
    switch: Switch,
    at: CallPlace,
) -> tuple[str, SignedRoom] | None:
    """The room a routine posts to and its kind, from its `routine_conversation`, for a call
    signed for `person`.

    None off Discord, for a DM destination and for no destination: such a run names no
    room. A routine does not record whether its thread is public, so a thread with no fact
    of its own (an archived one) is narrow, where a turn in a public thread takes its
    parent's kind. The difference only ever reads less; recording the kind would take a
    field on every path that saves a destination, and routines saved before would still
    read narrow. `packages/adapters/mcp/tests/test_identity_relay_room.py` records it.

    At On, the kind is the Spaces answer for `at`, the run's place as the caller verified
    it (`call_place.of_routine` for a routine or an agent step, `of_turn` for a queued
    continuation), on any platform; the room it names is still the destination's.
    """
    if destination is None:
        return None
    channel = destination.get("channel_id")
    if destination.get("place_type") not in ("channel", "thread") or not channel:
        return None
    if (room := await spaces_room(sessionmaker, at, switch=switch, now=now)) is not None:
        return channel, room
    if platform not in ROOM_PLATFORMS:
        return None
    room = await _place_room(
        sessionmaker,
        tenant_id=tenant_id,
        room=channel,
        parent=destination.get("parent_channel_id"),
        public_thread=False,
        person=person,
        now=now,
    )
    return channel, room


async def dm_room(
    sessionmaker: async_sessionmaker[AsyncSession],
    at: CallPlace,
    *,
    switch: Switch,
    now: datetime,
) -> SignedRoom:
    """The kind of a person's own DM that a run posts to (a DM routine, a private agent
    step, a watch report): `dm`, known from the place alone.

    At On, the Spaces answer for `at`, the DM's place for its owner
    (`call_place.of_routine` or `of_run`): `dm` only where they hold a Space's member role,
    else `contained`.
    """
    return await spaces_room(sessionmaker, at, switch=switch, now=now) or "dm"
