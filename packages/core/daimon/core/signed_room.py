"""The `room` claim of a signed MCP call: what kind of place the answer goes to. Also
the `asker` claim (`asker_claim`), read under the same facts.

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
was before the mark. Only Discord rooms have facts; any other platform sends no claim.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import Final, Literal

import structlog
from daimon.core.audience_facts import RoomFacts
from daimon.core.audience_gate import read_audience_mode
from daimon.core.channel_audience import person_standing, requester_standing
from daimon.core.mcp_identity import live_person_turn
from daimon.core.stores.audience_facts import read_place_facts, read_status, settle_facts
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import origin_place
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

SignedRoom = Literal["dm", "team", "team_by_mark", "narrow", "contained"]
"""`team_by_mark` is a room an admin marked as a team room: signed as `team`, with the
mark beside it (`daimon.core.mcp_identity.caller_claims`)."""
#: Platforms whose rooms have facts, so a signed call there can name its room.
ROOM_PLATFORMS: Final = frozenset({"discord"})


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
) -> SignedRoom | None:
    """The kind of place a turn's answer goes to, for a call signed for `person`: its
    thread, or its channel when they are the same. None off Discord.

    When Daimon opens a thread for the answer, the signed `channel` stays the channel the
    message was posted in, so the server can still fetch that message, while this judges
    the new thread. A new public thread takes its parent's facts, so the two agree.
    """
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
) -> tuple[str, SignedRoom] | None:
    """The room a routine posts to and its kind, from its `routine_conversation`, for a call
    signed for `person`.

    None off Discord, for a DM destination and for no destination: such a run names no
    room. A routine does not record whether its thread is public, so a thread with no fact
    of its own (an archived one) is narrow, where a turn in a public thread takes its
    parent's kind. The difference only ever reads less; recording the kind would take a
    field on every path that saves a destination, and routines saved before would still
    read narrow. `packages/adapters/mcp/tests/test_identity_relay_room.py` records it.
    """
    if platform not in ROOM_PLATFORMS or destination is None:
        return None
    channel = destination.get("channel_id")
    if destination.get("place_type") not in ("channel", "thread") or not channel:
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


async def asker_claim(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow | None,
    *,
    chatting: bool,
    tenant_id: uuid.UUID,
    platform: str,
    person: str | None,
    now: datetime,
) -> Literal["internal"] | None:
    """The `asker` claim of a call signed for `person`, read when the call is signed.

    Only for a person asking live: the call's own turn is theirs and still running
    (`live_person_turn`), or `chatting` (an agent chat they drive). Never for a routine,
    a workflow step, a wake, a watch report or a helper, whatever a server signs for them.

    Then `internal` when the member list says the person holds an internal role, under the
    bound Daimon's own team-room decision reads roles under (`_room_in_one_snapshot`): the
    server's room facts must be usable (complete and within `fresh_until`, so the gateway
    owner is connected and renewing them), read in the same snapshot as the roles. The
    mode changes nothing (`person_standing`). Off Discord, with no internal roles, for a
    person the list does not show, with facts unknown or lapsed, or on a failed read: None.
    """
    live = chatting or (origin is not None and live_person_turn(origin, now=now))
    if not live or platform not in ROOM_PLATFORMS or not person:
        return None
    try:
        async with sessionmaker() as session:
            await session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            )
            status = await read_status(session, tenant_id=tenant_id, now=now)
            if status is None or not status.usable:
                return None
            standing = await person_standing(session, tenant_id=tenant_id, user_id=person)
    except Exception as err:  # boundary: an unreadable standing vouches for nobody
        log.warning("signed_room.asker_unreadable", error_type=type(err).__name__)
        return None
    return "internal" if standing == "internal" else None
