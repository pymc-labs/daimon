"""The audience of a read, from the directory: who asks, from which room, and who that
room's answer reaches.

A place that is not a room the directory knows now gives no audience, never the asker's own
reach: a direct chat counts only as a room of kind ``dm`` that lists its people. A public
thread is asked in as its parent room, whose readers Discord gives it; any other thread is its
own place, which reads nothing while the directory holds no room for it. A room's
answer reaches everyone who can open the room now, a late joiner included. A room open to
the whole workspace is decided by the room's own key, never by listing people; a listed
reader whose own facts are missing or stale makes the room read nothing, and so does an
asker the directory knows nothing of. The audience carries the directory generation it was
read at and the earliest expiry of what it used.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import AudienceContext, room_holder
from daimon.core.directory.read import directory_generation, reach, room_facts
from daimon.core.ids import (
    HolderKey,
    Platform,
    RoomKey,
    TenantId,
    discord_room,
    person_identity,
)
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["AskedFrom", "build_audience"]


@dataclass(frozen=True, slots=True)
class AskedFrom:
    """Where a person asks, as their turn's origin records it: the platform, its workspace
    id there (a Discord server), the room and the thread in it, the person's user id, and
    whether the platform said the thread is public (a reply or announcement thread, or a
    forum post). False for a private thread, and for an origin that never recorded it."""

    platform: Platform
    guild: str
    channel_id: str
    thread_id: str | None
    user_id: str
    public_thread: bool = False

    def place(self) -> RoomKey:
        """The room a question here reads as: a public thread reads as its parent room, any
        other thread as its own place."""
        thread = None if self.public_thread else self.thread_id
        return discord_room(self.guild, self.channel_id, thread)


def _discord_ids(asked: AskedFrom) -> bool:
    ids = (asked.guild, asked.channel_id, asked.user_id, asked.thread_id or "0")
    return asked.platform == "discord" and all(part.isdigit() for part in ids)


async def build_audience(
    engine: AsyncEngine,
    tenant_id: TenantId,
    asked: AskedFrom,
    *,
    now: datetime,
    clock: Callable[[], float] = time.monotonic,
) -> AudienceContext | None:
    """The audience of a person asking in a place, or None where the platform, the place, the
    asker or a listed reader of the place is not known now. Only Discord is built so far.

    The place is ``AskedFrom.place``: a question in a public thread reads exactly as one in its
    parent room; one in a private thread, or a thread its origin did not record as public, is
    asked in the thread's own place, which reads nothing while the directory holds no room for
    it (``test_a_public_thread_reads_as_its_room_for_every_member``,
    ``test_a_private_thread_reads_nothing``).

    ``now`` is taken by the caller just before the call; the audience's own clock starts here,
    before any read, so its time of use never lags the time it was built at."""
    built = clock()
    if not _discord_ids(asked):
        return None
    asker = person_identity("discord", asked.guild, asked.user_id)
    place = asked.place()
    async with engine.begin() as conn:
        generation = await directory_generation(conn, tenant_id)
        facts = await room_facts(conn, tenant_id, place, now=now)
        if facts is None or not (facts.readers or facts.populations):
            return None  # a room the directory does not know, or knows no reader of
        mine = await reach(conn, tenant_id, asker, now=now)
        if not mine.known:
            return None
        ends = [facts.until, *([mine.until] if mine.until else [])]
        readers: list[frozenset[HolderKey]] = []
        if facts.populations:
            readers.append(frozenset({room_holder(place)}))
        for who in sorted(facts.readers, key=lambda reader: reader.key()):
            theirs = await reach(conn, tenant_id, who, now=now)
            if not theirs.known:
                return None
            readers.append(theirs.held)
            ends += [theirs.until] if theirs.until else []
    return AudienceContext(
        tenant_id=tenant_id,
        asker=asker,
        place=place,
        held=mine.held,
        at=now,
        valid_until=min(ends),
        generation=generation,
        room_readers=tuple(readers),
        clock=clock,
        built=built,
    )
