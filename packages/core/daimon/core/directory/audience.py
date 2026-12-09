"""The audience of a read, from the directory: who asks, from which room, and who that
room's answer reaches.

A place that is not a room the directory knows now gives no audience, never the asker's own
reach: a direct chat counts only as a room of kind ``dm`` that lists its people. A room's
answer reaches everyone who can open the room now, a late joiner included. A room open to
the whole workspace is decided by the room's own key, never by listing people; a listed
reader whose own facts are missing or stale makes the room read nothing, and so does an
asker the directory knows nothing of. Each listed reader keeps their own key, so the read can
add their outside accounts and groups. The audience carries the directory generation it was
read at and the earliest expiry of what it used, and costs the same few statements whatever
the room's size.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import AudienceContext, RoomReader, room_holder
from daimon.core.directory.read import directory_generation, reach_all, room_facts
from daimon.core.ids import Platform, TenantId, discord_room, person_identity
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = ["AskedFrom", "build_audience"]


@dataclass(frozen=True, slots=True)
class AskedFrom:
    """Where a person asks, as their turn's origin records it: the platform, its workspace
    id there (a Discord server), the room and the thread in it, and the person's user id."""

    platform: Platform
    guild: str
    channel_id: str
    thread_id: str | None
    user_id: str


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

    ``now`` is taken by the caller just before the call; the audience's own clock starts here,
    before any read, so its time of use never lags the time it was built at."""
    built = clock()
    if not _discord_ids(asked):
        return None
    asker = person_identity("discord", asked.guild, asked.user_id)
    place = discord_room(asked.guild, asked.channel_id, asked.thread_id)
    async with engine.begin() as conn:
        generation = await directory_generation(conn, tenant_id)
        facts = await room_facts(conn, tenant_id, place, now=now)
        if facts is None or not (facts.readers or facts.populations):
            return None  # a room the directory does not know, or knows no reader of
        listed = sorted(facts.readers, key=lambda reader: reader.key())
        reaches = await reach_all(conn, tenant_id, [asker, *listed], now=now)
    mine = reaches[asker]
    if not mine.known:
        return None
    readers: list[RoomReader] = []
    if facts.populations:
        readers.append(RoomReader(None, frozenset({room_holder(place)})))
    for who in listed:
        theirs = reaches[who]
        if not theirs.known:
            return None
        readers.append(RoomReader(who, theirs.held))
    ends = [facts.until, *(r.until for r in reaches.values() if r.until is not None)]
    return AudienceContext(
        tenant_id=tenant_id,
        asker=asker,
        place=place,
        held=mine.held,
        at=now,
        valid_until=min(ends),
        generation=generation,
        room_readers=tuple(readers),
        in_dm=facts.kind == "dm",
        clock=clock,
        built=built,
    )
