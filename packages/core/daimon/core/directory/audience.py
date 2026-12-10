"""The audience of a read, from the directory: who asks, from which room, and who that
room's answer reaches.

A place that is not a room the directory knows now gives no audience, never the asker's own
reach: a direct chat counts only as a room of kind ``dm`` that lists its people. A public
thread is asked in as its parent room, whose readers Discord gives it; any other thread is its
own place, which reads nothing while the directory holds no room for it. A room's
answer reaches everyone who can open the room now, a late joiner included. A room open to
the whole workspace is decided by the room's own key, never by listing people; a listed
reader whose own facts are missing makes the room read nothing, and so does an asker the
directory knows nothing of. Each listed reader keeps their own key, so the read can add their
outside accounts and groups. The audience carries the directory generation it was read at;
whether the directory still holds main's facts is the read's fence (``daimon.data.store.read``).
"""

from __future__ import annotations

import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import AudienceContext, Rebuild, RoomReader, room_holder
from daimon.core.directory.read import directory_generation, reaches, room_facts
from daimon.core.ids import (
    Platform,
    RoomKey,
    TenantId,
    discord_room,
    person_identity,
)
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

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


@asynccontextmanager
async def _on(bind: AsyncEngine | AsyncConnection) -> AsyncGenerator[AsyncConnection]:
    """``bind`` itself when it is a connection, else a transaction of its own on the engine."""
    if isinstance(bind, AsyncConnection):
        yield bind
        return
    async with bind.begin() as conn:
        yield conn


async def build_audience(
    bind: AsyncEngine | AsyncConnection,
    tenant_id: TenantId,
    asked: AskedFrom,
    *,
    now: datetime,
    rebuild: Rebuild,
    clock: Callable[[], float] = time.monotonic,
) -> AudienceContext | None:
    """The audience of a person asking in a place, or None where the platform, the place, the
    asker or a listed reader of the place is not known. Only Discord is built so far.

    The place is ``AskedFrom.place``: a question in a public thread reads exactly as one in its
    parent room; one in a private thread, or a thread its origin did not record as public, is
    asked in the thread's own place, which reads nothing while the directory holds no room for
    it (``test_a_public_thread_reads_as_its_room_for_every_member``,
    ``test_a_private_thread_reads_nothing``).

    ``now`` is taken by the caller just before the call; the audience's own clock starts here,
    before any read, so its time of use never lags the time it was built at. ``bind`` is an
    engine, read in a transaction of its own, or a connection, read in the caller's
    transaction: a read's own at its release, which takes no second connection from the pool.
    ``rebuild`` is how the read's release builds it again (`AudienceContext.rebuild`)."""
    built = clock()
    if not _discord_ids(asked):
        return None
    asker = person_identity("discord", asked.guild, asked.user_id)
    place = asked.place()
    async with _on(bind) as conn:
        generation = await directory_generation(conn, tenant_id)
        facts = await room_facts(conn, tenant_id, place)
        if facts is None or not (facts.readers or facts.populations):
            return None  # a room the directory does not know, or knows no reader of
        listed = sorted(facts.readers, key=lambda reader: reader.key())
        # The asker and every listed reader at once: one statement however many the room lists.
        each = await reaches(conn, tenant_id, [asker, *listed])
    if not all(found.known for found in each.values()):
        return None
    readers: list[RoomReader] = []
    if facts.populations:
        readers.append(RoomReader(None, frozenset({room_holder(place)})))
    readers.extend(RoomReader(who, each[who].held) for who in listed)
    return AudienceContext(
        tenant_id=tenant_id,
        asker=asker,
        place=place,
        held=each[asker].held,
        at=now,
        generation=generation,
        room_readers=tuple(readers),
        in_dm=facts.kind == "dm",
        clock=clock,
        built=built,
        app=each[asker].app,
        rebuild=rebuild,
    )
