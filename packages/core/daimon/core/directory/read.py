"""What the directory says one person reads now, and until when it says it.

Only an answer still within its freshness counts. A person reads nothing unless the directory
holds fresh facts about them (``dir_people``): a person who left reads nothing once their own
facts expire, whatever a room not yet published again still lists. The people of the
workspace read every room published as open to the whole workspace; the rest read the rooms
that list them. A person whose fresh facts say they are an app reads no room, whatever a
room published before still lists. ``r:<room>`` is held only by a reader who sees the room's
whole history: a history start keeps a person from that room's stored history, by any path.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import room_holder, scope
from daimon.core.directory.publish import PlatformOrigin
from daimon.core.ids import HolderKey, IdentityRef, TenantId, check_room
from sqlalchemy import BigInteger, DateTime, Text, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncConnection


@dataclass(frozen=True, slots=True)
class Reach:
    """One person's holder keys now, and until when the answers they came from hold.

    ``known``: the directory has fresh facts about the person themselves (``dir_people``).
    ``until``: the earliest expiry of every answer the keys came from; None when none did."""

    held: frozenset[HolderKey]
    known: bool
    until: datetime | None


_FRESH = DateTime(timezone=True)
_ME = (
    select(literal_column("origin", Text), literal_column("valid_until", _FRESH))
    .select_from(text("public.dir_people"))
    .where(text("tenant_id = :t AND identity_key = :i AND valid_until > :n"))
)
# A room the person is listed in without a history start, or (for a person of the workspace)
# one open to the whole workspace; never a room where their history starts late.
_ROOMS = (
    select(literal_column("r.room_key", Text), literal_column("r.valid_until", _FRESH))
    .select_from(text("public.dir_rooms r"))
    .where(
        text(
            "r.tenant_id = :t AND r.valid_until > :n AND ("
            "EXISTS (SELECT 1 FROM public.dir_room_readers rr WHERE rr.tenant_id = r.tenant_id "
            "AND rr.room_key = r.room_key AND rr.identity_key = :i AND rr.history_from IS NULL) "
            "OR (:home AND EXISTS (SELECT 1 FROM public.dir_room_unlisted u "
            "WHERE u.tenant_id = r.tenant_id AND u.room_key = r.room_key "
            "AND u.population = 'workspace_full_members'))) "
            "AND NOT EXISTS (SELECT 1 FROM public.dir_room_readers late "
            "WHERE late.tenant_id = r.tenant_id AND late.room_key = r.room_key "
            "AND late.identity_key = :i AND late.history_from IS NOT NULL)"
        )
    )
)
_GENERATION = (
    select(literal_column("generation", BigInteger))
    .select_from(text("public.dir_generations"))
    .where(text("tenant_id = :t"))
)


async def reach(
    conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef, *, now: datetime
) -> Reach:
    """The holder keys (``r:<room key>``) of every room this person reads at ``now``."""
    await scope(conn, tenant_id)
    args = {"t": tenant_id, "i": identity.key(), "n": now}
    me = (await conn.execute(_ME, args)).tuples().first()
    if me is None:
        return Reach(frozenset(), False, None)
    origin, mine_until = me
    if origin == PlatformOrigin.APP.value:
        return Reach(frozenset(), True, mine_until)
    rooms = (
        (await conn.execute(_ROOMS, {**args, "home": origin == PlatformOrigin.HOME.value}))
        .tuples()
        .all()
    )
    return Reach(
        frozenset(room_holder(check_room(key)) for key, _ in rooms),
        True,
        min([mine_until, *(until for _, until in rooms)]),
    )


async def rooms_read_by(
    conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef, *, now: datetime
) -> set[HolderKey]:
    """The holder keys (``r:<room key>``) of every room this person reads at ``now``."""
    return set((await reach(conn, tenant_id, identity, now=now)).held)


async def directory_generation(conn: AsyncConnection, tenant_id: TenantId) -> int:
    """The workspace's directory generation: it moves with every publication that changes who
    reads what. Take it BEFORE reading the directory, so a publication in between is caught.
    A workspace with no row is at 1."""
    await scope(conn, tenant_id)
    generation = (await conn.execute(_GENERATION, {"t": tenant_id})).scalar()
    return 1 if generation is None else generation
