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

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from daimon.core.audience import room_holder, scope
from daimon.core.directory.publish import PlatformOrigin, Population, RoomKind
from daimon.core.ids import HolderKey, IdentityRef, RoomKey, TenantId, check_room
from pydantic import BaseModel, ConfigDict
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
# Each person asked with fresh facts, and each room they read: one listing them without a
# history start, or (for a person of the workspace) one open to the whole workspace; never a
# room where their history starts late, and none for an app. A person who reads no room has
# one row with no room.
_REACH = (
    select(
        literal_column("p.identity_key", Text).label("identity_key"),
        literal_column("p.valid_until", _FRESH).label("person_until"),
        literal_column("r.room_key", Text).label("room_key"),
        literal_column("r.valid_until", _FRESH).label("room_until"),
    )
    .select_from(
        text(
            "public.dir_people p LEFT JOIN public.dir_rooms r "
            "ON r.tenant_id = p.tenant_id AND r.valid_until > :n AND p.origin <> :app AND ("
            "EXISTS (SELECT 1 FROM public.dir_room_readers rr WHERE rr.tenant_id = r.tenant_id "
            "AND rr.room_key = r.room_key AND rr.identity_key = p.identity_key "
            "AND rr.history_from IS NULL) "
            "OR (p.origin = :home AND EXISTS (SELECT 1 FROM public.dir_room_unlisted u "
            "WHERE u.tenant_id = r.tenant_id AND u.room_key = r.room_key "
            "AND u.population = 'workspace_full_members'))) "
            "AND NOT EXISTS (SELECT 1 FROM public.dir_room_readers late "
            "WHERE late.tenant_id = r.tenant_id AND late.room_key = r.room_key "
            "AND late.identity_key = p.identity_key AND late.history_from IS NOT NULL)"
        )
    )
    .where(
        text(
            "p.tenant_id = :t AND p.identity_key = ANY (CAST(:keys AS text[])) "
            "AND p.valid_until > :n"
        )
    )
)
_GENERATION = (
    select(literal_column("generation", BigInteger))
    .select_from(text("public.dir_generations"))
    .where(text("tenant_id = :t"))
)

_UNKNOWN = Reach(frozenset(), False, None)


class _ReachRow(BaseModel):
    """One row of ``_REACH``: a person with fresh facts, and one room they read or none."""

    model_config = ConfigDict(frozen=True)

    identity_key: str
    person_until: datetime
    room_key: str | None
    room_until: datetime | None


async def reach_all(
    conn: AsyncConnection, tenant_id: TenantId, people: Sequence[IdentityRef], *, now: datetime
) -> Mapping[IdentityRef, Reach]:
    """Each person's holder keys (``r:<room key>``) at ``now``, in one statement however many
    people are asked, so a room's audience costs the same for 2 readers as for 200."""
    await scope(conn, tenant_id)
    by_key = {who.key(): who for who in people}
    args = {
        "t": tenant_id,
        "keys": list(by_key),
        "n": now,
        "app": PlatformOrigin.APP.value,
        "home": PlatformOrigin.HOME.value,
    }
    held: dict[IdentityRef, set[HolderKey]] = {}
    ends: dict[IdentityRef, list[datetime]] = {}
    for row in (await conn.execute(_REACH, args)).mappings():
        got = _ReachRow.model_validate(dict(row))
        who = by_key[got.identity_key]
        rooms = held.setdefault(who, set())
        until = ends.setdefault(who, [got.person_until])
        if got.room_key is not None and got.room_until is not None:
            rooms.add(room_holder(check_room(got.room_key)))
            until.append(got.room_until)
    return {
        who: Reach(frozenset(held[who]), True, min(ends[who])) if who in held else _UNKNOWN
        for who in people
    }


async def reach(
    conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef, *, now: datetime
) -> Reach:
    """The holder keys (``r:<room key>``) of every room this person reads at ``now``."""
    return (await reach_all(conn, tenant_id, [identity], now=now))[identity]


async def rooms_read_by(
    conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef, *, now: datetime
) -> set[HolderKey]:
    """The holder keys (``r:<room key>``) of every room this person reads at ``now``."""
    return set((await reach(conn, tenant_id, identity, now=now)).held)


@dataclass(frozen=True, slots=True)
class RoomFacts:
    """A room as the directory knows it now: its kind, the people it lists (a late joiner
    included), the populations it is open to without listing them, and until when."""

    kind: RoomKind
    readers: frozenset[IdentityRef]
    populations: frozenset[Population]
    until: datetime


_ROOM = (
    select(literal_column("kind", Text), literal_column("valid_until", _FRESH))
    .select_from(text("public.dir_rooms"))
    .where(text("tenant_id = :t AND room_key = :k AND valid_until > :n"))
)
_LISTED = (
    select(literal_column("identity_key", Text))
    .select_from(text("public.dir_room_readers"))
    .where(text("tenant_id = :t AND room_key = :k"))
)
_UNLISTED = (
    select(literal_column("population", Text))
    .select_from(text("public.dir_room_unlisted"))
    .where(text("tenant_id = :t AND room_key = :k"))
)


def _kind(stored: str) -> RoomKind | None:
    match stored:
        case "channel" | "dm" as kind:
            return kind
        case _:
            return None


async def room_facts(
    conn: AsyncConnection, tenant_id: TenantId, room: RoomKey, *, now: datetime
) -> RoomFacts | None:
    """Who reads ``room`` at ``now``; None where the directory does not know the room or its
    answer is no longer fresh. A population is not listed person by person: the room's own
    key stands for it (``room_holder``)."""
    await scope(conn, tenant_id)
    args = {"t": tenant_id, "k": check_room(room), "n": now}
    found = (await conn.execute(_ROOM, args)).tuples().first()
    kind = None if found is None else _kind(found[0])
    if found is None or kind is None:
        return None  # not known now, or of a kind this build does not know: no answer
    listed = (await conn.execute(_LISTED, args)).scalars().all()
    unlisted = (await conn.execute(_UNLISTED, args)).scalars().all()
    return RoomFacts(
        kind,
        frozenset(IdentityRef.parse(key) for key in listed),
        frozenset(Population(p) for p in unlisted),
        found[1],
    )


async def directory_generation(conn: AsyncConnection, tenant_id: TenantId) -> int:
    """The workspace's directory generation: it moves with every publication that changes who
    reads what. Take it BEFORE reading the directory, so a publication in between is caught.
    A workspace with no row is at 1."""
    await scope(conn, tenant_id)
    generation = (await conn.execute(_GENERATION, {"t": tenant_id})).scalar()
    return 1 if generation is None else generation
