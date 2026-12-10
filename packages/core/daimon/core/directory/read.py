"""What the directory says one person reads.

The directory has no time of its own: what it holds counts while it was written for main's
current facts, which the read's fence checks (``daimon.data.store.read``). A person reads
nothing unless the directory holds facts about them (``dir_people``): a person who left reads
nothing once a whole answer is published without them, whatever a room still lists. The
people of the workspace read every room published as open to the whole workspace; the rest
read the rooms that list them. A person whose facts say they are an app reads no room,
whatever a room still lists. ``r:<room>`` is held only by a reader who sees the room's
whole history: a history start keeps a person from that room's stored history, by any path.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from daimon.core.audience import room_holder, scope
from daimon.core.directory.publish import PlatformOrigin, Population, RoomKind
from daimon.core.ids import HolderKey, IdentityRef, RoomKey, TenantId, check_room
from sqlalchemy import BigInteger, Boolean, Text, bindparam, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncConnection


@dataclass(frozen=True, slots=True)
class Reach:
    """One person's holder keys. ``known``: the directory has facts about the person
    themselves (``dir_people``); ``app``: those facts say they are an app, which reads no
    room."""

    held: frozenset[HolderKey]
    known: bool
    app: bool = False


# Each person asked whom the directory knows, once for each room they read: one they are listed
# in without a history start, or (for a person of the workspace) one open to the whole
# workspace; never a room where their history starts late, and none for an app. A person who
# reads no room is one row with no room, its third column false. The fourth says an app.
_REACH = (
    select(
        literal_column("p.identity_key", Text),
        literal_column("r.room_key", Text),
        literal_column("r.room_key IS NOT NULL", Boolean),
        literal_column("p.origin", Text) == bindparam("app"),
    )
    .select_from(
        text(
            "public.dir_people p LEFT JOIN public.dir_rooms r ON r.tenant_id = p.tenant_id "
            "AND p.origin <> :app AND ("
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
    .where(text("p.tenant_id = :t AND p.identity_key = ANY(CAST(:keys AS text[]))"))
)
_DIRECT_CHATS = (
    select(literal_column("room_key", Text))
    .select_from(text("public.dir_rooms"))
    .where(text("tenant_id = :t AND kind = 'dm' AND room_key = ANY(CAST(:keys AS text[]))"))
)
_GENERATION = (
    select(literal_column("generation", BigInteger))
    .select_from(text("public.dir_generations"))
    .where(text("tenant_id = :t"))
)


async def reach(conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef) -> Reach:
    """The holder keys (``r:<room key>``) of every room this person reads."""
    return (await reaches(conn, tenant_id, [identity]))[identity]


async def reaches(
    conn: AsyncConnection, tenant_id: TenantId, identities: Iterable[IdentityRef]
) -> dict[IdentityRef, Reach]:
    """Each person's ``reach``, in one statement however many people are asked."""
    await scope(conn, tenant_id)
    asked = {identity.key(): identity for identity in identities}
    args = {
        "t": tenant_id,
        "keys": list(asked),
        "app": PlatformOrigin.APP.value,
        "home": PlatformOrigin.HOME.value,
    }
    known: dict[str, set[HolderKey]] = {}
    apps: set[str] = set()
    for key, room, reads, app in (await conn.execute(_REACH, args)).tuples():
        held = known.setdefault(key, set())
        if reads:  # not the LEFT JOIN's NULL row of a person who reads no room
            held.add(room_holder(check_room(room)))
        if app:
            apps.add(key)
    return {
        identity: Reach(frozenset(known.get(key, ())), key in known, key in apps)
        for key, identity in asked.items()
    }


async def rooms_read_by(
    conn: AsyncConnection, tenant_id: TenantId, identity: IdentityRef
) -> set[HolderKey]:
    """The holder keys (``r:<room key>``) of every room this person reads."""
    return set((await reach(conn, tenant_id, identity)).held)


@dataclass(frozen=True, slots=True)
class RoomFacts:
    """A room as the directory knows it: its kind, the people it lists (a late joiner
    included) and the populations it is open to without listing them."""

    kind: RoomKind
    readers: frozenset[IdentityRef]
    populations: frozenset[Population]


_ROOM = (
    select(literal_column("kind", Text))
    .select_from(text("public.dir_rooms"))
    .where(text("tenant_id = :t AND room_key = :k"))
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


async def room_facts(conn: AsyncConnection, tenant_id: TenantId, room: RoomKey) -> RoomFacts | None:
    """Who reads ``room``; None where the directory does not know the room. A population is
    not listed person by person: the room's own key stands for it (``room_holder``)."""
    await scope(conn, tenant_id)
    args = {"t": tenant_id, "k": check_room(room)}
    found = (await conn.execute(_ROOM, args)).scalar()
    kind = None if found is None else _kind(found)
    if kind is None:
        return None  # not known, or of a kind this build does not know: no answer
    listed = (await conn.execute(_LISTED, args)).scalars().all()
    unlisted = (await conn.execute(_UNLISTED, args)).scalars().all()
    return RoomFacts(
        kind,
        frozenset(IdentityRef.parse(key) for key in listed),
        frozenset(Population(p) for p in unlisted),
    )


async def direct_chats(
    conn: AsyncConnection, tenant_id: TenantId, rooms: Iterable[RoomKey]
) -> frozenset[RoomKey]:
    """Which of ``rooms`` are direct chats with the bot (kind ``dm``): rooms a person reads
    that the copy never copies, so never missing from it."""
    await scope(conn, tenant_id)
    keys = sorted({check_room(room) for room in rooms})
    found = (await conn.execute(_DIRECT_CHATS, {"t": tenant_id, "keys": keys})).scalars()
    return frozenset(check_room(key) for key in found)


async def directory_generation(conn: AsyncConnection, tenant_id: TenantId) -> int:
    """The workspace's directory generation: it moves with every publication that changes who
    reads what. Take it BEFORE reading the directory, so a publication in between is caught.
    A workspace with no row is at 1."""
    await scope(conn, tenant_id)
    generation = (await conn.execute(_GENERATION, {"t": tenant_id})).scalar()
    return 1 if generation is None else generation
