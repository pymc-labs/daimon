"""Publishing: a chat process writes what the platform answered about its rooms and people.

Every row starts with the workspace (``tenant_id``) and is written by the app's group under
its row rule for the workspace the transaction names. A room whose readers the platform will
not list (everyone in the workspace can open it) is a population, never an enumeration. A
refresh whose facts are unchanged writes only the room's name and freshness, in place;
changed facts replace the room whole, in one transaction. Each change of who reads what, and
an answer that now holds for less time, moves the workspace's directory generation (the
tables' triggers).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Literal

from daimon.core.audience import scope
from daimon.core.errors import DaimonError
from daimon.core.ids import IdentityRef, RoomKey, TenantId
from sqlalchemy import DateTime, Text, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncConnection

DEFAULT_TTL = timedelta(minutes=10)
"""The longest an answer counts, whatever freshness it claims."""


class PlatformOrigin(StrEnum):
    """Where a person comes from, as the platform says: a member of the workspace, a guest,
    someone of another organisation, an app (never a reader), or not known."""

    HOME = "home"
    GUEST = "guest"
    EXTERNAL = "external"
    APP = "app"
    UNKNOWN = "unknown"


class ReaderVia(StrEnum):
    """Why a person reads a room: they are in it, a permission lets them, the whole workspace
    may, or they moderate it."""

    MEMBER = "member"
    PERMISSION = "permission"
    WORKSPACE = "workspace"
    MODERATOR = "moderator"


class Population(StrEnum):
    """Who reads a room without being listed: so far only every full member of the workspace."""

    WORKSPACE_FULL_MEMBERS = "workspace_full_members"


RoomKind = Literal["channel", "dm"]
"""A shared room (a channel or a thread in one), or a direct chat."""


class DirectoryRefused(DaimonError, ValueError):
    """An answer the directory cannot hold; nothing of it was written."""

    code: Literal["reader_twice"] = "reader_twice"


@dataclass(frozen=True, slots=True)
class Freshness:
    """When the platform was read, and until when its answer may stand."""

    read_at: datetime
    valid_until: datetime


@dataclass(frozen=True, slots=True)
class Reader:
    """One person a room lists. ``history_from``: where their history of the room starts, for
    someone who joined late (None: they see the whole history)."""

    identity: IdentityRef
    origin: PlatformOrigin
    via: ReaderVia
    history_from: datetime | None = None


@dataclass(frozen=True, slots=True)
class DirectoryRoomReaders:
    """The platform's answer for one room: who it lists, the populations it is open to, and
    how fresh the answer is."""

    room_key: RoomKey
    kind: RoomKind
    readers: frozenset[Reader]
    unlisted: frozenset[Population]
    freshness: Freshness
    name: str = ""


@dataclass(frozen=True, slots=True)
class PersonFacts:
    """The platform's answer for one person: where they come from, and how fresh it is."""

    identity: IdentityRef
    origin: PlatformOrigin
    freshness: Freshness
    name: str = ""


async def publish_workspace(
    conn: AsyncConnection,
    tenant_id: TenantId,
    name: str,
    *,
    now: datetime,
    ttl: timedelta = DEFAULT_TTL,
) -> None:
    """Record that the workspace's directory was read at ``now``, and until when it holds."""
    await scope(conn, tenant_id)
    await conn.execute(
        text(
            "INSERT INTO public.dir_workspaces (tenant_id, name, read_at, valid_until) "
            "VALUES (:t, :n, :r, :v) ON CONFLICT (tenant_id) DO UPDATE SET "
            "name = excluded.name, read_at = excluded.read_at, valid_until = excluded.valid_until"
        ),
        {"t": tenant_id, "n": name, "r": now, "v": now + ttl},
    )


@dataclass(frozen=True, slots=True)
class _ReaderRow:
    identity_key: str
    origin: str
    via: str
    history_from: datetime | None


@dataclass(frozen=True, slots=True)
class _RoomFacts:
    """What decides who reads a room, as rows hold it: comparable with what is stored. The
    room's name is not among them: a new name changes nobody's reach."""

    kind: str
    readers: tuple[_ReaderRow, ...]
    unlisted: tuple[str, ...]


def _facts(answer: DirectoryRoomReaders) -> _RoomFacts:
    """The answer's facts. An app is never a reader; a person listed twice is refused, since
    two answers about one person leave which holds open."""
    rows = sorted(
        (
            _ReaderRow(r.identity.key(), r.origin.value, r.via.value, r.history_from)
            for r in answer.readers
            if r.origin is not PlatformOrigin.APP
        ),
        key=lambda r: r.identity_key,
    )
    keys = [r.identity_key for r in rows]
    if len(set(keys)) != len(keys):
        raise DirectoryRefused(f"the answer for {answer.room_key} lists one person twice")
    unlisted = tuple(sorted(p.value for p in answer.unlisted))
    return _RoomFacts(answer.kind, tuple(rows), unlisted)


_ROOM_HEAD = (
    select(literal_column("kind", Text), literal_column("read_at", DateTime(timezone=True)))
    .select_from(text("public.dir_rooms"))
    .where(text("tenant_id = :t AND room_key = :k"))
)
_ROOM_READERS = (
    select(
        literal_column("identity_key", Text),
        literal_column("origin", Text),
        literal_column("via", Text),
        literal_column("history_from", DateTime(timezone=True)),
    )
    .select_from(text("public.dir_room_readers"))
    .where(text("tenant_id = :t AND room_key = :k"))
    .order_by(text("identity_key"))
)
_ROOM_UNLISTED = (
    select(literal_column("population", Text))
    .select_from(text("public.dir_room_unlisted"))
    .where(text("tenant_id = :t AND room_key = :k"))
    .order_by(text("population"))
)


async def _stored_facts(
    conn: AsyncConnection, args: Mapping[str, object]
) -> tuple[_RoomFacts, datetime] | None:
    """The room's facts as the directory holds them now and when the platform was read for
    them, or None for a room it does not hold."""
    head = (await conn.execute(_ROOM_HEAD, dict(args))).tuples().first()
    if head is None:
        return None
    kind, read_at = head
    readers = (await conn.execute(_ROOM_READERS, dict(args))).tuples().all()
    unlisted = (await conn.execute(_ROOM_UNLISTED, dict(args))).scalars().all()
    facts = _RoomFacts(kind, tuple(_ReaderRow(*row) for row in readers), tuple(unlisted))
    return facts, read_at


async def _replace_room(
    conn: AsyncConnection,
    args: Mapping[str, object],
    name: str,
    facts: _RoomFacts,
    fresh: Freshness,
) -> None:
    """The room whole: its row, its readers and its populations, in place of what was there."""
    await conn.execute(
        text("DELETE FROM public.dir_rooms WHERE tenant_id = :t AND room_key = :k"), dict(args)
    )
    await conn.execute(
        text(
            "INSERT INTO public.dir_rooms (tenant_id, room_key, name, kind, read_at, valid_until) "
            "VALUES (:t, :k, :n, :c, :r, :v)"
        ),
        {**args, "n": name, "c": facts.kind, "r": fresh.read_at, "v": fresh.valid_until},
    )
    await conn.execute(
        text(
            "INSERT INTO public.dir_room_readers "
            "(tenant_id, room_key, identity_key, origin, via, history_from) "
            "SELECT :t, :k, r.i, r.o, r.v, r.h FROM unnest(CAST(:i AS text[]), "
            "CAST(:o AS text[]), CAST(:v AS text[]), CAST(:h AS timestamptz[])) AS r(i, o, v, h)"
        ),
        {
            **args,
            "i": [r.identity_key for r in facts.readers],
            "o": [r.origin for r in facts.readers],
            "v": [r.via for r in facts.readers],
            "h": [r.history_from for r in facts.readers],
        },
    )
    await conn.execute(
        text(
            "INSERT INTO public.dir_room_unlisted (tenant_id, room_key, population) "
            "SELECT :t, :k, p FROM unnest(CAST(:p AS text[])) AS p"
        ),
        {**args, "p": list(facts.unlisted)},
    )


async def publish_room(
    conn: AsyncConnection,
    tenant_id: TenantId,
    answer: DirectoryRoomReaders,
    *,
    now: datetime,
    ttl: timedelta = DEFAULT_TTL,
) -> bool:
    """Publish one room's answer in the caller's transaction. Returns True when who reads the
    room changed (it was replaced whole), False when only its name or freshness moved, in
    place, or nothing was written.

    Publications of one room wait for each other, so each compares against what the one
    before it left, and an answer read before the one stored is dropped: the newest read
    stands. The answer counts until the earlier of its own ``valid_until`` and
    ``now + ttl``."""
    await scope(conn, tenant_id)
    args: Mapping[str, object] = {"t": tenant_id, "k": answer.room_key}
    await conn.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:l, 0))"),
        {"l": f"daimon.directory.room:{tenant_id}:{answer.room_key}"},
    )
    facts = _facts(answer)
    fresh = Freshness(answer.freshness.read_at, min(answer.freshness.valid_until, now + ttl))
    stored = await _stored_facts(conn, args)
    if stored is not None and stored[1] > fresh.read_at:
        return False
    if stored is not None and stored[0] == facts:
        await conn.execute(
            text(
                "UPDATE public.dir_rooms SET name = :n, read_at = :r, valid_until = :v "
                "WHERE tenant_id = :t AND room_key = :k"
            ),
            {**args, "n": answer.name, "r": fresh.read_at, "v": fresh.valid_until},
        )
        return False
    await _replace_room(conn, args, answer.name, facts, fresh)
    return True


async def publish_people(
    conn: AsyncConnection,
    tenant_id: TenantId,
    facts: Iterable[PersonFacts],
    *,
    now: datetime,
    ttl: timedelta = DEFAULT_TTL,
) -> None:
    """Add or update each person's facts; facts read before the ones stored are dropped.
    Nobody is removed here: a person who left is out of a room once it is published without
    them, and reads nothing once their facts expire."""
    await scope(conn, tenant_id)
    people = list(facts)
    await conn.execute(
        text(
            "INSERT INTO public.dir_people "
            "(tenant_id, identity_key, name, origin, read_at, valid_until) "
            "SELECT :t, p.i, p.n, p.o, p.r, p.v FROM unnest(CAST(:i AS text[]), "
            "CAST(:n AS text[]), CAST(:o AS text[]), CAST(:r AS timestamptz[]), "
            "CAST(:v AS timestamptz[])) AS p(i, n, o, r, v) "
            "ON CONFLICT (tenant_id, identity_key) DO UPDATE SET name = excluded.name, "
            "origin = excluded.origin, read_at = excluded.read_at, "
            "valid_until = excluded.valid_until "
            "WHERE public.dir_people.read_at <= excluded.read_at"
        ),
        {
            "t": tenant_id,
            "i": [f.identity.key() for f in people],
            "n": [f.name for f in people],
            "o": [f.origin.value for f in people],
            "r": [f.freshness.read_at for f in people],
            "v": [min(f.freshness.valid_until, now + ttl) for f in people],
        },
    )
