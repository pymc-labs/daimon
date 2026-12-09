"""Publishing: a chat process writes what the platform answered about its rooms and people.

Every row starts with the workspace (``tenant_id``) and is written by the app's group under
its row rule for the workspace the transaction names. A room whose readers the platform will
not list (everyone in the workspace can open it) is a population, never an enumeration. The
directory has no time of its own: an answer counts until another replaces it.

Writing compares with what is stored and writes only the difference, a few statements for
the whole answer: a republish with nothing changed writes nothing. Each statement that
changes who reads what moves the workspace's directory generation once (the tables'
statement triggers); a room's or a person's new name moves nothing. Writers of one workspace
wait for each other on its ``dir_workspaces`` row, so each compares with what the one before
it left.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows
from daimon.core.errors import DaimonError
from daimon.core.ids import IdentityRef, RoomKey, TenantId
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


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
class Reader:
    """One person a room lists. ``history_from``: where their history of the room starts, for
    someone who joined late or may view the room but not its history (None: they see the
    whole history)."""

    identity: IdentityRef
    origin: PlatformOrigin
    via: ReaderVia
    history_from: datetime | None = None


@dataclass(frozen=True, slots=True)
class DirectoryRoomReaders:
    """The platform's answer for one room: who it lists and the populations it is open to."""

    room_key: RoomKey
    kind: RoomKind
    readers: frozenset[Reader]
    unlisted: frozenset[Population]
    name: str = ""


@dataclass(frozen=True, slots=True)
class PersonFacts:
    """The platform's answer for one person: where they come from."""

    identity: IdentityRef
    origin: PlatformOrigin
    name: str = ""


#: A reader row's facts: origin, via, and its history start.
_ReaderFacts = tuple[str, str, datetime | None]


@dataclass(frozen=True, slots=True)
class _Rows:
    """The rows of an answer, or of what is stored, keyed as the tables key them."""

    rooms: dict[str, tuple[str, str]]  # room key -> (kind, name)
    readers: dict[tuple[str, str], _ReaderFacts]  # (room, identity) -> facts
    unlisted: set[tuple[str, str]]  # (room, population)
    people: dict[str, tuple[str, str]]  # identity -> (origin, name)


def _rows(rooms: Iterable[DirectoryRoomReaders], people: Iterable[PersonFacts]) -> _Rows:
    """An answer as rows. An app is never a reader; a person listed twice in one room is
    refused, since two answers about one person leave which holds open."""
    out = _Rows({}, {}, set(), {})
    for room in rooms:
        out.rooms[room.room_key] = (room.kind, room.name)
        listed = [r for r in room.readers if r.origin is not PlatformOrigin.APP]
        keys = {r.identity.key() for r in listed}
        if len(keys) != len(listed):
            raise DirectoryRefused(f"the answer for {room.room_key} lists one person twice")
        for r in listed:
            facts = (r.origin.value, r.via.value, r.history_from)
            out.readers[(room.room_key, r.identity.key())] = facts
        out.unlisted.update((room.room_key, p.value) for p in room.unlisted)
    for person in people:
        out.people[person.identity.key()] = (person.origin.value, person.name)
    return out


class _RoomRow(BaseModel):
    room_key: str
    kind: str
    name: str


class _ReaderRow(BaseModel):
    room_key: str
    identity_key: str
    origin: str
    via: str
    history_from: datetime | None


class _UnlistedRow(BaseModel):
    room_key: str
    population: str


class _PersonRow(BaseModel):
    identity_key: str
    origin: str
    name: str


async def _stored(conn: AsyncConnection, tenant_id: TenantId, only: _Rows | None) -> _Rows:
    """What the directory holds for the workspace: everything, or (``only``) the rooms and
    people named there."""
    in_rooms = "" if only is None else " AND room_key = ANY(CAST(:k AS text[]))"
    in_people = "" if only is None else " AND identity_key = ANY(CAST(:i AS text[]))"
    args = {
        "t": tenant_id,
        "k": [] if only is None else sorted(only.rooms),
        "i": [] if only is None else sorted(only.people),
    }
    found = _Rows({}, {}, set(), {})
    for room in await all_rows(
        conn,
        _RoomRow,
        f"SELECT room_key, kind, name FROM public.dir_rooms WHERE tenant_id = :t{in_rooms}",
        args,
    ):
        found.rooms[room.room_key] = (room.kind, room.name)
    for reader in await all_rows(
        conn,
        _ReaderRow,
        "SELECT room_key, identity_key, origin, via, history_from "
        f"FROM public.dir_room_readers WHERE tenant_id = :t{in_rooms}",
        args,
    ):
        found.readers[(reader.room_key, reader.identity_key)] = (
            reader.origin, reader.via, reader.history_from,
        )  # fmt: skip
    for unlisted in await all_rows(
        conn,
        _UnlistedRow,
        f"SELECT room_key, population FROM public.dir_room_unlisted WHERE tenant_id = :t{in_rooms}",
        args,
    ):
        found.unlisted.add((unlisted.room_key, unlisted.population))
    for person in await all_rows(
        conn,
        _PersonRow,
        f"SELECT identity_key, origin, name FROM public.dir_people WHERE tenant_id = :t{in_people}",
        args,
    ):
        found.people[person.identity_key] = (person.origin, person.name)
    return found


def _same_reader(stored: _ReaderFacts, wanted: _ReaderFacts) -> bool:
    """A reader's history start compares by whether it has one: a person who may view a room
    but not its history gets a new start at each read of the platform, and keeps the first."""
    return stored[:2] == wanted[:2] and (stored[2] is None) == (wanted[2] is None)


async def _many(
    conn: AsyncConnection, tenant_id: TenantId, sql: str, columns: Mapping[str, Sequence[object]]
) -> None:
    """One statement over every row, in the order of their keys, or none when there is no
    row."""
    if any(columns.values()):
        await conn.execute(text(sql), {"t": tenant_id, **columns})


async def lock_workspace(conn: AsyncConnection, tenant_id: TenantId) -> tuple[int, int] | None:
    """Take the workspace's ``dir_workspaces`` row (made with an empty name where missing) for
    the rest of the transaction, so writers of one workspace take turns; the mark of main's set
    the directory was last written from, or None."""
    await scope(conn, tenant_id)
    await conn.execute(
        text(
            "INSERT INTO public.dir_workspaces (tenant_id, name) VALUES (:t, '') "
            "ON CONFLICT (tenant_id) DO NOTHING"
        ),
        {"t": tenant_id},
    )
    row = (
        await conn.execute(
            text(
                "SELECT main_generation, main_changes FROM public.dir_workspaces "
                "WHERE tenant_id = :t FOR UPDATE"
            ),
            {"t": tenant_id},
        )
    ).one()
    return None if row[0] is None else (row[0], row[1])


@dataclass(frozen=True, slots=True)
class _Diff:
    """Where an answer differs from what is stored, each list in key order."""

    gone_rooms: list[str]
    gone_people: list[str]
    new_rooms: list[str]
    renamed: list[str]
    gone_readers: list[tuple[str, str]]
    new_readers: list[tuple[str, str]]
    moved_readers: list[tuple[str, str]]
    gone_unlisted: list[tuple[str, str]]
    new_unlisted: list[tuple[str, str]]
    new_people: list[str]
    moved_people: list[str]


def _diff(have: _Rows, want: _Rows, *, whole: bool) -> _Diff:
    kept = set(want.rooms)
    return _Diff(
        gone_rooms=sorted(set(have.rooms) - kept) if whole else [],
        gone_people=sorted(set(have.people) - set(want.people)) if whole else [],
        new_rooms=sorted(k for k in want.rooms if k not in have.rooms),
        renamed=sorted(k for k in want.rooms if k in have.rooms and have.rooms[k] != want.rooms[k]),
        gone_readers=sorted(k for k in have.readers if k[0] in kept and k not in want.readers),
        new_readers=sorted(k for k in want.readers if k not in have.readers),
        moved_readers=sorted(
            k
            for k, facts in want.readers.items()
            if k in have.readers and not _same_reader(have.readers[k], facts)
        ),
        gone_unlisted=sorted(k for k in have.unlisted if k[0] in kept and k not in want.unlisted),
        new_unlisted=sorted(want.unlisted - have.unlisted),
        new_people=sorted(k for k in want.people if k not in have.people),
        moved_people=sorted(
            k for k in want.people if k in have.people and have.people[k] != want.people[k]
        ),
    )


def _reach_changed(d: _Diff, have: _Rows, want: _Rows) -> bool:
    """Whether who reads what changed: a new name alone changes nobody's reach."""
    return bool(
        d.gone_rooms
        or d.gone_people
        or d.new_rooms
        or d.gone_readers
        or d.new_readers
        or d.moved_readers
        or d.gone_unlisted
        or d.new_unlisted
        or d.new_people
        or any(have.rooms[k][0] != want.rooms[k][0] for k in d.renamed)
        or any(have.people[k][0] != want.people[k][0] for k in d.moved_people)
    )


async def _delete(conn: AsyncConnection, tenant_id: TenantId, d: _Diff) -> None:
    await _many(
        conn,
        tenant_id,
        "DELETE FROM public.dir_rooms WHERE tenant_id = :t AND room_key = ANY(CAST(:k AS text[]))",
        {"k": list(d.gone_rooms)},
    )
    await _many(
        conn,
        tenant_id,
        "DELETE FROM public.dir_people "
        "WHERE tenant_id = :t AND identity_key = ANY(CAST(:i AS text[]))",
        {"i": list(d.gone_people)},
    )
    await _many(
        conn,
        tenant_id,
        "DELETE FROM public.dir_room_readers d USING unnest(CAST(:k AS text[]), "
        "CAST(:i AS text[])) AS g(k, i) "
        "WHERE d.tenant_id = :t AND d.room_key = g.k AND d.identity_key = g.i",
        {"k": [k for k, _ in d.gone_readers], "i": [i for _, i in d.gone_readers]},
    )
    await _many(
        conn,
        tenant_id,
        "DELETE FROM public.dir_room_unlisted d USING unnest(CAST(:k AS text[]), "
        "CAST(:p AS text[])) AS g(k, p) "
        "WHERE d.tenant_id = :t AND d.room_key = g.k AND d.population = g.p",
        {"k": [k for k, _ in d.gone_unlisted], "p": [p for _, p in d.gone_unlisted]},
    )


async def _write_rooms(conn: AsyncConnection, tenant_id: TenantId, d: _Diff, want: _Rows) -> None:
    for sql, keys in (
        (
            "UPDATE public.dir_rooms d SET kind = g.c, name = g.n FROM unnest("
            "CAST(:k AS text[]), CAST(:c AS text[]), CAST(:n AS text[])) AS g(k, c, n) "
            "WHERE d.tenant_id = :t AND d.room_key = g.k",
            d.renamed,
        ),
        (
            "INSERT INTO public.dir_rooms (tenant_id, room_key, kind, name) "
            "SELECT :t, g.k, g.c, g.n FROM unnest(CAST(:k AS text[]), CAST(:c AS text[]), "
            "CAST(:n AS text[])) AS g(k, c, n)",
            d.new_rooms,
        ),
    ):
        await _many(
            conn,
            tenant_id,
            sql,
            {
                "k": list(keys),
                "c": [want.rooms[k][0] for k in keys],
                "n": [want.rooms[k][1] for k in keys],
            },
        )
    await _many(
        conn,
        tenant_id,
        "INSERT INTO public.dir_room_unlisted (tenant_id, room_key, population) "
        "SELECT :t, g.k, g.p FROM unnest(CAST(:k AS text[]), CAST(:p AS text[])) AS g(k, p)",
        {"k": [k for k, _ in d.new_unlisted], "p": [p for _, p in d.new_unlisted]},
    )


async def _write_readers(conn: AsyncConnection, tenant_id: TenantId, d: _Diff, want: _Rows) -> None:
    for sql, keys in (
        (
            "UPDATE public.dir_room_readers d SET origin = g.o, via = g.v, history_from = g.h "
            "FROM unnest(CAST(:k AS text[]), CAST(:i AS text[]), CAST(:o AS text[]), "
            "CAST(:v AS text[]), CAST(:h AS timestamptz[])) AS g(k, i, o, v, h) "
            "WHERE d.tenant_id = :t AND d.room_key = g.k AND d.identity_key = g.i",
            d.moved_readers,
        ),
        (
            "INSERT INTO public.dir_room_readers "
            "(tenant_id, room_key, identity_key, origin, via, history_from) "
            "SELECT :t, g.k, g.i, g.o, g.v, g.h FROM unnest(CAST(:k AS text[]), "
            "CAST(:i AS text[]), CAST(:o AS text[]), CAST(:v AS text[]), "
            "CAST(:h AS timestamptz[])) AS g(k, i, o, v, h)",
            d.new_readers,
        ),
    ):
        await _many(
            conn,
            tenant_id,
            sql,
            {
                "k": [k for k, _ in keys],
                "i": [i for _, i in keys],
                "o": [want.readers[k][0] for k in keys],
                "v": [want.readers[k][1] for k in keys],
                "h": [want.readers[k][2] for k in keys],
            },
        )


async def _write_people(conn: AsyncConnection, tenant_id: TenantId, d: _Diff, want: _Rows) -> None:
    for sql, keys in (
        (
            "UPDATE public.dir_people d SET origin = g.o, name = g.n FROM unnest("
            "CAST(:i AS text[]), CAST(:o AS text[]), CAST(:n AS text[])) AS g(i, o, n) "
            "WHERE d.tenant_id = :t AND d.identity_key = g.i",
            d.moved_people,
        ),
        (
            "INSERT INTO public.dir_people (tenant_id, identity_key, origin, name) "
            "SELECT :t, g.i, g.o, g.n FROM unnest(CAST(:i AS text[]), CAST(:o AS text[]), "
            "CAST(:n AS text[])) AS g(i, o, n)",
            d.new_people,
        ),
    ):
        await _many(
            conn,
            tenant_id,
            sql,
            {
                "i": list(keys),
                "o": [want.people[k][0] for k in keys],
                "n": [want.people[k][1] for k in keys],
            },
        )


async def write_answer(
    conn: AsyncConnection,
    tenant_id: TenantId,
    rooms: Sequence[DirectoryRoomReaders],
    people: Sequence[PersonFacts],
    *,
    whole: bool,
) -> bool:
    """Write ``rooms`` and ``people`` where they differ from what is stored, in the caller's
    transaction, after ``lock_workspace``. ``whole``: they are everything the workspace has,
    and every room and person stored but not in them is deleted. Whether who reads what
    changed."""
    want = _rows(rooms, people)
    have = await _stored(conn, tenant_id, None if whole else want)
    d = _diff(have, want, whole=whole)
    await _delete(conn, tenant_id, d)
    await _write_rooms(conn, tenant_id, d, want)
    await _write_readers(conn, tenant_id, d, want)
    await _write_people(conn, tenant_id, d, want)
    return _reach_changed(d, have, want)


async def publish_room(
    conn: AsyncConnection, tenant_id: TenantId, answer: DirectoryRoomReaders
) -> bool:
    """Publish one room's answer in the caller's transaction, where it differs from what is
    stored. Whether who reads the room changed (a new name alone changes nobody's reach)."""
    await lock_workspace(conn, tenant_id)
    return await write_answer(conn, tenant_id, [answer], [], whole=False)


async def publish_people(
    conn: AsyncConnection, tenant_id: TenantId, facts: Iterable[PersonFacts]
) -> None:
    """Add or update each person's facts. Nobody is removed here: a person who left is out
    of a room once it is published without them, and out of the workspace once a whole
    answer is published without them."""
    await lock_workspace(conn, tenant_id)
    await write_answer(conn, tenant_id, [], list(facts), whole=False)
