"""A Discord server's directory: who reads each room, from main's read of the server, written
whole under the mark of main's set it came from.

The rooms are Discord's rooms by type (`daimon.core.audience_facts.ROOM_TYPES`); no thread is a
room, so a public thread reads as its parent and a private thread reads nothing. Who reads a
room is Discord's own permission rule, one person at a time: View Channel with Read Message
History is a reader, View Channel alone a reader whose history starts at the read. A room
every person of the server reads whole is the population of the workspace's full members,
never a list. A direct chat with the bot is a room of kind ``dm`` that lists its one person.
Bots are apps: never readers.

A publication is written whole or not at all, in one transaction: it claims the workspace's
row first, so publications of one workspace take turns; one older than the stored mark writes
nothing (superseded). An accepted one writes the difference with what is stored, every room
and person in key order, and records main's mark and withdrawal count with it. Last, it holds
the workspace's features (`hold_features`) and reads Server history: off, nothing of it is
committed (off); on, a change of the switch waits for its commit.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from daimon.core.audience import scope
from daimon.core.audience_facts import ROOM_TYPES, AudienceChannel, AudienceMember
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.directory.publish import (
    DirectoryRoomReaders,
    PersonFacts,
    PlatformOrigin,
    Population,
    Reader,
    ReaderVia,
    lock_workspace,
    write_answer,
)
from daimon.core.features.lock import hold_features
from daimon.core.ids import TenantId, discord_room, person_identity
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = [
    "DirectMessage",
    "DiscordDirectory",
    "Outcome",
    "claim_publication",
    "discord_directory",
    "publish_discord_directory",
    "record_main_set",
]

Outcome = Literal["written", "superseded", "off"]
"""What a publication did: written, older than the stored one, or Server history was off."""

_VIEW = DISCORD_VIEW_CHANNEL
_READ = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY


@dataclass(frozen=True, slots=True)
class DirectMessage:
    """A direct chat between the bot and one person of the server: its channel and the
    person's user id (``direct_message_conversations``)."""

    channel_id: str
    user_id: str


@dataclass(frozen=True, slots=True)
class DiscordDirectory:
    """A server's whole directory: every room and every person, in key order."""

    rooms: tuple[DirectoryRoomReaders, ...]
    people: tuple[PersonFacts, ...]


def _access(
    guild_id: str,
    role_permissions: Mapping[str, int],
    people: Sequence[DiscordMember],
    channel: AudienceChannel,
) -> dict[str, int]:
    """Each person's View Channel and Read Message History bits in the room. People who share
    roles, owner and timeout standing and have no overwrite of their own share one answer."""
    named = {o.id for o in channel.overwrites if o.type == 1}
    answers: dict[tuple[frozenset[str], bool, bool], int] = {}

    def bits(person: DiscordMember) -> int:
        base = discord_base_permissions(
            person, guild_id=guild_id, role_permissions=role_permissions
        )
        held = discord_channel_permissions(
            person, guild_id=guild_id, base_permissions=base, overwrites=channel.overwrites
        )
        return _READ if held & DISCORD_ADMINISTRATOR else held & _READ

    out: dict[str, int] = {}
    for person in people:
        if person.user_id in named:
            out[person.user_id] = bits(person)
            continue
        group = (person.role_ids, person.is_owner, person.timed_out)
        if group not in answers:
            answers[group] = bits(person)
        out[person.user_id] = answers[group]
    return out


def discord_directory(
    *,
    guild_id: str,
    role_permissions: Mapping[str, int],
    channels: Iterable[AudienceChannel],
    members: Iterable[AudienceMember],
    direct_messages: Iterable[DirectMessage],
    read_at: datetime,
) -> DiscordDirectory:
    """The server's directory from one full read of it, started at ``read_at`` (the history
    start of a person who may view a room but not its history). Pure."""
    everyone = list(members)
    people = [
        DiscordMember(
            m.user_id, m.role_ids - {guild_id}, is_owner=m.is_owner, timed_out=m.timed_out
        )
        for m in everyone
        if not m.is_bot
    ]
    who = {p.user_id: person_identity("discord", guild_id, p.user_id) for p in everyone}
    rooms: list[DirectoryRoomReaders] = []
    for channel in channels:
        if channel.type not in ROOM_TYPES:
            continue
        access = _access(guild_id, role_permissions, people, channel)
        key = discord_room(guild_id, channel.id)
        if people and all(bits == _READ for bits in access.values()):
            rooms.append(
                DirectoryRoomReaders(
                    key,
                    "channel",
                    frozenset(),
                    frozenset({Population.WORKSPACE_FULL_MEMBERS}),
                    channel.name,
                )
            )
            continue
        readers = frozenset(
            Reader(
                who[user],
                PlatformOrigin.HOME,
                ReaderVia.PERMISSION,
                None if bits == _READ else read_at,
            )
            for user, bits in access.items()
            if bits & _VIEW
        )
        rooms.append(DirectoryRoomReaders(key, "channel", readers, frozenset(), channel.name))
    in_server = {p.user_id for p in people}
    for dm in direct_messages:
        if dm.user_id in in_server:
            reader = Reader(who[dm.user_id], PlatformOrigin.HOME, ReaderVia.MEMBER)
            room = discord_room(guild_id, dm.channel_id)
            rooms.append(DirectoryRoomReaders(room, "dm", frozenset({reader}), frozenset()))
    facts = [
        PersonFacts(who[m.user_id], PlatformOrigin.APP if m.is_bot else PlatformOrigin.HOME)
        for m in everyone
    ]
    return DiscordDirectory(
        tuple(sorted(rooms, key=lambda r: r.room_key)),
        tuple(sorted(facts, key=lambda p: p.identity.key())),
    )


async def claim_publication(
    conn: AsyncConnection, tenant_id: TenantId, *, main_mark: tuple[int, int]
) -> bool:
    """Take the workspace's directory for this transaction; False when it was already written
    from a set newer than ``main_mark`` (generation, changes), which this one must not replace.
    A set merely behind main is written: a read refuses it until main's next one lands."""
    stored = await lock_workspace(conn, tenant_id)
    return stored is None or stored <= main_mark


async def record_main_set(
    conn: AsyncConnection,
    tenant_id: TenantId,
    *,
    main_mark: tuple[int, int],
    withdrawals: int,
) -> None:
    """Record the mark and withdrawal count of main's set the directory was written from, in
    the publication's transaction."""
    await scope(conn, tenant_id)
    await conn.execute(
        text(
            "UPDATE public.dir_workspaces SET main_generation = :g, main_changes = :c, "
            "main_withdrawals = :w WHERE tenant_id = :t"
        ),
        {"t": tenant_id, "g": main_mark[0], "c": main_mark[1], "w": withdrawals},
    )


class _Unwritten(Exception):
    """Rolls the publication's savepoint back: nothing of it is committed."""

    def __init__(self, outcome: Outcome) -> None:
        self.outcome: Outcome = outcome


async def publish_discord_directory(
    conn: AsyncConnection,
    tenant_id: TenantId,
    directory: DiscordDirectory,
    *,
    main_mark: tuple[int, int],
    main_withdrawals: int,
    copies: Callable[[AsyncConnection], Awaitable[bool]],
) -> Outcome:
    """Write ``directory`` whole for main's set ``main_mark`` in the caller's transaction:
    claim, write and record, then hold the workspace's features and ask ``copies`` (whether
    Server history is on for the workspace) on the same connection. Superseded or off, nothing of
    it stays. Only the read and the caller's commit follow the hold: a feature writer that
    holds the `tenants` row may wait on it, and the writes before it may wait on that row."""
    try:
        async with conn.begin_nested():
            if not await claim_publication(conn, tenant_id, main_mark=main_mark):
                raise _Unwritten("superseded")
            await write_answer(conn, tenant_id, directory.rooms, directory.people, whole=True)
            await record_main_set(
                conn, tenant_id, main_mark=main_mark, withdrawals=main_withdrawals
            )
            await hold_features(conn, tenant_id)
            if not await copies(conn):
                raise _Unwritten("off")
    except _Unwritten as unwritten:
        return unwritten.outcome
    return "written"
