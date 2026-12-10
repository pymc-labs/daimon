"""What `daimon sources start` reads from Discord and writes: the server's rooms by name, and a
started source with its work row.

`plan_source` asks through the planning client (no source, no lease): the server, the bot as
a member, the channels and one member (to learn whether the bot may list members). The copy
starts unreadable (`start_discord_source`): the source is `started` and its work row written,
so the worker copies it at its next pass and nobody reads it until `publish`. Starting again
replaces the left-out list: each room newly left out has its days, threads, positions, pending
threads, marks and listing row deleted in the transaction that records the list, which also
raises the lease's number, so a copy holding that room's answer commits nothing. Its days go the
way every removal of a copied day goes, held for review and removed
(`daimon.data.copy.review`), with the command as the operator's approval: no digest, and the
delete limit does not apply. A server has
one source (`SERVER_SOURCE`): `start` never makes a second beside one that is retired, purging
or purged.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.audience import scope
from daimon.core.channel_visibility import DiscordMember
from daimon.core.config import Settings
from daimon.core.data_store.query import first_row
from daimon.core.errors import DaimonError
from daimon.core.ids import SourceId, TenantId, discord_room
from daimon.data.connectors.discord import (
    THREAD_PARENTS,
    DiscordClient,
    Guild,
    Member,
    Refused,
    bot_member,
    member_reads,
)
from daimon.data.connectors.discord import (
    Channel as WireChannel,
)
from daimon.data.copy import (
    DEMO_CHAT_ROWS,
    LIVE,
    LOCK_WORK,
    FeatureOff,
    NotStarted,
    demo_chat_on,
    forget_room,
    remove_days,
)
from daimon.data.store import Publication
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

#: Channel types whose own messages are copied, and those whose posts are threads.
FORUM: Final = 15
MEDIA: Final = 16


class UnknownRooms(DaimonError):
    """`--exclude` names a room the server does not have."""

    code: Literal["unknown_rooms"] = "unknown_rooms"

    def __init__(self, names: Collection[str]) -> None:
        super().__init__(", ".join(sorted(names)))
        self.names: tuple[str, ...] = tuple(sorted(names))


@dataclass(frozen=True, slots=True)
class Channel:
    """A room of the server as `start` shows it."""

    id: str
    name: str
    kind: int
    private: bool
    """Everyone lacks View Channel."""
    bot_reads: bool


@dataclass(frozen=True, slots=True)
class SourcePlan:
    """What `start` will copy: the server, its rooms, the ones left out (by id), and whether
    the bot may list the server's members (Server Members)."""

    guild_id: str
    guild_name: str
    channels: tuple[Channel, ...]
    excluded: frozenset[str]
    members_listed: bool

    def copied(self) -> tuple[Channel, ...]:
        return tuple(c for c in self.channels if c.bot_reads and c.id not in self.excluded)


async def plan_source(
    client: DiscordClient, guild_id: str, *, exclude: Collection[str]
) -> SourcePlan:
    """The server's rooms as the bot reads them now, and which of them `exclude` (names or
    ids) leaves out. Raises `UnknownRooms` when `exclude` names a room the server lacks."""
    bot = await client.bot_user_id()
    guild = await client.fetch(f"/guilds/{guild_id}", Guild)
    me = await client.fetch(f"/guilds/{guild_id}/members/{bot}", Member)
    found = await client.fetch_all(f"/guilds/{guild_id}/channels", WireChannel)
    try:
        _ = await client.fetch_all(f"/guilds/{guild_id}/members", Member, {"limit": "1"})
        members_listed = True
    except Refused:
        members_listed = False
    member = bot_member(bot, guild, me.roles)
    everyone = DiscordMember("0", frozenset())
    channels = tuple(
        Channel(
            c.id,
            c.name,
            c.type,
            not member_reads(everyone, guild, c.permission_overwrites, view_only=True),
            member_reads(member, guild, c.permission_overwrites, view_only=False),
        )
        for c in sorted(found, key=lambda c: (c.position, c.name, c.id))
        if c.type in THREAD_PARENTS
    )
    wanted = set(exclude)
    excluded = frozenset(c.id for c in channels if c.id in wanted or c.name in wanted)
    unknown = wanted - {c.id for c in channels} - {c.name for c in channels}
    if unknown:
        raise UnknownRooms(unknown)
    return SourcePlan(guild.id, guild.name, channels, excluded, members_listed)


@dataclass(frozen=True, slots=True)
class Started:
    """What `start` wrote: the source, and the stored days removed from each room newly left
    out, by channel id."""

    source: SourceId
    removed: Mapping[str, int]


class _Feature(BaseModel):
    model_config = ConfigDict(frozen=True)

    features: str


class _Existing(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: SourceId
    publication: Publication
    excluded: list[str]


#: The workspace's source of a Discord server, in whatever state: `start` makes one and never
#: a second, so every command finds the same one. A live one comes first.
SERVER_SOURCE: Final = (
    "SELECT id, publication, excluded FROM data.sources WHERE kind = 'discord' "
    "AND connection = :g AND status = 'active' "
    "ORDER BY publication IN ('started', 'published') DESC, id LIMIT 1"
)
_DEMO_CHAT = f"SELECT {DEMO_CHAT_ROWS} AS features"
_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('daimon.sources:' || :g, 0))"
_NEW = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication, excluded) "
    "VALUES (:i, :t, 'discord', :g, 'started', :x)"
)
#: The source, read again and locked once its work row is held: the order every writer of both
#: takes them in (`LOCK_WORK`).
_LOCK_SOURCE = "SELECT id, publication, excluded FROM data.sources WHERE id = :i FOR UPDATE"
_EXCLUDE = "UPDATE data.sources SET excluded = :x WHERE id = :i"
_WORK = (
    "INSERT INTO data.source_work (source_id, tenant_id) VALUES (:i, :t) "
    "ON CONFLICT (source_id) DO NOTHING"
)
#: A copy in flight that holds a newly left-out room's answer commits nothing more.
_RAISE_LEASE = (
    "UPDATE data.source_work SET lease_epoch = lease_epoch + 1, lease_holder = NULL, "
    "lease_until = NULL WHERE source_id = :i"
)


async def demo_chat(conn: AsyncConnection, settings: Settings, tenant: TenantId) -> bool:
    """Server history in the workspace, read now in the caller's transaction, by main's rule."""
    await scope(conn, tenant)
    row = await first_row(conn, _Feature, _DEMO_CHAT, {})
    return row is not None and demo_chat_on(settings, tenant, row.features)


async def start_discord_source(
    store: AsyncEngine, settings: Settings, tenant: TenantId, plan: SourcePlan
) -> Started:
    """Start copying the server, or replace its left-out list, in one transaction that takes an
    existing source's work row before its row, as every writer of both does; a room newly left
    out has its stored days removed. Raises `FeatureOff` when Server history is off, and
    `NotStarted` when the server's source is retired, purging or purged, writing nothing."""
    g = plan.guild_id
    async with store.begin() as conn:
        if not await demo_chat(conn, settings, tenant):
            raise FeatureOff(f"Server history is off in workspace {tenant}")
        await conn.execute(text(_LOCK), {"g": g})
        have = await first_row(conn, _Existing, SERVER_SOURCE, {"g": g})
        if have is not None:
            await conn.execute(LOCK_WORK, {"s": have.id})
            have = await first_row(conn, _Existing, _LOCK_SOURCE, {"i": have.id})
        if have is not None and have.publication not in LIVE:
            raise NotStarted(f"the source of server {g} is {have.publication}")
        left_out = sorted(plan.excluded)
        if have is None:
            source = SourceId(uuid.uuid4())
            await conn.execute(text(_NEW), {"i": source, "t": tenant, "g": g, "x": left_out})
            before: set[str] = set()
        else:
            source = have.id
            await conn.execute(text(_EXCLUDE), {"i": source, "x": left_out})
            before = set(have.excluded)
        await conn.execute(text(_WORK), {"i": source, "t": tenant})
        newly = plan.excluded - before
        removed: dict[str, int] = {}
        if newly:
            await conn.execute(text(_RAISE_LEASE), {"i": source})
            for channel in sorted(newly):
                room = discord_room(g, channel)
                held = await forget_room(conn, tenant, source, channel, room)
                removed[channel] = await remove_days(conn, tenant, source, held, approved=held)
    return Started(source, removed)
