"""Which rooms of a Discord server the copy reads, and how a copied day reads.

The copy reads every text and announcement channel the bot may read by Discord's own rule
(`discord_channel_permissions` on the bot as a member), their public threads, and the posts
of forum and media channels it may read; never a room the bot cannot read, never one left
out. A day is one record per room: a line per kept message, `HH:MM name: text`, a user
mention as `@name`, an attachment as `[file: name]` with its message's link, never the file's
address. A thread's days are held by its parent's key.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Final

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.ids import RoomKey, SourceId, TenantId, discord_room
from daimon.data.connectors.chat import chunk_lines
from daimon.data.connectors.discord.wire import Channel, Guild, Message, Overwrite
from daimon.data.copy import day_id
from daimon.data.store import CHAT_WINDOW, RecordIn

#: Channel types with messages of their own: text and announcement.
TEXT_ROOMS: Final = frozenset({0, 5})
#: Channel types whose threads are copied: those, and forum and media, whose posts are threads.
THREAD_PARENTS: Final = frozenset({0, 5, 15, 16})
#: Public threads: an announcement thread and a public thread. A private thread is never read.
PUBLIC_THREADS: Final = frozenset({10, 11})
#: Message types that are content: a message, a reply, a slash command, an app command.
KEPT_MESSAGES: Final = frozenset({0, 19, 20, 23})
#: Where a message's link points: Discord's own app, never an attachment's address.
_MESSAGE_LINK: Final = "https://discord.com/channels"
_READ: Final = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY


@dataclass(frozen=True, slots=True)
class Room:
    """A room the copy reads: its key, the key that holds its days, its channel and name, and
    its newest message as listed (None when it has none)."""

    key: RoomKey
    holder: RoomKey
    channel_id: str
    name: str
    head: str | None


@dataclass(frozen=True, slots=True)
class Inventory:
    """One listing of the server at the start of a run: the rooms with days of their own (by
    key), every channel the server lists, and the readable thread parents (by channel id)."""

    rooms: Mapping[RoomKey, Room]
    channel_ids: frozenset[str]
    readable_parents: Mapping[str, Room]


def member_reads(
    member: DiscordMember, guild: Guild, overwrites: Sequence[Overwrite], *, view_only: bool
) -> bool:
    """Whether `member` may read a channel by Discord's rule: View Channel and Read Message
    History (View Channel alone with `view_only`), or Administrator."""
    roles = {r.id: r.permissions for r in guild.roles}
    base = discord_base_permissions(member, guild_id=guild.id, role_permissions=roles)
    bits = discord_channel_permissions(
        member,
        guild_id=guild.id,
        base_permissions=base,
        overwrites=[DiscordOverwrite(o.id, o.type, o.allow, o.deny) for o in overwrites],
    )
    need = DISCORD_VIEW_CHANNEL if view_only else _READ
    return bool(bits & DISCORD_ADMINISTRATOR) or bits & need == need


def bot_member(bot: str, guild: Guild, roles: Collection[str]) -> DiscordMember:
    """The bot as a member of the server, for the permission rule."""
    return DiscordMember(bot, frozenset(roles) - {guild.id}, is_owner=guild.owner_id == bot)


def holder_of(key: RoomKey) -> RoomKey:
    """The key that holds a room's days: a thread's parent, else the room itself."""
    return RoomKey(key.split("/", 1)[0])


def inventory(
    guild: Guild,
    bot: DiscordMember,
    channels: Sequence[Channel],
    threads: Sequence[Room],
    excluded: Collection[str],
) -> Inventory:
    """The rooms this run reads, from the server's answers: `threads` are the active public
    threads, keyed under their parent."""
    rooms: dict[RoomKey, Room] = {}
    parents: dict[str, Room] = {}
    for c in channels:
        if c.type not in THREAD_PARENTS or c.id in excluded or c.name in excluded:
            continue
        if not member_reads(bot, guild, c.permission_overwrites, view_only=False):
            continue
        key = discord_room(guild.id, c.id)
        room = Room(key, key, c.id, c.name, c.last_message_id)
        parents[c.id] = room
        if c.type in TEXT_ROOMS:
            rooms[key] = room
    for t in threads:
        if holder_of(t.key) in {p.key for p in parents.values()}:
            rooms[t.key] = t
    return Inventory(rooms, frozenset(c.id for c in channels), parents)


def message_line(message: Message, guild: str, channel: str) -> str:
    """One kept message as a line of its day."""
    text = message.content
    for user in message.mentions:
        for form in (f"<@{user.id}>", f"<@!{user.id}>"):
            text = text.replace(form, f"@{user.name}")
    files = [f"[file: {a.filename}]" for a in message.attachments]
    if files:
        link = f"{_MESSAGE_LINK}/{guild}/{channel}/{message.id}"
        text = " ".join([text, *files, link]) if text else " ".join([*files, link])
    at = message.timestamp.astimezone(UTC)
    return f"{at:%H:%M} {message.author.name}: {text}"


@dataclass(frozen=True, slots=True)
class DayOf:
    """Where a day's record belongs."""

    tenant: TenantId
    source: SourceId
    room: Room
    day: date


def day_record(at: DayOf, lines: Sequence[str]) -> RecordIn | None:
    """A room's day as its record, held by the room's holder; None when it holds nothing."""
    if not lines:
        return None
    room = at.room
    return RecordIn(
        id=day_id(at.source, room.key, at.day),
        tenant_id=at.tenant,
        source_id=at.source,
        kind=CHAT_WINDOW,
        expr=AccessExpr.of([room_holder(room.holder)]),
        title=f"{room.name} {at.day.isoformat()}",
        payload={
            "room": room.key,
            "day": at.day.isoformat(),
            "messages": len(lines),
            "channel": room.channel_id,
        },
        chunks=chunk_lines(lines),
        occurred_at=datetime.combine(at.day, time.min, UTC),
    )
