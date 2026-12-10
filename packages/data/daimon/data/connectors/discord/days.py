"""How a copied Discord day reads: one record per room and day.

A line per kept message, `HH:MM UTC name: text` (`day_line`), a user mention as `@name`, an
attachment as `[file: name]` with its message's link, never the file's address. A scrubbed person
(`daimon.data.sources.scrub`) reads `name removed`, as the author and as a mention, and a
message that names one carries no link. The record is held by the room's holder (a thread's
parent) and lists who the day names, by key, from the messages as read: the author of each and
each person it mentions, never a scrubbed one. Its payload names its room, day and channel, and
its first message (`first_message`), which a read links to, unless that message names a person
who reads `name removed`: a read then links to the room. The one place a day is rendered.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Final

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import (
    RoomKey,
    SourceId,
    TenantId,
    discord_link,
    discord_room_link,
    person_identity,
    room_workspace,
)
from daimon.data.connectors.chat import chunk_lines, day_line
from daimon.data.connectors.discord.rooms import Room
from daimon.data.connectors.discord.wire import Message
from daimon.data.copy import day_id
from daimon.data.store import (
    CHAT_WINDOW,
    PersonRef,
    PersonRole,
    RecordIn,
    SourceKind,
    Tombstones,
)

#: How a scrubbed person reads in a day: the name was taken out, whether or not they are
#: still a member.
NEUTRAL: Final = "name removed"
#: A user mention as Discord writes it in a message's text.
_MENTION: Final = re.compile(r"<@!?(\d+)>")
#: The kind of source this connector copies (`daimon.data.runners.RUNNERS`).
DISCORD: Final[SourceKind] = "discord"


def day_link(kind: SourceKind, room: str | None, first_message: str | None) -> str | None:
    """Where a stored day of a source of ``kind`` is in Discord: its first message where the
    day names it, else its room, into the thread for a thread's day (`discord_room_link`).
    None for a source of any other kind, such as the made-up chat, whatever its room keys
    look like."""
    if kind != DISCORD or room is None:
        return None
    return discord_room_link(RoomKey(room), first_message)


def person_key(guild: str, user_id: str) -> str:
    """A Discord person's key: one key in every server (`person_identity`)."""
    return person_identity("discord", guild, user_id).key()


def message_line(
    message: Message, guild: str, channel: str, scrubbed: frozenset[str] = frozenset()
) -> str:
    """One kept message as a line of its day; a person whose key is in ``scrubbed`` reads
    ``NEUTRAL``. A message that names one (`names_removed`) carries no link, which would
    open it with the name."""
    names = {user.id: user.name for user in message.mentions}

    def mention(found: re.Match[str]) -> str:
        user = found.group(1)
        if person_key(guild, user) in scrubbed:
            return NEUTRAL
        name = names.get(user)
        return found.group(0) if name is None else f"@{name}"

    text = _MENTION.sub(mention, message.content)
    files = [f"[file: {a.filename}]" for a in message.attachments]
    if files and not names_removed(message, guild, scrubbed):
        files.append(discord_link(guild, channel, message.id))  # never the attachment's address
    if files:
        text = " ".join([text, *files]) if text else " ".join(files)
    author = message.author
    name = NEUTRAL if person_key(guild, author.id) in scrubbed else author.name
    return day_line(message.timestamp, name, text)


def _named(message: Message, guild: str) -> list[tuple[str, PersonRole]]:
    """Who a message names: its author, and each person it mentions, once."""
    mentioned = {user.id for user in message.mentions} | set(_MENTION.findall(message.content))
    return [
        (person_key(guild, message.author.id), "author"),
        *((person_key(guild, user), "mention") for user in sorted(mentioned)),
    ]


def names_removed(message: Message, guild: str, scrubbed: frozenset[str]) -> bool:
    """Whether a message names a person whose key is in ``scrubbed``, as its author or a
    mention: no link may then open it in Discord, where the name still shows."""
    return any(key in scrubbed for key, _ in _named(message, guild))


def day_people(
    messages: Sequence[Message], guild: str, scrubbed: frozenset[str]
) -> tuple[PersonRef, ...]:
    """Who a day's messages name, each with how many times in each role; never a scrubbed
    person."""
    counts = Counter(n for m in messages for n in _named(m, guild) if n[0] not in scrubbed)
    return tuple(sorted(PersonRef(key, role, n) for (key, role), n in counts.items()))


@dataclass(frozen=True, slots=True)
class DayOf:
    """Where a day's record belongs."""

    tenant: TenantId
    source: SourceId
    room: Room
    day: date


def day_record(at: DayOf, messages: Sequence[Message], gate: Tombstones) -> RecordIn | None:
    """A room's kept messages of a day as its record, rendered under the scrub gate's
    tombstones, held by the room's holder; None when it holds nothing."""
    if not messages:
        return None
    room = at.room
    guild = room_workspace(room.key)
    lines = [message_line(m, guild, room.channel_id, gate.keys) for m in messages]
    first = messages[0]
    anchor = {} if names_removed(first, guild, gate.keys) else {"first_message": first.id}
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
            **anchor,
        },
        chunks=chunk_lines(lines),
        occurred_at=datetime.combine(at.day, time.min, UTC),
        people=day_people(messages, guild, gate.keys),
        rendered_under=gate.generation,
    )
