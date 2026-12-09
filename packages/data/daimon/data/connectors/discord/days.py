"""How a copied Discord day reads: one record per room and day.

A line per kept message, `HH:MM name: text`, a user mention as `@name`, an attachment as
`[file: name]` with its message's link, never the file's address. The record is held by the
room's holder (a thread's parent). The one place a day is rendered.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Final

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import SourceId, TenantId
from daimon.data.connectors.chat import chunk_lines
from daimon.data.connectors.discord.rooms import Room
from daimon.data.connectors.discord.wire import Message
from daimon.data.copy import day_id
from daimon.data.store import CHAT_WINDOW, RecordIn

#: Where a message's link points: Discord's own app, never an attachment's address.
_MESSAGE_LINK: Final = "https://discord.com/channels"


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
