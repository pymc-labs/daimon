"""The chat connector at its narrowest: public rooms, one record per room per UTC day.

A window's holder is ``{r:<room key>}``: whoever reads that room now with its whole history.
The connector computes no readers (the directory says who reads a room), so a change of who
is in a room needs no rewrite of stored days. It reads only rooms the source lists as public;
overwrites and archived threads belong to the Discord source, which implements ``ChatSource``.

A ``ChatSource`` gives each message once, oldest first: the connector neither sorts messages
nor removes duplicates. A day counts as complete when it is on or after the first day asked
and the answer holds every message up to the end of that day (or up to now, for today). Only
complete days are written, and a stored day is deleted only when its room is gone or a
complete answer holds no message of it. A day before the first day asked is not read again.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal, Protocol

from daimon.core.audience import AccessExpr, room_holder
from daimon.core.ids import MessageKey, RoomKey, check_room
from daimon.data.contract import Checkpoint, Cursor, Gone, Item, RunCtx, Stored, WindowOut

REWALK_DAYS = 7
"""A run reads again from this many days before today, or from the cursor's day if earlier."""
CHUNK_CHARS = 1_200
"""A window's text is cut into chunks of about this many characters, at line ends."""
FIRST_DAY = date(2015, 1, 1)
"""Where a room the cursor does not name is read from."""


@dataclass(frozen=True, slots=True)
class ChatMessage:
    """One message. A system message (a join, a pin) is not content and is left out."""

    id: MessageKey
    at: datetime
    author: str
    text: str
    system: bool = False


@dataclass(frozen=True, slots=True)
class SourceRoom:
    """A room the source lists, and whether it says the room is public."""

    key: RoomKey
    name: str
    public: bool


@dataclass(frozen=True, slots=True)
class History:
    """What the source answered for one room: its messages from ``after``, or that the room is
    gone or the read refused. Only ``gone`` is evidence that a room is gone.
    ``complete_through``: every message from ``after`` up to that moment is in the answer
    (None: the source does not say, so nothing in it counts as complete)."""

    outcome: Literal["read", "gone", "refused"]
    messages: Sequence[ChatMessage] = ()
    complete_through: datetime | None = None


class ChatSource(Protocol):
    """A chat platform's rooms and their history."""

    async def rooms(self) -> Sequence[SourceRoom]: ...

    async def history(self, room_key: RoomKey, after: datetime) -> History: ...


def window_expr(room_key: RoomKey) -> AccessExpr:
    """Who may read a room's day: whoever reads the room now with its whole history."""
    return AccessExpr.of([room_holder(room_key)])


def _midnight(day: date) -> datetime:
    return datetime.combine(day, time.min, UTC)


def day_line(at: datetime, author: str, text: str) -> str:
    """One message as a line of its day, `HH:MM UTC name: text`: the time in UTC, said beside
    it, so a name that holds a time zone ("Ann UTC+8") is never read as the time's. Every
    connector that renders a day writes its lines here."""
    return f"{at.astimezone(UTC):%H:%M} UTC {author}: {text}"


def chunk_lines(lines: Sequence[str]) -> tuple[str, ...]:
    """A day's lines as chunks of about `CHUNK_CHARS`, cut at line ends."""
    out: list[str] = []
    buf = ""
    for line in lines:
        if buf and len(buf) + len(line) > CHUNK_CHARS:
            out.append(buf)
            buf = ""
        buf += line + "\n"
    return (*out, buf) if buf else tuple(out)


def _window(room: SourceRoom, day: date, messages: Sequence[ChatMessage]) -> WindowOut:
    lines = [day_line(m.at, m.author, m.text) for m in messages]
    return WindowOut(
        ext_id=f"{room.key}@{day.isoformat()}",
        room_key=room.key,
        day=day,
        title=f"{room.name} {day.isoformat()}",
        payload={"room": room.key, "day": day.isoformat(), "messages": len(messages)},
        chunks=chunk_lines(lines),
        expr=window_expr(room.key),
        occurred_at=_midnight(day),
    )


@dataclass(frozen=True, slots=True)
class _RoomRead:
    """One room's answer, read from ``start`` at ``now``."""

    room: SourceRoom
    start: date
    now: datetime
    history: History
    stored: tuple[Stored, ...]

    def complete(self, day: date) -> bool:
        """Every message of ``day`` up to now is in the answer."""
        through = self.history.complete_through
        end = min(_midnight(day + timedelta(days=1)), self.now)
        return through is not None and self.start <= day and end <= through

    def items(self, cursor: Cursor) -> list[Item]:
        """What to write, delete and save for this room."""
        if self.history.outcome == "gone":
            return [Gone(s.ext_id, "room_gone") for s in self.stored]
        if self.history.outcome == "refused" or self.history.complete_through is None:
            return []  # held: an answer that claims no completeness writes and deletes nothing
        by_day: dict[date, list[ChatMessage]] = {}
        for m in self.history.messages:
            if not m.system:
                by_day.setdefault(m.at.astimezone(UTC).date(), []).append(m)
        written = [day for day in sorted(by_day) if self.complete(day)]
        out: list[Item] = [_window(self.room, day, by_day[day]) for day in written]
        today = self.now.astimezone(UTC).date()
        out += [
            Gone(s.ext_id, "day_empty")
            for s in self.stored
            if s.day < today and self.complete(s.day) and s.day not in by_day
        ]
        last = cursor.last_day(self.room.key)
        done: list[date] = [*written, *([last] if last else [])]
        if done:
            out.append(Checkpoint(cursor.with_day(self.room.key, max(done))))
        return out


@dataclass(frozen=True, slots=True)
class ChatWindows:
    """The connector: each public room's complete days, as windows."""

    source: ChatSource

    async def run(self, ctx: RunCtx) -> AsyncIterator[Item]:
        cursor = ctx.cursor
        today = ctx.now.astimezone(UTC).date()
        for room in sorted(await self.source.rooms(), key=lambda r: r.key):
            if not room.public:
                continue  # never read a room the directory cannot say everyone may read
            last = cursor.last_day(check_room(room.key))
            start = min(last, today - timedelta(days=REWALK_DAYS)) if last else FIRST_DAY
            history = await self.source.history(room.key, _midnight(start))
            read = _RoomRead(room, start, ctx.now, history, ctx.stored.get(room.key, ()))
            for item in read.items(cursor):
                if isinstance(item, Checkpoint):
                    cursor = item.cursor
                yield item
