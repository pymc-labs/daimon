"""A provider held in memory: the truth a copy must equal, answering like Discord.

`Provider` is the truth the copy must equal (`expected`). It answers like Discord in the ways
the copy depends on: pages oldest first, a room gone (10003), no access to a room (403 with
50001 or 50013), to every room once the bot lost the server, any other refusal, a wait (429),
archived threads stamped by a clock that may run behind the database's, and a room's pointer to
its newest message that stays on a deleted one. Nothing here speaks HTTP. `copy_runner` copies
it through the real store.
"""

from __future__ import annotations

import itertools
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime

from daimon.core.ids import BotId, RoomKey, discord_room
from daimon.core.limits.discord_budget import bot_id
from daimon.data.copy import CannotReadReason, RefusedPage

GUILD = "900000000000000001"


class Gone(Exception):
    """10003: the channel is gone for good."""


class Refused(Exception):
    """Discord refused a read: `reason` when it said the bot has no access to the room; None
    for any other refusal (an error, a timeout, a 403 with another code)."""

    def __init__(self, channel: str, reason: CannotReadReason | None) -> None:
        super().__init__(channel)
        self.reason: CannotReadReason | None = reason


class NotAdvancing(RefusedPage):
    """A page at or before the last one."""


@dataclass
class Msg:
    id: int
    day: date
    text: str


@dataclass
class Room:
    """A channel or a thread as the provider holds it."""

    channel_id: str
    name: str
    parent: str | None = None
    """A thread's parent channel."""
    holds_threads: bool = False
    has_days: bool = True
    """False: a forum, whose posts are threads only."""
    messages: list[Msg] = field(default_factory=list[Msg])
    refused: bool = False
    gone: bool = False
    archived_at: datetime | None = None
    """A thread archived at this time by the provider's clock."""
    created: date = date(2026, 1, 1)
    head: str | None = None
    """Discord's pointer to the newest message: a deleted message keeps it."""

    @property
    def key(self) -> RoomKey:
        if self.parent is None:
            return discord_room(GUILD, self.channel_id)
        return discord_room(GUILD, self.parent, self.channel_id)

    @property
    def holder(self) -> RoomKey:
        return discord_room(GUILD, self.parent or self.channel_id)

    def days(self) -> dict[date, list[str]]:
        out: dict[date, list[str]] = {}
        for m in self.messages:
            out.setdefault(m.day, []).append(m.text)
        return out


@dataclass
class Provider:
    """The truth, and how it answers."""

    rooms: dict[str, Room] = field(default_factory=dict[str, Room])
    page_size: int = 3
    refused_days: dict[tuple[str, date], CannotReadReason | None] = field(
        default_factory=dict[tuple[str, date], CannotReadReason | None]
    )
    """A page that starts on this room's day is refused, with no access (its reason) or
    another refusal (None)."""
    waits: list[float] = field(default_factory=list[float])
    """Each next request is answered 429 with this wait first."""
    budget_waits: list[float] = field(default_factory=list[float])
    """Each next draw is answered with this wait first."""
    stuck: set[str] = field(default_factory=set[str])
    """Parents whose listing pages never advance."""
    server_refused: CannotReadReason | None = None
    """The bot lost the server: every server-wide question, and every read, is refused for
    want of access (its reason)."""
    requests: list[str] = field(default_factory=list[str])
    bot: BotId = field(default_factory=lambda: bot_id(str(10**17 + uuid.uuid4().int % 10**17)))
    _ids: itertools.count[int] = field(default_factory=lambda: itertools.count(1))

    def channel(self, name: str, *, holds_threads: bool = False, has_days: bool = True) -> Room:
        room = Room(str(10**17 + len(self.rooms) + 1), name, None, holds_threads, has_days)
        self.rooms[room.channel_id] = room
        return room

    def thread(self, parent: Room, name: str) -> Room:
        room = Room(str(10**17 + len(self.rooms) + 1), name, parent.channel_id)
        self.rooms[room.channel_id] = room
        return room

    def post(self, room: Room, day: date, text: str) -> Msg:
        """A message on `day`; ids grow with the day as Discord's do."""
        msg = Msg(day.toordinal() * 10**6 + next(self._ids), day, text)
        room.messages.append(msg)
        room.messages.sort(key=lambda m: m.id)
        room.head = str(room.messages[-1].id)
        return msg

    def edit(self, room: Room, day: date, text: str) -> None:
        """The first message of `day` says `text` now."""
        next(m for m in room.messages if m.day == day).text = text

    def delete_day(self, room: Room, day: date) -> None:
        room.messages = [m for m in room.messages if m.day != day]

    def readable(self, room: Room) -> bool:
        parent = self.rooms.get(room.parent) if room.parent else None
        return not room.gone and not room.refused and (parent is None or self.readable(parent))

    def expected(
        self, excluded: frozenset[str] = frozenset()
    ) -> dict[tuple[RoomKey, date], list[str]]:
        """Every day of every room the copy may read, as the copy must hold it."""
        out: dict[tuple[RoomKey, date], list[str]] = {}
        for room in self.rooms.values():
            top = self.rooms.get(room.parent) if room.parent else room
            if top is None or top.name in excluded or not self.readable(room):
                continue
            for day, lines in room.days().items():
                out[(room.key, day)] = lines
        return out

    def server(self) -> None:
        """A server-wide question: the channel list, or the bot's own member."""
        if self.server_refused is not None:
            raise Refused("", self.server_refused)

    def page(self, room: Room, after: int) -> list[Msg]:
        self.server()
        if room.gone:
            raise Gone(room.channel_id)
        if not self.readable(room):
            raise Refused(room.channel_id, "missing_access")
        msgs = [Msg(m.id, m.day, m.text) for m in room.messages if m.id > after][: self.page_size]
        if msgs and (room.channel_id, msgs[0].day) in self.refused_days:
            raise Refused(room.channel_id, self.refused_days[(room.channel_id, msgs[0].day)])
        return msgs

    def archived(self, parent: Room, since: datetime | None) -> list[Room]:
        self.server()
        if parent.gone:
            raise Gone(parent.channel_id)
        if not self.readable(parent):
            raise Refused(parent.channel_id, "missing_access")
        if parent.channel_id in self.stuck:
            raise NotAdvancing(parent.channel_id)
        return [
            r
            for r in self.rooms.values()
            if r.parent == parent.channel_id
            and r.archived_at is not None
            and (since is None or r.archived_at >= since)
        ]
