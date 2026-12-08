"""A made-up chat source: the test world's rooms and their messages, with the failures a
connector must survive.

It starts with every room of `daimon.testing.world.WORLD` (Discord-shaped keys,
`discord:<guild>:<channel>`) and no message; a test says what was said, and may add a room
the world does not have. Overwrites, archived threads and the real client are the Discord
source's.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime

from daimon.core.directory import RoomKind
from daimon.core.ids import MessageKey, RoomKey
from daimon.data.connectors.chat import ChatMessage, History, SourceRoom
from daimon.testing.world import WORLD


@dataclass(slots=True)
class MadeUpRoom:
    """One room of the made-up source and how it answers."""

    key: RoomKey
    name: str
    public: bool = True
    kind: RoomKind = "channel"
    gone: bool = False
    """The source answers that the room is gone."""
    refused: bool = False
    """The source refuses to read the room."""
    listed: bool = True
    """The source lists the room."""
    messages: list[ChatMessage] = field(default_factory=list[ChatMessage])


def _world_rooms() -> dict[RoomKey, MadeUpRoom]:
    return {key: MadeUpRoom(key, room.name) for key, room in WORLD.rooms.items()}


@dataclass(slots=True)
class MadeUpChat:
    """The made-up source. ``answered_at`` is its clock: a full answer is complete up to it.
    ``empty_page``: every answer reads no message and claims no completeness, as a failed
    page of a real source does. ``asked`` records each room whose history was asked."""

    rooms_by_key: dict[RoomKey, MadeUpRoom] = field(default_factory=_world_rooms)
    empty_page: bool = False
    answered_at: datetime | None = None
    said: int = 0
    asked: list[RoomKey] = field(default_factory=list[RoomKey])

    def room(self, key: RoomKey) -> MadeUpRoom:
        return self.rooms_by_key[key]

    def add_room(
        self, key: RoomKey, name: str, *, public: bool = True, kind: RoomKind = "channel"
    ) -> MadeUpRoom:
        """A room the world does not have, such as a direct chat."""
        room = MadeUpRoom(key, name, public, kind)
        self.rooms_by_key[key] = room
        return room

    def say(
        self, key: RoomKey, at: datetime, author: str, text: str, *, system: bool = False
    ) -> MessageKey:
        """A message in the room; returns its key."""
        self.said += 1
        message = ChatMessage(MessageKey(f"{key}#{self.said}"), at, author, text, system)
        self.rooms_by_key[key].messages.append(message)
        return message.id

    def delete(self, key: RoomKey, message: MessageKey) -> None:
        room = self.rooms_by_key[key]
        room.messages = [m for m in room.messages if m.id != message]

    async def rooms(self) -> Sequence[SourceRoom]:
        return [SourceRoom(r.key, r.name, r.public) for r in self.rooms_by_key.values() if r.listed]

    async def history(self, room_key: RoomKey, after: datetime) -> History:
        self.asked.append(room_key)
        room = self.rooms_by_key[room_key]
        if room.gone:
            return History("gone")
        if room.refused:
            return History("refused")
        if self.empty_page:
            return History("read", ())
        messages = sorted((m for m in room.messages if m.at >= after), key=lambda m: m.at)
        return History("read", messages, complete_through=self.answered_at)
