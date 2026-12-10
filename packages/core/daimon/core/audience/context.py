"""The audience of a read: who is asking, from which place, and which rooms they read now.

A tool builds it from what its call carries: the turn's recorded origin (``turn_origins``,
named by the call's signed session) gives the person and the place, and the directory gives
the rooms (``daimon.core.directory.build_audience``). It decides no read: the data store's
read entry applies it, and refuses it once the directory has moved past the generation it was
built at or no longer holds main's facts.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from daimon.core.ids import HolderKey, IdentityRef, RoomKey, TenantId, check_room

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["AudienceContext", "Rebuild", "RoomReader", "RoomRule"]

RoomRule = Callable[["AsyncConnection", datetime], Awaitable[Callable[[RoomKey], bool]]]
"""Reads main's per-room read rule on the read's own connection, inside its transaction, at
the time of use, and answers whether the asker may read a room from the place they ask in."""

Rebuild = Callable[["AsyncConnection"], Awaitable["AudienceContext | None"]]
"""Works out the audience again the way it was first built, with the store's reads on the
given connection: the read's own, at its release. None: it would read nothing now."""

_ROOM = "r:"


@dataclass(frozen=True, slots=True)
class RoomReader:
    """One reader of the room asked in: who they are (``key``) and the holder keys they hold
    there (``held``). A room open to the whole workspace has one reader with no key, holding
    the room's own key, which stands for everyone it is open to. A reader keeps their own
    entry even when another holds the same keys, so the read can add each one's outside
    accounts and groups."""

    key: IdentityRef | None
    held: frozenset[HolderKey]


@dataclass(frozen=True)
class AudienceContext:
    """Who asks (``asker``), from which room (``place``), and what they read there.

    ``held`` is the holder keys the asker has at ``at`` (``r:<room key>``); ``generation`` the
    directory generation it was built at. ``room_readers`` is the place rule: every reader of
    the room asked in (``RoomReader``), and a record shows only if each of them may read it
    too; () is no room rule, None reads nothing. ``in_dm`` is True when the directory knows
    the room as a direct chat. ``clock`` is the monotonic clock ``built`` was read on when
    ``at`` was taken, so the audience counts its own age. ``room_rule`` is main's per-room
    rule, read by the store's read entry inside the read's transaction (None: none applies);
    ``rebuild`` builds the audience again for the read entry's release (None: nothing to build
    again). ``with_rules`` sets the two together. ``app``: the directory says the asker is an
    app (a bot account), which never reads copied history, whatever room it asks in.
    """

    tenant_id: TenantId
    asker: IdentityRef
    place: RoomKey
    held: frozenset[HolderKey]
    at: datetime
    generation: int
    room_readers: tuple[RoomReader, ...] | None = ()
    in_dm: bool = False
    clock: Callable[[], float] = field(default=time.monotonic, compare=False, repr=False)
    built: float = field(default=0.0, compare=False, repr=False)
    room_rule: RoomRule | None = field(default=None, compare=False, repr=False)
    rebuild: Rebuild | None = field(default=None, compare=False, repr=False)
    app: bool = False

    def people(self) -> list[IdentityRef]:
        """The asker, then each reader of the room who is a person: whose whole identity a
        read decides with."""
        listed = [reader.key for reader in self.room_readers or () if reader.key is not None]
        return [self.asker, *listed]

    def use_time(self) -> datetime:
        """Now, on the audience's own clock: ``at`` plus the time since ``at`` was taken."""
        return self.at + timedelta(seconds=self.clock() - self.built)

    def with_rules(self, rule: RoomRule, rebuild: Rebuild) -> AudienceContext:
        """The same audience, read under main's per-room rule and worked out again before what
        it read is released: the store's read entry asks ``rule`` inside the read's
        transaction, just before the rows, and narrows the audience by its answer
        (``narrowed``); at the release it calls ``rebuild`` and narrows that by its own rule."""
        return replace(self, room_rule=rule, rebuild=rebuild)

    def readable_rooms(self) -> frozenset[RoomKey]:
        """The rooms this conversation's audience may read: each room the asker holds that
        every reader of the place holds too. It names what a notice about the copy may
        speak of, never more: a room only the asker reads is not here. No room rule
        (``room_readers`` is ``None``) is no room."""
        if self.room_readers is None:
            return frozenset()
        return frozenset(
            check_room(h[2:])
            for h in self.held
            if h.startswith(_ROOM) and all(h in other.held for other in self.room_readers)
        )

    @property
    def held_rooms(self) -> frozenset[RoomKey]:
        """The rooms the asker reads, by the directory's facts."""
        return frozenset(check_room(h[2:]) for h in self.held if h.startswith(_ROOM))

    @property
    def reads_more_alone(self) -> bool:
        """Whether the asker holds a room this conversation's audience may not read
        (``readable_rooms``), so asking alone, in a direct message, reads more. It is about
        the asker's rooms only, never about what any read found."""
        return bool(self.held_rooms - self.readable_rooms())

    def reads_within(self, other: AudienceContext) -> bool:
        """Whether ``other`` may read all this audience may: the asker holds every key this
        one holds, and the place has the same readers."""
        if self.room_readers is None or other.room_readers is None:
            return self.room_readers is None
        return self.held <= other.held and set(self.room_readers) == set(other.room_readers)

    def narrowed(self, reads_room: Callable[[RoomKey], bool]) -> AudienceContext:
        """The same audience holding only the rooms ``reads_room`` lets the asker read from
        this place: main's per-room rule for the place the call runs in."""
        held = frozenset(
            h for h in self.held if not h.startswith(_ROOM) or reads_room(check_room(h[2:]))
        )
        return replace(self, held=held)
