"""The audience of a read: who is asking, from which place, and which rooms they read now.

A tool builds it from what its call carries: the turn's recorded origin (``turn_origins``,
named by the call's signed session) gives the person and the place, and the directory gives
the rooms (``daimon.core.directory.build_audience``). It decides no read: the data store's
read entry applies it, and refuses it once it has expired or the directory has moved past the
generation it was built at.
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

__all__ = ["AudienceContext", "RoomReader", "RoomRule"]

RoomRule = Callable[["AsyncConnection", datetime], Awaitable[Callable[[RoomKey], bool]]]
"""Reads main's per-room read rule on the read's own connection, inside its transaction, at
the time of use, and answers whether the asker may read a room from the place they ask in."""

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

    ``held`` is the holder keys the asker has at ``at`` (``r:<room key>``); ``valid_until``
    the earliest expiry of the directory answers it came from; ``generation`` the directory
    generation it was built at. ``room_readers`` is the place rule: every reader of the room
    asked in (``RoomReader``), and a record shows only if each of them may read it too; () is
    no room rule, None reads nothing. ``in_dm`` is True when the directory knows the room as a
    direct chat. ``clock`` is the monotonic clock ``built`` was read on when ``at`` was taken,
    so the audience counts its own age. ``room_rule`` is main's per-room rule, read by the
    store's read entry inside the read's transaction (None: none applies).
    """

    tenant_id: TenantId
    asker: IdentityRef
    place: RoomKey
    held: frozenset[HolderKey]
    at: datetime
    valid_until: datetime
    generation: int
    room_readers: tuple[RoomReader, ...] | None = ()
    in_dm: bool = False
    clock: Callable[[], float] = field(default=time.monotonic, compare=False, repr=False)
    built: float = field(default=0.0, compare=False, repr=False)
    room_rule: RoomRule | None = field(default=None, compare=False, repr=False)

    def people(self) -> list[IdentityRef]:
        """The asker, then each reader of the room who is a person: whose whole identity a
        read decides with."""
        listed = [reader.key for reader in self.room_readers or () if reader.key is not None]
        return [self.asker, *listed]

    def use_time(self) -> datetime:
        """Now, on the audience's own clock: ``at`` plus the time since ``at`` was taken."""
        return self.at + timedelta(seconds=self.clock() - self.built)

    def with_room_rule(self, rule: RoomRule) -> AudienceContext:
        """The same audience, read under main's per-room rule: the store's read entry asks
        ``rule`` inside the read's transaction, just before the rows, and narrows the audience
        by its answer (``narrowed``)."""
        return replace(self, room_rule=rule)

    def narrowed(self, reads_room: Callable[[RoomKey], bool]) -> AudienceContext:
        """The same audience holding only the rooms ``reads_room`` lets the asker read from
        this place: main's per-room rule for the place the call runs in."""
        held = frozenset(
            h for h in self.held if not h.startswith(_ROOM) or reads_room(check_room(h[2:]))
        )
        return replace(self, held=held)
