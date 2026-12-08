"""A room as a holder key: whoever reads the room now and sees its whole history."""

from __future__ import annotations

from daimon.core.ids import HolderKey, RoomKey, check_room

__all__ = ["room_holder"]


def room_holder(key: RoomKey) -> HolderKey:
    """`r:<room key>`, held by each reader of the room who sees its whole history; a reader
    whose history starts later does not hold it."""
    return f"r:{check_room(key)}"
