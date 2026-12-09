"""The kinds of change the chat process marks on a copied Discord server.

A mark is a row of `data.day_marks`: Discord announced that a day, a thread or a whole room
changed, so the copy reads it again. The chat process writes marks and the copy consumes them;
the kinds live here, in core, so the data package reads them without importing the Discord
adapter.

`edit` and `delete` name one day. `thread_gone` names a whole thread (Discord said it was
deleted). `room_edit` and `room_delete` name a whole room whose days are unknown: the chat
process writes them when it held too many day marks to keep, and the copy answers them by
reading every day it stores for the room again. A mark of a whole thread or room carries
`NO_DAY`, since the table's key has a day.
"""

from __future__ import annotations

from datetime import date
from typing import Final, Literal

type MarkKind = Literal["edit", "delete", "thread_gone", "room_edit", "room_delete"]
"""What Discord announced for the day, thread or room a mark names."""

#: The kinds that name one day.
DAY_KINDS: Final[tuple[MarkKind, ...]] = ("edit", "delete")
#: The kinds that name a whole room, its days unknown; a `room_delete` answers both.
ROOM_KINDS: Final[tuple[MarkKind, ...]] = ("room_delete", "room_edit")
#: The day a mark of a whole thread or room carries.
NO_DAY: Final = date(1970, 1, 1)
