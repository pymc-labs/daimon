"""The connector contract at its minimum: a typed, versioned cursor, what a run yields, and
deletes only on positive evidence.

A connector reads one source and yields items. The engine flushes a ``WindowOut`` into the
store, deletes only on a ``Gone`` (the source said the room is gone, or a read the source
confirmed complete shows the day empty), and saves a ``Checkpoint``'s cursor. A refused read,
or one that does not say how far it is complete, yields no ``Gone``, so it deletes nothing.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal, Protocol

from daimon.core.audience import AccessExpr
from daimon.core.errors import DaimonError
from daimon.core.ids import RoomKey, check_room
from daimon.data.store import RecordKind
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    JsonValue,
    PlainValidator,
    ValidationError,
)

CURSOR_VERSION = 1
"""The cursor's one version: a stored cursor of any other is refused."""


class CursorMismatch(DaimonError, ValueError):
    """A stored cursor is not the version or shape this connector reads: the run refuses it
    before reading anything."""

    def __init__(self, code: Literal["cursor_version", "cursor_shape"], detail: str) -> None:
        super().__init__(detail)
        self.code: Literal["cursor_version", "cursor_shape"] = code


def _iso_day(value: object) -> date:
    """A day the cursor holds: an ISO date text (``2026-12-05``), or a date."""
    if isinstance(value, datetime) or not isinstance(value, date | str):
        raise ValueError("a cursor day is an ISO date")
    return value if isinstance(value, date) else date.fromisoformat(value)


type CursorRoom = Annotated[RoomKey, AfterValidator(check_room)]
type CursorDay = Annotated[date, PlainValidator(_iso_day)]


class _Stored(BaseModel):
    """The cursor's JSON column: ``{"days": {<room key>: <ISO date>}}`` and nothing else."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    days: Mapping[CursorRoom, CursorDay]


class Cursor(BaseModel):
    """Per room, the last complete day read. One version, one shape; every room key and day
    is checked when the cursor is loaded."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    days: Mapping[CursorRoom, CursorDay] = {}
    version: int = CURSOR_VERSION

    def to_json(self) -> str:
        """The JSON column's value; the version is stored beside it."""
        days = {key: day.isoformat() for key, day in sorted(self.days.items())}
        return json.dumps({"days": days})

    @staticmethod
    def from_json(raw: str, version: int) -> Cursor:
        """The cursor a stored column holds, or ``CursorMismatch`` for another version, another
        shape, a room key that is not one, or a day that is not a date."""
        if version != CURSOR_VERSION:
            raise CursorMismatch(
                "cursor_version", f"cursor version {version}, this connector reads {CURSOR_VERSION}"
            )
        try:
            stored = _Stored.model_validate_json(raw)
        except ValidationError as exc:
            raise CursorMismatch(
                "cursor_shape", "the stored cursor has an unexpected shape"
            ) from exc
        return Cursor(days=stored.days, version=version)

    def last_day(self, room_key: RoomKey) -> date | None:
        return self.days.get(room_key)

    def with_day(self, room_key: RoomKey, day: date) -> Cursor:
        return Cursor(days={**self.days, room_key: day}, version=self.version)


@dataclass(frozen=True, slots=True)
class WindowOut:
    """One room's messages for one UTC day, as a record. ``ext_id`` is ``<room key>@<day>``."""

    ext_id: str
    room_key: RoomKey
    day: date
    title: str
    payload: Mapping[str, JsonValue]
    chunks: tuple[str, ...]
    expr: AccessExpr
    occurred_at: datetime


GoneWhy = Literal["room_gone", "day_empty"]
"""Why a stored window goes: the source says its room is gone, or the day was read to its end
and holds no message."""


@dataclass(frozen=True, slots=True)
class Gone:
    """Positive evidence that a stored window is gone: delete it."""

    ext_id: str
    why: GoneWhy


@dataclass(frozen=True, slots=True)
class Checkpoint:
    """Save this cursor: every window before it is written."""

    cursor: Cursor


Item = WindowOut | Gone | Checkpoint


@dataclass(frozen=True, slots=True)
class Stored:
    """A window the store holds for the source: its ext id, its room and its day."""

    ext_id: str
    room_key: RoomKey
    day: date


@dataclass(frozen=True, slots=True)
class RunCtx:
    """What a run starts from: its time, the saved cursor and the stored windows by room."""

    now: datetime
    cursor: Cursor
    stored: Mapping[RoomKey, tuple[Stored, ...]]


class Connector(Protocol):
    """Reads one source and yields what to write, delete and save."""

    @property
    def kind(self) -> RecordKind: ...

    def run(self, ctx: RunCtx) -> AsyncIterator[Item]: ...
