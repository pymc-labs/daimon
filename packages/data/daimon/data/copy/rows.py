"""The copy's rows the store writes outside a run's steps, each in one place: Demo chat's
read, a day's record id, the one physical delete of stored days, a room's removal and the
publication boundary.

Every physical delete of a stored day goes through `delete_days`; a room's whole removal
through `delete_room_rows`, which only Discord's 10003 (or an operator leaving the room out)
calls. `publish` is the one write that makes a source readable.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from typing import Final

from daimon.core.config import Settings
from daimon.core.data_store import all_rows
from daimon.core.features.narrow import NarrowFeatureRow, resolve_narrow
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId
from daimon.data.copy.state import Debts, debts
from daimon.data.engine.flush import record_id
from daimon.data.store import delete_records
from pydantic import BaseModel, ConfigDict, TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = [
    "DEMO_CHAT",
    "DEMO_CHAT_ROWS",
    "day_id",
    "delete_days",
    "delete_days_after",
    "delete_room_rows",
    "demo_chat_on",
    "publish",
]

#: Demo chat's feature key.
DEMO_CHAT: Final = "demo_workspace"
#: Demo chat's workspace row, as the store's view of main's features shows it: read in the
#: statement that takes the lease, fences a write or draws a token.
DEMO_CHAT_ROWS: Final = (
    "(SELECT coalesce(json_agg(json_build_object('key', f.key, 'value', f.value, "
    "'locked', f.locked)), '[]'::json)::text FROM data.ws_feature_values f "
    f"WHERE f.key = '{DEMO_CHAT}' AND f.tier = 'workspace')"
)
_LOCK_WORK = text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE")
_PUBLISH = (
    "UPDATE data.sources SET publication = 'published' WHERE id = :s "
    "AND publication IN ('started', 'shadow')"
)


class _DemoChatRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: str
    value: str
    locked: bool


_DEMO_CHAT_JSON: TypeAdapter[list[_DemoChatRow]] = TypeAdapter(list[_DemoChatRow])


def demo_chat_on(settings: Settings, tenant: TenantId, rows_json: str) -> bool:
    """Demo chat in the workspace, from its row as `DEMO_CHAT_ROWS` reads it and the
    deployment's settings, by main's own rule (`resolve_narrow`)."""
    rows = [
        NarrowFeatureRow(r.key, r.value, r.locked) for r in _DEMO_CHAT_JSON.validate_json(rows_json)
    ]
    place = FeaturePlace(tenant, "discord")
    return resolve_narrow(FEATURES[DEMO_CHAT], settings, place, rows).on


def day_id(source: SourceId, room: RoomKey, day: date) -> RecordId:
    """The record id of a room's day: a re-read of the day finds it again. A day's record
    carries `room`, `day` (ISO) and `channel` in its payload: the store finds a room's stored
    days by them."""
    return record_id(source, f"{room}@{day.isoformat()}")


class _Day(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: RecordId


_ROOM_DAYS = (
    "SELECT id FROM data.records WHERE source_id = :s "
    "AND (payload->>'channel' = :c OR starts_with(payload->>'room', :u))"
)
_ROOM_POSITIONS = (
    "DELETE FROM data.copy_positions WHERE source_id = :s "
    "AND (channel_id = :c OR starts_with(room_key, :u)) RETURNING channel_id"
)
_ROOM_PENDING = (
    "DELETE FROM data.pending_threads WHERE source_id = :s AND (thread_id = :c OR parent_id = :c)"
)
_ROOM_MARKS = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = ANY(:c) "
    "AND (CAST(:q AS bigint) IS NULL OR seq < CAST(:q AS bigint))"
)
_ROOM_LISTING = "DELETE FROM data.parent_listings WHERE source_id = :s AND parent_id = :c"


class _Channel(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: str


async def delete_days(conn: AsyncConnection, tenant: TenantId, ids: Sequence[RecordId]) -> int:
    """The one physical delete of stored days: every path that removes a day comes here."""
    if not ids:
        return 0
    return await delete_records(conn, tenant, ids)


_DAYS_AFTER = (
    "SELECT id FROM data.records WHERE source_id = :s AND payload->>'room' = :k "
    "AND payload->>'day' > :d"
)


async def delete_days_after(
    conn: AsyncConnection, tenant: TenantId, source: SourceId, room: RoomKey, day: date
) -> int:
    """The room's stored days after `day`, its last day as read now: they hold nothing now."""
    args = {"s": source, "k": room, "d": day.isoformat()}
    after = await all_rows(conn, _Day, _DAYS_AFTER, args)
    return await delete_days(conn, tenant, [d.id for d in after])


async def delete_room_rows(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    channel_id: str,
    room: RoomKey,
    *,
    seq: int | None = None,
) -> int:
    """A room gone, in the caller's transaction, which must hold the source's work row (a
    fenced write, or one that raises the lease's number): its days and its threads' days, its
    and its threads' positions, its pending threads, its and its threads' marks (only those
    older than `seq` when given) and its listing row. Returns the days deleted."""
    args = {"s": source, "c": channel_id, "u": f"{room}/"}
    days = await all_rows(conn, _Day, _ROOM_DAYS, args)
    deleted = await delete_days(conn, tenant, [d.id for d in days])
    threads = await all_rows(conn, _Channel, _ROOM_POSITIONS, args)
    await conn.execute(text(_ROOM_PENDING), args)
    channels = sorted({channel_id, *(t.channel_id for t in threads)})
    await conn.execute(text(_ROOM_MARKS), {"s": source, "c": channels, "q": seq})
    await conn.execute(text(_ROOM_LISTING), args)
    return deleted


async def publish(conn: AsyncConnection, source: SourceId, *, now: datetime | None) -> Debts | None:
    """The publication boundary, in the caller's read committed transaction, its workspace
    named: the work row FOR UPDATE first, so every writer of a debt that holds it (a run's
    fenced write, the chat process's marks FOR KEY SHARE) has committed and is read below, or
    waits for this commit. Then the first copy must be complete and nothing owed, a daily
    re-check due by `now` and not started counted, and some room read
    (`Debts.publishable`). Publishes and returns None, or writes nothing and returns what is
    owed (`CopyDebt.tla`: PubCheck, PubCommit)."""
    await conn.execute(_LOCK_WORK, {"s": source})
    owed = await debts(conn, source, now=now)
    if not owed.publishable():
        return owed
    await conn.execute(text(_PUBLISH), {"s": source})
    return None
