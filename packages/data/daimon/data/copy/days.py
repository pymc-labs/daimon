"""A day of the copy in the store: its record id, its write in a run's transaction, the one
physical delete of stored days and a room's removal.

Every function here runs in the caller's transaction, which must hold the source's work row:
`Store` opens it fenced (`Store._fenced`) and calls these, so a run that lost its lease writes
nothing. Every physical delete of a stored day goes through `delete_days`; a room's whole
removal through `delete_room_rows`, which only Discord's 10003 (or an operator leaving the room
out) calls.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from daimon.core.data_store.query import all_rows
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId
from daimon.data.copy.state import DayWrite, Lease, WrongDay
from daimon.data.engine.flush import record_id
from daimon.data.store import (
    delete_records,
    hold_gate,
    replace_record,
    stored_record,
    write_record,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

_CONSUME_READ = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = :c AND day = :d "
    "AND kind IN ('edit', 'delete') AND seq < :q"
)
#: A scan's step: its position, and once it reaches the room's newest message (`:z`) that
#: message, none for an empty room, and `scanned`.
_POSITION = (
    "INSERT INTO data.copy_positions (source_id, tenant_id, room_key, channel_id, "
    "committed_day, scanned_head, state) VALUES (:s, :t, :k, :c, :d, :h, "
    "CASE WHEN CAST(:z AS boolean) THEN 'scanned' ELSE 'scanning' END) "
    "ON CONFLICT (source_id, room_key) DO UPDATE SET committed_day = "
    "GREATEST(data.copy_positions.committed_day, excluded.committed_day), "
    "scanned_head = CASE WHEN CAST(:z AS boolean) THEN excluded.scanned_head "
    "ELSE data.copy_positions.scanned_head END, "
    "state = CASE WHEN CAST(:z AS boolean) THEN 'scanned' ELSE data.copy_positions.state END, "
    "reason = CASE WHEN CAST(:z AS boolean) THEN NULL ELSE data.copy_positions.reason END, "
    "unconfirmed = data.copy_positions.unconfirmed AND NOT CAST(:z AS boolean)"
)
_THREAD_DONE = "DELETE FROM data.pending_threads WHERE source_id = :s AND thread_id = :i"
_WALKED = (
    "UPDATE data.day_marks SET walked_through = :d WHERE source_id = :s AND channel_id = :c "
    "AND kind = :k AND day = :n"
)
#: A refusal counts on the mark only while the mark is older than the read that was refused
#: (`:q`): a newer mark, written while the read ran, keeps its own state. Without `:q` it
#: counts on any (`Store.cannot_read`'s whole-room hiding only).
_REFUSED_MARK = (
    "INSERT INTO data.day_marks (source_id, tenant_id, channel_id, day, kind, refused_at, "
    "refusals) VALUES (:s, :t, :c, :d, :k, coalesce(CAST(:a AS timestamptz), now()), 1) "
    "ON CONFLICT (source_id, channel_id, kind, day) DO UPDATE SET "
    "refused_at = excluded.refused_at, refusals = least(data.day_marks.refusals + 1, 100) "
    "WHERE CAST(:q AS bigint) IS NULL OR data.day_marks.seq < CAST(:q AS bigint)"
)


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


async def write_day(
    conn: AsyncConnection, lease: Lease, write: DayWrite, *, at: datetime | None = None
) -> None:
    """One day (`Store.commit_day`): the day written (or deleted when it holds nothing now),
    stored days in `empty_between` deleted, the day's edit and delete marks older than its read
    deleted, and on the room's last day the stored days after it deleted (for an empty room,
    every stored day); then the scan's position and finished thread, or the walk's
    `walked_through`. The scan's last day records the room
    `scanned`. A head comes only with the room's last day (`CopyLease.tla`, EarlyHead). A day
    Discord refused writes only its mark, with when (`at`, the schedule's clock): nothing is
    deleted and no position moves (the unit's stamp moves the re-check past it)."""
    tenant, source = lease.tenant, lease.source
    if write.refused:
        refusal = Refusal(write.channel_id, write.day, "edit", write.read_seq)
        await mark_refused(conn, lease, refusal, at=at)
        return
    if not write.position_only:
        await _put_day(conn, lease, write)
        if write.empty_between is not None:
            lo, hi = write.empty_between
            days = (lo + timedelta(days=i) for i in range((hi - lo).days))
            gone = [day_id(source, write.room, d) for d in days]
            await delete_days(conn, tenant, gone)
        args = {"s": source, "c": write.channel_id, "d": write.day, "q": write.read_seq}
        await conn.execute(text(_CONSUME_READ), args)
    if write.last:
        after = write.day - timedelta(days=1) if write.position_only else write.day
        await delete_days_after(conn, tenant, source, write.room, after)
    await _move(conn, lease, write)


async def _put_day(conn: AsyncConnection, lease: Lease, write: DayWrite) -> None:
    """The day as read now: written, replaced, left alone when unchanged, or deleted. A day
    rendered here is rendered under the scrub gate, held from before the render to the
    commit."""
    rid = day_id(lease.source, write.room, write.day)
    record = write.record
    if callable(record):
        record = record(await hold_gate(conn, lease.tenant))
    if record is None:
        await delete_days(conn, lease.tenant, [rid])
        return
    names = (record.payload.get("room"), record.payload.get("day"), record.payload.get("channel"))
    if (record.id, record.tenant_id, record.source_id) != (rid, lease.tenant, lease.source) or (
        names != (write.room, write.day.isoformat(), write.channel_id)
    ):
        raise WrongDay(f"the record of {write.room} {write.day} is not the day's own")
    have = await stored_record(conn, lease.tenant, rid)
    if have is None:
        await write_record(conn, record)
    elif not have.unchanged(record):
        await replace_record(conn, record)


async def _move(conn: AsyncConnection, lease: Lease, write: DayWrite) -> None:
    """The positions a day's write moves."""
    source = lease.source
    if write.unit == "scan":
        args = {
            "s": source,
            "t": lease.tenant,
            "k": write.room,
            "c": write.channel_id,
            "d": None if write.position_only else write.day,
            "h": write.head,
            "z": write.last,
        }
        await conn.execute(text(_POSITION), args)
        if write.thread_done is not None:
            await conn.execute(text(_THREAD_DONE), {"s": source, "i": write.thread_done})
    if write.walk is not None:
        args = {"s": source, "c": write.channel_id, "k": write.walk, "d": write.day}
        await conn.execute(text(_WALKED), {**args, "n": NO_DAY})


@dataclass(frozen=True, slots=True)
class Refusal:
    """A read Discord refused, or a write that could not be made: the mark of what was to be
    read, counted only while it is older than `before`, the number taken before the read. Only
    `Store.cannot_read`, whose whole-room mark hides the room whatever is newer, gives None."""

    channel_id: str
    day: date
    kind: MarkKind
    before: int | None


async def mark_refused(
    conn: AsyncConnection, lease: Lease, refusal: Refusal, *, at: datetime | None = None
) -> None:
    """The refusal's mark, with when (`at`, the schedule's clock; the database's when None)
    and one more refusal, while the mark is older than `refusal.before`."""
    r = refusal
    args = {"s": lease.source, "t": lease.tenant, "c": r.channel_id, "d": r.day, "k": r.kind}
    await conn.execute(text(_REFUSED_MARK), {**args, "q": r.before, "a": at})
