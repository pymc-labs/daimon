"""A day of the copy in the store: its record id, its write in a run's transaction and a
room's removal.

Every function here runs in the caller's transaction, which must hold the source's work row:
`Store` opens it fenced (`Store._fenced`) and calls these, so a run that lost its lease writes
nothing. A stored day Discord's answer says is gone is never deleted here: it is held for
review (`daimon.data.copy.review.stage`), hidden from that commit, and a day read again and
found is written back and no longer held. A room's removal is `forget_room`, which only
Discord's 10003 (or an operator leaving the room out) calls.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta

from daimon.core.data_store.query import all_rows
from daimon.core.directory import NO_DAY, MarkKind
from daimon.core.ids import RecordId, RoomKey, SourceId, TenantId
from daimon.data.copy.review import StageWhy, restore, stage
from daimon.data.copy.state import DayWrite, Lease, WrongDay
from daimon.data.engine.flush import record_id
from daimon.data.store import hold_gate, replace_record, stored_record, write_record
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
#: The room's marks but the holds on its days, which go only with the days.
_ROOM_MARKS = (
    "DELETE FROM data.day_marks WHERE source_id = :s AND channel_id = ANY(:c) "
    "AND kind <> 'review' AND (CAST(:q AS bigint) IS NULL OR seq < CAST(:q AS bigint))"
)
_ROOM_LISTING = "DELETE FROM data.parent_listings WHERE source_id = :s AND parent_id = :c"


class _Channel(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: str


_DAYS_AFTER = (
    "SELECT id FROM data.records WHERE source_id = :s AND payload->>'room' = :k "
    "AND payload->>'day' > :d"
)


async def forget_room(
    conn: AsyncConnection,
    tenant: TenantId,
    source: SourceId,
    channel_id: str,
    room: RoomKey,
    *,
    seq: int | None = None,
) -> list[RecordId]:
    """A room gone, in the caller's transaction, which must hold the source's work row (a
    fenced write, or one that raises the lease's number): its days and its threads' days held
    for review, its and its threads' positions, its pending threads, its and its threads'
    marks but the holds (only those older than `seq` when given) and its listing row deleted.
    Returns the ids of its stored days."""
    args = {"s": source, "c": channel_id, "u": f"{room}/"}
    days = [d.id for d in await all_rows(conn, _Day, _ROOM_DAYS, args)]
    await stage(conn, tenant, source, [(d, "room_gone") for d in days])
    threads = await all_rows(conn, _Channel, _ROOM_POSITIONS, args)
    await conn.execute(text(_ROOM_PENDING), args)
    channels = sorted({channel_id, *(t.channel_id for t in threads)})
    await conn.execute(text(_ROOM_MARKS), {"s": source, "c": channels, "q": seq})
    await conn.execute(text(_ROOM_LISTING), args)
    return days


async def write_day(
    conn: AsyncConnection, lease: Lease, write: DayWrite, *, at: datetime | None = None
) -> None:
    """One day (`Store.commit_day`): the day written (or held for review when it holds nothing
    now), stored days in `empty_between` held, the day's edit and delete marks older than its
    read deleted, and on the room's last day the stored days after it held (for an empty room,
    every stored day); then the scan's position and finished thread, or the walk's
    `walked_through`. The scan's last day records the room `scanned`. A head comes only with
    the room's last day (`CopyLease.tla`, EarlyHead). A day Discord refused writes only its
    mark, with when (`at`, the schedule's clock): nothing is held and no position moves (the
    unit's stamp moves the re-check past it)."""
    tenant, source = lease.tenant, lease.source
    if write.refused:
        refusal = Refusal(write.channel_id, write.day, "edit", write.read_seq)
        await mark_refused(conn, lease, refusal, at=at)
        return
    gone: list[tuple[RecordId, StageWhy]] = []
    if not write.position_only:
        if not await _put_day(conn, lease, write):
            gone.append((day_id(source, write.room, write.day), "empty_day"))
        if write.empty_between is not None:
            lo, hi = write.empty_between
            days = (lo + timedelta(days=i) for i in range((hi - lo).days))
            gone.extend((day_id(source, write.room, d), "between") for d in days)
        args = {"s": source, "c": write.channel_id, "d": write.day, "q": write.read_seq}
        await conn.execute(text(_CONSUME_READ), args)
    if write.last:
        after = write.day - timedelta(days=1) if write.position_only else write.day
        args = {"s": source, "k": write.room, "d": after.isoformat()}
        gone.extend((d.id, "after_last") for d in await all_rows(conn, _Day, _DAYS_AFTER, args))
    await stage(conn, tenant, source, gone)
    await _move(conn, lease, write)


async def _put_day(conn: AsyncConnection, lease: Lease, write: DayWrite) -> bool:
    """The day as read now: written, replaced or left alone when unchanged, and no longer held
    for review; False when it holds nothing now. A day rendered here is rendered under the
    scrub gate, held from before the render to the commit, so a day found again never brings
    back a scrubbed name."""
    rid = day_id(lease.source, write.room, write.day)
    record = write.record
    if callable(record):
        record = record(await hold_gate(conn, lease.tenant))
    if record is None:
        return False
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
    await restore(conn, lease.source, rid)
    return True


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
