"""One run of one source: read the cursor, drive the connector, flush each item, save the cursor.

One run per source at a time: a run holds the source's lock for as long as it runs, and a
second run meanwhile is refused (``SourceBusy``). The lock is its database session's, and the
run reads and writes through that one session alone: a run whose session ends loses the lock
and every write with it, so it cannot write after another run has taken the source. It is
never reconnected; its next statement raises. Each item is flushed in its own transaction,
so a run that stops partway keeps what it wrote and resumes from the last checkpoint; an item
met twice finds its own first write. A stored cursor of another version or shape, or with a
room key or day that is not one, is refused before anything is read. Each run is recorded in
``data.runs`` with what it did, and, when it stops on an error, the error's type; its end is
recorded after the source's lock and connection are given back, so a run never waits for a
second connection while it holds one.
"""

from __future__ import annotations

import json
import sys
import uuid
from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal, assert_never

from daimon.core.audience import scope
from daimon.core.errors import DaimonError
from daimon.core.ids import RoomKey, SourceId, TenantId, check_room
from daimon.data.contract import Checkpoint, Connector, Cursor, Gone, RunCtx, Stored, WindowOut
from daimon.data.engine.flush import Counts, flush_gone, flush_window, record_id
from daimon.data.store import StoredRecord, stored_records
from pydantic import AfterValidator, BaseModel, ConfigDict, ValidationError
from sqlalchemy import Boolean, Integer, Text, bindparam, func, literal_column, select, text
from sqlalchemy import type_coerce as typed
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = ["Counts", "SourceBusy", "record_id", "run_source"]


class SourceBusy(DaimonError, RuntimeError):
    """Another run of this source holds its lock: this run read and wrote nothing."""

    code: Literal["source_busy"] = "source_busy"


class _WindowFacts(BaseModel):
    """The room and day a stored chat window names in its payload."""

    model_config = ConfigDict(frozen=True)

    room: Annotated[RoomKey, AfterValidator(check_room)]
    day: date


@dataclass(frozen=True, slots=True)
class _Run:
    """One run: ``conn`` is the session that holds the source's lock, and the only one it
    reads and writes the source through."""

    conn: AsyncConnection
    tenant_id: TenantId
    source_id: SourceId
    connector: Connector
    now: datetime


@dataclass(frozen=True, slots=True)
class _Loaded:
    """What a run starts from: the saved cursor and the stored windows, by ext id and room."""

    cursor: Cursor
    have: dict[str, StoredRecord]
    by_room: dict[RoomKey, tuple[Stored, ...]]


_KEY = func.hashtextextended(bindparam("k", type_=Text), 0)
_TRY_LOCK = select(typed(func.pg_try_advisory_lock(_KEY), Boolean))
_UNLOCK = select(typed(func.pg_advisory_unlock(_KEY), Boolean))
_SYNC = (
    select(literal_column("cursor::text", Text), literal_column("cursor_version", Integer))
    .select_from(text("data.sync_state"))
    .where(text("tenant_id = :t AND source_id = :s"))
)


async def run_source(
    engine: AsyncEngine,
    tenant_id: TenantId,
    source_id: SourceId,
    connector: Connector,
    *,
    now: datetime,
) -> Counts:
    """Run the connector once. Returns what the run wrote, replaced, left alone and deleted.
    Raises ``SourceBusy`` while another run of the source holds its lock."""
    key = {"k": f"daimon.data.run:{source_id}"}
    run_id = uuid.uuid4()
    counts = Counts()
    started = finished = False
    try:
        async with engine.connect() as conn:
            taken = (await conn.execute(_TRY_LOCK, key)).scalar()
            await conn.commit()  # the lock is the session's: it outlives this transaction
            if not taken:
                raise SourceBusy(f"source {source_id} is already being read")
            run = _Run(conn, tenant_id, source_id, connector, now)
            try:
                loaded = await _load(run)  # a bad cursor stops the run here, before any read
                await _start(run, run_id)
                started = True
                await _drive(run, loaded, counts)
                finished = True
            finally:
                if not _lost(conn):  # a lost session took its lock with it
                    await conn.execute(_UNLOCK, key)
                    await conn.commit()
    finally:
        # The source's lock is released and its connection given back before the end is
        # recorded: a run never holds one connection while it waits for another. Another run
        # may hold the source by now. Who holds a source is its lock alone; a row's status
        # says how a run ended, never whether the source is free, and this writes only this
        # run's row.
        if started:
            failure = None if finished else sys.exception()
            await _finish(engine, tenant_id, run_id, now, counts, failure)
    return counts


def _lost(conn: AsyncConnection) -> bool:
    """The connection's session ended under it (it is never reconnected here)."""
    sync = conn.sync_connection
    return sync is None or sync.invalidated


async def _start(run: _Run, run_id: uuid.UUID) -> None:
    async with run.conn.begin():
        await scope(run.conn, run.tenant_id)
        await run.conn.execute(
            text(
                "INSERT INTO data.runs (id, tenant_id, source_id, started_at, status) "
                "VALUES (:i, :t, :s, :n, 'running')"
            ),
            {"i": run_id, "t": run.tenant_id, "s": run.source_id, "n": run.now},
        )


async def _load(run: _Run) -> _Loaded:
    conn = run.conn
    async with conn.begin():
        await scope(conn, run.tenant_id)
        params = {"t": run.tenant_id, "s": run.source_id}
        saved = (await conn.execute(_SYNC, params)).tuples().first()
        cursor = Cursor() if saved is None else Cursor.from_json(*saved)
        have: dict[str, StoredRecord] = {}
        by_room: dict[RoomKey, list[Stored]] = {}
        for record in await stored_records(conn, run.tenant_id, run.source_id):
            stored = _window_of(run.source_id, record)
            if stored is not None:
                have[stored.ext_id] = record
                by_room.setdefault(stored.room_key, []).append(stored)
    return _Loaded(cursor, have, {room: tuple(days) for room, days in by_room.items()})


def _window_of(source_id: SourceId, record: StoredRecord) -> Stored | None:
    """The window a stored record is, or None for a record that is not one of this source's
    windows: its payload names no room and day, or a room and day whose window has another
    id. A run neither replaces nor deletes such a record."""
    try:
        facts = _WindowFacts.model_validate(record.payload)
    except ValidationError:
        return None
    ext_id = f"{facts.room}@{facts.day.isoformat()}"
    if record_id(source_id, ext_id) != record.id:
        return None
    return Stored(ext_id, facts.room, facts.day)


async def _drive(run: _Run, loaded: _Loaded, counts: Counts) -> None:
    """Flush each item the connector yields, each in its own transaction on the run's
    session."""
    have = dict(loaded.have)
    ctx = RunCtx(run.now, loaded.cursor, loaded.by_room)
    conn = run.conn
    async for item in run.connector.run(ctx):
        async with conn.begin():
            await scope(conn, run.tenant_id)
            match item:
                case WindowOut():
                    have[item.ext_id] = await flush_window(
                        conn, run.tenant_id, run.source_id, item, have.get(item.ext_id), counts
                    )
                case Gone():
                    await flush_gone(conn, run.tenant_id, run.source_id, item.ext_id, counts)
                    have.pop(item.ext_id, None)
                case Checkpoint():
                    await _save(conn, run, item.cursor)
                case _:
                    assert_never(item)


async def _save(conn: AsyncConnection, run: _Run, cursor: Cursor) -> None:
    await conn.execute(
        text(
            "INSERT INTO data.sync_state "
            "(source_id, tenant_id, cursor, cursor_version, last_sync_at) "
            "VALUES (:s, :t, CAST(:c AS jsonb), :v, :n) ON CONFLICT (source_id) DO UPDATE SET "
            "cursor = excluded.cursor, cursor_version = excluded.cursor_version, "
            "last_sync_at = excluded.last_sync_at"
        ),
        {
            "s": run.source_id,
            "t": run.tenant_id,
            "c": cursor.to_json(),
            "v": cursor.version,
            "n": run.now,
        },
    )


def _error_of(failure: BaseException) -> str:
    """What the run's row says of an error: its type and code, never its text, which may
    quote what the source read."""
    code: object = getattr(failure, "code", None)
    return type(failure).__name__ + (f" ({code})" if isinstance(code, str) else "")


async def _finish(
    engine: AsyncEngine,
    tenant_id: TenantId,
    run_id: uuid.UUID,
    now: datetime,
    counts: Counts,
    failure: BaseException | None,
) -> None:
    """Record how the run ended, on a connection of its own taken after the source's was
    given back, so a run whose session was lost still records it (as an error). It writes
    that run's own row and nothing of the source."""
    async with engine.begin() as conn:
        await scope(conn, tenant_id)
        await conn.execute(
            text(
                "UPDATE data.runs SET finished_at = :n, status = :st, error = :e, "
                "counts = CAST(:c AS jsonb) WHERE id = :i"
            ),
            {
                "n": now,
                "st": "ok" if failure is None else "error",
                "e": None if failure is None else _error_of(failure),
                "c": json.dumps(counts.as_json()),
                "i": run_id,
            },
        )
