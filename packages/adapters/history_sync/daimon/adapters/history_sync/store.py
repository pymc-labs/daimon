"""The worker's writes to the history store, as its own login (`sync_writer`).

That login may run only the store's write functions, never read or write a table. Every
write proves the session holds its source's lock exclusively for the workspace, so the
worker takes that lock for a whole pass on one connection (`Writer.hold`) and writes
through that connection only. The engine must not pool connections: closing one ends its
session, and with it the lock, whatever state it was left in.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

log = structlog.get_logger(__name__)

PROTOCOL = 1
"""The store's writer protocol this worker speaks (`history.protocol`)."""

SCHEMA = "history"
REBUILD_BATCH = 200


@dataclass(frozen=True, slots=True)
class ChatMessage:
    """One chat message as the store keeps it. `unit` is the room whose readers decide who
    may read it, `room` where it was said, `part` its search window."""

    id: str
    unit: str
    room: str
    thread: str | None
    sent_at: datetime
    author: str
    author_is_bot: bool
    mentions: tuple[str, ...]
    text: str
    edited_at: datetime | None
    deleted: bool
    part: uuid.UUID
    title: str
    attachments: tuple[str, ...]
    thread_type: int | None


def writer_engine(url: str) -> AsyncEngine:
    """The engine of the worker's own login. Unpooled, so closing a connection ends its
    session and a pass's lock never outlives it. Its errors never carry the values bound to
    a statement: those are people's messages and file names."""
    return create_async_engine(url, poolclass=NullPool, hide_parameters=True)


class Writer:
    """One source's writes for one workspace, on the connection that holds its lock."""

    def __init__(
        self, conn: AsyncConnection, tenant_id: uuid.UUID, origin: str, schema: str
    ) -> None:
        self._conn = conn
        self.tenant_id = tenant_id
        self.origin = origin
        self._s = schema

    @classmethod
    @asynccontextmanager
    async def hold(
        cls, engine: AsyncEngine, tenant_id: uuid.UUID, origin: str, *, schema: str = SCHEMA
    ) -> AsyncIterator[Writer | None]:
        """The source's lock for the workspace, held until the block ends; None when another
        session holds it."""
        async with engine.connect() as conn:
            async with conn.begin():
                await conn.execute(
                    text("SELECT set_config('daimon.history_sync_protocol', :v, false)"),
                    {"v": str(PROTOCOL)},
                )
                got = (
                    await conn.execute(
                        text(
                            f"SELECT pg_try_advisory_lock({schema}.lock_key(CAST(:t AS uuid), :o))"
                        ),
                        {"t": tenant_id, "o": origin},
                    )
                ).scalar_one()
            if not got:
                yield None
                return
            try:
                yield cls(conn, tenant_id, origin, schema)
            finally:
                # Closing the unpooled connection releases the lock in any case; this only
                # releases it sooner on a healthy one.
                try:
                    if conn.in_transaction():
                        await conn.rollback()
                    async with conn.begin():
                        await conn.execute(
                            text(
                                f"SELECT pg_advisory_unlock({schema}.lock_key("
                                "CAST(:t AS uuid), :o))"
                            ),
                            {"t": tenant_id, "o": origin},
                        )
                except Exception:
                    log.warning("history_sync.unlock_failed", origin=origin, exc_info=True)

    async def stamp(self) -> int:
        async with self._conn.begin():
            return (await self._conn.execute(text(f"SELECT {self._s}.next_stamp()"))).scalar_one()

    async def cursors(self) -> dict[str, dict[str, str]]:
        """Where each unit's copy reached: per unit, the last id read in each channel."""
        async with self._conn.begin():
            rows = await self._conn.execute(
                text(f"SELECT unit_key, token FROM {self._s}.cursors(CAST(:t AS uuid), :o)"),
                {"t": self.tenant_id, "o": self.origin},
            )
            return {unit: json.loads(token) for unit, token in rows}

    async def write_page(
        self,
        messages: Sequence[ChatMessage],
        *,
        unit: str,
        cursor: Mapping[str, str],
        stamp: int,
    ) -> int:
        """A page of messages and the unit's cursor past them, in one transaction; how many
        messages changed the store."""
        changed = 0
        async with self._conn.begin():
            for m in messages:
                changed += bool(
                    (
                        await self._conn.execute(
                            text(
                                f"SELECT {self._s}.put_message(CAST(:t AS uuid), :id, :unit,"
                                " :room, :thread, :sent, :author, :bot, CAST(:mentions AS text[]),"
                                " :text, :edited, :deleted, :stamp, CAST(:part AS uuid), :title,"
                                " CAST(:files AS text[]), CAST(:thread_type AS smallint))"
                            ),
                            {
                                "t": self.tenant_id,
                                "id": m.id,
                                "unit": m.unit,
                                "room": m.room,
                                "thread": m.thread,
                                "sent": m.sent_at,
                                "author": m.author,
                                "bot": m.author_is_bot,
                                "mentions": list(m.mentions),
                                "text": m.text,
                                "edited": m.edited_at,
                                "deleted": m.deleted,
                                "stamp": stamp,
                                "part": m.part,
                                "title": m.title,
                                "files": list(m.attachments),
                                "thread_type": m.thread_type,
                            },
                        )
                    ).scalar_one()
                )
            await self._conn.execute(
                text(f"SELECT {self._s}.put_cursor(CAST(:t AS uuid), :o, :unit, :token, :stamp)"),
                {
                    "t": self.tenant_id,
                    "o": self.origin,
                    "unit": unit,
                    "token": json.dumps(dict(cursor), sort_keys=True),
                    "stamp": stamp,
                },
            )
        return changed

    async def rebuild(self) -> int:
        """Rebuild every search window changed since it was built; how many were. A window
        whose rebuild is refused (someone it names was erased) waits for the erasure to
        remove those messages."""
        rebuilt = 0
        while True:
            async with self._conn.begin():
                ids = [
                    row[0]
                    for row in await self._conn.execute(
                        text(f"SELECT id FROM {self._s}.dirty_parts(CAST(:t AS uuid), :o, :n)"),
                        {"t": self.tenant_id, "o": self.origin, "n": REBUILD_BATCH},
                    )
                ]
                landed = 0
                for part in ids:
                    need, body, keys = (
                        await self._conn.execute(
                            text(
                                f"SELECT need, body, mentions FROM {self._s}.part_inputs("
                                "CAST(:t AS uuid), :o, CAST(:p AS uuid))"
                            ),
                            {"t": self.tenant_id, "o": self.origin, "p": part},
                        )
                    ).one()
                    landed += bool(
                        (
                            await self._conn.execute(
                                text(
                                    f"SELECT {self._s}.put_part(CAST(:t AS uuid), :o,"
                                    " CAST(:p AS uuid), :body, NULL, :v, CAST(:keys AS text[]))"
                                ),
                                {
                                    "t": self.tenant_id,
                                    "o": self.origin,
                                    "p": part,
                                    "body": body,
                                    "v": need,
                                    "keys": list(keys),
                                },
                            )
                        ).scalar_one()
                    )
            rebuilt += landed
            if len(ids) < REBUILD_BATCH or not landed:
                return rebuilt

    async def end_pass(
        self, unit: str, *, pass_stamp: int, complete: bool, started: datetime, note: str | None
    ) -> None:
        async with self._conn.begin():
            await self._conn.execute(
                text(
                    f"SELECT {self._s}.end_pass(CAST(:t AS uuid), :o, :unit, :pass,"
                    " :complete, :started, :note)"
                ),
                {
                    "t": self.tenant_id,
                    "o": self.origin,
                    "unit": unit,
                    "pass": pass_stamp,
                    "complete": complete,
                    "started": started,
                    "note": note,
                },
            )
