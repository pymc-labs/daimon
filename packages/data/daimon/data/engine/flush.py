"""The flush: one item into the store, through the store's write entry.

A window is written once; a re-read whose words, readers and facts are all unchanged writes
nothing; a changed one replaces the stored window's source fields and text in place, so a
title a person gave it stays. Only a change of readers or a deletion moves the content epoch.
A ``Gone`` deletes the window it names, and nothing else deletes. Each flush returns what is
stored after it, so a run that meets the same item twice finds its own write.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.core.ids import RecordId, SourceId, TenantId
from daimon.data.contract import WindowOut
from daimon.data.store import (
    CHAT_WINDOW,
    RecordIn,
    StoredRecord,
    delete_records,
    replace_record,
    write_record,
)
from sqlalchemy.ext.asyncio import AsyncConnection

_NS = uuid.UUID("6f1d3c52-6a1b-4c1e-9d55-0b7d2f9e3a12")


def record_id(source_id: SourceId, ext_id: str) -> RecordId:
    """A window's record id is fixed by its source and ext id, so a re-read finds it again."""
    return RecordId(uuid.uuid5(_NS, f"{source_id}/{ext_id}"))


@dataclass(slots=True)
class Counts:
    """What one run did, added up as it goes: written, replaced, left alone, deleted."""

    written: int = 0
    replaced: int = 0
    unchanged: int = 0
    deleted: int = 0

    def as_json(self) -> dict[str, int]:
        return {
            "written": self.written,
            "replaced": self.replaced,
            "unchanged": self.unchanged,
            "deleted": self.deleted,
        }


async def flush_window(
    conn: AsyncConnection,
    tenant_id: TenantId,
    source_id: SourceId,
    window: WindowOut,
    have: StoredRecord | None,
    counts: Counts,
) -> StoredRecord:
    """Write ``window``, replace what ``have`` holds of it, or leave it alone if unchanged."""
    record = RecordIn(
        id=record_id(source_id, window.ext_id),
        tenant_id=tenant_id,
        source_id=source_id,
        kind=CHAT_WINDOW,
        expr=window.expr,
        title=window.title,
        payload=window.payload,
        chunks=window.chunks,
        occurred_at=window.occurred_at,
    )
    if have is None:
        counts.written += 1
        await write_record(conn, record)
    elif have.unchanged(record):
        counts.unchanged += 1
    else:
        counts.replaced += 1
        await replace_record(conn, record)
    return StoredRecord.of(record)


async def flush_gone(
    conn: AsyncConnection, tenant_id: TenantId, source_id: SourceId, ext_id: str, counts: Counts
) -> None:
    """Delete the window ``ext_id`` names, if it is stored."""
    counts.deleted += await delete_records(conn, tenant_id, [record_id(source_id, ext_id)])
