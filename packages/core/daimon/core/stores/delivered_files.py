"""The files Daimon delivered from a turn's outputs folder (`delivered_files`).

Callers own transactions, except `conversation_lock`, which holds its own. The fold
flow (`daimon.core.document_versions`) commits a copy's bytes before its file leaves
the message, so a row with `content` is never pruned (`prune_deliveries`).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from daimon.core._models import DeliveredFile
from daimon.core.document_versions import DeliveredCopy, FoldState
from sqlalchemy import case, delete, func, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class NewDelivery:
    """One delivered file, as the adapter that delivered it knows it."""

    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    session_id: str
    delivery_batch: uuid.UUID
    filename: str
    document_key: str | None
    content_type: str
    size_bytes: int
    delivered_at: datetime
    message_id: str | None = None
    attachment_id: str | None = None
    requester_id: str | None = None


@dataclass(frozen=True)
class DeliveredRow:
    """A recorded delivery; never its bytes (`stored_version` reads those)."""

    id: uuid.UUID
    tenant_id: uuid.UUID
    platform: str
    channel_id: str
    message_id: str | None
    attachment_id: str | None
    delivery_batch: uuid.UUID
    requester_id: str | None
    filename: str
    document_key: str | None
    version_no: int
    size_bytes: int
    delivered_at: datetime
    superseded_at: datetime | None
    superseded_by: uuid.UUID | None
    fold_state: FoldState
    has_content: bool

    @property
    def copy(self) -> DeliveredCopy:
        return DeliveredCopy(
            id=self.id,
            delivery_batch=self.delivery_batch,
            document_key=self.document_key,
            message_id=self.message_id,
            attachment_id=self.attachment_id,
            size_bytes=self.size_bytes,
            delivered_at=self.delivered_at,
            superseded_at=self.superseded_at,
        )


@dataclass(frozen=True)
class StoredVersion:
    """An older version's bytes, for the button that hands it back; None once pruned."""

    channel_id: str
    filename: str
    version_no: int
    content: bytes | None


@dataclass(frozen=True)
class DeliveryCount:
    """What landed on readers in one conversation for one requester."""

    channel_id: str
    requester_id: str | None
    files: int
    bytes: int
    folded: int


_COLUMNS = (
    DeliveredFile.id,
    DeliveredFile.tenant_id,
    DeliveredFile.platform,
    DeliveredFile.channel_id,
    DeliveredFile.message_id,
    DeliveredFile.attachment_id,
    DeliveredFile.delivery_batch,
    DeliveredFile.requester_id,
    DeliveredFile.filename,
    DeliveredFile.document_key,
    DeliveredFile.version_no,
    DeliveredFile.size_bytes,
    DeliveredFile.delivered_at,
    DeliveredFile.superseded_at,
    DeliveredFile.superseded_by,
    DeliveredFile.fold_state,
    DeliveredFile.content.is_not(None).label("has_content"),
)


def _row(found: Any) -> DeliveredRow:  # noqa: ANN401  # a Row of `_COLUMNS`
    return DeliveredRow(
        id=found.id,
        tenant_id=found.tenant_id,
        platform=found.platform,
        channel_id=found.channel_id,
        message_id=found.message_id,
        attachment_id=found.attachment_id,
        delivery_batch=found.delivery_batch,
        requester_id=found.requester_id,
        filename=found.filename,
        document_key=found.document_key,
        version_no=found.version_no,
        size_bytes=found.size_bytes,
        delivered_at=found.delivered_at,
        superseded_at=found.superseded_at,
        superseded_by=found.superseded_by,
        fold_state=cast(FoldState, found.fold_state),
        has_content=bool(found.has_content),
    )


def _lock_key(tenant_id: uuid.UUID, platform: str, channel_id: str) -> str:
    return f"delivered_files:{tenant_id}:{platform}:{channel_id}"


@asynccontextmanager
async def conversation_lock(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
) -> AsyncIterator[None]:
    """Hold one conversation's delivery lock until the block ends.

    The lock is a transaction lock on a connection of its own, held open around the
    block, so the block's own short transactions can commit while it is held: the
    first record of a key, two turns in one thread and two documents on one message
    each wait for the one before.
    """
    async with sessions() as session, session.begin():
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": _lock_key(tenant_id, platform, channel_id)},
        )
        yield


async def record_delivery(session: AsyncSession, new: NewDelivery) -> DeliveredRow:
    """Insert one delivery; its version is one past the newest with its key here."""
    version_no = 1
    if new.document_key is not None:
        newest = await session.scalar(
            select(func.max(DeliveredFile.version_no)).where(
                DeliveredFile.tenant_id == new.tenant_id,
                DeliveredFile.platform == new.platform,
                DeliveredFile.channel_id == new.channel_id,
                DeliveredFile.document_key == new.document_key,
            )
        )
        version_no = (newest or 0) + 1
    row = DeliveredFile(
        tenant_id=new.tenant_id,
        platform=new.platform,
        channel_id=new.channel_id,
        message_id=new.message_id,
        attachment_id=new.attachment_id,
        session_id=new.session_id,
        delivery_batch=new.delivery_batch,
        requester_id=new.requester_id,
        filename=new.filename,
        document_key=new.document_key,
        version_no=version_no,
        content_type=new.content_type,
        size_bytes=new.size_bytes,
        delivered_at=new.delivered_at,
    )
    session.add(row)
    await session.flush()
    return DeliveredRow(
        id=row.id,
        tenant_id=row.tenant_id,
        platform=row.platform,
        channel_id=row.channel_id,
        message_id=row.message_id,
        attachment_id=row.attachment_id,
        delivery_batch=row.delivery_batch,
        requester_id=row.requester_id,
        filename=row.filename,
        document_key=row.document_key,
        version_no=row.version_no,
        size_bytes=row.size_bytes,
        delivered_at=row.delivered_at,
        superseded_at=None,
        superseded_by=None,
        fold_state="none",
        has_content=False,
    )


async def current_copies(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    document_key: str,
    since: datetime,
) -> list[DeliveredRow]:
    """The copies of one document here that nothing replaced, delivered since `since`."""
    found = await session.execute(
        select(*_COLUMNS)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.platform == platform,
            DeliveredFile.channel_id == channel_id,
            DeliveredFile.document_key == document_key,
            DeliveredFile.superseded_at.is_(None),
            DeliveredFile.delivered_at >= since,
        )
        .order_by(DeliveredFile.delivered_at.desc())
    )
    return [_row(item) for item in found]


async def get_delivery(
    session: AsyncSession, *, tenant_id: uuid.UUID, row_id: uuid.UUID
) -> DeliveredRow | None:
    found = (
        await session.execute(
            select(*_COLUMNS).where(
                DeliveredFile.tenant_id == tenant_id, DeliveredFile.id == row_id
            )
        )
    ).one_or_none()
    return _row(found) if found is not None else None


async def keep_content(
    session: AsyncSession, *, tenant_id: uuid.UUID, row_id: uuid.UUID, content: bytes
) -> None:
    """Store a copy's bytes, before its file leaves the message."""
    await session.execute(
        update(DeliveredFile)
        .where(DeliveredFile.tenant_id == tenant_id, DeliveredFile.id == row_id)
        .values(content=content)
    )


async def mark_superseded(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    row_id: uuid.UUID,
    by: uuid.UUID,
    at: datetime,
    state: FoldState = "folded",
) -> None:
    """A newer copy replaced this one: its file left the message (`failed`: without buttons)."""
    await session.execute(
        update(DeliveredFile)
        .where(DeliveredFile.tenant_id == tenant_id, DeliveredFile.id == row_id)
        .values(superseded_at=at, superseded_by=by, fold_state=state)
    )


async def mark_fold_failed(
    session: AsyncSession, *, tenant_id: uuid.UUID, row_id: uuid.UUID
) -> None:
    """The fold stopped before the message changed: the copy stays where it was."""
    await session.execute(
        update(DeliveredFile)
        .where(DeliveredFile.tenant_id == tenant_id, DeliveredFile.id == row_id)
        .values(fold_state="failed")
    )


async def stored_version(
    session: AsyncSession, *, tenant_id: uuid.UUID, row_id: uuid.UUID
) -> StoredVersion | None:
    """The version a button hands back; None for no such row in this tenant."""
    found = (
        await session.execute(
            select(
                DeliveredFile.channel_id,
                DeliveredFile.filename,
                DeliveredFile.version_no,
                DeliveredFile.content,
            ).where(DeliveredFile.tenant_id == tenant_id, DeliveredFile.id == row_id)
        )
    ).one_or_none()
    if found is None:
        return None
    return StoredVersion(found.channel_id, found.filename, found.version_no, found.content)


async def prune_deliveries(
    session: AsyncSession, *, tenant_id: uuid.UUID, older_than: datetime, limit: int
) -> int:
    """Delete up to `limit` records older than `older_than`; a row holding bytes stays."""
    doomed = (
        select(DeliveredFile.id)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.delivered_at < older_than,
            DeliveredFile.content.is_(None),
        )
        .limit(limit)
    )
    result = await session.execute(delete(DeliveredFile).where(DeliveredFile.id.in_(doomed)))
    return cast(CursorResult[Any], result).rowcount


async def delivery_counts(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str | None = None,
) -> list[DeliveryCount]:
    """Files, bytes and folded copies per conversation and requester, busiest first."""
    folded = func.sum(case((DeliveredFile.fold_state == "folded", 1), else_=0))
    query = (
        select(
            DeliveredFile.channel_id,
            DeliveredFile.requester_id,
            func.count().label("files"),
            func.sum(DeliveredFile.size_bytes).label("bytes"),
            folded.label("folded"),
        )
        .where(DeliveredFile.tenant_id == tenant_id, DeliveredFile.platform == platform)
        .group_by(DeliveredFile.channel_id, DeliveredFile.requester_id)
        .order_by(func.count().desc(), DeliveredFile.channel_id)
    )
    if channel_id is not None:
        query = query.where(DeliveredFile.channel_id == channel_id)
    return [
        DeliveryCount(
            channel_id=item.channel_id,
            requester_id=item.requester_id,
            files=int(item.files),
            bytes=int(item.bytes or 0),
            folded=int(item.folded or 0),
        )
        for item in await session.execute(query)
    ]
