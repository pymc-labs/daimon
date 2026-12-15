"""The files Daimon delivered from a turn's outputs folder (`delivered_files`).

Callers own transactions; each is meant to be short, and none spans a platform call.
The fold flow (`daimon.core.document_versions`) claims a copy (`claim_fold`), commits
its bytes (`keep_content`) before its file leaves the message, and settles the claim
(`settle_claim`). A row with `content`, and a current copy still young enough to fold,
are never pruned (`prune_deliveries`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

from daimon.core._models import DeliveredFile
from daimon.core.document_versions import CURRENT_KEPT, DeliveredCopy, FoldState
from sqlalchemy import case, delete, exists, func, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

ClaimOutcome = Literal["folded", "removed", "failed", "none"]
"""How a claimed fold ends: `folded`, the file off and the buttons on; `removed`, the file
off without the buttons (bytes kept); `failed`, the message untouched; `none`, released
untouched so a later fold may try again."""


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
    claimed_at: datetime | None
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
    DeliveredFile.claimed_at,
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
        claimed_at=found.claimed_at,
        has_content=bool(found.has_content),
    )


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
        claimed_at=None,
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


async def claim_fold(
    session: AsyncSession, *, tenant_id: uuid.UUID, row: DeliveredRow, now: datetime
) -> datetime | None:
    """Claim `row` for one fold; its claim time, or None when it may not be folded now.

    Only a current copy nothing claimed may be: not one replaced, failed or being folded.
    And not while another fold edits the same message (two documents on one answer):
    every record on that message is locked first, so two claims on one message take
    turns and the second sees the first. Commit at once; the platform calls come after.
    """
    same_message = (
        DeliveredFile.tenant_id == tenant_id,
        DeliveredFile.platform == row.platform,
        DeliveredFile.channel_id == row.channel_id,
        DeliveredFile.message_id == row.message_id,
    )
    await session.execute(select(DeliveredFile.id).where(*same_message).with_for_update())
    other = aliased(DeliveredFile)
    folding_there = (
        exists()
        .where(
            other.tenant_id == tenant_id,
            other.platform == row.platform,
            other.channel_id == row.channel_id,
            other.message_id == row.message_id,
            other.fold_state == "folding",
        )
        .correlate(None)
    )
    claimed = await session.scalar(
        update(DeliveredFile)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.id == row.id,
            DeliveredFile.superseded_at.is_(None),
            DeliveredFile.fold_state == "none",
            ~folding_there,
        )
        .values(fold_state="folding", claimed_at=now)
        .returning(DeliveredFile.id)
        .execution_options(synchronize_session=False)
    )
    return now if claimed is not None else None


async def keep_content(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    row_id: uuid.UUID,
    content: bytes,
    claimed_at: datetime,
) -> bool:
    """Store a claimed copy's bytes, before its file leaves the message.

    False when no row took them (pruned, or the claim was settled by another fold):
    the file must then stay on its message.
    """
    result = await session.execute(
        update(DeliveredFile)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.id == row_id,
            DeliveredFile.fold_state == "folding",
            DeliveredFile.claimed_at == claimed_at,
        )
        .values(content=content)
        .execution_options(synchronize_session=False)
    )
    return cast(CursorResult[Any], result).rowcount == 1


async def settle_claim(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    row_id: uuid.UUID,
    claimed_at: datetime,
    outcome: ClaimOutcome,
    at: datetime,
    by: uuid.UUID | None = None,
) -> bool:
    """End the claim taken at `claimed_at` with `outcome`; False when it was no longer held.

    `folded` and `removed` record the copy as replaced (`by`, when known), since its file
    left the message; `failed` and `none` leave it current.
    """
    replaced = outcome in ("folded", "removed")
    values: dict[str, object] = {
        "fold_state": {"folded": "folded", "removed": "failed"}.get(outcome, outcome),
        "claimed_at": None,
    }
    if replaced:
        values |= {"superseded_at": at, "superseded_by": by}
    result = await session.execute(
        update(DeliveredFile)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.id == row_id,
            DeliveredFile.fold_state == "folding",
            DeliveredFile.claimed_at == claimed_at,
        )
        .values(values)
        .execution_options(synchronize_session=False)
    )
    return cast(CursorResult[Any], result).rowcount == 1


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
    """Delete up to `limit` records older than `older_than`.

    A row holding bytes stays with the tenant. So does a current copy younger than
    `CURRENT_KEPT`, whatever `older_than` says: a fold that picked it may be storing
    its bytes right now, and a missing row would let the file leave with nothing kept.
    """
    doomed = (
        select(DeliveredFile.id)
        .where(
            DeliveredFile.tenant_id == tenant_id,
            DeliveredFile.delivered_at < older_than,
            DeliveredFile.content.is_(None),
            or_(
                DeliveredFile.superseded_at.is_not(None),
                DeliveredFile.delivered_at < func.now() - CURRENT_KEPT,
            ),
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
