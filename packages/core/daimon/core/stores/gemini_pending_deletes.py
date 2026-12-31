"""Read and settle provider deletes without touching conversation retention rows."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from daimon.core._models import GeminiPendingDelete
from sqlalchemy import case, delete, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type Owner = tuple[UUID, UUID, str]


@dataclass(frozen=True)
class PendingDelete:
    owner: Owner
    kind: str
    provider_id: str
    key_digest: str
    created_at: datetime
    attempts: int
    next_attempt_at: datetime
    session_id: str | None = None


async def enqueue(
    session: AsyncSession,
    *,
    owner: Owner,
    kind: Literal["interaction", "environment"],
    provider_id: str,
    key_digest: str,
    session_id: str | None = None,
    first_due: datetime | None = None,
) -> None:
    """Save the id with the digest of the key used when it was created.

    A session id is the caller's statement that the object was made for that one
    session and that no other conversation uses it.
    """
    if session_id is not None and not session_id.strip():
        raise ValueError("session_id must be non-empty when set")
    tenant, account, project = owner
    row = insert(GeminiPendingDelete).values(
        tenant_id=tenant,
        account_id=account,
        project=project,
        kind=kind,
        provider_id=provider_id,
        key_digest=key_digest,
        session_id=session_id,
    )
    if first_due is not None:
        row = row.values(next_attempt_at=first_due)
    await session.execute(row.on_conflict_do_nothing())


def _key(row: PendingDelete):
    tenant, account, project = row.owner
    return (
        GeminiPendingDelete.tenant_id == tenant,
        GeminiPendingDelete.account_id == account,
        GeminiPendingDelete.project == project,
        GeminiPendingDelete.kind == row.kind,
        GeminiPendingDelete.provider_id == row.provider_id,
        GeminiPendingDelete.attempts == row.attempts,
        GeminiPendingDelete.next_attempt_at == row.next_attempt_at,
    )


async def due(
    sessions: async_sessionmaker[AsyncSession], *, now: datetime, limit: int
) -> list[PendingDelete]:
    """The oldest due rows only; a later attempt is never read in this pass."""
    async with sessions() as db:
        found = await db.scalars(
            select(GeminiPendingDelete)
            .where(
                GeminiPendingDelete.next_attempt_at <= now,
                GeminiPendingDelete.left_to_retention_at.is_(None),
            )
            .order_by(
                GeminiPendingDelete.next_attempt_at,
                case((GeminiPendingDelete.kind == "interaction", 0), else_=1),
                GeminiPendingDelete.tenant_id,
                GeminiPendingDelete.account_id,
                GeminiPendingDelete.project,
                GeminiPendingDelete.provider_id,
            )
            .limit(limit)
        )
        return [
            PendingDelete(
                (r.tenant_id, r.account_id, r.project),
                r.kind,
                r.provider_id,
                r.key_digest,
                r.created_at,
                r.attempts,
                r.next_attempt_at,
                r.session_id,
            )
            for r in found
        ]


async def complete(sessions: async_sessionmaker[AsyncSession], row: PendingDelete) -> bool:
    async with sessions.begin() as db:
        removed = await db.scalar(
            delete(GeminiPendingDelete).where(*_key(row)).returning(GeminiPendingDelete.provider_id)
        )
        return removed is not None


async def defer(
    sessions: async_sessionmaker[AsyncSession], row: PendingDelete, *, until: datetime
) -> bool:
    async with sessions.begin() as db:
        delayed = await db.scalar(
            update(GeminiPendingDelete)
            .where(*_key(row))
            .values(attempts=row.attempts + 1, next_attempt_at=until)
            .returning(GeminiPendingDelete.provider_id)
        )
        return delayed is not None


async def leave_to_retention(
    sessions: async_sessionmaker[AsyncSession], row: PendingDelete, *, at: datetime
) -> bool:
    """Close an aged row while retaining its distinct terminal disposition."""
    async with sessions.begin() as db:
        closed = await db.scalar(
            update(GeminiPendingDelete)
            .where(*_key(row), GeminiPendingDelete.left_to_retention_at.is_(None))
            .values(left_to_retention_at=at)
            .returning(GeminiPendingDelete.provider_id)
        )
        return closed is not None
