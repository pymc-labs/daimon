"""Read and settle provider deletes without touching conversation retention rows."""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from daimon.core._models import GeminiPendingDelete
from sqlalchemy import case, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type Owner = tuple[UUID, UUID, str]


@dataclass(frozen=True)
class PendingDelete:
    owner: Owner
    kind: str
    provider_id: str
    attempts: int
    next_attempt_at: datetime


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
            .where(GeminiPendingDelete.next_attempt_at <= now)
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
                r.attempts,
                r.next_attempt_at,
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
