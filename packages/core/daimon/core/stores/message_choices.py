"""People's settings for the private messages about connections and workflow publish requests
(`daimon.core.connections.messages`):
who an admin picked to get a kind, and who turned it off themselves."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from daimon.core._models import MessageChoice
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("message_choices",)


@dataclass(frozen=True, slots=True)
class Choice:
    account_id: uuid.UUID
    kind: str
    picked_at: datetime | None
    off: bool


def _choice(row: MessageChoice) -> Choice:
    return Choice(row.account_id, row.kind, row.picked_at, row.off)


async def of_person(session: AsyncSession, account_id: uuid.UUID) -> dict[str, Choice]:
    """A person's settings by kind; a kind with no row is neither picked nor off."""
    rows = await session.scalars(
        select(MessageChoice).where(MessageChoice.account_id == account_id)
    )
    return {row.kind: _choice(row) for row in rows}


async def of_kind(session: AsyncSession, *, tenant_id: uuid.UUID, kind: str) -> list[Choice]:
    """Everyone picked for a kind, with whether they turned it off."""
    rows = await session.scalars(
        select(MessageChoice)
        .where(
            MessageChoice.tenant_id == tenant_id,
            MessageChoice.kind == kind,
            MessageChoice.picked_at.is_not(None),
        )
        .order_by(MessageChoice.updated_at, MessageChoice.account_id)
    )
    return [_choice(row) for row in rows]


async def is_off(session: AsyncSession, *, account_id: uuid.UUID, kind: str) -> bool:
    return bool(
        await session.scalar(
            select(MessageChoice.off).where(
                MessageChoice.account_id == account_id, MessageChoice.kind == kind
            )
        )
    )


async def change(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    kind: str,
    picked: bool | None = None,
    off: bool | None = None,
) -> None:
    """Set what is given; the other stays, and one picked already keeps since when. A row left
    with neither is deleted. A person of another workspace keeps theirs."""
    given: dict[str, object] = {} if off is None else {"off": off}
    first, again = dict(given), dict(given)
    if picked is not None:
        first["picked_at"] = func.now() if picked else None
        again["picked_at"] = func.coalesce(MessageChoice.picked_at, func.now()) if picked else None
    await session.execute(
        insert(MessageChoice)
        .values(tenant_id=tenant_id, account_id=account_id, kind=kind, **first)
        .on_conflict_do_update(
            index_elements=[MessageChoice.account_id, MessageChoice.kind],
            set_={**again, "updated_at": func.now()},
            where=MessageChoice.tenant_id == tenant_id,
        )
    )
    await session.execute(
        delete(MessageChoice).where(
            MessageChoice.account_id == account_id,
            MessageChoice.kind == kind,
            MessageChoice.picked_at.is_(None),
            ~MessageChoice.off,
        )
    )


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(MessageChoice)
            .where(MessageChoice.account_id == account_id)
        )
        or 0
    )


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Erase the person's settings; deleted before the account so the report counts them."""
    result = await session.execute(
        delete(MessageChoice)
        .where(MessageChoice.account_id == account_id)
        .returning(MessageChoice.account_id)
    )
    return len(result.all())
