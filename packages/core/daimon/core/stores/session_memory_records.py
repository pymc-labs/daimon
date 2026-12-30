"""Local creation snapshots and accepted successors for managed conversations."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from daimon.core._models import SessionMemoryRecord
from daimon.core.session_compat import MemoryMountSnapshot
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


async def record_created(
    db: AsyncSession,
    *,
    session_id: str,
    tenant_id: uuid.UUID,
    agent_id: str,
    account_id: uuid.UUID | None,
    snapshot: MemoryMountSnapshot,
) -> None:
    db.add(
        SessionMemoryRecord(
            session_id=session_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            snapshot=snapshot.model_dump(mode="json"),
            turn_state="idle",
        )
    )


async def snapshot_for(db: AsyncSession, *, session_id: str) -> dict[str, Any] | None:
    return await db.scalar(
        select(SessionMemoryRecord.snapshot).where(SessionMemoryRecord.session_id == session_id)
    )


async def turn_state_for(db: AsyncSession, *, session_id: str) -> str | None:
    return await db.scalar(
        select(SessionMemoryRecord.turn_state).where(SessionMemoryRecord.session_id == session_id)
    )


async def set_turn_state(db: AsyncSession, *, session_id: str, state: str) -> None:
    await db.execute(
        update(SessionMemoryRecord)
        .where(SessionMemoryRecord.session_id == session_id)
        .values(turn_state=state)
    )


async def mark_archived(db: AsyncSession, *, session_id: str) -> None:
    await db.execute(
        update(SessionMemoryRecord)
        .where(SessionMemoryRecord.session_id == session_id)
        .values(archived_at=datetime.now(UTC))
    )


async def successor_for(db: AsyncSession, *, session_id: str) -> dict[str, Any] | None:
    return await db.scalar(
        select(SessionMemoryRecord.successor_result).where(
            SessionMemoryRecord.session_id == session_id
        )
    )


async def record_successor(
    db: AsyncSession,
    *,
    session_id: str,
    tenant_id: uuid.UUID,
    agent_id: str,
    account_id: uuid.UUID | None,
    result: dict[str, Any],
) -> None:
    statement = insert(SessionMemoryRecord).values(
        session_id=session_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        snapshot=None,
        successor_result=result,
        turn_state="idle",
    )
    await db.execute(
        statement.on_conflict_do_update(
            index_elements=[SessionMemoryRecord.session_id],
            set_={"successor_result": result},
            where=SessionMemoryRecord.successor_result.is_(None),
        )
    )


async def list_for_workspace(
    db: AsyncSession, *, tenant_id: uuid.UUID
) -> list[SessionMemoryRecord]:
    return list(
        (
            await db.scalars(
                select(SessionMemoryRecord).where(
                    SessionMemoryRecord.tenant_id == tenant_id,
                    SessionMemoryRecord.archived_at.is_(None),
                )
            )
        ).all()
    )
