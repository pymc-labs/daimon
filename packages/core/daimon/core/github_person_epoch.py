"""The switch-on under which an agent's current conversations were made."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from daimon.core._models import GitHubPersonSwitch
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type PersonMode = Literal["off", "shadow", "on"]


def stale_for_person_access(recorded_epoch: str | None, current_epoch: str | None) -> bool:
    """An On conversation may continue only under the switch-on it recorded."""
    return current_epoch is not None and recorded_epoch != current_epoch


async def lock_person_access_epoch(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Serialize reads and writes of an agent's switch-on mark."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"github-person:{tenant_id}:{agent_id}"},
    )


async def _epoch_in_transaction(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mode: PersonMode,
    instant: datetime,
) -> str | None:
    row = await session.get(GitHubPersonSwitch, (tenant_id, agent_id))
    if mode != "on":
        if row is not None:
            await session.delete(row)
            await session.flush()
        return None
    if row is not None:
        return row.on_since.isoformat()
    await session.execute(
        insert(GitHubPersonSwitch)
        .values(tenant_id=tenant_id, agent_id=agent_id, on_since=instant)
        .on_conflict_do_nothing(
            index_elements=[GitHubPersonSwitch.tenant_id, GitHubPersonSwitch.agent_id]
        )
    )
    recorded = await session.scalar(
        select(GitHubPersonSwitch.on_since).where(
            GitHubPersonSwitch.tenant_id == tenant_id,
            GitHubPersonSwitch.agent_id == agent_id,
        )
    )
    assert recorded is not None
    return recorded.isoformat()


async def person_access_epoch(
    sessions: async_sessionmaker[AsyncSession] | AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mode: PersonMode,
    *,
    now: datetime | None = None,
) -> str | None:
    """Sync the mark; a session caller holds the lock around its mode read."""
    instant = now or datetime.now(UTC)
    if isinstance(sessions, AsyncSession):
        return await _epoch_in_transaction(sessions, tenant_id, agent_id, mode, instant)
    async with sessions.begin() as session:
        existing = await session.scalar(
            select(GitHubPersonSwitch.agent_id).where(
                GitHubPersonSwitch.tenant_id == tenant_id,
                GitHubPersonSwitch.agent_id == agent_id,
            )
        )
        if mode != "on" and existing is None:
            return None
        await lock_person_access_epoch(session, tenant_id, agent_id)
        return await _epoch_in_transaction(session, tenant_id, agent_id, mode, instant)
