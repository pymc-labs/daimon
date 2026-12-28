"""The switch-on under which an agent's current conversations were made."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from daimon.core._models import GitHubPersonSwitch
from sqlalchemy import delete, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type PersonMode = Literal["off", "shadow", "on"]


def stale_for_person_access(recorded_epoch: str | None, current_epoch: str | None) -> bool:
    """An On conversation may continue only under the switch-on it recorded."""
    return current_epoch is not None and recorded_epoch != current_epoch


async def person_access_epoch(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mode: PersonMode,
    *,
    now: datetime | None = None,
) -> str | None:
    """Read or clear the current mark in a short, serialized transaction."""
    instant = now or datetime.now(UTC)
    async with sessions.begin() as session:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-person:{tenant_id}:{agent_id}"},
        )
        if mode != "on":
            await session.execute(
                delete(GitHubPersonSwitch).where(
                    GitHubPersonSwitch.tenant_id == tenant_id,
                    GitHubPersonSwitch.agent_id == agent_id,
                )
            )
            return None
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
