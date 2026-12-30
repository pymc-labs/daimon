"""Read the conversation records an operator must check before retiring stores."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

from daimon.core._models import ThreadSession, WorkflowLane, WorkflowRun
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class ConversationRecord:
    session_id: str
    snapshot: dict[str, Any] | None
    recorded_snapshot: bool = True
    turn_running: bool = False
    waiting_workflow: bool = False


async def live_records(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[ConversationRecord]:
    """Live chat mappings and open workflow lanes, without reading conversation content."""
    threads = (
        await session.execute(
            select(
                ThreadSession.ma_session_id,
                ThreadSession.effective_config,
                ThreadSession.active_turn_started_at,
            ).where(ThreadSession.tenant_id == tenant_id, ThreadSession.status == "live")
        )
    ).all()
    lanes = (
        await session.execute(
            select(WorkflowLane.session_id, WorkflowRun.status)
            .join(WorkflowRun, WorkflowRun.id == WorkflowLane.run_id)
            .where(
                WorkflowLane.tenant_id == tenant_id,
                WorkflowLane.status == "open",
                WorkflowLane.session_id.is_not(None),
                WorkflowRun.status.in_(("queued", "running", "waiting")),
            )
        )
    ).all()
    return [
        ConversationRecord(session_id, snapshot, turn_running=started is not None)
        for session_id, snapshot, started in threads
    ] + [
        ConversationRecord(
            session_id,
            None,
            recorded_snapshot=False,
            turn_running=status != "waiting",
            waiting_workflow=status == "waiting",
        )
        for session_id, status in lanes
        if session_id is not None
    ]


async def mapped_session_ids(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[str]:
    """All chat and workflow session ids, including those replaced or closed."""
    threads = await session.scalars(
        select(ThreadSession.ma_session_id).where(ThreadSession.tenant_id == tenant_id)
    )
    lanes = await session.scalars(
        select(WorkflowLane.session_id).where(
            WorkflowLane.tenant_id == tenant_id, WorkflowLane.session_id.is_not(None)
        )
    )
    return set(threads.all()) | {value for value in lanes.all() if value is not None}
