"""Read-only count of locally recorded conversations that might carry memory."""

from __future__ import annotations

import uuid

from daimon.core.session_compat import memory_snapshot_known, stale_memory_session
from daimon.core.stores.memory_continuity import live_records, mapped_session_ids
from daimon.core.stores.session_memory_records import list_for_workspace
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class MemoryContinuityCounts(BaseModel):
    workspace: uuid.UUID
    idle: int = 0
    turn_running: int = 0
    turn_paused: int = 0
    waiting_workflow_run: int = 0


async def count_memory_conversations(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> MemoryContinuityCounts:
    """Count local live records only; unproved turn endings count as running."""
    async with sessionmaker() as db:
        records = await live_records(db, tenant_id=tenant_id)
        direct = await list_for_workspace(db, tenant_id=tenant_id)
        mapped = await mapped_session_ids(db, tenant_id=tenant_id)
    by_id = {row.session_id: row for row in direct}
    idle = running = paused = waiting = 0
    seen: set[str] = set()
    for row in records:
        if row.session_id in seen:
            continue
        seen.add(row.session_id)
        snapshot = row.snapshot
        if not row.recorded_snapshot:
            local = by_id.get(row.session_id)
            snapshot = None if local is None else local.snapshot
        if not stale_memory_session(
            snapshot,
            shared_memory_on=False,
            personal_memory_on=False,
            channel_memory_on=False,
        ):
            continue
        if row.waiting_workflow:
            waiting += 1
        elif row.turn_running or not memory_snapshot_known(snapshot):
            running += 1
        else:
            idle += 1
    for row in direct:
        if row.session_id in seen or row.session_id in mapped or row.successor_result is not None:
            continue
        if stale_memory_session(
            row.snapshot,
            shared_memory_on=False,
            personal_memory_on=False,
            channel_memory_on=False,
        ):
            if row.turn_state == "idle":
                idle += 1
            elif row.turn_state == "paused":
                paused += 1
            else:
                running += 1  # No local proof that this turn ended.
    return MemoryContinuityCounts(
        workspace=tenant_id,
        idle=idle,
        turn_running=running,
        turn_paused=paused,
        waiting_workflow_run=waiting,
    )
