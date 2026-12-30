"""Read-only count of conversations that might still carry a memory store."""

from __future__ import annotations

import uuid

from anthropic import APIError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.defaults.ma_index import list_agents_for_privacy_deletion
from daimon.core.defaults.metadata import MA_METADATA_KEY_AGENT_CHAT
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.memory_continuity import ConversationRecord, live_records
from pydantic import BaseModel, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class MemoryContinuityCounts(BaseModel):
    workspace: uuid.UUID
    idle: int = 0
    turn_running: int = 0
    turn_paused: int = 0
    waiting_workflow_run: int = 0


def _record_might_hold_store(record: ConversationRecord) -> bool:
    if not record.recorded_snapshot:
        return False
    if record.snapshot is None:
        return True
    try:
        snapshot = SessionSnapshot.model_validate(record.snapshot)
    except ValidationError:
        return True
    return snapshot.memory_store_id is not None or snapshot.personal_memory_store_id is not None


def _session_holds_store(session: BetaManagedAgentsSession) -> bool:
    return any(resource.type == "memory_store" for resource in session.resources or ())


async def _paused(client: AsyncAnthropic, session_id: str) -> bool:
    events = await client.beta.sessions.events.list(
        session_id,
        order="desc",
        limit=1,
        types=[
            "session.status_idle",
            "session.status_running",
            "session.status_rescheduled",
            "session.status_terminated",
        ],
    )
    return bool(
        events.data
        and events.data[0].type == "session.status_idle"
        and events.data[0].stop_reason.type == "requires_action"
    )


async def count_memory_conversations(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
) -> MemoryContinuityCounts:
    """Count live stored conversations by status; unknown status counts as running.

    A missing or malformed chat snapshot counts even when the provider cannot
    return the session. A workflow lane is read from its provider session.
    Direct agent chats have no thread row, so their provider sessions are listed.
    The command fails if the provider inventory itself cannot be read.
    """
    async with sessionmaker() as db:
        recorded = await live_records(db, tenant_id=tenant_id)
    by_id: dict[str, list[ConversationRecord]] = {}
    for row in recorded:
        by_id.setdefault(row.session_id, []).append(row)

    sessions: dict[str, BetaManagedAgentsSession] = {}
    agents = await list_agents_for_privacy_deletion(client, tenant_id=tenant_id)
    for agent in agents:
        async for session in client.beta.sessions.list(agent_id=agent.id):
            if session.archived_at is None and (
                session.id in by_id or session.metadata.get(MA_METADATA_KEY_AGENT_CHAT) == "true"
            ):
                sessions[session.id] = session

    idle = running = paused = waiting = 0
    for session_id in by_id.keys() | sessions.keys():
        rows = by_id.get(session_id, [])
        session = sessions.get(session_id)
        has_recorded_store = any(map(_record_might_hold_store, rows))
        has_provider_store = session is not None and _session_holds_store(session)
        missing_workflow = session is None and any(not row.recorded_snapshot for row in rows)
        if not (has_recorded_store or has_provider_store or missing_workflow):
            continue
        if any(row.waiting_workflow for row in rows):
            waiting += 1
            continue
        if session is None:
            running += 1  # Cannot prove an unreadable record is idle.
            continue
        try:
            is_paused = await _paused(client, session_id)
        except APIError:
            running += 1
            continue
        if is_paused:
            paused += 1
        elif session.status == "running" or any(row.turn_running for row in rows):
            running += 1
        else:
            idle += 1
    return MemoryContinuityCounts(
        workspace=tenant_id,
        idle=idle,
        turn_running=running,
        turn_paused=paused,
        waiting_workflow_run=waiting,
    )
