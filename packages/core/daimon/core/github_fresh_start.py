"""The way on from a conversation whose repos nobody can yet say this turn may use.

When the room rule's answer is unknown and no fresh read is coming, a conversation that has
the agent's repos is neither run nor replaced (`daimon.core.turn.errors.GithubAccessUnknown`),
so its files stay. The person's own press of "Start fresh without repos" is the one thing that
passes: it records a fresh start for that conversation and queues the request that was refused,
which then runs in a new conversation built without GitHub, whatever the answer is by then
(`pressed_without_repos`), and with nothing carried over (`daimon.core.session_preparation`).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.stores.domain import ChatPlatform
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_session_lineage import request_fresh_start
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from sqlalchemy.ext.asyncio import AsyncSession

FreshWithoutRepos = Literal["started", "already_started", "gone"]


def _press_key(mapping_id: uuid.UUID) -> uuid.UUID:
    return uuid.uuid5(mapping_id, "start-fresh-without-repos")


async def pressed_without_repos(session: AsyncSession, *, mapping_id: uuid.UUID) -> bool:
    """Whether the fresh start recorded on this conversation came from the press, which
    promises a conversation without repos whatever the answer is when it runs."""
    return await get_continuation(session, idempotency_key=_press_key(mapping_id)) is not None


async def start_fresh_without_repos(
    session: AsyncSession,
    *,
    mapping_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: ChatPlatform,
    parent_channel_id: str,
    requester_external_user_id: str,
    requested_work: str | None,
    asked_by_presser: bool = False,
    now: datetime | None = None,
) -> FreshWithoutRepos:
    """Record the fresh start and queue the refused request; `session` holds a transaction.

    The presser may: the conversation is theirs, or they wrote the refused message
    (`asked_by_presser`), as in a shared conversation, whose owner is no person.
    "gone": the conversation is no longer live, or the presser may not. "already_started": a
    fresh start is already recorded, so nothing is queued twice.
    """
    row = await get_thread_session_by_id(session, id=mapping_id)
    if (
        row is None
        or row.status != "live"
        or (row.account_id != account_id and not asked_by_presser)
        or row.platform != platform
        or row.ma_agent_id is None
    ):
        return "gone"
    if row.fresh_start_requested_at is not None:
        return "already_started"
    at = now or datetime.now(UTC)
    await request_fresh_start(session, id=row.id, at=at)
    snapshot = row.effective_config
    await enqueue_wake(
        session,
        ContinuationRequest(
            tenant_id=row.tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=row.thread_id,
            requester_account_id=account_id,
            requester_external_user_id=requester_external_user_id,
            target_ma_agent_id=row.ma_agent_id,
            target_name=(snapshot.agent_name if snapshot is not None else None) or "the agent",
            requested_work=requested_work,
            reason="github_access_ready",
            attended=True,
            idempotency_key=_press_key(row.id),
        ),
        available_at=at,
    )
    return "started"


__all__ = ["FreshWithoutRepos", "pressed_without_repos", "start_fresh_without_repos"]
