"""Store for writes an agent step proposed: recorded during the turn, decided in the inbox,
sent by the step afterwards."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal

from daimon.core._models import WorkflowProposal
from pydantic import BaseModel, ConfigDict
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

#: Proposals one step may record; more are refused to the agent.
MAX_PER_STEP: Final = 20
#: `server_url` of a call Daimon never sends: once approved, the agent makes it itself.
BY_AGENT: Final = ""
_TICK: Final = timedelta(microseconds=1)

Status = Literal["proposed", "approved", "rejected", "sent", "failed", "unknown"]


class Proposal(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    step_id: uuid.UUID
    server_url: str
    #: `server/tool`.
    tool: str
    arguments: dict[str, Any]
    arguments_hash: str
    reason: str | None
    status: Status
    result: dict[str, Any] | None
    decided_by_account_id: uuid.UUID | None
    #: Set when the send starts: an approved proposal with it went out, or may have.
    sent_at: datetime | None = None
    created_at: datetime

    @property
    def by_agent(self) -> bool:
        return self.server_url == BY_AGENT

    @property
    def let_through(self) -> bool:
        """The agent made its approved call: a person said yes to exactly it."""
        yes = self.status == "approved" and self.decided_by_account_id is not None
        return self.by_agent and yes and self.sent_at is not None


def arguments_hash(arguments: dict[str, Any]) -> str:
    blob = json.dumps(arguments, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode()).hexdigest()


async def proposals_of(session: AsyncSession, step_id: uuid.UUID) -> list[Proposal]:
    rows = await session.scalars(
        select(WorkflowProposal)
        .where(WorkflowProposal.step_id == step_id)
        .order_by(WorkflowProposal.created_at, WorkflowProposal.id)
    )
    return [Proposal.model_validate(r) for r in rows]


async def add_proposal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    step_id: uuid.UUID,
    server_url: str,
    tool: str,
    arguments: dict[str, Any],
    reason: str | None,
) -> tuple[int, Proposal] | None:
    """Record a proposal (the same call twice is one); its 1-based number, or None when the
    step has proposed its maximum."""
    digest = arguments_hash(arguments)
    existing = await proposals_of(session, step_id)
    for n, p in enumerate(existing, 1):
        if p.tool == tool and p.arguments_hash == digest and p.server_url == server_url:
            return n, p
    if len(existing) >= MAX_PER_STEP:
        return None
    now = datetime.now(UTC)
    row = WorkflowProposal(
        tenant_id=tenant_id,
        step_id=step_id,
        server_url=server_url,
        tool=tool,
        arguments=arguments,
        arguments_hash=digest,
        reason=reason,
        # Proposals made in one transaction would share `now()`; keep them in order.
        created_at=max(now, existing[-1].created_at + _TICK) if existing else now,
    )
    session.add(row)
    await session.flush()
    await session.refresh(row)
    return len(existing) + 1, Proposal.model_validate(row)


async def drop_unanswered(session: AsyncSession, step_id: uuid.UUID, *, before: datetime) -> None:
    """Remove the step's proposals no one answered from before `before` (an earlier attempt):
    a new attempt neither waits on them nor sends them."""
    await session.execute(
        delete(WorkflowProposal).where(
            WorkflowProposal.step_id == step_id,
            WorkflowProposal.status == "proposed",
            WorkflowProposal.created_at < before,
        )
    )


async def decide_proposals(
    session: AsyncSession,
    step_id: uuid.UUID,
    *,
    approved: Collection[uuid.UUID],
    by: uuid.UUID | None,
    now: datetime,
    by_agent: bool = False,
) -> None:
    """Approve the listed proposals of the step and reject its other open ones of that kind:
    those Daimon sends, or those the agent makes itself (`by_agent`)."""
    url = WorkflowProposal.server_url
    kind = url == BY_AGENT if by_agent else url != BY_AGENT
    for status, chosen in (("approved", True), ("rejected", False)):
        picked = WorkflowProposal.id.in_(list(approved))
        await session.execute(
            update(WorkflowProposal)
            .where(
                WorkflowProposal.step_id == step_id,
                WorkflowProposal.status == "proposed",
                kind,
                picked if chosen else ~picked,
            )
            .values(status=status, decided_by_account_id=by, decided_at=now)
        )


async def claim_send(session: AsyncSession, proposal_id: uuid.UUID, *, now: datetime) -> bool:
    """Mark an approved proposal as sending, before the call; False when one already is."""
    claimed = await session.scalar(
        update(WorkflowProposal)
        .where(
            WorkflowProposal.id == proposal_id,
            WorkflowProposal.status == "approved",
            WorkflowProposal.sent_at.is_(None),
        )
        .values(sent_at=now)
        .returning(WorkflowProposal.id)
    )
    return claimed is not None


async def settle_proposal(
    session: AsyncSession,
    proposal_id: uuid.UUID,
    *,
    status: Status,
    result: dict[str, Any] | None,
    now: datetime,
    claimed: bool = True,
) -> None:
    """Settle a proposal. A caller that never claimed its send settles only one still unsent:
    another worker may have claimed it and finished since."""
    guard = (
        []
        if claimed
        else [WorkflowProposal.status == "approved", WorkflowProposal.sent_at.is_(None)]
    )
    await session.execute(
        update(WorkflowProposal)
        .where(WorkflowProposal.id == proposal_id, *guard)
        .values(status=status, result=result, sent_at=func.coalesce(WorkflowProposal.sent_at, now))
    )
