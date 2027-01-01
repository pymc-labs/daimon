"""Gated tool calls waiting on the requester's Approve card (`daimon.core.host_calls`).

A provider-hosted turn can't show a confirmation card, so the MCP gate records the
call here and Daimon posts the card itself. Every step is one conditional UPDATE, so
a double press or two consumers move a row exactly once.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from daimon.core._models import HostCallCard
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

HostCallStatus = Literal[
    "pending", "approved", "executing", "applied", "failed", "denied", "cancelled", "expired"
]

Finished = Literal["applied", "failed"]

# Open asks one origin may hold. Denied cards count too, so a model that keeps asking
# after a No can't flood the thread with cards.
MAX_OPEN_PER_ORIGIN = 5


@dataclass(frozen=True)
class HostCallCardRow:
    id: uuid.UUID
    tenant_id: uuid.UUID
    origin_id: uuid.UUID
    requester_account_id: uuid.UUID
    requester_platform_user_id: str
    platform: str
    channel_id: str
    thread_id: str
    executing_agent_id: uuid.UUID
    executing_ma_agent_id: str
    agent_name: str
    tool_name: str
    args_digest: str
    reference: dict[str, Any]
    status: HostCallStatus
    outcome: str | None
    message_id: str | None
    expires_at: datetime


def _row(record: HostCallCard) -> HostCallCardRow:
    return HostCallCardRow(
        id=record.id,
        tenant_id=record.tenant_id,
        origin_id=record.origin_id,
        requester_account_id=record.requester_account_id,
        requester_platform_user_id=record.requester_platform_user_id,
        platform=record.platform,
        channel_id=record.channel_id,
        thread_id=record.thread_id,
        executing_agent_id=record.executing_agent_id,
        executing_ma_agent_id=record.executing_ma_agent_id,
        agent_name=record.agent_name,
        tool_name=record.tool_name,
        args_digest=record.args_digest,
        reference=dict(record.reference),
        status=record.status,  # pyright: ignore[reportArgumentType]
        outcome=record.outcome,
        message_id=record.message_id,
        expires_at=record.expires_at,
    )


@dataclass(frozen=True)
class Created:
    row: HostCallCardRow
    # False when a retry of the same pending call found the existing card.
    fresh: bool


async def create_card(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    origin_id: uuid.UUID,
    requester_account_id: uuid.UUID,
    requester_platform_user_id: str,
    platform: str,
    channel_id: str,
    thread_id: str,
    executing_agent_id: uuid.UUID,
    executing_ma_agent_id: str,
    agent_name: str,
    tool_name: str,
    args_digest: str,
    reference: dict[str, Any],
    expires_at: datetime,
) -> Created | None:
    """Record one gated call; None when the origin already holds its cap of open asks."""
    existing = await _pending(session, origin_id, tool_name, args_digest)
    if existing is not None:
        return Created(existing, fresh=False)
    open_count = await session.scalar(
        select(func.count())
        .select_from(HostCallCard)
        .where(
            HostCallCard.origin_id == origin_id,
            HostCallCard.status.in_(("pending", "denied")),
        )
    )
    if (open_count or 0) >= MAX_OPEN_PER_ORIGIN:
        return None
    inserted = await session.scalar(
        insert(HostCallCard)
        .values(
            tenant_id=tenant_id,
            origin_id=origin_id,
            requester_account_id=requester_account_id,
            requester_platform_user_id=requester_platform_user_id,
            platform=platform,
            channel_id=channel_id,
            thread_id=thread_id,
            executing_agent_id=executing_agent_id,
            executing_ma_agent_id=executing_ma_agent_id,
            agent_name=agent_name,
            tool_name=tool_name,
            args_digest=args_digest,
            reference=reference,
            expires_at=expires_at,
            status="pending",
        )
        .on_conflict_do_nothing(
            index_elements=["origin_id", "tool_name", "args_digest"],
            # A literal: Postgres matches a partial index only on its exact predicate.
            index_where=text("status = 'pending'"),
        )
        .returning(HostCallCard)
    )
    if inserted is not None:
        return Created(_row(inserted), fresh=True)
    # A concurrent retry inserted the same call between the lookup and the insert.
    raced = await _pending(session, origin_id, tool_name, args_digest)
    return Created(raced, fresh=False) if raced is not None else None


async def _pending(
    session: AsyncSession, origin_id: uuid.UUID, tool_name: str, args_digest: str
) -> HostCallCardRow | None:
    record = await session.scalar(
        select(HostCallCard).where(
            HostCallCard.origin_id == origin_id,
            HostCallCard.tool_name == tool_name,
            HostCallCard.args_digest == args_digest,
            HostCallCard.status == "pending",
        )
    )
    return _row(record) if record is not None else None


async def get_card(
    session: AsyncSession, *, tenant_id: uuid.UUID, card_id: uuid.UUID
) -> HostCallCardRow | None:
    record = await session.scalar(
        select(HostCallCard).where(HostCallCard.id == card_id, HostCallCard.tenant_id == tenant_id)
    )
    return _row(record) if record is not None else None


async def tenant_of(session: AsyncSession, card_id: uuid.UUID) -> uuid.UUID | None:
    """A card's workspace, for a press in a private message that names none."""
    return await session.scalar(select(HostCallCard.tenant_id).where(HostCallCard.id == card_id))


async def list_cards(
    session: AsyncSession, *, tenant_id: uuid.UUID, thread_ids: Collection[str] | None = None
) -> list[HostCallCardRow]:
    """Every card a tenant holds, in `thread_ids` if given, oldest first."""
    query = select(HostCallCard).where(HostCallCard.tenant_id == tenant_id)
    if thread_ids is not None:
        query = query.where(HostCallCard.thread_id.in_(list(thread_ids)))
    records = await session.scalars(query.order_by(HostCallCard.created_at, HostCallCard.id))
    return [_row(record) for record in records]


async def mark_posted(session: AsyncSession, *, card_id: uuid.UUID, message_id: str) -> None:
    await session.execute(
        update(HostCallCard).where(HostCallCard.id == card_id).values(message_id=message_id)
    )


async def claim(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    card_id: uuid.UUID,
    to: Literal["approved", "denied"],
    now: datetime,
    outcome: str | None = None,
) -> HostCallCardRow | None:
    """Answer a pending, unexpired card once; None when another press or time won."""
    record = await session.scalar(
        update(HostCallCard)
        .where(
            HostCallCard.id == card_id,
            HostCallCard.tenant_id == tenant_id,
            HostCallCard.status == "pending",
            HostCallCard.expires_at > now,
        )
        .values(status=to, outcome=outcome)
        .returning(HostCallCard)
    )
    return _row(record) if record is not None else None


async def cancel(
    session: AsyncSession, *, tenant_id: uuid.UUID, card_id: uuid.UUID, outcome: str
) -> bool:
    """Cancel a card nobody answered; False when a press claimed it first."""
    cancelled = await session.scalar(
        update(HostCallCard)
        .where(
            HostCallCard.id == card_id,
            HostCallCard.tenant_id == tenant_id,
            HostCallCard.status == "pending",
        )
        .values(status="cancelled", outcome=outcome)
        .returning(HostCallCard.id)
    )
    return cancelled is not None


async def list_approved(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    executing_agent_id: uuid.UUID,
    requester_account_id: uuid.UUID,
    card_id: uuid.UUID | None = None,
) -> list[HostCallCardRow]:
    """Approved calls one person's wake turn runs, oldest first, or only `card_id`; others'
    wait for theirs."""
    records = await session.scalars(
        select(HostCallCard)
        .where(
            HostCallCard.tenant_id == tenant_id,
            HostCallCard.platform == platform,
            HostCallCard.thread_id == thread_id,
            HostCallCard.executing_agent_id == executing_agent_id,
            HostCallCard.requester_account_id == requester_account_id,
            HostCallCard.status == "approved",
            *([] if card_id is None else [HostCallCard.id == card_id]),
        )
        .order_by(HostCallCard.created_at)
    )
    return [_row(r) for r in records]


async def consume(
    session: AsyncSession,
    *,
    card_id: uuid.UUID,
    tool_name: str,
    args_digest: str,
    executing_agent_id: uuid.UUID,
    requester_account_id: uuid.UUID,
    now: datetime,
) -> HostCallCardRow | None:
    """Take an approved call to run it; None unless tool, args, agent and person all match."""
    record = await session.scalar(
        update(HostCallCard)
        .where(
            HostCallCard.id == card_id,
            HostCallCard.status == "approved",
            HostCallCard.tool_name == tool_name,
            HostCallCard.args_digest == args_digest,
            HostCallCard.executing_agent_id == executing_agent_id,
            HostCallCard.requester_account_id == requester_account_id,
        )
        .values(status="executing", executing_at=now)
        .returning(HostCallCard)
    )
    return _row(record) if record is not None else None


async def finish(
    session: AsyncSession,
    *,
    card_id: uuid.UUID,
    status: Finished,
    outcome: str,
) -> None:
    await session.execute(
        update(HostCallCard)
        .where(HostCallCard.id == card_id, HostCallCard.status == "executing")
        .values(status=status, outcome=outcome)
    )


async def fail_approved(session: AsyncSession, *, card_id: uuid.UUID, outcome: str) -> bool:
    """An approved call the wake could not run at all (no credential, no server)."""
    failed = await session.scalar(
        update(HostCallCard)
        .where(HostCallCard.id == card_id, HostCallCard.status == "approved")
        .values(status="failed", outcome=outcome)
        .returning(HostCallCard.id)
    )
    return failed is not None


async def list_unbegun(session: AsyncSession, *, platform: str) -> list[HostCallCardRow]:
    """Every approved call of `platform` that no turn has begun, in any workspace."""
    found = await session.scalars(
        select(HostCallCard).where(
            HostCallCard.platform == platform, HostCallCard.status == "approved"
        )
    )
    return [_row(record) for record in found]


async def delete_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """Delete every card a person asked for in one tenant: their args are personal data."""
    deleted = await session.execute(
        delete(HostCallCard)
        .where(
            HostCallCard.tenant_id == tenant_id,
            HostCallCard.platform == platform,
            HostCallCard.requester_platform_user_id == platform_user_id,
        )
        .returning(HostCallCard.id)
    )
    return len(deleted.all())


async def delete_for_agent(session: AsyncSession, *, agent_id: uuid.UUID) -> int:
    """A deleted agent's cards: no agents table cascades them."""
    deleted = await session.execute(
        delete(HostCallCard)
        .where(HostCallCard.executing_agent_id == agent_id)
        .returning(HostCallCard.id)
    )
    return len(deleted.all())


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Cards the account asked for; they cascade when the account is erased."""
    count = await session.scalar(
        select(func.count()).where(HostCallCard.requester_account_id == account_id)
    )
    return count or 0


async def sweep(
    session: AsyncSession,
    *,
    now: datetime,
    executing_before: datetime,
    crashed_outcome: str,
    unrun_outcome: str,
    retain_before: datetime,
) -> int:
    """Expire unanswered cards; fail approved calls nobody ran and ones a crashed worker left.

    Cards that expired before `retain_before` are deleted: their args hold what a person asked.

    A stuck `executing` row may or may not have run, so it is failed, never retried.
    An `approved` row past its expiry never reached a wake turn (the wake was refused or
    lost), so nothing ran: it is failed with `unrun_outcome`, never run late.
    """
    expired = await session.execute(
        update(HostCallCard)
        .where(HostCallCard.status == "pending", HostCallCard.expires_at <= now)
        .values(status="expired")
        .returning(HostCallCard.id)
    )
    stranded = await session.execute(
        update(HostCallCard)
        .where(HostCallCard.status == "approved", HostCallCard.expires_at <= now)
        .values(status="failed", outcome=unrun_outcome)
        .returning(HostCallCard.id)
    )
    stuck = await session.execute(
        update(HostCallCard)
        .where(HostCallCard.status == "executing", HostCallCard.executing_at <= executing_before)
        .values(status="failed", outcome=crashed_outcome)
        .returning(HostCallCard.id)
    )
    await session.execute(delete(HostCallCard).where(HostCallCard.expires_at < retain_before))
    return len(expired.all()) + len(stranded.all()) + len(stuck.all())
