"""Durable initial status-card intents for Discord and Slack turns."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import cast

from daimon.core._models import TurnCardIntent
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.worker_ownership import owner_is_alive
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession


class TurnCardIntentConflictError(ValueError):
    """The same tenant-scoped turn token was reused with a different address."""


async def create_turn_card_intent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    turn_token: uuid.UUID,
    channel_id: str | None = None,
    owner_key: int | None = None,
) -> TurnCardIntentRow:
    """Create or return the intent identified by this turn's stable token.

    The caller must commit this row before posting to the platform. `flush()`
    alone is not durable and cannot make the intent visible to a boot sweep.
    Reusing a token is idempotent when the platform address is unchanged.
    """
    statement = (
        insert(TurnCardIntent)
        .values(
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            turn_token=turn_token,
            channel_id=channel_id,
            owner_key=owner_key,
        )
        .on_conflict_do_nothing(
            index_elements=[TurnCardIntent.tenant_id, TurnCardIntent.turn_token]
        )
    )
    await session.execute(statement)
    orm = (
        await session.execute(
            select(TurnCardIntent).where(
                TurnCardIntent.tenant_id == tenant_id,
                TurnCardIntent.turn_token == turn_token,
            )
        )
    ).scalar_one()
    if (orm.platform, orm.thread_id, orm.channel_id) != (platform, thread_id, channel_id):
        raise TurnCardIntentConflictError("turn token was reused with a different platform address")
    return TurnCardIntentRow.model_validate(orm)


async def record_turn_card_message(
    session: AsyncSession,
    *,
    id: uuid.UUID,
    message_id: str,
) -> bool:
    """Record a successful platform post without overwriting another result.

    Returns True when this call records the ID or confirms the same ID was
    already recorded. A retired row or a different recorded ID returns False.
    """
    if not message_id:
        raise ValueError("message_id must be nonempty")
    result = await session.execute(
        update(TurnCardIntent)
        .where(
            TurnCardIntent.id == id,
            TurnCardIntent.status == "prepared",
            TurnCardIntent.message_id.is_(None),
        )
        .values(status="posted", message_id=message_id, updated_at=func.now())
    )
    if cast(CursorResult[object], result).rowcount == 1:
        await session.flush()
        return True
    existing = (
        await session.execute(select(TurnCardIntent).where(TurnCardIntent.id == id))
    ).scalar_one_or_none()
    await session.flush()
    return (
        existing is not None and existing.status == "posted" and existing.message_id == message_id
    )


async def retire_turn_card_intent(
    session: AsyncSession,
    *,
    id: uuid.UUID,
    expected_message_id: str | None,
) -> bool:
    """Retire only the active intent whose stored message ID matches the read.

    `None` matches only a still-prepared intent with no recorded message ID.
    Choosing when that is safe belongs to the adapter recovery policy.
    """
    result = await session.execute(
        update(TurnCardIntent)
        .where(
            TurnCardIntent.id == id,
            TurnCardIntent.status.in_(("prepared", "posted")),
            TurnCardIntent.message_id.is_not_distinct_from(expected_message_id),
        )
        .values(status="retired", updated_at=func.now())
    )
    await session.flush()
    return cast(CursorResult[object], result).rowcount == 1


async def list_ended_cards(
    session: AsyncSession, *, platform: str, message_ids: Collection[str]
) -> set[tuple[uuid.UUID, str | None, str]]:
    """Which of these messages are cards that showed how their turn ended, each as
    (tenant, channel, message): the ones a retired intent names."""
    rows = await session.execute(
        select(
            TurnCardIntent.tenant_id, TurnCardIntent.channel_id, TurnCardIntent.message_id
        ).where(
            TurnCardIntent.platform == platform,
            TurnCardIntent.status == "retired",
            TurnCardIntent.message_id.in_(message_ids),
        )
    )
    return {(tenant, channel, message) for tenant, channel, message in rows if message is not None}


async def turn_card_intent_is_active(session: AsyncSession, *, id: uuid.UUID) -> bool:
    """Whether the turn behind this intent is still running.

    Terminal intents are retired or marked unrecoverable and pruned later,
    so a missing row means a finished turn.
    """
    status = await session.scalar(select(TurnCardIntent.status).where(TurnCardIntent.id == id))
    return status in ("prepared", "posted")


async def mark_turn_card_intent_unrecoverable(
    session: AsyncSession,
    *,
    id: uuid.UUID,
    cutoff: datetime,
) -> bool:
    """Close an aged active Discord intent after recovery cannot resolve it."""
    result = await session.execute(
        update(TurnCardIntent)
        .where(
            TurnCardIntent.id == id,
            TurnCardIntent.platform == "discord",
            TurnCardIntent.status.in_(("prepared", "posted")),
            TurnCardIntent.created_at <= cutoff,
        )
        .values(status="unrecoverable", updated_at=func.now())
    )
    await session.flush()
    return cast(CursorResult[object], result).rowcount == 1


async def record_turn_card_recovery_failure(
    session: AsyncSession,
    *,
    id: uuid.UUID,
) -> int | None:
    """Count one unresolved Discord recovery pass, across process restarts."""
    count = await session.scalar(
        update(TurnCardIntent)
        .where(
            TurnCardIntent.id == id,
            TurnCardIntent.platform == "discord",
            TurnCardIntent.status.in_(("prepared", "posted")),
        )
        .values(recovery_failures=TurnCardIntent.recovery_failures + 1)
        .returning(TurnCardIntent.recovery_failures)
    )
    await session.flush()
    return count


async def get_turn_card_intent(session: AsyncSession, *, id: uuid.UUID) -> TurnCardIntentRow | None:
    """Read the current row after recovery may have recorded its message ID."""
    orm = await session.scalar(select(TurnCardIntent).where(TurnCardIntent.id == id))
    return TurnCardIntentRow.model_validate(orm) if orm is not None else None


async def list_recoverable_turn_card_intents(
    session: AsyncSession,
    *,
    platform: str,
    exclude_live_owners: bool = False,
) -> list[TurnCardIntentRow]:
    """List every active intent for one adapter's boot recovery.

    Prepared rows with a NULL message ID are included deliberately. They mark
    the post/response-persistence crash window, whose recovery behavior is an
    adapter decision. Rows are not claimed or retired by this read.
    """
    rows = (
        await session.execute(
            select(TurnCardIntent)
            .where(
                TurnCardIntent.platform == platform,
                TurnCardIntent.status.in_(("prepared", "posted")),
            )
            .order_by(TurnCardIntent.created_at, TurnCardIntent.id)
        )
    ).scalars()
    result: list[TurnCardIntentRow] = []
    for row in rows:
        if (
            exclude_live_owners
            and row.owner_key is not None
            and await owner_is_alive(session, row.owner_key)
        ):
            continue
        result.append(TurnCardIntentRow.model_validate(row))
    return result


async def delete_retired_turn_card_intents(
    session: AsyncSession,
    *,
    cutoff: datetime,
    batch_size: int,
) -> int:
    """Delete at most batch_size terminal intents updated before cutoff."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    victims = (
        select(TurnCardIntent.id)
        .where(
            TurnCardIntent.status.in_(("retired", "unrecoverable")),
            TurnCardIntent.updated_at < cutoff,
        )
        .order_by(TurnCardIntent.updated_at, TurnCardIntent.id)
        .limit(batch_size)
    )
    result = await session.execute(delete(TurnCardIntent).where(TurnCardIntent.id.in_(victims)))
    await session.flush()
    return cast(CursorResult[object], result).rowcount or 0
