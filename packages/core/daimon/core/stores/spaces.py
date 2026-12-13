"""Async store for a workspace's Spaces, the rooms kept in them and the step that prepares
a workspace for them.

Every workspace has one `workspace` Space, made with it. A room set is the Space made from
an agent pinned to rooms; a `space` is one the access policy names. Rows keyed by a Space
name it in `space_id` beside their agent while both keys live; triggers from migration
`0258_spaces_stage_a` keep the two in step. Nothing reads these by Space while the `spaces`
switch is Off.

Callers own the transaction.
"""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime
from typing import Final, Literal

from daimon.core._models import SpaceRoom, SpaceStatus, SpaceSwitchDecision
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

Decision = Literal["keep", "move", "copy", "share_across_spaces", "drop"]
DECISIONS: Final[tuple[Decision, ...]] = ("keep", "move", "copy", "share_across_spaces", "drop")


def _md5_uuid(text: str) -> uuid.UUID:
    """Postgres's `md5(text)::uuid`, which the migration's triggers use for these ids."""
    return uuid.UUID(hashlib.md5(text.encode(), usedforsecurity=False).hexdigest())


def workspace_space_id(tenant_id: uuid.UUID) -> uuid.UUID:
    """The id of a workspace's own Space, the same in Python and in the database."""
    return _md5_uuid(f"ws:{tenant_id}")


def room_set_id(tenant_id: uuid.UUID, agent_name: str) -> uuid.UUID:
    """The id of the room set made from the agent named `agent_name` in a workspace."""
    return _md5_uuid(f"set:{tenant_id}:name:{agent_name}")


async def space_of_room(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> uuid.UUID | None:
    """The Space a room is kept in, or None for a room in its workspace's Space."""
    return await session.scalar(
        select(SpaceRoom.space_id).where(
            SpaceRoom.tenant_id == tenant_id, SpaceRoom.channel_id == channel_id
        )
    )


async def status_of(session: AsyncSession, *, tenant_id: uuid.UUID) -> SpaceStatus | None:
    """What preparing the workspace did, or None before it ran."""
    return await session.get(SpaceStatus, tenant_id)


def ready(status: SpaceStatus | None) -> bool:
    """Whether a workspace's `spaces` switch may turn on: prepared, checked since, and
    nothing happened since that it must see again."""
    return (
        status is not None
        and status.prepared_at is not None
        and status.verified_at is not None
        and status.verified_at >= status.prepared_at
        and status.stale_reason is None
    )


async def mark_prepared(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    default_agent_name: str | None,
    now: datetime,
) -> None:
    """Record that a workspace's rows were given their Spaces, for this default agent. It
    must be checked again (`mark_verified`) before its switch can turn on."""
    values = {
        "default_agent_name": default_agent_name,
        "prepared_at": now,
        "verified_at": None,
        "stale_reason": None,
    }
    await session.execute(
        insert(SpaceStatus)
        .values(tenant_id=tenant_id, **values)
        .on_conflict_do_update(index_elements=[SpaceStatus.tenant_id], set_=values)
    )


async def mark_verified(session: AsyncSession, *, tenant_id: uuid.UUID, now: datetime) -> bool:
    """Record that the check before switching found every difference decided. False when
    the workspace is not prepared, or something it must see happened since."""
    status = await session.get(SpaceStatus, tenant_id, with_for_update=True)
    if status is None or status.prepared_at is None or status.stale_reason is not None:
        return False
    status.verified_at = now
    await session.flush()
    return True


async def record_decision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    difference_key: str,
    decision: Decision,
    target_space_id: uuid.UUID | None,
    decided_by: str,
) -> None:
    """An operator's decision on one difference the check found; a later one replaces it.
    `decided_by` is a name the operator typed, never an account or chat user id: erasure
    leaves it, and it goes when the workspace is retired."""
    values = {
        "decision": decision,
        "target_space_id": target_space_id,
        "decided_by": decided_by,
    }
    await session.execute(
        insert(SpaceSwitchDecision)
        .values(tenant_id=tenant_id, difference_key=difference_key, **values)
        .on_conflict_do_update(
            index_elements=[SpaceSwitchDecision.tenant_id, SpaceSwitchDecision.difference_key],
            set_=values,
        )
    )


async def decisions(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> dict[str, SpaceSwitchDecision]:
    """Every decision recorded for a workspace, by difference."""
    rows = await session.scalars(
        select(SpaceSwitchDecision).where(SpaceSwitchDecision.tenant_id == tenant_id)
    )
    return {row.difference_key: row for row in rows}
