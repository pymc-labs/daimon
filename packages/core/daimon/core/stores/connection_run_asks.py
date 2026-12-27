"""Store for the connections a routine, watch or workflow was refused, and where each stands.

A run nobody attends cannot press a card, so the first run refused for want of its owner's yes
leaves a row here and they are asked once for that connection, whatever task needs it next.
`pending` waits for them, `allowed` had their yes (`connection_approvals`, which alone gates a
run), `declined` is a not now, `failed` has nobody to ask. `claim_uncarded` hands a round's work
to one worker and `unclaim` gives it back.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Final, Literal, get_args

from daimon.core._models import ConnectionRunAsk, Tenant
from daimon.core.stores import CLAIM_LAPSES, claimable, locked_batch_ids
from daimon.core.stores.tenants import live_tenant_ids
from pydantic import BaseModel, ConfigDict
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_run_asks",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

#: How long after something came up a message about it still goes out.
TELL_FOR: Final = timedelta(days=1)

TaskKind = Literal["routine", "watch", "workflow"]
TASKS: Final[tuple[TaskKind, ...]] = get_args(TaskKind)
AskState = Literal["pending", "allowed", "declined", "failed"]


class RunAskRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: str
    kind: TaskKind
    place_id: str
    connection_id: uuid.UUID
    state: AskState
    created_at: datetime
    carded_at: datetime | None


async def open_ask(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    agent_id: str,
    kind: TaskKind,
    place_id: str,
    connection_id: uuid.UUID,
) -> bool:
    """Note that the task lacks its owner's yes, or an owner (`account_id` None). True when
    somebody is now to be told; False when they were before and did not say yes since."""
    waits = ("failed",) if account_id is None else ("pending", "declined")
    told = select(ConnectionRunAsk.id).where(
        ConnectionRunAsk.tenant_id == tenant_id,
        ConnectionRunAsk.account_id.is_not_distinct_from(account_id),
        ConnectionRunAsk.connection_id == connection_id,
        ConnectionRunAsk.state.in_(waits),
    )
    if account_id is None:
        told = told.where(ConnectionRunAsk.kind == kind, ConnectionRunAsk.place_id == place_id)
    if await session.scalar(told.limit(1)) is not None:
        return False
    now_open: dict[str, object] = {
        "account_id": account_id,
        "state": "failed" if account_id is None else "pending",
        "created_at": func.now(),
        "carded_at": None,
        "retry_at": None,
    }
    await session.execute(
        insert(ConnectionRunAsk)
        .values(
            tenant_id=tenant_id, agent_id=agent_id, kind=kind, place_id=place_id,
            connection_id=connection_id, **now_open,
        )
        .on_conflict_do_update(constraint="uq_connection_run_asks_task", set_=now_open)
    )  # fmt: skip
    return True


async def get_ask(session: AsyncSession, ask_id: uuid.UUID) -> RunAskRow | None:
    row = await session.get(ConnectionRunAsk, ask_id)
    return None if row is None else RunAskRow.model_validate(row)


async def tenant_of(session: AsyncSession, card_id: uuid.UUID) -> uuid.UUID | None:
    """The workspace of a press in a private message: the ask's, or the one that "Stop these"
    names itself."""
    for table, column in (
        (ConnectionRunAsk, ConnectionRunAsk.tenant_id),
        (Tenant, Tenant.id),
    ):
        if (
            tenant_id := await session.scalar(select(column).where(table.id == card_id))
        ) is not None:
            return tenant_id
    return None


async def list_for_task(session: AsyncSession, *, kind: TaskKind, place_id: str) -> list[RunAskRow]:
    rows = await session.scalars(
        select(ConnectionRunAsk)
        .where(ConnectionRunAsk.kind == kind, ConnectionRunAsk.place_id == place_id)
        .order_by(ConnectionRunAsk.created_at)
    )
    return [RunAskRow.model_validate(row) for row in rows]


async def decline(session: AsyncSession, ask_id: uuid.UUID) -> None:
    """The owner said not now: no run asks them for this connection again."""
    await session.execute(
        update(ConnectionRunAsk).where(ConnectionRunAsk.id == ask_id).values(state="declined")
    )


async def delete_for_task(session: AsyncSession, *, kind: TaskKind, place_id: str) -> None:
    """The task is gone."""
    await session.execute(
        delete(ConnectionRunAsk).where(
            ConnectionRunAsk.kind == kind, ConnectionRunAsk.place_id == place_id
        )
    )


async def claim_uncarded(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[RunAskRow]:
    """Asks on `platform` whose message has not gone out (to the owner for `pending`, to the
    picked admins for `failed`) and that came up within `TELL_FOR`, claimed
    (`carded_at` set; one not `sent` within `CLAIM_LAPSES` is claimed again)."""
    ids = locked_batch_ids(
        select(ConnectionRunAsk.id)
        .where(
            ConnectionRunAsk.state.in_(("pending", "failed")),
            claimable(ConnectionRunAsk.carded_at, ConnectionRunAsk.retry_at, now),
            ConnectionRunAsk.created_at >= func.now() - TELL_FOR,
            ConnectionRunAsk.tenant_id.in_(live_tenant_ids(platform)),
        )
        .order_by(ConnectionRunAsk.created_at),
        limit,
    )
    rows = await session.scalars(
        update(ConnectionRunAsk)
        .where(ConnectionRunAsk.id.in_(ids))
        .values(carded_at=now, retry_at=now + CLAIM_LAPSES)
        .returning(ConnectionRunAsk)
    )
    return [RunAskRow.model_validate(r) for r in rows]


async def sent(session: AsyncSession, ask_id: uuid.UUID) -> None:
    """A claimed message went out: the claim is not claimed again."""
    await session.execute(
        update(ConnectionRunAsk).where(ConnectionRunAsk.id == ask_id).values(retry_at=None)
    )


async def unclaim(
    session: AsyncSession, ask_id: uuid.UUID, *, retry_at: datetime | None = None
) -> None:
    """Give back a claim, to be tried again from `retry_at` (the next round if None)."""
    await session.execute(
        update(ConnectionRunAsk)
        .where(ConnectionRunAsk.id == ask_id)
        .values(carded_at=None, retry_at=retry_at)
    )


__all__ = [
    "TABLES",
    "TELL_FOR",
    "TASKS",
    "AskState",
    "RunAskRow",
    "TaskKind",
    "claim_uncarded",
    "decline",
    "delete_for_task",
    "get_ask",
    "list_for_task",
    "open_ask",
    "sent",
    "tenant_of",
    "unclaim",
]
