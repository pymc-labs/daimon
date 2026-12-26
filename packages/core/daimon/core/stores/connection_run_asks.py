"""Store for the connections a routine, watch or workflow uses, and where each stands.

A run nobody attends cannot press a card, so the first run refused for want of a yes leaves a
row here and its owner is asked once. A row stands for a task and a connection: `pending`
until the owner answers, `allowed` once they said yes, `declined` when they said not now or
took it back, `failed` when they cannot use the connection any more. What gates a run is
`connection_consents`, never this; the row is what the page shows and what is asked once.
Claims follow `connection_requests`: `claim_uncarded` hands a round's work to one worker and
`unclaim` gives it back.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Final, Literal

from daimon.core._models import ConnectionRunAsk, Tenant
from daimon.core.stores import CLAIM_LAPSES, claimable, locked_batch_ids
from daimon.core.stores.connection_requests import TELL_FOR
from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_run_asks",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

TaskKind = Literal["routine", "watch", "workflow"]
TASKS: Final[tuple[str, ...]] = ("routine", "watch", "workflow")
AskState = Literal["pending", "allowed", "declined", "failed"]
#: What makes a row new again: it came up now and nobody was told.
_RAISED: Final[dict[str, object]] = {
    "created_at": func.now(),
    "carded_at": None,
    "retry_at": None,
}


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
    account_id: uuid.UUID,
    agent_id: str,
    kind: TaskKind,
    place_id: str,
    connection_id: uuid.UUID,
    state: Literal["pending", "declined"] = "pending",
) -> bool:
    """Note that the task lacks the yes. True the first time, when its owner is to be asked
    (never, for `declined`); False when it was asked before, whatever they answered."""
    made = await session.scalar(
        insert(ConnectionRunAsk)
        .values(
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            kind=kind,
            place_id=place_id,
            connection_id=connection_id,
            state=state,
        )
        .on_conflict_do_nothing(constraint="uq_connection_run_asks_task")
        .returning(ConnectionRunAsk.id)
    )
    return made is not None


async def get_ask(session: AsyncSession, ask_id: uuid.UUID) -> RunAskRow | None:
    row = await session.get(ConnectionRunAsk, ask_id)
    return None if row is None else RunAskRow.model_validate(row)


async def list_for_task(session: AsyncSession, *, kind: TaskKind, place_id: str) -> list[RunAskRow]:
    rows = await session.scalars(
        select(ConnectionRunAsk)
        .where(ConnectionRunAsk.kind == kind, ConnectionRunAsk.place_id == place_id)
        .order_by(ConnectionRunAsk.created_at)
    )
    return [RunAskRow.model_validate(row) for row in rows]


async def settle(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    agent_id: str,
    kind: TaskKind,
    place_id: str,
    connection_id: uuid.UUID,
    state: AskState,
) -> None:
    """Record where the task stands with the connection. `failed` is sent out: the next round
    tells whoever is to know."""
    values: dict[str, object] = {"state": state, "account_id": account_id}
    if state == "failed":
        values |= _RAISED
    await session.execute(
        insert(ConnectionRunAsk)
        .values(
            tenant_id=tenant_id,
            agent_id=agent_id,
            kind=kind,
            place_id=place_id,
            connection_id=connection_id,
            **values,
        )
        .on_conflict_do_update(constraint="uq_connection_run_asks_task", set_=values)
    )


async def fail_allowed(session: AsyncSession, *conditions: ColumnElement[bool]) -> None:
    """The tasks that held a yes matching `conditions` cannot use the connection any more."""
    await session.execute(
        update(ConnectionRunAsk)
        .where(ConnectionRunAsk.state == "allowed", *conditions)
        .values(state="failed", **_RAISED)
    )


async def silence(session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID) -> None:
    """Nobody is asked or told about the tasks that lack the connection."""
    await session.execute(
        update(ConnectionRunAsk)
        .where(
            ConnectionRunAsk.tenant_id == tenant_id,
            ConnectionRunAsk.connection_id == connection_id,
            ConnectionRunAsk.state.in_(("pending", "failed")),
        )
        .values(state="declined")
    )


async def fail_task(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, kind: TaskKind, place_id: str
) -> None:
    """Whoever the task runs for is gone: each yes it held is lost."""
    await fail_allowed(
        session,
        ConnectionRunAsk.tenant_id == tenant_id,
        ConnectionRunAsk.agent_id == agent_id,
        ConnectionRunAsk.kind == kind,
        ConnectionRunAsk.place_id == place_id,
    )


async def delete_for_task(session: AsyncSession, *, kind: TaskKind, place_id: str) -> None:
    """The task is gone or changed: what it lacked is not asked again."""
    await session.execute(
        delete(ConnectionRunAsk).where(
            ConnectionRunAsk.kind == kind, ConnectionRunAsk.place_id == place_id
        )
    )


async def delete_one(
    session: AsyncSession, *, kind: TaskKind, place_id: str, connection_id: uuid.UUID
) -> None:
    await session.execute(
        delete(ConnectionRunAsk).where(
            ConnectionRunAsk.kind == kind,
            ConnectionRunAsk.place_id == place_id,
            ConnectionRunAsk.connection_id == connection_id,
        )
    )


async def claim_uncarded(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[RunAskRow]:
    """Asks on `platform` whose message has not gone out (to the owner for `pending`; for
    `failed`, to whom `run_cards.tell` says) and that came up within `TELL_FOR`, claimed
    (`carded_at` set; one not `sent` within `CLAIM_LAPSES` is claimed again)."""
    ids = locked_batch_ids(
        select(ConnectionRunAsk.id)
        .where(
            ConnectionRunAsk.state.in_(("pending", "failed")),
            claimable(ConnectionRunAsk.carded_at, ConnectionRunAsk.retry_at, now),
            ConnectionRunAsk.created_at >= func.now() - TELL_FOR,
            ConnectionRunAsk.tenant_id.in_(
                select(Tenant.id).where(Tenant.platform == platform, Tenant.archived_at.is_(None))
            ),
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
    "TASKS",
    "AskState",
    "RunAskRow",
    "TaskKind",
    "claim_uncarded",
    "delete_for_task",
    "delete_one",
    "fail_allowed",
    "fail_task",
    "get_ask",
    "list_for_task",
    "open_ask",
    "sent",
    "settle",
    "silence",
    "unclaim",
]
