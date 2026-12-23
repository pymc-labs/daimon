"""Store for connection requests: a decision an admin is asked to make about a connection.

A request is a share, a looser `changes` setting, tools that wait for review, skills that
wait for approval, or a connection for an agent. One is open per connection, kind and share, and
for an agent per connection, agent and person (`open_request` refreshes it).
Cards and the requester's notice follow the publish-request pattern: `claim_uncarded` and
`claim_untold` hand each round's work to one worker, `unclaim` gives it back.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import ConnectionRequest, Tenant
from daimon.core.stores import locked_batch_ids
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ColumnElement, CursorResult, case, delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_requests",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""

#: How long after its decision a requester who asked outside chat is still told it.
TELL_FOR = timedelta(days=1)

RequestKind = Literal["share", "changes", "tools", "skills", "agent"]
RequestState = Literal["open", "approved", "declined"]


class ConnectionRequestRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    kind: RequestKind
    connection_id: uuid.UUID | None
    share_id: uuid.UUID | None
    agent_id: str | None = None
    form_id: str | None = Field(default=None, repr=False)
    payload: dict[str, Any]
    requested_by: uuid.UUID | None
    requester_platform: str | None
    requester_platform_user_id: str | None
    state: RequestState
    decided_by: uuid.UUID | None
    decided_at: datetime | None
    carded_at: datetime | None
    told_at: datetime | None
    created_at: datetime


async def open_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    kind: RequestKind,
    connection_id: uuid.UUID | None,
    share_id: uuid.UUID | None = None,
    agent_id: str | None = None,
    form_id: str | None = None,
    payload: dict[str, Any],
    requested_by: uuid.UUID | None,
    requester_platform: str | None = None,
    requester_platform_user_id: str | None = None,
) -> ConnectionRequestRow:
    """Ask for a decision. `requested_by` is None when Daimon raised it. `agent_id` is who an
    `agent` request is for, `form_id` the request card the person used. When the same
    request is already open, its payload is replaced and, if that changed it, its card is
    claimable again and it gets a new id, so a card or page that showed the old ask finds the
    request gone and a press on it decides nothing."""
    stmt = insert(ConnectionRequest).values(
        tenant_id=tenant_id,
        kind=kind,
        connection_id=connection_id,
        share_id=share_id,
        agent_id=agent_id,
        form_id=form_id,
        payload=payload,
        requested_by=requested_by,
        requester_platform=requester_platform,
        requester_platform_user_id=requester_platform_user_id,
    )
    changed = ConnectionRequest.payload.is_distinct_from(stmt.excluded.payload)
    of_agent = kind == "agent"
    stmt = stmt.on_conflict_do_update(
        index_elements=["connection_id", "agent_id", "requested_by"]
        if of_agent
        else ["connection_id", "kind", "share_id"],
        index_where=text(f"state = 'open' AND kind {'=' if of_agent else '<>'} 'agent'"),
        set_={
            "payload": stmt.excluded.payload,
            "form_id": func.coalesce(stmt.excluded.form_id, ConnectionRequest.form_id),
            "id": case((changed, func.gen_random_uuid()), else_=ConnectionRequest.id),
            "carded_at": case((changed, None), else_=ConnectionRequest.carded_at),
        },
    ).returning(ConnectionRequest)
    orm = await session.scalar(stmt)
    assert orm is not None, "an upsert returns its row"
    return ConnectionRequestRow.model_validate(orm)


async def get_request(
    session: AsyncSession, *, tenant_id: uuid.UUID, request_id: uuid.UUID, lock: bool = False
) -> ConnectionRequestRow | None:
    stmt = select(ConnectionRequest).where(
        ConnectionRequest.tenant_id == tenant_id, ConnectionRequest.id == request_id
    )
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    orm = await session.scalar(stmt)
    return None if orm is None else ConnectionRequestRow.model_validate(orm)


async def tenant_of(session: AsyncSession, request_id: uuid.UUID) -> uuid.UUID | None:
    """A request's workspace, for a press in a private message that names none."""
    return await session.scalar(
        select(ConnectionRequest.tenant_id).where(ConnectionRequest.id == request_id)
    )


async def inbox_requests(
    session: AsyncSession, *, tenant_id: uuid.UUID, decided_since: datetime
) -> list[ConnectionRequestRow]:
    """Open requests, and those decided since `decided_since`, newest first."""
    rows = await session.scalars(
        select(ConnectionRequest)
        .where(
            ConnectionRequest.tenant_id == tenant_id,
            (ConnectionRequest.state == "open") | (ConnectionRequest.decided_at >= decided_since),
        )
        .order_by(ConnectionRequest.created_at.desc())
        .limit(100)
    )
    return [ConnectionRequestRow.model_validate(r) for r in rows]


async def count_pending(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(ConnectionRequest)
            .where(ConnectionRequest.tenant_id == tenant_id, ConnectionRequest.state == "open")
        )
        or 0
    )


async def decide_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    state: Literal["approved", "declined"],
    by: uuid.UUID,
    now: datetime,
) -> ConnectionRequestRow | None:
    """Decide an open request. None when it is gone or already decided, so two admins who
    press together get one decision. A declined request lets go of its share, so dropping
    the share does not delete the request the requester is still to be told about."""
    values: dict[str, Any] = {"state": state, "decided_by": by, "decided_at": now}
    if state == "declined":
        values["share_id"] = None
    orm = await session.scalar(
        update(ConnectionRequest)
        .where(
            ConnectionRequest.tenant_id == tenant_id,
            ConnectionRequest.id == request_id,
            ConnectionRequest.state == "open",
        )
        .values(values)
        .returning(ConnectionRequest)
    )
    return None if orm is None else ConnectionRequestRow.model_validate(orm)


async def approve_open(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    kind: RequestKind,
    connection_id: uuid.UUID | None,
    share_id: uuid.UUID | None = None,
    payload: dict[str, Any] | None = None,
    by: uuid.UUID,
    now: datetime,
) -> ConnectionRequestRow | None:
    """Mark approved the open request that asks what an admin just did directly, so its
    requester is told. `payload` None matches any. None when no such request is open."""
    stmt = update(ConnectionRequest).where(
        ConnectionRequest.tenant_id == tenant_id,
        ConnectionRequest.state == "open",
        ConnectionRequest.kind == kind,
        ConnectionRequest.connection_id.is_not_distinct_from(connection_id),
        ConnectionRequest.share_id.is_not_distinct_from(share_id),
    )
    if payload is not None:
        stmt = stmt.where(ConnectionRequest.payload == payload)
    orm = await session.scalar(
        stmt.values(state="approved", decided_by=by, decided_at=now).returning(ConnectionRequest)
    )
    return None if orm is None else ConnectionRequestRow.model_validate(orm)


async def drop_for_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """The agent is archived: nobody is asked about it any more."""
    await session.execute(
        delete(ConnectionRequest).where(
            ConnectionRequest.tenant_id == tenant_id,
            ConnectionRequest.agent_id == agent_id,
            ConnectionRequest.state == "open",
        )
    )


async def approved_agents(
    session: AsyncSession, *, tenant_id: uuid.UUID, connection_id: uuid.UUID
) -> set[str]:
    """The agents an approved request gave the connection to."""
    rows = await session.scalars(
        select(ConnectionRequest.agent_id).where(
            ConnectionRequest.tenant_id == tenant_id,
            ConnectionRequest.connection_id == connection_id,
            ConnectionRequest.kind == "agent",
            ConnectionRequest.state == "approved",
        )
    )
    return {agent_id for agent_id in rows if agent_id is not None}


async def list_open(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[ConnectionRequestRow]:
    """Open requests, oldest first."""
    rows = await session.scalars(
        select(ConnectionRequest)
        .where(ConnectionRequest.tenant_id == tenant_id, ConnectionRequest.state == "open")
        .order_by(ConnectionRequest.created_at, ConnectionRequest.id)
    )
    return [ConnectionRequestRow.model_validate(r) for r in rows]


async def unclaim(
    session: AsyncSession,
    request_id: uuid.UUID,
    claim: Literal["carded_at", "told_at"],
    *,
    retry_at: datetime | None = None,
) -> None:
    """Give back a claim, to be tried again from `retry_at` (the next round if None)."""
    await session.execute(
        update(ConnectionRequest)
        .where(ConnectionRequest.id == request_id)
        .values({claim: None, "retry_at": retry_at})
    )


async def mark_no_admin(session: AsyncSession, request_id: uuid.UUID, now: datetime) -> bool:
    """Note that the requester is told no admin can get the card. False when they already were."""
    found = await session.scalar(
        update(ConnectionRequest)
        .where(ConnectionRequest.id == request_id, ConnectionRequest.no_admin_at.is_(None))
        .values(no_admin_at=now)
        .returning(ConnectionRequest.id)
    )
    return found is not None


async def unmark_no_admin(session: AsyncSession, request_id: uuid.UUID) -> None:
    """Take back `mark_no_admin`, because the requester's card did not go out."""
    await session.execute(
        update(ConnectionRequest).where(ConnectionRequest.id == request_id).values(no_admin_at=None)
    )


def _due(now: datetime) -> ColumnElement[bool]:
    return ConnectionRequest.retry_at.is_(None) | (ConnectionRequest.retry_at <= now)


def _on(platform: str) -> ColumnElement[bool]:
    return ConnectionRequest.tenant_id.in_(select(Tenant.id).where(Tenant.platform == platform))


async def claim_uncarded(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[ConnectionRequestRow]:
    """Open requests on `platform` whose admins have no card yet, claimed (`carded_at` set)."""
    ids = locked_batch_ids(
        select(ConnectionRequest.id)
        .where(
            ConnectionRequest.state == "open",
            ConnectionRequest.carded_at.is_(None),
            _due(now),
            _on(platform),
        )
        .order_by(ConnectionRequest.created_at),
        limit,
    )
    rows = await session.scalars(
        update(ConnectionRequest)
        .where(ConnectionRequest.id.in_(ids))
        .values(carded_at=now)
        .returning(ConnectionRequest)
    )
    return [ConnectionRequestRow.model_validate(r) for r in rows]


async def claim_untold(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[ConnectionRequestRow]:
    """Requests on `platform` decided within `TELL_FOR` whose requester has not been told,
    claimed (`told_at` set). A request Daimon raised, or whose requester was erased, has
    nobody to tell."""
    ids = locked_batch_ids(
        select(ConnectionRequest.id)
        .where(
            ConnectionRequest.state != "open",
            ConnectionRequest.told_at.is_(None),
            ConnectionRequest.requester_platform_user_id.is_not(None),
            ConnectionRequest.decided_at >= now - TELL_FOR,
            _due(now),
            _on(platform),
        )
        .order_by(ConnectionRequest.decided_at),
        limit,
    )
    rows = await session.scalars(
        update(ConnectionRequest)
        .where(ConnectionRequest.id.in_(ids))
        .values(told_at=now)
        .returning(ConnectionRequest)
    )
    return [ConnectionRequestRow.model_validate(r) for r in rows]


def _raised_by(account_id: uuid.UUID) -> ColumnElement[bool]:
    return ConnectionRequest.requested_by == account_id


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    return (
        await session.scalar(
            select(func.count()).select_from(ConnectionRequest).where(_raised_by(account_id))
        )
        or 0
    )


async def erase_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id` when the person left that workspace: the person's
    open requests go; the decided ones stay as the workspace's record and lose the person's
    chat user id (the account id is cleared when the account goes). Returns the rows touched."""
    mine = _raised_by(account_id)
    if tenant_id is not None:
        mine = mine & (ConnectionRequest.tenant_id == tenant_id)
    opened = await session.execute(
        delete(ConnectionRequest).where(mine, ConnectionRequest.state == "open")
    )
    kept = await session.execute(
        update(ConnectionRequest)
        .where(mine)
        .values(requester_platform=None, requester_platform_user_id=None)
    )
    return cast(CursorResult[Any], opened).rowcount + cast(CursorResult[Any], kept).rowcount
