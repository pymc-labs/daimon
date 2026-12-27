"""The servers taken out of agents' definitions and made connections (`connections.move`).

One row per agent and server name, exact enough to put the server back. Holds nobody's data.
Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Any

from daimon.core._models import Connection, ConnectionMove, ConnectionTool, Tenant
from daimon.core.stores.tenants import background_tenant_ids
from pydantic import BaseModel, ConfigDict
from sqlalchemy import exists, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


class MoveRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: str
    name: str
    agent_name: str
    url: str
    entry: dict[str, Any] | None
    safety: dict[str, Any]
    connection_id: uuid.UUID | None
    own_connection_id: uuid.UUID | None
    undone_at: datetime | None = None
    moved_at: datetime


async def save(session: AsyncSession, row: MoveRow) -> None:
    """Note a move, in place of an earlier one of the same agent and name."""
    values = row.model_dump()
    await session.execute(
        insert(ConnectionMove)
        .values(values)
        .on_conflict_do_update(constraint="pk_connection_moves", set_=values)
    )


async def list_moves(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID | None = None,
    agent_id: str | None = None,
    connection_id: uuid.UUID | None = None,
) -> list[MoveRow]:
    """The moves, oldest first, of one workspace, agent or connection where given."""
    stmt = select(ConnectionMove)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionMove.tenant_id == tenant_id)
    if agent_id is not None:
        stmt = stmt.where(ConnectionMove.agent_id == agent_id)
    if connection_id is not None:
        stmt = stmt.where(
            (ConnectionMove.connection_id == connection_id)
            | (ConnectionMove.own_connection_id == connection_id)
        )
    rows = await session.scalars(
        stmt.order_by(ConnectionMove.moved_at, ConnectionMove.agent_id, ConnectionMove.name)
    )
    return [MoveRow.model_validate(row) for row in rows]


async def mark_undone(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    names: Collection[str],
    now: datetime | None,
) -> None:
    """The servers are back in the definition; `now` None says they are out of it again."""
    await session.execute(
        update(ConnectionMove)
        .where(
            ConnectionMove.tenant_id == tenant_id,
            ConnectionMove.agent_id == agent_id,
            ConnectionMove.name.in_(names),
        )
        .values(undone_at=now)
    )


async def unlisted(session: AsyncSession, *, now: datetime) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """The moved connections whose first good listing still sets what their tools may do, as
    `(workspace, connection)`. A signed one is not among them: only a call for a person can ask
    it (`calls`)."""
    rows = await session.execute(
        select(Connection.tenant_id, Connection.id)
        .where(Connection.approve_until > now, Connection.sign_in != "signed")
        .order_by(Connection.created_at)
    )
    return [(tenant_id, connection_id) for tenant_id, connection_id in rows]


async def held(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Whether the workspace's agents keep their servers until an operator starts the move."""
    return bool(await session.scalar(select(Tenant.servers_held).where(Tenant.id == tenant_id)))


async def open_until(session: AsyncSession, *, tenant_id: uuid.UUID) -> datetime | None:
    """Until when an agent of a workspace that was started may wait for its move. None: held, or
    closed, and then the tools of a server found in a definition since take the defaults."""
    return await session.scalar(select(Tenant.servers_open_until).where(Tenant.id == tenant_id))


async def any_left(session: AsyncSession, *, now: datetime) -> bool:
    """Whether a sweep has something to look at: a live workspace that is held or not closed yet,
    or a moved server that gave no listing."""
    left = select(Tenant.id).where(
        Tenant.id.in_(background_tenant_ids()),
        Tenant.servers_held | Tenant.servers_open_until.is_not(None),
    )
    return await session.scalar(left.limit(1)) is not None or bool(await unlisted(session, now=now))


async def unopened(session: AsyncSession) -> list[uuid.UUID]:
    """The held workspaces with a data server whose tools nothing let in yet."""
    let_in = exists().where(
        ConnectionTool.connection_id == Connection.id, ConnectionTool.level.is_not(None)
    )
    rows = await session.scalars(
        select(Connection.tenant_id)
        .join(Tenant, Tenant.id == Connection.tenant_id)
        .where(
            Tenant.servers_held,
            Tenant.archived_at.is_(None),
            Connection.kept_to_spaces,
            ~let_in,
            Connection.approve_until.is_(None),
        )
        .distinct()
    )
    return list(rows)


async def hold(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    await session.execute(
        update(Tenant)
        .where(Tenant.id == tenant_id)
        .values(servers_held=True, servers_open_until=None)
    )


async def start(session: AsyncSession, until: datetime, tenants: Collection[uuid.UUID]) -> None:
    """Let go those of the workspaces that are held; one started before keeps its days."""
    await session.execute(
        update(Tenant)
        .where(Tenant.id.in_(tenants), Tenant.servers_held)
        .values(servers_held=False, servers_open_until=until)
    )


async def close(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """No agent of the workspace is left, or its days are over."""
    await session.execute(
        update(Tenant).where(Tenant.id == tenant_id).values(servers_open_until=None)
    )
