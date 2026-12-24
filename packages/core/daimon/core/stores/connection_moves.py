"""The servers taken out of agents' definitions and made connections (`connections.move`).

One row per agent and server name, exact enough to put the server back. Holds nobody's data.
Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Any, Literal

from daimon.core._models import Connection, ConnectionMove, Tenant
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

Need = Literal["https", "key"]
"""What an admin has to do: the server has no `https` address, or its key has to be entered."""


class MoveRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    tenant_id: uuid.UUID
    agent_id: str
    name: str
    agent_name: str
    url: str
    entry: dict[str, Any]
    connection_id: uuid.UUID | None
    own_connection_id: uuid.UUID | None
    needs: Need | None
    told_at: datetime | None
    undone_at: datetime | None
    moved_at: datetime


async def save(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    agent_name: str,
    name: str,
    url: str,
    entry: dict[str, Any],
    connection_id: uuid.UUID,
    own_connection_id: uuid.UUID | None,
    now: datetime,
) -> None:
    """Note a move, in place of an earlier one of the same agent and name."""
    values: dict[str, Any] = {
        "agent_name": agent_name,
        "url": url,
        "entry": entry,
        "connection_id": connection_id,
        "own_connection_id": own_connection_id,
        "needs": None,
        "told_at": None,
        "undone_at": None,
        "moved_at": now,
    }
    await session.execute(
        insert(ConnectionMove)
        .values(tenant_id=tenant_id, agent_id=agent_id, name=name, **values)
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


async def set_needs(session: AsyncSession, *, connection_id: uuid.UUID, needs: Need | None) -> None:
    """What an admin has to do for a moved server, told once however often it is found."""
    await session.execute(
        update(ConnectionMove)
        .where(
            ConnectionMove.connection_id == connection_id,
            ConnectionMove.needs.is_distinct_from(needs),
        )
        .values(needs=needs)
    )


async def claim_untold(
    session: AsyncSession, *, platform: str, now: datetime
) -> dict[uuid.UUID, list[MoveRow]]:
    """What admins on `platform` have to do and were not told, by workspace, claimed."""
    rows = await session.scalars(
        update(ConnectionMove)
        .where(
            ConnectionMove.needs.is_not(None),
            ConnectionMove.told_at.is_(None),
            ConnectionMove.undone_at.is_(None),
            ConnectionMove.tenant_id.in_(
                select(Tenant.id).where(Tenant.platform == platform, Tenant.archived_at.is_(None))
            ),
        )
        .values(told_at=now)
        .returning(ConnectionMove)
    )
    found: dict[uuid.UUID, list[MoveRow]] = {}
    for row in rows:
        found.setdefault(row.tenant_id, []).append(MoveRow.model_validate(row))
    return found


async def unclaim(session: AsyncSession, *, tenant_id: uuid.UUID, claimed_at: datetime) -> None:
    """Give back a workspace's claim, for the next round."""
    await session.execute(
        update(ConnectionMove)
        .where(ConnectionMove.tenant_id == tenant_id, ConnectionMove.told_at == claimed_at)
        .values(told_at=None)
    )


async def unlisted(session: AsyncSession, *, now: datetime) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """The moved connections whose first good listing is still approved as it is, as
    `(workspace, connection)`."""
    rows = await session.execute(
        select(Connection.tenant_id, Connection.id)
        .where(Connection.approve_until > now, Connection.for_agents)
        .order_by(Connection.created_at)
    )
    return [(tenant_id, connection_id) for tenant_id, connection_id in rows]


async def open_until(session: AsyncSession, *, tenant_id: uuid.UUID) -> datetime | None:
    """Until when a server found in a definition of the workspace is approved as it is."""
    return await session.scalar(select(Tenant.servers_open_until).where(Tenant.id == tenant_id))


async def set_open_until(
    session: AsyncSession, until: datetime | None, *, tenant_id: uuid.UUID | None = None
) -> None:
    """Close one workspace (None), or put off the end for every workspace still open."""
    stmt = update(Tenant).where(Tenant.servers_open_until.is_not(None))
    if tenant_id is not None:
        stmt = stmt.where(Tenant.id == tenant_id)
    await session.execute(stmt.values(servers_open_until=until))
