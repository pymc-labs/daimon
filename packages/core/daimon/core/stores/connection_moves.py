"""The servers taken out of agents' definitions and made connections (`connections.move`).

One row per agent and server name, exact enough to put the server back. Holds nobody's data.
Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import datetime, timedelta
from typing import Any, Literal

from daimon.core._models import Connection, ConnectionMove, Tenant
from daimon.core.stores import CLAIM_LAPSES, claimable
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
    entry: dict[str, Any] | None
    safety: dict[str, Any]
    connection_id: uuid.UUID | None
    own_connection_id: uuid.UUID | None
    stopped: list[str] = []
    needs: Need | None = None
    told_at: datetime | None = None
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


async def set_needs(session: AsyncSession, *, connection_id: uuid.UUID, needs: Need | None) -> None:
    """What an admin has to do for a moved server, told once however often it is found."""
    await session.execute(
        update(ConnectionMove)
        .where(
            ConnectionMove.connection_id == connection_id,
            ConnectionMove.needs.is_distinct_from(needs),
        )
        .values(
            needs=needs,
            told_at=None if needs else ConnectionMove.told_at,
            retry_at=None if needs else ConnectionMove.retry_at,
        )
    )


async def claim_untold(
    session: AsyncSession, *, platform: str, now: datetime
) -> dict[uuid.UUID, list[MoveRow]]:
    """The moves admins on `platform` were not told of, by workspace, claimed (`told_at` set; one
    not marked told by `sent` within `CLAIM_LAPSES` is claimed again). Those of a sweep are told
    together: once it closed the workspace (`open_until`), or an hour after it moved them where
    other agents still wait."""
    rows = await session.scalars(
        update(ConnectionMove)
        .where(
            claimable(ConnectionMove.told_at, ConnectionMove.retry_at, now),
            ConnectionMove.undone_at.is_(None),
            ConnectionMove.tenant_id.in_(
                select(Tenant.id).where(
                    Tenant.platform == platform,
                    Tenant.archived_at.is_(None),
                    Tenant.servers_open_until.is_(None)
                    | (ConnectionMove.moved_at <= now - timedelta(hours=1)),
                )
            ),
        )
        .values(told_at=now, retry_at=now + CLAIM_LAPSES)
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
        .values(told_at=None, retry_at=None)
    )


async def sent(session: AsyncSession, *, tenant_id: uuid.UUID, claimed_at: datetime) -> None:
    """A workspace's claimed message went out, or has nobody to reach: it is not claimed again."""
    await session.execute(
        update(ConnectionMove)
        .where(ConnectionMove.tenant_id == tenant_id, ConnectionMove.told_at == claimed_at)
        .values(retry_at=None)
    )


async def unlisted(session: AsyncSession, *, now: datetime) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """The moved connections whose first good listing is still approved as it is, as
    `(workspace, connection)`. A signed one is not among them: only a call for a person can ask
    it (`calls`)."""
    rows = await session.execute(
        select(Connection.tenant_id, Connection.id)
        .where(Connection.approve_until > now, Connection.sign_in != "signed")
        .order_by(Connection.created_at)
    )
    return [(tenant_id, connection_id) for tenant_id, connection_id in rows]


async def open_until(session: AsyncSession, *, tenant_id: uuid.UUID) -> datetime | None:
    """Until when an agent of the workspace may wait for its move. None: closed, and an admin
    reviews the tools of a server found in a definition since."""
    return await session.scalar(select(Tenant.servers_open_until).where(Tenant.id == tenant_id))


async def set_open_until(
    session: AsyncSession, until: datetime | None, *, tenant_id: uuid.UUID | None = None
) -> bool:
    """Close one workspace (None), or put off the end for every workspace still open. Answers
    whether any was open."""
    stmt = update(Tenant).where(Tenant.servers_open_until.is_not(None))
    if tenant_id is not None:
        stmt = stmt.where(Tenant.id == tenant_id)
    closed = await session.scalars(stmt.values(servers_open_until=until).returning(Tenant.id))
    return bool(closed.all())
