"""Consents: the channels where the move let an agent go on using a connection.

A row covers one person there, or, with none, whoever reads from outside: it is never read as a
team member's. Each ends when the agent, the connection or the person goes, and one with no person
when an admin opens or closes the connection in that channel, or it stops being everyone's.
Nothing but the move writes them, and nothing here decides whether one counts in a room.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, cast

from daimon.core._models import ConnectionConsent, ConnectionRunAsk
from sqlalchemy import CursorResult, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class ConsentKey:
    """Whose connections, for which agent (its Managed Agents id), in which channel. All of it
    comes from the running turn, never from what a tool was given."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID | None
    agent_id: str
    platform: str
    place_id: str


async def allow(session: AsyncSession, key: ConsentKey, connection_id: uuid.UUID) -> None:
    """The move keeps the connection usable in the channel."""
    stmt = insert(ConnectionConsent).values(**asdict(key), connection_id=connection_id)
    await session.execute(
        stmt.on_conflict_do_update(
            constraint="uq_connection_consents_place", set_={"allowed_at": func.now()}
        )
    )


async def held(session: AsyncSession, key: ConsentKey) -> dict[uuid.UUID, datetime]:
    """The connections kept for exactly `key`, and since when: one of another person, agent or
    channel is never among them, and a key with no person finds only those with none."""
    rows = await session.scalars(
        select(ConnectionConsent).where(
            ConnectionConsent.tenant_id == key.tenant_id,
            ConnectionConsent.account_id.is_not_distinct_from(key.account_id),
            ConnectionConsent.agent_id == key.agent_id,
            ConnectionConsent.platform == key.platform,
            ConnectionConsent.place_id == key.place_id,
        )
    )
    return {row.connection_id: row.allowed_at for row in rows}


async def end_for_agent(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> None:
    """The agent is blocked or gone."""
    for table in (ConnectionConsent, ConnectionRunAsk):
        await session.execute(delete(table).filter_by(tenant_id=tenant_id, agent_id=agent_id))


async def end_for_connection(session: AsyncSession, *, connection_id: uuid.UUID) -> None:
    """The move is undone."""
    await session.execute(delete(ConnectionConsent).filter_by(connection_id=connection_id))


async def end_for_guests(
    session: AsyncSession, *, connection_id: uuid.UUID, channel: tuple[str, str] | None = None
) -> None:
    """Whatever the move kept for people from outside ends, in one channel (its platform and id)
    or in all."""
    stmt = delete(ConnectionConsent).where(
        ConnectionConsent.connection_id == connection_id, ConnectionConsent.account_id.is_(None)
    )
    if channel is not None:
        platform, place_id = channel
        stmt = stmt.filter_by(platform=platform, place_id=place_id)
    await session.execute(stmt)


async def list_people(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[uuid.UUID]:
    """Everyone with a row in the workspace."""
    rows = await session.scalars(
        select(ConnectionConsent.account_id).where(
            ConnectionConsent.tenant_id == tenant_id, ConnectionConsent.account_id.is_not(None)
        )
    )
    return {account_id for account_id in rows if account_id is not None}


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    counted = select(func.count()).select_from(ConnectionConsent).filter_by(account_id=account_id)
    return await session.scalar(counted) or 0


async def delete_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id`'s when the person left that workspace."""
    stmt = delete(ConnectionConsent).where(ConnectionConsent.account_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionConsent.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
