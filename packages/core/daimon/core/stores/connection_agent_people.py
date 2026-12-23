"""Who lets an agent use their own sign-in to a connection it was given.

A row says one person signed in for one agent, or said yes to that agent using the sign-in they
have. It holds in every conversation, until they sign out or the connection is taken away.
"""

from __future__ import annotations

import uuid
from typing import Any, cast

from daimon.core._models import ConnectionAgentPerson
from sqlalchemy import CursorResult, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


async def allow(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    connection_id: uuid.UUID,
    agent_id: str,
    account_id: uuid.UUID,
) -> None:
    await session.execute(
        insert(ConnectionAgentPerson)
        .values(
            tenant_id=tenant_id,
            connection_id=connection_id,
            agent_id=agent_id,
            account_id=account_id,
        )
        .on_conflict_do_nothing(constraint="pk_connection_agent_people")
    )


async def allowed(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, account_id: uuid.UUID
) -> frozenset[uuid.UUID]:
    """The connections on which this agent may use this person's own sign-in."""
    return frozenset(
        await session.scalars(
            select(ConnectionAgentPerson.connection_id).filter_by(
                tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
            )
        )
    )


async def list_people(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[uuid.UUID]:
    """Everyone with a row in the workspace."""
    return set(
        await session.scalars(
            select(ConnectionAgentPerson.account_id).filter_by(tenant_id=tenant_id)
        )
    )


async def end(session: AsyncSession, *, connection_id: uuid.UUID, account_id: uuid.UUID) -> None:
    """The person signed out of the connection: no agent may use a later sign-in unasked."""
    await session.execute(
        delete(ConnectionAgentPerson).filter_by(connection_id=connection_id, account_id=account_id)
    )


async def end_for_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    connection_id: uuid.UUID | None = None,
) -> None:
    """The agent lost one connection, or all of them."""
    stmt = delete(ConnectionAgentPerson).filter_by(tenant_id=tenant_id, agent_id=agent_id)
    if connection_id is not None:
        stmt = stmt.filter_by(connection_id=connection_id)
    await session.execute(stmt)


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    counted = (
        select(func.count()).select_from(ConnectionAgentPerson).filter_by(account_id=account_id)
    )
    return await session.scalar(counted) or 0


async def delete_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id`'s when the person left that workspace."""
    stmt = delete(ConnectionAgentPerson).filter_by(account_id=account_id)
    if tenant_id is not None:
        stmt = stmt.filter_by(tenant_id=tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
