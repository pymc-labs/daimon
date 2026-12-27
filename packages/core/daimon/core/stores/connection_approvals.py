"""Store for approvals: a person's yes to using a connection somebody else added.

One yes per person and connection, for every agent, room, task and coding tool, until they stop
it. Being signed in to a connection with one's own account is the same yes, so it is read here too
and written nowhere else. Whether a yes is needed at all is `connections.approval`'s to say.
Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import uuid
from typing import Any, Final, cast

from daimon.core._models import ConnectionApproval, ConnectionRunAsk, ConnectorToken
from sqlalchemy import CursorResult, delete, func, select, union, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ("connection_approvals",)
"""The modelled tables erasure covers here, for the privacy guard (`test_privacy`)."""


async def approve(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, connection_id: uuid.UUID
) -> None:
    """The person said yes. What their tasks waited for is settled with it."""
    await session.execute(
        insert(ConnectionApproval)
        .values(tenant_id=tenant_id, account_id=account_id, connection_id=connection_id)
        .on_conflict_do_nothing(constraint="pk_connection_approvals")
    )
    await session.execute(
        update(ConnectionRunAsk)
        .where(
            ConnectionRunAsk.tenant_id == tenant_id,
            ConnectionRunAsk.account_id == account_id,
            ConnectionRunAsk.connection_id == connection_id,
        )
        .values(state="allowed")
    )


async def stop(session: AsyncSession, *, account_id: uuid.UUID, connection_id: uuid.UUID) -> bool:
    """Take the person's yes back. False when they gave none."""
    result = await session.execute(
        delete(ConnectionApproval).filter_by(account_id=account_id, connection_id=connection_id)
    )
    return cast(CursorResult[Any], result).rowcount > 0


async def of_person(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> set[uuid.UUID]:
    """The connections the person said yes to, by a press or by signing in with their account."""
    rows = await session.scalars(
        union(
            select(ConnectionApproval.connection_id).filter_by(
                tenant_id=tenant_id, account_id=account_id
            ),
            select(ConnectorToken.agent_id).where(
                ConnectorToken.tenant_id == tenant_id,
                ConnectorToken.account_id == account_id,
                ConnectorToken.agent_id.is_not(None),
            ),
        )
    )
    return set(rows)


async def list_people(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[uuid.UUID]:
    """Everyone with a yes in the workspace."""
    return set(
        await session.scalars(
            select(ConnectionApproval.account_id).filter_by(tenant_id=tenant_id).distinct()
        )
    )


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    counted = select(func.count()).select_from(ConnectionApproval).filter_by(account_id=account_id)
    return await session.scalar(counted) or 0


async def delete_for_account(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> int:
    """A privacy purge, or only `tenant_id`'s when the person left that workspace."""
    stmt = delete(ConnectionApproval).where(ConnectionApproval.account_id == account_id)
    if tenant_id is not None:
        stmt = stmt.where(ConnectionApproval.tenant_id == tenant_id)
    return cast(CursorResult[Any], await session.execute(stmt)).rowcount
