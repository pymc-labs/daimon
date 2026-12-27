"""Rows the product no longer writes but still reads: a test seeds them here."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core._models import AgentMcpCredential, ConnectionConsent, McpOAuthFlow, WatchCredential
from daimon.core.mcp_server_url import ascii_mcp_url
from daimon.core.stores.connection_consents import PlaceKind
from daimon.core.stores.domain import AgentMcpCredentialRow
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


async def upsert_credential(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    encrypted_token: bytes,
) -> AgentMcpCredentialRow:
    """An agent's saved key for one server, as the deleted key form left it."""
    now = datetime.now(tz=UTC)
    stmt = (
        pg_insert(AgentMcpCredential)
        .values(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            agent_id=agent_id,
            mcp_server_url=mcp_server_url,
            encrypted_token=encrypted_token,
            created_at=now,
            updated_at=now,
        )
        .on_conflict_do_update(
            constraint="uq_agent_mcp_credentials_tenant_agent_url",
            set_={"encrypted_token": encrypted_token, "updated_at": now},
        )
        .returning(AgentMcpCredential)
    )
    result = await session.execute(stmt)
    return AgentMcpCredentialRow.model_validate(result.scalar_one())


async def mark_flow_completed(session: AsyncSession, *, state: str, now: datetime) -> None:
    """Stamp the sign-in flow whose grant reached the person's vault."""
    await session.execute(
        update(McpOAuthFlow).where(McpOAuthFlow.state == state).values(completed_at=now)
    )
    await session.flush()


async def save_watch_credential(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    owner_account_id: uuid.UUID,
    server_url: str,
    token_encrypted: bytes,
    now: datetime,
) -> None:
    """Store or replace an owner's read key for a watch."""
    await session.execute(
        pg_insert(WatchCredential)
        .values(
            tenant_id=tenant_id,
            owner_account_id=owner_account_id,
            server_url=ascii_mcp_url(server_url),
            token_encrypted=token_encrypted,
            created_at=now,
            rotated_at=now,
        )
        .on_conflict_do_update(
            constraint="uq_watch_credentials_owner_url",
            set_={"token_encrypted": token_encrypted, "rotated_at": now},
        )
    )


async def list_for_place(
    session: AsyncSession, *, kind: PlaceKind, place_id: str
) -> list[ConnectionConsent]:
    """Who said yes, to which connection, in the routine, watch or workflow."""
    rows = await session.scalars(select(ConnectionConsent).filter_by(kind=kind, place_id=place_id))
    return list(rows)
