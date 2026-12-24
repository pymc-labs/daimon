"""An agent's shared server key, as releases before connections stored it."""

from __future__ import annotations

import uuid

from cryptography.fernet import MultiFernet
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores.agent_mcp_credentials import upsert_credential
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def save_agent_mcp_credential(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    plaintext_token: str,
) -> None:
    """What the deleted key form left behind; the move and unmoved agents still read it."""
    async with sessionmaker() as session, session.begin():
        await upsert_credential(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            mcp_server_url=mcp_server_url,
            encrypted_token=encrypt_token(fernet, plaintext_token),
        )
