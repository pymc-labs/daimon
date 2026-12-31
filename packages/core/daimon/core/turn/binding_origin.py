"""The recorded responder and Space of a provider binding's session."""

from __future__ import annotations

import uuid

from daimon.core.stores.thread_sessions import claude_session_origin
from daimon.core.who_answers import Origin
from mux.contracts.resources import ProviderBinding
from mux.profiles import MANAGED_AGENTS
from mux.state.store import SESSION_REF
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def binding_origin(
    binding: ProviderBinding,
    *,
    tenant_id: uuid.UUID | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    session: AsyncSession | None = None,
) -> Origin | None:
    """Read a session's one origin, regardless of which binding points to it.

    A Managed Agents binding is only a pointer. Its session row owns the origin,
    including after the row is released or marked dead. Hosted bindings own theirs.
    """
    if binding.profile != MANAGED_AGENTS.profile_id:
        return Origin(
            agent=binding.native_refs.get("answers"),
            space=binding.native_refs.get("space_binding"),
        )
    session_id = binding.native_refs.get(SESSION_REF)
    if session_id is None:
        return None
    if tenant_id is None or (sessions is None and session is None):
        raise ValueError("Managed Agents binding origin requires the session store")
    if session is not None:
        return await claude_session_origin(session, tenant_id=tenant_id, ma_session_id=session_id)
    assert sessions is not None
    async with sessions() as session:
        return await claude_session_origin(session, tenant_id=tenant_id, ma_session_id=session_id)
