"""Continue saved GitHub requests whose wait has settled away from their card."""

from __future__ import annotations

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.github_person_answers import reach_for_request
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    resume_settled,
    tenants_with_open_requests,
)
from daimon.core.stores.github_request_actions import go_on_with_granted_dms
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def resume_github_requests(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet | None,
    *,
    http: httpx.AsyncClient | None = None,
) -> None:
    async with sessions() as session:
        tenants = await tenants_with_open_requests(session)
    for tenant_id in tenants:
        await resume_settled(sessions, settings, fernet, tenant_id)
    needs_fetch: list[AccessRequest] = []
    async with sessions.begin() as session:
        await go_on_with_granted_dms(session, needs_fetch=needs_fetch)
    for request in needs_fetch:
        await reach_for_request(
            sessions,
            settings,
            fernet,
            request.tenant_id,
            request.agent_id,
            request.requester_account_id,
            wait=0,
            http=http,
        )
