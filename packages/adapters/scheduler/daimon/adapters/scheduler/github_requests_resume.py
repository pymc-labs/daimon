"""Continue saved GitHub requests whose wait has settled away from their card."""

from __future__ import annotations

import structlog
from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.stores.github_access_requests import (
    RequestTransitionRefused,
    resume_settled,
    tenants_with_open_requests,
)
from daimon.core.stores.github_request_actions import go_on_with_granted_dms
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)


async def resume_github_requests(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet | None,
) -> None:
    async with sessions() as session:
        tenants = await tenants_with_open_requests(session)
    for tenant_id in tenants:
        await resume_settled(sessions, settings, fernet, tenant_id)
        try:
            async with sessions.begin() as session:
                await go_on_with_granted_dms(session, tenant_id=tenant_id)
        except RequestTransitionRefused:
            # This workspace's changes are rolled back; the others still go on.
            log.exception("scheduler.github_granted_dms.failed", tenant_id=str(tenant_id))
