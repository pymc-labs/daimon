"""Continue GitHub requests once their recorded wait condition is settled."""

from __future__ import annotations

from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.stores.github_access_requests import resume_settled, tenants_with_open_requests
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def resume_github_requests(
    sessions: async_sessionmaker[AsyncSession], settings: Settings, fernet: MultiFernet | None
) -> None:
    if fernet is None:
        return
    async with sessions() as session:
        tenants = await tenants_with_open_requests(session)
    for tenant_id in tenants:
        await resume_settled(sessions, settings, fernet, tenant_id)
