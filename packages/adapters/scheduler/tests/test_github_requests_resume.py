"""The scheduler settles only personal GitHub waits while their switch is On."""

from __future__ import annotations

import uuid

import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access
from daimon.testing.factories import make_account, make_tenant
from pydantic import PostgresDsn
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["off", "on"])
async def test_scheduler_leaves_admin_and_unlinked_personal_waits_alone(
    committing_sessionmaker: async_sessionmaker[AsyncSession], mode: str
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        if mode == "on":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="on",
                set_by=None,
                surface="cli",
            )
        admin = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="admin",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )
        personal = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="personal",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="two/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    await resume_github_requests(
        committing_sessionmaker, settings, MultiFernet([Fernet(Fernet.generate_key())])
    )
    async with committing_sessionmaker() as session:
        for request in (admin, personal):
            saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
            assert saved is not None and saved.status == "open"
