"""The scheduler continues a settled personal GitHub request without encryption keys."""

from __future__ import annotations

import uuid

from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import get_request, request_access
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant
from pydantic import PostgresDsn
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_scheduler_continues_settled_wait_with_no_fernet(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await pair(
            session,
            tenant_id=tenant.id,
            account_id=asker.id,
            platform=None,
            platform_user_id=None,
            github_user_id=2211,
            login="member",
            made_by=asker.id,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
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
    await resume_github_requests(committing_sessionmaker, settings, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None
