"""A personal wait resumes when the person is checked or the switch turns back."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import AgentGitHubGrant, GitHubAccessRequest
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    request_access,
    resume_settled,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import PostgresDsn
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _settings() -> Settings:
    return Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )


@pytest.mark.parametrize(
    ("mode", "paired", "unsettled", "expected"),
    [
        ("on", True, False, "ready"),
        ("on", True, True, "open"),
        ("on", False, False, "open"),
        ("off", False, False, "ready"),
        ("shadow", False, False, "ready"),
    ],
)
async def test_resume_person_wait_without_encryption_key(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mode: str,
    paired: bool,
    unsettled: bool,
    expected: str,
) -> None:
    agent_id = uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        if mode in {"on", "shadow"}:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value=mode,
                set_by=None,
                surface="cli",
            )
        if paired:
            await pair(
                session,
                tenant_id=tenant.id,
                account_id=asker.id,
                platform=None,
                platform_user_id=None,
                github_user_id=1234,
                login="member",
                made_by=asker.id,
            )
        if unsettled:
            await upsert(
                session,
                installation_id=987,
                account_login="sample",
                repo_full_names=["sample/repo"],
            )
            await make_tenant_github_repo(
                session,
                tenant_id=tenant.id,
                repo_id=987,
                full_name="sample/repo",
                installation_id=987,
            )
            session.add(
                AgentGitHubGrant(
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    repo_id=987,
                    baseline_access="none",
                    ceiling_access="write",
                    is_working_repo=False,
                )
            )
            await session.flush()
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        admin_wait = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="admin-thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
        )
    pending, continued = await resume_settled(committing_sessionmaker, _settings(), None, tenant.id)
    assert [row.id for row in pending] == [request.id]
    assert continued == ({request.id} if expected == "ready" else set())
    _, again = await resume_settled(committing_sessionmaker, _settings(), None, tenant.id)
    assert again == set()
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == expected
        continuation = await get_continuation(session, idempotency_key=request.id)
        assert (continuation is not None) == (expected == "ready")
        admin_saved = await get_request(session, tenant_id=tenant.id, request_id=admin_wait.id)
        assert admin_saved is not None and admin_saved.status == "open"
        assert await get_continuation(session, idempotency_key=admin_wait.id) is None


async def test_resume_ignores_cancelled_and_expired_rows(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        ids = []
        for thread_id in ("cancelled", "expired"):
            row = await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=asker.id,
                requester_platform_user_id="person",
                platform="discord",
                parent_channel_id="channel",
                thread_id=thread_id,
                agent_id=uuid.uuid4(),
                ma_agent_id="agent",
                agent_name="Helper",
                repo_name="sample/repo",
                requested_work="Continue task",
                is_admin=False,
                waits_for="person",
            )
            ids.append(row.id)
        (await session.get(GitHubAccessRequest, ids[0])).status = "cancelled"  # type: ignore[union-attr]
        (await session.get(GitHubAccessRequest, ids[1])).expires_at = datetime.now(UTC) - timedelta(
            seconds=1
        )  # type: ignore[union-attr]
    pending, continued = await resume_settled(committing_sessionmaker, _settings(), None, tenant.id)
    assert pending == [] and continued == set()
    async with committing_sessionmaker() as session:
        for request_id in ids:
            assert await get_continuation(session, idempotency_key=request_id) is None
