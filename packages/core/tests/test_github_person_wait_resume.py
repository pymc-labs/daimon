"""A personal wait resumes when the person is checked or the switch turns back."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from daimon.core._models import AgentGitHubGrant, GitHubAccessRequest
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores import github_access
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    get_request,
    request_access,
    resume_settled,
)
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from pydantic import PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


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


async def test_resume_uses_the_locked_request_after_agent_conversion(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
) -> None:
    old_agent, new_agent = uuid.uuid4(), uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await pair(
            session, tenant_id=tenant.id, account_id=asker.id, platform=None,
            platform_user_id=None, github_user_id=1234, login="member", made_by=asker.id,
        )  # fmt: skip
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="converted", agent_id=old_agent,
            ma_agent_id="old", agent_name="Helper", repo_name="sample/repo",
            requested_work="Continue task", is_admin=False, waits_for="person",
        )  # fmt: skip
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    running: asyncio.Task[tuple[list[AccessRequest], set[uuid.UUID]]] | None = None
    try:
        async with committing_sessionmaker.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout = '2s'"))
            await acquire_github_locks(writer, tenant_id=tenant.id, grants=True, workspace="share")
            writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))
            running = asyncio.create_task(
                resume_settled(committing_sessionmaker, _settings(), None, tenant.id)
            )
            async with hang_limit("resume to wait for the grants writer"):
                while not await watcher.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                    "$1::integer = ANY(pg_blocking_pids(pid)) "
                    "AND query LIKE '%pg_advisory_xact_lock%')",
                    writer_pid,
                ):
                    assert not running.done(), "resume ended before waiting"
            await writer.execute(
                text("UPDATE github_access_requests SET agent_id = :agent WHERE id = :id"),
                {"agent": new_agent, "id": request.id},
            )
        assert running is not None
        async with hang_limit("resume to leave the converted row for next pass"):
            _pending, continued = await running
        assert continued == set()
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "open" and saved.agent_id == new_agent
    finally:
        if running is not None and not running.done():
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        await watcher.close()


async def test_resume_leaves_a_wait_when_a_new_grant_needs_an_answer(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
) -> None:
    agent_id = uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker = await make_account(session, tenant=tenant)
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await pair(
            session, tenant_id=tenant.id, account_id=asker.id, platform=None,
            platform_user_id=None, github_user_id=1234, login="member", made_by=asker.id,
        )  # fmt: skip
        await upsert(
            session, installation_id=987, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=987,
            full_name="sample/repo", installation_id=987,
        )  # fmt: skip
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="grant-added", agent_id=agent_id,
            ma_agent_id="agent", agent_name="Helper", repo_name="sample/repo",
            requested_work="Continue task", is_admin=False, waits_for="person",
        )  # fmt: skip
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    running: asyncio.Task[tuple[list[AccessRequest], set[uuid.UUID]]] | None = None
    try:
        async with committing_sessionmaker.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout = '2s'"))
            await acquire_github_locks(writer, tenant_id=tenant.id, grants=True, workspace="share")
            writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))
            running = asyncio.create_task(
                resume_settled(committing_sessionmaker, _settings(), None, tenant.id)
            )
            async with hang_limit("resume to wait for the grant insertion"):
                while not await watcher.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                    "$1::integer = ANY(pg_blocking_pids(pid)) "
                    "AND query LIKE '%pg_advisory_xact_lock%')",
                    writer_pid,
                ):
                    assert not running.done(), "resume ended before waiting"
            await github_access.stage_grant(
                writer, tenant_id=tenant.id, agent_id=agent_id, repo_id=987,
                baseline_access="none", ceiling_access="write",
                granted_by_account_id=None,
            )  # fmt: skip
        assert running is not None
        async with hang_limit("resume to reread the new grant"):
            _pending, continued = await running
        assert continued == set()
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
            wake = await get_continuation(session, idempotency_key=request.id)
        assert saved is not None and saved.status == "open" and wake is None
    finally:
        if running is not None and not running.done():
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        await watcher.close()
