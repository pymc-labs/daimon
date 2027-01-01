"""A sign-in's selected mode must still hold when its continuation commits."""

from __future__ import annotations

import asyncio
import uuid

import asyncpg
import pytest
from daimon.core._models import Account, Tenant
from daimon.core.github_panel import safe_github_error
from daimon.core.github_request_decisions import RETRY_TEXT, approve_connected
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    request_access,
)
from daimon.core.stores.github_linked_request_outcomes import commit_linked_request
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import pair, resolve
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker


@pytest.mark.asyncio
async def test_sign_in_decides_after_the_grant_writer_commits(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        agent_id = uuid.uuid4()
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
            github_user_id=42,
            login="person",
            made_by=asker.id,
        )
        await github_app_installations.upsert(
            session, installation_id=7001, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=7001,
            full_name="sample/repo",
            installation_id=7001,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
        identity = await resolve(session, account_id=asker.id)
    assert identity is not None
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    running: asyncio.Task[str] | None = None
    try:
        async with sessions.begin() as writer:
            await acquire_github_locks(writer, tenant_id=tenant.id, workspace="share", grants=True)
            writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))
            running = asyncio.create_task(
                commit_linked_request(
                    sessions,
                    tenant_id=tenant.id,
                    account_id=asker.id,
                    request=request,
                    linked_identity=identity,
                )
            )
            async with hang_limit("sign-in to wait for the grant writer"):
                while not await watcher.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                    "$1::integer = ANY(pg_blocking_pids(pid)) AND "
                    "query LIKE '%pg_advisory_xact_lock%')",
                    writer_pid,
                ):
                    assert not running.done()
            await github_access.stage_grant(
                writer,
                tenant_id=tenant.id,
                agent_id=agent_id,
                repo_id=7001,
                baseline_access="none",
                ceiling_access="write",
                granted_by_account_id=None,
            )
        assert await running == "checking", "the newly granted repo has no held person answer"
    finally:
        await watcher.close()
        if running is not None:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    async with sessions() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "open"
        assert await get_continuation(session, idempotency_key=request.id) is None


@pytest.mark.asyncio
async def test_chat_approval_turns_a_serialization_abort_into_a_retry_card(
    db_committing_engine: AsyncEngine,
    db_clean: None,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    repeatable = async_sessionmaker(
        db_committing_engine.execution_options(isolation_level="REPEATABLE READ"),
        expire_on_commit=False,
    )
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        admin = await make_account(session, tenant=tenant)
        admin_row = await session.get(Account, admin.id)
        assert admin_row is not None
        admin_row.role = "admin"
        asker = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            is_admin=False,
        )

    async with sessions.begin() as writer:
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == tenant.id)
            .values(feature_revision=Tenant.feature_revision + 1)
        )
        writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))
        approval = asyncio.create_task(
            approve_connected(
                repeatable,
                tenant_id=tenant.id,
                request_id=request.id,
                account_id=admin.id,
                agent="unknown",
            )
        )
        watcher = await asyncpg.connect(
            dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
                hide_password=False
            )
        )
        try:
            async with hang_limit("approval to wait on the concurrent workspace update"):
                while True:
                    assert not approval.done(), "approval ended before waiting on the row"
                    blocked = await watcher.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1::integer "
                        "= ANY(pg_blocking_pids(pid)) AND query LIKE '%FOR SHARE%')",
                        writer_pid,
                    )
                    if blocked:
                        break
        finally:
            await watcher.close()
    with pytest.raises(ValueError, match="Try the button again") as error:
        await approval
    assert str(error.value) == RETRY_TEXT
    assert safe_github_error(error.value) == RETRY_TEXT
