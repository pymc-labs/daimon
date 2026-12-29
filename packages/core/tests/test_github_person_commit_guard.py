"""A sign-in's selected mode must still hold when its continuation commits."""

from __future__ import annotations

import asyncio
import inspect
import uuid

import asyncpg
import pytest
from daimon.core._models import Account, GitHubAccessRequest, Tenant
from daimon.core.features.staged import github_person_mode
from daimon.core.github_connect_flow import GitHubConnectFlow
from daimon.core.github_request_decisions import RETRY_TEXT, approve_connected
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import lock_tenant, set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    lock_request_switch,
    ready_and_continue,
    request_access,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@pytest.mark.asyncio
async def test_sign_in_off_selection_cannot_close_admin_wait_after_switch_goes_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        agent_id = uuid.uuid4()
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=agent_id,
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            required_ability="write",
            is_admin=False,
        )
    # This first transaction is the sign-in's selection, before it prepares access.
    async with committing_sessionmaker() as session:
        assert await github_person_mode(session, tenant.id, agent_id) == "off"
    # The switch changes while the sign-in is still preparing its continuation.
    async with committing_sessionmaker.begin() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
    async with committing_sessionmaker.begin() as session:
        assert not await ready_and_continue(
            session,
            tenant_id=tenant.id,
            request_id=request.id,
            allowed_modes=frozenset(("off", "shadow")),
        )
    async with committing_sessionmaker() as session:
        current = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert current is not None and current.status == "open"
        assert await get_continuation(session, idempotency_key=request.id) is None


@pytest.mark.asyncio
async def test_confirmation_takes_workspace_write_lock_before_sign_in_request_lock(
    db_committing_engine: AsyncEngine,
    db_clean: None,
) -> None:
    # The real confirmation path must take the lock before either request-row pass.
    source = inspect.getsource(GitHubConnectFlow._confirm_agent)
    assert source.index("await acquire_github_locks(") < source.index(
        "prelocked_request_ids = await lock_confirmed_request_repos("
    )
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)

    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue the task",
            required_ability="write",
            is_admin=False,
        )

    sign_in_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def sign_in() -> None:
        async with sessions.begin() as session:
            sign_in_pid.set_result(int(await session.scalar(text("SELECT pg_backend_pid()"))))
            await lock_request_switch(session, tenant_id=tenant.id)
            assert await session.get(GitHubAccessRequest, request.id, with_for_update=True)

    async with sessions.begin() as confirmation:
        await lock_tenant(confirmation, tenant.id)
        confirmation_pid = int(await confirmation.scalar(text("SELECT pg_backend_pid()")))
        sign_in_task = asyncio.create_task(sign_in())
        try:
            async with hang_limit("sign-in to wait for the confirmation workspace lock"):
                waiter_pid = await sign_in_pid
            async with hang_limit("sign-in workspace lock before request row"):
                while True:
                    assert not sign_in_task.done(), "sign-in ended before waiting on the workspace"
                    # A new transaction sees the latest pg_stat_activity snapshot.
                    async with sessions() as watcher:
                        blocked = await watcher.scalar(
                            text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                            {"blocker": confirmation_pid, "waiter": waiter_pid},
                        )
                    if blocked:
                        break
            assert await confirmation.get(GitHubAccessRequest, request.id, with_for_update=True)
        except BaseException:
            sign_in_task.cancel()
            await asyncio.gather(sign_in_task, return_exceptions=True)
            raise
    async with hang_limit("sign-in to finish after confirmation"):
        await sign_in_task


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
