"""A sign-in's selected mode must still hold when its continuation commits."""

from __future__ import annotations

import asyncio
import inspect
import uuid

import pytest
from daimon.core._models import GitHubAccessRequest
from daimon.core.features.staged import github_person_mode
from daimon.core.github_connect_flow import GitHubConnectFlow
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
from sqlalchemy import text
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
    assert source.index("await lock_tenant(session, invitation.tenant_id)") < source.index(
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
