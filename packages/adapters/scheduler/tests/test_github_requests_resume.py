"""The scheduler continues GitHub requests that settled away from their card."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import asyncpg
import pytest
import structlog
from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    get_request,
    grant_wake_key,
    request_access,
)
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from pydantic import PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_SETTINGS = Settings.model_validate(
    {
        "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
        "github_app": GithubAppSettings(),
    }
)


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
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        assert saved is not None and saved.status == "ready"
        assert await get_continuation(session, idempotency_key=request.id) is not None


@pytest.mark.parametrize(("thread_id", "goes_on"), [("dm:1b4e", True), ("thread", False)])
async def test_a_repo_an_admin_added_lets_a_direct_message_go_on(
    committing_sessionmaker: async_sessionmaker[AsyncSession], thread_id: str, goes_on: bool
) -> None:
    """No admin has a card to press there; in a thread one does, and that press goes on."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id=thread_id, agent_id=uuid.uuid4(),
            ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
            requested_work="Continue task", is_admin=False,
        )  # fmt: skip
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=70,
            baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip

    async def goes_on_now() -> bool:
        await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
        # The asker has not linked GitHub: the agent goes on to show them the link.
        key = grant_wake_key(request.id)
        async with committing_sessionmaker() as session:
            return await get_continuation(session, idempotency_key=key) is not None

    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, archive=True)
    assert not await goes_on_now(), "nothing goes on in an archived workspace"
    await set_provision_status(committing_sessionmaker, tenant_id=tenant.id, clear_archive=True)
    assert await goes_on_now() is goes_on
    if goes_on:
        async with committing_sessionmaker.begin() as session:
            successor = await request_access(
                session, tenant_id=tenant.id, requester_account_id=asker.id,
                requester_platform_user_id="person", platform="discord",
                parent_channel_id="channel", thread_id=thread_id,
                agent_id=request.agent_id, ma_agent_id="agent", agent_name="Helper",
                repo_name="one/repo", requested_work="Continue the next task", is_admin=False,
            )  # fmt: skip
        await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=successor.id)
            wake = await get_continuation(session, idempotency_key=successor.id)
        assert saved is not None and saved.status == "open"
        assert wake is None, "the same grant cannot wake a later request"


async def test_newly_granted_dm_queues_the_turn_without_fetching(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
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
            github_user_id=9001,
            login="account-one",
            made_by=asker.id,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="channel",
            thread_id="dm:new-repo",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="one/repo",
            requested_work="Continue task",
            is_admin=False,
        )
    async with committing_sessionmaker.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session,
            tenant_id=tenant.id,
            agent_id=request.agent_id,
            repo_id=70,
            baseline_access="none",
            ceiling_access="write",
            granted_by_account_id=admin.id,
        )
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
        continuation = await get_continuation(session, idempotency_key=request.id)
    assert saved is not None and saved.status == "ready"
    assert continuation is not None
    async with committing_sessionmaker.begin() as session:
        successor = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="dm:new-repo",
            agent_id=request.agent_id, ma_agent_id="agent", agent_name="Helper",
            repo_name="one/repo", requested_work="Continue the next task", is_admin=False,
        )  # fmt: skip
    await resume_github_requests(committing_sessionmaker, _SETTINGS, None)
    async with committing_sessionmaker() as session:
        saved = await get_request(session, tenant_id=tenant.id, request_id=successor.id)
        second_wake = await get_continuation(session, idempotency_key=successor.id)
    assert saved is not None and saved.status == "open"
    assert second_wake is None, "one grant does not wake a successor request twice"


@pytest.mark.parametrize("mode_after", ["on", "off"])
async def test_dm_wake_uses_the_mode_committed_during_its_lock_wait(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    mode_after: str,
) -> None:
    mode_before = "off" if mode_after == "on" else "on"
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
        await set_role(session, admin.id, Role.ADMIN)
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode_before, set_by=None, surface="cli",
        )  # fmt: skip
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="channel", thread_id="dm:mode-wait",
            agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="one/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip
        await github_app_installations.upsert(
            session, installation_id=7, account_login="one", repo_full_names=["one/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=70, full_name="one/repo", installation_id=7
        )
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=70,
            baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    running: asyncio.Task[int] | None = None
    try:
        async with committing_sessionmaker.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout = '2s'"))
            await acquire_github_locks(writer, tenant_id=tenant.id, grants=True, workspace="share")
            writer_pid = int(await writer.scalar(text("SELECT pg_backend_pid()")))

            async def wake() -> int:
                async with committing_sessionmaker.begin() as session:
                    from daimon.core.stores.github_request_actions import go_on_with_granted_dms

                    return await go_on_with_granted_dms(session, tenant_id=tenant.id)

            running = asyncio.create_task(wake())
            async with hang_limit("direct-message wake to wait for the mode writer"):
                while not await watcher.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE "
                    "$1::integer = ANY(pg_blocking_pids(pid)) "
                    "AND query LIKE '%pg_advisory_xact_lock%')",
                    writer_pid,
                ):
                    assert not running.done(), "wake ended before waiting"
            await set_feature_value(
                writer, tenant_id=tenant.id, target=FeatureTarget("workspace"),
                key="github_user_access", value=mode_after, set_by=None, surface="cli",
            )  # fmt: skip
        assert running is not None
        async with hang_limit("direct-message wake to use the committed mode"):
            assert await running == 1
        async with committing_sessionmaker() as session:
            saved = await get_request(session, tenant_id=tenant.id, request_id=request.id)
            on_wake = await get_continuation(session, idempotency_key=request.id)
            off_wake = await get_continuation(session, idempotency_key=grant_wake_key(request.id))
        assert saved is not None and saved.status == ("ready" if mode_after == "on" else "open")
        assert (on_wake is not None) == (mode_after == "on")
        assert (off_wake is not None) == (mode_after == "off")
    finally:
        if running is not None and not running.done():
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        await watcher.close()


class _CancelsTheFirstDirectMessage(AsyncSession):
    """Cancel the first workspace's request on its own connection once its grants are read."""

    async def execute(self, statement: Any, params: Any = None, **kwargs: Any) -> Any:  # type: ignore[override]
        result = await super().execute(statement, params, **kwargs)
        broken: list[uuid.UUID] = self.info["broken"]
        if not broken and "FROM agent_github_grants" in str(statement):
            _, tenant_id = self.info["github_tenant_grant_lock"]
            broken.append(tenant_id)
            await super().execute(
                text("UPDATE github_access_requests SET status = 'cancelled' WHERE tenant_id = :t"),
                {"t": tenant_id},
            )
        return result


async def test_a_workspace_whose_request_cannot_go_on_does_not_stop_the_next_one(
    committing_sessionmaker: async_sessionmaker[AsyncSession], db_committing_engine: AsyncEngine
) -> None:
    requests: dict[uuid.UUID, uuid.UUID] = {}
    for number in (1, 2):
        async with committing_sessionmaker.begin() as session:
            tenant = await make_tenant(session)
            asker, admin = [await make_account(session, tenant=tenant) for _ in range(2)]
            await set_role(session, admin.id, Role.ADMIN)
            await set_feature_value(
                session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
                key="github_user_access", value="on", set_by=None, surface="cli",
            )  # fmt: skip
            request = await request_access(
                session, tenant_id=tenant.id, requester_account_id=asker.id,
                requester_platform_user_id="person", platform="discord",
                parent_channel_id="channel", thread_id="dm:one", agent_id=uuid.uuid4(),
                ma_agent_id="agent", agent_name="Helper", repo_name="one/repo",
                requested_work="Continue task", is_admin=False,
            )  # fmt: skip
            await github_app_installations.upsert(
                session, installation_id=number, account_login="one", repo_full_names=["one/repo"]
            )
            await make_tenant_github_repo(
                session, tenant_id=tenant.id, repo_id=number, full_name="one/repo",
                installation_id=number,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=tenant.id, agent_id=request.agent_id, repo_id=number,
                baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
            )  # fmt: skip
            requests[tenant.id] = request.id
    broken: list[uuid.UUID] = []
    sessions = async_sessionmaker(
        db_committing_engine,
        class_=_CancelsTheFirstDirectMessage,
        expire_on_commit=False,
        info={"broken": broken},
    )
    with structlog.testing.capture_logs() as logs:
        await resume_github_requests(sessions, _SETTINGS, None)
    [first] = broken
    [second] = requests.keys() - {first}
    async with committing_sessionmaker() as session:
        rolled_back = await get_request(session, tenant_id=first, request_id=requests[first])
        went_on = await get_request(session, tenant_id=second, request_id=requests[second])
        first_wake = await get_continuation(session, idempotency_key=requests[first])
        second_wake = await get_continuation(session, idempotency_key=requests[second])
    assert rolled_back is not None and rolled_back.status == "open"
    assert rolled_back.approved_by_account_id is None and first_wake is None
    assert went_on is not None and went_on.status == "ready" and second_wake is not None
    assert [(row["event"], row["tenant_id"]) for row in logs if row["log_level"] == "error"] == [
        ("scheduler.github_granted_dms.failed", str(first))
    ]
