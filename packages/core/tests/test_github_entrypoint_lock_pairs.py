"""The five GitHub entry points can acquire their lock plans in either order."""

from __future__ import annotations

import asyncio
import itertools
import uuid
from dataclasses import dataclass

import asyncpg
import pytest
from daimon.core._models import GitHubAccessRequest, TenantGitHubRepo
from daimon.core.stores.github_access_requests import request_access
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_lock_order import WorkspaceLock, acquire_github_locks
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class _EntryPoint:
    name: str
    workspace: WorkspaceLock
    grants: bool
    repo: bool


ENTRY_POINTS = (
    _EntryPoint("follow-org save", "write", True, True),
    _EntryPoint("non-follow confirm", "share", True, True),
    _EntryPoint("non-follow confirm, keep", "key_share", True, True),
    _EntryPoint("approve", "share", True, True),
    _EntryPoint("sign-in callback", "share", True, False),
    _EntryPoint("settle/resume", "share", False, False),
)


@pytest.mark.asyncio
async def test_every_entrypoint_lock_pair_finishes_in_both_orders(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        await upsert(
            session, installation_id=571, account_login="sample", repo_full_names=["sample/repo"]
        )
        session.add(
            TenantGitHubRepo(
                tenant_id=tenant.id,
                repo_id=571,
                owner_id=57,
                installation_id=571,
                repo_full_name="sample/repo",
                max_access="write",
                authorized_by_github_user_id=7,
                status="active",
                version=1,
            )
        )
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
            is_admin=False,
        )

    async def lock_plan(session: AsyncSession, entry: _EntryPoint) -> None:
        repo_ids = frozenset((571,)) if entry.repo else frozenset()
        await acquire_github_locks(
            session,
            tenant_id=tenant.id,
            workspace=entry.workspace,
            grants=entry.grants,
            repository_ids=repo_ids,
            repository_query=(
                select(TenantGitHubRepo).where(
                    TenantGitHubRepo.tenant_id == tenant.id,
                    TenantGitHubRepo.repo_id == 571,
                )
                if entry.repo
                else None
            ),
            request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request.id),
        )

    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    try:
        for left, right in itertools.combinations(ENTRY_POINTS, 2):
            for first, second in ((left, right), (right, left)):
                entered: asyncio.Future[int] = asyncio.get_running_loop().create_future()

                async def contender(
                    waiter: asyncio.Future[int] = entered, entry: _EntryPoint = second
                ) -> None:
                    async with committing_sessionmaker.begin() as session:
                        waiter.set_result(
                            int(await session.scalar(text("SELECT pg_backend_pid()")))
                        )
                        await lock_plan(session, entry)

                async with committing_sessionmaker.begin() as holder:
                    # Leave the next lock free for the contender to attempt.
                    # The holder must still be able to finish its later locks.
                    if first.workspace == "write" or (first.grants and second.grants):
                        await acquire_github_locks(
                            holder,
                            tenant_id=tenant.id,
                            workspace=first.workspace,
                            grants=first.grants if first.workspace != "write" else False,
                        )
                    else:
                        await lock_plan(holder, first)
                    holder_pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
                    task = asyncio.create_task(contender())
                    try:
                        async with hang_limit(f"{second.name} to wait behind {first.name}"):
                            waiter_pid = await entered
                            while True:
                                assert not task.done(), (
                                    f"{second.name} ended before the other commit"
                                )
                                blocked = await watcher.fetchval(
                                    "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                                    holder_pid,
                                    waiter_pid,
                                )
                                if blocked:
                                    break
                        await lock_plan(holder, first)
                    except BaseException:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        raise
                async with hang_limit(f"{second.name} to finish after {first.name}"):
                    await task
    finally:
        await watcher.close()
