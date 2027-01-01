"""Exercise contested GitHub writes against committed changes in another session.

Entrance                      Lock waited on          Facts checked again
Browser/MCP editor save       Workspace grants        Invitation and converted agent
Follow-organisation refresh   Workspace grants        Follow setting and qualifying grant
Follow save / feature sync    Workspace row           Feature rows under the writer lock
Chat approve / connect        Request row             Request and stored administrator
CLI grant add / remove        Workspace/repo/agent    Operator binding and stored role
MCP connect / remove tool     Workspace/repo/agent    Account, management and named repo

The editor and feature sync cases are in the MCP permission and follow files.
The refresh case is in test_github_follow_org.py.
The CLI and MCP adapters have entry-point tests without a concurrent writer.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest
from daimon.core._models import Account
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores import github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    lookup_request,
    request_access,
    retire_open_request,
)
from daimon.core.stores.github_removal_notices import confirm_removal
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    finish_confirmed_requests,
)
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from pydantic import PostgresDsn
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


async def wait_until_blocked_by(
    engine: AsyncEngine, *, pid: int, finished: Callable[[], bool], label: str
) -> None:
    watcher = sibling_nullpool_engine(engine)
    try:
        async with watcher.connect() as conn, hang_limit(label):
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            while not await conn.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE :pid = ANY(pg_blocking_pids(pid)))"
                ),
                {"pid": pid},
            ):
                assert not finished(), "the contender finished before waiting"
    finally:
        await watcher.dispose()


class _PauseAfterAdvisory(AsyncSession):
    async def execute(  # type: ignore[override]
        self, statement: Any, params: Any = None, **kwargs: Any
    ) -> Any:
        result = await super().execute(statement, params, **kwargs)
        key = params.get("key") if isinstance(params, dict) else None
        marker = self.info.get("pause_after_key")
        if isinstance(key, str) and isinstance(marker, str) and key.startswith(marker):
            self.info["pause_after_key"] = None
            entered: asyncio.Event = self.info["pause_entered"]
            release: asyncio.Event = self.info["pause_release"]
            entered.set()
            await release.wait()
        return result


_MODE_PAUSE: ContextVar[tuple[asyncio.Event, asyncio.Event] | None] = ContextVar(
    "github_mode_lock_pause", default=None
)
_MODE_PID: ContextVar[asyncio.Future[int] | None] = ContextVar("github_mode_pid", default=None)


class _ModeLockSession(AsyncSession):
    async def scalar(  # type: ignore[override]
        self, statement: Any, params: Any = None, **kwargs: Any
    ) -> Any:
        sql = str(statement)
        if "FROM tenants" not in sql or "FOR UPDATE" not in sql:
            return await super().scalar(statement, params, **kwargs)
        pid_future = _MODE_PID.get()
        if pid_future is not None and not pid_future.done():
            await super().execute(text("SET LOCAL lock_timeout = '2s'"))
            pid_future.set_result(int(await super().scalar(text("SELECT pg_backend_pid()"))))
        result = await super().scalar(statement, params, **kwargs)
        pause = _MODE_PAUSE.get()
        if pause is not None:
            _MODE_PAUSE.set(None)
            entered, release = pause
            entered.set()
            await release.wait()
        return result


@pytest.mark.parametrize(
    ("approve", "refusal"),
    [
        (approve_connected_request, "Only an admin can approve this request."),
        (approve_connection_request, "Only an admin can connect repos."),
    ],
)
async def test_chat_approval_rechecks_the_admin_after_waiting_for_the_request(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    approve: Callable[..., Awaitable[bool]],
    refusal: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = await make_account(session, tenant=tenant)
        await set_role(session, admin.id, Role.ADMIN)
        await github_app_installations.upsert(
            session, installation_id=7004, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=7004,
            full_name="sample/repo",
            installation_id=7004,
        )
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord", parent_channel_id="room",
            thread_id="thread", agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip

    async def approving() -> str:
        try:
            async with committing_sessionmaker.begin() as session:
                await approve(
                    session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
                )
        except ValueError as exc:
            return str(exc)
        return "approved"

    async with committing_sessionmaker.begin() as holder:
        await holder.execute(
            text("SELECT id FROM github_access_requests WHERE id = :id FOR UPDATE"),
            {"id": request.id},
        )
        pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
        pending = asyncio.create_task(approving())
        try:
            await wait_until_blocked_by(
                db_committing_engine, pid=pid, finished=pending.done, label="approval request lock"
            )
            await set_role(holder, admin.id, Role.USER)
        except BaseException:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
            raise
    async with hang_limit("approval to see the committed demotion"):
        assert await pending == refusal
    async with committing_sessionmaker() as session:
        current = await lookup_request(session, request_id=request.id)
        assert current is not None
        assert current.status == "open"
        assert current.approved_by_account_id is None


@pytest.mark.parametrize("first", ["request", "retire"])
async def test_request_and_retirement_finish_in_both_orders(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    first: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
    agent_id = uuid.uuid4()

    async def request(session: AsyncSession) -> None:
        await request_access(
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
        )

    async def retire(session: AsyncSession) -> None:
        await retire_open_request(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            requester_account_id=asker.id,
            agent_id=agent_id,
        )

    operations: dict[str, Callable[[AsyncSession], Awaitable[None]]] = {
        "request": request,
        "retire": retire,
    }
    # Both orders start from a live row, so each path must cross the same thread.
    async with committing_sessionmaker.begin() as session:
        await request(session)
    second = "retire" if first == "request" else "request"
    paused_sessions = async_sessionmaker(
        db_committing_engine, class_=_PauseAfterAdvisory, expire_on_commit=False
    )
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    try:
        entered = {name: asyncio.Event() for name in operations}
        release = {name: asyncio.Event() for name in operations}
        started = {name: asyncio.get_running_loop().create_future() for name in operations}

        async def run(name: str) -> None:
            async with paused_sessions.begin() as session:
                await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                started[name].set_result(int(await session.scalar(text("SELECT pg_backend_pid()"))))
                session.info.update(
                    pause_after_key=(
                        "github-tenant-grants:" if name == "request" else "github-access:"
                    ),
                    pause_entered=entered[name],
                    pause_release=release[name],
                )
                await operations[name](session)

        holder = asyncio.create_task(run(first))
        contender: asyncio.Task[None] | None = None
        try:
            async with hang_limit("first request operation to reach its advisory lock"):
                await entered[first].wait()
            contender = asyncio.create_task(run(second))
            async with hang_limit("second request operation to reach its advisory lock"):
                await entered[second].wait()
            # The request holds the outer lock; retirement holds the thread lock.
            # Let the request try the thread while retirement still owns it.
            release["request"].set()
            request_pid = await started["request"]
            retire_pid = await started["retire"]
            async with hang_limit("request to wait on retirement's thread lock"):
                while not await watcher.fetchval(
                    "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                    retire_pid,
                    request_pid,
                ):
                    assert not holder.done() or first != "request", "request ended before waiting"
                    assert not contender.done() or second != "request", (
                        "request ended before waiting"
                    )
            release["retire"].set()
            async with hang_limit("request and retirement to finish after the lock handoff"):
                await asyncio.gather(holder, contender)
        except BaseException:
            release["request"].set()
            release["retire"].set()
            holder.cancel()
            if contender is not None:
                contender.cancel()
            await asyncio.gather(
                holder, *(() if contender is None else (contender,)), return_exceptions=True
            )
            raise
    finally:
        await watcher.close()


@pytest.mark.parametrize("first", ["mode", "approval"])
async def test_real_feature_change_and_approval_wait_in_both_orders(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    first: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
        await session.flush()
        await github_app_installations.upsert(
            session,
            installation_id=7004,
            account_login="sample",
            repo_full_names=["sample/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=7004,
            full_name="sample/repo",
            installation_id=7004,
        )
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
            requested_work="Continue task",
            is_admin=False,
        )
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    mode_sessions = async_sessionmaker(
        db_committing_engine, class_=_ModeLockSession, expire_on_commit=False
    )
    entered, release = asyncio.Event(), asyncio.Event()
    mode_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def admin_for(_action: object) -> bool:
        return True

    async def mode_write(*, pause: bool) -> None:
        pid_token = _MODE_PID.set(mode_pid)
        pause_token = _MODE_PAUSE.set((entered, release) if pause else None)
        try:
            await change_feature(
                mode_sessions,
                settings,
                FeatureActor(
                    tenant_id=tenant.id,
                    account_id=admin.id,
                    surface="cli",
                    native_user_id=None,
                    admin_for=admin_for,  # type: ignore[arg-type]
                ),
                key="github_user_access",
                tier="workspace",
                value="on",
                place=FeaturePlace(tenant_id=tenant.id, platform="discord"),
            )
        finally:
            _MODE_PID.reset(pid_token)
            _MODE_PAUSE.reset(pause_token)

    async def approval() -> None:
        async with committing_sessionmaker.begin() as session:
            await session.execute(text("SET LOCAL lock_timeout = '2s'"))
            assert await approve_connected_request(
                session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
            )

    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    try:
        if first == "mode":
            holder = asyncio.create_task(mode_write(pause=True))
            contender: asyncio.Task[None] | None = None
            try:
                async with hang_limit("feature writer to hold the workspace row"):
                    await entered.wait()
                contender_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

                async def contend() -> None:
                    async with committing_sessionmaker.begin() as session:
                        await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                        contender_pid.set_result(
                            int(await session.scalar(text("SELECT pg_backend_pid()")))
                        )
                        assert await approve_connected_request(
                            session,
                            tenant_id=tenant.id,
                            request_id=request.id,
                            account_id=admin.id,
                        )

                contender = asyncio.create_task(contend())
                holder_pid = await mode_pid
                waiter_pid = await contender_pid
                async with hang_limit("approval to wait for the feature write"):
                    while not await watcher.fetchval(
                        "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                        holder_pid,
                        waiter_pid,
                    ):
                        assert not contender.done(), "approval did not wait for the mode"
                release.set()
                async with hang_limit("mode then approval to finish"):
                    await asyncio.gather(holder, contender)
            except BaseException:
                release.set()
                holder.cancel()
                if contender is not None:
                    contender.cancel()
                await asyncio.gather(
                    holder, *(() if contender is None else (contender,)), return_exceptions=True
                )
                raise
        else:
            async with committing_sessionmaker.begin() as session:
                await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                assert await approve_connected_request(
                    session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
                )
                holder_pid = int(await session.scalar(text("SELECT pg_backend_pid()")))
                contender = asyncio.create_task(mode_write(pause=False))
                try:
                    waiter_pid = await mode_pid
                    async with hang_limit("feature write to wait for approval"):
                        while not await watcher.fetchval(
                            "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                            holder_pid,
                            waiter_pid,
                        ):
                            assert not contender.done(), "feature write did not wait for approval"
                except BaseException:
                    contender.cancel()
                    await asyncio.gather(contender, return_exceptions=True)
                    raise
            async with hang_limit("approval then mode to finish"):
                await contender
    finally:
        await watcher.close()
    async with committing_sessionmaker() as session:
        status = await session.scalar(
            text("SELECT status FROM github_access_requests WHERE id = :id"), {"id": request.id}
        )
    assert status == "ready", "an approval closes the request under either mode"


@pytest.mark.parametrize("first", ["approval", "removal"])
async def test_removal_and_two_approvals_finish_in_both_orders(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    first: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
        await session.flush()
        await github_app_installations.upsert(
            session,
            installation_id=7002,
            account_login="sample",
            repo_full_names=["sample/repo"],
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=7002,
            full_name="sample/repo",
            installation_id=7002,
        )
        requests = [
            await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=asker.id,
                requester_platform_user_id="person",
                platform="discord",
                parent_channel_id="room",
                thread_id=f"thread-{index}",
                agent_id=uuid.uuid4(),
                ma_agent_id=f"agent-{index}",
                agent_name="Helper",
                repo_name="sample/repo",
                requested_work="Continue task",
                is_admin=False,
            )
            for index in range(2)
        ]

    async def approval(session: AsyncSession) -> None:
        for index, request in enumerate(sorted(requests, key=lambda row: row.id)):
            approved = await approve_connected_request(
                session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
            )
            if first == "approval":
                assert approved
            if index == 0 and session.info.get("pause_after_first_approval"):
                approval_paused.set()
                await approval_release.wait()

    async def removal(session: AsyncSession) -> None:
        await confirm_removal(session, installation_id=7002, now=datetime.now(UTC))

    operations: dict[str, Callable[[AsyncSession], Awaitable[None]]] = {
        "approval": approval,
        "removal": removal,
    }
    second = "removal" if first == "approval" else "approval"
    approval_paused = asyncio.Event()
    approval_release = asyncio.Event()
    watcher = await asyncpg.connect(
        dsn=db_committing_engine.url.set(drivername="postgresql").render_as_string(
            hide_password=False
        )
    )
    try:
        if first == "approval":
            started: dict[str, asyncio.Future[int]] = {
                name: asyncio.get_running_loop().create_future() for name in operations
            }

            async def run(name: str) -> None:
                async with committing_sessionmaker.begin() as session:
                    await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                    started[name].set_result(
                        int(await session.scalar(text("SELECT pg_backend_pid()")))
                    )
                    if name == "approval":
                        session.info["pause_after_first_approval"] = True
                    await operations[name](session)

            holder_task = asyncio.create_task(run("approval"))
            contender_task: asyncio.Task[None] | None = None
            try:
                async with hang_limit("first approved request to lock"):
                    await approval_paused.wait()
                contender_task = asyncio.create_task(run("removal"))
                holder_pid = await started["approval"]
                waiter_pid = await started["removal"]
                async with hang_limit("removal to wait on the first request row"):
                    while not await watcher.fetchval(
                        "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                        holder_pid,
                        waiter_pid,
                    ):
                        assert not contender_task.done(), "removal did not wait for approval"
                approval_release.set()
                async with hang_limit("approval and removal to finish"):
                    await asyncio.gather(holder_task, contender_task)
            except BaseException:
                approval_release.set()
                holder_task.cancel()
                if contender_task is not None:
                    contender_task.cancel()
                await asyncio.gather(
                    holder_task,
                    *(() if contender_task is None else (contender_task,)),
                    return_exceptions=True,
                )
                raise
        else:
            async with committing_sessionmaker.begin() as holder:
                await holder.execute(text("SET LOCAL lock_timeout = '2s'"))
                await operations[first](holder)
                holder_pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
                started_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

                async def contend() -> None:
                    async with committing_sessionmaker.begin() as session:
                        await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                        started_pid.set_result(
                            int(await session.scalar(text("SELECT pg_backend_pid()")))
                        )
                        await operations[second](session)

                task = asyncio.create_task(contend())
                try:
                    waiter_pid = await started_pid
                    async with hang_limit("removal and approval to reach the request rows"):
                        while not await watcher.fetchval(
                            "SELECT $1::integer = ANY(pg_blocking_pids($2::integer))",
                            holder_pid,
                            waiter_pid,
                        ):
                            assert not task.done(), "the contender did not wait for the holder"
                except BaseException:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    raise
            async with hang_limit("removal and approval to finish"):
                await task
    finally:
        await watcher.close()
    async with committing_sessionmaker() as session:
        statuses = {
            str(request.id): await session.scalar(
                text("SELECT status FROM github_access_requests WHERE id = :id"),
                {"id": request.id},
            )
            for request in requests
        }
    # An approval closes its requests, so a removal after it has none left to cancel.
    assert set(statuses.values()) == {"ready" if first == "approval" else "cancelled"}


async def _two_installations(
    sessions: async_sessionmaker[AsyncSession], *, repo_name: str
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """A workspace with one repo from each of two installations, and a request for `repo_name`."""
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
        await session.flush()
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        for number, name in ((7101, "sample/kept"), (7102, "sample/removed")):
            await github_app_installations.upsert(
                session, installation_id=number, account_login="sample", repo_full_names=[name]
            )
            await make_tenant_github_repo(
                session, tenant_id=tenant.id, repo_id=number, full_name=name, installation_id=number
            )
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="thread", agent_id=uuid.uuid4(),
            ma_agent_id="agent", agent_name="Helper", repo_name=repo_name,
            requested_work="Continue task", is_admin=False,
        )  # fmt: skip
    return tenant.id, admin.id, request.id


async def test_a_removal_does_not_hold_back_a_request_for_another_installation(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id, admin_id, request_id = await _two_installations(
        committing_sessionmaker, repo_name="sample/kept"
    )
    async with committing_sessionmaker.begin() as session:
        assert await approve_connection_request(
            session, tenant_id=tenant_id, request_id=request_id, account_id=admin_id
        )
    async with committing_sessionmaker.begin() as removing:
        await confirm_removal(removing, installation_id=7102, now=datetime.now(UTC))
        await removing.flush()
        async with committing_sessionmaker.begin() as saving:
            await saving.execute(text("SET LOCAL lock_timeout = '2s'"))
            count = await finish_confirmed_requests(
                saving, tenant_id=tenant_id, approved_by_account_id=admin_id
            )
    async with committing_sessionmaker() as session:
        row = await lookup_request(session, request_id=request_id)
    assert row is not None
    assert (count, row.status) == (1, "ready")


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ("updated_at = updated_at", "cancelled"),
        ("repo_names = '[\"sample/kept\"]'", "open"),
        ("status = 'ready'", "ready"),
    ],
    ids=["still-matches", "names-another-repo", "no-longer-active"],
)
async def test_a_removal_judges_a_request_as_it_is_once_locked(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    change: str,
    status: str,
) -> None:
    _tenant_id, _admin_id, request_id = await _two_installations(
        committing_sessionmaker, repo_name="Sample/Removed"
    )

    async def remove() -> None:
        async with committing_sessionmaker.begin() as session:
            await confirm_removal(session, installation_id=7102, now=datetime.now(UTC))

    async with committing_sessionmaker.begin() as holder:
        await holder.execute(
            text(f"UPDATE github_access_requests SET {change} WHERE id = :id"), {"id": request_id}
        )
        pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
        task = asyncio.create_task(remove())
        try:
            await wait_until_blocked_by(
                db_committing_engine, pid=pid, finished=task.done, label="removal to wait"
            )
        except BaseException:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
    async with hang_limit("removal to finish"):
        await task
    async with committing_sessionmaker() as session:
        row = await lookup_request(session, request_id=request_id)
    assert row is not None and row.status == status
