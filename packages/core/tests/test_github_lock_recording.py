"""Record real GitHub entry-point locks at PostgreSQL's SQL boundary.

Bulk request-row statements whose SQL does not name IDs are omitted from the pair
comparison. The two-session request/retirement and reconciliation/approval tests
cover those waits. Agent rename and conversion bulk updates are main's named
exceptions; delete cascades are not recorded here.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import combinations
from typing import Any

import pytest
from daimon.core._models import Account, Base
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores import github_access, github_app_installations, github_connect
from daimon.core.stores.github_access_requests import (
    cancel_request,
    claim_due_expiry_group,
    list_asker_requests,
    lock_delivery_slot,
    record_delivery,
    request_access,
    resume_settled,
    retire_open_request,
    set_status,
)
from daimon.core.stores.github_linked_request_outcomes import commit_linked_request
from daimon.core.stores.github_removal_notices import confirm_removal
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    go_on_with_granted_dms,
)
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import PostgresDsn
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class LockEvent:
    resource: str
    strength: str
    effect: str


def _lock_events(statement: str, values: dict[str, Any]) -> tuple[LockEvent, ...]:
    sql = " ".join(statement.split())
    if "pg_advisory_xact_lock" in sql:
        key = str(values.get("key", ""))
        return (LockEvent(key, "exclusive", "wait"),)
    lock = re.search(r"FOR (NO KEY UPDATE|KEY SHARE|UPDATE|SHARE)( SKIP LOCKED)?", sql)
    if lock:
        table = re.search(r"\bFROM ([a-z_]+)", sql)
        if table:
            kind = "skip" if lock.group(2) else "wait"
            # The statement parameters distinguish rows when SQL names the row.
            identity = str(
                values.get("id_1") or values.get("id") or values.get("tenant_id_1") or "*"
            )
            return (LockEvent(f"{table.group(1)}:{identity}", lock.group(1), kind),)
    write = re.match(r"(?:INSERT INTO|UPDATE|DELETE FROM) ([a-z_]+)", sql)
    if write:
        table_name = write.group(1)
        table = Base.metadata.tables.get(table_name)
        if table is None:
            return ()
        row_id = values.get("id") or values.get("id_1") or values.get("tenant_id_1")
        strength = (
            "INSERT"
            if sql.startswith("INSERT INTO")
            else "UPDATE"
            if sql.startswith("DELETE FROM")
            else "NO KEY UPDATE"
        )
        results = [LockEvent(f"{table_name}:{row_id or '*'}", strength, "write")]
        if sql.startswith("INSERT INTO") or " SET tenant_id " in sql or " SET account_id " in sql:
            for key in table.foreign_keys:
                parent = key.column
                value = values.get(key.parent.name)
                if value is not None:
                    results.append(LockEvent(f"{parent.table.name}:{value}", "KEY SHARE", "wait"))
        return tuple(results)
    return ()


class SqlRecorder:
    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.events: list[LockEvent] = []

    def __enter__(self) -> SqlRecorder:
        event.listen(self.engine.sync_engine, "before_cursor_execute", self._statement)
        event.listen(self.engine.sync_engine, "begin", self._begin)
        event.listen(self.engine.sync_engine, "commit", self._commit)
        event.listen(self.engine.sync_engine, "rollback", self._rollback)
        event.listen(self.engine.sync_engine, "savepoint", self._savepoint)
        event.listen(self.engine.sync_engine, "release_savepoint", self._release_savepoint)
        event.listen(self.engine.sync_engine, "rollback_savepoint", self._rollback_savepoint)
        return self

    def __exit__(self, *_unused: object) -> None:
        event.remove(self.engine.sync_engine, "before_cursor_execute", self._statement)
        event.remove(self.engine.sync_engine, "begin", self._begin)
        event.remove(self.engine.sync_engine, "commit", self._commit)
        event.remove(self.engine.sync_engine, "rollback", self._rollback)
        event.remove(self.engine.sync_engine, "savepoint", self._savepoint)
        event.remove(self.engine.sync_engine, "release_savepoint", self._release_savepoint)
        event.remove(self.engine.sync_engine, "rollback_savepoint", self._rollback_savepoint)

    def _begin(self, _conn: Connection) -> None:
        self.events.append(LockEvent("transaction", "begin", "boundary"))

    def _commit(self, _conn: Connection) -> None:
        self.events.append(LockEvent("transaction", "commit", "boundary"))

    def _rollback(self, _conn: Connection) -> None:
        self.events.append(LockEvent("transaction", "rollback", "boundary"))

    def _savepoint(self, _conn: Connection, name: str) -> None:
        self.events.append(LockEvent(f"savepoint:{name}", "begin", "boundary"))

    def _release_savepoint(self, _conn: Connection, name: str, _context: object) -> None:
        self.events.append(LockEvent(f"savepoint:{name}", "release", "boundary"))

    def _rollback_savepoint(self, _conn: Connection, name: str, _context: object) -> None:
        self.events.append(LockEvent(f"savepoint:{name}", "rollback", "boundary"))

    def _statement(
        self,
        _conn: Connection,
        _cursor: object,
        statement: str,
        _parameters: object,
        context: Any,
        _executemany: bool,
    ) -> None:
        compiled = getattr(context, "compiled_parameters", None)
        values = compiled[0] if compiled else {}
        self.events.extend(_lock_events(statement, values))


def _locks(events: list[LockEvent]) -> list[LockEvent]:
    return [event for event in events if event.effect in ("wait", "skip")]


def _conflict(left: str, right: str) -> bool:
    if left == "INSERT" or right == "INSERT":
        return False
    if left == "exclusive" or right == "exclusive":
        return True
    if left == "UPDATE" or right == "UPDATE":
        return True
    if left == "NO KEY UPDATE" or right == "NO KEY UPDATE":
        return left != "KEY SHARE" and right != "KEY SHARE"
    return False


def _inverted(left: list[LockEvent], right: list[LockEvent]) -> bool:
    def named(events: list[LockEvent]) -> list[LockEvent]:
        return [
            item
            for item in events
            if not item.resource.endswith(":*") and item.effect in ("wait", "write")
        ]

    a, b = named(left), named(right)
    for first, second in combinations(a, 2):
        if first.resource == second.resource:
            continue
        reverse = [item for item in b if item.resource in (first.resource, second.resource)]
        if len(reverse) < 2:
            continue
        if (
            reverse[0].resource == second.resource
            and reverse[1].resource == first.resource
            and _conflict(first.strength, reverse[1].strength)
            and _conflict(second.strength, reverse[0].strength)
        ):
            return True
    return False


@pytest.mark.asyncio
async def test_real_request_approval_removal_and_retirement_record_their_locks(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
        await session.flush()
        await github_app_installations.upsert(
            session, installation_id=7003, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=7003,
            full_name="sample/repo", installation_id=7003,
        )  # fmt: skip

    async def ask(session: AsyncSession) -> None:
        await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-thread",
            agent_id=agent_id, ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip

    agent_id = uuid.uuid4()
    traces: dict[str, list[LockEvent]] = {}
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)

    async def record(name: str, action: Callable[[AsyncSession], Awaitable[None]]) -> None:
        with SqlRecorder(engine) as recorder:
            async with committing_sessionmaker.begin() as session:
                await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                await action(session)
        traces[name] = recorder.events

    await record("request", ask)
    async with committing_sessionmaker() as session:
        [request] = await list_asker_requests(session, tenant_id=tenant.id, account_id=asker.id)
    async with committing_sessionmaker.begin() as session:
        connection_request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-connect",
            agent_id=agent_id, ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/other", requested_work="Continue task", is_admin=False,
        )  # fmt: skip

    async def approval(session: AsyncSession) -> None:
        await approve_connected_request(
            session, tenant_id=tenant.id, request_id=request.id, account_id=admin.id
        )

    async def connect_approval(session: AsyncSession) -> None:
        assert await approve_connection_request(
            session, tenant_id=tenant.id, request_id=connection_request.id, account_id=admin.id
        )

    async def stage(session: AsyncSession) -> None:
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=agent_id, repo_id=7003,
            baseline_access="none", ceiling_access="write", granted_by_account_id=None,
        )  # fmt: skip

    async def working(session: AsyncSession) -> None:
        await github_access.set_working_repo(
            session, tenant_id=tenant.id, agent_id=agent_id,
            repo_name="sample/repo", account_id=admin.id,
        )  # fmt: skip

    async def ungrant(session: AsyncSession) -> None:
        await github_access.remove_grant(
            session, tenant_id=tenant.id, agent_id=agent_id,
            repo_id=7003, changed_by_account_id=admin.id,
        )  # fmt: skip

    async def remove_repo(session: AsyncSession) -> None:
        await github_access.remove_agent_repo(
            session, tenant_id=tenant.id, agent_id=agent_id,
            repo_id=7003, account_id=admin.id,
        )  # fmt: skip

    async def retire(session: AsyncSession) -> None:
        await retire_open_request(
            session, tenant_id=tenant.id, platform="discord", thread_id="recording-thread",
            requester_account_id=asker.id, agent_id=agent_id,
        )  # fmt: skip

    async def removal(session: AsyncSession) -> None:
        await confirm_removal(session, installation_id=7003, now=datetime.now(UTC))

    for name, action in (
        ("stage", stage),
        ("working", working),
        ("approval", approval),
        ("connect_approval", connect_approval),
        ("ungrant", ungrant),
        ("remove_repo", remove_repo),
        ("retire", retire),
        ("removal", removal),
    ):
        await record(name, action)

    dm_agent_id = uuid.uuid4()
    async with committing_sessionmaker.begin() as session:
        await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="dm:recording",
            agent_id=dm_agent_id, ma_agent_id="dm-agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip

    async def dm_grant(session: AsyncSession) -> None:
        await github_access.stage_grant(
            session, tenant_id=tenant.id, agent_id=dm_agent_id, repo_id=7003,
            baseline_access="none", ceiling_access="write", granted_by_account_id=admin.id,
        )  # fmt: skip

    async def granted_dm(session: AsyncSession) -> None:
        await go_on_with_granted_dms(session)

    await record("dm_grant", dm_grant)
    await record("granted_dm", granted_dm)

    outer = f"github-tenant-grants:{tenant.id}"
    for name in (
        "request",
        "stage",
        "working",
        "approval",
        "connect_approval",
        "ungrant",
        "remove_repo",
        "dm_grant",
        "granted_dm",
    ):
        locks = _locks(traces[name])
        assert locks and locks[0] == LockEvent(outer, "exclusive", "wait"), (name, traces[name])
        assert locks[1].resource.startswith("tenants:"), (name, locks)
        assert locks[1].strength == ("KEY SHARE" if name == "ungrant" else "SHARE"), (
            name,
            locks,
        )
    for name in ("retire", "removal"):
        assert all(event.resource != outer for event in _locks(traces[name]))
        assert all(not event.resource.startswith("tenants:") for event in _locks(traces[name]))
    for name, trace in traces.items():
        assert trace[0] == LockEvent("transaction", "begin", "boundary"), name
        assert trace[-1] == LockEvent("transaction", "commit", "boundary"), name
    assert any(event.effect == "write" for event in traces["request"])
    assert any(
        event.strength == "KEY SHARE" and event.resource.startswith("tenants:")
        for event in traces["request"]
    ), "request insertion's tenant foreign key is a key-share lock"
    assert any(event.effect == "skip" for event in traces["granted_dm"])
    for left_name, right_name in combinations(traces, 2):
        left, right = traces[left_name], traces[right_name]
        both_inside = any(event.resource == outer for event in left) and any(
            event.resource == outer for event in right
        )
        assert both_inside or not _inverted(left, right), (left_name, right_name, left, right)


@pytest.mark.asyncio
async def test_resume_settled_records_outer_lock_before_the_workspace_row(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-person",
            agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task",
            is_admin=False, waits_for="person",
        )  # fmt: skip
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        _pending, continued = await resume_settled(
            committing_sessionmaker, settings, None, tenant.id
        )
    assert len(continued) == 1
    locks = _locks(recorder.events)
    assert locks[:2] == [
        LockEvent(f"github-tenant-grants:{tenant.id}", "exclusive", "wait"),
        LockEvent(f"tenants:{tenant.id}", "SHARE", "wait"),
    ]


@pytest.mark.asyncio
async def test_sign_in_outcome_records_outer_lock_before_the_workspace_row(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-sign-in",
            agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task",
            is_admin=False, waits_for="person",
        )  # fmt: skip
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        outcome = await commit_linked_request(
            committing_sessionmaker,
            tenant_id=tenant.id,
            account_id=asker.id,
            request=request,
            linked_identity=None,
        )
    assert outcome == "resumed"
    assert _locks(recorder.events)[:2] == [
        LockEvent(f"github-tenant-grants:{tenant.id}", "exclusive", "wait"),
        LockEvent(f"tenants:{tenant.id}", "SHARE", "wait"),
    ]


@pytest.mark.asyncio
async def test_outside_request_actions_record_no_outer_or_workspace_lock(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        requests = [
            await request_access(
                session,
                tenant_id=tenant.id,
                requester_account_id=asker.id,
                requester_platform_user_id="person",
                platform="discord",
                parent_channel_id="room",
                thread_id=f"outside-{index}",
                agent_id=uuid.uuid4(),
                ma_agent_id=f"agent-{index}",
                agent_name="Helper",
                repo_name="sample/repo",
                requested_work="Continue task",
                is_admin=False,
                waits_for="person",
            )  # fmt: skip
            for index in range(4)
        ]
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    traces: dict[str, list[LockEvent]] = {}

    async def record(name: str, action: Callable[[AsyncSession], Awaitable[None]]) -> None:
        with SqlRecorder(engine) as recorder:
            async with committing_sessionmaker.begin() as session:
                await session.execute(text("SET LOCAL lock_timeout = '2s'"))
                await action(session)
        traces[name] = recorder.events

    async def cancel(session: AsyncSession) -> None:
        assert await cancel_request(
            session, tenant_id=tenant.id, request_id=requests[0].id, account_id=asker.id
        )

    async def decline(session: AsyncSession) -> None:
        assert await set_status(
            session, tenant_id=tenant.id, request_id=requests[1].id,
            expected="open", status="declined",
        )  # fmt: skip

    async def card(session: AsyncSession) -> None:
        await lock_delivery_slot(session, request_id=requests[2].id, recipient_account_id=asker.id)
        assert await record_delivery(
            session, tenant_id=tenant.id, request_id=requests[2].id,
            recipient_account_id=asker.id, platform_user_id="person", message_id="42",
        )  # fmt: skip

    async def expire(session: AsyncSession) -> None:
        assert await claim_due_expiry_group(
            session, platform="discord", now=datetime.now(UTC) + timedelta(days=8)
        )

    for name, action in (
        ("cancel", cancel),
        ("decline", decline),
        ("card", card),
        ("expiry", expire),
    ):
        await record(name, action)
    for name, trace in traces.items():
        locks = _locks(trace)
        assert locks, name
        assert all(not item.resource.startswith("github-tenant-grants:") for item in locks)
        assert all(not item.resource.startswith("tenants:") for item in locks)
        assert all(not item.resource.startswith("github-repo-grants:") for item in locks)


@pytest.mark.asyncio
async def test_real_settings_write_records_a_strong_workspace_lock(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
    settings = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "github_app": GithubAppSettings(),
        }
    )

    async def admin_for(_action: object) -> bool:
        return True

    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        await change_feature(
            committing_sessionmaker,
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
    assert LockEvent(f"tenants:{tenant.id}", "UPDATE", "wait") in _locks(recorder.events)
    assert not any(
        item.resource.startswith("github-tenant-grants:") for item in _locks(recorder.events)
    )


@pytest.mark.asyncio
async def test_server_wide_invitation_save_records_the_strong_first_workspace_ask(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add(admin)
        await session.flush()
        token = await github_connect.mint_invitation(
            session, tenant_id=tenant.id, requester_account_id=admin.id
        )
        await github_connect.create_flow(
            session,
            invitation_hash=github_connect.digest(token),
            state="state",
            cookie="cookie",
            encrypted_verifier=b"encrypted",
        )
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        async with committing_sessionmaker.begin() as session:
            await session.execute(text("SET LOCAL lock_timeout = '2s'"))
            assert await github_connect.confirm(
                session,
                state="state",
                cookie="cookie",
                github_user_id=17,
                repos=[
                    github_connect.RepoConfirmation(
                        repo_id=7005,
                        owner_id=55,
                        installation_id=77,
                        full_name="sample/repo",
                        max_access="write",
                    )
                ],
            )
    assert _locks(recorder.events)[:2] == [
        LockEvent(f"github-tenant-grants:{tenant.id}", "exclusive", "wait"),
        LockEvent(f"tenants:{tenant.id}", "SHARE", "wait"),
    ]
