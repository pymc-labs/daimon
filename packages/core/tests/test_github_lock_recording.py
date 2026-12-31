"""Record real GitHub entry-point locks at PostgreSQL's SQL boundary.

Bulk request-row statements whose SQL does not name IDs are omitted from the pair
comparison. The two-session request/retirement and reconciliation/approval tests
cover those waits. Agent rename and conversion bulk updates are main's named
exceptions; delete cascades are not recorded here.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import re
import uuid
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import combinations
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.webhooks import _handle_installation
from daimon.core import github_connect_flow
from daimon.core._models import Account, AgentGitHubGrant, AgentGitHubGrantDraft, Base
from daimon.core.agent_convert import _move_rows
from daimon.core.config import DatabaseSettings, GithubAppSettings, Settings
from daimon.core.features.service import FeatureActor, change_feature, sync_agent_features
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.github_app_session import AppSessionAccess, AppToken, finish_app_delivery
from daimon.core.github_credentials import build_multifernet
from daimon.core.github_request_expiry import poll_expired_requests_once
from daimon.core.stores import (
    github_access,
    github_app_installations,
    github_issued_tokens,
)
from daimon.core.stores.agent_rename import rename_agent_references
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
from daimon.core.stores.github_panel_grants import activate_grants
from daimon.core.stores.github_removal_notices import confirm_removal
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    go_on_with_granted_dms,
)
from daimon.testing.db import wipe_schema
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import PostgresDsn
from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from packages.adapters.mcp.tests.test_oauth_github_personal_saved_requests import (
    test_sign_in_updates_off_and_on_waits_but_not_on_admin_wait as exercise_sign_in_callback,
)
from packages.adapters.mcp.tests.tools.test_dm_github_requests import Dm
from packages.adapters.mcp.tests.tools.test_dm_github_requests import chat as chat
from packages.adapters.mcp.tests.tools.test_dm_github_requests import person_dm as person_dm
from packages.core.tests.test_github_follow_org import TWO, _org


@dataclass(frozen=True)
class LockEvent:
    resource: str
    strength: str
    effect: str


_CAPTURED: ContextVar[list[list[LockEvent]] | None] = ContextVar("github_lock_traces", default=None)


def _row_identity(table_name: str, values: dict[str, Any]) -> str:
    table = Base.metadata.tables.get(table_name)
    if table is None:
        return "*"
    keys: list[str] = []
    for index, column in enumerate(table.primary_key.columns, 1):
        name = column.name
        candidates = (
            f"pk_{index}",
            f"{name}_1",
            name,
            f"{table_name}_{name}",
            f"{table_name}_{name}_1",
        )
        value = next((values[key] for key in candidates if key in values), None)
        if value is None:
            return "*"
        keys.append(str(value))
    return "/".join(keys) if keys else "*"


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
            identity = _row_identity(table.group(1), values)
            return (LockEvent(f"{table.group(1)}:{identity}", lock.group(1), kind),)
    write = re.match(r"(?:INSERT INTO|UPDATE|DELETE FROM) ([a-z_]+)", sql)
    if write:
        table_name = write.group(1)
        table = Base.metadata.tables.get(table_name)
        if table is None:
            return (LockEvent(f"{table_name}:*", "UPDATE", "write"),)
        row_id = _row_identity(table_name, values)
        strength = (
            "INSERT"
            if sql.startswith("INSERT INTO")
            else "UPDATE"
            if sql.startswith("DELETE FROM")
            else "NO KEY UPDATE"
        )
        results = [LockEvent(f"{table_name}:{row_id}", strength, "write")]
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
        self.by_connection: dict[int, list[LockEvent]] = {}

    def _add(self, conn: Connection, *items: LockEvent) -> None:
        self.events.extend(items)
        self.by_connection.setdefault(id(conn), []).extend(items)

    def __enter__(self) -> SqlRecorder:
        event.listen(self.engine.sync_engine, "before_cursor_execute", self._statement)
        event.listen(self.engine.sync_engine, "begin", self._begin)
        event.listen(self.engine.sync_engine, "commit", self._commit)
        event.listen(self.engine.sync_engine, "rollback", self._rollback)
        event.listen(self.engine.sync_engine, "savepoint", self._savepoint)
        event.listen(self.engine.sync_engine, "release_savepoint", self._release_savepoint)
        event.listen(self.engine.sync_engine, "rollback_savepoint", self._rollback_savepoint)
        return self

    def __exit__(self, exc_type: object, *_unused: object) -> None:
        event.remove(self.engine.sync_engine, "before_cursor_execute", self._statement)
        event.remove(self.engine.sync_engine, "begin", self._begin)
        event.remove(self.engine.sync_engine, "commit", self._commit)
        event.remove(self.engine.sync_engine, "rollback", self._rollback)
        event.remove(self.engine.sync_engine, "savepoint", self._savepoint)
        event.remove(self.engine.sync_engine, "release_savepoint", self._release_savepoint)
        event.remove(self.engine.sync_engine, "rollback_savepoint", self._rollback_savepoint)
        if exc_type is None:
            for events in self.by_connection.values():
                for transaction in _transactions(events):
                    _assert_inside_snapshot_floor(transaction)
            collected = _CAPTURED.get()
            if collected is not None:
                collected.extend(list(events) for events in self.by_connection.values())

    def _begin(self, conn: Connection) -> None:
        self._add(conn, LockEvent("transaction", "begin", "boundary"))

    def _commit(self, conn: Connection) -> None:
        self._add(conn, LockEvent("transaction", "commit", "boundary"))

    def _rollback(self, conn: Connection) -> None:
        self._add(conn, LockEvent("transaction", "rollback", "boundary"))

    def _savepoint(self, conn: Connection, name: str) -> None:
        self._add(conn, LockEvent(f"savepoint:{name}", "begin", "boundary"))

    def _release_savepoint(self, conn: Connection, name: str, _context: object) -> None:
        self._add(conn, LockEvent(f"savepoint:{name}", "release", "boundary"))

    def _rollback_savepoint(self, conn: Connection, name: str, _context: object) -> None:
        self._add(conn, LockEvent(f"savepoint:{name}", "rollback", "boundary"))

    def _statement(
        self,
        conn: Connection,
        _cursor: object,
        statement: str,
        _parameters: object,
        context: Any,
        _executemany: bool,
    ) -> None:
        compiled = getattr(context, "compiled_parameters", None)
        values = compiled[0] if compiled else {}
        sql = " ".join(statement.split())
        items = list(_lock_events(statement, values))
        if re.match(r"SET TRANSACTION ISOLATION LEVEL", sql, re.I):
            items.append(LockEvent("transaction", "isolation", "isolation"))
        if sql.lstrip().upper().startswith("SELECT"):
            for table in sorted(
                _DECISION_TABLES.intersection(re.findall(r"\b(?:FROM|JOIN) ([a-z_]+)", sql, re.I))
            ):
                items.append(LockEvent(table, "read", "read"))
        self._add(conn, *items)


_DECISION_TABLES = frozenset(
    {
        "accounts",
        "agent_github_grants",
        "agent_github_grant_drafts",
        "tenant_github_repos",
        "github_app_installations",
        "feature_values",
        "github_person_switch",
        "account_github_links",
        "github_user_links",
        "github_account_access",
        "github_repo_facts",
        "github_access_requests",
    }
)


def _transactions(events: list[LockEvent]) -> list[list[LockEvent]]:
    transactions: list[list[LockEvent]] = []
    current: list[LockEvent] = []
    for item in events:
        if item == LockEvent("transaction", "begin", "boundary"):
            current = [item]
        elif current:
            current.append(item)
            if item.resource == "transaction" and item.effect == "boundary":
                transactions.append(current)
                current = []
    return transactions


def _assert_inside_snapshot_floor(events: list[LockEvent]) -> None:
    outer = next(
        (
            index
            for index, item in enumerate(events)
            if item.resource.startswith("github-tenant-grants:") and item.effect == "wait"
        ),
        None,
    )
    if outer is None:
        return
    assert not any(item.effect == "isolation" for item in events), events
    before = {item.resource for item in events[:outer] if item.effect == "read"}
    # Fixture setup may write its own installation in this transaction before an
    # entry point starts. That read is not a decision from a concurrent snapshot.
    written = {item.resource.partition(":")[0] for item in events[:outer] if item.effect == "write"}
    before -= written
    after = {item.resource for item in events[outer + 1 :] if item.effect == "read"}
    assert before <= after, (
        "decision read before the grants lock was not read again",
        before - after,
    )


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
    return _inversion_pair(left, right) is not None


def _inversion_pair(
    left: list[LockEvent], right: list[LockEvent]
) -> tuple[LockEvent, LockEvent, LockEvent, LockEvent] | None:
    a = [item for item in left if item.effect in ("wait", "write")]
    b = [item for item in right if item.effect in ("wait", "write")]
    for first, second in combinations(a, 2):
        if first.resource == second.resource:
            continue
        for reverse_first, reverse_second in combinations(b, 2):
            if (
                reverse_first.resource == second.resource
                and reverse_second.resource == first.resource
                and _conflict(first.strength, reverse_second.strength)
                and _conflict(second.strength, reverse_first.strength)
            ):
                return first, second, reverse_first, reverse_second
    return None


@pytest.mark.asyncio
async def test_real_conversion_and_rename_record_their_bulk_write_boundaries(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-rename",
            agent_id=uuid.uuid4(), ma_agent_id="old-agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as conversion:
        await _move_rows(
            committing_sessionmaker,
            tenant_id=tenant.id,
            name="Helper",
            old_id="old-agent",
            new_id="new-agent",
        )
    with SqlRecorder(engine) as rename:
        async with committing_sessionmaker.begin() as session:
            await rename_agent_references(session, tenant_id=tenant.id, old="Helper", new="Writer")
    for trace in (conversion.events, rename.events):
        assert trace[0] == LockEvent("transaction", "begin", "boundary")
        assert trace[-1] == LockEvent("transaction", "commit", "boundary")
        assert any(event.effect == "write" for event in trace)
    assert not any(
        event.resource.startswith("github-tenant-grants:")
        for event in _locks(conversion.events + rename.events)
    )


@pytest.mark.asyncio
async def test_real_agent_settings_sync_records_its_workspace_write(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        await sync_agent_features(
            committing_sessionmaker,
            tenant_id=tenant.id,
            agent_id="Helper",
            values={"github_follow_org": "on"},
        )
    assert any(
        lock.resource.startswith("tenants:") and lock.effect == "write" for lock in recorder.events
    )
    assert not any(
        lock.resource.startswith("github-tenant-grants:") for lock in _locks(recorder.events)
    )


@pytest.mark.asyncio
async def test_real_sign_in_callback_records_its_transaction_locks(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    recorder = SqlRecorder(engine)
    await exercise_sign_in_callback(
        committing_sessionmaker,
        db_committing_engine,
        monkeypatch,
        mode_change="none",
        stored_access=True,
        pause_at="before_workspace",
        wait_kind=None,
        record_callback=lambda: recorder,
    )
    locks = _locks(recorder.events)
    assert any(lock.resource.startswith("github-person:") for lock in locks), locks
    assert any(lock.resource.startswith("github-tenant-grants:") for lock in locks)
    assert any(lock.resource.startswith("github_access_requests:") for lock in locks)


@pytest.mark.asyncio
async def test_real_installation_webhook_records_only_its_outside_locks(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        await github_app_installations.upsert(
            session, installation_id=9079, account_login="sample",
            repo_full_names=["sample/webhook"],
        )  # fmt: skip
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=7009,
            full_name="sample/webhook", installation_id=9079,
        )  # fmt: skip
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        response = await _handle_installation(
            sessionmaker=committing_sessionmaker,
            payload={"action": "deleted", "installation": {"id": 9079}},
            delivery_id="record-webhook",
        )
    assert response.status_code == 200
    locks = _locks(recorder.events)
    assert any(lock.resource == "github-installation-reconciliation:9079" for lock in locks)
    assert all(not lock.resource.startswith("github-tenant-grants:") for lock in locks)
    assert all(
        not lock.resource.startswith("tenants:") or lock.strength == "KEY SHARE" for lock in locks
    )


@pytest.mark.asyncio
async def test_real_token_delivery_records_its_outside_lock_order(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        account = await make_account(session, tenant=tenant)
        account_row = await session.get(Account, account.id)
        assert account_row is not None
        account_row.role = "admin"
        agent_id = uuid.uuid4()
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=7008,
            full_name="sample/token", installation_id=9078,
        )  # fmt: skip
        await github_app_installations.upsert_github_app(
            session, installation_id=9078, account_id=9078,
            account_login="sample", account_type="Organization",
            repository_selection="selected", suspended_at=None,
        )  # fmt: skip
        session.add(
            AgentGitHubGrant(
                tenant_id=tenant.id,
                agent_id=agent_id,
                repo_id=7008,
                baseline_access="write",
                ceiling_access="write",
                mount_path=None,
                is_working_repo=True,
                granted_by_account_id=account.id,
            )
        )
        issued = await github_issued_tokens.create_pending(
            session, tenant_id=tenant.id, agent_id=agent_id, session_id="pending:record",
            installation_id=9078, repo_ids=[7008], permissions={"contents": "write"},
            grant_versions={"grant:7008": 1, "authorization:7008": 1},
            expires_at=datetime.now(UTC) + timedelta(minutes=55),
            requester_account_id=account.id, github_user_id=17, link_generation=1,
        )  # fmt: skip
        await github_issued_tokens.store_token(
            session,
            token_id=issued.token_id,
            token="token",
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
        )
    access = AppSessionAccess(
        (),
        (AppToken(issued.token_id, "token", 9078, (7008,), "write", "GH_TOKEN_I9078_0"),),
        "token",
    )
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(204))
        ) as client:
            await finish_app_delivery(
                committing_sessionmaker,
                client,
                access=access,
                provisional_session_id="pending:record",
                session_id="live:record",
                grant_guard=(tenant.id, agent_id),
            )
    locks = _locks(recorder.events)
    assert not any(lock.resource.startswith("github-tenant-grants:") for lock in locks)
    assert any(lock.resource.startswith("github-agent-grants:") for lock in locks)


@pytest.mark.asyncio
async def test_real_follow_org_reconciliation_records_its_first_workspace_locks(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    org = await _org(committing_sessionmaker)
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        assert await org.refresh(TWO) == 1
    locks = _locks(recorder.events)
    outer = LockEvent(f"github-tenant-grants:{org.one.tenant_id}", "exclusive", "wait")
    assert any(
        locks[index : index + 2]
        == [outer, LockEvent(f"tenants:{org.one.tenant_id}", "SHARE", "wait")]
        for index in range(len(locks) - 1)
    ), locks


@pytest.mark.asyncio
async def test_real_request_tool_records_its_commit_locks(person_dm: Dm) -> None:
    engine = person_dm.runtime.session_factory.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        result = await person_dm.ask()
    assert result.request_id is not None
    locks = _locks(recorder.events)
    outer = LockEvent(f"github-tenant-grants:{person_dm.auth.tenant_id}", "exclusive", "wait")
    assert any(
        locks[index : index + 2]
        == [outer, LockEvent(f"tenants:{person_dm.auth.tenant_id}", "SHARE", "wait")]
        for index in range(len(locks) - 1)
    ), locks


@pytest.mark.asyncio
async def test_pending_panel_approval_records_two_repository_locks_in_order(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        await github_app_installations.upsert(
            session, installation_id=9077, account_login="sample",
            repo_full_names=["sample/first", "sample/second"],
        )  # fmt: skip
        agent_id = uuid.uuid4()
        for repo_id, name in ((7004, "sample/first"), (7003, "sample/second")):
            await make_tenant_github_repo(
                session, tenant_id=tenant.id, repo_id=repo_id,
                full_name=name, installation_id=9077,
            )  # fmt: skip
            session.add(
                AgentGitHubGrantDraft(
                    tenant_id=tenant.id,
                    agent_id=agent_id,
                    repo_id=repo_id,
                    operation="upsert",
                    baseline_access="write",
                    ceiling_access="write",
                    is_working_repo=False,
                )
            )
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        async with committing_sessionmaker.begin() as session:
            await session.execute(text("SET LOCAL lock_timeout = '2s'"))
            assert await activate_grants(
                session,
                tenant_id=tenant.id,
                agent_id=agent_id,
                account_id=None,
                agent_name="Helper",
            )
    locks = _locks(recorder.events)
    assert locks[:2] == [
        LockEvent(f"github-tenant-grants:{tenant.id}", "exclusive", "wait"),
        LockEvent(f"tenants:{tenant.id}", "SHARE", "wait"),
    ]
    repos = [lock.resource for lock in locks if lock.resource.startswith("github-repo-grants:")]
    assert repos[:2] == sorted(set(repos)) and len(set(repos)) == 2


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
        await go_on_with_granted_dms(session, tenant_id=tenant.id)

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


def test_composite_primary_key_locks_keep_both_identities() -> None:
    events = _lock_events(
        "SELECT * FROM github_access_request_deliveries "
        "WHERE request_id = :pk_1 AND recipient_account_id = :pk_2 FOR UPDATE",
        {"pk_1": "request", "pk_2": "account"},
    )
    assert events == (
        LockEvent("github_access_request_deliveries:request/account", "UPDATE", "wait"),
    )


@pytest.mark.parametrize("key", ["installation_id_1", "github_app_installations_installation_id"])
def test_installation_row_identity_uses_its_primary_key_binding(key: str) -> None:
    assert _row_identity("github_app_installations", {key: 77}) == "77"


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
async def test_real_expiry_poller_records_its_outside_request_lock(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        request = await request_access(
            session, tenant_id=tenant.id, requester_account_id=asker.id,
            requester_platform_user_id="person", platform="discord",
            parent_channel_id="room", thread_id="recording-expiry",
            agent_id=uuid.uuid4(), ma_agent_id="agent", agent_name="Helper",
            repo_name="sample/repo", requested_work="Continue task", is_admin=False,
        )  # fmt: skip

    async def posted(_request: object) -> bool:
        return True

    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    with SqlRecorder(engine) as recorder:
        assert (
            await poll_expired_requests_once(
                committing_sessionmaker,
                platform="discord",
                post=posted,
                now=request.expires_at + timedelta(seconds=1),
            )
            == 1
        )
    locks = _locks(recorder.events)
    assert any(item.resource.startswith("github_access_requests:") for item in locks)
    assert not any(item.resource.startswith("github-tenant-grants:") for item in locks)
    assert not any(item.resource.startswith("tenants:") for item in locks)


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
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from packages.adapters.mcp.tests.test_oauth_github_connect import (
        test_connection_happy_path_and_rechecks,
    )

    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    recorded: SqlRecorder | None = None

    async def record_confirm(request: Awaitable[httpx.Response]) -> httpx.Response:
        nonlocal recorded
        with SqlRecorder(engine) as recorder:
            response = await request
        recorded = recorder
        return response

    with monkeypatch.context() as scoped:
        scoped.setattr(github_connect_flow, "attest_native_admin", AsyncMock(return_value=True))
        await test_connection_happy_path_and_rechecks(
            committing_sessionmaker, scoped, record_confirm=record_confirm
        )
    assert recorded is not None
    locks = _locks(recorded.events)
    assert [item.resource.partition(":")[0] for item in locks[:2]] == [
        "github-tenant-grants",
        "tenants",
    ]
    assert locks[1].strength == "SHARE"
    assert any(
        item.resource.startswith("accounts:")
        and item.resource != "accounts:*"
        and item.strength == "NO KEY UPDATE"
        for item in locks
    )
    assert any(
        item.resource.startswith("github_connect_invitations:")
        and item.resource != "github_connect_invitations:*"
        and item.strength == "UPDATE"
        for item in locks
    )


@pytest.mark.asyncio
async def test_real_agent_editor_saves_record_first_lock_and_no_upgrade(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Reuse the editor's HTTP/vendor stand-in so these are the real save entry points.
    from packages.adapters.mcp.tests.test_oauth_github_permissions import (
        WRITE_INSTALLATION,
        _editor,
        _Org,
    )

    org = _Org(77, 55, "alpha", WRITE_INSTALLATION, [(101, "admin")])
    async with _editor(committing_sessionmaker, monkeypatch, [org]) as editor:
        engine = committing_sessionmaker.kw["bind"]
        assert isinstance(engine, AsyncEngine)
        hidden, _ = await editor.page()
        with SqlRecorder(engine) as adding:
            assert (await editor.save(hidden, repo="101")).status_code == 200
        removing, _ = await editor.page()
        with SqlRecorder(engine) as removal:
            assert (await editor.save(removing, remove="101")).status_code == 200
    outer = LockEvent(f"github-tenant-grants:{editor.tenant_id}", "exclusive", "wait")
    for trace in (adding.events, removal.events):
        locks = _locks(trace)
        assert locks[:2] == [outer, LockEvent(f"tenants:{editor.tenant_id}", "SHARE", "wait")]
        assert all(
            item.strength in ("SHARE", "KEY SHARE")
            for item in locks
            if item.resource == f"tenants:{editor.tenant_id}"
        )

    async with _editor(
        committing_sessionmaker, monkeypatch, [org], workspace_id="perm-follow"
    ) as following:
        hidden, _ = await following.page()
        with SqlRecorder(engine) as follow:
            assert (
                await following.save(hidden, repo="101", access="write", follow_org="77")
            ).status_code == 200
        assert _locks(follow.events)[:2] == [
            LockEvent(f"github-tenant-grants:{following.tenant_id}", "exclusive", "wait"),
            LockEvent(f"tenants:{following.tenant_id}", "NO KEY UPDATE", "wait"),
        ]


def _recording_test_names() -> set[str]:
    tree = ast.parse(Path(__file__).read_text())
    mechanics = {"test_two_connection_recordings_keep_their_own_transaction_boundaries"}
    return {
        node.name
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name.startswith("test_")
        and node.name not in mechanics  # The recorder's own unit test is not a product entry point.
        and any(
            isinstance(child, ast.Call)
            and isinstance(child.func, ast.Name)
            and child.func.id == "SqlRecorder"
            for child in ast.walk(node)
        )
    }


def _assert_recordings_covered(recorded: set[str], compared: set[str]) -> None:
    assert recorded == compared, ("entry point omitted from pair comparison", recorded - compared)


_ADVISORY_CLASSES = frozenset(
    {
        "github-tenant-grants",
        "github-repo-grants",
        "github-agent-grants",
        "github-person",
        "github-installation-reconciliation",
        "github-request-thread",
        "github-request-card",
        "github-request-delivery",
        "github-request-expiry",
        "github-request-admin-card",
        "github-access",
        "github-expiry",
        "github-holder",
    }
)
_RESOURCE_CLASSES = frozenset(Base.metadata.tables) | _ADVISORY_CLASSES


def _comparison_trace(events: list[LockEvent]) -> list[LockEvent]:
    """Compare a class across recordings made with different row ids."""
    normalized: list[LockEvent] = []
    strength = {"KEY SHARE": 1, "SHARE": 2, "NO KEY UPDATE": 3, "UPDATE": 4, "exclusive": 5}
    held: dict[str, str] = {}
    for item in events:
        if item.effect not in ("wait", "write", "skip"):
            continue
        resource_class = item.resource.partition(":")[0]
        assert resource_class in _RESOURCE_CLASSES, ("unclassified lock resource", item)
        if item.effect != "skip" and item.strength in strength and not item.resource.endswith(":*"):
            previous = held.get(item.resource)
            if previous is not None and strength[previous] >= strength[item.strength]:
                continue  # The lock is already held at this strength.
            held[item.resource] = item.strength
        normalized.append(LockEvent(f"{resource_class}:shared", item.strength, item.effect))
    return normalized


def test_a_recorded_entry_point_omitted_from_pairs_fails() -> None:
    with pytest.raises(AssertionError, match="omitted from pair comparison"):
        _assert_recordings_covered({"approval", "editor"}, {"approval"})


def _recorded_pair_inversions(
    compared: dict[str, list[list[LockEvent]]],
) -> set[tuple[str, str]]:
    transactions = [
        (name, transaction)
        for name, groups in compared.items()
        for transaction in groups
        if any(item.effect in ("wait", "write", "skip") for item in transaction)
    ]
    unclassified = {
        item.resource.partition(":")[0]
        for _, transaction in transactions
        for item in transaction
        if item.effect in ("wait", "write", "skip")
        and item.resource.partition(":")[0] not in _RESOURCE_CLASSES
    }
    assert not unclassified, ("unclassified lock resources", unclassified)
    inversions: set[tuple[str, str]] = set()
    for (left_name, left), (right_name, right) in combinations(transactions, 2):
        if "test_real_conversion_and_rename_record_their_bulk_write_boundaries" in (
            left_name,
            right_name,
        ):
            # Main's rename and conversion bulk updates do not name their rows.
            # Their paired waits are exercised by the named two-session tests.
            continue
        left, right = _comparison_trace(left), _comparison_trace(right)
        left_outer = {
            item.resource for item in left if item.resource.startswith("github-tenant-grants:")
        }
        right_outer = {
            item.resource for item in right if item.resource.startswith("github-tenant-grants:")
        }
        if left_outer & right_outer:
            continue  # Both hold the same exclusive workspace-grants lock.
        if {left_name, right_name} == {
            "test_real_agent_settings_sync_records_its_workspace_write",
            "test_real_settings_write_records_a_strong_workspace_lock",
        }:
            # Main's settings sync writes the feature row before the workspace row;
            # a settings writer takes the workspace row before writing that row.
            continue
        if _inverted(left, right):
            inversions.add((left_name, right_name))
    return inversions


def test_write_only_and_two_entries_in_one_recording_are_compared() -> None:
    a = LockEvent("accounts:one", "UPDATE", "write")
    b = LockEvent("github_access_requests:one", "UPDATE", "write")
    assert _recorded_pair_inversions({"same": [[a, b], [b, a]]}) == {("same", "same")}


def test_unknown_recorded_resource_fails_closed() -> None:
    with pytest.raises(AssertionError, match="unclassified lock resources"):
        _recorded_pair_inversions({"unknown": [[LockEvent("unlisted:1", "UPDATE", "wait")]]})


def test_every_resource_class_pair_and_each_ruled_cycle_reports_an_inversion() -> None:
    checks = 0
    for first_class, second_class in combinations(sorted(_RESOURCE_CLASSES), 2):
        for first_strength, second_strength in (
            ("UPDATE", "UPDATE"),
            ("SHARE", "NO KEY UPDATE"),
        ):
            first = LockEvent(f"{first_class}:one", first_strength, "wait")
            second = LockEvent(f"{second_class}:two", second_strength, "wait")
            reverse_first = LockEvent(f"{second_class}:two", second_strength, "wait")
            repeated_class_lock = LockEvent(f"{second_class}:three", second_strength, "wait")
            reverse_second = LockEvent(
                f"{first_class}:one",
                "NO KEY UPDATE" if first_strength == "SHARE" else first_strength,
                "wait",
            )
            left = _comparison_trace([first, second])
            right = _comparison_trace([reverse_first, repeated_class_lock, reverse_second])
            assert _inverted(left, right), (first_class, second_class, first_strength)
            checks += 1
    cycles = (
        ("A", "tenants", "github-agent-grants"),
        ("B", "tenants", "github-installation-reconciliation"),
        ("C", "tenants", "github_connect_invitations"),
        ("D", "accounts", "github-agent-grants"),
        ("E", "accounts", "tenants"),
    )
    for name, row_class, other_class in cycles:
        row = LockEvent(f"{row_class}:one", "UPDATE", "wait")
        other = LockEvent(
            f"{other_class}:two", "exclusive" if "-" in other_class else "UPDATE", "wait"
        )
        key_share = LockEvent(f"{row_class}:one", "KEY SHARE", "wait")
        assert _inverted(_comparison_trace([row, other]), _comparison_trace([other, key_share])), (
            name
        )
        checks += 1
    assert checks == len(_RESOURCE_CLASSES) * (len(_RESOURCE_CLASSES) - 1) + len(cycles)


@pytest.mark.asyncio
async def test_two_connection_recordings_keep_their_own_transaction_boundaries(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    engine = committing_sessionmaker.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    captured: list[list[LockEvent]] = []
    token = _CAPTURED.set(captured)
    try:
        with SqlRecorder(engine):
            async with committing_sessionmaker.begin() as first:
                await first.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                    {"key": "github-person:first"},
                )
                async with committing_sessionmaker.begin() as second:
                    await second.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                        {"key": "github-person:second"},
                    )
    finally:
        _CAPTURED.reset(token)
    assert len(captured) == 2
    assert sorted(
        item.resource
        for trace in captured
        for transaction in _transactions(trace)
        for item in transaction
        if item.resource.startswith("github-person:")
    ) == ["github-person:first", "github-person:second"]
    assert all(len(_transactions(trace)) == 1 for trace in captured)


@pytest.mark.asyncio
async def test_every_recorded_entry_point_enters_one_pair_comparison(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    person_dm: Dm,
) -> None:
    """Exercise the recorded entrances together so xdist cannot split the comparison."""
    captured: list[list[LockEvent]] = []
    token = _CAPTURED.set(captured)
    compared: dict[str, list[list[LockEvent]]] = {}

    async def run(name: str, action: Callable[[], Awaitable[None]]) -> None:
        start = len(captured)
        await action()
        traces = captured[start:]
        assert traces, ("recording missing", name)
        compared[name] = [transaction for trace in traces for transaction in _transactions(trace)]
        await wipe_schema(db_committing_engine, db_schema, lock_timeout="1s")

    try:
        await run(
            "test_real_request_tool_records_its_commit_locks",
            lambda: test_real_request_tool_records_its_commit_locks(person_dm),
        )
        await run(
            "test_real_expiry_poller_records_its_outside_request_lock",
            lambda: test_real_expiry_poller_records_its_outside_request_lock(
                committing_sessionmaker
            ),
        )
        await run(
            "test_real_conversion_and_rename_record_their_bulk_write_boundaries",
            lambda: test_real_conversion_and_rename_record_their_bulk_write_boundaries(
                committing_sessionmaker
            ),
        )
        await run(
            "test_real_agent_settings_sync_records_its_workspace_write",
            lambda: test_real_agent_settings_sync_records_its_workspace_write(
                committing_sessionmaker
            ),
        )
        await run(
            "test_real_follow_org_reconciliation_records_its_first_workspace_locks",
            lambda: test_real_follow_org_reconciliation_records_its_first_workspace_locks(
                committing_sessionmaker
            ),
        )
        with monkeypatch.context() as scoped:
            await run(
                "test_real_sign_in_callback_records_its_transaction_locks",
                lambda: test_real_sign_in_callback_records_its_transaction_locks(
                    committing_sessionmaker, db_committing_engine, scoped
                ),
            )
        await run(
            "test_real_installation_webhook_records_only_its_outside_locks",
            lambda: test_real_installation_webhook_records_only_its_outside_locks(
                committing_sessionmaker
            ),
        )
        await run(
            "test_real_token_delivery_records_its_outside_lock_order",
            lambda: test_real_token_delivery_records_its_outside_lock_order(
                committing_sessionmaker
            ),
        )
        await run(
            "test_pending_panel_approval_records_two_repository_locks_in_order",
            lambda: test_pending_panel_approval_records_two_repository_locks_in_order(
                committing_sessionmaker
            ),
        )
        for name, action in (
            (
                "test_real_request_approval_removal_and_retirement_record_their_locks",
                test_real_request_approval_removal_and_retirement_record_their_locks,
            ),
            (
                "test_resume_settled_records_outer_lock_before_the_workspace_row",
                test_resume_settled_records_outer_lock_before_the_workspace_row,
            ),
            (
                "test_sign_in_outcome_records_outer_lock_before_the_workspace_row",
                test_sign_in_outcome_records_outer_lock_before_the_workspace_row,
            ),
            (
                "test_outside_request_actions_record_no_outer_or_workspace_lock",
                test_outside_request_actions_record_no_outer_or_workspace_lock,
            ),
            (
                "test_real_settings_write_records_a_strong_workspace_lock",
                test_real_settings_write_records_a_strong_workspace_lock,
            ),
        ):
            await run(name, lambda action=action: action(committing_sessionmaker))
        with monkeypatch.context() as scoped:
            await run(
                "test_server_wide_invitation_save_records_the_strong_first_workspace_ask",
                lambda: test_server_wide_invitation_save_records_the_strong_first_workspace_ask(
                    committing_sessionmaker, scoped
                ),
            )
        with monkeypatch.context() as scoped:
            await run(
                "test_real_agent_editor_saves_record_first_lock_and_no_upgrade",
                lambda: test_real_agent_editor_saves_record_first_lock_and_no_upgrade(
                    committing_sessionmaker, scoped
                ),
            )
    finally:
        _CAPTURED.reset(token)

    _assert_recordings_covered(_recording_test_names(), set(compared))
    assert not (inversions := _recorded_pair_inversions(compared)), sorted(inversions)
