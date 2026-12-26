"""Tenant retirement: what goes, what accounting keeps, and the upstream cleanup queue."""

from __future__ import annotations

import asyncio
import json
import os
import re
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import anthropic
import httpx
import pytest
import structlog
from daimon.core import erasure, tenant_retirement
from daimon.core._models import (
    Account,
    AccountGitHubLink,
    AccountingOutbox,
    AgentMemoryStore,
    Base,
    CliPrincipal,
    ErasureWork,
    GitHubUserLink,
    PlatformPrincipal,
    SessionSettleState,
    SlackBotToken,
    SlackUserToken,
    SupportEscalation,
    Tenant,
    TenantConfig,
    TenantLedger,
    TenantRetirement,
    ThreadSession,
    UsageEvent,
    UsageObservation,
    UserSkill,
)
from daimon.core.config import Settings, load_settings
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.db_transient import sqlstate
from daimon.core.defaults.provisioning import (
    archive_tenant,
    provision_tenant,
    teardown_slack_install,
)
from daimon.core.errors import SettlePending, StoreError
from daimon.core.stores import (
    erasure_work,
    github_links,
    slack_bot_tokens,
    support_escalation,
    tenant_ledger,
    tenants,
)
from daimon.core.stores import tenant_retirement as store
from daimon.core.stores.domain import AccountRow, TenantRow
from daimon.core.stores.tenants import get_tenant
from daimon.testing.db import limit_retirement_phase_tables
from daimon.testing.factories import (
    make_account,
    make_agent_memory_store,
    make_cli_principal,
    make_erasure_receiver,
    make_platform_principal,
    make_slack_user_token,
    make_support_escalation,
    make_tenant,
    make_thread_session,
    make_usage_event,
)
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.ids import ResourceRef
from mux.contracts.usage import UsageObservation as Observation
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    not_found_response,
)
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from mux.testing.drivers.gemini.fake import FakeTransport
from pydantic import SecretStr
from sqlalchemy import Numeric, delete, event, func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .conftest import wait_for_origin_lock

# Tenant tables with a money column that are purged anyway, and why.
PURGED_DESPITE_MONEY = {
    "spend_allowances": "spending limits are configuration, not a record of spend",
    "channel_budgets": "a channel's budget is configuration",
    "tenant_user_caps": "a person's cap is configuration and names the person",
    "long_job_policy": "a job's spending limit is configuration",
    "mcp_tokens": "a token's spending limit is configuration",
    "workflows": "a workflow's spending limit is configuration",
    "workflow_runs": "a run's budget and cost are shown to people; usage_events bill it",
    "workflow_steps": "a step's cost is shown to people; usage_events bill it",
    "workflow_attempts": "an attempt's cost is shown to people; usage_events bill it",
    "web_invites": "an invite's credit is granted as a ledger row",
    "web_messages": "a message's cost is shown to people; usage_events bill it",
    "long_job": "a job's cost is shown to people; usage_events bill it",
    "agent_chat_conversation": "a conversation's cost is shown to people; usage_events bill it",
    "github_asks": "an ask's cost is shown to people; usage_events and the ledger bill it",
    "github_ask_runs": "a run's cost is shown to people; usage_events and the ledger bill it",
    "turn_outcomes": "turn diagnostics; usage_events bill the turn",
    "eval_runs": "a run's cap is configuration; usage_events bill its spend",
    "eval_suite_version_cases": "a case's scoring weight, not an amount of money",
    "selfhosted_setups": "the setup's infrastructure cost and deadline are configuration; usage_events bill the spend",
    "selfhosted_models": "a model's prices are the harness's listing; usage_events bill the spend",
}
_MONEY = ("_usd", "_tokens")
_PERSON = ("account_id", "platform_user_id", "session_id", "thread_id", "user_id")


def test_every_tenant_table_is_purged_or_kept_for_accounting() -> None:
    scoped = {t.name for t in store.tenant_tables()}
    assert len(scoped) > 100, f"the metadata scan found too few tenant tables: {len(scoped)}"
    assert set(store.KEEP_FOR_ACCOUNTING) <= scoped, "every kept table is tenant-scoped"
    for table in Base.metadata.sorted_tables:
        if table.name not in scoped or table.name in store.KEEP_FOR_ACCOUNTING:
            continue
        money = [c.name for c in table.c if c.name.endswith(_MONEY) or isinstance(c.type, Numeric)]
        assert not money or table.name in PURGED_DESPITE_MONEY, (
            f"{table.name} holds {money}: keep it for accounting or say why it is purged"
        )


def test_kept_tables_list_every_person_column() -> None:
    tables = Base.metadata.tables
    for name in store.KEEP_FOR_ACCOUNTING:
        person = {c.name for c in tables[name].c if c.name.endswith(_PERSON)}
        listed = set(store.PERSON_COLUMNS.get(name, ()))
        assert person <= listed, f"{name} keeps person identifiers {person - listed}"
        assert listed <= set(tables[name].c.keys()), f"{name} lists missing columns"


async def _seed(
    db_session: AsyncSession,
    sm: async_sessionmaker[AsyncSession],
    workspace: str,
    *,
    account_id: uuid.UUID | None = None,
) -> uuid.UUID:
    result = await provision_tenant(sm, platform="discord", workspace_id=workspace)
    row = await get_tenant(db_session, result.tenant_id)
    assert row is not None, "provisioning creates the tenant"
    account = await make_account(db_session, tenant=row, id=account_id)
    await make_thread_session(db_session, tenant=row, account=account, ma_session_id="sesn_a")
    await make_usage_event(db_session, tenant=row, managed_session_id="sesn_a")
    await make_agent_memory_store(db_session, tenant=row, memory_store_id="memstore_a")
    await db_session.flush()
    return result.tenant_id


async def test_retirement_keeps_the_balance_and_the_spent_trial(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "retired-guild")
    account_id = await db_session.scalar(select(Account.id).where(Account.tenant_id == tenant_id))
    await make_support_escalation(db_session, tenant_id=tenant_id, account_id=account_id)
    await db_session.execute(
        update(SupportEscalation).values(
            ma_session_id="sesn_a", settled_by="U2", settled_by_account_id=account_id
        )
    )
    spent = await support_escalation.default_spent(
        db_session, tenant_id=tenant_id, platform_user_id="U1"
    )
    balance = await tenant_ledger.get_balance(db_session, tenant_id=tenant_id)
    ledger_rows = await db_session.scalar(select(func.count()).select_from(TenantLedger))

    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id, doors=()), (
        "the tenant exists"
    )

    tenant = await db_session.get(Tenant, tenant_id, populate_existing=True)
    assert tenant is not None and tenant.retired_at is not None, "the tenants row stays, retired"
    for model in (Account, ThreadSession, AgentMemoryStore):
        left = await db_session.scalar(
            select(func.count()).select_from(model).where(model.tenant_id == tenant_id)
        )
        assert left == 0, f"{model.__tablename__} rows go with retirement"
    usage = (await db_session.scalars(select(UsageEvent))).one()
    assert usage.platform_user_id is None, "kept usage no longer names the person"
    assert usage.managed_session_id.startswith("retired:"), "nor the conversation"
    support = (await db_session.scalars(select(SupportEscalation))).one()
    person = (support.account_id, support.ma_session_id, support.settled_by, support.note)
    assert person == (None, None, None, ""), "the spent support credit stays without the person"
    assert support.settled_by_account_id is None, "nor who settled it"
    assert support.platform_user_id == support_escalation.retired_user("U1"), "only a pseudonym"
    assert await tenant_ledger.get_balance(db_session, tenant_id=tenant_id) == balance, (
        "the balance survives retirement"
    )
    work = await store.get_work(db_session, tenant_id=tenant_id)
    assert work is not None and work["sessions"] == ["sesn_a"], "the session is queued upstream"
    assert work["memory_stores"] == ["memstore_a"], "the memory store is queued upstream"
    assert str(account_id) in work["named_vaults"], "the account's MCP vaults are queued"
    assert work["hosts"] == ["notebooks", "reports"], "both hosts are queued"
    assert work["agents"] == work["environments"] == [store.TAGGED], (
        "the tenant's stamped agents and environments are queued"
    )

    await provision_tenant(db_session_factory, platform="discord", workspace_id="retired-guild")

    db_session.expire_all()
    assert await db_session.scalar(select(func.count()).select_from(TenantLedger)) == ledger_rows, (
        "a reinstall grants no second trial"
    )
    assert await tenant_ledger.get_balance(db_session, tenant_id=tenant_id) == balance
    assert spent and spent == await support_escalation.default_spent(
        db_session, tenant_id=tenant_id, platform_user_id="U1"
    ), "a reinstall gives no one fresh support credits"
    assert await support_escalation.delete_support_escalations_for_platform_user(
        db_session, tenant_id=tenant_id, platform_user_id="U1"
    ), "erasing the person still finds their kept requests"
    tenant = await db_session.get(Tenant, tenant_id, populate_existing=True)
    assert tenant is not None and tenant.retired_at is None, "a reinstall ends the retirement"
    assert await store.get_work(db_session, tenant_id=tenant_id) is None, (
        "a reinstall drops the provider cleanup queue"
    )


async def test_upstream_cleanup_keeps_what_failed_until_a_retry(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = uuid.uuid4()
    db_session.add(
        TenantRetirement(
            tenant_id=tenant_id,
            pending={"sessions": ["s1", "s2"], "skills": ["sk1"], "hosts": ["reports"]},
        )
    )
    await db_session.flush()
    deleted: list[str] = []
    failing = {"s2"}

    def deleter(kind: str) -> Callable[[str], Awaitable[None]]:
        async def delete(item: str) -> None:
            if item in failing:
                raise httpx.ConnectError("down")
            deleted.append(f"{kind}:{item}")

        return delete

    deleters = {kind: deleter(kind) for kind in store.PENDING_KINDS}
    done = await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=deleters
    )
    assert not done, "a failed delete keeps the work"
    work = await store.get_work(db_session, tenant_id=tenant_id) or {}
    assert {k: v for k, v in work.items() if v} == {"sessions": ["s2"]}, (
        "only the failed session is left"
    )

    failing.clear()
    assert await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=deleters
    ), "the retry finishes"
    assert await store.get_work(db_session, tenant_id=tenant_id) is None, "the work row goes"
    assert deleted.count("sessions:s1") == 1, "a finished item is not deleted twice"


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    return load_settings(_env_file=None)


@pytest.mark.parametrize("status", [200, 404])
async def test_host_cleanup_calls_the_tenant_admin_route(status: int, settings: Settings) -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(status, json={"deleted": 1})

    settings = settings.model_copy(
        update={
            "report_host": settings.report_host.model_copy(
                update={"host_url": "https://reports.example", "admin_secret": SecretStr("r")}
            ),
            "notebook": settings.notebook.model_copy(
                update={"host_url": "https://notebooks.example", "admin_secret": SecretStr("n")}
            ),
        }
    )
    tenant_id = uuid.uuid4()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        delete = tenant_retirement.deleters(
            client=anthropic.AsyncAnthropic(api_key="sk-test"),
            settings=settings,
            http=http,
            tenant_id=tenant_id,
        )["hosts"]
        await delete("reports")
        await delete("notebooks")
    assert [(r.method, str(r.url)) for r in calls] == [
        ("DELETE", f"https://reports.example/admin/tenants/{tenant_id}/reports"),
        ("DELETE", f"https://notebooks.example/admin/tenants/{tenant_id}/notebooks"),
    ], "each host's tenant route is called; a 404 counts as done"
    assert calls[0].headers["Authorization"] == "Bearer r", "the admin secret authorizes it"


async def test_a_session_left_in_the_previous_workspace_is_deleted_there(
    settings: Settings,
) -> None:
    """After a deployment moves Anthropic workspaces, a 404 from the current key
    is retried with the previous workspace's; only a 404 from both is done."""
    asked: dict[str, list[str]] = {"current": [], "previous": []}

    def workspace(name: str, holds: set[str]) -> anthropic.AsyncAnthropic:
        def delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
            asked[name].append(match.group(1))
            if match.group(1) not in holds:
                return not_found_response("no such session")
            return httpx.Response(200, json={"id": match.group(1), "type": "session_deleted"})

        router = MARouter()
        router.add("DELETE", r"/v1/sessions/([^/]+)", delete)
        return build_fake_anthropic(router.dispatch)

    async with httpx.AsyncClient() as http:
        delete = tenant_retirement.deleters(
            workspace("current", set()),
            settings,
            http,
            uuid.uuid4(),
            legacy_anthropic=workspace("previous", {"sesn_old"}),
        )["sessions"]
        await delete("sesn_old")
        with pytest.raises(anthropic.NotFoundError):
            await delete("sesn_gone")
    assert asked == {
        "current": ["sesn_old", "sesn_gone"],
        "previous": ["sesn_old", "sesn_gone"],
    }, "each session is asked of the current workspace first, then the previous one"


async def test_purge_leaves_no_row_in_any_purged_table(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "purged-guild")
    visited: list[str] = []
    real_batch = store.purge_batch

    async def record_batch(session: AsyncSession, **kwargs: Any) -> int | None:
        visited.append(kwargs["table"].name)
        return await real_batch(session, **kwargs)

    monkeypatch.setattr(store, "purge_batch", record_batch)
    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id, doors=())
    expected = [
        table.name
        for table in store.tenant_tables()
        if table.name not in store.KEEP_FOR_ACCOUNTING and table.name != "security_audit_events"
    ]
    assert visited == expected, "the full retirement visits every purge table in dependency order"
    for table in store.tenant_tables():
        if table.name in store.KEEP_FOR_ACCOUNTING:
            continue
        left = await db_session.scalar(
            select(func.count()).select_from(table).where(table.c.tenant_id == tenant_id)
        )
        assert left == 0, f"{table.name} keeps rows of a retired tenant"
    assert Decimal(0) <= await tenant_ledger.get_balance(db_session, tenant_id=tenant_id)


async def _slack_world(db_session: AsyncSession) -> tuple[TenantRow, TenantRow]:
    """Two Slack workspaces; A's user and a stranger hold tokens in A's team, B has its own."""
    a = await make_tenant(db_session, platform="slack", workspace_id="T_A")
    b = await make_tenant(db_session, platform="slack", workspace_id="T_B")
    await make_platform_principal(db_session, platform="slack", external_id="U_A", tenant=a)
    await make_platform_principal(db_session, platform="slack", external_id="U_B", tenant=b)
    await make_slack_user_token(db_session, team_id="T_A", slack_user_id="U_A")
    await make_slack_user_token(db_session, team_id="T_A", slack_user_id="U_STRANGER")
    await make_slack_user_token(db_session, team_id="T_B", slack_user_id="U_B")
    for team in ("T_A", "T_B"):
        await slack_bot_tokens.upsert_slack_bot_token(
            db_session, team_id=team, encrypted_token=b"bot"
        )
    await db_session.flush()
    return a, b


async def _slack_tokens(db_session: AsyncSession) -> tuple[set[tuple[str, str]], set[str]]:
    db_session.expire_all()
    users = {
        (r.team_id, r.slack_user_id) for r in (await db_session.scalars(select(SlackUserToken)))
    }
    bots = {r.team_id for r in (await db_session.scalars(select(SlackBotToken)))}
    return users, bots


@pytest.mark.parametrize("how", ["retire", "delete"])
async def test_slack_tokens_go_only_for_the_leaving_workspace(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], how: str
) -> None:
    a, _b = await _slack_world(db_session)

    if how == "retire":
        assert await tenant_retirement.retire(db_session_factory, tenant_id=a.id, doors=()), (
            "the tenant exists"
        )
    else:
        await tenants.delete_tenant(db_session, tenant_id=a.id, doors=())

    users, bots = await _slack_tokens(db_session)
    assert ("T_A", "U_A") not in users, "the leaving tenant's own user token goes"
    assert "T_A" not in bots, "the leaving tenant's bot token goes"
    assert ("T_B", "U_B") in users, "another workspace's user token stays"
    assert "T_B" in bots, "another workspace's bot token stays"
    assert ("T_A", "U_STRANGER") in users, "a token for someone this tenant never knew stays"


async def _archive(db_session: AsyncSession, tenant_id: uuid.UUID, at: datetime) -> None:
    await db_session.execute(update(Tenant).where(Tenant.id == tenant_id).values(archived_at=at))
    await db_session.flush()


async def test_retirement_is_batched_and_resumes_after_an_interruption(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as session:
        tenant_id = await _seed(session, sm, "1", account_id=account_id)
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        account = await session.get(Account, account_id)
        assert account is not None
        principal = await make_platform_principal(
            session,
            tenant=tenant,
            platform=tenant.platform,
            external_id="user-1",
            account=AccountRow.model_validate(account),
        )

    monkeypatch.setattr(tenant_retirement, "PURGE_BATCH", 2)
    real = store.purge_batch
    committed_principal_batch = False

    async def interrupt_after_removal(session: AsyncSession, **kwargs: Any) -> int | None:
        nonlocal committed_principal_batch
        if committed_principal_batch:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm() as observer:
                assert await observer.scalar(text("SELECT pg_backend_pid()")) != pid
                assert await observer.get(PlatformPrincipal, principal.id) is None
                assert await observer.get(Account, account_id) is not None
            raise RuntimeError("interrupted")
        removed = await real(session, **kwargs)
        if kwargs["table"] is PlatformPrincipal.__table__ and removed:
            committed_principal_batch = True
        return removed

    with monkeypatch.context() as patch:
        patch.setattr(store, "purge_batch", interrupt_after_removal)
        with pytest.raises(RuntimeError, match="^interrupted$"):
            await tenant_retirement.retire(
                sm, tenant_id=tenant_id, doors=(make_erasure_receiver(),)
            )

    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm() as observer:
        row = await get_tenant(observer, tenant_id)
        assert row is not None and row.archived_at is not None and row.retired_at is None
        queued = await store.get_work(observer, tenant_id=tenant_id)
        assert queued is not None and queued["sessions"] == ["sesn_a"]
        assert await erasure_work.get_pending(observer, request_id=request_id) == "live"
        assert await erasure_work.pending_ids(observer) == ()

    assert await tenant_retirement.retire(sm, tenant_id=tenant_id, doors=()), (
        "it resumes without declarations"
    )
    async with sm() as observer:
        for table in store.purge_tables():
            left = await observer.scalar(
                select(func.count()).select_from(table).where(table.c.tenant_id == tenant_id)
            )
            assert left == 0, f"{table.name} is empty after the resumed retirement"
        row = await get_tenant(observer, tenant_id)
        assert row is not None and row.retired_at is not None
        queued = await store.get_work(observer, tenant_id=tenant_id)
        assert queued is not None and queued["sessions"] == ["sesn_a"]
        assert await erasure_work.pending_ids(observer) == (request_id,), (
            "the original request becomes eligible"
        )


async def test_the_sweep_waits_for_a_pending_settle(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Usage still waiting to settle defers retirement; once settled, the next sweep retires."""
    tenant_id = await _seed(db_session, db_session_factory, "1", account_id=uuid.UUID(int=1))
    old = datetime(2020, 1, 1, tzinfo=UTC)
    await _archive(db_session, tenant_id, old)
    db_session.add(SessionSettleState(managed_session_id="sesn_a", settle_requested_at=old))
    await db_session.commit()  # The deferral rolls its own transaction back, not the seed.
    cutoff = datetime(2021, 1, 1, tzinfo=UTC)
    accounts = select(func.count()).select_from(Account).where(Account.tenant_id == tenant_id)
    before = await db_session.scalar(accounts)

    with structlog.testing.capture_logs() as logs:
        assert not await tenant_retirement.retire(
            db_session_factory,
            tenant_id=tenant_id,
            doors=(make_erasure_receiver(),),
            archived_before=cutoff,
        ), "a pending settle defers retirement"
    assert [e["event"] for e in logs] == ["tenant_retirement.deferred"], "the deferral is logged"
    db_session.expire_all()
    assert await db_session.scalar(accounts) == before, "nothing is purged"
    assert await db_session.scalar(select(func.count()).select_from(ErasureWork)) == 0
    target = await get_tenant(db_session, tenant_id)
    assert target is not None and (target.archived_at, target.retired_at) == (old, None)

    await db_session.execute(update(SessionSettleState).values(settle_requested_at=None))
    await db_session.flush()
    assert await tenant_retirement.retire(
        db_session_factory,
        tenant_id=tenant_id,
        doors=(make_erasure_receiver(),),
        archived_before=cutoff,
    ), "settled usage no longer defers it"
    assert await erasure_work.pending_ids(db_session) == (
        uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
    ), "the account removed after settlement has the exact pending request"


async def test_a_reinstall_during_retirement_stops_the_purge(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as session:
        tenant_id = await _seed(session, sm, "1", account_id=account_id)
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        account = await session.get(Account, account_id)
        assert account is not None
        principal = await make_platform_principal(
            session,
            platform=tenant.platform,
            external_id="user-1",
            tenant=tenant,
            account=AccountRow.model_validate(account),
        )

    real = store.purge_batch
    principal_committed = asyncio.Event()
    release = asyncio.Event()
    retirement_pid: int | None = None
    principal_removed = False

    async def pause_after_principal_commit(session: AsyncSession, **kwargs: Any) -> int | None:
        nonlocal principal_removed, retirement_pid
        if principal_removed and not principal_committed.is_set():
            retirement_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            principal_committed.set()
            await release.wait()
        removed = await real(session, **kwargs)
        if kwargs["table"] is PlatformPrincipal.__table__ and removed:
            principal_removed = True
        return removed

    monkeypatch.setattr(store, "purge_batch", pause_after_principal_commit)
    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        retiring = tasks.create_task(
            tenant_retirement.retire(sm, tenant_id=tenant_id, doors=(make_erasure_receiver(),))
        )
        await principal_committed.wait()
        async with sm() as observer:
            assert await observer.scalar(text("SELECT pg_backend_pid()")) != retirement_pid
            assert await observer.get(PlatformPrincipal, principal.id) is None
        provisioned = await provision_tenant(sm, platform="discord", workspace_id="1")
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != retirement_pid
            restored = await get_tenant(writer, provisioned.tenant_id)
            assert restored is not None
            replacement = await make_account(writer, id=uuid.UUID(int=2), tenant=restored)
        release.set()

    assert retiring.result() is False, "reinstall stops the earlier generation"
    async with sm() as observer:
        target = await get_tenant(observer, tenant_id)
        assert target is not None and target.retired_at is None
        assert await observer.get(Account, replacement.id) is not None
        assert await store.get_work(observer, tenant_id=tenant_id) is None
        assert (
            await erasure_work.get_pending(
                observer,
                request_id=uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )
            == "live"
        ), "the still-live account keeps its original work without authorizing delivery"


def _skill(tenant_id: uuid.UUID, name: str, anthropic_id: str | None) -> UserSkill:
    return UserSkill(
        tenant_id=tenant_id,
        principal_id=uuid.uuid4(),
        agent_name="agent",
        name=name,
        source_repo_url="",
        content_hash="h",
        anthropic_id=anthropic_id,
    )


async def test_a_null_id_in_another_tenant_does_not_hide_owned_ids(
    db_session: AsyncSession,
) -> None:
    a = await make_tenant(db_session, platform="discord", workspace_id="owner-guild")
    b = await make_tenant(db_session, platform="discord", workspace_id="other-guild")
    db_session.add_all(
        [
            _skill(a.id, "mine", "skill_mine"),
            _skill(a.id, "shared", "skill_shared"),
            _skill(b.id, "shared", "skill_shared"),
            _skill(b.id, "unsynced", None),
        ]
    )
    await db_session.flush()
    found = await store.collect_upstream(db_session, tenant_id=a.id)
    assert found["skills"] == ["skill_mine"], (
        "an owned skill is queued despite a NULL id elsewhere; a shared one is not"
    )


def _recording(deleted: list[str]) -> dict[str, tenant_retirement.Deleter]:
    def deleter(kind: str) -> tenant_retirement.Deleter:
        async def delete(item: str) -> None:
            deleted.append(f"{kind}:{item}")

        return delete

    return {kind: deleter(kind) for kind in store.PENDING_KINDS}


@pytest.mark.parametrize("how", ["provision", "restore"])
async def test_a_reinstall_before_cleanup_deletes_nothing_upstream(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], how: str
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "returning-guild")
    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id, doors=())
    assert await store.get_work(db_session, tenant_id=tenant_id), "retirement queued work"

    if how == "provision":
        await provision_tenant(
            db_session_factory, platform="discord", workspace_id="returning-guild"
        )
    else:
        await tenants.set_provision_status(
            db_session_factory, tenant_id=tenant_id, clear_archive=True
        )

    deleted: list[str] = []
    assert await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=_recording(deleted)
    ), "nothing is left to clean"
    assert deleted == [], f"a reinstalled tenant's provider resources stay: {deleted}"


@pytest.fixture
def own_connections(db_engine: AsyncEngine, db_clean: None) -> async_sessionmaker[AsyncSession]:
    """Sessions on their own connections, so row locks really block one another."""
    return async_sessionmaker(bind=db_engine, expire_on_commit=False)


async def test_a_reinstall_waits_for_the_running_delete_then_stops_the_rest(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    tenant_id = (
        await provision_tenant(sm, platform="discord", workspace_id="racing-guild")
    ).tenant_id
    async with sm() as session, session.begin():
        await session.execute(
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(archived_at=func.now(), retired_at=func.now())
        )
        session.add(TenantRetirement(tenant_id=tenant_id, pending={"sessions": ["s1", "s2"]}))

    deleted: list[str] = []
    reinstall: list[asyncio.Task[Any]] = []
    lock_item = store.lock_item
    provider_pid: int | None = None

    async def lock_after_the_reinstall(
        session: AsyncSession,
        *,
        tenant_id: uuid.UUID,
        kind: str,
        item: str,
        batch: store.ProviderBatch,
    ) -> bool:
        # Postgres does not promise a waiting writer the row before a new reader, so the
        # next item asks for its lock only once the reinstall has taken its turn.
        nonlocal provider_pid
        if reinstall:
            await reinstall[0]
        provider_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        return await lock_item(session, tenant_id=tenant_id, kind=kind, item=item, batch=batch)

    monkeypatch.setattr(store, "lock_item", lock_after_the_reinstall)

    async with db_committing_engine.connect() as reinstalling:
        pid = await reinstalling.scalar(select(func.pg_backend_pid()))
        await reinstalling.commit()
        assert pid is not None
        reinstall_sm = async_sessionmaker(bind=reinstalling, expire_on_commit=False)

        async def delete(item: str) -> None:
            if not reinstall:
                reinstall.append(
                    asyncio.create_task(
                        provision_tenant(
                            reinstall_sm, platform="discord", workspace_id="racing-guild"
                        )
                    )
                )
                assert provider_pid is not None and provider_pid != pid
                await wait_for_origin_lock(sm, blocker=provider_pid, waiter=pid)
                assert not reinstall[0].done(), "the reinstall waits for the running delete"
            deleted.append(item)

        deleters = {kind: delete for kind in store.PENDING_KINDS}
        assert await tenant_retirement.clean_upstream(sm, tenant_id=tenant_id, deleters=deleters)
    assert deleted == ["s1"], f"only the delete already running finishes: {deleted}"
    async with sm() as session:
        assert await store.get_work(session, tenant_id=tenant_id) is None, "the queue is dropped"
        tenant = await session.get(Tenant, tenant_id)
        assert tenant is not None and tenant.retired_at is None, "the tenant is back"


async def test_only_provider_sessions_are_queued(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "billing-guild")
    tenant = await get_tenant(db_session, tenant_id)
    assert tenant is not None
    for synthetic in ("classifier", "thread-naming", "gemini"):
        await make_usage_event(
            db_session, tenant=tenant, managed_session_id=f"{synthetic}:{uuid.uuid4()}"
        )
    await db_session.flush()
    found = await store.collect_upstream(db_session, tenant_id=tenant_id)
    assert found["sessions"] == ["sesn_a"], (
        f"synthetic billing ids are not queued: {found['sessions']}"
    )


def _status(code: int) -> Exception:
    request = httpx.Request("DELETE", "https://api.example/v1/x")
    response = httpx.Response(code, request=request)
    if code == 422:
        return httpx.HTTPStatusError("bad", request=request, response=response)
    return anthropic.APIStatusError("bad", response=response, body=None)


async def test_a_permanent_client_error_is_dropped_and_a_broken_kind_is_isolated(
    own_connections: async_sessionmaker[AsyncSession],
) -> None:
    """On their own connections: the failed item's rollback must not reach the seed."""
    sm = own_connections
    tenant_id = uuid.uuid4()
    async with sm() as session, session.begin():
        session.add(
            TenantRetirement(
                tenant_id=tenant_id,
                pending={
                    "sessions": ["bad_request", "unprocessable", "rate_limited"],
                    "memory_stores": ["boom"],
                    "hosts": ["reports"],
                },
            )
        )
    errors = {
        "bad_request": _status(400),
        "rate_limited": _status(429),
        "unprocessable": _status(422),
    }
    deleted: list[str] = []

    async def delete(item: str) -> None:
        if item == "boom":
            raise RuntimeError("unexpected")
        if item in errors:
            raise errors[item]
        deleted.append(item)

    with structlog.testing.capture_logs() as logs:
        await tenant_retirement.clean_upstream(
            sm,
            tenant_id=tenant_id,
            deleters=dict.fromkeys(store.PENDING_KINDS, delete),
        )
    async with sm() as session:
        work = await store.get_work(session, tenant_id=tenant_id) or {}
    assert work["sessions"] == ["rate_limited"], "a rate limit is retried; 400 and 422 are dropped"
    assert work["memory_stores"] == ["boom"], "an unexpected failure keeps its item"
    assert deleted == ["reports"], "a kind that blew up does not stop the next kind"
    dropped = [e for e in logs if e["event"] == "tenant_retirement.upstream_dropped"]
    assert len(dropped) == 2, f"each dropped item is logged once: {dropped}"
    assert any(e["event"] == "tenant_retirement.kind_failed" for e in logs), (
        "the broken kind is logged"
    )


@pytest.mark.parametrize("point", ["limit", "stopped", "tail", "status"])
async def test_provider_queue_exit_failure_stops_the_pass(
    own_connections: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    point: str,
) -> None:
    sm = own_connections
    tenant_id = uuid.uuid4()
    items = ["s1", "s2"] if point in ("stopped", "status") else ["s1"]
    async with sm.begin() as writer:
        writer.add(
            TenantRetirement(
                tenant_id=tenant_id,
                pending={"sessions": items, "hosts": ["reports"]},
            )
        )

    calls: list[str] = []
    removals: list[set[str]] = []
    reads: list[uuid.UUID] = []
    failure = OSError("queue transaction exit")
    lock_item = store.lock_item
    remove_done = store.remove_done
    get_work = store.get_work

    async def delete(item: str) -> None:
        calls.append(item)

    async def lock(session: AsyncSession, **kwargs: Any) -> bool:
        if kwargs["item"] == "s2":
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm.begin() as writer:
                assert pid != await writer.scalar(text("SELECT pg_backend_pid()"))
                await remove_done(
                    writer,
                    tenant_id=tenant_id,
                    kind="sessions",
                    done={"s2"},
                    batch=kwargs["batch"],
                )
        return await lock_item(session, **kwargs)

    def reject_commit(_session: object) -> None:
        raise failure

    def fail_close(session: AsyncSession) -> None:
        close = session.close

        async def close_then_fail() -> None:
            await close()
            raise failure

        monkeypatch.setattr(session, "close", close_then_fail)

    async def remove(session: AsyncSession, **kwargs: Any) -> bool:
        if kwargs["kind"] == "sessions":
            removals.append(set(kwargs["done"]))
        removed = await remove_done(session, **kwargs)
        if kwargs["kind"] == "sessions" and len(removals) == 1:
            if point == "stopped":
                fail_close(session)
            elif point != "status":
                await session.flush()
                event.listen(session.sync_session, "before_commit", reject_commit)
        return removed

    async def read(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, list[str]] | None:
        reads.append(tenant_id)
        pending = await get_work(session, tenant_id=tenant_id)
        if point == "status" and len(reads) == 1:
            fail_close(session)
        return pending

    monkeypatch.setattr(tenant_retirement, "_REMOVE_BATCH", 1 if point == "limit" else 50)
    monkeypatch.setattr(store, "lock_item", lock)
    monkeypatch.setattr(store, "remove_done", remove)
    monkeypatch.setattr(store, "get_work", read)
    caught = None
    try:
        await tenant_retirement.clean_upstream(
            sm, tenant_id=tenant_id, deleters=dict.fromkeys(store.PENDING_KINDS, delete)
        )
    except OSError as error:
        caught = error

    assert removals == [{"s1"}], "one queue removal attempt per completed set"
    assert reads == ([tenant_id] if point == "status" else []), "no repeated status read"
    assert caught is failure
    assert calls == ["s1"]
    async with sm() as reader:
        queue = await reader.get(TenantRetirement, tenant_id)
        assert queue is not None
        remaining: list[str] = [] if point in ("stopped", "status") else ["s1"]
        assert queue.pending == {"sessions": remaining, "hosts": ["reports"]}
        assert (queue.tries, queue.failures, queue.next_attempt_at) == ({}, 0, None)


async def test_a_stuck_item_is_passed_over_and_given_up_after_its_tries(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = uuid.uuid4()
    db_session.add(TenantRetirement(tenant_id=tenant_id, pending={"sessions": ["stuck", "ok"]}))
    await db_session.flush()
    deleted: list[str] = []

    async def delete(item: str) -> None:
        if item == "stuck":
            raise _status(409)
        deleted.append(item)

    deleters: dict[str, tenant_retirement.Deleter] = dict.fromkeys(store.PENDING_KINDS, delete)
    monkeypatch.setattr(store, "ITEM_TRIES", 2)
    assert not await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=deleters
    ), "the stuck item stays for a retry"
    assert deleted == ["ok"], "the next item is not blocked"
    assert await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=deleters
    ), "the stuck item is given up after its tries"


async def test_review_cleanup_missing_key_uses_a_counted_error(
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(DEFAULT_KEY_ENV["gemini"], "sample-key")
    monkeypatch.delenv(DEFAULT_KEY_ENV["gemini"], raising=False)
    assert DEFAULT_KEY_ENV["gemini"] not in os.environ
    async with ScriptedTransport(router=MARouter()).client() as client, httpx.AsyncClient() as http:
        delete = tenant_retirement.deleters(client, settings, http, uuid.uuid4())
        with pytest.raises(ProviderError) as caught:
            await delete["github_review_resources"](
                json.dumps({"environment": "review-env", "run": None})
            )
    assert caught.value.category == "upstream"
    assert not tenant_retirement._provider_wide(caught.value)


async def test_unconfirmed_review_cleanup_counts_tries_and_continues(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Unconfirmed(FakeTransport):
        async def delete_environment(self, environment_id: str) -> None:
            if environment_id == "bad":
                raise ProviderError("upstream", retryable=True)
            await super().delete_environment(environment_id)

    tenant_id = uuid.uuid4()
    bad = json.dumps({"environment": "bad", "run": None})
    good = json.dumps({"environment": "good", "run": None})
    db_session.add(
        TenantRetirement(tenant_id=tenant_id, pending={"github_review_resources": [bad, good]})
    )
    await db_session.flush()
    review = Unconfirmed()
    review.environment_files["good"] = {}
    monkeypatch.setattr(store, "ITEM_TRIES", 2)
    async with ScriptedTransport(router=MARouter()).client() as client, httpx.AsyncClient() as http:
        deleters = tenant_retirement.deleters(
            client, settings, http, tenant_id, review_transport=review, review_poll_s=0.001
        )
        assert not await tenant_retirement.clean_upstream(
            db_session_factory, tenant_id=tenant_id, deleters=deleters
        )
        async with db_session_factory() as session:
            row = await session.get(TenantRetirement, tenant_id)
            assert row is not None
            assert row.pending == {"github_review_resources": [bad]}
            assert row.tries == {f"github_review_resources:{bad}": 1}
        assert await tenant_retirement.clean_upstream(
            db_session_factory, tenant_id=tenant_id, deleters=deleters
        )


async def test_the_backoff_doubles_to_its_cap_and_progress_elsewhere_keeps_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = uuid.uuid4()
    row = TenantRetirement(tenant_id=tenant_id, pending={"sessions": ["stuck"], "skills": ["sk"]})
    db_session.add(row)
    await db_session.flush()
    now = datetime.now(UTC)
    delays: list[timedelta | None] = []
    for _ in range(10):
        await store.defer(db_session, tenant_id=tenant_id, now=now)
        delays.append(row.next_attempt_at and row.next_attempt_at - now)
    minute = timedelta(minutes=1)
    assert delays[:3] == [minute, 2 * minute, 4 * minute], "the wait doubles"
    assert delays[-1] == store.RETRY_MAX, "up to its cap"
    due = {t for t, _ in await store.list_work(db_session, now=now + store.RETRY_MAX)}
    assert tenant_id in due, "due after its wait"
    assert tenant_id not in {t for t, _ in await store.list_work(db_session, now=now)}, "not before"

    async def delete(item: str) -> None:
        if item == "stuck":
            raise _status(409)

    await tenant_retirement.clean_upstream(
        db_session_factory, tenant_id=tenant_id, deleters=dict.fromkeys(store.PENDING_KINDS, delete)
    )
    await db_session.refresh(row)
    assert row.pending["skills"] == [] and row.failures == 11, (
        "another kind's progress does not reset the failing kind's backoff"
    )


@pytest.mark.parametrize("recording_fails", [False, True])
async def test_retiring_at_once_refuses_settling_usage_unless_forced(
    own_connections: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    recording_fails: bool,
) -> None:
    sm = own_connections
    tenant_id = (await provision_tenant(sm, platform="discord", workspace_id="1")).tenant_id
    async with sm() as session, session.begin():
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
        await make_usage_event(session, tenant=tenant, managed_session_id="sesn_now")
        session.add(
            SessionSettleState(managed_session_id="sesn_now", settle_requested_at=datetime.now(UTC))
        )
    with pytest.raises(SettlePending):
        await tenant_retirement.retire(sm, tenant_id=tenant_id, doors=(make_erasure_receiver(),))
    async with sm() as session:
        tenant = await get_tenant(session, tenant_id)
        assert await erasure_work.for_account(session, account_id=uuid.UUID(int=1)) == ()
    assert tenant is not None and tenant.archived_at is None, "a refused retirement changes nothing"
    if recording_fails:

        async def fail_recording(*args, **kwargs):
            raise StoreError("receiver recording refused")

        monkeypatch.setattr(erasure_work, "ensure_work", fail_recording)
        with pytest.raises(StoreError, match="^Could not save connected-server deletion requests"):
            await tenant_retirement.retire(
                sm,
                tenant_id=tenant_id,
                doors=(make_erasure_receiver(),),
                force=True,
            )
        async with sm() as observer:
            row = await get_tenant(observer, tenant_id)
            assert row is not None and row.archived_at is None
            assert await observer.get(Account, uuid.UUID(int=1)) is not None
        return

    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    real_traversal = tenant_retirement._finish_traversal
    start_work = []
    ledger = select(TenantLedger.id).where(TenantLedger.tenant_id == tenant_id)
    async with sm() as observer:
        original_entries = set(await observer.scalars(ledger))

    async def observe_start(sm, **kwargs):
        async with sm() as observer:
            row = await get_tenant(observer, tenant_id)
            assert row is not None and row.archived_at is not None and row.retired_at is None
            start_work.append(await erasure_work.get_pending(observer, request_id=request_id))
            assert start_work == ["live"], "forced start commits the request before traversal"
            assert await observer.get(SessionSettleState, "sesn_now") is None
        return await real_traversal(sm, **kwargs)

    monkeypatch.setattr(tenant_retirement, "_finish_traversal", observe_start)
    assert await tenant_retirement.retire(
        sm, tenant_id=tenant_id, doors=(make_erasure_receiver(),), force=True
    ), "force goes ahead"
    assert start_work == ["live"]
    async with sm() as observer:
        assert await erasure_work.pending_ids(observer) == (request_id,)
        assert set(await observer.scalars(ledger)) == original_entries, (
            "forcing retirement adds no charge for the unsettled usage"
        )


def _observation(tenant_id: uuid.UUID) -> dict[str, Any]:
    session = ResourceRef(
        id="sesn_a",
        kind="session",
        provider="anthropic",
        account_scope_id="deployment",
        tenant_id=str(tenant_id),
        account_id="acct-person",
    )
    return Observation(
        id="obs",
        revision=1,
        session=session,
        turn_id="turn-1",
        thread_id="thread-1",
        grain="turn",
        basis="cumulative",
        completeness="measured",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
    ).model_dump(mode="json")


@pytest.mark.parametrize(
    ("key", "person"),
    [
        ("promo:code:tenant", False),
        ("promo:code:tenant:C1:acct", True),
        ("promo:code:tenant:19:abc@thread.tacv2:acct", True),
        ("turn:abc", True),
    ],
)
def test_ledger_keys_that_name_a_person_are_matched(key: str, person: bool) -> None:
    assert bool(re.search(store.PERSON_LEDGER_KEY, key)) == person, "a Teams id may hold `:`"


async def test_kept_settlement_records_lose_who_and_where_but_stay_equal(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "outbox-guild")
    observation = _observation(tenant_id)
    keys = {"binding_id": "bind", "observation_id": "obs", "revision": 1, "tenant_id": tenant_id}
    db_session.add(AccountingOutbox(**keys, row={"observation": observation}))
    db_session.add(UsageObservation(**keys, applied={"observation": observation}))
    await db_session.commit()
    assert await store.has_pending_settle(db_session, tenant_id=tenant_id), (
        "an unapplied settlement record counts as usage still settling"
    )
    await db_session.execute(update(AccountingOutbox).values(applied_at=func.now()))
    await db_session.commit()

    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id, doors=())

    db_session.expire_all()
    row = (await db_session.scalars(select(AccountingOutbox.row))).one()["observation"]
    applied = (await db_session.scalars(select(UsageObservation.applied))).one()["observation"]
    for kept in (row, applied):
        assert (kept["turn_id"], kept["thread_id"]) == (None, None), "no turn or thread is kept"
        assert kept["session"]["account_id"] is None, "nor the account that used it"
    assert row == applied, "both copies change alike, so a replay still finds them equal"
    assert Observation.model_validate(row).session.id == "sesn_a", "the record stays valid"


async def test_only_the_tenants_stamped_agents_and_environments_go_and_vaults_are_deleted(
    settings: Settings,
) -> None:
    tenant_id = uuid.uuid4()
    stamped, created = {"daimon_tenant": str(tenant_id)}, datetime(2026, 1, 1, tzinfo=UTC)
    agents = [
        ma_agent(id="agent_mine", metadata=stamped, created_at=created),
        ma_agent(id="agent_shared", metadata={}, created_at=created),
        ma_agent(id="agent_theirs", metadata={"daimon_tenant": "other"}, created_at=created),
    ]
    environments = [
        ma_environment(id="env_mine", metadata=stamped),
        ma_environment(id="env_busy", metadata=stamped),
        ma_environment(id="env_shared", metadata={}),
    ]
    calls: list[tuple[str, str]] = []

    def reply(request: httpx.Request, _match: object) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "DELETE" and request.url.path.endswith("env_busy"):
            error = {"type": "conflict_error", "message": "in use"}
            return httpx.Response(409, json={"type": "error", "error": error})
        if request.method == "DELETE":
            return httpx.Response(200, json={"id": request.url.path.rsplit("/", 1)[1]})
        kind, name = request.url.path.split("/")[2:4]
        found = agents if kind == "agents" else environments
        record = next(r for r in found if r.id == name)
        return httpx.Response(200, json=record.model_dump(mode="json"))

    router = MARouter()
    router.add_agent_list(*agents)
    router.add_environment_list(*environments)
    router.add("POST", r"/v1/(agents|environments)/[^/]+/archive", reply)
    router.add("DELETE", r"/v1/(environments|vaults)/[^/]+", reply)
    vaults = [
        _vault("vlt_mcp", "daimon-mcp:acct:agent"),
        _vault("vlt_relay", "daimon-relay:acct:agent"),
        _vault("vlt_other", "daimon-mcp:other:acct"),
    ]
    router.add("GET", r"/v1/vaults", lambda _r, _m: list_response(vaults))
    review = FakeTransport()
    review.environments["review-env"] = {}
    review.environment_files["review-env"] = {}
    review.saved["review-run"] = {"id": "review-run", "status": "completed"}
    async with ScriptedTransport(router=router).client() as client, httpx.AsyncClient() as http:
        delete = tenant_retirement.deleters(
            client, settings, http, tenant_id, review_transport=review
        )
        await delete["agents"](store.TAGGED)
        await delete["environments"](store.TAGGED)
        await delete["vaults"]("vlt_a")
        await delete["named_vaults"]("acct")
        await delete["github_review_resources"](
            json.dumps({"environment": "review-env", "run": "review-run"})
        )
    assert review.deleted_environments == ["review-env"]
    assert calls == [
        ("POST", "/v1/agents/agent_mine/archive"),
        ("DELETE", "/v1/environments/env_mine"),
        ("DELETE", "/v1/environments/env_busy"),
        ("POST", "/v1/environments/env_busy/archive"),
        ("DELETE", "/v1/vaults/vlt_a"),
        ("DELETE", "/v1/vaults/vlt_mcp"),
        ("DELETE", "/v1/vaults/vlt_relay"),
    ], "only stamped resources are touched; an environment in use is archived; vaults deleted"


def _vault(vault_id: str, name: str) -> dict[str, Any]:
    return {
        "id": vault_id,
        "type": "vault",
        "display_name": name,
        "metadata": {},
        "archived_at": None,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }


async def test_retirement_deletes_an_account_vault_the_provider_keeps_archived(
    settings: Settings,
) -> None:
    """A listing without `include_archived` leaves an archived vault, and its credentials."""
    live = _vault("vlt_live", "daimon-mcp:acct:agent")
    archived = {
        **_vault("vlt_archived", "daimon-relay:acct:agent"),
        "archived_at": "2026-02-01T00:00:00Z",
    }
    listed_with: list[str | None] = []
    deleted: list[str] = []

    def reply(request: httpx.Request, _match: object) -> httpx.Response:
        if request.method == "DELETE":
            deleted.append(request.url.path.rsplit("/", 1)[1])
            return httpx.Response(200, json={"id": deleted[-1]})
        listed_with.append(request.url.params.get("include_archived"))
        found = [live, archived] if listed_with[-1] == "true" else [live]
        return list_response(found)

    router = MARouter()
    router.add("GET", r"/v1/vaults", reply)
    router.add("DELETE", r"/v1/vaults/[^/]+", reply)
    async with ScriptedTransport(router=router).client() as client, httpx.AsyncClient() as http:
        delete = tenant_retirement.deleters(client, settings, http, uuid.uuid4())
        await delete["named_vaults"]("acct")

    assert listed_with == ["true"]
    assert deleted == ["vlt_live", "vlt_archived"]


async def test_tenant_retirement_removes_personal_keys_and_their_security_audit(
    db_session,
    db_session_factory,
):
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from daimon.core.stores import mcp_tokens, security_audit
    from daimon.testing.factories import make_account

    tenant = await make_tenant(db_session, workspace_id="123")
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC).replace(microsecond=0)
    live, revoked, expired = uuid4(), uuid4(), uuid4()
    for jti, created_at in ((live, now), (revoked, now), (expired, now - timedelta(days=31))):
        await mcp_tokens.create_mcp_token_row(
            db_session,
            jti=jti,
            account_id=account.id,
            tenant_id=tenant.id,
            agent_id=None,
            kind="cli",
            purpose="internal",
            label="company-data-read",
            created_at=created_at,
            expires_at=created_at + timedelta(days=30),
        )
    assert await mcp_tokens.revoke_mcp_token(db_session, jti=revoked, now=now)
    await security_audit.append_event(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        agent_id=None,
        platform=None,
        platform_user_id=None,
        tool_name="auth/verify",
        operation=None,
        outcome="denied",
        reason="personal_read_credential",
        token_jti=revoked,
        token_kind="cli",
    )
    await db_session.commit()
    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant.id, doors=())
    async with db_session_factory() as db:
        assert (
            await mcp_tokens.list_mcp_tokens(
                db,
                tenant_id=tenant.id,
                now=now,
                include_inactive=True,
            )
            == []
        )
        assert await security_audit.list_events(db, tenant_id=tenant.id) == []


def _erasure_sessions(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def test_retirement_start_preserves_every_affected_workspace(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    provisioned = await provision_tenant(sm, platform="discord", workspace_id="1")
    home_only, linked_home, foreign_platform, foreign_cli, neighbor = (
        uuid.UUID(int=value) for value in (1, 2, 3, 4, 5)
    )
    async with sm.begin() as session:
        target = await get_tenant(session, provisioned.tenant_id)
        assert target is not None, "the bootstrap workspace exists"
        second = await make_tenant(
            session,
            platform="slack",
            workspace_id="2",
            id=uuid.UUID("20000000-0000-0000-0000-000000000001"),
        )
        third = await make_tenant(
            session,
            platform="teams",
            workspace_id="3",
            id=uuid.UUID("30000000-0000-0000-0000-000000000001"),
        )
        await make_account(session, id=home_only, tenant=target)
        linked = await make_account(session, id=linked_home, tenant=target)
        for workspace in (target, second, third):
            await make_platform_principal(
                session,
                tenant=workspace,
                account=linked,
                platform=workspace.platform,
                external_id="user-1",
            )
        parent = await make_account(session, id=foreign_platform, tenant=second)
        await make_platform_principal(
            session,
            tenant=target,
            account=parent,
            platform=target.platform,
            external_id="user-2",
        )
        parent = await make_account(session, id=foreign_cli, tenant=third)
        await make_cli_principal(session, tenant=target, account=parent)
        await make_account(session, id=neighbor, tenant=second)
    async with sm.begin() as session:
        assert (
            await store.begin_retirement(
                session,
                tenant_id=provisioned.tenant_id,
                doors=(
                    make_erasure_receiver(),
                    make_erasure_receiver("slack:2", name="records-two"),
                    make_erasure_receiver("teams:3", name="records-three"),
                ),
            )
            is not None
        )

    async with sm() as observer:
        records = (
            await observer.execute(
                select(
                    ErasureWork.account_id,
                    ErasureWork.workspace,
                    ErasureWork.server,
                    ErasureWork.issuer,
                    ErasureWork.origin,
                    ErasureWork.op,
                )
            )
        ).all()
        assert set(records) == {
            (home_only, "discord:1", "records", "daimon", "https://records.example:443", "preview"),
            (
                linked_home,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                linked_home,
                "slack:2",
                "records-two",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                linked_home,
                "teams:3",
                "records-three",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                foreign_platform,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                foreign_cli,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        }, (
            "start preserves each departing relationship and excludes bootstrap and unrelated accounts"
        )
        assert set(await observer.scalars(select(Account.id))) == {
            provisioned.account_id,
            home_only,
            linked_home,
            foreign_platform,
            foreign_cli,
            neighbor,
        }, "start leaves every parent live"
        assert await erasure_work.pending_ids(observer) == (), "live parents bar delivery"


@pytest.mark.parametrize("operation", ["retire", "direct"])
async def test_retirement_excludes_only_the_workspace_owned_account(
    db_clean: None, db_committing_engine: AsyncEngine, operation: str
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    provisioned = await provision_tenant(sm, platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)
    async with sm.begin() as session:
        target = await get_tenant(session, provisioned.tenant_id)
        assert target is not None
        await make_account(session, id=account_id, tenant=target)
    if operation == "retire":
        assert await tenant_retirement.retire(
            sm, tenant_id=provisioned.tenant_id, doors=(make_erasure_receiver(),)
        )
    else:
        async with sm.begin() as session:
            await tenants.delete_tenant(
                session, tenant_id=provisioned.tenant_id, doors=(make_erasure_receiver(),)
            )

    async with sm() as observer:
        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        ), "only the ordinary account's work becomes eligible"
        assert await erasure_work.for_account(observer, account_id=provisioned.account_id) == ()
    recreated = await provision_tenant(sm, platform="discord", workspace_id="1")
    assert recreated.account_id == provisioned.account_id, "provisioning recreates the bootstrap ID"


@pytest.mark.parametrize("operation", ["start", "direct", "principal_batch", "account_batch"])
async def test_retirement_validates_existing_work_without_current_doors(
    db_clean: None, db_committing_engine: AsyncEngine, operation: str
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as session:
        target = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=target)
        principal = None
        if operation != "account_batch":
            principal = await make_platform_principal(
                session,
                platform=target.platform,
                tenant=target,
                account=account,
                external_id="user-1",
            )
    if operation in ("principal_batch", "account_batch"):
        async with sm.begin() as session:
            start = await store.begin_retirement(session, tenant_id=target.id, doors=())
        assert isinstance(start, store.RetirementStart)
        async with sm.begin() as session:
            await session.execute(
                delete(TenantRetirement).where(TenantRetirement.tenant_id == target.id)
            )
    async with sm.begin() as session:
        session.add(
            ErasureWork(
                request_id=uuid.UUID(int=42),
                account_id=account.id,
                workspace="discord:1",
                server="records",
                issuer="daimon",
                origin="https://records.example:443",
                op="preview",
            )
        )
    failure = None
    async with sm() as observer:
        before = await get_tenant(observer, target.id)
    try:
        async with sm.begin() as session:
            if operation == "start":
                await store.begin_retirement(session, tenant_id=target.id, doors=())
            elif operation == "direct":
                await tenants.delete_tenant(session, tenant_id=target.id, doors=())
            else:
                await store.purge_batch(
                    session,
                    start=start,
                    table=Account.__table__
                    if operation == "account_batch"
                    else PlatformPrincipal.__table__,
                    limit=2,
                    doors=(),
                )
    except StoreError as caught:
        failure = caught
    assert str(failure) == (
        "Could not save connected-server deletion requests. The current step was rolled back."
    ), "malformed historical identity refuses the operation with no enrolled receiver"
    async with sm() as observer:
        refreshed = await get_tenant(observer, target.id)
        assert refreshed is not None and refreshed == before
        assert await store.get_work(observer, tenant_id=target.id) is None
        parent = await observer.get(Account, account.id)
        assert parent is not None and parent.tenant_id == target.id
        if principal is not None:
            assert await observer.get(PlatformPrincipal, principal.id) is not None


@pytest.mark.parametrize(
    "operation",
    [
        "clear_completed",
        "status_archive",
        "archive_tenant",
        "slack_teardown",
        "provision_completed",
        "future_archive_finish",
        "clear_legacy_restore",
        "clear_live",
        "status_only",
        "status_reason",
        "missing",
        "status_archive_future",
        "archive_repeated",
        "archive_clock_regression",
        "slack_stale",
        "slack_repeated",
        "teams_last",
        "teams_survivor",
        "provision_live",
    ],
)
async def test_lifecycle_timestamp_writers_preserve_the_pair(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    from daimon.core.stores import teams_installations

    sm = _erasure_sessions(db_committing_engine)
    platform = (
        "slack"
        if operation.startswith("slack_")
        else ("teams" if operation.startswith("teams_") else "discord")
    )
    provisioned = await provision_tenant(sm, platform=platform, workspace_id="1")
    tenant_id = provisioned.tenant_id
    clock = datetime(2026, 1, 1, tzinfo=UTC)
    future = datetime(2099, 1, 1, tzinfo=UTC)
    old_archive = (
        clock
        if operation
        in (
            "clear_completed",
            "provision_completed",
            "archive_repeated",
            "archive_clock_regression",
            "slack_repeated",
            "status_only",
            "status_reason",
        )
        else None
    )
    old_retired = clock + timedelta(seconds=1)
    if operation == "future_archive_finish":
        old_archive, old_retired = future, None
    elif operation == "status_archive_future":
        old_archive, old_retired = future, future + timedelta(seconds=1)
    elif operation in ("clear_live", "provision_live"):
        old_retired = None
    async with sm.begin() as session:
        await session.execute(
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(archived_at=old_archive, retired_at=old_retired)
        )
        session.add(TenantRetirement(tenant_id=tenant_id, pending={"sessions": ["item-1"]}))
        if operation.startswith("teams_"):
            await teams_installations.record_teams_installation(
                session, tenant_id=tenant_id, team_id="item-1", group_id="item-1", name=None
            )
            if operation == "teams_survivor":
                await teams_installations.record_teams_chat(
                    session, tenant_id=tenant_id, conversation_id="item-2"
                )
        if operation == "slack_stale":
            await slack_bot_tokens.upsert_slack_bot_token(
                session, team_id="1", encrypted_token=b"ciphertext"
            )
    if operation.startswith("clear_"):
        assert await tenants.set_provision_status(sm, tenant_id=tenant_id, clear_archive=True) is (
            operation != "clear_live"
        )
    elif operation.startswith("status_archive"):
        assert await tenants.set_provision_status(sm, tenant_id=tenant_id, archive=True)
    elif operation in ("status_only", "status_reason"):
        changes = {"status": "ready"} if operation == "status_only" else {"reason": "item-1"}
        assert await tenants.set_provision_status(sm, tenant_id=tenant_id, **changes)
    elif operation == "missing":
        assert not await tenants.set_provision_status(
            sm, tenant_id=uuid.UUID(int=42), clear_archive=True
        )
        await archive_tenant(sm, tenant_id=uuid.UUID(int=42), now=clock)
    elif operation.startswith("archive_"):
        injected = clock - timedelta(days=1) if operation == "archive_clock_regression" else clock
        await archive_tenant(sm, tenant_id=tenant_id, now=injected)
    elif operation.startswith("slack_"):
        await teardown_slack_install(
            sm, team_id="1", now=clock, event_time=clock if operation == "slack_stale" else None
        )
    elif operation.startswith("provision_"):
        await provision_tenant(sm, platform=platform, workspace_id="1")
    elif operation.startswith("teams_"):
        async with sm.begin() as writer:
            assert await teams_installations.delete_teams_installation(
                writer, tenant_id=tenant_id, team_id="item-1"
            ) is (operation == "teams_last")
    else:
        real_finish = store.finish_retirement
        written = []

        async def observe_finish(session, **kwargs):
            finished = await real_finish(session, **kwargs)
            pair = (
                await session.execute(
                    select(Tenant.archived_at, Tenant.retired_at).where(Tenant.id == tenant_id)
                )
            ).one()
            written.append(pair)
            assert pair.archived_at == future
            assert pair.retired_at is not None and pair.retired_at >= future, (
                "the finish write respects the archive before completion validation"
            )
            return finished

        monkeypatch.setattr(store, "finish_retirement", observe_finish)
        assert await tenant_retirement.retire(sm, tenant_id=tenant_id, doors=())
        assert len(written) == 1
    async with sm() as observer:
        pair = (
            await observer.execute(
                select(Tenant.archived_at, Tenant.retired_at).where(Tenant.id == tenant_id)
            )
        ).one()
        if operation == "future_archive_finish":
            assert pair == written[0], "the observed finish pair commits unchanged"
            assert pair.archived_at == future
            assert pair.retired_at is not None and pair.retired_at >= future, (
                "a future archive is a valid completion bound"
            )
        elif operation.startswith("clear_") or operation == "provision_live":
            assert pair == (None, None), "restore clears the pair in one transition"
        elif operation in ("archive_tenant", "slack_teardown"):
            assert pair == (clock, None), (
                "a new archive uses its injected clock and clears completion"
            )
        elif operation in ("status_archive", "teams_last"):
            assert pair.archived_at is not None and pair.retired_at is None, (
                "a status archive clears stale completion"
            )
        elif operation == "provision_completed":
            assert pair.archived_at is not None, "reinstall retains a restarted archive"
            assert pair.archived_at > clock and pair.retired_at is None, (
                "reinstall starts a distinct incomplete archive"
            )
        elif operation == "status_archive_future":
            assert pair == (future + timedelta(microseconds=1), None), (
                "a new archive advances a future prior clock"
            )
        elif operation in ("archive_repeated", "archive_clock_regression", "slack_repeated"):
            assert pair == (clock + timedelta(microseconds=1), None), (
                "equal or regressed clocks advance the archive"
            )
        else:
            assert pair == (old_archive, old_retired), (
                "an unrelated or refused write preserves both timestamps"
            )
        queue = await observer.get(TenantRetirement, tenant_id)
        dropped = operation in (
            "clear_completed",
            "clear_legacy_restore",
            "provision_completed",
            "provision_live",
        )
        assert (queue is None) is dropped, (
            "only an accepted restore or provisioning cancels the queue"
        )
        if operation == "slack_stale":
            assert await slack_bot_tokens.get_slack_bot_token(observer, team_id="1") is not None
        if operation == "teams_survivor":
            assert (
                await teams_installations.get_teams_installation(
                    observer, tenant_id=tenant_id, team_id="chat:item-2"
                )
                is not None
            )


@pytest.mark.parametrize(
    ("operation", "legacy", "fail_recording"),
    [
        pytest.param("retire", "restore", False, id="legacy_restore_start"),
        pytest.param("retire", "rearchive", False, id="legacy_rearchive_manual"),
        *(
            pytest.param(
                operation,
                legacy,
                fails,
                id=f"{operation}-{legacy}-{'rollback' if fails else 'success'}",
            )
            for operation in ("retire", "hard_delete", "direct", "automatic_due")
            for legacy in ("restore", "rearchive")
            for fails in (False, True)
            if not (operation == "retire" and not fails)
            and not (operation == "automatic_due" and legacy == "restore")
        ),
        pytest.param("automatic_skip", "restore", False, id="automatic-restored-at-all-cutoffs"),
        pytest.param("automatic_skip", "rearchive", False, id="automatic-archived-not-due"),
        pytest.param("guarded", "restore", False, id="guarded-restored"),
        pytest.param("guarded", "rearchive", False, id="guarded-out-of-order"),
    ],
)
async def test_legacy_retirement_pairs_require_fresh_capture(
    db_clean, db_committing_engine, monkeypatch, settings, operation, legacy, fail_recording
):
    from daimon.core import retention
    from daimon.core.config import McpIdentitySettings
    from daimon.core.defaults.provisioning import derive_guild_account_uuid
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    home_id, foreign_id = uuid.UUID(int=1), uuid.UUID(int=2)
    completion = datetime(2026, 1, 1, tzinfo=UTC)
    archive = completion + timedelta(days=1)
    old_pair = (None if legacy == "restore" else archive, completion)
    doors = (make_erasure_receiver(),)
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings(servers=list(doors))}
    )
    async with sm.begin() as writer:
        target_id = await _seed(writer, sm, "1", account_id=home_id)
        target = await get_tenant(writer, target_id)
        assert target is not None
        foreign = await make_tenant(writer, workspace_id="2")
        foreign_parent = await make_account(writer, id=foreign_id, tenant=foreign)
        principal = await make_platform_principal(
            writer,
            tenant=target,
            account=foreign_parent,
            platform=target.platform,
            external_id="user-1",
        )
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == target_id)
            .values(archived_at=completion - timedelta(days=1), retired_at=completion)
        )
        previous = await tenants.read_tenant_target(writer, tenant_id=target_id)
    assert previous is not None
    assert previous.archived_at is not None
    prior = tenant_erasure.Retirement(previous, "discord:1", previous.archived_at, completion)
    async with sm.begin() as writer:
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == target_id)
            .values(archived_at=old_pair[0], retired_at=old_pair[1])
        )
        counts = await tenants.get_tenant_dependent_counts(writer, tenant_id=target_id)
    review = tenant_erasure.OperatorReview(previous, Decimal(0), counts, True, False)

    real_preserve = tenant_erasure.preserve_tenant_receivers
    real_batch = store.purge_batch
    real_scrub = store._scrub
    preserved = []
    starts = []
    scrubs = []
    failure = StoreError("historical work unavailable")

    async def work_rows(session):
        return tuple(
            await session.execute(
                select(
                    ErasureWork.account_id,
                    ErasureWork.workspace,
                    ErasureWork.server,
                    ErasureWork.issuer,
                    ErasureWork.origin,
                    ErasureWork.op,
                ).order_by(ErasureWork.account_id)
            )
        )

    expected_work = (
        (home_id, "discord:1", "records", "daimon", "https://records.example:443", "preview"),
        (foreign_id, "discord:1", "records", "daimon", "https://records.example:443", "preview"),
    )

    async def preserve(session, **kwargs):
        await real_preserve(session, **kwargs)
        preserved.append(await work_rows(session))
        if fail_recording:
            raise failure

    async def batch(session, **kwargs):
        if not starts:
            async with sm() as observer:
                assert await observer.scalar(
                    text("SELECT pg_backend_pid()")
                ) != await session.scalar(text("SELECT pg_backend_pid()"))
                row = await get_tenant(observer, target_id)
                assert row is not None and row.archived_at is not None
                assert row.retired_at is None, "fresh capture commits with stale completion cleared"
                if legacy == "rearchive":
                    assert row.archived_at == archive, (
                        "the fresh start retains the existing archive"
                    )
                assert await work_rows(observer) == expected_work, (
                    "both ordinary requests commit before traversal"
                )
                assert await observer.get(Account, home_id) is not None
                assert await observer.get(PlatformPrincipal, principal.id) is not None
                assert await observer.get(TenantRetirement, target_id) is not None
                starts.append(row.archived_at)
        return await real_batch(session, **kwargs)

    async def scrub(session, tenant_id):
        scrubs.append(tenant_id)
        await real_scrub(session, tenant_id)

    async def invoke():
        if operation == "direct":
            async with sm.begin() as caller:
                return await tenants.delete_tenant(caller, tenant_id=target_id, doors=doors)
        if operation == "guarded":
            return await tenant_retirement.delete_after_retirement(
                sm, retirement=prior, doors=doors, review=review
            )
        if operation in ("automatic_due", "automatic_skip"):
            cutoffs = (
                (archive,)
                if legacy == "rearchive" and operation == "automatic_skip"
                else (completion, archive + timedelta(days=1))
            )
            for cutoff in cutoffs:
                await retention._archived_tenants(sm, settings, 1, cutoff + timedelta(days=1))
            return None
        result = await tenant_retirement.retire_with_result(sm, tenant_id=target_id, doors=doors)
        if operation == "hard_delete":
            assert result is not None and len(starts) == 1, (
                "guarded deletion needs a fresh completed generation"
            )
            async with sm() as observer:
                row = await get_tenant(observer, target_id)
                assert row is not None and (row.archived_at, row.retired_at) == (
                    result.archived_at,
                    result.retired_at,
                )
                assert row.retired_at != completion
                assert await work_rows(observer) == expected_work
            await tenant_retirement.delete_after_retirement(
                sm, retirement=result, doors=doors, review=review
            )
        return result

    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", preserve)
    monkeypatch.setattr(store, "purge_batch", batch)
    monkeypatch.setattr(store, "_scrub", scrub)
    (outcome,) = await asyncio.gather(invoke(), return_exceptions=True)
    leaves_original = fail_recording or operation in ("automatic_skip", "guarded")
    if fail_recording:
        if operation == "automatic_due":
            assert isinstance(outcome, retention.Incomplete) and str(outcome) == "1 tenants failed"
        else:
            assert isinstance(outcome, StoreError) and outcome.__cause__ is failure
            assert str(outcome) == (
                "Could not save connected-server deletion requests. The current step was rolled back."
            )
        assert preserved == [expected_work], "failure occurs after the real provisional requests"
    elif operation == "guarded":
        assert isinstance(outcome, StoreError)
        assert (
            str(outcome)
            == "The reviewed retirement no longer matches. This command did not delete the tenant."
        )
    else:
        assert not isinstance(outcome, BaseException), outcome
    if operation in ("guarded", "automatic_skip"):
        assert preserved == [], "refused or skipped generations never start capture"
    elif not fail_recording:
        assert preserved and preserved[0] == expected_work, (
            "fresh capture records both ordinary relationships and excludes the workspace-owned account"
        )

    async with sm() as observer:
        row = await get_tenant(observer, target_id)
        if leaves_original:
            assert row is not None and (row.archived_at, row.retired_at) == old_pair
            assert await observer.get(Account, home_id) is not None
            assert await observer.get(Account, derive_guild_account_uuid(target_id)) is not None
            assert await observer.get(PlatformPrincipal, principal.id) is not None
            assert (
                await observer.scalar(
                    select(ThreadSession.id).where(ThreadSession.tenant_id == target_id)
                )
                is not None
            )
            assert await observer.get(TenantRetirement, target_id) is None
            assert await work_rows(observer) == ()
            assert starts == scrubs == []
        else:
            assert await observer.get(Account, home_id) is None
            assert await observer.get(Account, foreign_id) is not None
            assert await observer.get(PlatformPrincipal, principal.id) is None
            assert (
                await observer.scalar(
                    select(ThreadSession.id).where(ThreadSession.tenant_id == target_id)
                )
                is None
            )
            assert await work_rows(observer) == expected_work
            assert await erasure_work.pending_ids(observer) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )
            if operation == "direct":
                assert row is None and starts == scrubs == []
                assert await observer.get(TenantRetirement, target_id) is None
            else:
                assert len(starts) == 1 and scrubs == [target_id]
                queue = await observer.get(TenantRetirement, target_id)
                assert queue is not None and queue.pending["sessions"] == ["sesn_a"]
                if operation == "hard_delete":
                    assert row is None
                else:
                    assert row is not None and row.archived_at == starts[0]
                    assert row.retired_at is not None and row.retired_at >= starts[0]
                    usage = await observer.scalar(
                        select(UsageEvent).where(UsageEvent.tenant_id == target_id)
                    )
                    assert usage is not None and usage.platform_user_id is None


@pytest.mark.parametrize(
    "writer_kind",
    [
        "hub",
        "invite",
        "artifact_principal",
        "artifact_guest",
        "cli",
        "existing_parent",
        "browser_move",
        "after_finish",
    ],
)
async def test_identity_writers_during_retirement_are_accounted_for(
    db_clean, db_committing_engine, monkeypatch, writer_kind
):
    from cryptography.fernet import Fernet
    from daimon.core._models import WebPerson
    from daimon.core.artifact_pages.importing import PageIn
    from daimon.core.config import ArtifactPagesSettings
    from daimon.core.hub_identity import resolve_hub_tenants
    from daimon.core.stores import (
        erasure_capture,
        identity,
        tenant_erasure,
        web_invites,
        web_sessions,
    )
    from daimon.core.stores.artifact_import import ImportTarget, import_page
    from daimon.core.web_admin import join_invite
    from daimon.core.web_identity import VerifiedIdentity, link_web_identity
    from daimon.testing.factories import make_web_person

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        surviving = await make_tenant(writer, workspace_id="2")
        foreign = await make_account(writer, id=uuid.UUID(int=1), tenant=surviving)
    await tenants.set_provision_status(sm, tenant_id=target.id, status="ready")

    added_ids = []
    browser_rows = []
    paused, release = asyncio.Event(), asyncio.Event()
    retiring_pid = None
    attempts = []
    finish_attempts = []
    real_lock = tenant_erasure.lock_lifecycle_tenant
    real_start = store.begin_retirement
    real_finish = store.finish_retirement
    real_browser = erasure_capture.lock_tenant_erasure_web_rows

    async def hold(session):
        nonlocal retiring_pid
        retiring_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        paused.set()
        await release.wait()

    async def lock(session, **kwargs):
        if writer_kind == "hub" and not paused.is_set():
            await hold(session)
        return await real_lock(session, **kwargs)

    async def begin(session, **kwargs):
        try:
            started = await real_start(session, **kwargs)
        except erasure.ErasureMembershipChanged:
            attempts.append("membership changed")
            raise
        attempts.append("started")
        return started

    async def finish(session, **kwargs):
        if writer_kind not in ("hub", "browser_move", "after_finish") and not paused.is_set():
            await hold(session)
        try:
            finished = await real_finish(session, **kwargs)
        except tenant_erasure.RetirementNeedsPass:
            finish_attempts.append("needs pass")
            raise
        finish_attempts.append(finished)
        return finished

    async def browser(session, **kwargs):
        locked = await real_browser(session, **kwargs)
        browser_rows.append(locked)
        return locked

    async def enroll():
        if writer_kind == "hub":
            reached = await resolve_hub_tenants(
                sm, platform="discord", platform_user_id="101", workspaces=[("1", "item")]
            )
            assert len(reached) == 1 and reached[0].tenant_id == target.id
            added_ids.append(reached[0].account_id)
            return
        if writer_kind == "browser_move":
            async with sm.begin() as writer:
                parent = await make_account(writer, tenant=target)
                await make_platform_principal(
                    writer,
                    tenant=target,
                    platform=target.platform,
                    external_id="101",
                    account=parent,
                )
                person = await make_web_person(writer, tenant=target, account=foreign)
                login = await web_sessions.create_session(
                    writer,
                    token_sha256=b"1" * 32,
                    provider="discord",
                    issuer="",
                    subject="101",
                    people=[person],
                    ttl=timedelta(days=1),
                    now=now,
                )
            moved = await link_web_identity(
                sm,
                person=person,
                identity=VerifiedIdentity(
                    provider="discord",
                    subject="101",
                    display_name="item",
                    workspaces=(("1", "item"),),
                ),
                now=now,
            )
            assert moved.account_id == parent.id and moved.id == person.id
            added_ids.append(parent.id)
            return login.id, person.id
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != retiring_pid
            if writer_kind == "invite":
                invite = await web_invites.create_invite(
                    writer,
                    tenant_id=target.id,
                    token_sha256=b"1" * 32,
                    kind="invite",
                    expires_at=now + timedelta(days=1),
                    email="item@example.com",
                )
                claimed = await web_invites.claim_invite(writer, token_sha256=b"1" * 32, now=now)
                assert claimed is not None and claimed.id == invite.id
                person = await join_invite(writer, claimed, now)
                added_ids.append(person.account_id)
            elif writer_kind in ("artifact_principal", "artifact_guest"):
                page = PageIn.model_validate(
                    {
                        "legacy_url": "https://example.test/items/item",
                        "public_id": "abcdefgh23",
                        "slug": "item",
                        "title": "Item",
                        "created_at": now,
                        "updated_at": now,
                        "owner": {"discord_id": "101"},
                        "access": "people",
                        "people": [{"email": "item@example.com"}]
                        if writer_kind == "artifact_guest"
                        else [],
                        "current_version": 1,
                        "versions": [{"version": 1, "html": "<p>item</p>", "created_at": now}],
                    }
                )
                imported = await import_page(
                    writer,
                    page,
                    ImportTarget(
                        tenant_id=target.id,
                        agent_id="ag_1",
                        agent_name="item",
                        limits=ArtifactPagesSettings(),
                        crypto_keys=(Fernet.generate_key().decode(),),
                        asset_hosts=(),
                        content_host=False,
                        known_slugs=frozenset({"item"}),
                    ),
                    now=now,
                )
                assert imported.action == "create"
                owner = await identity.find_platform_principal(
                    writer, tenant_id=target.id, platform=target.platform, external_id="101"
                )
                assert owner is not None
                added_ids.append(owner.account_id)
                if writer_kind == "artifact_guest":
                    guest = await writer.scalar(
                        select(WebPerson).where(WebPerson.email == "item@example.com")
                    )
                    assert guest is not None and guest.kind == "visitor"
                    added_ids.append(guest.account_id)
            elif writer_kind == "existing_parent":
                principal = await identity.create_platform_principal(
                    writer,
                    tenant_id=target.id,
                    platform=target.platform,
                    external_id="101",
                    account_id=foreign.id,
                )
                added_ids.append(principal.account_id)
            else:
                principal = await identity.get_or_create_cli_principal(
                    writer, tenant_id=target.id, os_user="item"
                )
                added_ids.append(principal.account_id)

    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", lock)
    monkeypatch.setattr(store, "begin_retirement", begin)
    monkeypatch.setattr(store, "finish_retirement", finish)
    monkeypatch.setattr(erasure_capture, "lock_tenant_erasure_web_rows", browser)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", AsyncMock())
    if writer_kind in ("after_finish", "browser_move"):
        result = await tenant_retirement.retire_with_result(sm, tenant_id=target.id, doors=doors)
        assert result is not None
        movement = await enroll()
        async with sm() as observer:
            counts = await tenants.get_tenant_dependent_counts(observer, tenant_id=target.id)
            assert await observer.scalar(select(ErasureWork.request_id)) is None
        await tenant_retirement.delete_after_retirement(
            sm,
            retirement=result,
            doors=doors,
            review=tenant_erasure.OperatorReview(result.target, Decimal(0), counts, True, False),
        )
        if writer_kind == "browser_move":
            session_id, person_id = movement
            assert browser_rows == [(frozenset({session_id}), frozenset({person_id}))], (
                "guarded deletion locks precisely the session and person reached after the move"
            )
    else:
        async with asyncio.TaskGroup() as tasks:
            retiring = tasks.create_task(
                tenant_retirement.retire_with_result(sm, tenant_id=target.id, doors=doors)
            )
            async with asyncio.timeout(30):
                await paused.wait()
                await enroll()
                async with sm() as observer:
                    assert await observer.scalar(text("SELECT pg_backend_pid()")) != retiring_pid
                    for account_id in added_ids:
                        assert await observer.get(Account, account_id) is not None, (
                            "the admitted writer commits"
                        )
                release.set()
        assert retiring.result() is not None
        if writer_kind == "hub":
            assert attempts == ["membership changed", "started"]
            assert finish_attempts == [True]
        else:
            assert attempts == ["started"]
            assert finish_attempts == ["needs pass", True], (
                "a late identity triggers a complete second pass"
            )

    async with sm() as observer:
        assert await observer.get(Account, foreign.id) is not None
        assert (
            await observer.scalar(
                select(PlatformPrincipal.id).where(PlatformPrincipal.tenant_id == target.id)
            )
            is None
        )
        assert (
            await observer.scalar(
                select(CliPrincipal.id).where(CliPrincipal.tenant_id == target.id)
            )
            is None
        )
        assert (
            await observer.scalar(select(WebPerson.id).where(WebPerson.tenant_id == target.id))
            is None
        )
        for account_id in added_ids:
            assert (await observer.get(Account, account_id) is not None) is (
                writer_kind == "existing_parent"
            )
        work = tuple(
            await observer.execute(
                select(
                    ErasureWork.account_id,
                    ErasureWork.workspace,
                    ErasureWork.server,
                    ErasureWork.issuer,
                    ErasureWork.origin,
                    ErasureWork.op,
                ).order_by(ErasureWork.account_id)
            )
        )
        assert work == tuple(
            (account_id, "discord:1", "records", "daimon", "https://records.example:443", "preview")
            for account_id in sorted(added_ids)
        ), "every removed identity contributes its exact workspace obligation"
        assert len(await erasure_work.pending_ids(observer)) == (
            0 if writer_kind == "existing_parent" else len(added_ids)
        )


@pytest.mark.parametrize("kind", ["platform", "cli"])
async def test_retirement_keeps_foreign_principal_refusal(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    kind: str,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as session:
        home = await make_tenant(session, workspace_id="1")
        other = await make_tenant(session, workspace_id="2")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        if kind == "platform":
            foreign = await make_platform_principal(
                session,
                tenant=other,
                account=account,
                platform=other.platform,
                external_id="user-1",
            )
        else:
            foreign = await make_cli_principal(session, tenant=other, account=account)
    failure = None
    try:
        await tenant_retirement.retire(sm, tenant_id=home.id, doors=(make_erasure_receiver(),))
    except Exception as caught:
        failure = caught
    assert isinstance(failure, StoreError), (
        "the foreign-key refusal has the authored store category"
    )
    async with sm() as observer:
        if kind == "platform":
            principal = await observer.get(PlatformPrincipal, foreign.id)
        else:
            principal = await observer.get(CliPrincipal, foreign.id)
        assert principal is not None
        assert (principal.tenant_id, principal.account_id) == (other.id, account.id)
        assert await observer.get(Account, account.id) is not None
        assert await get_tenant(observer, other.id) is not None
        remaining = await get_tenant(observer, home.id)
        assert remaining is not None
        assert remaining.archived_at is not None and remaining.retired_at is None
        rows = await erasure_work.for_account(observer, account_id=account.id)
        assert rows == (
            erasure_work.ErasureWorkRow(
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                account.id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        ), "work already committed at start remains ineligible"
        assert await erasure_work.pending_ids(observer) == ()
    assert str(failure) == (
        "Other records still depend on this tenant's data. The current step was rolled back."
    )
    cause = failure.__cause__
    assert isinstance(cause, DBAPIError)
    assert sqlstate(cause) == "23001"
    driver = getattr(cause.orig, "__cause__", None)
    assert getattr(driver, "constraint_name", None) == f"{kind}_principals_account_id_fkey"


async def test_retirement_of_an_already_retired_tenant_does_not_requeue(
    db_clean: None,
    db_committing_engine: AsyncEngine,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as session:
        target = await make_tenant(session, workspace_id="1")
    assert await tenant_retirement.retire(sm, tenant_id=target.id, doors=())

    async def delete_resource(_: str) -> None:
        pass

    assert await tenant_retirement.clean_upstream(
        sm,
        tenant_id=target.id,
        deleters=dict.fromkeys(store.PENDING_KINDS, delete_resource),
    )
    async with sm() as observer:
        before = await get_tenant(observer, target.id)
    assert await tenant_retirement.retire(sm, tenant_id=target.id, doors=()), (
        "a matching completed retirement succeeds"
    )
    async with sm() as observer:
        assert await get_tenant(observer, target.id) == before, (
            "the completed generation stays unchanged"
        )
        assert await store.get_work(observer, tenant_id=target.id) is None, (
            "repeat retirement cannot requeue work"
        )


@pytest.mark.parametrize("state", ["live", "at_cutoff", "completed"])
async def test_locked_start_rechecks_eligibility(db_clean, db_committing_engine, state):
    sm = _erasure_sessions(db_committing_engine)
    cutoff = datetime(2026, 1, 2, tzinfo=UTC)
    old = cutoff - timedelta(days=1)
    async with sm.begin() as writer:
        row = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=uuid.UUID(int=1), tenant=row)
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == row.id)
            .values(
                archived_at={"live": None, "at_cutoff": cutoff, "completed": old}[state],
                retired_at=old if state == "completed" else None,
            )
        )
        target = await tenants.read_tenant_target(writer, tenant_id=row.id)
    assert target is not None
    async with sm.begin() as caller:
        result = await store.begin_retirement(
            caller,
            tenant_id=row.id,
            doors=(make_erasure_receiver(),),
            archived_before=cutoff,
            expected=target,
        )
        assert result is None, "the locked start independently enforces the retirement cutoff"
    async with sm() as observer:
        assert await tenants.read_tenant_target(observer, tenant_id=row.id) == target
        assert await observer.get(Account, uuid.UUID(int=1)) is not None
        assert await observer.get(TenantRetirement, row.id) is None
        assert tuple(await observer.scalars(select(ErasureWork.request_id))) == ()


@pytest.mark.parametrize(
    "change", ["principal", "missing_parent", "moved_home", "late_batch_link", "after_web"]
)
async def test_locked_relationship_comparisons(db_clean, db_committing_engine, monkeypatch, change):
    from dataclasses import replace

    from daimon.core.stores import erasure_capture, tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        foreign = await make_tenant(writer, workspace_id="2")
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=())
    assert isinstance(start, store.RetirementStart)
    async with sm.begin() as writer:
        account = await make_account(writer, id=account_id, tenant=target)
        if change == "principal":
            principal = await make_platform_principal(
                writer,
                tenant=target,
                account=account,
                platform=target.platform,
                external_id="user-1",
            )

    real_principals = tenant_erasure._lock_principals
    real_accounts = tenant_erasure.lock_capture_accounts
    real_web = tenant_erasure.lock_erasure_web_rows
    real_direct_web = erasure_capture.lock_tenant_erasure_web_rows
    real_discover = tenant_erasure.discover_tenant_capture
    trace = []

    async def principals(session, **kwargs):
        trace.append("principals")
        if change != "after_web":
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != pid
                if change == "principal":
                    await writer.execute(
                        delete(PlatformPrincipal).where(PlatformPrincipal.id == principal.id)
                    )
                elif change == "missing_parent":
                    await writer.execute(delete(Account).where(Account.id == account_id))
                elif change == "moved_home":
                    await writer.execute(
                        update(Account).where(Account.id == account_id).values(tenant_id=foreign.id)
                    )
                else:
                    await make_platform_principal(
                        writer,
                        tenant=foreign,
                        account=account,
                        platform=foreign.platform,
                        external_id="user-2",
                    )
        await real_principals(session, **kwargs)

    async def accounts(session, **kwargs):
        trace.append("accounts")
        return await real_accounts(session, **kwargs)

    async def web(session, **kwargs):
        trace.append("web")
        return await real_web(session, **kwargs)

    async def direct_web(session, **kwargs):
        result = await real_direct_web(session, **kwargs)
        trace.append("direct web")
        return result

    async def discover(session, **kwargs):
        found = await real_discover(session, **kwargs)
        if "direct web" in trace:
            trace.append("post-web projection")
            return replace(found, home_accounts=frozenset())
        return found

    async def unexpected_preservation(session, **kwargs):
        pytest.fail("changed relationships must restart before preservation")

    monkeypatch.setattr(tenant_erasure, "_lock_principals", principals)
    monkeypatch.setattr(tenant_erasure, "lock_capture_accounts", accounts)
    monkeypatch.setattr(tenant_erasure, "lock_erasure_web_rows", web)
    monkeypatch.setattr(erasure_capture, "lock_tenant_erasure_web_rows", direct_web)
    monkeypatch.setattr(tenant_erasure, "discover_tenant_capture", discover)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", unexpected_preservation)
    with pytest.raises(erasure.ErasureMembershipChanged):
        async with sm.begin() as caller:
            if change == "after_web":
                await tenants.delete_tenant(caller, tenant_id=target.id, doors=())
            else:
                await store.purge_batch(
                    caller, start=start, table=Account.__table__, limit=2, doors=()
                )
    assert (
        trace
        == {
            "principal": ["principals"],
            "missing_parent": ["principals", "accounts"],
            "moved_home": ["principals", "accounts"],
            "late_batch_link": ["principals", "accounts", "web"],
            "after_web": ["principals", "accounts", "direct web", "post-web projection"],
        }[change]
    ), "the first applicable relationship comparison owns the refusal"
    async with sm() as observer:
        assert await get_tenant(observer, target.id) is not None
        assert tuple(await observer.scalars(select(ErasureWork.request_id))) == ()
        current = await observer.get(Account, account_id)
        if change == "missing_parent":
            assert current is None
        else:
            assert current is not None
            assert current.tenant_id == (foreign.id if change == "moved_home" else target.id)
        if change == "late_batch_link":
            assert await observer.scalar(select(PlatformPrincipal.tenant_id)) == foreign.id
        elif change == "principal":
            assert await observer.get(PlatformPrincipal, principal.id) is None


@pytest.mark.parametrize("field", ["created_at", "archived_at", "retired_at"])
async def test_provider_reads_require_the_expected_retirement(
    db_clean, db_committing_engine, field
):
    sm = _erasure_sessions(db_committing_engine)
    archive = datetime(2026, 1, 1, tzinfo=UTC)
    completion = archive + timedelta(days=1)
    async with sm.begin() as writer:
        row = await make_tenant(writer, workspace_id="1")
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == row.id)
            .values(archived_at=archive, retired_at=completion)
        )
        writer.add(
            TenantRetirement(tenant_id=row.id, pending={"sessions": ["item-1"]}, created_at=archive)
        )
        target = await tenants.read_tenant_target(writer, tenant_id=row.id)
    assert target is not None
    expected = tenant_retirement.Retirement(target, "discord:1", archive, completion)
    async with sm.begin() as reader:
        batch = await store.read_provider_batch(reader, tenant_id=row.id, expected=expected)
        assert batch is not None
        assert await store.provider_count(reader, expected=expected, batch=batch) == 1
    changed = {
        "created_at": target.created_at + timedelta(microseconds=1),
        "archived_at": archive - timedelta(seconds=1),
        "retired_at": completion + timedelta(seconds=1),
    }
    async with sm.begin() as writer:
        await writer.execute(
            update(Tenant).where(Tenant.id == row.id).values(**{field: changed[field]})
        )
    async with sm.begin() as reader:
        assert await store.read_provider_batch(reader, tenant_id=row.id, expected=expected) is None
        assert await store.provider_count(reader, expected=expected, batch=batch) is None
        assert not await store.lock_item(
            reader, tenant_id=row.id, kind="sessions", item="item-1", batch=batch
        )
        current = await store.read_provider_batch(reader, tenant_id=row.id)
        assert current is not None and current.created_at == batch.created_at
    delete_resource = AsyncMock()
    assert not await tenant_retirement.clean_upstream(
        sm,
        tenant_id=row.id,
        deleters=dict.fromkeys(store.PENDING_KINDS, delete_resource),
        expected=expected,
        batch=current,
    )
    delete_resource.assert_not_awaited()
    async with sm() as observer:
        queue = await observer.get(TenantRetirement, row.id)
        assert queue is not None
        assert (queue.pending, queue.failures, queue.tries, queue.next_attempt_at) == (
            {"sessions": ["item-1"]},
            0,
            {},
            None,
        )


@pytest.mark.parametrize("kind", ["home_only", "platform", "cli"])
async def test_retirement_finish_revisits_an_identity_added_after_the_last_batch(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    kind: str,
) -> None:
    from daimon.core.config import DoorServer
    from daimon.core.stores.tenant_erasure import RetirementNeedsPass
    from sqlalchemy import Table

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as session:
        target = await make_tenant(session, workspace_id="1")
        foreign = await make_tenant(session, workspace_id="2")
        parent = (
            await make_account(session, id=account_id, tenant=foreign)
            if kind != "home_only"
            else None
        )
    expected_work = (
        erasure_work.ErasureWorkRow(
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            account_id,
            "discord:1",
            "records",
            "daimon",
            "https://records.example:443",
            "preview",
        ),
    )
    tables = store.purge_tables()
    assert tables
    batches: list[Table] = []
    finish_outcomes: list[type[RetirementNeedsPass] | bool] = []

    async def insert_identity(session: AsyncSession) -> None:
        finish_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert finish_pid is not None
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != finish_pid
            if kind == "home_only":
                await make_account(writer, id=account_id, tenant=target)
            elif kind == "platform":
                await make_platform_principal(
                    writer,
                    tenant=target,
                    account=parent,
                    platform=target.platform,
                    external_id="user-1",
                )
            else:
                await make_cli_principal(writer, tenant=target, account=parent)

    class ObservedTraversal:
        async def purge_batch(
            self,
            session: AsyncSession,
            *,
            start: store.RetirementStart,
            table: Table,
            limit: int,
            doors: tuple[DoorServer, ...],
        ) -> int | None:
            batches.append(table)
            return await store.purge_batch(
                session, start=start, table=table, limit=limit, doors=doors
            )

        async def finish_retirement(
            self, session: AsyncSession, *, start: store.RetirementStart
        ) -> bool:
            assert batches == tables, "finish follows a complete traversal from the first table"
            batches.clear()
            if not finish_outcomes:
                # The last batch committed. Insert on another connection before
                # finish takes the tenant lock and checks for local identities.
                await insert_identity(session)
            else:
                row = await get_tenant(session, target.id)
                assert row is not None and row.retired_at is None
                work = await erasure_work.for_account(session, account_id=account_id)
                assert work == expected_work, "receiver work precedes the completion mark"
            try:
                finished = await store.finish_retirement(session, start=start)
            except RetirementNeedsPass:
                finish_outcomes.append(RetirementNeedsPass)
                raise
            finish_outcomes.append(finished)
            return finished

    retired = await tenant_retirement.retire(
        sm,
        tenant_id=target.id,
        doors=(make_erasure_receiver(),),
        traversal=ObservedTraversal(),
    )
    assert finish_outcomes == [RetirementNeedsPass, True], (
        "finish refuses to mark retirement while a late local identity exists"
    )
    assert not batches
    assert retired is True
    async with sm() as observer:
        assert await erasure_work.for_account(observer, account_id=account_id) == expected_work
        assert (await observer.get(Account, account_id) is None) is (kind == "home_only")
        assert (
            await observer.scalar(
                select(PlatformPrincipal.id).where(PlatformPrincipal.tenant_id == target.id)
            )
            is None
        )
        assert (
            await observer.scalar(
                select(CliPrincipal.id).where(CliPrincipal.tenant_id == target.id)
            )
            is None
        )


@pytest.mark.parametrize(
    "change",
    [
        "invalid_pair",
        "replaced_before_item",
        "replaced_before_remove",
        "replaced_before_defer",
        "new_retirement_same_queue",
        "invalidated_after_selection",
        "absent_original",
        "unrelated_absent_queue",
    ],
)
async def test_provider_cleanup_is_bound_to_the_observed_queue(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    original_created = datetime(2026, 1, 1, tzinfo=UTC)
    replacement_created = original_created + timedelta(seconds=1)
    tenant_id = uuid.UUID("10000000-0000-0000-0000-000000000001")
    other_id = uuid.UUID("20000000-0000-0000-0000-000000000001")
    async with sm.begin() as session:
        if change not in ("absent_original", "unrelated_absent_queue"):
            await make_tenant(session, workspace_id="1", id=tenant_id)
            archive = None if change == "invalid_pair" else original_created
            await session.execute(
                update(Tenant)
                .where(Tenant.id == tenant_id)
                .values(
                    archived_at=archive,
                    retired_at=original_created,
                )
            )
        session.add(
            TenantRetirement(
                tenant_id=tenant_id,
                pending={"sessions": ["item-1"]},
                created_at=original_created,
            )
        )
        if change == "unrelated_absent_queue":
            session.add(
                TenantRetirement(
                    tenant_id=other_id,
                    pending={"sessions": ["item-1"]},
                    created_at=original_created,
                )
            )
    if change == "unrelated_absent_queue":
        async with sm.begin() as session:
            batch = await store.read_provider_batch(session, tenant_id=other_id)
        assert batch is not None and batch.target is None
        async with sm.begin() as session:
            assert not await store.lock_item(
                session, tenant_id=tenant_id, kind="sessions", item="item-1", batch=batch
            ), "a supplied batch cannot authorize the other absent tenant's identical queue"
            await store.remove_done(
                session, tenant_id=tenant_id, kind="sessions", done={"item-1"}, batch=batch
            )
            await store.defer(session, tenant_id=tenant_id, now=replacement_created, batch=batch)
        async with sm() as observer:
            for id in (tenant_id, other_id):
                queue = await observer.get(TenantRetirement, id)
                assert queue is not None and queue.created_at == original_created
                assert (queue.pending, queue.failures, queue.tries, queue.next_attempt_at) == (
                    {"sessions": ["item-1"]},
                    0,
                    {},
                    None,
                ), "an unrelated supplied batch cannot change either queue"
        return

    async def replace_queue() -> None:
        async with sm.begin() as writer:
            queued = await writer.get(TenantRetirement, tenant_id)
            assert queued is not None
            await writer.delete(queued)
            await writer.flush()
            writer.add(
                TenantRetirement(
                    tenant_id=tenant_id,
                    pending={"sessions": ["item-1"]},
                    created_at=replacement_created,
                )
            )

    real_item = tenant_retirement._clean_item
    real_remove = tenant_retirement._remove
    real_defer = store.defer
    replaced = False

    async def before_item(*args: Any, **kwargs: Any):
        nonlocal replaced
        if change == "replaced_before_item" and not replaced:
            replaced = True
            await replace_queue()
        if change in ("new_retirement_same_queue", "invalidated_after_selection") and not replaced:
            replaced = True
            async with sm.begin() as writer:
                await writer.execute(
                    update(Tenant)
                    .where(Tenant.id == tenant_id)
                    .values(
                        archived_at=replacement_created,
                        retired_at=replacement_created
                        if change == "new_retirement_same_queue"
                        else original_created,
                    )
                )
        return await real_item(*args, **kwargs)

    async def before_remove(*args: Any, **kwargs: Any):
        nonlocal replaced
        if change == "replaced_before_remove" and not replaced:
            replaced = True
            await replace_queue()
        return await real_remove(*args, **kwargs)

    async def before_defer(session: AsyncSession, **kwargs: Any):
        if change == "replaced_before_defer":
            writer_target = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm() as observer:
                assert await observer.scalar(text("SELECT pg_backend_pid()")) != writer_target
            await replace_queue()
        return await real_defer(session, **kwargs)

    monkeypatch.setattr(tenant_retirement, "_clean_item", before_item)
    monkeypatch.setattr(tenant_retirement, "_remove", before_remove)
    monkeypatch.setattr(store, "defer", before_defer)
    calls: list[str] = []

    async def delete_resource(item: str) -> None:
        calls.append(item)
        if change == "replaced_before_defer":
            raise httpx.ConnectError("unavailable")

    deleters = dict.fromkeys(store.PENDING_KINDS, delete_resource)
    await tenant_retirement.clean_upstream(sm, tenant_id=tenant_id, deleters=deleters)
    if change == "invalidated_after_selection":
        assert replaced and calls == [], "the selected batch stops after the lifecycle changes"
        await tenant_retirement.clean_upstream(sm, tenant_id=tenant_id, deleters=deleters)
        assert calls == [], "a fresh scheduler selection rejects completion before archive"
    async with sm() as observer:
        queue = await observer.get(TenantRetirement, tenant_id)
        if change == "absent_original":
            assert calls == ["item-1"] and queue is None, "an original queue can outlive its tenant"
        else:
            assert calls == (
                []
                if change
                in (
                    "invalid_pair",
                    "replaced_before_item",
                    "new_retirement_same_queue",
                    "invalidated_after_selection",
                )
                else ["item-1"]
            ), "only the captured valid generation can authorize provider I/O"
            assert queue is not None, "an old completion cannot remove replacement work"
            assert (queue.pending, queue.failures, queue.tries, queue.next_attempt_at) == (
                {"sessions": ["item-1"]},
                0,
                {},
                None,
            ), "a replacement is not charged, deferred or marked done"
            assert queue.created_at == (
                replacement_created if change.startswith("replaced_before_") else original_created
            )


@pytest.mark.parametrize("kind", ["platform", "cli", "account"])
async def test_tenant_capture_restarts_instead_of_waiting_for_a_child_owner(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        tenant = await make_tenant(writer, workspace_id="1")
        account = await make_account(writer, id=account_id, tenant=tenant)
        if kind == "platform":
            principal = await make_platform_principal(
                writer,
                tenant=tenant,
                account=account,
                platform=tenant.platform,
                external_id="user-1",
            )
            held = (
                select(PlatformPrincipal.id)
                .where(PlatformPrincipal.id == principal.id)
                .with_for_update(read=True)
            )
        elif kind == "cli":
            principal = await make_cli_principal(writer, tenant=tenant, account=account)
            held = (
                select(CliPrincipal.id)
                .where(CliPrincipal.id == principal.id)
                .with_for_update(read=True)
            )
        else:
            held = (
                select(Account.id)
                .where(Account.id == account_id)
                .with_for_update(read=True, key_share=True)
            )

    conflicting_table = {
        "platform": "platform_principals",
        "cli": "cli_principals",
        "account": "accounts",
    }[kind]
    paused = asyncio.Event()
    release = asyncio.Event()
    attempted_defenses: list[str] = []
    attempt_pids: list[int] = []
    db_failures: list[str | None] = []
    original_begin = store.begin_retirement

    async def observe_begin(session: AsyncSession, **kwargs: Any):
        attempt_pids.append(await session.scalar(text("SELECT pg_backend_pid()")))
        try:
            return await original_begin(session, **kwargs)
        except DBAPIError as error:
            db_failures.append(sqlstate(error))
            raise

    async def wait_on_retry(attempt: int) -> None:
        assert attempt == 1, "one contention failure before the competing commit"
        paused.set()
        await release.wait()

    def before_execute(conn, cursor, statement, params, context, executemany):
        if (
            statement.startswith("SELECT")
            and f"FROM {conflicting_table}" in statement
            and "FOR UPDATE" in statement
        ):
            assert "NOWAIT" in statement, "child verification must refuse before waiting"
            attempted_defenses.append(statement)
        if statement.lstrip().startswith(("INSERT INTO tenant_retirements", "UPDATE tenants SET")):
            assert attempted_defenses, "verify the contested owner before any start mutation"

    monkeypatch.setattr(store, "begin_retirement", observe_begin)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", wait_on_retry)
    engine = db_committing_engine.sync_engine
    first_stage = asyncio.Event()

    async def retire():
        try:
            return await tenant_retirement.retire(
                sm, tenant_id=tenant.id, doors=(make_erasure_receiver(),)
            )
        except Exception as error:
            return error
        finally:
            first_stage.set()

    async def paused_or_finished():
        await paused.wait()
        first_stage.set()

    event.listen(engine, "before_cursor_execute", before_execute)
    try:
        async with asyncio.TaskGroup() as tasks:
            async with sm.begin() as writer:
                writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                assert await writer.scalar(held) is not None
                task = tasks.create_task(retire())
                waiting = tasks.create_task(paused_or_finished())
                async with asyncio.timeout(30):
                    await first_stage.wait()
                waiting.cancel()
                if paused.is_set():
                    assert writer_pid != attempt_pids[0], (
                        "the two writers own different connections"
                    )
                    assert db_failures == ["55P03"]
                    probe = (
                        select(Tenant.id)
                        .where(Tenant.id == tenant.id)
                        .with_for_update(read=True, key_share=True, nowait=True)
                    )
                    assert await writer.scalar(probe) == tenant.id, (
                        "the failed attempt released the lifecycle lock before pausing"
                    )
            release.set()
        result = task.result()
        if isinstance(result, Exception):
            raise result
        assert paused.is_set(), "the conflicting child owner caused a rollback and retry"
        assert result is True
    finally:
        event.remove(engine, "before_cursor_execute", before_execute)
    assert len(attempt_pids) == 2, "the retry repeated discovery in a fresh attempt"
    async with sm() as observer:
        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )


@pytest.mark.parametrize("state", ["55P03", "40P01"])
@pytest.mark.parametrize("exhausted", [False, True])
async def test_retirement_capture_retries_database_locks_before_translation(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
    exhausted: bool,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=uuid.UUID(int=1), tenant=target)
    attempts: list[AsyncSession] = []
    failures: list[DBAPIError] = []
    pause = AsyncMock()
    ensure = erasure_work.ensure_work

    async def record(session: AsyncSession, **kwargs: Any):
        attempts.append(session)
        if exhausted or len(attempts) == 1:
            try:
                await session.execute(
                    text(f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{state}'; END $$")
                )
            except DBAPIError as error:
                failures.append(error)
                raise
        return await ensure(session, **kwargs)

    assert erasure.PURGE_ATTEMPTS == 5, "retirement uses the shared production budget"
    monkeypatch.setattr(erasure_work, "ensure_work", record)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    monkeypatch.setattr(erasure, "PURGE_ATTEMPTS", 2)

    async def start_only(*args: Any, **kwargs: Any):
        raise RuntimeError("stop after start")

    monkeypatch.setattr(store, "purge_batch", start_only)
    (outcome,) = await asyncio.gather(
        tenant_retirement.retire(sm, tenant_id=target.id, doors=(make_erasure_receiver(),)),
        return_exceptions=True,
    )
    assert len(attempts) == 2 and attempts[0] is not attempts[1], (
        "the interrupted capture starts a fresh attempt"
    )
    pause.assert_awaited_once_with(1)
    assert [sqlstate(error) for error in failures] == ([state, state] if exhausted else [state])
    async with sm() as observer:
        work = await erasure_work.for_account(observer, account_id=uuid.UUID(int=1))
        if exhausted:
            assert isinstance(outcome, StoreError) and str(outcome) == (
                "The tenant is busy. The current step was rolled back. Run the command again."
            )
            assert outcome.__cause__ is failures[-1]
            assert work == ()
        else:
            assert isinstance(outcome, RuntimeError) and str(outcome) == "stop after start"
            assert work == (
                erasure_work.ErasureWorkRow(
                    uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                    uuid.UUID(int=1),
                    "discord:1",
                    "records",
                    "daimon",
                    "https://records.example:443",
                    "preview",
                ),
            )


@pytest.mark.parametrize(
    "failure",
    [
        "configuration",
        "malformed_work",
        "42501",
        "57014",
        "23001",
        "23503",
        "23505",
        "23514",
        "driver_timeout",
        "pool_timeout",
    ],
)
async def test_retirement_does_not_retry_permanent_capture_failures(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=uuid.UUID(int=1), tenant=target)

    attempts: list[AsyncSession] = []
    pause = AsyncMock()
    errors = {
        "configuration": ValueError("invalid receiver origin"),
        "malformed_work": StoreError("invalid saved work"),
        "driver_timeout": TimeoutError("driver timed out"),
        "pool_timeout": PoolTimeoutError("pool timed out"),
    }

    async def fail(session: AsyncSession, **kwargs: Any):
        attempts.append(session)
        if failure in errors:
            raise errors[failure]
        await session.execute(
            text(f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{failure}'; END $$")
        )

    monkeypatch.setattr(erasure_work, "ensure_work", fail)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    (outcome,) = await asyncio.gather(
        tenant_retirement.retire(sm, tenant_id=target.id, doors=(make_erasure_receiver(),)),
        return_exceptions=True,
    )
    assert len(attempts) == 1, "permanent recording failure stops after the first capture attempt"
    assert isinstance(outcome, StoreError) and str(outcome) == (
        "Could not save connected-server deletion requests. The current step was rolled back."
    )
    pause.assert_not_awaited()
    async with sm() as observer:
        row = await get_tenant(observer, target.id)
        assert row is not None and row.archived_at is None
        assert await observer.get(Account, uuid.UUID(int=1)) is not None
        assert await erasure_work.pending_ids(observer) == ()
        assert await store.get_work(observer, tenant_id=target.id) is None


@pytest.mark.parametrize(
    ("case", "operation", "enrolled"),
    [
        *(
            (case, operation, enrolled)
            for case in ("unknown", "whitespace", "empty", "linked_empty_doors")
            for operation in ("start", "identity", "direct", "protected")
            for enrolled in (False, True)
        ),
        ("direct_zero_accounts", "direct", False),
        ("direct_zero_accounts", "direct", True),
        ("bootstrap_only", "direct", False),
        ("bootstrap_only", "direct", True),
        ("direct_zero_accounts", "protected", False),
        ("direct_zero_accounts", "protected", True),
        ("cli", "direct", True),
        ("web", "direct", True),
    ],
)
async def test_tenant_capture_rejects_bad_persisted_workspace(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    case: str,
    operation: str,
    enrolled: bool,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    clock = datetime(2026, 1, 1, tzinfo=UTC)
    if case == "bootstrap_only":
        target_id = (await provision_tenant(sm, platform="discord", workspace_id="1")).tenant_id
    else:
        async with sm.begin() as writer:
            row = await make_tenant(
                writer,
                platform=case if case in ("cli", "web") else "discord",
                workspace_id="1",
            )
            target_id = row.id
    async with sm.begin() as writer:
        row = await get_tenant(writer, target_id)
        assert row is not None
        if case in ("whitespace", "bootstrap_only", "direct_zero_accounts"):
            await writer.execute(
                update(Tenant).where(Tenant.id == target_id).values(external_id="item 1")
            )
        elif case == "unknown":
            await writer.execute(
                update(Tenant).where(Tenant.id == target_id).values(platform="unknown")
            )
        elif case == "empty":
            await writer.execute(
                update(Tenant).where(Tenant.id == target_id).values(external_id="")
            )
        if case == "linked_empty_doors":
            foreign = await make_tenant(writer, workspace_id="item 2")
            account = await make_account(writer, id=uuid.UUID(int=1), tenant=row)
            await make_platform_principal(
                writer,
                platform=row.platform,
                external_id="user-1",
                tenant=foreign,
                account=account,
            )
        elif operation == "identity":
            await make_account(writer, id=uuid.UUID(int=1), tenant=row)
        if operation in ("identity", "protected"):
            await writer.execute(
                update(Tenant)
                .where(Tenant.id == target_id)
                .values(
                    archived_at=clock,
                    retired_at=clock if operation == "protected" else None,
                )
            )
        target = await tenants.read_tenant_target(writer, tenant_id=target_id)
        assert target is not None

    doors = (make_erasure_receiver(),) if enrolled else ()
    if case in ("cli", "web"):
        async with sm.begin() as session:
            await tenants.delete_tenant(session, tenant_id=target_id, doors=doors)
        async with sm() as observer:
            assert await erasure_work.pending_ids(observer) == ()
            assert await get_tenant(observer, target_id) is None
        return

    attempted_writes = []

    def observe_writes(conn, cursor, statement, params, context, executemany):
        if statement.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            attempted_writes.append(statement.split(None, 2)[1])

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_writes)
    try:
        with pytest.raises((StoreError, DBAPIError)) as failure:
            async with sm.begin() as session:
                if operation == "start":
                    await store.begin_retirement(session, tenant_id=target_id, doors=doors)
                elif operation == "identity":
                    start = store.RetirementStart(target, None, clock)
                    await tenant_erasure.delete_identity_batch(
                        session,
                        start=start,
                        table=Account.__table__,
                        limit=2,
                        doors=doors,
                    )
                elif operation == "protected":
                    completed = tenant_erasure.Retirement(target, None, clock, clock)
                    counts = await tenants.get_tenant_dependent_counts(session, tenant_id=target_id)
                    review = tenant_erasure.OperatorReview(target, Decimal("0"), counts, True, True)
                    await tenants.delete_retired_tenant(
                        session, retirement=completed, doors=doors, review=review
                    )
                else:
                    await tenants.delete_tenant(session, tenant_id=target_id, doors=doors)
    finally:
        event.remove(engine, "before_cursor_execute", observe_writes)
    assert isinstance(failure.value, StoreError), (
        "invalid persisted workspace identity must refuse recording before database cleanup"
    )
    assert str(failure.value) == (
        "Could not save connected-server deletion requests. The current step was rolled back."
    )
    assert attempted_writes == [], (
        "malformed workspace identity refuses recording before cleanup SQL"
    )
    async with sm() as observer:
        assert await tenants.read_tenant_target(observer, tenant_id=target_id) == target
        assert await store.get_work(observer, tenant_id=target_id) is None
        assert await erasure_work.pending_ids(observer) == ()


async def test_account_batch_revisits_a_late_local_principal(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.stores.tenant_erasure import RetirementNeedsPass

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        tenant = await make_tenant(writer, workspace_id="1")
        account = await make_account(writer, id=account_id, tenant=tenant)
    real = store.purge_batch
    first = store.purge_tables()[0]
    steps = []
    principal_ids = []
    restarted = False

    async def insert_before_account_delete(session, **kwargs):
        nonlocal restarted
        table = kwargs["table"]
        steps.append(table)
        if table is Account.__table__ and not principal_ids:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != pid
                late = await make_platform_principal(
                    writer,
                    tenant=tenant,
                    platform=tenant.platform,
                    account=account,
                    external_id="user-1",
                )
                principal_ids.append(late.id)
        try:
            return await real(session, **kwargs)
        except RetirementNeedsPass:
            assert table is Account.__table__, (
                "the verified account batch identifies the dependency first"
            )
            restarted = True
            raise

    monkeypatch.setattr(store, "purge_batch", insert_before_account_delete)
    (result,) = await asyncio.gather(
        tenant_retirement.retire(sm, tenant_id=tenant.id, doors=(make_erasure_receiver(),)),
        return_exceptions=True,
    )
    assert restarted, "the restricted account delete was not attempted before revisiting principals"
    second_pass = steps[steps.index(Account.__table__) + 1 :]
    assert second_pass and second_pass[0] is first, (
        "the second traversal starts at the first purge table"
    )
    assert Account.__table__ in second_pass
    assert PlatformPrincipal.__table__ in second_pass[: second_pass.index(Account.__table__)], (
        "the second traversal revisits platform principals before accounts"
    )
    assert [index for index, table in enumerate(steps) if table is first] == [
        0,
        steps.index(Account.__table__) + 1,
    ]
    assert result is True, (
        "the restarted traversal removes the verified local principal and account"
    )
    async with sm() as observer:
        assert await observer.get(Account, account_id) is None
        assert await observer.get(PlatformPrincipal, principal_ids[0]) is None
        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )


@pytest.mark.parametrize("kind", ["platform", "cli", "account"])
async def test_identity_batch_rechecks_an_empty_selection(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    table = {
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
    }[kind]
    doors = (make_erasure_receiver(),)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        foreign = await make_tenant(writer, workspace_id="2")
        parent = (
            await make_account(writer, id=account_id, tenant=foreign) if kind != "account" else None
        )
    async with sm.begin() as session:
        start = await store.begin_retirement(session, tenant_id=target.id, doors=doors)
    assert isinstance(start, store.RetirementStart)
    projected = asyncio.Event()
    release = asyncio.Event()
    attempt_pid = None
    observations = []
    discover = tenant_erasure.discover_identity_batch
    preserve = tenant_erasure.preserve_tenant_receivers
    preservation = []

    async def pause_empty(session, **kwargs):
        nonlocal attempt_pid
        batch = await discover(session, **kwargs)
        observations.append(batch.selected_ids)
        if not projected.is_set():
            assert batch.selected_ids == ()
            attempt_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            projected.set()
            await release.wait()
        return batch

    async def note_preservation(session, **kwargs):
        preservation.append(kwargs["capture"])
        await preserve(session, **kwargs)

    async def attempt():
        try:
            async with sm.begin() as session:
                return await tenant_erasure.delete_identity_batch(
                    session,
                    start=start,
                    table=table,
                    limit=2,
                    doors=doors,
                )
        except erasure.ErasureMembershipChanged as moved:
            return moved

    monkeypatch.setattr(tenant_erasure, "discover_identity_batch", pause_empty)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", note_preservation)
    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(attempt())
        await projected.wait()
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != attempt_pid
            if kind == "account":
                identity = await make_account(writer, id=account_id, tenant=target)
            elif kind == "platform":
                identity = await make_platform_principal(
                    writer,
                    tenant=target,
                    platform=target.platform,
                    account=parent,
                    external_id="user-1",
                )
            else:
                identity = await make_cli_principal(writer, tenant=target, account=parent)
        release.set()
    assert isinstance(first.result(), erasure.ErasureMembershipChanged), (
        "the locked empty comparison exits immediately"
    )
    assert observations == [(), (identity.id,)]
    assert preservation == []
    async with sm() as observer:
        assert await erasure_work.for_account(observer, account_id=account_id) == ()
        assert (
            await observer.scalar(select(table.c.id).where(table.c.id == identity.id))
            == identity.id
        )

    assert await attempt() == 1
    async with sm() as observer:
        assert await observer.scalar(select(table.c.id).where(table.c.id == identity.id)) is None
        assert await erasure_work.for_account(observer, account_id=account_id) == (
            erasure_work.ErasureWorkRow(
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                account_id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        )


@pytest.mark.parametrize("stop_at", ["generic", "platform", "cli", "account", "finish"])
@pytest.mark.parametrize("automatic", [False, True], ids=["manual", "automatic"])
@pytest.mark.parametrize(
    "generation", ["same", "missing", "new_creation", "restored", "other_archive", "invalid_pair"]
)
async def test_two_retirements_recognize_the_same_completion(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    stop_at: str,
    automatic: bool,
    generation: str,
) -> None:
    from daimon.core.stores.tenant_erasure import TenantMissingError

    limit_retirement_phase_tables(monkeypatch)
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    old = datetime(2026, 1, 1, tzinfo=UTC)
    doors = (make_erasure_receiver(),)
    async with sm.begin() as writer:
        row = await make_tenant(writer, workspace_id="1")
        await _archive(writer, row.id, old)
        await make_account(writer, id=account_id, tenant=row)
        target = await tenants.read_tenant_target(writer, tenant_id=row.id)
    assert target is not None
    selected = {
        "generic": next(
            table for table in store.purge_tables() if not store.is_identity_table(table)
        ),
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
    }
    paused = asyncio.Event()
    release = asyncio.Event()
    loser: AsyncSession | None = None
    loser_pid: int | None = None
    loser_task: asyncio.Task | None = None
    stopped_transaction = None
    observed: list[object] = []
    completed: list[tenant_retirement.Retirement | None] = []
    later_batches = []
    scrubbed: list[uuid.UUID] = []
    real_batch = store.purge_batch
    real_finish = store.finish_retirement
    real_completed = store.completed_retirement
    real_scrub = store._scrub

    async def hold(session):
        nonlocal loser, loser_pid, stopped_transaction
        loser = session
        stopped_transaction = session.sync_session.get_transaction()
        assert stopped_transaction is not None
        loser_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        paused.set()
        await release.wait()

    async def stopped_at(session, operation, kwargs):
        await hold(session)
        try:
            outcome = await operation(session, **kwargs)
        except TenantMissingError as missing:
            observed.append(missing)
            raise
        observed.append(outcome)
        return outcome

    async def at_batch(session, **kwargs):
        if asyncio.current_task() is loser_task:
            if loser is not None:
                later_batches.append(kwargs["table"].name)
            if kwargs["table"] is selected.get(stop_at):
                return await stopped_at(session, real_batch, kwargs)
        return await real_batch(session, **kwargs)

    async def at_finish(session, **kwargs):
        if asyncio.current_task() is loser_task and stop_at == "finish":
            return await stopped_at(session, real_finish, kwargs)
        return await real_finish(session, **kwargs)

    async def at_completion(session, **kwargs):
        if session is loser:
            assert session.sync_session.get_transaction() is stopped_transaction, (
                "completion is read in the identical stopped transaction"
            )
            result = await real_completed(session, **kwargs)
            completed.append(result)
            return result
        return await real_completed(session, **kwargs)

    async def at_scrub(session, tenant_id):
        scrubbed.append(tenant_id)
        assert await session.scalar(text("SELECT pg_backend_pid()")) != loser_pid
        await real_scrub(session, tenant_id)

    monkeypatch.setattr(store, "purge_batch", at_batch)
    monkeypatch.setattr(store, "finish_retirement", at_finish)
    monkeypatch.setattr(store, "completed_retirement", at_completion)
    monkeypatch.setattr(store, "_scrub", at_scrub)
    async with asyncio.TaskGroup() as tasks:
        loser_task = tasks.create_task(
            tenant_retirement.retire_with_result(
                sm,
                tenant_id=row.id,
                doors=doors,
                expected=target if automatic else None,
                archived_before=old + timedelta(days=1) if automatic else None,
            )
        )
        async with asyncio.timeout(30):
            await paused.wait()
        winner = await tenant_retirement.retire_with_result(sm, tenant_id=row.id, doors=doors)
        assert winner is not None
        if generation != "same":
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != loser_pid
                if generation == "missing":
                    await tenants.delete_tenant(writer, tenant_id=row.id, doors=())
                else:
                    replacement = {
                        "new_creation": {"created_at": row.created_at + timedelta(seconds=1)},
                        "restored": {"archived_at": None, "retired_at": None},
                        "other_archive": {"archived_at": old - timedelta(seconds=1)},
                        "invalid_pair": {"retired_at": old - timedelta(seconds=1)},
                    }[generation]
                    await writer.execute(
                        update(Tenant).where(Tenant.id == row.id).values(**replacement)
                    )
        release.set()

    if generation == "same":
        assert loser_task.result() == winner and completed == [winner], (
            "both operators observe the same committed completion before the stopped transaction ends"
        )
    else:
        assert loser_task.result() is None, (
            "an altered or missing generation cannot match the old start"
        )
        assert completed == ([] if generation == "missing" else [None])
    if generation == "missing":
        assert len(observed) == 1 and isinstance(observed[0], TenantMissingError)
        assert str(observed[0]) == f"tenant {row.id} not found"
    else:
        assert observed == [False if stop_at == "finish" else None]
    assert later_batches == [], "a stopped operation performs no later batch"
    assert scrubbed == [row.id]
    assert (winner.archived_at, winner.workspace) == (old, "discord:1")
    async with sm() as observer:
        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )


@pytest.mark.parametrize("kind", ["platform", "cli", "account"])
@pytest.mark.parametrize("state", ["selected", "empty", "stopped"])
async def test_identity_batch_takes_no_parent_fence_after_still_retiring(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    state: str,
) -> None:
    from daimon.core.stores import tenant_erasure
    from daimon.testing.factories import make_web_person

    sm = _erasure_sessions(db_committing_engine)
    smaller, larger = uuid.UUID(int=1), uuid.UUID(int=2)
    table = {
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
    }[kind]
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        home = await make_tenant(writer, workspace_id="2")
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=())
    assert isinstance(start, store.RetirementStart)

    ids = set()
    async with sm.begin() as writer:
        if state != "empty":
            for account_id in (larger, smaller):
                account = await make_account(
                    writer, id=account_id, tenant=target if kind == "account" else home
                )
                if kind == "platform":
                    principal = await make_platform_principal(
                        writer,
                        tenant=target,
                        account=account,
                        platform=target.platform,
                        external_id=f"user-{account_id.int}",
                    )
                    ids.add(principal.id)
                elif kind == "cli":
                    principal = await make_cli_principal(
                        writer, tenant=target, account=account, os_user=f"user-{account_id.int}"
                    )
                    ids.add(principal.id)
                else:
                    await make_web_person(writer, tenant=target, account=account)
                    ids.add(account_id)
        if state == "stopped":
            await writer.execute(
                update(Tenant).where(Tenant.id == target.id).values(archived_at=None)
            )

    trace = []
    deleted = []
    decisions = []
    real_selection = tenant_erasure.discover_identity_batch
    real_decision = tenant_erasure.still_retiring

    async def selection(session, **kwargs):
        batch = await real_selection(session, **kwargs)
        trace.append("selection")
        assert batch.selected_ids == tuple(sorted(ids)), (
            "bounded selection returns the independently seeded IDs"
        )
        return batch

    def decision(tenant, **kwargs):
        accepted = real_decision(tenant, **kwargs)
        trace.append("lifecycle decision")
        decisions.append(accepted)
        return accepted

    def sql(conn, cursor, statement, params, context, executemany):
        if "pg_advisory_xact_lock(" in statement:
            trace.append(uuid.UUID(params[0]))
        elif "FOR UPDATE" in statement:
            for name in (
                "tenants",
                "platform_principals",
                "cli_principals",
                "accounts",
                "web_sessions",
                "web_people",
            ):
                if f"FROM {name} " in statement.replace("\n", " "):
                    if name != "tenants":
                        assert "NOWAIT" in statement, f"{name} must use a nonblocking row lock"
                    trace.append(name)
                    break
        elif statement.startswith("INSERT INTO erasure_work"):
            trace.append("work")
        elif statement.startswith(f"DELETE FROM {table.name}"):
            trace.append("delete")
            deleted.append((statement, params))

    monkeypatch.setattr(tenant_erasure, "discover_identity_batch", selection)
    monkeypatch.setattr(tenant_erasure, "still_retiring", decision)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", sql)
    try:
        async with sm.begin() as session:
            removed = await store.purge_batch(
                session, start=start, table=table, limit=2, doors=(make_erasure_receiver(),)
            )
    finally:
        event.remove(engine, "before_cursor_execute", sql)

    expected = ["selection"]
    if state != "empty":
        expected.extend((smaller, larger))
    expected.extend(("tenants", "lifecycle decision"))
    if state != "stopped":
        expected.append("selection")
    if state == "selected":
        expected.extend(
            {
                "platform": ("platform_principals", "accounts"),
                "cli": ("cli_principals", "accounts"),
                "account": ("accounts", "web_sessions", "web_people"),
            }[kind]
        )
        expected.extend(("selection", "work", "work", "delete"))
    assert trace == expected, (
        "all selected privacy fences precede tenant U and the locked lifecycle decision"
    )
    assert decisions == [state != "stopped"]
    assert removed == {"selected": 2, "empty": 0, "stopped": None}[state]
    if state == "selected":
        [(statement, params)] = deleted
        assert "RETURNING" in statement and "ctid" not in statement and "SELECT" not in statement
        assert set(params) == {target.id, *ids}, "delete uses precisely the verified IDs"
    else:
        assert deleted == [], "an empty or stopped batch submits no delete"

    async with sm() as observer:
        remaining = set(
            await observer.scalars(select(table.c.id).where(table.c.tenant_id == target.id))
        )
        assert remaining == (ids if state == "stopped" else set())
        assert tuple(
            await observer.scalars(select(ErasureWork.account_id).order_by(ErasureWork.account_id))
        ) == ((smaller, larger) if state == "selected" else ()), (
            "only selected identities contribute receiver work"
        )


async def test_two_retiring_workspaces_lock_shared_accounts_in_the_same_order(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    smaller, larger = uuid.UUID(int=1), uuid.UUID(int=2)
    async with sm.begin() as writer:
        first = await make_tenant(writer, workspace_id="1")
        second = await make_tenant(writer, workspace_id="2")
        home = await make_tenant(writer, workspace_id="3")
        large_account = await make_account(writer, id=larger, tenant=home)
        small_account = await make_account(writer, id=smaller, tenant=home)
        for tenant, accounts in (
            (first, (large_account, small_account)),
            (second, (small_account, large_account)),
        ):
            for principal_id, account in enumerate(accounts, start=1):
                principal = await make_platform_principal(
                    writer,
                    tenant=tenant,
                    platform=tenant.platform,
                    external_id=f"user-{principal_id}",
                    account=account,
                )
                await writer.execute(
                    update(PlatformPrincipal)
                    .where(PlatformPrincipal.id == principal.id)
                    .values(id=uuid.UUID(int=(10 if tenant == first else 20) + principal_id))
                )

    held, waiting, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    real_lock = tenant_erasure.lock_account
    attempts: dict[str, list[uuid.UUID]] = {"first": [], "second": []}
    pids: dict[str, int] = {}

    async def lock(session, *, account_id):
        task = asyncio.current_task()
        assert task is not None
        name = task.get_name()
        if name in attempts and not release.is_set():
            attempts[name].append(account_id)
            assert attempts[name] == [smaller], (
                "both retirements first attempt the smallest shared UUID"
            )
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            pids[name] = pid
            if name == "first":
                await real_lock(session, account_id=account_id)
                held.set()
                await release.wait()
                return
            waiting.set()
        await real_lock(session, account_id=account_id)

    monkeypatch.setattr(tenant_erasure, "lock_account", lock)
    doors = (make_erasure_receiver(), make_erasure_receiver("discord:2"))
    async with asyncio.TaskGroup() as tasks:
        first_retirement = tasks.create_task(
            tenant_retirement.retire_with_result(sm, tenant_id=first.id, doors=doors), name="first"
        )
        async with asyncio.timeout(30):
            await held.wait()
        second_retirement = tasks.create_task(
            tenant_retirement.retire_with_result(sm, tenant_id=second.id, doors=doors),
            name="second",
        )
        async with asyncio.timeout(30):
            await waiting.wait()
        assert attempts == {"first": [smaller], "second": [smaller]}
        async with sm.begin() as observer:
            pid = await observer.scalar(text("SELECT pg_backend_pid()"))
            assert len({pid, *pids.values()}) == 3, "the writers and probe have separate backends"
            probe = text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:id, 0))")
            assert await observer.scalar(probe, {"id": str(smaller)}) is False, (
                "the first operation holds the smallest fence"
            )
            assert await observer.scalar(probe, {"id": str(larger)}) is True, (
                "neither operation holds the later fence"
            )
        release.set()

    assert first_retirement.result() is not None and second_retirement.result() is not None
    async with sm() as observer:
        assert set(await observer.scalars(select(Account.id))) == {smaller, larger}
        assert tuple(await observer.scalars(select(PlatformPrincipal.id))) == ()
        work = tuple(
            await observer.execute(
                select(
                    ErasureWork.account_id,
                    ErasureWork.workspace,
                    ErasureWork.server,
                    ErasureWork.issuer,
                    ErasureWork.origin,
                    ErasureWork.op,
                ).order_by(ErasureWork.account_id, ErasureWork.workspace)
            )
        )
        assert work == (
            (smaller, "discord:1", "records", "daimon", "https://records.example:443", "preview"),
            (smaller, "discord:2", "records", "daimon", "https://records.example:443", "preview"),
            (larger, "discord:1", "records", "daimon", "https://records.example:443", "preview"),
            (larger, "discord:2", "records", "daimon", "https://records.example:443", "preview"),
        ), "both captures keep one obligation per account and route"
        assert await erasure_work.pending_ids(observer) == ()


@pytest.mark.parametrize("kind", ["platform", "cli"])
@pytest.mark.parametrize("tenant_step", ["start", "principal_batch", "account_batch"])
@pytest.mark.parametrize("winner", ["account", "tenant"])
@pytest.mark.parametrize("commit", [True, False], ids=["committed", "aborted"])
async def test_retirement_and_account_purge_have_one_receiver_obligation(
    db_clean, db_committing_engine, monkeypatch, settings, kind, tenant_step, winner, commit
):
    from daimon.core import erasure_queue, purge
    from daimon.core.config import McpIdentitySettings
    from daimon.core.stores import privacy_session_deletes, tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    saved = erasure_work.ErasureWorkRow(
        request_id,
        account_id,
        "discord:1",
        "records",
        "daimon",
        "https://records.example:443",
        "preview",
    )
    doors = (make_erasure_receiver(),)
    settings = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings(servers=list(doors))}
    )
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        surviving = await make_tenant(writer, workspace_id="2")
        parent = await make_account(
            writer, id=account_id, tenant=target if tenant_step == "account_batch" else surviving
        )
        if kind == "platform":
            principal_model = PlatformPrincipal
            principal = await make_platform_principal(
                writer,
                tenant=target,
                account=parent,
                platform=target.platform,
                external_id="user-1",
            )
        else:
            principal_model = CliPrincipal
            principal = await make_cli_principal(writer, tenant=target, account=parent)
    if tenant_step != "start":
        async with sm.begin() as writer:
            start = await store.begin_retirement(writer, tenant_id=target.id, doors=())
        assert isinstance(start, store.RetirementStart)
        if tenant_step == "account_batch":
            async with sm.begin() as writer:
                assert (
                    await store.purge_batch(
                        writer, start=start, table=principal_model.__table__, limit=2, doors=doors
                    )
                    == 1
                )
            async with sm() as observer:
                assert await erasure_work.for_account(observer, account_id=account_id) == (saved,)
                assert await erasure_work.pending_ids(observer) == ()

    winner_locked, release_winner = asyncio.Event(), asyncio.Event()
    loser_probed, allow_loser = asyncio.Event(), asyncio.Event()
    abort = RuntimeError("abort the first writer at commit")
    real_lock = privacy_session_deletes.lock_account
    winner_pid = None
    loser_pid = None
    winner_commits = 0
    restarts = []
    exchange = AsyncMock(return_value=True)
    monkeypatch.setattr(erasure_queue, "exchange_erasure", exchange)

    async def lock(session, *, account_id):
        nonlocal winner_pid, loser_pid
        task = asyncio.current_task()
        assert task is not None
        if task.get_name() == winner and not winner_locked.is_set():
            await real_lock(session, account_id=account_id)
            winner_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            winner_locked.set()
            await release_winner.wait()
            return
        if not loser_probed.is_set():
            loser_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert loser_pid != winner_pid, "the competing operations use distinct backends"
            assert (
                await session.scalar(
                    text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:id, 0))"),
                    {"id": str(account_id)},
                )
                is False
            ), "the competing writer cannot pass the held account fence"
            loser_probed.set()
            await allow_loser.wait()
        await real_lock(session, account_id=account_id)

    class CompetingSession(AsyncSession):
        async def commit(self):
            nonlocal winner_commits
            task = asyncio.current_task()
            assert task is not None
            if task.get_name() == winner:
                winner_commits += 1
                assert await erasure_work.for_account(self, account_id=account_id) == (saved,), (
                    "the winner actually captured or retained the obligation before commit"
                )
                if not commit:
                    raise abort
            await super().commit()

    competing = async_sessionmaker(
        db_committing_engine, class_=CompetingSession, expire_on_commit=False
    )
    monkeypatch.setattr(privacy_session_deletes, "lock_account", lock)
    monkeypatch.setattr(tenant_erasure, "lock_account", lock)

    async def tenant_transaction():
        async with competing() as session:
            await session.begin()
            if tenant_step == "start":
                outcome = await store.begin_retirement(session, tenant_id=target.id, doors=doors)
            else:
                table = (
                    Account.__table__
                    if tenant_step == "account_batch"
                    else principal_model.__table__
                )
                outcome = await store.purge_batch(
                    session, start=start, table=table, limit=2, doors=doors
                )
            await session.commit()
            return outcome

    async def operate(which):
        try:
            if which == "tenant":
                try:
                    return await tenant_transaction()
                except erasure.ErasureMembershipChanged as changed:
                    restarts.append(changed)
                    return await tenant_transaction()
            declarations = (
                () if winner == "tenant" and commit and tenant_step == "principal_batch" else doors
            )
            confirmation = (
                purge.ChatConfirmation(target.id, "discord", "user-1")
                if winner == "tenant" and commit and tenant_step == "account_batch"
                else None
            )
            return await purge.purge_account(
                sm=competing,
                account_id=account_id,
                doors=declarations,
                confirmation=confirmation,
            )
        except (RuntimeError, purge.StalePurgeConfirmation) as error:
            return error

    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        winning = tasks.create_task(operate(winner), name=winner)
        await winner_locked.wait()
        other = "tenant" if winner == "account" else "account"
        losing = tasks.create_task(operate(other), name=other)
        await loser_probed.wait()
        async with sm() as observer:
            assert await observer.scalar(text("SELECT pg_backend_pid()")) not in (
                winner_pid,
                loser_pid,
            )
            assert await observer.get(Account, account_id) is not None
            assert await erasure_work.pending_ids(observer) == ()
        assert await erasure_queue.sweep_erasure(
            sm,
            settings=settings,
            signer=None,
            clock=lambda: datetime(2026, 1, 1, tzinfo=UTC),
            stopping=lambda: False,
            may_dispatch=AsyncMock(return_value=True),
        )
        exchange.assert_not_awaited()
        release_winner.set()
        winner_result = await winning
        assert (winner_result is abort) is not commit, (
            "the injected pre-commit abort has no durable result"
        )
        async with sm() as observer:
            account_removed = commit and (winner == "account" or tenant_step == "account_batch")
            principal_removed = (
                tenant_step == "account_batch"
                or commit
                and (winner == "account" or tenant_step == "principal_batch")
            )
            assert (await observer.get(Account, account_id) is None) is account_removed
            assert (await observer.get(principal_model, principal.id) is None) is principal_removed
            work = await erasure_work.for_account(observer, account_id=account_id)
            assert work == ((saved,) if commit or tenant_step == "account_batch" else ()), (
                "the losing operation observes work only from committed capture"
            )
            assert await erasure_work.pending_ids(observer) == (
                (request_id,) if account_removed else ()
            )
        allow_loser.set()

    assert winner_commits == 1
    loser_result = losing.result()
    if winner == "tenant" and commit and tenant_step == "account_batch":
        assert isinstance(loser_result, purge.StalePurgeConfirmation), (
            "an interactive purge cannot report a second successful account deletion"
        )
    elif winner == "account":
        assert not isinstance(loser_result, BaseException)
        if commit:
            assert len(restarts) == 1, (
                "an account purge winning the fence invalidates B's original projection"
            )
            if tenant_step != "start":
                assert loser_result == 0
    else:
        assert isinstance(loser_result, purge.AccountPurgeResult)
        assert loser_result.receiver_cleanup_queued is True
    if commit or winner == "tenant":
        async with sm() as observer:
            assert await observer.get(Account, account_id) is None
            assert await observer.get(principal_model, principal.id) is None
            assert await erasure_work.for_account(observer, account_id=account_id) == (saved,)
            assert await erasure_work.pending_ids(observer) == (request_id,)
    else:
        async with sm() as observer:
            assert (await observer.get(Account, account_id) is None) is (
                tenant_step == "account_batch"
            )
            assert (await observer.get(principal_model, principal.id) is None) is (
                tenant_step != "start"
            )
            assert await erasure_work.for_account(observer, account_id=account_id) == (saved,)
            assert await erasure_work.pending_ids(observer) == (
                (request_id,) if tenant_step == "account_batch" else ()
            )


@pytest.mark.parametrize(
    "operation", ["two_direct", "two_starts", "account_batches", "purge_against_start"]
)
async def test_github_cleanup_serializes_the_last_links(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    from daimon.core import purge

    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as writer:
        first = await make_tenant(writer, workspace_id="1")
        second = await make_tenant(writer, workspace_id="2")
        third = await make_tenant(writer, workspace_id="3")
    starts = {}
    if operation == "account_batches":
        for tenant in (first, second):
            async with sm.begin() as writer:
                start = await store.begin_retirement(writer, tenant_id=tenant.id, doors=())
                assert isinstance(start, store.RetirementStart)
                starts[tenant.id] = start
    accounts = {}
    async with sm.begin() as writer:
        expected_users = (101, 102)
        for user_id in reversed(expected_users):
            writer.add(
                GitHubUserLink(
                    github_user_id=user_id,
                    login=f"item-{user_id}",
                    encrypted_access_token=b"ciphertext",
                    access_expires_at=datetime(2099, 1, 1, tzinfo=UTC),
                    status="active",
                    token_generation=1,
                    link_generation=1,
                )
            )
        await writer.flush()
        for tenant in (first, second, third):
            for user_id in (102,) if tenant == third else reversed(expected_users):
                account = await make_account(writer, tenant=tenant)
                accounts[(tenant.id, user_id)] = account.id
                writer.add(
                    AccountGitHubLink(
                        account_id=account.id,
                        github_user_id=user_id,
                        platform=tenant.platform,
                        platform_user_id=f"user-{user_id}",
                        verified_via="discord_oauth",
                    )
                )

    captured = asyncio.Event()
    release = asyncio.Event()
    acquisitions = []
    first_pid = None
    loser_pid = None
    original_lock = github_links.lock_departing_github_links

    async def hold_first(session, **kwargs):
        nonlocal first_pid, loser_pid
        task = asyncio.current_task()
        assert task is not None
        if task.get_name() != "retiring-first" and not release.is_set():
            loser_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert loser_pid != first_pid, "overlapping removals run on different connections"
        if operation == "two_starts" and task.get_name() == "retiring-first":
            real_scalars = session.scalars
            statements = []
            returned = []
            connection = (await session.connection()).sync_connection

            def observe_users(conn, cursor, statement, params, context, executemany):
                if "FROM github_user_links" in statement and "FOR UPDATE" in statement:
                    statements.append(" ".join(statement.split()))

            async def ordered_users(statement, *args, **options):
                rows = await real_scalars(statement, *args, **options)
                if "FROM github_user_links" not in str(statement):
                    return rows
                ids = tuple(rows)
                returned.append(ids)
                assert ids == expected_users, (
                    "the user locking query returns both users in ascending numeric order"
                )
                assert len(statements) == 1
                assert (
                    "ORDER BY github_user_links.github_user_id FOR UPDATE NOWAIT" in statements[0]
                ), "the database orders the nonblocking user acquisition"
                return ids

            event.listen(connection, "before_cursor_execute", observe_users)
            try:
                with monkeypatch.context() as patch:
                    patch.setattr(session, "scalars", ordered_users)
                    locked = await original_lock(session, **kwargs)
            finally:
                event.remove(connection, "before_cursor_execute", observe_users)
            assert returned == [expected_users]
        else:
            locked = await original_lock(session, **kwargs)
        acquisitions.append(locked)
        if task.get_name() == "retiring-first":
            first_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            captured.set()
            await release.wait()
        return locked

    async def run(tenant_id):
        if operation == "purge_against_start" and tenant_id == second.id:
            await purge.purge_account(
                sm=sm,
                account_id=accounts[(tenant_id, 101)],
                doors=(),
                confirmation=None,
            )
            return
        async with sm.begin() as session:
            if operation == "two_direct":
                await tenants.delete_tenant(session, tenant_id=tenant_id, doors=())
            elif operation == "account_batches":
                assert (
                    await store.purge_batch(
                        session, start=starts[tenant_id], table=Account.__table__, limit=2, doors=()
                    )
                    == 2
                )
            else:
                await store.begin_retirement(session, tenant_id=tenant_id, doors=())

    monkeypatch.setattr(github_links, "lock_departing_github_links", hold_first)
    if operation == "purge_against_start":
        monkeypatch.setattr(purge, "PURGE_ATTEMPTS", 1)
        monkeypatch.setattr(purge, "pause_before_purge_retry", AsyncMock())
    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        first_attempt = tasks.create_task(run(first.id), name="retiring-first")
        await captured.wait()
        with pytest.raises(
            purge.AccountPurgeFailed if operation == "purge_against_start" else DBAPIError
        ) as rejected:
            await run(second.id)
        primary = rejected.value.__cause__ if operation == "purge_against_start" else rejected.value
        assert isinstance(primary, DBAPIError) and sqlstate(primary) == "55P03", (
            "the shared user row refuses the competing remover immediately"
        )
        assert acquisitions == [expected_users], (
            "the winner locks both shared users in numeric order"
        )
        release.set()
    assert first_attempt.result() is None

    async with sm() as observer:
        assert (
            tuple(
                await observer.scalars(
                    select(GitHubUserLink.github_user_id).order_by(
                        GitHubUserLink.github_user_id,
                    )
                )
            )
            == expected_users
        ), "the first removal leaves the second owner's credentials"
    if operation == "two_starts":

        async def check_pair_read(changed_read):
            async with sm() as probe:
                execute = probe.execute
                reads = []

                async def observe_pairs(statement, *args, **kwargs):
                    sql = str(statement)
                    if "FROM account_github_links" in sql:
                        reads.append("FOR UPDATE" in sql)
                        if len(reads) == changed_read:
                            statement = statement.where(text("false"))
                    return await execute(statement, *args, **kwargs)

                with monkeypatch.context() as patch:
                    patch.setattr(probe, "execute", observe_pairs)
                    with pytest.raises(erasure.ErasureMembershipChanged):
                        await original_lock(
                            probe,
                            tenant_id=second.id,
                            account_ids=tuple(
                                accounts[(second.id, user)] for user in expected_users
                            ),
                        )
                assert reads == [False, True, False]
                await probe.rollback()

        await check_pair_read(2)
        await check_pair_read(3)
    await run(second.id)
    assert acquisitions == [
        expected_users,
        (101,) if operation == "purge_against_start" else expected_users,
    ], "the second removal locks the same users afresh"
    async with sm() as observer:
        assert tuple(await observer.scalars(select(GitHubUserLink.github_user_id))) == (102,), (
            "the last link removes the first user while the third link retains the other one"
        )


@pytest.mark.parametrize("held", ["intent", "user", "account_link", "late_link"])
async def test_github_cleanup_releases_for_link_writers(
    db_clean, db_committing_engine, monkeypatch, held
):
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core._models import GitHubPersonalLinkIntent
    from daimon.core.stores import github_personal_links

    sm = _erasure_sessions(db_committing_engine)
    user_id = 101
    fernet = MultiFernet([Fernet(Fernet.generate_key())])

    async def save(session, account):
        await github_links.save_verified_link(
            session,
            intent_account_id=account.id,
            platform="discord",
            platform_user_id="user-1",
            github_user_id=user_id,
            login="item-1",
            access_token="test-access",
            refresh_token="test-refresh",
            expires_in=600,
            refresh_expires_in=1200,
            fernet=fernet,
        )

    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        survivor = await make_tenant(writer, workspace_id="2")
        account = await make_account(writer, tenant=target)
        principal = await make_platform_principal(
            writer, tenant=target, account=account, platform=target.platform, external_id="user-1"
        )
        if held != "late_link":
            surviving_account = await make_account(writer, tenant=survivor)
            await make_platform_principal(
                writer,
                tenant=survivor,
                account=surviving_account,
                platform=survivor.platform,
                external_id="user-1",
            )
            await save(writer, account)
            link = await github_personal_links.mint_link(
                writer,
                tenant_id=target.id,
                account_id=account.id,
                platform=target.platform,
                platform_user_id=principal.external_id,
                root_url="https://example.test",
            )
            intent_hash = github_personal_links.digest(link.rsplit("/", 1)[1])

    if held == "late_link":
        async with sm.begin() as writer:
            start = await store.begin_retirement(writer, tenant_id=target.id, doors=())
        assert isinstance(start, store.RetirementStart)
        async with sm.begin() as writer:
            await save(writer, account)
        async with sm.begin() as writer:
            assert (
                await store.purge_batch(
                    writer, start=start, table=PlatformPrincipal.__table__, limit=2, doors=()
                )
                == 1
            )
        async with sm() as observer:
            assert await observer.get(GitHubUserLink, user_id) is not None
            assert await observer.get(AccountGitHubLink, account.id) is not None
        async with sm.begin() as writer:
            assert (
                await store.purge_batch(
                    writer, start=start, table=Account.__table__, limit=2, doors=()
                )
                == 1
            )
        async with sm() as observer:
            assert await observer.get(GitHubUserLink, user_id) is None, (
                "the account batch erases credentials orphaned by a link created after start"
            )
            assert await observer.get(Account, account.id) is None
        return

    owner_ready, owner_release = asyncio.Event(), asyncio.Event()
    owner_pid = None
    locks = []
    model_at_barrier = {
        "intent": GitHubPersonalLinkIntent,
        "user": GitHubUserLink,
        "account_link": AccountGitHubLink,
    }[held]
    lock_models = [
        (GitHubPersonalLinkIntent.__tablename__, "token_hash", "intent"),
        (GitHubUserLink.__tablename__, "github_user_id", "user"),
        (AccountGitHubLink.__tablename__, "account_id", "account_link"),
    ]

    class LinkWriter(AsyncSession):
        async def get(self, entity, ident, **kwargs):
            row = await super().get(entity, ident, **kwargs)
            if (
                entity is model_at_barrier
                and kwargs.get("with_for_update")
                and not owner_ready.is_set()
            ):
                nonlocal owner_pid
                assert row is not None
                owner_pid = await self.scalar(text("SELECT pg_backend_pid()"))
                owner_ready.set()
                await owner_release.wait()
            return row

    async def write_link():
        writers = async_sessionmaker(
            db_committing_engine, class_=LinkWriter, expire_on_commit=False
        )
        async with writers.begin() as writer:
            if held == "account_link":
                assert await github_links.unlink_account(writer, account_id=account.id) == user_id
            else:
                if held == "intent":
                    intent = await github_personal_links.get_intent(
                        writer, token_hash=intent_hash, lock=True
                    )
                    assert intent is not None
                await save(writer, account)

    def observe_locks(conn, cursor, statement, params, context, executemany):
        if "FOR UPDATE" not in statement:
            return
        for table, field, lock in lock_models:
            if f"FROM {table} " in statement.replace("\n", " "):
                assert "NOWAIT" in statement and f"ORDER BY {table}.{field}" in statement, (
                    "the destructive attempt submits ordered nonblocking credential locks"
                )
                locks.append(lock)

    async def remove():
        engine = db_committing_engine.sync_engine
        event.listen(engine, "before_cursor_execute", observe_locks)
        try:
            async with sm.begin() as caller:
                if not owner_release.is_set():
                    assert await caller.scalar(text("SELECT pg_backend_pid()")) != owner_pid
                await tenants.delete_tenant(caller, tenant_id=target.id, doors=())
        except DBAPIError as error:
            return error
        finally:
            event.remove(engine, "before_cursor_execute", observe_locks)

    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        writing = tasks.create_task(write_link())
        await owner_ready.wait()
        outcome = await remove()
        assert isinstance(outcome, DBAPIError) and sqlstate(outcome) == "55P03", (
            "caller-owned deletion exposes the genuine credential lock refusal"
        )
        assert (
            locks
            == {
                "intent": ["intent"],
                "user": ["intent", "user"],
                "account_link": ["intent", "user", "account_link"],
            }[held]
        ), "the competing writer stops deletion at the held row"
        async with sm() as observer:
            assert await get_tenant(observer, target.id) is not None
        owner_release.set()
    assert writing.result() is None
    async with sm() as observer:
        stored = await observer.get(AccountGitHubLink, account.id)
        assert (stored is None) is (held == "account_link")
    assert await remove() is None, "a fresh attempt completes after the credential writer"
    async with sm() as observer:
        assert await get_tenant(observer, target.id) is None
        assert await observer.get(AccountGitHubLink, account.id) is None
        assert await observer.get(GitHubUserLink, user_id) is not None
        surviving_link = await observer.get(AccountGitHubLink, surviving_account.id)
        assert surviving_link is not None and surviving_link.github_user_id == user_id


@pytest.mark.parametrize("movement", ["enlarged", "same_parents", "late_foreign_link"])
async def test_tenant_capture_never_adds_a_parent_fence_under_the_tenant_lock(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    movement: str,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(), make_erasure_receiver("discord:2"))
    first_id, second_id = uuid.UUID(int=1), uuid.UUID(int=2)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        foreign = await make_tenant(writer, workspace_id="2")
        first = await make_account(
            writer, id=first_id, tenant=target if movement == "late_foreign_link" else foreign
        )
        await make_platform_principal(
            writer,
            tenant=target,
            platform=target.platform,
            account=first,
            external_id="user-1",
        )
        if movement == "same_parents":
            replaced = await make_cli_principal(writer, tenant=target, account=first)
            second = await make_account(writer, id=second_id, tenant=foreign)
            await make_platform_principal(
                writer,
                tenant=target,
                platform=target.platform,
                account=second,
                external_id="user-2",
            )
        else:
            replaced = None

    fenced = asyncio.Event()
    release = asyncio.Event()
    attempts: list[tuple[AsyncSession, list[uuid.UUID]]] = []
    restarts: list[AsyncSession] = []
    attempt_pid = None
    recording = []
    pause = AsyncMock()
    real_fences = tenant_erasure.lock_capture_parents
    real_lock = tenant_erasure.lock_account
    real_verify = tenant_erasure.verify_tenant_capture
    real_preserve = tenant_erasure.preserve_tenant_receivers
    real_principals = tenant_erasure._lock_principals
    principal_locks = []

    async def observe_lock(session, *, account_id):
        attempts[-1][1].append(account_id)
        if len(attempts) == 1:
            assert attempts[-1][1] == (
                [first_id, second_id][: len(attempts[-1][1])]
                if movement == "same_parents"
                else [first_id]
            ), "a later parent must never be fenced inside the first tenant-locked attempt"
        await real_lock(session, account_id=account_id)

    async def hold(session):
        nonlocal attempt_pid
        attempt_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        fenced.set()
        await release.wait()

    async def pause_before_lifecycle(session, *, capture):
        if attempts:
            assert not attempts[-1][0].in_transaction(), "the first attempt has fully rolled back"
        attempts.append((session, []))
        await real_fences(session, capture=capture)
        if movement != "late_foreign_link" and not fenced.is_set():
            await hold(session)

    async def principal_locks_complete(session, **kwargs):
        principal_locks.append(session)
        await real_principals(session, **kwargs)
        if movement == "late_foreign_link" and not fenced.is_set():
            await hold(session)

    async def observe_verification(session, **kwargs):
        try:
            return await real_verify(session, **kwargs)
        except erasure.ErasureMembershipChanged:
            restarts.append(session)
            raise

    async def observe_preservation(session, **kwargs):
        recording.append(session)
        return await real_preserve(session, **kwargs)

    async def stop_after_start(*args, **kwargs):
        raise RuntimeError("stop after start")

    async def invoke():
        try:
            await tenant_retirement.retire(sm, tenant_id=target.id, doors=doors)
        except RuntimeError as error:
            assert str(error) == "stop after start"

    monkeypatch.setattr(tenant_erasure, "lock_account", observe_lock)
    monkeypatch.setattr(tenant_erasure, "lock_capture_parents", pause_before_lifecycle)
    monkeypatch.setattr(tenant_erasure, "verify_tenant_capture", observe_verification)
    monkeypatch.setattr(tenant_erasure, "_lock_principals", principal_locks_complete)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", observe_preservation)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    monkeypatch.setattr(store, "purge_batch", stop_after_start)
    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        tasks.create_task(invoke())
        await fenced.wait()
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != attempt_pid
            if replaced is not None:
                await writer.execute(
                    CliPrincipal.__table__.delete().where(CliPrincipal.id == replaced.id)
                )
                await make_cli_principal(writer, tenant=target, account=first)
            elif movement == "late_foreign_link":
                await make_platform_principal(
                    writer,
                    tenant=foreign,
                    platform=foreign.platform,
                    account=first,
                    external_id="user-1",
                )
            else:
                second = await make_account(writer, id=second_id, tenant=foreign)
                await make_platform_principal(
                    writer,
                    tenant=target,
                    platform=target.platform,
                    account=second,
                    external_id="user-2",
                )
        release.set()
    assert len(attempts) == 2, "membership movement restarts the start transaction once"
    (initial, first_fences), (retry, retry_fences) = attempts
    assert first_fences == ([first_id, second_id] if movement == "same_parents" else [first_id])
    assert retry_fences == (
        [first_id] if movement == "late_foreign_link" else [first_id, second_id]
    )
    assert initial is not retry and restarts == [initial] and recording == [retry]
    assert principal_locks == ([initial, retry] if movement == "late_foreign_link" else [retry]), (
        "the first comparison refuses changed triples before principal locking, while the final comparison sees a later link"
    )
    pause.assert_not_awaited()
    async with sm() as observer:
        work = tuple(
            await observer.execute(
                select(ErasureWork.account_id, ErasureWork.workspace).order_by(
                    ErasureWork.account_id, ErasureWork.workspace
                )
            )
        )
        expected = (
            ((first_id, "discord:1"), (first_id, "discord:2"))
            if movement == "late_foreign_link"
            else ((first_id, "discord:1"), (second_id, "discord:1"))
        )
        assert work == expected
        assert await erasure_work.pending_ids(observer) == ()


@pytest.mark.parametrize("where", ["generic", "platform", "cli", "account", "finish"])
@pytest.mark.parametrize(
    "replacement",
    ["recreated_same_archive", "different_archive", "legacy_restored", "legacy_rearchive"],
)
async def test_retirement_generation_is_checked_at_every_step(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    where: str,
    replacement: str,
) -> None:
    limit_retirement_phase_tables(monkeypatch)
    sm = _erasure_sessions(db_committing_engine)
    archived = datetime(2026, 1, 1, tzinfo=UTC)
    replacement_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        initial = await make_tenant(writer, workspace_id="1")
        await _archive(writer, initial.id, archived)
    expected_rows = []
    decisions = []
    writes = []
    watched = None
    real_batch = store.purge_batch
    real_finish = store.finish_retirement
    tables = {
        "generic": next(
            table for table in store.purge_tables() if not store.is_identity_table(table)
        ),
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
    }

    def observe_sql(conn, cursor, statement, params, context, executemany):
        if conn is watched and statement.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            writes.append(statement)

    async def observe_step(session, operation, kwargs, expected):
        nonlocal watched
        assert not expected_rows, "the old traversal reaches this decision only once"
        check_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != check_pid
            changes = {
                "recreated_same_archive": {
                    "created_at": initial.created_at + timedelta(microseconds=1)
                },
                "different_archive": {"archived_at": archived + timedelta(seconds=1)},
                "legacy_restored": {"archived_at": None, "retired_at": archived},
                "legacy_rearchive": {"retired_at": archived - timedelta(seconds=1)},
            }
            await writer.execute(
                update(Tenant).where(Tenant.id == initial.id).values(**changes[replacement])
            )
            current = await get_tenant(writer, initial.id)
            assert current is not None
            expected_rows.append(current)
            await make_account(writer, id=replacement_id, tenant=current)
        watched = (await session.connection()).sync_connection
        try:
            stopped = await operation(session, **kwargs)
        except tenant_retirement.RetirementNeedsPass as movement:
            stopped = movement
        decisions.append(stopped)
        assert stopped is expected, "the first locked decision stops the old traversal"
        assert writes == [], "a stopped operation submits no destructive statement"
        return stopped

    async def before_batch(session, **kwargs):
        if kwargs["table"] is tables.get(where):
            return await observe_step(session, real_batch, kwargs, None)
        return await real_batch(session, **kwargs)

    async def before_finish(session, **kwargs):
        if where == "finish":
            return await observe_step(session, real_finish, kwargs, False)
        return await real_finish(session, **kwargs)

    monkeypatch.setattr(store, "purge_batch", before_batch)
    monkeypatch.setattr(store, "finish_retirement", before_finish)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_sql)
    try:
        result = await tenant_retirement.retire_with_result(
            sm, tenant_id=initial.id, doors=(make_erasure_receiver(),)
        )
    finally:
        event.remove(engine, "before_cursor_execute", observe_sql)
    assert result is None
    assert len(decisions) == 1
    assert writes == [], "the stopped transaction ends without a destructive statement"
    [current] = expected_rows
    async with sm() as observer:
        assert await get_tenant(observer, initial.id) == current
        assert await observer.get(Account, replacement_id) is not None
        assert await erasure_work.for_account(observer, account_id=replacement_id) == ()


async def test_retirement_movement_is_bounded(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
    real_batch = store.purge_batch
    real_finish = store.finish_retirement
    first = store.purge_tables()[0]
    starts = []
    arrivals = []
    pause = AsyncMock()

    async def record_pass(session, **kwargs):
        if kwargs["table"] is first:
            starts.append(first)
            assert len(starts) <= 2, "movement never starts a third traversal"
        return await real_batch(session, **kwargs)

    async def late_identity(session, **kwargs):
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != pid
            arrivals.append(
                await make_account(writer, id=uuid.UUID(int=len(arrivals) + 1), tenant=target)
            )
        return await real_finish(session, **kwargs)

    monkeypatch.setattr(erasure, "PURGE_ATTEMPTS", 2)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    monkeypatch.setattr(store, "purge_batch", record_pass)
    monkeypatch.setattr(store, "finish_retirement", late_identity)
    with pytest.raises(StoreError) as failure:
        await tenant_retirement.retire(sm, tenant_id=target.id, doors=(make_erasure_receiver(),))
    assert (
        str(failure.value)
        == "Accounts kept arriving during cleanup. Check the tenant before trying again."
    )
    assert starts == [first, first]
    pause.assert_not_awaited()
    async with sm() as observer:
        row = await get_tenant(observer, target.id)
        assert row is not None and row.archived_at is not None and row.retired_at is None
        assert set(await observer.scalars(select(Account.id))) == {arrivals[1].id}


@pytest.mark.parametrize("interrupt", ["after_preservation", "after_deletion"])
async def test_retirement_interruption_inside_identity_batch_is_atomic(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    interrupt: str,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    late_id, earlier_id = uuid.UUID(int=1), uuid.UUID(int=2)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=earlier_id, tenant=target)
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=doors)
    assert isinstance(start, store.RetirementStart)
    async with sm.begin() as writer:
        await make_account(writer, id=late_id, tenant=target)
    saved_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    outcomes = []

    async def inspect_then_interrupt(session, deleted):
        outcomes.append(deleted)
        assert (await session.get(Account, late_id) is None) is deleted
        status = await erasure_work.get_pending(session, request_id=saved_id)
        if deleted:
            assert isinstance(status, erasure_work.ErasureWorkRow) and status.account_id == late_id
        else:
            assert status == "live"
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        async with sm() as observer:
            assert await observer.scalar(text("SELECT pg_backend_pid()")) != pid
            assert await observer.get(Account, late_id) is not None
            assert await erasure_work.get_pending(observer, request_id=saved_id) == "missing"
        raise RuntimeError("interrupted")

    if interrupt == "after_preservation":
        real_preserve = tenant_erasure.preserve_tenant_receivers

        async def fail_after_preservation(session, **kwargs):
            await real_preserve(session, **kwargs)
            await inspect_then_interrupt(session, False)

        monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", fail_after_preservation)
    else:
        real_delete = tenant_erasure._delete_selected

        async def fail_after_delete(session, **kwargs):
            assert await real_delete(session, **kwargs) == {late_id}
            await inspect_then_interrupt(session, True)

        monkeypatch.setattr(tenant_erasure, "_delete_selected", fail_after_delete)

    with pytest.raises(RuntimeError, match="^interrupted$"):
        async with sm.begin() as owner:
            await tenant_erasure.delete_identity_batch(
                owner,
                start=start,
                table=Account.__table__,
                limit=1,
                doors=doors,
            )
    assert outcomes == [interrupt == "after_deletion"]
    async with sm() as observer:
        row = await get_tenant(observer, target.id)
        assert row is not None and row.retired_at is None
        assert set(await observer.scalars(select(Account.id))) == {late_id, earlier_id}
        assert await erasure_work.for_account(observer, account_id=late_id) == ()
        earlier = await erasure_work.for_account(observer, account_id=earlier_id)
        assert tuple(
            (work.account_id, work.workspace, work.server, work.issuer, work.origin, work.op)
            for work in earlier
        ) == (
            (
                earlier_id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        )


@pytest.mark.parametrize("fail_close", [False, True], ids=["normal", "close_before_cleanup"])
async def test_lifecycle_cancellation_releases_the_transaction(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    fail_close: bool,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
    preserved = asyncio.Event()
    release = asyncio.Event()
    real_preserve = tenant_erasure.preserve_tenant_receivers
    real_batch = store.purge_batch
    inserted = False

    async def insert_after_start(session, **kwargs):
        nonlocal inserted
        if not inserted:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != pid
                await make_account(writer, id=account_id, tenant=target)
            inserted = True
        return await real_batch(session, **kwargs)

    held: list[tuple[AsyncSession, int]] = []
    failed_close = AsyncMock(side_effect=OSError("close failed before releasing the transaction"))

    async def pause_with_work(session, **kwargs):
        await real_preserve(session, **kwargs)
        if account_id in kwargs["homes"]:
            assert await erasure_work.for_account(session, account_id=account_id) != ()
            held.append((session, await session.scalar(text("SELECT pg_backend_pid()"))))
            preserved.set()
            await release.wait()

    async def probe(observer, column, value):
        try:
            async with observer.begin_nested():
                return await observer.scalar(
                    select(column).where(column == value).with_for_update(nowait=True)
                )
        except DBAPIError as error:
            if sqlstate(error) != "55P03":
                raise
            return None

    monkeypatch.setattr(store, "purge_batch", insert_after_start)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", pause_with_work)
    async with sm() as observer:
        observer_pid = await observer.scalar(text("SELECT pg_backend_pid()"))
        try:
            async with asyncio.TaskGroup() as tasks:
                retiring = tasks.create_task(
                    tenant_retirement.retire(sm, tenant_id=target.id, doors=doors)
                )
                async with asyncio.timeout(30):
                    await preserved.wait()
                [(active, owner_pid)] = held
                assert observer_pid != owner_pid
                assert await probe(observer, Tenant.id, target.id) is None
                assert await probe(observer, Account.id, account_id) is None
                if fail_close:
                    monkeypatch.setattr(active, "close", failed_close)
                retiring.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await retiring

            if fail_close:
                failed_close.assert_awaited_once_with()
            assert await probe(observer, Tenant.id, target.id) == target.id, (
                "the tenant lock is free when the caller receives cancellation"
            )
            assert await probe(observer, Account.id, account_id) == account_id, (
                "the account lock is free when the caller receives cancellation"
            )
            assert await erasure_work.for_account(observer, account_id=account_id) == ()
        finally:
            if fail_close and held:
                await AsyncSession.close(held[0][0])


async def test_identity_batch_rejects_a_different_returned_id_set(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    removed_id, second_id, third_id = (uuid.UUID(int=index) for index in (1, 2, 3))
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=doors)
    assert isinstance(start, store.RetirementStart)
    async with sm.begin() as writer:
        for id in (third_id, removed_id, second_id):
            await make_account(writer, id=id, tenant=target)
    real_delete = tenant_erasure._delete_selected
    observed = []

    async def wrong_ids(session, **kwargs):
        deleted = await real_delete(session, **kwargs)
        assert deleted == {removed_id, second_id}, (
            "the real deletion uses the locked ascending selection"
        )
        observed.append(deleted)
        return frozenset((removed_id, third_id))

    monkeypatch.setattr(tenant_erasure, "_delete_selected", wrong_ids)
    with pytest.raises(erasure.ErasureMembershipChanged):
        async with sm.begin() as session:
            await tenant_erasure.delete_identity_batch(
                session,
                start=start,
                table=Account.__table__,
                limit=2,
                doors=doors,
            )
    assert observed == [{removed_id, second_id}], (
        "the failure occurs at returned IDs after the statement"
    )
    async with sm() as observer:
        assert set(await observer.scalars(select(Account.id))) == {removed_id, second_id, third_id}
        assert await erasure_work.pending_ids(observer) == ()
        assert tuple(await observer.scalars(select(ErasureWork.request_id))) == ()


@pytest.mark.parametrize(
    "failure",
    [
        "database",
        "23001",
        "23502",
        "23505",
        "23514",
        "23P01",
        "programming",
        "mixed",
        "support_batch",
        "environment_batch",
        "support_final",
        "environment_final",
        "ledger_batch",
        "missing_parent",
    ],
)
async def test_retirement_does_not_mislabel_unrelated_failures(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        await make_account(writer, id=account_id, tenant=target)
    if failure in (
        "support_batch",
        "environment_batch",
        "support_final",
        "environment_final",
        "ledger_batch",
    ):
        from daimon.core._models import SelfHostedSetup, SupportMenuPlace, WorkflowRunEvent
        from daimon.core.stores.tenant_erasure import OperatorReview

        doors = (make_erasure_receiver(),)
        retirement = None
        if failure.endswith("_final"):
            retirement = await tenant_retirement.retire_with_result(
                sm, tenant_id=target.id, doors=doors
            )
            assert retirement is not None
        if failure.startswith("support"):
            state, constraint = "23001", "support_menu_places_menu_id_fkey"
            retained = SupportMenuPlace
        elif failure.startswith("environment"):
            state, constraint = "23503", "selfhosted_setups_environment_id_fkey"
            retained = SelfHostedSetup
        else:
            state, constraint = "23001", None
            retained = WorkflowRunEvent
        await _commit_failure_statement(
            sm, "ledger" if failure == "ledger_batch" else state, constraint, target=target
        )
        pause = AsyncMock()
        monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
        if retirement is None:
            operation = tenant_retirement.retire_with_result(sm, tenant_id=target.id, doors=doors)
        else:
            async with sm() as observer:
                counts = await tenants.get_tenant_dependent_counts(observer, tenant_id=target.id)
            operation = tenant_retirement.delete_after_retirement(
                sm,
                retirement=retirement,
                doors=doors,
                review=OperatorReview(retirement.target, Decimal(0), counts, True, False),
            )
        (outcome,) = await asyncio.gather(operation, return_exceptions=True)
        assert type(outcome) is StoreError, (
            "the owning operation translates the actual database refusal"
        )
        assert str(outcome) == (
            "Could not finish cleanup. The current step was rolled back."
            if constraint is None
            else "Other records still depend on this tenant's data. The current step was rolled back."
        )
        cause = outcome.__cause__
        assert isinstance(cause, DBAPIError) and sqlstate(cause) == state
        assert getattr(cause.orig.__cause__, "constraint_name", None) == constraint
        pause.assert_not_awaited()
        async with sm() as observer:
            row = await get_tenant(observer, target.id)
            assert row is not None and row.archived_at is not None
            assert row.retired_at == (None if retirement is None else retirement.retired_at)
            assert await observer.scalar(select(func.count()).select_from(retained)) > 0
            assert tuple(
                item.request_id
                for item in await erasure_work.for_account(observer, account_id=account_id)
            ) == (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),)
        return
    calls = []
    unrecoverable = {
        "programming": RuntimeError("application error"),
        "mixed": ExceptionGroup(
            "mixed", [OSError("database unavailable"), RuntimeError("application error")]
        ),
    }
    pause = AsyncMock()

    async def fail_after_recording(session, **kwargs):
        calls.append(await erasure_work.for_account(session, account_id=account_id))
        if failure in unrecoverable:
            raise unrecoverable[failure]
        if failure == "database":
            await session.execute(text("SELECT 1 / 0"))
        elif failure == "missing_parent":
            await session.execute(
                update(Account).where(Account.id == account_id).values(tenant_id=uuid.UUID(int=42))
            )
        else:
            await session.execute(
                text(f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{failure}'; END $$")
            )

    monkeypatch.setattr(store, "collect_upstream", fail_after_recording)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    (outcome,) = await asyncio.gather(
        tenant_retirement.retire(sm, tenant_id=target.id, doors=(make_erasure_receiver(),)),
        return_exceptions=True,
    )
    if failure not in unrecoverable:
        assert isinstance(outcome, StoreError)
        assert str(outcome) == (
            "Other records still depend on this tenant's data. The current step was rolled back."
            if failure == "missing_parent"
            else "Could not finish cleanup. The current step was rolled back."
        )
        cause = outcome.__cause__
        assert isinstance(cause, DBAPIError)
        assert sqlstate(cause) == {"database": "22012", "missing_parent": "23503"}.get(
            failure, failure
        )
    else:
        assert outcome is unrecoverable[failure], (
            "programming failures cross the owned attempt unchanged"
        )
    assert len(calls) == 1 and len(calls[0]) == 1, (
        "the SQL failed in dependent cleanup after capture"
    )
    pause.assert_not_awaited()
    async with sm() as observer:
        row = await get_tenant(observer, target.id)
        assert row is not None and row.archived_at is None
        assert await erasure_work.for_account(observer, account_id=account_id) == ()


@pytest.fixture
async def lifecycle_attempts(db_clean, db_committing_engine, monkeypatch, phase):
    from daimon.core.stores.tenant_erasure import OperatorReview

    limit_retirement_phase_tables(monkeypatch)
    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    doors = (make_erasure_receiver(),)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        if phase != "delete":
            await make_account(writer, id=account_id, tenant=target)
            writer.add(TenantConfig(tenant_id=target.id, agent_name="item-1"))
            await make_usage_event(
                writer, tenant=target, platform_user_id="user-1", managed_session_id="item-1"
            )
    retirement = review = None
    if phase == "delete":
        retirement = await tenant_retirement.retire_with_result(
            sm, tenant_id=target.id, doors=doors
        )
        assert retirement is not None
        async with sm.begin() as writer:
            await make_account(writer, id=account_id, tenant=target)
            writer.add(TenantConfig(tenant_id=target.id, agent_name="item-1"))
            counts = await tenants.get_tenant_dependent_counts(writer, tenant_id=target.id)
        review = OperatorReview(retirement.target, Decimal(0), counts, True, False)

    real_step = tenant_retirement._run_step
    active = None
    selected = {
        "begin": ("begin", None),
        "batch": ("batch", "tenant_config"),
        "identity_batch": ("identity_batch", "accounts"),
        "finish": ("finish", None),
        "delete": ("delete", None),
    }[phase]
    assert phase != "batch" or any(table.name == selected[1] for table in store.purge_tables())
    counts = {event: Counter() for event in ("begin", "body", "commit", "ack", "rollback", "close")}
    sessions = []
    pause = AsyncMock()

    async def run(*, fail, cleanup):
        nonlocal active
        real_timeout = erasure.set_purge_lock_timeout
        real_read_work = erasure_work.for_account

        class ObservedSession(AsyncSession):
            async def begin(self):
                counts["begin"][active] += 1
                self.info["step"] = active
                transaction = await super().begin()
                if active == selected:
                    sessions.append(self)
                    await fail("begin", self)
                return transaction

            async def flush(self, objects=None):
                if self.info.pop("explicit_flush", False):
                    await fail("flush", self)
                await super().flush(objects)

            async def commit(self):
                step = self.info["step"]
                counts["commit"][step] += 1
                if step == selected:
                    await fail("commit", self)
                await super().commit()
                counts["ack"][step] += 1
                if step == selected:
                    await fail("after_commit", self)

            async def rollback(self):
                step = self.info["step"]
                counts["rollback"][step] += 1
                await super().rollback()
                if step == selected:
                    await cleanup("rollback")

            async def close(self):
                step = self.info["step"]
                counts["close"][step] += 1
                await super().close()
                if step == selected:
                    await cleanup("close")

        async def timeout(session, **kwargs):
            await real_timeout(session, **kwargs)
            if session.info["step"] == selected:
                await fail("timeout", session)

        async def read_work(session, **kwargs):
            work = await real_read_work(session, **kwargs)
            if isinstance(session, ObservedSession) and session.info["step"] == selected:
                await fail("recording", session)
            return work

        async def observe_step(sessionmaker, *, phase, operation):
            nonlocal active
            table = getattr(operation, "keywords", {}).get("table")
            active = (phase, None if table is None else table.name)

            async def body(session):
                counts["body"][active] += 1
                outcome = await operation(session)
                if active == selected:
                    await fail("body", session)
                    session.info["explicit_flush"] = True
                return outcome

            return await real_step(sessionmaker, phase=phase, operation=body)

        monkeypatch.setattr(tenant_retirement, "_run_step", observe_step)
        monkeypatch.setattr(erasure, "set_purge_lock_timeout", timeout)
        monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
        monkeypatch.setattr(erasure_work, "for_account", read_work)
        observed = async_sessionmaker(
            db_committing_engine, class_=ObservedSession, expire_on_commit=False
        )
        if phase == "delete":
            assert retirement is not None and review is not None
            await tenant_retirement.delete_after_retirement(
                observed, retirement=retirement, doors=doors, review=review
            )
            return None
        return await tenant_retirement.retire_with_result(
            observed, tenant_id=target.id, doors=doors
        )

    async def durable():
        async with sm() as reader:
            return (
                await get_tenant(reader, target.id),
                await reader.get(TenantConfig, target.id) is not None,
                await reader.get(Account, account_id) is not None,
                await reader.scalar(select(UsageEvent.platform_user_id)),
                await erasure_work.pending_ids(reader),
                tuple(
                    item.request_id
                    for item in await erasure_work.for_account(reader, account_id=account_id)
                ),
            )

    return run, durable, selected, counts, sessions, pause, sm


@pytest.mark.parametrize("phase", ["begin", "batch", "identity_batch", "finish", "delete"])
@pytest.mark.parametrize("state", ["40P01", "55P03"])
async def test_each_lifecycle_step_retries_only_itself(lifecycle_attempts, phase, state):
    run, durable, selected, counts, sessions, pause, _ = lifecycle_attempts
    failures = []

    async def fail(stage, session):
        if stage == "body" and not failures:
            try:
                await session.execute(
                    text(f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{state}'; END $$")
                )
            except DBAPIError as error:
                failures.append(error)
                raise

    async def cleanup(_stage):
        return

    (outcome,) = await asyncio.gather(run(fail=fail, cleanup=cleanup), return_exceptions=True)
    if phase == "delete":
        assert outcome is None, "final deletion retries and succeeds"
    else:
        assert isinstance(outcome, tenant_retirement.Retirement), (
            "retirement retries its failed step and finishes"
        )
    assert len(sessions) == 2 and sessions[0] is not sessions[1], "the retry gets a fresh session"
    assert [sqlstate(error) for error in failures] == [state]
    assert counts["begin"][selected] == counts["body"][selected] == counts["close"][selected] == 2
    assert (
        counts["commit"][selected] == counts["ack"][selected] == counts["rollback"][selected] == 1
    )
    assert all(
        counts["begin"][step] == counts["ack"][step] == 1
        for step in counts["begin"]
        if step != selected
    ), "the retry never repeats another committed lifecycle step"
    pause.assert_awaited_once_with(1)
    row, dependent, account, person, pending, work = await durable()
    assert (row is None) is (phase == "delete")
    if row is not None:
        assert row.archived_at is not None and row.retired_at is not None
    assert (dependent, account, person) == (False, False, None)
    assert pending == work == (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),)


async def _commit_failure_statement(sm, state, constraint, *, target=None):
    from daimon.core._models import (
        SelfHostedEnvironmentRecord,
        SelfHostedSetup,
        SupportMenu,
        SupportMenuPlace,
        WorkflowRunEvent,
    )
    from daimon.testing.workflows import make_world

    if state == "ledger":
        async with sm() as writer:
            world = await make_world(
                writer, {"finish": {"kind": "finish"}}, "finish", workspace_id="4", tenant=target
            )
        run = await world.run()
        return update(WorkflowRunEvent).where(WorkflowRunEvent.run_id == run.id).values(type="item")
    if constraint is None:
        return text(f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{state}'; END $$")
    async with sm.begin() as writer:
        departing = target or await make_tenant(writer, workspace_id="4")
        surviving = await make_tenant(writer, workspace_id="5")
        if constraint == "support_menu_places_menu_id_fkey":
            menu = SupportMenu(tenant_id=departing.id, key="item", name="item", options=[])
            writer.add(menu)
            await writer.flush()
            writer.add(
                SupportMenuPlace(
                    tenant_id=surviving.id, scope="workspace", scope_id="", menu_id=menu.id
                )
            )
            return delete(SupportMenu).where(SupportMenu.id == menu.id)
        if constraint == "selfhosted_setups_environment_id_fkey":
            writer.add(
                SelfHostedEnvironmentRecord(
                    id="item-1", tenant_id=departing.id, name="item", spec={}
                )
            )
            await writer.flush()
            writer.add(
                SelfHostedSetup(
                    tenant_id=surviving.id,
                    environment_id="item-1",
                    agent_id="item-2",
                    harness_origin="https://harness.example",
                    auth_ref="HARNESS_TOKEN",
                    default_model="item",
                )
            )
            return delete(SelfHostedEnvironmentRecord).where(
                SelfHostedEnvironmentRecord.id == "item-1"
            )
        account = await make_account(writer, tenant=departing)
        if constraint == "platform_principals_account_id_fkey":
            await make_platform_principal(
                writer,
                tenant=surviving,
                account=account,
                platform=surviving.platform,
                external_id="user-1",
            )
        else:
            assert constraint == "cli_principals_account_id_fkey"
            await make_cli_principal(writer, tenant=surviving, account=account)
        return delete(Account).where(Account.id == account.id)


_COMMIT_FAILURES = (
    ("retry_40P01", "40P01", None, "retry"),
    ("retry_55P03", "55P03", None, "retry"),
    ("fk_23503", "23503", "selfhosted_setups_environment_id_fkey", "dependency"),
    ("fk_23001_cli", "23001", "cli_principals_account_id_fkey", "dependency"),
    ("fk_23001_platform", "23001", "platform_principals_account_id_fkey", "dependency"),
    ("fk_23001_support", "23001", "support_menu_places_menu_id_fkey", "dependency"),
    ("bare_23001", "23001", None, "generic"),
    ("ledger_23001", "ledger", None, "generic"),
    ("integrity_23502", "23502", None, "generic"),
    ("integrity_23505", "23505", None, "generic"),
    ("integrity_23514", "23514", None, "generic"),
    ("integrity_23P01", "23P01", None, "generic"),
    ("transaction_40000", "40000", None, "generic"),
    ("transaction_40001", "40001", None, "generic"),
    ("transaction_40002", "40002", None, "generic"),
    ("invalidated_40P01", "40P01", None, "uncertain"),
    ("invalidated_55P03", "55P03", None, "uncertain"),
    ("invalidated_23503", "23503", "selfhosted_setups_environment_id_fkey", "uncertain"),
    ("invalidated_23001", "23001", "platform_principals_account_id_fkey", "uncertain"),
)


@pytest.mark.parametrize(
    ("phase", "at", "state", "constraint", "category", "secondary"),
    [
        *(
            pytest.param(
                phase, stage, "22012", None, "generic", secondary, id=f"{stage}{secondary}-{phase}"
            )
            for phase in ("begin", "batch", "identity_batch", "finish", "delete")
            for stage in ("begin", "timeout", "body", "flush")
            for secondary in ("", "_close", "_rollback", "_rollback_close")
        ),
        *(
            pytest.param(
                phase,
                "commit",
                state,
                constraint,
                category,
                secondary,
                id=f"{label}{secondary}" if phase == "begin" else f"{label}{secondary}-{phase}",
            )
            for phase in ("begin", "batch", "identity_batch", "finish", "delete")
            for label, state, constraint, category in _COMMIT_FAILURES
            for secondary in ("", "_close", "_rollback", "_rollback_close")
        ),
        *(
            pytest.param(
                phase,
                "commit",
                None,
                None,
                "uncertain",
                secondary,
                id=f"lost_before_response{secondary}-{phase}",
            )
            for phase in ("begin", "batch", "identity_batch", "finish", "delete")
            for secondary in ("", "_close", "_rollback", "_rollback_close")
        ),
        *(
            pytest.param(
                phase,
                at,
                None,
                None,
                category,
                secondary,
                id=label if phase == "begin" else f"{label}-{phase}",
            )
            for phase in ("begin", "batch", "identity_batch", "finish", "delete")
            for label, at, category, secondary in (
                ("lost_response", "after_commit", "uncertain", ""),
                ("lost_response_close", "after_commit", "uncertain", "_close"),
                ("success_close", None, "success", "_close"),
                ("mixed_programming", "body", "mixed", ""),
                ("cancel_body", "body", "cancel", ""),
                ("cancel_rollback", "rollback", "cancel", ""),
                ("cancel_close", "close", "cancel", ""),
            )
        ),
        *(
            pytest.param(
                phase,
                "recording",
                None,
                None,
                "recording",
                "_rollback_close",
                id="recording_rollback_close"
                if phase == "begin"
                else f"recording_rollback_close-{phase}",
            )
            for phase in ("begin", "identity_batch", "delete")
        ),
    ],
)
async def test_lifecycle_commit_outcomes(
    lifecycle_attempts, phase, at, state, constraint, category, secondary
):
    run, durable, selected, counts, sessions, pause, sm = lifecycle_attempts
    expected_state = "23001" if state == "ledger" else state
    statement = await _commit_failure_statement(sm, state, constraint) if state else None
    primary = []
    cleanup_errors = set()
    entered, release = asyncio.Event(), asyncio.Event()
    lost = ConnectionResetError("commit acknowledgement lost")
    mixed = ExceptionGroup(
        "mixed", [OSError("database unavailable"), RuntimeError("application error")]
    )
    recorded = ValueError("invalid receiver declaration")

    async def fail(stage, session):
        if stage == "body" and at == "rollback":
            raise RuntimeError("primary rollback trigger")
        if stage != at or primary:
            return
        if category == "recording":
            raise recorded
        if category == "cancel":
            entered.set()
            await release.wait()
        if statement is not None:
            try:
                await session.execute(statement)
            except DBAPIError as error:
                if category == "uncertain":
                    error.connection_invalidated = True
                primary.append(error)
                raise
            pytest.fail("the database statement did not reject the targeted commit")
        if category == "mixed":
            raise mixed
        primary.append(lost)
        raise lost

    async def cleanup(stage):
        if at == stage and category == "cancel":
            entered.set()
            await release.wait()
        if stage in secondary and stage not in cleanup_errors:
            cleanup_errors.add(stage)
            raise OSError("secondary cleanup failure")

    with capture_logs() as logs:
        operation = asyncio.create_task(run(fail=fail, cleanup=cleanup))
        if category == "cancel":
            async with asyncio.timeout(30):
                await entered.wait()
                operation.cancel()
                release.set()
        (outcome,) = await asyncio.gather(operation, return_exceptions=True)

    expected = {
        "uncertain": (
            tenant_retirement.TenantCommitUncertainError,
            "I couldn't confirm whether this cleanup step finished. "
            "Check the tenant and outstanding requests before retrying.",
        ),
        "dependency": (
            StoreError,
            "Other records still depend on this tenant's data. The current step was rolled back.",
        ),
        "generic": (StoreError, "Could not finish cleanup. The current step was rolled back."),
        "recording": (
            StoreError,
            "Could not save connected-server deletion requests. The current step was rolled back.",
        ),
    }
    if category in expected:
        error_type, message = expected[category]
        assert type(outcome) is error_type, (
            "the owning attempt preserves the exact failure category"
        )
        assert str(outcome) == message, "the diagnostic matches the commit outcome"
        if category == "recording":
            assert outcome.__cause__ is recorded
        else:
            assert outcome.__cause__ is primary[0], "the original primary failure remains the cause"
    elif category == "cancel":
        assert isinstance(outcome, asyncio.CancelledError), "cancellation propagates after cleanup"
    elif category == "mixed":
        assert outcome is mixed, "a mixed exception group is preserved by identity"
    else:
        assert (
            outcome is None
            if phase == "delete"
            else isinstance(outcome, tenant_retirement.Retirement)
        ), "acknowledged retirement survives ordinary cleanup failure"

    if state:
        assert len(primary) == 1 and sqlstate(primary[0]) == expected_state
        assert getattr(primary[0].orig.__cause__, "constraint_name", None) == constraint
    commit_attempted = at not in ("begin", "timeout", "body", "flush", "recording", "rollback")
    committed = at in ("after_commit", None, "close") or category == "retry"
    assert counts["commit"][selected] == (2 if category == "retry" else int(commit_attempted))
    assert counts["ack"][selected] == int(committed)
    assert counts["close"][selected] == len(sessions) == (2 if category == "retry" else 1)
    assert counts["rollback"][selected] == int(not committed or category == "retry")
    if category == "retry":
        assert sessions[0] is not sessions[1], "the rejected commit is retried in a fresh session"
        pause.assert_awaited_once_with(1)
    else:
        pause.assert_not_awaited()
    for stage in ("rollback", "close"):
        observed = [
            (entry["phase"], entry["error_type"])
            for entry in logs
            if entry["event"] == f"tenant_retirement.{stage}_failed"
        ]
        assert observed == ([(stage, "OSError")] if stage in secondary else []), (
            "each ordinary secondary failure has one structured event"
        )
    row, dependent, account, person, pending, work = await durable()
    request = (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),)
    if phase == "delete":
        assert (
            (row is None) is committed and dependent is not committed and account is not committed
        )
        assert pending == work == (request if committed else ())
    elif phase == "begin":
        assert row is not None and (row.archived_at is not None) is committed
        assert work == (request if committed else ())
        if at in ("after_commit", "close"):
            assert (row.retired_at, dependent, account, pending) == (None, True, True, ())
    elif phase == "batch":
        assert dependent is not committed
    elif phase == "identity_batch":
        assert account is not committed and pending == (request if committed else ())
    else:
        assert row is not None and (row.retired_at is not None) is committed
        assert person == (None if committed else "user-1")


async def test_retirement_batch_failure_preserves_previous_commits(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    first_id, second_id, third_id = (uuid.UUID(int=index) for index in (1, 2, 3))
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=doors)
    assert isinstance(start, store.RetirementStart)
    async with sm.begin() as writer:
        for id in (third_id, second_id, first_id):
            await make_account(writer, id=id, tenant=target)
    async with sm.begin() as session:
        assert (
            await store.purge_batch(
                session, start=start, table=Account.__table__, limit=1, doors=doors
            )
            == 1
        )
    original = erasure_work.ensure_work
    third_attempts = []

    async def fail_last(session, **kwargs):
        if kwargs["account_id"] == third_id:
            third_attempts.append(kwargs["account_id"])
            assert await erasure_work.for_account(session, account_id=second_id) != ()
            await session.execute(text("SELECT 1 / 0"))
        return await original(session, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(erasure_work, "ensure_work", fail_last)
        with pytest.raises((StoreError, DBAPIError)) as rejected:
            async with sm.begin() as session:
                await store.purge_batch(
                    session, start=start, table=Account.__table__, limit=2, doors=doors
                )
    assert third_attempts == [third_id]
    assert type(rejected.value) is StoreError and str(rejected.value) == (
        "Could not save connected-server deletion requests. The current step was rolled back."
    ), "the actual insertion error stays within the recording boundary"
    async with sm() as observer:
        assert set(await observer.scalars(select(Account.id))) == {second_id, third_id}
        assert await erasure_work.pending_ids(observer) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )
        assert await erasure_work.for_account(observer, account_id=second_id) == ()

    async with sm.begin() as session:
        assert (
            await store.purge_batch(
                session, start=start, table=Account.__table__, limit=2, doors=doors
            )
            == 2
        )
    async with sm() as observer:
        assert set(await observer.scalars(select(Account.id))) == set()
        assert {
            account_id for account_id in await observer.scalars(select(ErasureWork.account_id))
        } == {
            first_id,
            second_id,
            third_id,
        }


async def test_foreign_principal_retirement_preserves_the_surviving_account(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core import erasure_queue
    from daimon.core.purge import purge_account

    sm = _erasure_sessions(db_committing_engine)
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        home = await make_tenant(writer, workspace_id="2")
        account = await make_account(writer, id=account_id, tenant=home)
        departing = await make_platform_principal(
            writer,
            platform=target.platform,
            tenant=target,
            external_id="user-1",
            account=account,
        )
        surviving = await make_platform_principal(
            writer,
            platform=home.platform,
            tenant=home,
            external_id="user-1",
            account=account,
        )

    assert await tenant_retirement.retire(sm, tenant_id=target.id, doors=(make_erasure_receiver(),))
    async with sm.begin() as observer:
        assert await observer.get(PlatformPrincipal, departing.id) is None
        assert await observer.get(PlatformPrincipal, surviving.id) is not None
        assert await observer.get(Account, account_id) is not None
        saved = await erasure_work.for_account(observer, account_id=account_id)
        assert saved == (
            erasure_work.ErasureWorkRow(
                request_id,
                account_id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        )
        assert (
            await erasure_work.acknowledge(observer, work=saved[0], local_user="example") == "live"
        )
    exchange = AsyncMock(return_value=True)
    monkeypatch.setattr(erasure_queue, "exchange_erasure", exchange)
    assert await erasure_queue.sweep_erasure(
        sm,
        settings=settings,
        signer=None,
        clock=lambda: datetime(2026, 1, 1, tzinfo=UTC),
        stopping=lambda: False,
        may_dispatch=AsyncMock(return_value=True),
    )
    exchange.assert_not_awaited()

    await purge_account(sm=sm, account_id=account_id, doors=(), confirmation=None)
    async with sm() as observer:
        assert await erasure_work.pending_ids(observer) == (request_id,)
        assert await erasure_work.get_pending(observer, request_id=request_id) == saved[0]


@pytest.mark.parametrize(
    ("kind", "movement"),
    [
        *(
            pytest.param(kind, "arrival", id=kind)
            for kind in ("platform", "cli", "account", "delete_shape")
        ),
        *(
            pytest.param(kind, movement, id=f"{kind}-{movement}")
            for kind in ("platform", "cli", "account")
            for movement in ("reassignment", "disappearance")
        ),
    ],
)
async def test_retirement_identity_batch_deletes_exactly_what_it_captured(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    movement: str,
) -> None:
    from daimon.core.stores import tenant_erasure

    sm = _erasure_sessions(db_committing_engine)
    doors = (make_erasure_receiver(),)
    table = {
        "platform": PlatformPrincipal.__table__,
        "cli": CliPrincipal.__table__,
        "account": Account.__table__,
        "delete_shape": PlatformPrincipal.__table__,
    }[kind]
    first, second, third, fourth = (uuid.UUID(int=index) for index in (1, 2, 3, 4))
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        foreign = await make_tenant(writer, workspace_id="2")
    async with sm.begin() as writer:
        start = await store.begin_retirement(writer, tenant_id=target.id, doors=())
    assert isinstance(start, store.RetirementStart)

    async def insert_candidate(session, id):
        if table is Account.__table__:
            await make_account(session, id=id, tenant=target)
            return
        account = await make_account(session, id=id, tenant=foreign)
        if table is PlatformPrincipal.__table__:
            identity = await make_platform_principal(
                session,
                tenant=target,
                platform=target.platform,
                external_id=f"user-{id.int}",
                account=account,
            )
        else:
            identity = await make_cli_principal(
                session, tenant=target, account=account, os_user=f"user-{id.int}"
            )
        await session.execute(update(table).where(table.c.id == identity.id).values(id=id))

    async with sm.begin() as writer:
        for id in (third, fourth, second):
            await insert_candidate(writer, id)
        if movement == "reassignment" and table is not Account.__table__:
            await make_account(writer, id=first, tenant=foreign)

    if movement == "arrival":
        removed_ids, remaining_ids, work_ids = (first, second), {third, fourth}, (first, second)
    elif movement == "reassignment" and table is not Account.__table__:
        removed_ids, remaining_ids, work_ids = (second, third), {fourth}, (first, third)
    else:
        removed_ids, remaining_ids, work_ids = (third, fourth), set(), (third, fourth)

    selected = asyncio.Event()
    release = asyncio.Event()
    initial_pid = None
    discovery = []
    deletes = []
    deleting_conn = None
    real_discover = tenant_erasure.discover_identity_batch

    async def pause_discovery(session, **kwargs):
        nonlocal initial_pid
        found = await real_discover(session, **kwargs)
        discovery.append(found.selected_ids)
        if not selected.is_set():
            initial_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            selected.set()
            await release.wait()
        return found

    async def attempt():
        nonlocal deleting_conn
        try:
            async with sm.begin() as session:
                deleting_conn = (await session.connection()).sync_connection
                return await tenant_erasure.delete_identity_batch(
                    session,
                    start=start,
                    table=table,
                    limit=2,
                    doors=doors,
                )
        except erasure.ErasureMembershipChanged as changed:
            return changed

    row_locks: list[str] = []

    def observe_delete(conn, cursor, statement, params, context, executemany):
        if conn is deleting_conn and "FOR UPDATE" in statement:
            row_locks.append(" ".join(statement.split()))
        if conn is deleting_conn and statement.startswith(f"DELETE FROM {table.name}"):
            assert (
                f"RETURNING {table.name}.id" in statement
                and f"{table.name}.tenant_id =" in statement
            )
            assert "SELECT" not in statement and "ctid" not in statement
            deletes.append(params)

    monkeypatch.setattr(tenant_erasure, "discover_identity_batch", pause_discovery)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_delete)
    try:
        async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
            moving = tasks.create_task(attempt())
            await selected.wait()
            assert discovery == [(second, third)], "the first selection uses ascending UUIDs"
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != initial_pid
                if movement == "arrival":
                    await insert_candidate(writer, first)
                elif movement == "disappearance":
                    await writer.execute(delete(table).where(table.c.id == second))
                elif table is Account.__table__:
                    await writer.execute(
                        update(Account).where(Account.id == second).values(tenant_id=foreign.id)
                    )
                else:
                    await writer.execute(
                        update(table).where(table.c.id == second).values(account_id=first)
                    )
            release.set()
        assert isinstance(moving.result(), erasure.ErasureMembershipChanged), (
            "a changed candidate or parent invalidates the bounded selection"
        )
        assert len(row_locks) == 1 and "FROM tenants " in row_locks[0], (
            "a changed selection must restart under tenant U before any relationship row lock"
        )
        assert len(discovery) == 2, "the first locked selection detects the movement"
        assert deletes == [], "an unverified batch deletes nothing"
        async with sm() as observer:
            assert tuple(await observer.scalars(select(ErasureWork.request_id))) == ()
        assert await attempt() == 2
    finally:
        event.remove(engine, "before_cursor_execute", observe_delete)
    [params] = deletes
    assert set(params) == {target.id, *removed_ids}, "the delete binds exactly the verified IDs"
    async with sm() as observer:
        assert (
            set(await observer.scalars(select(table.c.id).where(table.c.tenant_id == target.id)))
            == remaining_ids
        )
        work = tuple(
            (account, workspace, server, issuer, origin, op)
            for account, workspace, server, issuer, origin, op in (
                await observer.execute(
                    select(
                        ErasureWork.account_id,
                        ErasureWork.workspace,
                        ErasureWork.server,
                        ErasureWork.issuer,
                        ErasureWork.origin,
                        ErasureWork.op,
                    ).order_by(ErasureWork.account_id)
                )
            )
        )
        assert work == tuple(
            (account_id, "discord:1", "records", "daimon", "https://records.example:443", "preview")
            for account_id in work_ids
        )
