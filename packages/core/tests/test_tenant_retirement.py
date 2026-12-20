"""Tenant retirement: what goes, what accounting keeps, and the upstream cleanup queue."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import anthropic
import httpx
import pytest
import structlog
from daimon.core import tenant_retirement
from daimon.core._models import (
    Account,
    AccountingOutbox,
    AgentMemoryStore,
    Base,
    SessionSettleState,
    SlackBotToken,
    SlackUserToken,
    SupportEscalation,
    Tenant,
    TenantLedger,
    TenantRetirement,
    ThreadSession,
    UsageEvent,
    UsageObservation,
    UserSkill,
)
from daimon.core.config import Settings, load_settings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import SettlePending
from daimon.core.stores import slack_bot_tokens, support_escalation, tenant_ledger, tenants
from daimon.core.stores import tenant_retirement as store
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import (
    make_account,
    make_agent_memory_store,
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
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    not_found_response,
)
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from pydantic import SecretStr
from sqlalchemy import Numeric, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .shared_fakes import until_lock_wait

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
    db_session: AsyncSession, sm: async_sessionmaker[AsyncSession], workspace: str
) -> uuid.UUID:
    result = await provision_tenant(sm, platform="discord", workspace_id=workspace)
    row = await get_tenant(db_session, result.tenant_id)
    assert row is not None, "provisioning creates the tenant"
    account = await make_account(db_session, tenant=row)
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

    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id), (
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
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "purged-guild")
    await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id)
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
        assert await tenant_retirement.retire(db_session_factory, tenant_id=a.id), (
            "the tenant exists"
        )
    else:
        await tenants.delete_tenant(db_session, tenant_id=a.id)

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
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rows go a few at a time; a crash part-way leaves the tenant archived, and the
    next attempt finishes the job without losing what was already queued upstream."""
    tenant_id = await _seed(db_session, db_session_factory, "big-guild")
    tenant = await get_tenant(db_session, tenant_id=tenant_id)
    assert tenant is not None
    for _ in range(5):
        await make_account(db_session, tenant=tenant)
    monkeypatch.setattr(tenant_retirement, "PURGE_BATCH", 2)
    real, calls = store.purge_batch, 0

    async def crash_after_a_few(*args: Any, **kwargs: Any) -> int | None:
        nonlocal calls
        calls += 1
        if calls == 4:
            raise RuntimeError("interrupted")
        return await real(*args, **kwargs)

    monkeypatch.setattr(store, "purge_batch", crash_after_a_few)
    with pytest.raises(RuntimeError):
        await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id)
    monkeypatch.setattr(store, "purge_batch", real)

    db_session.expire_all()
    row = await db_session.get(Tenant, tenant_id, populate_existing=True)
    assert row is not None and row.retired_at is None, "an interrupted retirement is not final"
    assert row.archived_at is not None, "it stays archived, so the sweep picks it up again"
    queued = await store.get_work(db_session, tenant_id=tenant_id)
    assert queued is not None and queued["sessions"] == ["sesn_a"], "upstream work was queued first"

    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id), "it resumes"

    db_session.expire_all()
    for table in store.purge_tables():
        left = await db_session.scalar(
            select(func.count()).select_from(table).where(table.c.tenant_id == tenant_id)
        )
        assert left == 0, f"{table.name} is empty after the resumed retirement"
    row = await db_session.get(Tenant, tenant_id, populate_existing=True)
    assert row is not None and row.retired_at is not None, "the resumed retirement finishes"
    queued = await store.get_work(db_session, tenant_id=tenant_id)
    assert queued is not None and queued["sessions"] == ["sesn_a"], "the queue survives the resume"


async def test_the_sweep_waits_for_a_pending_settle(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Usage still waiting to settle defers retirement; once settled, the next sweep retires."""
    tenant_id = await _seed(db_session, db_session_factory, "settling-guild")
    old = datetime(2020, 1, 1, tzinfo=UTC)
    await _archive(db_session, tenant_id, old)
    db_session.add(SessionSettleState(managed_session_id="sesn_a", settle_requested_at=old))
    await db_session.commit()  # The deferral rolls its own transaction back, not the seed.
    cutoff = datetime(2021, 1, 1, tzinfo=UTC)
    accounts = select(func.count()).select_from(Account).where(Account.tenant_id == tenant_id)
    before = await db_session.scalar(accounts)

    with structlog.testing.capture_logs() as logs:
        assert not await tenant_retirement.retire(
            db_session_factory, tenant_id=tenant_id, archived_before=cutoff
        ), "a pending settle defers retirement"
    assert [e["event"] for e in logs] == ["tenant_retirement.deferred"], "the deferral is logged"
    db_session.expire_all()
    assert await db_session.scalar(accounts) == before, "nothing is purged"

    await db_session.execute(update(SessionSettleState).values(settle_requested_at=None))
    await db_session.flush()
    assert await tenant_retirement.retire(
        db_session_factory, tenant_id=tenant_id, archived_before=cutoff
    ), "settled usage no longer defers it"


async def test_a_reinstall_during_retirement_stops_the_purge(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant_id = await _seed(db_session, db_session_factory, "back-guild")
    real = store.purge_batch

    async def reinstalled(*args: Any, **kwargs: Any) -> int | None:
        await provision_tenant(db_session_factory, platform="discord", workspace_id="back-guild")
        return await real(*args, **kwargs)

    monkeypatch.setattr(store, "purge_batch", reinstalled)
    assert not await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id), (
        "a reinstall stops the retirement"
    )
    db_session.expire_all()
    row = await db_session.get(Tenant, tenant_id, populate_existing=True)
    assert row is not None and row.retired_at is None, "the reinstalled tenant is not retired"
    assert await db_session.scalar(
        select(func.count()).select_from(Account).where(Account.tenant_id == tenant_id)
    ), "the reinstalled tenant keeps the rows it has"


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
    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id)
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
    own_connections: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = own_connections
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

    async def lock_after_the_reinstall(
        session: AsyncSession, *, tenant_id: uuid.UUID, kind: str, item: str
    ) -> bool:
        # Postgres does not promise a waiting writer the row before a new reader, so the
        # next item asks for its lock only once the reinstall has taken its turn.
        if reinstall:
            await reinstall[0]
        return await lock_item(session, tenant_id=tenant_id, kind=kind, item=item)

    monkeypatch.setattr(store, "lock_item", lock_after_the_reinstall)

    # The reinstall runs on one known connection, so the delete can hold its lock until
    # the database shows that connection waiting for it, however long that takes. It and
    # the probe come from the roomier pool: `db_engine` holds two connections.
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
                await until_lock_wait(db_committing_engine, pid)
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


async def test_retiring_at_once_refuses_settling_usage_unless_forced(
    own_connections: async_sessionmaker[AsyncSession],
) -> None:
    sm = own_connections
    tenant_id = (await provision_tenant(sm, platform="discord", workspace_id="now-guild")).tenant_id
    async with sm() as session, session.begin():
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        await make_usage_event(session, tenant=tenant, managed_session_id="sesn_now")
        session.add(
            SessionSettleState(managed_session_id="sesn_now", settle_requested_at=datetime.now(UTC))
        )
    with pytest.raises(SettlePending):
        await tenant_retirement.retire(sm, tenant_id=tenant_id)
    async with sm() as session:
        tenant = await get_tenant(session, tenant_id)
    assert tenant is not None and tenant.archived_at is None, "a refused retirement changes nothing"
    assert await tenant_retirement.retire(sm, tenant_id=tenant_id, force=True), "force goes ahead"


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

    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant_id)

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
    async with ScriptedTransport(router=router).client() as client, httpx.AsyncClient() as http:
        delete = tenant_retirement.deleters(client, settings, http, tenant_id)
        await delete["agents"](store.TAGGED)
        await delete["environments"](store.TAGGED)
        await delete["vaults"]("vlt_a")
        await delete["named_vaults"]("acct")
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
    assert await mcp_tokens.revoke_account_personal_key(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        jti=revoked,
    )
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
    assert await tenant_retirement.retire(db_session_factory, tenant_id=tenant.id)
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
