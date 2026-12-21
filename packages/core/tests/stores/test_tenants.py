"""Tests for daimon.core.stores.tenants store helpers."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from daimon.core._models import (
    Account,
    AccountGitHubLink,
    CliPrincipal,
    ErasureWork,
    GitHubUserLink,
    PlatformPrincipal,
    Tenant,
    TenantConfig,
    WebPerson,
    WebSession,
    WebSessionPerson,
)
from daimon.core.db_transient import sqlstate
from daimon.core.errors import StoreError
from daimon.core.stores import erasure_capture, erasure_work, web_sessions
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.tenants import (
    delete_tenant,
    get_tenant,
    get_tenant_dependent_counts,
    get_tenant_liveness,
    set_provision_status,
)
from daimon.testing.factories import (
    make_account,
    make_cli_principal,
    make_erasure_receiver,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


async def test_get_tenant_returns_tenant_row_with_all_fields(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, workspace_id="guild-get-fields")

    row = await get_tenant(db_session, tenant.id)

    assert isinstance(row, TenantRow), "store should map ORM -> Pydantic TenantRow"
    assert row.id == tenant.id, "TenantRow.id should match ORM tenant.id"
    assert row.platform == "discord", "TenantRow.platform should match what was inserted"
    assert row.external_id == "guild-get-fields", "TenantRow.external_id should match workspace_id"
    assert row.provision_status == "ready", "default provision_status should be 'ready'"
    assert row.archived_at is None, "freshly created tenant should not be archived"
    assert row.registered_at is not None, "registered_at should be set by server default"
    assert row.created_at is not None, "created_at should be set by server default"


async def test_get_tenant_returns_none_for_unknown_id(db_session: AsyncSession) -> None:
    result = await get_tenant(db_session, uuid.uuid4())
    assert result is None, "unknown tenant_id should return None, not raise"


async def test_get_tenant_liveness_returns_tenant_row_when_exists(
    db_session_factory: async_sessionmaker[AsyncSession],
    db_session: AsyncSession,
) -> None:
    """get_tenant_liveness opens its own session and returns TenantRow for an existing tenant."""
    tenant = await make_tenant(db_session, workspace_id="guild-liveness-found")
    await db_session.flush()

    row = await get_tenant_liveness(db_session_factory, tenant.id)

    assert row is not None, "existing tenant must be found via get_tenant_liveness"
    assert isinstance(row, TenantRow), "get_tenant_liveness must return a TenantRow (Pydantic)"
    assert row.id == tenant.id, "TenantRow.id must match the seeded tenant"
    assert row.external_id == "guild-liveness-found", "TenantRow.external_id must round-trip"


async def test_get_tenant_liveness_returns_none_for_unknown_id(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """get_tenant_liveness returns None (not raise) for an unknown tenant_id."""
    result = await get_tenant_liveness(db_session_factory, uuid.uuid4())
    assert result is None, "unknown tenant_id must return None, not raise"


async def test_delete_tenant_removes_row_and_cascades(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    home_id = uuid.UUID("10000000-0000-0000-0000-000000000001")
    neighbor_id = uuid.UUID("20000000-0000-0000-0000-000000000001")
    home_account = uuid.UUID(int=1)
    linked_account = uuid.UUID(int=2)
    foreign_account = uuid.UUID(int=3)
    async with sm.begin() as session:
        home = await make_tenant(session, id=home_id, workspace_id="1")
        neighbor = await make_tenant(session, id=neighbor_id, workspace_id="2")
        await make_account(session, id=home_account, tenant=home)
        local = await make_account(session, id=linked_account, tenant=home)
        foreign = await make_account(session, id=foreign_account, tenant=neighbor)
        await make_account(session, id=uuid.UUID(int=4), tenant=neighbor)
        await make_platform_principal(
            session, platform=home.platform, external_id="user-1", tenant=home, account=local
        )
        await make_platform_principal(
            session, platform=home.platform, external_id="user-2", tenant=home, account=foreign
        )
        session.add(TenantConfig(tenant_id=home_id, agent_name="cascade-test"))

    async with sm.begin() as session:
        try:
            outcome = await delete_tenant(
                session, tenant_id=home_id, doors=(make_erasure_receiver(),)
            )
        except StoreError as error:
            outcome = error
        assert outcome is None, "unrestricted direct deletion accepts a live tenant"

    async with sm() as session:
        assert await get_tenant(session, home_id) is None, (
            "active direct deletion remains available"
        )
        assert (
            await session.scalar(
                select(TenantConfig.tenant_id).where(TenantConfig.tenant_id == home_id)
            )
            is None
        ), "the dependent configuration is cascade-deleted"
        assert await get_tenant(session, neighbor_id) is not None, (
            "the neighboring workspace survives"
        )
        rows = (
            await session.execute(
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
        assert set(rows) == {
            (
                home_account,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                linked_account,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
            (
                foreign_account,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        }, "capture includes both home accounts and the departing foreign-parent link"
        assert await erasure_work.pending_ids(session) != (), "removed accounts are eligible"
        assert await erasure_work.for_account(session, account_id=foreign_account) != ()
        assert (
            await session.scalar(
                text("SELECT count(*) FROM accounts WHERE tenant_id = :tenant"),
                {"tenant": neighbor_id},
            )
            == 2
        ), "foreign parent and neighbor remain usable"


@pytest.mark.parametrize("when", ["before_lock", "during_cascade"])
async def test_direct_delete_cannot_skip_a_concurrent_relationship(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    when: str,
) -> None:
    from daimon.core.erasure import ErasureMembershipChanged
    from daimon.core.stores import tenant_erasure

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    doors = (make_erasure_receiver(),)
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        home = await make_tenant(writer, workspace_id="2")
        parent = await make_account(writer, id=account_id, tenant=home)
        if when == "during_cascade":
            await make_platform_principal(
                writer,
                tenant=target,
                account=parent,
                platform=target.platform,
                external_id="user-1",
            )

    paused = asyncio.Event()
    release = asyncio.Event()
    inserting = asyncio.Event()
    deleting_pid = None
    inserting_pid = None
    work_at_cascade = []
    real_lock = tenant_erasure.lock_lifecycle_tenant
    real_preserve = tenant_erasure.preserve_tenant_receivers

    async def hold(session):
        nonlocal deleting_pid
        deleting_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        paused.set()
        await release.wait()

    async def lock(session, **kwargs):
        if when == "before_lock" and not paused.is_set():
            await hold(session)
        return await real_lock(session, **kwargs)

    async def preserve(session, **kwargs):
        await real_preserve(session, **kwargs)
        work_at_cascade.append(
            await session.scalar(
                select(ErasureWork.request_id).where(ErasureWork.account_id == account_id)
            )
        )
        if when == "during_cascade":
            await hold(session)

    async def remove():
        try:
            async with sm.begin() as caller:
                await delete_tenant(caller, tenant_id=target.id, doors=doors)
        except ErasureMembershipChanged as changed:
            return changed

    async def write():
        nonlocal inserting_pid
        try:
            async with sm.begin() as writer:
                inserting_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                assert inserting_pid != deleting_pid, "the relationship writer uses another backend"
                if when == "during_cascade":
                    with pytest.raises(DBAPIError) as locked:
                        async with writer.begin_nested():
                            await writer.execute(
                                select(Tenant.id)
                                .where(Tenant.id == target.id)
                                .with_for_update(read=True, key_share=True, nowait=True)
                            )
                    assert sqlstate(locked.value) == "55P03", "the verified cascade holds tenant U"
                inserting.set()
                await make_platform_principal(
                    writer,
                    tenant=target,
                    account=parent,
                    platform=target.platform,
                    external_id="user-2",
                )
        except DBAPIError as rejected:
            return rejected

    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", lock)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", preserve)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        deletion = tasks.create_task(remove())
        await paused.wait()
        if when == "before_lock":
            assert await write() is None, "the new relationship commits before tenant U"
        else:
            assert work_at_cascade == [request_id], "capture runs before the cascade"
            insertion = tasks.create_task(write())
            await inserting.wait()
            async with sm() as observer:
                assert await observer.scalar(text("SELECT pg_backend_pid()")) not in {
                    deleting_pid,
                    inserting_pid,
                }
                for _ in range(80):
                    blockers = await observer.scalar(
                        text("SELECT pg_blocking_pids(:pid)"), {"pid": inserting_pid}
                    )
                    if deleting_pid in blockers:
                        break
                else:
                    pytest.fail("the reference insert never waited on the verified cascade")
        release.set()

    if when == "before_lock":
        assert isinstance(deletion.result(), ErasureMembershipChanged), (
            "the caller receives a membership restart before capture"
        )
        assert work_at_cascade == [], "an unverified projection performs no capture"
        async with sm() as observer:
            assert await get_tenant(observer, target.id) is not None
            assert await observer.scalar(select(PlatformPrincipal.account_id)) == account_id
            assert await erasure_work.for_account(observer, account_id=account_id) == ()
        assert await remove() is None, "a fresh caller transaction captures the committed link"
    else:
        assert deletion.result() is None, "the reviewed cascade commits"
        rejected = insertion.result()
        assert isinstance(rejected, DBAPIError), "the later reference cannot survive deletion"
        assert sqlstate(rejected) == "23503", "the insert refers to the deleted tenant"
    assert work_at_cascade == [request_id], "the captured relationship has exactly one request"
    async with sm() as observer:
        assert await get_tenant(observer, target.id) is None
        assert await observer.get(Account, account_id) is not None
        assert await observer.scalar(select(PlatformPrincipal.id)) is None
        assert await observer.scalar(select(ErasureWork.request_id)) == request_id
        assert await erasure_work.pending_ids(observer) == ()


async def test_delete_tenant_raises_when_not_found(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    missing = uuid.UUID("10000000-0000-0000-0000-000000000001")
    mutations: list[str] = []

    def record(conn, cursor, statement, params, context, executemany):
        if statement.lstrip().startswith(("UPDATE", "DELETE", "INSERT")):
            mutations.append(statement)

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", record)
    try:
        async with sm() as session:
            with pytest.raises(StoreError, match=f"^tenant {missing} not found$"):
                await delete_tenant(session, tenant_id=missing, doors=())
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", record)
    assert mutations == [], "a missing target is refused before dependent cleanup"


async def test_delete_tenant_erases_github_user_after_last_link(
    db_clean: None,
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        first_tenant = await make_tenant(session, workspace_id="github-first")
        second_tenant = await make_tenant(session, workspace_id="github-second")
        first_account = await make_account(session, tenant=first_tenant)
        second_account = await make_account(session, tenant=second_tenant)
        session.add(
            GitHubUserLink(
                github_user_id=101,
                login="example",
                encrypted_access_token=b"ciphertext",
                access_expires_at=datetime.now(UTC) + timedelta(hours=1),
                status="active",
                token_generation=1,
                link_generation=1,
            )
        )
        await session.flush()
        for account in (first_account, second_account):
            session.add(
                AccountGitHubLink(
                    account_id=account.id,
                    github_user_id=101,
                    platform="discord",
                    platform_user_id=str(account.id),
                    verified_via="discord_oauth",
                )
            )
        await session.flush()

    async with sm.begin() as session:
        await delete_tenant(session, tenant_id=first_tenant.id, doors=())
    async with sm() as observer:
        assert await observer.get(GitHubUserLink, 101) is not None, (
            "the second link still owns the credentials"
        )
    async with sm.begin() as session:
        await delete_tenant(session, tenant_id=second_tenant.id, doors=())
    async with sm() as observer:
        assert await observer.get(GitHubUserLink, 101) is None, (
            "the last link removes the shared credentials"
        )


async def test_get_tenant_dependent_counts_returns_per_table_breakdown(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="guild-counts")
    # Seed two distinct tables to verify per-table fields
    db_session.add(TenantConfig(tenant_id=tenant.id, agent_name="a"))
    await db_session.flush()

    counts = await get_tenant_dependent_counts(db_session, tenant_id=tenant.id)

    assert counts.tenant_config == 1, "should count the seeded TenantConfig row"
    assert counts.routines == 0, "no routines seeded"
    assert counts.usage_events == 0, "no usage_events seeded"
    assert counts.total == 1, "total should equal sum of per-table fields"


async def test_get_tenant_dependent_counts_returns_zeros_when_no_dependents(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="guild-counts-zero")

    counts = await get_tenant_dependent_counts(db_session, tenant_id=tenant.id)

    assert counts.total == 0, "total must be zero when no dependent rows exist"
    assert counts.routines == 0, "routines must be zero"
    assert counts.tenant_config == 0, "tenant_config must be zero"


async def test_set_provision_status_updates_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """set_provision_status writes provision_status and archived_at on the tenant row."""
    await make_tenant(db_session, workspace_id="guild-status")
    # Need to get the tenant_id from what we just inserted
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-status")

    # Set status to "failed"
    await set_provision_status(db_session_factory, tenant_id=tenant_id, status="failed")
    row = await get_tenant(db_session, tenant_id)
    assert row is not None, "tenant must exist after set_provision_status"
    assert row.provision_status == "failed", "provision_status should be updated to 'failed'"

    # Archive the tenant
    await set_provision_status(db_session_factory, tenant_id=tenant_id, archive=True)
    archived_row = await get_tenant(db_session, tenant_id)
    assert archived_row is not None
    assert archived_row.archived_at is not None, "archive=True must set archived_at"


async def test_set_provision_status_writes_reason_with_failed_status(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A reason passed alongside a failed status is persisted and readable via get_tenant."""
    await make_tenant(db_session, workspace_id="guild-reason-write")
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-reason-write")

    await set_provision_status(
        db_session_factory,
        tenant_id=tenant_id,
        status="failed",
        reason="agent seed failed: repo not found",
    )

    row = await get_tenant(db_session, tenant_id)
    assert isinstance(row, TenantRow), "get_tenant must return a TenantRow, not the ORM"
    assert row.provision_status == "failed", "status should be written alongside the reason"
    assert row.last_reconcile_error == "agent seed failed: repo not found", (
        "reason should be persisted verbatim when under the cap"
    )


async def test_set_provision_status_clear_reason_sets_it_back_to_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """clear_reason=True clears a previously-written reason back to NULL."""
    await make_tenant(db_session, workspace_id="guild-reason-clear")
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-reason-clear")

    await set_provision_status(
        db_session_factory, tenant_id=tenant_id, status="failed", reason="transient blip"
    )
    await set_provision_status(
        db_session_factory, tenant_id=tenant_id, status="ready", clear_reason=True
    )

    row = await get_tenant(db_session, tenant_id)
    assert row is not None
    assert row.last_reconcile_error is None, "clear_reason=True must reset the reason to NULL"


async def test_set_provision_status_raises_when_reason_and_clear_reason_both_set(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Passing both reason and clear_reason is rejected, mirroring the archive pair."""
    await make_tenant(db_session, workspace_id="guild-reason-conflict")
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-reason-conflict")

    with pytest.raises(StoreError, match="mutually exclusive"):
        await set_provision_status(
            db_session_factory, tenant_id=tenant_id, reason="x", clear_reason=True
        )


async def test_set_provision_status_leaves_existing_reason_untouched_when_neither_passed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A call passing neither reason nor clear_reason must not disturb an existing reason.

    Regression guard: every pre-existing set_provision_status caller (status-only,
    archive-only) must keep working without accidentally clearing a recorded reason.
    """
    await make_tenant(db_session, workspace_id="guild-reason-untouched")
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-reason-untouched")

    await set_provision_status(
        db_session_factory, tenant_id=tenant_id, status="failed", reason="original reason"
    )
    await set_provision_status(db_session_factory, tenant_id=tenant_id, archive=True)

    row = await get_tenant(db_session, tenant_id)
    assert row is not None
    assert row.last_reconcile_error == "original reason", (
        "a call touching neither reason nor clear_reason must leave an existing reason intact"
    )


async def test_set_provision_status_truncates_reason_longer_than_cap(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A reason longer than the stated cap is stored truncated with a marker."""
    await make_tenant(db_session, workspace_id="guild-reason-truncate")
    from daimon.core.ma_identity import derive_tenant_uuid

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-reason-truncate")
    long_reason = "x" * 3000

    await set_provision_status(
        db_session_factory, tenant_id=tenant_id, status="failed", reason=long_reason
    )

    row = await get_tenant(db_session, tenant_id)
    assert row is not None
    assert row.last_reconcile_error is not None
    assert len(row.last_reconcile_error) <= 2000, "stored reason must not exceed the stated cap"
    assert row.last_reconcile_error.endswith("[truncated]"), (
        "a truncated reason must carry a visible truncation marker"
    )


async def test_delete_tenant_clears_where_its_agent_chat_sessions_came_from(
    db_session: AsyncSession,
) -> None:
    """Its accounts cascade, and their ids in agent-chat session records have no FK: they go
    before the tenant, with the grant and channel. Another tenant's record stays."""
    from daimon.core.stores import session_settle_state as settle
    from daimon.testing.factories import make_account

    tenant = await make_tenant(db_session, workspace_id="guild-agent-chat-a")
    kept = await make_tenant(db_session, workspace_id="guild-agent-chat-b")
    mine = await make_account(db_session, tenant=tenant)
    theirs = await make_account(db_session, tenant=kept)
    for session_id, owner in (("sesn-a", mine.id), ("sesn-b", theirs.id)):
        await settle.record_agent_chat_driver(
            db_session,
            managed_session_id=session_id,
            signed_in=False,
            send=True,
            provenance=settle.SessionProvenance(
                grant=f"grant-{session_id}", channel_id=None, account_id=owner
            ),
        )

    await delete_tenant(db_session, tenant_id=tenant.id, doors=())

    assert (
        await settle.find_agent_chat_session(db_session, grant="grant-sesn-a", account_id=mine.id)
        is None
    )
    assert await settle.find_agent_chat_session(
        db_session, grant="grant-sesn-b", account_id=theirs.id
    ) == settle.AgentChatSession(managed_session_id="sesn-b", channel_id=None)


@pytest.mark.parametrize(
    ("limit", "milliseconds", "policy"),
    [
        pytest.param("0", 5000, None, id="0-5000"),
        pytest.param("1ms", 1, None, id="1ms-1"),
        pytest.param("250ms", 250, None, id="250ms-250"),
        pytest.param("1s", 1000, None, id="1s-1000"),
        pytest.param("5s", 5000, None, id="5s-5000"),
        pytest.param("1min", 5000, None, id="1min-5000"),
        pytest.param("1h", 5000, None, id="1h-5000"),
        pytest.param("1d", 5000, None, id="1d-5000"),
        pytest.param("250ms", 25, "25ms", id="configured-25ms"),
    ],
)
async def test_direct_timeout_preserves_the_shorter_limit(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    limit: str,
    milliseconds: int,
    policy: str | None,
) -> None:
    from daimon.core import erasure

    if policy is not None:
        monkeypatch.setattr(erasure, "PURGE_LOCK_TIMEOUT", policy)
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        first = await make_tenant(session, workspace_id="1")
        second = await make_tenant(session, workspace_id="2")
    setting = text("SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'")
    async with db_committing_engine.connect() as connection, AsyncSession(connection) as session:
        baseline = await session.scalar(setting)
        await session.execute(
            text("SELECT set_config('lock_timeout', :setting, true)"), {"setting": limit}
        )
        observed = {
            "0": 0,
            "1ms": 1,
            "250ms": 250,
            "1s": 1000,
            "5s": 5000,
            "1min": 60000,
            "1h": 3600000,
            "1d": 86400000,
        }
        assert await session.scalar(setting) == observed[limit]
        writes: list[str] = []

        def observe_timeout(conn, cursor, statement, params, context, executemany):
            if "set_config(" in statement and "lock_timeout" in statement:
                writes.append(statement)

        expected_writes = int(observed[limit] == 0 or observed[limit] > milliseconds)
        sync = connection.sync_connection
        event.listen(sync, "before_cursor_execute", observe_timeout)
        try:
            await delete_tenant(session, tenant_id=first.id, doors=())
            assert await session.scalar(setting) == milliseconds, (
                "deletion uses the tighter local bound"
            )
            assert len(writes) == expected_writes, (
                "an equal or shorter bound requires no timeout write"
            )
            await delete_tenant(session, tenant_id=second.id, doors=())
            assert await session.scalar(setting) == milliseconds, (
                "repeat entry keeps the same bound"
            )
            assert len(writes) == expected_writes, "repeat entry does not reset the timeout"
        finally:
            event.remove(sync, "before_cursor_execute", observe_timeout)
        await session.rollback()
        assert await session.scalar(setting) == baseline, "no session-level timeout leaked"


@pytest.mark.parametrize("kind", ["platform", "cli"])
async def test_direct_tenant_delete_rolls_back_receiver_work_on_fk_refusal(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    kind: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    account_id = uuid.UUID(int=1)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        survivor = await make_tenant(writer, workspace_id="2")
        account = await make_account(writer, id=account_id, tenant=target)
        if kind == "platform":
            foreign = await make_platform_principal(
                writer,
                tenant=survivor,
                account=account,
                platform=survivor.platform,
                external_id="user-1",
            )
        else:
            foreign = await make_cli_principal(writer, tenant=survivor, account=account)
        historical = await erasure_work.ensure_work(
            writer,
            account_id=account_id,
            workspace="discord:1",
            server="records-other",
            issuer="daimon",
            origin="https://records.example:443",
        )
    new_request = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    inserted: list[uuid.UUID] = []

    def observe_insert(conn, cursor, statement, params, context, executemany):
        if statement.startswith("INSERT INTO erasure_work"):
            inserted.append(params[0])

    event.listen(db_committing_engine.sync_engine, "after_cursor_execute", observe_insert)
    try:
        with pytest.raises(DBAPIError) as failure:
            async with sm.begin() as session:
                await delete_tenant(session, tenant_id=target.id, doors=(make_erasure_receiver(),))
    finally:
        event.remove(db_committing_engine.sync_engine, "after_cursor_execute", observe_insert)
    assert inserted == [new_request], (
        "the new request was actually inserted before the deletion failed"
    )
    async with sm() as observer:
        assert await erasure_work.for_account(observer, account_id=account_id) == (historical,)
        assert await get_tenant(observer, target.id) is not None
        assert await get_tenant(observer, survivor.id) is not None
        if kind == "platform":
            principal = await observer.get(PlatformPrincipal, foreign.id)
        else:
            principal = await observer.get(CliPrincipal, foreign.id)
        assert principal is not None
        assert (principal.tenant_id, principal.account_id) == (survivor.id, account_id)
        assert await observer.get(Account, account_id) is not None
        assert await erasure_work.pending_ids(observer) == ()
    assert sqlstate(failure.value) == "23001", "the real foreign dependency refuses deletion"
    driver = getattr(failure.value.orig, "__cause__", None)
    assert getattr(driver, "constraint_name", None) == f"{kind}_principals_account_id_fkey"


@pytest.mark.parametrize(
    "case",
    [
        "order",
        "tenant_person_only",
        "membership_only",
        "current_only",
        "foreign_outside_only",
        "new_reach",
        "disappeared",
    ],
)
async def test_tenant_cascade_locks_sessions_before_people(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    from daimon.core.erasure import ErasureMembershipChanged
    from daimon.core.stores import tenant_erasure, tenant_retirement

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    with_home_account = case != "tenant_person_only"
    account_batch = case == "current_only"
    clock = datetime(2026, 1, 1, tzinfo=UTC)
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        neighbor = await make_tenant(writer, workspace_id="2")
        foreign = await make_account(writer, id=uuid.UUID(int=1), tenant=neighbor)
        await make_platform_principal(
            writer,
            tenant=target,
            platform=target.platform,
            external_id="user-1",
            account=foreign,
        )
        excluded = await make_web_person(writer, tenant=neighbor, account=foreign)
        unrelated = await make_account(writer, id=uuid.UUID(int=2), tenant=neighbor)
        tenant_person = await make_web_person(writer, tenant=target, account=unrelated)
        current_person = await make_web_person(writer, tenant=neighbor, account=unrelated)
        account = (
            await make_account(writer, id=uuid.UUID(int=3), tenant=target)
            if with_home_account
            else None
        )
        home_person = (
            await make_web_person(writer, tenant=neighbor, account=account)
            if account is not None
            else tenant_person
        )

        async def make_session(label, people):
            return await web_sessions.create_session(
                writer,
                token_sha256=bytes([label]) * 32,
                provider="discord",
                issuer="",
                subject=f"user-{label}",
                people=people,
                ttl=timedelta(days=1),
                now=clock,
            )

        membership_only = await make_session(1, [current_person, home_person])
        current_only = await make_session(2, [home_person])
        await writer.execute(
            delete(WebSessionPerson).where(WebSessionPerson.session_id == current_only.id)
        )
        foreign_only = await make_session(3, [excluded])
        tenant_session = await make_session(4, [current_person])
        await writer.execute(
            update(WebSession).where(WebSession.id == tenant_session.id).values(tenant_id=target.id)
        )
        tenant_membership = await make_session(5, [current_person])
        await writer.execute(
            update(WebSessionPerson)
            .where(
                WebSessionPerson.session_id == tenant_membership.id,
            )
            .values(tenant_id=target.id)
        )

    expected_accounts = {account.id} if account is not None else set()
    expected_sessions = {
        membership_only.id,
        current_only.id,
        tenant_session.id,
        tenant_membership.id,
    }
    expected_people = {home_person.id, tenant_person.id}
    if account_batch:
        expected_people = {home_person.id}
        expected_sessions = {membership_only.id, current_only.id}
        async with sm.begin() as writer:
            start = await tenant_retirement.begin_retirement(writer, tenant_id=target.id, doors=())
        assert isinstance(start, tenant_retirement.RetirementStart)
    actual = []
    locks = []
    web_locker = erasure_capture.lock_tenant_erasure_web_rows
    account_locker = tenant_erasure.lock_erasure_web_rows
    real_scalars = AsyncSession.scalars
    projection_read, projection_release = asyncio.Event(), asyncio.Event()
    projecting = None
    rejected_reach = []
    preserved = []
    projecting_pid = None
    real_preserve = tenant_erasure.preserve_tenant_receivers

    async def observe_web(session, *, tenant_id, account_ids):
        nonlocal projecting
        assert tenant_id == target.id and set(account_ids) == expected_accounts
        projecting = session
        try:
            sessions, people = await web_locker(
                session, tenant_id=tenant_id, account_ids=account_ids
            )
        except ErasureMembershipChanged as changed:
            rejected_reach.append(changed)
            raise
        actual.append((sessions, people))
        purge_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        async with sm() as outsider:
            assert await outsider.scalar(text("SELECT pg_backend_pid()")) != purge_pid
            assert (
                await outsider.scalar(
                    select(WebPerson.id)
                    .where(WebPerson.id == excluded.id)
                    .with_for_update(nowait=True)
                )
                == excluded.id
            ), "the foreign parent's unrelated browser identity stays unlocked"
        return sessions, people

    async def observe_account(session, *, account_ids):
        assert set(account_ids) == expected_accounts
        found = await account_locker(session, account_ids=account_ids)
        actual.append(found)
        return found

    async def pause_projection(session, statement, *args, **kwargs):
        nonlocal projecting_pid
        result = await real_scalars(session, statement, *args, **kwargs)
        if (
            case in ("new_reach", "disappeared")
            and session is projecting
            and not projection_read.is_set()
        ):
            sql = str(statement)
            if sql.startswith("SELECT web_sessions.id") and "FOR UPDATE" not in sql:
                projecting_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                projection_read.set()
                await projection_release.wait()
        return result

    async def preserve(session, **kwargs):
        preserved.append(session)
        return await real_preserve(session, **kwargs)

    async def remove(session):
        if account_batch:
            return await tenant_retirement.purge_batch(
                session, start=start, table=Account.__table__, limit=2, doors=()
            )
        return await delete_tenant(session, tenant_id=target.id, doors=())

    def observe_locks(conn, cursor, statement, params, context, executemany):
        if "FOR UPDATE" not in statement:
            return
        for table in ("web_sessions", "web_people"):
            if f"FROM {table}" in statement and f"{table}.id = ANY" in statement:
                assert "NOWAIT" in statement and f"ORDER BY {table}.id" in statement
                locks.append(table)
                if case != "disappeared":
                    expected = expected_sessions if table == "web_sessions" else expected_people
                    assert set(params[0]) == expected, (
                        "the SQL locks exactly the independently seeded reachability set"
                    )

    monkeypatch.setattr(erasure_capture, "lock_tenant_erasure_web_rows", observe_web)
    monkeypatch.setattr(tenant_erasure, "lock_erasure_web_rows", observe_account)
    monkeypatch.setattr(AsyncSession, "scalars", pause_projection)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", preserve)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_locks)
    try:
        if case in ("new_reach", "disappeared"):

            async def delete_while_moving():
                try:
                    async with sm.begin() as deletion:
                        await remove(deletion)
                except ErasureMembershipChanged as changed:
                    return changed

            async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
                moving = tasks.create_task(delete_while_moving())
                await projection_read.wait()
                async with sm.begin() as writer:
                    assert await writer.scalar(text("SELECT pg_backend_pid()")) != projecting_pid
                    if case == "new_reach":
                        added = await web_sessions.create_session(
                            writer,
                            token_sha256=b"6" * 32,
                            provider="discord",
                            issuer="",
                            subject="user-6",
                            people=[home_person],
                            ttl=timedelta(days=1),
                            now=clock,
                        )
                    else:
                        await writer.execute(
                            delete(WebSession).where(WebSession.id == current_only.id)
                        )
                projection_release.set()
            if case == "new_reach":
                assert rejected_reach == [moving.result()] and rejected_reach, (
                    "the browser helper itself rejects the new reachability before preservation"
                )
                assert preserved == [] and actual == []
                expected_sessions.add(added.id)
            else:
                expected_sessions.remove(current_only.id)
                assert moving.result() is None and not rejected_reach, (
                    "a disappeared requirement does not invalidate the remaining locks"
                )
        else:
            for model, ids in ((WebSession, expected_sessions), (WebPerson, expected_people)):
                for id in sorted(ids):
                    locks.clear()
                    async with sm.begin() as writer:
                        writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                        held = await writer.scalar(
                            select(model.id).where(model.id == id).with_for_update()
                        )
                        assert held == id
                        async with sm() as deletion:
                            assert (
                                await deletion.scalar(text("SELECT pg_backend_pid()")) != writer_pid
                            )
                            with pytest.raises(DBAPIError) as rejected:
                                await remove(deletion)
                            assert sqlstate(rejected.value) == "55P03"
                        expected = (
                            ["web_sessions"]
                            if model is WebSession
                            else ["web_sessions", "web_people"]
                        )
                        assert locks == expected, (
                            "the nonblocking conflict is reached in session-then-person order"
                        )
                        assert preserved == [], (
                            "an unverified browser projection never reaches preservation"
                        )
                        assert (
                            await writer.scalar(
                                select(Tenant.id)
                                .where(Tenant.id == target.id)
                                .with_for_update(nowait=True)
                            )
                            == target.id
                        ), "the failed caller releases tenant U before retry"
        locks.clear()
        if case != "disappeared":
            async with sm.begin() as deletion:
                await remove(deletion)
            assert locks == ["web_sessions", "web_people"]
        assert actual == [(expected_sessions, expected_people)]
    finally:
        event.remove(engine, "before_cursor_execute", observe_locks)

    async with sm() as observer:
        assert await observer.get(WebSession, current_only.id) is None
        assert (await observer.get(WebSession, tenant_session.id) is not None) is account_batch
        assert await observer.get(WebSession, foreign_only.id) is not None
        assert await observer.get(WebSession, membership_only.id) is not None
        assert await observer.get(WebSession, tenant_membership.id) is not None
        assert await observer.get(WebPerson, excluded.id) is not None


@pytest.mark.parametrize("changed", ["retirement", "review", "counts", "invalid_pair"])
async def test_guarded_delete_checks_each_input(db_clean, db_committing_engine, changed):
    from dataclasses import replace

    from daimon.core.stores import tenants
    from daimon.core.stores.tenant_erasure import OperatorReview, Retirement

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    archive = datetime(2026, 1, 1, tzinfo=UTC)
    completion = archive + timedelta(seconds=1)
    if changed == "invalid_pair":
        completion = archive - timedelta(seconds=1)
    async with sm.begin() as writer:
        row = await make_tenant(writer, workspace_id="1")
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == row.id)
            .values(archived_at=archive, retired_at=completion)
        )
        target = await tenants.read_tenant_target(writer, tenant_id=row.id)
        counts = await get_tenant_dependent_counts(writer, tenant_id=row.id)
    assert target is not None
    different = replace(target, created_at=target.created_at + timedelta(microseconds=1))
    retirement = Retirement(
        different if changed == "retirement" else target,
        "discord:1",
        archive,
        completion,
    )
    review = OperatorReview(
        different if changed == "review" else target,
        Decimal(0),
        None if changed == "counts" else counts,
        True,
        True,
    )
    with pytest.raises(StoreError) as failure:
        async with sm.begin() as caller:
            await tenants.delete_retired_tenant(
                caller, retirement=retirement, review=review, doors=()
            )
    assert str(failure.value) == (
        "The reviewed retirement no longer matches. This command did not delete the tenant."
    )
    async with sm() as observer:
        assert await tenants.read_tenant_target(observer, tenant_id=row.id) == target
        assert await erasure_work.pending_ids(observer) == ()


async def test_direct_delete_refreshes_cached_lifecycle(
    db_clean: None,
    db_committing_engine: AsyncEngine,
) -> None:
    from daimon.core.stores import tenants
    from daimon.core.stores.tenant_erasure import OperatorReview, Retirement

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    at = datetime(2026, 1, 1, tzinfo=UTC)
    async with sm.begin() as writer:
        row = await make_tenant(writer, workspace_id="1")
        await writer.execute(
            update(Tenant)
            .where(Tenant.id == row.id)
            .values(
                archived_at=at,
                retired_at=at + timedelta(seconds=1),
            )
        )
    async with sm() as deletion:
        cached = await deletion.get(Tenant, row.id)
        assert cached is not None
        target = await tenants.read_tenant_target(deletion, tenant_id=row.id)
        assert (
            target is not None and target.archived_at is not None and target.retired_at is not None
        )
        completed = Retirement(target, "discord:1", target.archived_at, target.retired_at)
        review = OperatorReview(
            target,
            Decimal("0"),
            await get_tenant_dependent_counts(deletion, tenant_id=row.id),
            False,
            False,
        )
        deletion_pid = await deletion.scalar(text("SELECT pg_backend_pid()"))
        async with sm.begin() as writer:
            assert await writer.scalar(text("SELECT pg_backend_pid()")) != deletion_pid
            await writer.execute(
                update(Tenant)
                .where(Tenant.id == row.id)
                .values(
                    archived_at=None,
                    retired_at=None,
                )
            )
        assert cached.archived_at == at, "the older entity still holds the original archive"
        with pytest.raises(StoreError) as failure:
            await tenants.delete_retired_tenant(
                deletion,
                retirement=completed,
                doors=(make_erasure_receiver(),),
                review=review,
            )
        assert (
            str(failure.value)
            == "The reviewed retirement no longer matches. This command did not delete the tenant."
        )
    async with sm() as observer:
        restored = await get_tenant(observer, row.id)
        assert restored is not None and restored.archived_at is None and restored.retired_at is None


@pytest.mark.parametrize("outcome", ["successful_rollback", "membership_changed", "lock_refused"])
async def test_direct_store_leaves_transaction_retry_to_its_caller(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    from daimon.core import erasure
    from daimon.core.stores import tenant_erasure

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        other = await make_tenant(writer, workspace_id="2")
        await make_account(writer, id=account_id, tenant=target)
        survivor = await make_account(writer, tenant=other)
        writer.add(TenantConfig(tenant_id=target.id, agent_name="item-1"))
    await_retry = AsyncMock()
    ends, attempts = [], []
    real_lock = tenant_erasure.lock_lifecycle_tenant

    class CallerSession(AsyncSession):
        async def rollback(self):
            ends.append("rollback")
            return await super().rollback()

        async def commit(self):
            ends.append("commit")
            return await super().commit()

    async def lock(session, **kwargs):
        attempts.append(session)
        if outcome == "membership_changed":
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != caller_pid
                await make_platform_principal(
                    writer,
                    tenant=target,
                    account=survivor,
                    platform=target.platform,
                    external_id="user-1",
                )
        return await real_lock(session, **kwargs)

    monkeypatch.setattr(erasure, "pause_before_purge_retry", await_retry)
    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", lock)
    callers = async_sessionmaker(db_committing_engine, class_=CallerSession, expire_on_commit=False)
    async with callers() as caller:
        caller.add(TenantConfig(tenant_id=other.id, agent_name="item-2"))
        await caller.flush()
        caller_pid = await caller.scalar(text("SELECT pg_backend_pid()"))
        marker = select(TenantConfig.tenant_id).where(TenantConfig.tenant_id == other.id)
        async with sm() as observer:
            assert await observer.scalar(text("SELECT pg_backend_pid()")) != caller_pid
            assert await observer.scalar(marker) is None
            doors = (make_erasure_receiver(),)
            assert await caller.scalar(marker) == other.id, (
                "the store keeps the caller's provisional work"
            )
            if outcome == "successful_rollback":
                await delete_tenant(caller, tenant_id=target.id, doors=doors)
                assert await caller.scalar(marker) == other.id
                assert await get_tenant(caller, target.id) is None
                assert await erasure_work.pending_ids(caller) == (request_id,)
            elif outcome == "membership_changed":
                assert (
                    await observer.scalar(
                        select(Account.id)
                        .where(Account.id == account_id)
                        .with_for_update(nowait=True)
                    )
                    == account_id
                )
                with pytest.raises((erasure.ErasureMembershipChanged, DBAPIError)) as refusal:
                    await delete_tenant(caller, tenant_id=target.id, doors=doors)
                assert isinstance(refusal.value, erasure.ErasureMembershipChanged), (
                    "changed membership must be refused before locking the original account"
                )
                assert await caller.scalar(marker) == other.id, (
                    "membership refusal leaves caller work provisional"
                )
                assert await get_tenant(caller, target.id) is not None
                assert await erasure_work.pending_ids(caller) == ()
            else:
                async with sm.begin() as owner:
                    assert await owner.scalar(text("SELECT pg_backend_pid()")) != caller_pid
                    assert (
                        await owner.scalar(
                            select(Account.id)
                            .where(Account.id == account_id)
                            .with_for_update(read=True, key_share=True)
                        )
                        == account_id
                    )
                    with pytest.raises(DBAPIError) as rejected:
                        await delete_tenant(caller, tenant_id=target.id, doors=doors)
                    assert sqlstate(rejected.value) == "55P03", (
                        "the original PostgreSQL lock refusal escapes"
                    )
            assert ends == [] and caller.in_transaction(), (
                "only the caller owns transaction cleanup"
            )
            assert attempts == [caller], "the direct store never retries the caller's transaction"
            assert await observer.scalar(marker) is None
            assert await get_tenant(observer, target.id) is not None
            assert await erasure_work.pending_ids(observer) == ()
        await caller.rollback()
    assert ends == ["rollback"]
    await_retry.assert_not_awaited()
    async with sm() as observer:
        assert await observer.scalar(marker) is None
        assert await get_tenant(observer, target.id) is not None
        assert (
            await observer.scalar(
                select(TenantConfig.tenant_id).where(TenantConfig.tenant_id == target.id)
            )
            == target.id
        )
        assert await erasure_work.pending_ids(observer) == ()
