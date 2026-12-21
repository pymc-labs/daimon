"""Tests for daimon.core.stores.tenants store helpers."""

from __future__ import annotations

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
        assert (
            await delete_tenant(session, tenant_id=home_id, doors=(make_erasure_receiver(),))
            is None
        )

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
    ("limit", "milliseconds"),
    [
        ("0", 5000),
        ("1ms", 1),
        ("250ms", 250),
        ("1s", 1000),
        ("5s", 5000),
        ("1min", 5000),
        ("1h", 5000),
        ("1d", 5000),
    ],
)
async def test_direct_timeout_preserves_the_shorter_limit(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    limit: str,
    milliseconds: int,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        first = await make_tenant(session, workspace_id="1")
        second = await make_tenant(session, workspace_id="2")
    setting = text("SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'")
    async with sm() as session:
        baseline = await session.scalar(setting)
        await session.execute(
            text("SELECT set_config('lock_timeout', :setting, true)"), {"setting": limit}
        )
        await delete_tenant(session, tenant_id=first.id, doors=())
        assert await session.scalar(setting) == milliseconds, (
            "deletion uses the tighter local bound"
        )
        await delete_tenant(session, tenant_id=second.id, doors=())
        assert await session.scalar(setting) == milliseconds, "repeat entry keeps the same bound"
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


@pytest.mark.parametrize("with_home_account", [True, False], ids=["order", "tenant_person_only"])
async def test_tenant_cascade_locks_sessions_before_people(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    with_home_account: bool,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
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
    actual = []
    locks = []
    web_locker = erasure_capture.lock_tenant_erasure_web_rows

    async def observe_web(session, *, tenant_id, account_ids):
        assert tenant_id == target.id and set(account_ids) == expected_accounts
        sessions, people = await web_locker(session, tenant_id=tenant_id, account_ids=account_ids)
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

    def observe_locks(conn, cursor, statement, params, context, executemany):
        if "FOR UPDATE" not in statement:
            return
        for table in ("web_sessions", "web_people"):
            if f"FROM {table}" in statement and f"{table}.id = ANY" in statement:
                assert "NOWAIT" in statement and f"ORDER BY {table}.id" in statement
                locks.append(table)

    monkeypatch.setattr(erasure_capture, "lock_tenant_erasure_web_rows", observe_web)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_locks)
    try:
        async with sm.begin() as writer:
            writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
            assert (
                await writer.scalar(
                    select(WebSession.id)
                    .where(
                        WebSession.id == membership_only.id,
                    )
                    .with_for_update()
                )
                == membership_only.id
            )
            locks.clear()
            async with sm() as deletion:
                assert await deletion.scalar(text("SELECT pg_backend_pid()")) != writer_pid
                with pytest.raises(DBAPIError) as rejected:
                    await delete_tenant(deletion, tenant_id=target.id, doors=())
                assert sqlstate(rejected.value) == "55P03"
            assert locks == ["web_sessions"], (
                "session verification stops before trying any person lock"
            )
        locks.clear()
        async with sm.begin() as deletion:
            await delete_tenant(deletion, tenant_id=target.id, doors=())
        assert locks == ["web_sessions", "web_people"]
        assert actual == [(expected_sessions, expected_people)]
    finally:
        event.remove(engine, "before_cursor_execute", observe_locks)

    async with sm() as observer:
        assert await observer.get(WebSession, current_only.id) is None
        assert await observer.get(WebSession, tenant_session.id) is None
        assert await observer.get(WebSession, foreign_only.id) is not None
        assert await observer.get(WebSession, membership_only.id) is not None
        assert await observer.get(WebSession, tenant_membership.id) is not None
        assert await observer.get(WebPerson, excluded.id) is not None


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


async def test_direct_store_leaves_transaction_retry_to_its_caller(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core import erasure

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as writer:
        target = await make_tenant(writer, workspace_id="1")
        other = await make_tenant(writer, workspace_id="2")
        await make_account(writer, id=uuid.UUID(int=1), tenant=target)
        writer.add(TenantConfig(tenant_id=target.id, agent_name="item-1"))
    await_retry = AsyncMock()
    monkeypatch.setattr(erasure, "pause_before_purge_retry", await_retry)
    async with sm() as caller:
        caller.add(TenantConfig(tenant_id=other.id, agent_name="item-2"))
        await caller.flush()
        caller_pid = await caller.scalar(text("SELECT pg_backend_pid()"))
        marker = select(TenantConfig.tenant_id).where(TenantConfig.tenant_id == other.id)
        async with sm() as observer:
            assert await observer.scalar(text("SELECT pg_backend_pid()")) != caller_pid
            assert await observer.scalar(marker) is None
            await delete_tenant(caller, tenant_id=target.id, doors=(make_erasure_receiver(),))
            assert await caller.scalar(marker) == other.id, (
                "the store keeps the caller's provisional work"
            )
            assert await get_tenant(caller, target.id) is None
            assert await erasure_work.pending_ids(caller) == (request_id,)
            assert await observer.scalar(marker) is None
            assert await get_tenant(observer, target.id) is not None
            assert await erasure_work.pending_ids(observer) == ()
        await caller.rollback()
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
