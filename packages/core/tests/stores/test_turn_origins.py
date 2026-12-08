"""Store lookups scope short-lived origin authority to the authenticated caller."""

import uuid
from datetime import UTC, datetime, timedelta
from functools import partial

import pytest
from daimon.core.ids import AccountId, TenantId
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import (
    create_origin,
    get_active_origin,
    get_session_origin,
    list_active_origins,
    session_origins,
)
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

_origin = partial(
    create_origin,
    responder_ma_agent_id="agent_daimon",
    responder_name="Daimon",
    role=Role.USER,
    sender_foreign=False,
    shared_channel=False,
)


@pytest.mark.parametrize("mismatch", ["caller", "tenant", "platform", "expired", "unknown"])
async def test_origin_lookup_rejects_invalid_authority(
    db_session: AsyncSession, mismatch: str
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="slack",
        parent_channel_id="C123",
        thread_id="123.456",
        configuration_target_ma_agent_id="agent_specialist",
        configuration_target_name="specialist",
        expires_at=now + timedelta(minutes=10),
        now=now,
    )
    result = await get_active_origin(
        db_session,
        origin_id=uuid.uuid4() if mismatch == "unknown" else origin.id,
        tenant_id=uuid.uuid4() if mismatch == "tenant" else tenant.id,
        account_id=uuid.uuid4() if mismatch == "caller" else account.id,
        platform="discord" if mismatch == "platform" else "slack",
        now=now + timedelta(minutes=10) if mismatch == "expired" else now,
    )
    assert result is None, f"{mismatch} must not gain origin authority"


async def test_new_origin_prunes_expired_crash_records(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    before = datetime.now(UTC) - timedelta(hours=3)
    crashed = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="old-thread",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        now=before,
        expires_at=before + timedelta(hours=2),
    )
    now = datetime.now(UTC)
    current = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="new-thread",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        now=now,
        expires_at=now + timedelta(hours=2),
    )
    assert (
        await get_active_origin(
            db_session,
            origin_id=crashed.id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=before,
        )
        is None
    ), "crash records are physically removed, even when queried before their prior expiry"
    assert (
        await get_active_origin(
            db_session,
            origin_id=current.id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=now,
        )
        == current
    ), "pruning does not affect current origin authority"


async def test_account_deletion_cascades_turn_origin(db_session: AsyncSession) -> None:
    from daimon.core.stores.accounts import delete_account

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="thread",
        configuration_target_ma_agent_id="agent_specialist",
        configuration_target_name="specialist",
        now=now,
        expires_at=now + timedelta(hours=2),
    )
    await delete_account(db_session, account_id=account.id)
    assert (
        await get_active_origin(
            db_session,
            origin_id=origin.id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=now,
        )
        is None
    ), "account deletion removes turn origin attribution and authority through its FK cascade"


async def test_running_origins_are_listed_per_caller(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)

    async def origin(account_id: uuid.UUID, thread: str, *, ttl: int) -> None:
        await _origin(
            db_session,
            tenant_id=tenant.id,
            account_id=account_id,
            platform="teams",
            parent_channel_id="19:c",
            thread_id=thread,
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            expires_at=now + timedelta(minutes=ttl),
            now=now - timedelta(minutes=1),
        )

    await origin(account.id, "t-1", ttl=10)
    await origin(other.id, "t-2", ttl=10)
    running = await list_active_origins(
        db_session, tenant_id=tenant.id, account_id=account.id, platform="teams", now=now
    )
    assert [row.thread_id for row in running] == ["t-1"], "only this caller's turns"


async def test_every_live_origin_on_one_grant_is_listed_where_one_lookup_sees_none(
    db_session: AsyncSession,
) -> None:
    """None and two look alike to `get_session_origin`; `session_origins` tells them apart."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)

    async def origin(account_id: uuid.UUID, grant: str, *, ttl: int = 10) -> uuid.UUID:
        made = await _origin(
            db_session,
            tenant_id=tenant.id,
            account_id=account_id,
            platform="discord",
            parent_channel_id="parent",
            thread_id=f"thread-{uuid.uuid4()}",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            chat_session_id=grant,
            expires_at=now + timedelta(minutes=ttl),
            now=now - timedelta(minutes=1),
        )
        return made.id

    async def listed() -> set[uuid.UUID]:
        rows = await session_origins(
            db_session,
            tenant_id=TenantId(tenant.id),
            account_id=AccountId(account.id),
            platform="discord",
            chat_session_id="grant",
            now=now,
        )
        return {row.id for row in rows}

    async def one() -> uuid.UUID | None:
        row = await get_session_origin(
            db_session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            chat_session_id="grant",
            now=now,
        )
        return None if row is None else row.id

    await origin(other.id, "grant")
    await origin(account.id, "another-grant")
    await origin(account.id, "grant", ttl=-1)
    assert await listed() == set() and await one() is None, "none live on this grant"
    first = await origin(account.id, "grant")
    assert await listed() == {first} and await one() == first, "exactly one"
    second = await origin(account.id, "grant")
    assert await listed() == {first, second}, "both, where the one lookup sees none"
    assert await one() is None, "two read as none to get_session_origin"


@pytest.mark.parametrize("foreign", [False, True])
async def test_an_origin_remembers_whether_its_sender_is_from_another_organisation(
    db_session: AsyncSession, foreign: bool
) -> None:
    tenant = await make_tenant(db_session, platform="teams")
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    created = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="teams",
        parent_channel_id="19:abc@thread.tacv2",
        thread_id="19:abc@thread.tacv2;messageid=1",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        expires_at=now + timedelta(minutes=10),
        now=now,
        sender_foreign=foreign,
    )
    read = await get_active_origin(
        db_session,
        origin_id=created.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="teams",
        now=now,
    )

    assert created.sender_foreign is foreign
    assert read is not None and read.sender_foreign is foreign


@pytest.mark.parametrize("shared", [False, True])
async def test_an_origin_records_whether_its_channel_is_shared(
    db_session: AsyncSession, shared: bool
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="slack",
        parent_channel_id="C_SHARED",
        thread_id="123.456",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        shared_channel=shared,
        expires_at=now + timedelta(minutes=10),
        now=now,
    )
    read = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="slack",
        now=now,
    )
    assert origin.shared_channel is shared
    assert read is not None and read.shared_channel is shared


async def test_stale_holder_cannot_bind_or_clear_successors_origin_grant(
    db_committing_engine: AsyncEngine,
    db_clean: None,
) -> None:
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.core.stores.turn_origins import bind_origin_session, get_session_origin
    from mux.contracts.ids import ChannelRef, ThreadRef
    from mux.state.lease import Slot, StaleFence
    from sqlalchemy.ext.asyncio import async_sessionmaker

    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    now = datetime.now(UTC)
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        origins = [
            await _origin(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                parent_channel_id="parent",
                thread_id="thread",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                attended=attended,
                now=now,
                expires_at=now + timedelta(hours=1),
            )
            for attended in (False, True)
        ]
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="parent"),
            thread_id="thread",
        ),
        account_id=str(account.id),
    )
    store = PostgresStateStore(sessions)
    old = await store.acquire_lease(
        slot, holder="old", turn_id="old", now=now, ttl=timedelta(minutes=5)
    )
    grant = str(uuid.uuid4())
    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=grant, lease=old)
    await store.release_lease(old)
    current = await store.acquire_lease(
        slot, holder="current", turn_id="current", now=now, ttl=timedelta(minutes=5)
    )
    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origins[1].id, chat_session_id=grant, lease=current)
    with pytest.raises(StaleFence):
        async with sessions.begin() as db:
            await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=grant, lease=old)
    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=None)
        active = await get_session_origin(
            db,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            chat_session_id=grant,
            now=now,
        )
        assert active is not None and active.id == origins[1].id and active.attended
    await store.release_lease(current)


@pytest.mark.parametrize("human", [False, True])
async def test_signed_origin_keeps_attendance_separate_from_calling_grant(
    db_session: AsyncSession, human: bool
) -> None:
    from daimon.core.stores.turn_origins import bind_origin_session

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await _origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="thread",
        responder_ma_agent_id="agent",
        responder_name="agent",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        attended=True,
        now=now,
        expires_at=now + timedelta(minutes=10),
    )
    assert origin.human_invocation is None, "legacy/unbound controls carry no calling grant"
    await bind_origin_session(
        db_session,
        origin_id=origin.id,
        chat_session_id="signed-session",
        human_invocation=human,
        memory_read_only=False,
    )
    current = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        now=now,
    )
    assert current is not None and current.human_invocation is human
    assert current.attended is True

    await bind_origin_session(db_session, origin_id=origin.id, chat_session_id=str(origin.id))
    rebound = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        now=now,
    )
    assert rebound is not None and rebound.memory_read_only is False
    await bind_origin_session(db_session, origin_id=origin.id, chat_session_id=None)
    cleared = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        now=now,
    )
    assert cleared is not None and cleared.memory_read_only is None
