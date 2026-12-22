"""Store lookups scope short-lived origin authority to the authenticated caller."""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta, timezone
from functools import partial

import pytest
from daimon.core._models import Account, PlatformPrincipal, ThreadLease, TurnOrigin
from daimon.core.door_release import release_disposition
from daimon.core.purge import purge_account
from daimon.core.stores import UnflushedReadState, mux_state, tenants, turn_origins
from daimon.core.stores.domain import PlatformPrincipalRow, ReadStamp, Role, TurnOriginRow
from daimon.core.stores.turn_origins import (
    bind_origin_session,
    committed_read_stamp,
    create_origin,
    get_active_origin,
    get_session_origin,
    list_active_origins,
    read_stamp_in,
    revoke_origin_read_stamp,
)
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Lease, Slot, StaleFence
from sqlalchemy import Select, Text, Update, delete, event, func, inspect, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import OriginClock, OriginClockFactory, wait_for_origin_lock

_ORIGIN_INSTANT = datetime(2026, 12, 1, tzinfo=UTC)

_origin = partial(
    create_origin,
    responder_ma_agent_id="agent_daimon",
    responder_name="Daimon",
    role=Role.USER,
    sender_foreign=False,
    shared_channel=False,
    mention_check=lambda: True,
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
        platform_message_id="old-message",
        direct_mention_message_id="old-message",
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


async def test_stale_acquisition_cannot_bind_or_clear_successors_origin_grant(
    origin_clock: OriginClockFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with origin_clock(_ORIGIN_INSTANT) as clock:
        await _check_stale_acquisition(clock, monkeypatch)


async def _check_stale_acquisition(clock: OriginClock, monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = clock.sessions
    now = clock.now()
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=account, platform="discord", external_id="101"
        )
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
                public_thread=True,
                platform_message_id="message-1",
                direct_mention_message_id="message-1",
                direct_mention_user_id="101",
                now=now,
                expires_at=now + timedelta(hours=1),
            )
            for attended in (True, True)
        ]
        await db.execute(
            update(TurnOrigin).where(TurnOrigin.id == origins[0].id).values(door_release_revision=7)
        )
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="parent"),
            thread_id="thread",
        ),
        account_id=str(account.id),
    )
    store = mux_state.PostgresStateStore(sessions)
    old = await store.acquire_lease(
        slot, holder="worker", turn_id="first", now=clock.now(), ttl=timedelta(minutes=5)
    )
    grant = "session-grant"
    async with sessions.begin() as db:
        await bind_origin_session(
            db,
            origin_id=origins[0].id,
            chat_session_id=grant,
            lease=old,
            direct_mention_message_id="message-1",
            direct_mention_user_id="101",
            attended=True,
            human_invocation=True,
            mention_check=lambda: True,
        )

    assert origins[0].direct_mention_message_id == "message-1"
    assert (
        origins[0].chat_session_id,
        origins[0].lease_holder,
        origins[0].lease_fence,
        origins[0].door_release_revision,
    ) == (None, None, None, None)

    async def read_bound() -> TurnOriginRow | None:
        async with sessions() as db:
            return await get_session_origin(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                chat_session_id=grant,
                now=clock.now(),
            )

    await clock.set(clock.now() + timedelta(minutes=4))
    renewed = await store.renew_lease(old, now=clock.now(), ttl=timedelta(minutes=5))
    await clock.set(clock.now() + timedelta(minutes=2))
    assert renewed.fence == old.fence and renewed.holder == old.holder
    async with sessions.begin() as db:
        await mux_state.require_lease(db, old)
    bound = await read_bound()
    assert bound is not None and (
        bound.direct_mention_message_id,
        bound.chat_session_id,
        bound.lease_holder,
        bound.lease_fence,
        bound.door_release_revision,
    ) == ("message-1", grant, "worker", 1, 7), "renewal preserves the original stamp"

    await clock.set(clock.now() + timedelta(minutes=4))
    with pytest.raises(StaleFence):
        await store.renew_lease(old, now=clock.now(), ttl=timedelta(minutes=5))
    with pytest.raises(StaleFence):
        async with sessions.begin() as db:
            await bind_origin_session(
                db,
                origin_id=origins[1].id,
                chat_session_id=grant,
                lease=old,
                direct_mention_message_id="message-1",
                direct_mention_user_id="101",
                attended=True,
                human_invocation=True,
                mention_check=lambda: True,
            )
    stranded = await read_bound()
    assert stranded is not None and (stranded.id, stranded.lease_holder, stranded.lease_fence) == (
        origins[0].id,
        "worker",
        1,
    ), "expiry closes the lease while a crash can leave stored evidence"

    current = await store.acquire_lease(
        slot, holder="worker", turn_id="next", now=clock.now(), ttl=timedelta(minutes=5)
    )
    malformed_slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id="invalid", platform="discord", channel_id="parent"),
            thread_id="thread",
        ),
        account_id=slot.account_id,
    )
    for stale in (
        current.model_copy(update={"turn_id": "other-turn"}),
        current.model_copy(
            update={"slot": slot.model_copy(update={"account_id": str(uuid.uuid4())})}
        ),
        current.model_copy(update={"slot": malformed_slot}),
    ):
        with pytest.raises(StaleFence):
            async with sessions.begin() as db:
                await bind_origin_session(
                    db,
                    origin_id=origins[1].id,
                    chat_session_id=grant,
                    lease=stale,
                    direct_mention_message_id="message-1",
                    direct_mention_user_id="101",
                    attended=True,
                    human_invocation=True,
                    mention_check=lambda: True,
                )
        assert (await read_bound()).id == origins[0].id, "a different acquisition cannot displace"
    active_filter = ThreadLease.tenant_id == tenant.id
    async with sessions.begin() as db:
        await db.execute(update(ThreadLease).where(active_filter).values(last_fence=3))
    with pytest.raises(StaleFence):
        async with sessions.begin() as db:
            await bind_origin_session(
                db,
                origin_id=origins[1].id,
                chat_session_id=grant,
                lease=current,
                direct_mention_message_id="message-1",
                direct_mention_user_id="101",
                attended=True,
                human_invocation=True,
                mention_check=lambda: True,
            )
    assert (await read_bound()).id == origins[0].id, "a contradictory fence cannot displace"
    async with sessions.begin() as db:
        await db.execute(update(ThreadLease).where(active_filter).values(last_fence=2))
    async with sessions.begin() as db:
        await bind_origin_session(
            db,
            origin_id=origins[0].id,
            chat_session_id=grant,
            lease=current,
            direct_mention_message_id="message-1",
            direct_mention_user_id="101",
            attended=True,
            human_invocation=True,
            mention_check=lambda: True,
        )
    with pytest.raises(StaleFence):
        async with sessions.begin() as db:
            await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=None, lease=old)
    async with sessions.begin() as db:
        await revoke_origin_read_stamp(
            db, origin_id=origins[0].id, expected_binding=(grant, "worker", 1)
        )
        await bind_origin_session(
            db, origin_id=origins[0].id, chat_session_id=None, expected_binding=(grant, "worker", 1)
        )
    successor = await read_bound()
    assert successor is not None and (
        successor.id,
        successor.lease_holder,
        successor.lease_fence,
    ) == (
        origins[0].id,
        "worker",
        2,
    ), "delayed cleanup leaves the successor on the same origin"
    assert successor.direct_mention_message_id == "message-1", "a stale fence cannot revoke reads"
    assert await committed_read_stamp(
        sessions, origin_id=successor.id, grant=grant, lease=current
    ) == (grant, "worker", 2)

    for wrong_origin_id, wrong_binding in (
        (origins[0].id, ("old-grant", "worker", 2)),
        (origins[0].id, (grant, "other", 2)),
        (origins[1].id, (grant, "worker", 2)),
    ):
        async with sessions.begin() as db:
            await revoke_origin_read_stamp(
                db, origin_id=wrong_origin_id, expected_binding=wrong_binding
            )
        assert await read_bound() == successor, "every part of the revocation identity must match"

    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=grant)
        await bind_origin_session(db, origin_id=origins[0].id, chat_session_id="native-grant")
        await bind_origin_session(
            db,
            origin_id=origins[0].id,
            chat_session_id=None,
            expected_binding=("old-grant", "worker", 2),
        )
        await bind_origin_session(
            db, origin_id=origins[0].id, chat_session_id=None, expected_binding=(grant, "other", 2)
        )
        await bind_origin_session(db, origin_id=origins[0].id, chat_session_id=None)
    successor = await read_bound()
    assert successor is not None and (successor.lease_holder, successor.lease_fence) == (
        "worker",
        2,
    ), "an unleased rebind and cleanup for a different binding leave the stamp"

    async with sessions.begin() as db:
        await bind_origin_session(
            db,
            origin_id=origins[1].id,
            chat_session_id=grant,
            lease=current,
            direct_mention_message_id="message-1",
            direct_mention_user_id="101",
            attended=True,
            human_invocation=True,
            mention_check=lambda: True,
        )
        displaced = await get_active_origin(
            db,
            origin_id=origins[0].id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=clock.now(),
        )
        assert displaced is not None and (
            displaced.direct_mention_message_id,
            displaced.chat_session_id,
            displaced.lease_holder,
            displaced.lease_fence,
            displaced.door_release_revision,
        ) == (
            "message-1",
            None,
            None,
            None,
            7,
        ), "displacement clears the old binding and preserves the release revision"
        await bind_origin_session(
            db, origin_id=origins[0].id, chat_session_id=None, expected_binding=(grant, "worker", 2)
        )
        await revoke_origin_read_stamp(
            db, origin_id=origins[0].id, expected_binding=(grant, "worker", 2)
        )
    active = await read_bound()
    assert active is not None and (active.id, active.lease_holder, active.lease_fence) == (
        origins[1].id,
        "worker",
        2,
    ), "cleanup also matches the origin when the grant, holder and fence match"
    assert active.direct_mention_message_id == "message-1"
    assert await committed_read_stamp(
        sessions, origin_id=active.id, grant=grant, lease=current
    ) == (grant, "worker", 2)
    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origins[1].id, chat_session_id=None, lease=current)
        cleared = await get_active_origin(
            db,
            origin_id=origins[1].id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=clock.now(),
        )
        assert cleared is not None and (
            cleared.direct_mention_message_id,
            cleared.chat_session_id,
            cleared.lease_holder,
            cleared.lease_fence,
            cleared.door_release_revision,
        ) == ("message-1", None, None, None, None), (
            "an entry with a lease and no grant clears the whole stamp"
        )
    async with sessions.begin() as db:
        assert await bind_origin_session(
            db,
            origin_id=origins[1].id,
            chat_session_id=grant,
            lease=current,
            direct_mention_message_id="message-1",
            direct_mention_user_id="101",
            attended=True,
            human_invocation=True,
            mention_check=lambda: True,
        ) == (grant, current.holder, current.fence)
    predecessor = await read_bound()
    assert predecessor is not None and predecessor.id == origins[1].id

    execute = AsyncSession.execute
    displaced, resume = asyncio.Event(), asyncio.Event()
    binding_session: AsyncSession | None = None

    async def hold_displacement(db, statement, *args, **kwargs):
        result = await execute(db, statement, *args, **kwargs)
        if db is binding_session and _is_origin_update(statement) and not displaced.is_set():
            displaced.set()
            await resume.wait()
        return result

    async def write_binding():
        nonlocal binding_session
        async with sessions.begin() as db:
            binding_session = db
            return await bind_origin_session(
                db,
                origin_id=origins[0].id,
                chat_session_id=grant,
                lease=current,
                direct_mention_message_id="message-1",
                direct_mention_user_id="101",
                attended=True,
                human_invocation=True,
                mention_check=lambda: True,
            )

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "execute", hold_displacement)
        async with asyncio.TaskGroup() as group:
            writer = group.create_task(write_binding())
            try:
                await displaced.wait()
                await clock.set(current.expires_at)
            finally:
                resume.set()
        assert writer.result() is None
    bound = await read_bound()
    assert bound is not None and bound.id == origins[0].id
    assert _evidence(bound) == ("message-1", grant, None, None, 7)
    async with sessions() as db:
        cleared = await db.get(TurnOrigin, origins[1].id)
        assert cleared is not None
        assert _evidence(cleared) == ("message-1", None, None, None, None)
    await store.release_lease(current)

    owner = await store.acquire_lease(
        slot, holder="worker", turn_id="owner", now=clock.now(), ttl=timedelta(minutes=5)
    )
    try:
        owner_binding = (grant, owner.holder, owner.fence)
        async with sessions.begin() as db:
            assert (
                await bind_origin_session(
                    db,
                    origin_id=origins[1].id,
                    chat_session_id=grant,
                    lease=owner,
                    direct_mention_message_id="message-1",
                    direct_mention_user_id="101",
                    attended=True,
                    human_invocation=True,
                    mention_check=lambda: True,
                )
                == owner_binding
            )
        async with sessions.begin() as db:
            await revoke_origin_read_stamp(
                db, origin_id=origins[1].id, expected_binding=owner_binding
            )
        revoked = await read_bound()
        assert revoked is not None and _evidence(revoked) == (None, *owner_binding, None)
        async with sessions.begin() as db:
            await bind_origin_session(
                db, origin_id=revoked.id, chat_session_id=None, expected_binding=owner_binding
            )
        assert await read_bound() is None, "the current owner's final cleanup clears its grant"
        async with sessions() as db:
            cleared = await db.get(TurnOrigin, revoked.id)
            assert cleared is not None
            assert _evidence(cleared) == (None, None, None, None, None)
    finally:
        await store.release_lease(owner)


@pytest.mark.parametrize(
    "case",
    [
        "qualified",
        "origin-unattended",
        "wrong-message",
        "wrong-thread",
        "wrong-platform-message",
        "absent-author",
        "wrong-author",
        "missing-expected-author",
        "wrong-account",
        "missing-principal",
    ],
)
async def test_original_message_evidence_and_attendance_at_leased_binding(
    db_committing_engine: AsyncEngine, db_clean: None, case: str
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    now = datetime.now(UTC)
    attended = case != "origin-unattended"
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        lease_account = (
            await make_account(db, tenant=tenant) if case == "wrong-account" else account
        )
        if case != "missing-principal":
            await make_platform_principal(
                db, tenant=tenant, account=account, platform="discord", external_id="101"
            )
        origin = await _origin(
            db,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            parent_channel_id="parent",
            thread_id="other" if case == "wrong-thread" else "thread",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            attended=attended,
            public_thread=True,
            platform_message_id="different" if case == "wrong-platform-message" else "message",
            direct_mention_message_id="message",
            direct_mention_user_id=None if case == "absent-author" else "101",
            now=now,
            expires_at=now + timedelta(hours=1),
        )
        assert origin.direct_mention_message_id == ("message" if attended else None)
        if not attended:
            # Exercise the stored-attendance guard independently of origin creation.
            await db.execute(
                update(TurnOrigin)
                .where(TurnOrigin.id == origin.id)
                .values(direct_mention_message_id="message")
            )
    store = mux_state.PostgresStateStore(sessions)
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="mapping"),
            thread_id="thread",
        ),
        account_id=str(lease_account.id),
    )
    lease = await store.acquire_lease(
        slot, holder="worker", turn_id="turn", now=now, ttl=timedelta(minutes=1)
    )
    async with sessions.begin() as db:
        stamped = await bind_origin_session(
            db,
            origin_id=origin.id,
            chat_session_id="ordinary",
            lease=lease,
            direct_mention_message_id="other" if case == "wrong-message" else "message",
            direct_mention_user_id={"wrong-author": "102", "missing-expected-author": None}.get(
                case, "101"
            ),
            attended=True,
            human_invocation=True,
            memory_read_only=True,
            mention_check=lambda: True,
        )
    assert stamped == (("ordinary", lease.holder, lease.fence) if case == "qualified" else None), (
        "only an update that writes both lease fields returns a stamp"
    )
    async with sessions() as db:
        bound = await get_active_origin(
            db,
            origin_id=origin.id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=now,
        )
    assert bound is not None and bound.memory_read_only is True
    assert (bound.direct_mention_message_id, bound.attended, bound.chat_session_id) == (
        "message",
        attended,
        "ordinary",
    ), "ordinary binding preserves the stored evidence and attendance"
    assert (bound.lease_holder, bound.lease_fence) == (
        (lease.holder, lease.fence) if case == "qualified" else (None, None)
    ), "only the attended origin with matching evidence receives a stamp"
    await store.release_lease(lease)


@pytest.mark.parametrize("human", [False, True])
async def test_signed_origin_keeps_attendance_separate_from_calling_grant(
    db_session: AsyncSession, human: bool
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    await make_platform_principal(
        db_session, tenant=tenant, account=account, platform="discord", external_id="101"
    )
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
        platform_message_id="trigger",
        direct_mention_message_id="trigger",
        direct_mention_user_id="101",
        public_thread=True,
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
    assert (current.direct_mention_message_id, current.lease_holder, current.lease_fence) == (
        "trigger",
        None,
        None,
    ), "an ordinary unleased binding never mints a stamp"

    await bind_origin_session(db_session, origin_id=origin.id, chat_session_id=str(origin.id))
    rebound = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        now=now,
    )
    assert rebound is not None and (
        rebound.chat_session_id,
        rebound.memory_read_only,
        rebound.direct_mention_message_id,
        rebound.lease_holder,
        rebound.lease_fence,
    ) == (str(origin.id), False, "trigger", None, None)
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

    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="mapping"),
            thread_id="thread",
        ),
        account_id=str(account.id),
    )
    lease = await mux_state.acquire_lease(
        db_session,
        slot,
        holder="worker",
        turn_id="turn",
        clock=mux_state.fixed_clock(now),
        ttl=timedelta(minutes=1),
    )
    for attended, invocation, expected in (
        (True, True, ("signed-session", "worker", 1)),
        (True, None, None),
        (True, True, ("signed-session", "worker", 1)),
        (True, False, None),
        (False, True, None),
        (True, True, None),
    ):
        assert (
            await bind_origin_session(
                db_session,
                origin_id=origin.id,
                chat_session_id="signed-session",
                lease=lease,
                attended=attended,
                human_invocation=invocation,
                direct_mention_message_id="trigger",
                direct_mention_user_id="101",
                mention_check=lambda: True,
            )
            == expected
        )
    bound = await get_active_origin(
        db_session,
        origin_id=origin.id,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        now=now,
    )
    assert bound is not None and not bound.attended
    assert (bound.chat_session_id, bound.lease_holder, bound.lease_fence) == (
        "signed-session",
        None,
        None,
    )


def _is_origin_update(statement: object) -> bool:
    return isinstance(statement, Update) and statement.table.name == "turn_origins"


def _evidence(
    row: TurnOrigin | TurnOriginRow,
) -> tuple[str | None, str | None, str | None, int | None, int | None]:
    return (
        row.direct_mention_message_id,
        row.chat_session_id,
        row.lease_holder,
        row.lease_fence,
        row.door_release_revision,
    )


@dataclass
class _OriginBinding:
    clock: OriginClock
    store: mux_state.PostgresStateStore
    lease: Lease
    target: TurnOriginRow
    predecessor: TurnOriginRow
    principal: PlatformPrincipalRow
    grant: str = "session-grant"
    released: bool = False

    @property
    def stamp(self) -> tuple[str, str, int]:
        return self.grant, self.lease.holder, self.lease.fence

    async def bind(
        self,
        db: AsyncSession,
        *,
        mention_check: Callable[[], bool] | None = lambda: True,
        memory_read_only: bool = False,
        human_invocation: bool | None = True,
        attended: bool | None = True,
    ) -> tuple[str, str, int] | None:
        return await bind_origin_session(
            db,
            origin_id=self.target.id,
            chat_session_id=self.grant,
            lease=self.lease,
            direct_mention_message_id="message-1",
            direct_mention_user_id="101",
            attended=attended,
            human_invocation=human_invocation,
            mention_check=mention_check,
            memory_read_only=memory_read_only,
        )

    async def read_stamp(self, db: AsyncSession) -> ReadStamp | None:
        return await read_stamp_in(db, origin_id=self.target.id, grant=self.grant, lease=self.lease)

    async def stored_evidence(self, origin_id: uuid.UUID) -> tuple[str | None, dict | None]:
        async with self.clock.sessions() as db:
            row = (
                await db.execute(
                    select(
                        TurnOrigin.direct_mention_user_id, TurnOrigin.door_release_evidence
                    ).where(TurnOrigin.id == origin_id)
                )
            ).one()
            return row[0], row[1]

    async def confirm(self) -> tuple[str, str, int] | None:
        return await committed_read_stamp(
            self.clock.sessions, origin_id=self.target.id, grant=self.grant, lease=self.lease
        )

    async def release(self) -> None:
        await self.store.release_lease(self.lease)
        self.released = True

    async def read(self, origin_id: uuid.UUID) -> TurnOrigin:
        async with self.clock.sessions() as db:
            row = await db.get(TurnOrigin, origin_id)
            assert row is not None
            return row


@pytest.fixture
async def origin_binding(origin_clock: OriginClockFactory) -> AsyncIterator[_OriginBinding]:
    async with origin_clock(_ORIGIN_INSTANT) as clock:
        async with clock.sessions.begin() as db:
            tenant = await make_tenant(db)
            account = await make_account(db, tenant=tenant)
            principal = await make_platform_principal(
                db, tenant=tenant, account=account, platform="discord", external_id="101"
            )
            target, predecessor = [
                await _origin(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    parent_channel_id="parent",
                    thread_id="thread",
                    configuration_target_ma_agent_id=None,
                    configuration_target_name=None,
                    platform_message_id=message_id,
                    direct_mention_message_id=message_id,
                    direct_mention_user_id="101",
                    public_thread=True,
                    now=clock.now(),
                    expires_at=clock.now() + timedelta(hours=1),
                )
                for message_id in ("message-1", "message-2")
            ]
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == target.id).values(door_release_revision=7)
            )
        store = mux_state.PostgresStateStore(clock.sessions)
        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant.id), platform="discord", channel_id="mapping"
                ),
                thread_id="thread",
            ),
            account_id=str(account.id),
        )
        lease = await store.acquire_lease(
            slot, holder="worker", turn_id="turn", now=clock.now(), ttl=timedelta(seconds=150)
        )
        binding = _OriginBinding(clock, store, lease, target, predecessor, principal)
        try:
            async with clock.sessions.begin() as db:
                assert (
                    await bind_origin_session(
                        db,
                        origin_id=predecessor.id,
                        chat_session_id=binding.grant,
                        lease=lease,
                        direct_mention_message_id="message-2",
                        direct_mention_user_id="101",
                        attended=True,
                        human_invocation=True,
                        mention_check=lambda: True,
                    )
                    == binding.stamp
                )
            assert _evidence(await binding.read(predecessor.id)) == (
                "message-2",
                *binding.stamp,
                None,
            )
            yield binding
        finally:
            if not binding.released:
                await binding.release()


async def test_live_dm_stamp_requires_an_attended_message_from_the_bound_author(
    origin_binding: _OriginBinding,
) -> None:
    binding = origin_binding
    scope = "dm:private-chat"
    slot = Slot(
        thread=ThreadRef(channel=binding.lease.slot.thread.channel, thread_id=scope),
        account_id=binding.lease.slot.account_id,
    )
    lease = await binding.store.acquire_lease(
        slot,
        holder="worker",
        turn_id="dm-turn",
        now=binding.clock.now(),
        ttl=timedelta(seconds=150),
    )
    base = {
        "tenant_id": binding.target.tenant_id,
        "account_id": binding.target.account_id,
        "platform": "discord",
        "parent_channel_id": "dm-channel",
        "thread_id": scope,
        "configuration_target_ma_agent_id": None,
        "configuration_target_name": None,
        "platform_message_id": "message",
        "platform_channel_id": "dm-channel",
        "own_dm_reach": True,
        "now": binding.clock.now(),
        "expires_at": binding.clock.now() + timedelta(hours=1),
    }
    try:
        async with binding.clock.sessions.begin() as db:
            for origin_changes, bind_changes in (
                ({"own_dm_reach": False}, {}),  # A watch or timer in a DM.
                ({"platform_message_id": None}, {}),  # A wake.
                ({"platform_message_id": " "}, {}),
                ({"helper_of": binding.target.id}, {}),
                ({"platform_channel_id": "another-channel"}, {}),
                ({"shared_channel": True}, {}),
                ({"sender_foreign": True}, {}),
                ({"attended": False}, {}),
                ({}, {"human_invocation": False}),
                ({}, {"private_user_id": "someone-else"}),
                ({}, {"attended": False}),
            ):
                origin = await _origin(db, **(base | origin_changes))
                bind = {
                    "origin_id": origin.id,
                    "chat_session_id": "private-grant",
                    "lease": lease,
                    "private_user_id": "101",
                    "attended": True,
                    "human_invocation": True,
                }
                assert await bind_origin_session(db, **(bind | bind_changes)) is None
            origin = await _origin(db, **base)
            assert await bind_origin_session(
                db,
                origin_id=origin.id,
                chat_session_id="private-grant",
                lease=lease,
                private_user_id="101",
                attended=True,
                human_invocation=True,
            ) == ("private-grant", lease.holder, lease.fence)
            assert (
                await read_stamp_in(
                    db,
                    origin_id=origin.id,
                    grant="private-grant",
                    lease=lease,
                )
                is None
            )
    finally:
        await binding.store.release_lease(lease)


@pytest.mark.parametrize("operation", ["read", "confirmation", "qualified", "unqualified"])
async def test_origin_requires_the_exact_acquisition(
    origin_binding: _OriginBinding, operation: str
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    async with sessions.begin() as writer:
        assert await fixture.bind(writer) == fixture.stamp
    before = _evidence(await fixture.read(fixture.target.id))
    predecessor = _evidence(await fixture.read(fixture.predecessor.id))
    async with sessions() as reader:
        genuine = await fixture.read_stamp(reader)
    assert genuine is not None
    assert await fixture.confirm() == fixture.stamp
    offset = replace(
        fixture,
        lease=fixture.lease.model_copy(
            update={
                "acquired_at": fixture.lease.acquired_at.astimezone(timezone(timedelta(hours=2))),
            }
        ),
    )
    async with sessions.begin() as writer:
        assert await offset.bind(writer) == fixture.stamp
        assert await offset.read_stamp(writer) == genuine
    assert await offset.confirm() == fixture.stamp

    earlier = replace(
        fixture,
        lease=fixture.lease.model_copy(
            update={
                "acquired_at": fixture.lease.acquired_at - timedelta(microseconds=1),
            }
        ),
    )
    statements = []

    def observe(_conn, _cursor, statement, _parameters, _context, _executemany):
        if TurnOrigin.__tablename__ in statement:
            statements.append("origin")
        if "pg_advisory_xact_lock(" in statement:
            statements.append("grant")

    engine = sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", observe)
    try:
        if operation == "read":
            async with sessions() as reader:
                stamp = await earlier.read_stamp(reader)
            result = "stamp" if stamp is not None else None
        elif operation == "confirmation":
            result = "stamp" if await earlier.confirm() is not None else None
        else:
            result = "bound"
            try:
                async with sessions.begin() as writer:
                    await earlier.bind(writer, human_invocation=operation == "qualified")
            except StaleFence:
                result = "stale"
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    assert (result, statements) == (None if operation in ("read", "confirmation") else "stale", [])
    assert _evidence(await fixture.read(fixture.target.id)) == before
    assert _evidence(await fixture.read(fixture.predecessor.id)) == predecessor
    assert await fixture.confirm() == fixture.stamp


@pytest.mark.parametrize(
    ("expiring", "expires"),
    [
        ("lease", True),
        ("lease", False),
        ("origin", True),
        ("origin", False),
        ("both", True),
        ("edit", False),
    ],
)
async def test_binding_expiry_while_target_is_locked(
    origin_binding: _OriginBinding, monkeypatch: pytest.MonkeyPatch, expiring: str, expires: bool
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    displacement_done = asyncio.Event()
    execute = AsyncSession.execute
    binding_db: AsyncSession | None = None
    binding_pid: int | None = None
    original_still_eligible = True

    async def observe_displacement(db, statement, *args, **kwargs):
        result = await execute(db, statement, *args, **kwargs)
        if db is binding_db and _is_origin_update(statement) and not displacement_done.is_set():
            displacement_done.set()
        return result

    async def write_binding():
        nonlocal binding_db, binding_pid
        async with sessions.begin() as db:
            binding_db = db
            binding_pid = await db.scalar(select(func.pg_backend_pid()))
            return await fixture.bind(db, mention_check=lambda: original_still_eligible)

    deadline = fixture.lease.expires_at
    if expiring == "origin":
        deadline -= timedelta(seconds=1)
    if expiring in ("origin", "both"):
        async with sessions.begin() as db:
            await db.execute(
                update(TurnOrigin)
                .where(TurnOrigin.id == fixture.target.id)
                .values(expires_at=deadline)
            )
    monkeypatch.setattr(AsyncSession, "execute", observe_displacement)
    async with asyncio.TaskGroup() as group, sessions.begin() as blocker:
        blocker_pid = await blocker.scalar(select(func.pg_backend_pid()))
        assert (
            await blocker.scalar(
                select(TurnOrigin.id).where(TurnOrigin.id == fixture.target.id).with_for_update()
            )
            == fixture.target.id
        )
        writer = group.create_task(write_binding())
        await displacement_done.wait()
        assert isinstance(blocker_pid, int) and isinstance(binding_pid, int)
        await wait_for_origin_lock(sessions, blocker=blocker_pid, waiter=binding_pid)
        await fixture.clock.set(deadline if expires else deadline - timedelta(milliseconds=1))
        if expiring == "edit":
            original_still_eligible = False
        await wait_for_origin_lock(sessions, blocker=blocker_pid, waiter=binding_pid)
    refused = expires or expiring == "edit"
    bound = await fixture.read(fixture.target.id)
    previous = await fixture.read(fixture.predecessor.id)
    assert writer.result() == (None if refused else fixture.stamp)
    assert _evidence(bound) == (
        ("message-1", fixture.grant, None, None, 7) if refused else ("message-1", *fixture.stamp, 7)
    )
    assert _evidence(previous) == ("message-2", None, None, None, None)


async def test_binding_uses_the_stored_acquisition_expiry(origin_binding: _OriginBinding) -> None:
    fixture = origin_binding
    renewed = await fixture.store.renew_lease(
        fixture.lease, now=fixture.clock.now(), ttl=timedelta(seconds=180)
    )
    await fixture.clock.set(fixture.lease.expires_at + timedelta(milliseconds=1))
    async with fixture.clock.sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp, "a stale copy cannot shorten a renewal"
    assert await fixture.confirm() == fixture.stamp
    await fixture.clock.set(renewed.expires_at)
    fixture.lease = renewed.model_copy(
        update={"expires_at": renewed.expires_at + timedelta(seconds=1)}
    )
    async with fixture.clock.sessions.begin() as db:
        with pytest.raises(StaleFence):
            await fixture.bind(db)


async def test_read_stamp_in_returns_the_current_original_principal(
    origin_binding: _OriginBinding,
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    principal = fixture.principal
    async with sessions.begin() as db:
        other_tenant = await make_tenant(db)
        other_account = await make_account(db, tenant=other_tenant)
        db.add(
            PlatformPrincipal(
                tenant_id=principal.tenant_id,
                account_id=principal.account_id,
                platform="discord",
                external_id="102",
            )
        )
        await db.flush()
        assert await fixture.bind(db) == fixture.stamp
        assert await fixture.read_stamp(db) == ReadStamp(
            fixture.target.id, "message-1", "101", principal.id, *fixture.stamp
        )

    for change in (
        {"tenant_id": other_tenant.id},
        {"platform": "slack"},
        {"account_id": other_account.id},
        {"foreign_home_id": "other-home"},
    ):
        async with sessions.begin() as db:
            await db.execute(
                update(PlatformPrincipal)
                .where(PlatformPrincipal.id == principal.id)
                .values(**change)
            )
            assert await fixture.read_stamp(db) is None, change
            await db.execute(
                update(PlatformPrincipal)
                .where(PlatformPrincipal.id == principal.id)
                .values(
                    tenant_id=principal.tenant_id,
                    platform="discord",
                    account_id=principal.account_id,
                    foreign_home_id=None,
                )
            )

    replacement_id = uuid.uuid4()
    async with sessions.begin() as db:
        await db.execute(delete(PlatformPrincipal).where(PlatformPrincipal.id == principal.id))
        assert await fixture.read_stamp(db) is None, (
            "another identity on the same account cannot substitute"
        )
        db.add(
            PlatformPrincipal(
                id=replacement_id,
                tenant_id=principal.tenant_id,
                account_id=principal.account_id,
                platform="discord",
                external_id="101",
            )
        )
        await db.flush()
        assert await fixture.read_stamp(db) == ReadStamp(
            fixture.target.id, "message-1", "101", replacement_id, *fixture.stamp
        )


async def test_read_stamp_in_uses_the_callers_transaction(origin_binding: _OriginBinding) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    async with sessions() as db:
        assert await fixture.bind(db) == fixture.stamp
        connection = await db.connection()
        statements: list[str] = []
        checkouts: list[object] = []

        def observe_sql(conn, cursor, statement, params, context, many):
            statements.append(statement)

        def observe_checkout(*args):
            checkouts.append(args)

        event.listen(connection.sync_connection, "before_cursor_execute", observe_sql)
        event.listen(connection.sync_engine, "checkout", observe_checkout)
        try:
            from daimon.core._models import Account

            unrelated = Account(tenant_id=fixture.target.tenant_id)
            db.add(unrelated)
            assert await fixture.read_stamp(db) == ReadStamp(
                fixture.target.id, "message-1", "101", fixture.principal.id, *fixture.stamp
            ), "a committed-only checkout cannot see the caller's provisional binding"
            assert unrelated in db.new and db.in_transaction()
            assert await db.connection() is connection and checkouts == []
            assert statements and all(
                statement.lstrip().startswith(("SELECT", "WITH"))
                and "FOR SHARE" not in statement
                and "FOR UPDATE" not in statement
                and "FOR NO KEY UPDATE" not in statement
                for statement in statements
            )
            await db.rollback()
        finally:
            event.remove(connection.sync_connection, "before_cursor_execute", observe_sql)
            event.remove(connection.sync_engine, "checkout", observe_checkout)
    assert await fixture.confirm() is None, "the reader leaves rollback to the caller"


@pytest.mark.parametrize("source", ["origin", "principal", "lease"])
async def test_read_stamp_in_rejects_stale_and_unflushed_sources(
    origin_binding: _OriginBinding, source: str
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
    async with sessions() as db:
        if source == "origin":
            cached = await db.get(TurnOrigin, fixture.target.id)
            field, replacement = "direct_mention_message_id", None
        elif source == "principal":
            cached = await db.get(PlatformPrincipal, fixture.principal.id)
            field, replacement = "foreign_home_id", "other-home"
        else:
            cached = (await db.scalars(select(ThreadLease))).one()
            field, replacement = "last_fence", 2
        assert cached is not None
        original = getattr(cached, field)
        setattr(cached, field, replacement)
        with pytest.raises(UnflushedReadState):
            await fixture.read_stamp(db)
        assert getattr(cached, field) == replacement
        setattr(cached, field, original)
        await db.delete(cached)
        with pytest.raises(UnflushedReadState):
            await fixture.read_stamp(db)
        db.add(cached)
        pending = type(cached)()
        db.add(pending)
        with pytest.raises(UnflushedReadState):
            await fixture.read_stamp(db)
        assert pending in db.new
        db.expunge(pending)

        model = type(cached)
        row_id = cached.id
        async with sessions.begin() as writer:
            await writer.execute(
                update(model).where(model.id == row_id).values(**{field: replacement})
            )
        try:
            assert await fixture.read_stamp(db) is None, "stale ORM state cannot confirm"
            assert getattr(cached, field) == original
            if source == "lease":
                with pytest.raises(StaleFence):
                    await fixture.store.release_lease(fixture.lease)
        finally:
            if source == "lease":
                async with sessions.begin() as writer:
                    restored = await writer.execute(
                        update(ThreadLease)
                        .where(ThreadLease.id == row_id, ThreadLease.last_fence == replacement)
                        .values(last_fence=original)
                        .returning(ThreadLease.active)
                    )
                    assert restored.scalar_one() == fixture.lease.model_dump(mode="json")


async def test_binding_commit_after_expiry_cannot_prove_a_stamp(
    origin_binding: _OriginBinding,
) -> None:
    fixture = origin_binding
    deadline = fixture.lease.expires_at
    await fixture.clock.set(deadline - timedelta(milliseconds=1))
    async with fixture.clock.sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
        uncommitted = await fixture.read(fixture.target.id)
        assert _evidence(uncommitted) == ("message-1", None, None, None, 7)
        await fixture.clock.set(deadline)
    assert _evidence(await fixture.read(fixture.target.id)) == ("message-1", *fixture.stamp, 7)
    assert await fixture.confirm() is None
    with pytest.raises(StaleFence):
        await fixture.store.renew_lease(
            fixture.lease, now=fixture.clock.now(), ttl=timedelta(seconds=150)
        )


async def test_binding_commit_at_expiry_rejected_by_second_lease_check(
    origin_binding: _OriginBinding, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    deadline = fixture.lease.expires_at
    await fixture.clock.set(deadline - timedelta(milliseconds=1))
    binding_written, allow_commit, binding_committed = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    first_checked, allow_origin_read = asyncio.Event(), asyncio.Event()
    order: list[str] = []
    reader: asyncio.Task[tuple[str, str, int] | None] | None = None
    reader_db: AsyncSession | None = None
    rejected: list[str] = []
    current_lease = turn_origins.current_lease
    require_lease = turn_origins.require_lease
    scalar = AsyncSession.scalar

    async def write_binding() -> None:
        async with sessions.begin() as db:
            assert await fixture.bind(db) == fixture.stamp
            binding_written.set()
            await allow_commit.wait()
        order.append("binding committed")
        binding_committed.set()

    async def observe_lease(db: AsyncSession, lease: Lease) -> None:
        nonlocal reader_db
        await require_lease(db, lease)
        if asyncio.current_task() is reader:
            reader_db = db
            order.append("first check succeeded")
            first_checked.set()
            await allow_origin_read.wait()

    async def observe_current_lease(db: AsyncSession, slot: Slot, *, lock: bool, **kwargs):
        result = await current_lease(db, slot, lock=lock, **kwargs)
        if asyncio.current_task() is reader:
            assert db is reader_db and not lock
            assert order[-1] == "matching origin observed"
            rejected.append(result)
            order.append("second check rejected")
        return result

    async def observe_origin(db, statement, *args, **kwargs):
        found = await scalar(db, statement, *args, **kwargs)
        if (
            db is reader_db
            and isinstance(statement, Select)
            and list(statement.selected_columns) == [TurnOrigin.__table__.c.id]
        ):
            assert found == fixture.target.id
            order.append("matching origin observed")
        return found

    monkeypatch.setattr(turn_origins, "require_lease", observe_lease)
    monkeypatch.setattr(turn_origins, "current_lease", observe_current_lease)
    monkeypatch.setattr(AsyncSession, "scalar", observe_origin)
    async with asyncio.TaskGroup() as group:
        group.create_task(write_binding())
        try:
            await binding_written.wait()
            reader = group.create_task(fixture.confirm())
            await first_checked.wait()
            assert order == ["first check succeeded"] and not binding_committed.is_set()
            assert fixture.clock.now() == deadline - timedelta(milliseconds=1)
            assert _evidence(await fixture.read(fixture.target.id)) == (
                "message-1",
                None,
                None,
                None,
                7,
            )
            await fixture.clock.set(deadline)
            allow_commit.set()
            await binding_committed.wait()
            row = await fixture.read(fixture.target.id)
            assert row.id == fixture.target.id
            assert _evidence(row) == ("message-1", *fixture.stamp, 7)
            assert row.platform_message_id == "message-1" and row.expires_at > deadline
            assert row.attended and row.human_invocation and row.public_thread
            assert not (row.shared_channel or row.sender_foreign or row.is_setup)
            assert row.helper_of is None and row.helper_key is None
            allow_origin_read.set()
        finally:
            allow_commit.set()
            allow_origin_read.set()
    assert reader is not None and reader.result() is None
    assert rejected == ["expired"]
    assert order == [
        "first check succeeded",
        "binding committed",
        "matching origin observed",
        "second check rejected",
    ]


async def test_binding_commit_before_expiry_proves_the_acquisition(
    origin_binding: _OriginBinding,
) -> None:
    fixture = origin_binding
    async with fixture.clock.sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
    assert await fixture.confirm() == fixture.stamp
    async with fixture.clock.sessions() as db:
        assert await fixture.read_stamp(db) == ReadStamp(
            fixture.target.id, "message-1", "101", fixture.principal.id, *fixture.stamp
        )
    await fixture.clock.set(fixture.clock.now() + timedelta(seconds=30))
    renewed = await fixture.store.renew_lease(
        fixture.lease, now=fixture.clock.now(), ttl=timedelta(seconds=150)
    )
    assert (renewed.holder, renewed.fence) == fixture.stamp[1:]
    await fixture.clock.set(fixture.lease.expires_at)
    assert await fixture.confirm() == fixture.stamp
    await fixture.release()
    assert await fixture.confirm() is None
    successor = await fixture.store.acquire_lease(
        renewed.slot,
        holder=renewed.holder,
        turn_id="successor",
        now=fixture.clock.now(),
        ttl=timedelta(seconds=150),
    )
    try:
        assert successor.fence > renewed.fence
        assert await fixture.confirm() is None
    finally:
        await fixture.store.release_lease(successor)


@pytest.mark.parametrize("release_present", [False, True], ids=["unreleased", "released"])
async def test_read_revocation_preserves_the_execution_grant_until_final_cleanup(
    origin_binding: _OriginBinding,
    release_present: bool,
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    origin_id = fixture.target.id
    release = (
        {
            "v": 1,
            "thread_type": 11,
            "category_id": "601",
            "viewer_ids": ["101"],
            "policy_digest": "example",
            "receivers": [],
        }
        if release_present
        else None
    )

    async def session_origin() -> TurnOriginRow | None:
        async with sessions() as db:
            return await get_session_origin(
                db,
                tenant_id=fixture.target.tenant_id,
                account_id=fixture.target.account_id,
                platform="discord",
                chat_session_id=fixture.grant,
                now=fixture.clock.now(),
            )

    async with sessions.begin() as db:
        assert await fixture.bind(db, memory_read_only=True) == fixture.stamp
        if release is not None:
            await db.execute(
                update(TurnOrigin)
                .where(TurnOrigin.id == origin_id)
                .values(door_release_evidence=release)
            )
    assert await fixture.confirm() == fixture.stamp
    async with sessions.begin() as db:
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)

    assert await fixture.confirm() is None, "a live acquisition cannot confirm withdrawn evidence"
    revoked = await session_origin()
    assert revoked is not None and revoked.id == origin_id
    assert fixture.lease.fence > 0
    assert _evidence(revoked) == (None, *fixture.stamp, 7)
    assert revoked.memory_read_only is True
    assert revoked.platform_message_id == "message-1"
    assert await fixture.stored_evidence(origin_id) == ("101", release)
    assert revoked.attended is True and revoked.human_invocation is True

    async with sessions.begin() as db:
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)
    assert await session_origin() == revoked, "a second revoke leaves the origin unchanged"
    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origin_id, chat_session_id="native-grant")
        await bind_origin_session(db, origin_id=origin_id, chat_session_id=None)
    assert await session_origin() == revoked, "ordinary operations cannot move or clear its grant"

    async with sessions.begin() as db:
        await bind_origin_session(
            db, origin_id=origin_id, chat_session_id=None, expected_binding=fixture.stamp
        )
    assert await session_origin() is None
    cleared = TurnOriginRow.model_validate(await fixture.read(origin_id))
    assert _evidence(cleared) == (None, None, None, None, 7)
    assert cleared.memory_read_only is None
    assert await fixture.stored_evidence(origin_id) == ("101", release)
    async with sessions.begin() as db:
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)
    assert TurnOriginRow.model_validate(await fixture.read(origin_id)) == cleared

    await fixture.release()
    successor = await fixture.store.acquire_lease(
        fixture.lease.slot,
        holder=fixture.lease.holder,
        turn_id="successor",
        now=fixture.clock.now(),
        ttl=timedelta(seconds=150),
    )
    try:
        assert successor.fence > fixture.lease.fence
        async with sessions.begin() as db:
            assert (
                await bind_origin_session(
                    db,
                    origin_id=origin_id,
                    chat_session_id=fixture.grant,
                    lease=successor,
                    direct_mention_message_id="message-1",
                    direct_mention_user_id="101",
                    attended=True,
                    human_invocation=True,
                    mention_check=lambda: True,
                )
                is None
            ), "reacquisition also requires stored mention evidence"
        assert (
            await committed_read_stamp(
                sessions, origin_id=origin_id, grant=fixture.grant, lease=successor
            )
            is None
        )

        async with sessions.begin() as db:
            fresh = await _origin(
                db,
                tenant_id=fixture.target.tenant_id,
                account_id=fixture.target.account_id,
                platform="discord",
                parent_channel_id="parent",
                thread_id="thread",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                platform_message_id="message-3",
                direct_mention_message_id="message-3",
                direct_mention_user_id="101",
                public_thread=True,
                now=fixture.clock.now(),
                expires_at=fixture.clock.now() + timedelta(hours=1),
            )
            successor_binding = (fixture.grant, successor.holder, successor.fence)
            assert (
                await bind_origin_session(
                    db,
                    origin_id=fresh.id,
                    chat_session_id=fixture.grant,
                    lease=successor,
                    direct_mention_message_id="message-3",
                    direct_mention_user_id="101",
                    attended=True,
                    human_invocation=True,
                    mention_check=lambda: True,
                )
                == successor_binding
            )
        assert (
            await committed_read_stamp(
                sessions, origin_id=fresh.id, grant=fixture.grant, lease=successor
            )
            == successor_binding
        )
    finally:
        await fixture.store.release_lease(successor)


async def test_revoked_mention_cannot_be_restored_by_binding(
    origin_binding: _OriginBinding,
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    origin_id = fixture.target.id
    async with sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)
    async with sessions.begin() as db:
        assert await fixture.bind(db) is None, "a stale message ID cannot stamp a revoked origin"
    rebound = await fixture.read(origin_id)
    assert rebound is not None and rebound.id == origin_id
    assert _evidence(rebound) == (None, fixture.grant, None, None, 7)
    assert await fixture.confirm() is None

    async with sessions.begin() as db:
        await bind_origin_session(db, origin_id=origin_id, chat_session_id="native")
        await bind_origin_session(db, origin_id=origin_id, chat_session_id=None)
    cleared = await fixture.read(origin_id)
    assert _evidence(cleared) == (None, None, None, None, 7)
    assert await fixture.stored_evidence(origin_id) == ("101", None)


_INELIGIBLE_ORIGIN = {
    "public_thread": False,
    "direct_mention_user_id": None,
    "human_invocation": False,
    "shared_channel": True,
    "sender_foreign": True,
    "is_setup": True,
    "helper_of": None,
    "helper_key": "helper",
}


@pytest.mark.parametrize(
    "case",
    [
        "missing-origin",
        "wrong-grant",
        "wrong-holder",
        "wrong-fence",
        "wrong-account",
        "wrong-turn-id",
        "expired-origin",
        *_INELIGIBLE_ORIGIN,
        "timeout",
        "database-error",
        "cancelled",
        "invalid-tenant",
        "invalid-account",
        "shared-slot",
        "corrupt-lease",
        "blank-grant",
    ],
)
async def test_read_confirmation_fails_closed(
    origin_binding: _OriginBinding, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    fixture = origin_binding
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
    assert await fixture.confirm() == fixture.stamp

    if case in ("database-error", "cancelled"):
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError

        async def failed_lease_read(db: AsyncSession, slot: Slot, *, lock: bool, **kwargs):
            if case == "cancelled":
                asyncio.current_task().cancel()
                await asyncio.sleep(0)
            else:
                await db.execute(text("SELECT 1 / 0"))

        monkeypatch.setattr(turn_origins, "current_lease", failed_lease_read)

        async def read() -> None:
            async with sessions() as db:
                await fixture.read_stamp(db)

        if case == "cancelled":
            with pytest.raises(asyncio.CancelledError):
                await asyncio.create_task(read())
            with pytest.raises(asyncio.CancelledError):
                await asyncio.create_task(fixture.confirm())
        else:
            with pytest.raises(DBAPIError):
                await read()
            assert await fixture.confirm() is None
        return

    origin_id, grant, lease = fixture.target.id, fixture.grant, fixture.lease
    match case:
        case "missing-origin":
            origin_id = uuid.uuid4()
        case "wrong-grant":
            grant = "other-grant"
        case "wrong-holder":
            lease = lease.model_copy(update={"holder": "other-worker"})
        case "wrong-fence":
            lease = lease.model_copy(update={"fence": lease.fence + 1})
        case "wrong-account":
            slot = lease.slot.model_copy(update={"account_id": str(uuid.uuid4())})
            lease = lease.model_copy(update={"slot": slot})
        case "invalid-account" | "shared-slot":
            slot = lease.slot.model_copy(
                update={"account_id": "invalid" if case == "invalid-account" else None}
            )
            lease = lease.model_copy(update={"slot": slot})
        case "invalid-tenant":
            thread = lease.slot.thread
            channel = thread.channel.model_copy(update={"tenant_id": "invalid"})
            slot = lease.slot.model_copy(
                update={"thread": thread.model_copy(update={"channel": channel})}
            )
            lease = lease.model_copy(update={"slot": slot})
        case "corrupt-lease":
            async with sessions.begin() as db:
                await db.execute(update(ThreadLease).values(active={"slot": "invalid"}))
        case "blank-grant":
            grant = " "
        case "wrong-turn-id":
            lease = lease.model_copy(update={"turn_id": "other-turn"})
        case "timeout":
            require_lease = turn_origins.require_lease

            async def fail_confirmation(db: AsyncSession, lease: Lease) -> None:
                await require_lease(db, lease)
                raise TimeoutError("read deadline")

        case _:
            changed = (
                {"expires_at": fixture.clock.now()}
                if case == "expired-origin"
                else {case: uuid.uuid4() if case == "helper_of" else _INELIGIBLE_ORIGIN[case]}
            )
            async with sessions.begin() as db:
                await db.execute(
                    update(TurnOrigin).where(TurnOrigin.id == origin_id).values(**changed)
                )
    before = await fixture.read(fixture.target.id)
    assert _evidence(before) == ("message-1", *fixture.stamp, 7)
    with monkeypatch.context() as patch:
        if case == "timeout":
            patch.setattr(turn_origins, "require_lease", fail_confirmation)
        if case != "timeout":
            async with sessions() as db:
                assert (
                    await read_stamp_in(db, origin_id=origin_id, grant=grant, lease=lease) is None
                )
        assert (
            await committed_read_stamp(sessions, origin_id=origin_id, grant=grant, lease=lease)
            is None
        )
    after = await fixture.read(fixture.target.id)
    assert TurnOriginRow.model_validate(after) == TurnOriginRow.model_validate(before)
    if case == "corrupt-lease":
        async with sessions.begin() as db:
            await db.execute(
                update(ThreadLease).values(active=fixture.lease.model_dump(mode="json"))
            )


@pytest.mark.parametrize("phase", ["creation", "binding"])
@pytest.mark.parametrize("kind", ["true", "missing", "false", "raising"])
async def test_mention_check_at_creation_and_binding(
    origin_binding: _OriginBinding, phase: str, kind: str
) -> None:
    fixture = origin_binding

    def fail_check() -> bool:
        raise TimeoutError("evidence")

    check = {"true": lambda: True, "missing": None, "false": lambda: False, "raising": fail_check}[
        kind
    ]
    survives = kind == "true"
    if phase == "creation":
        template = fixture.target
        async with fixture.clock.sessions.begin() as db:
            origin = await _origin(
                db,
                tenant_id=template.tenant_id,
                account_id=template.account_id,
                platform="discord",
                parent_channel_id="parent",
                thread_id="thread",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                platform_message_id="message-1",
                direct_mention_message_id="message-1",
                direct_mention_user_id="101",
                public_thread=True,
                now=fixture.clock.now(),
                expires_at=fixture.clock.now() + timedelta(hours=1),
                mention_check=check,
            )
        assert _evidence(await fixture.read(origin.id)) == (
            "message-1" if survives else None,
            None,
            None,
            None,
            None,
        )
        assert await fixture.stored_evidence(origin.id) == ("101" if survives else None, None)
    else:
        async with fixture.clock.sessions.begin() as db:
            assert await fixture.bind(db, mention_check=check) == (
                fixture.stamp if survives else None
            )
        assert _evidence(await fixture.read(fixture.target.id)) == (
            "message-1",
            fixture.grant,
            fixture.lease.holder if survives else None,
            fixture.lease.fence if survives else None,
            7,
        )
        assert await fixture.stored_evidence(fixture.target.id) == ("101", None)


async def test_ordinary_origin_reads_do_not_load_signed_columns(
    origin_binding: _OriginBinding,
) -> None:
    from sqlalchemy.exc import InvalidRequestError

    fixture = origin_binding
    async with fixture.clock.sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp

    async def check_ordinary_reads() -> None:
        async with fixture.clock.sessions.begin() as db:
            queries: list[str] = []
            connection = await db.connection()

            def capture(conn, cursor, statement, params, context, many):
                queries.append(statement)

            event.listen(connection.sync_connection, "before_cursor_execute", capture)
            try:
                target = fixture.target
                now = fixture.clock.now()
                scope = dict(
                    tenant_id=target.tenant_id,
                    account_id=target.account_id,
                    platform="discord",
                    now=now,
                )
                active = await get_active_origin(db, origin_id=target.id, **scope)
                live = await turn_origins.get_live_origin(
                    db, origin_id=target.id, tenant_id=target.tenant_id, platform="discord", now=now
                )
                session = await get_session_origin(db, chat_session_id=fixture.grant, **scope)
                listed = await list_active_origins(db, **scope)
                assert active == live == session and active in listed
                assert await _read_execution_origin(db, fixture) == active
                changed = await turn_origins.update_origin_target(
                    db,
                    origin_id=target.id,
                    configuration_target_ma_agent_id="agent-2",
                    configuration_target_name="example",
                )
                assert changed.configuration_target_ma_agent_id == "agent-2"
                model = await db.get(TurnOrigin, target.id)
                fields = {
                    "direct_mention_user_id",
                    "door_release_evidence",
                    "private_answer_withheld",
                }
                assert set(changed.model_dump()).isdisjoint(fields)
                assert fields <= inspect(model).unloaded
                count = len(queries)
                for field in fields:
                    with pytest.raises(InvalidRequestError):
                        getattr(model, field)
                assert len(queries) == count
                assert not any(field in sql for sql in queries for field in fields)
            finally:
                event.remove(connection.sync_connection, "before_cursor_execute", capture)

    await check_ordinary_reads()
    async with fixture.clock.sessions.begin() as db:
        await _set_withheld(db, fixture.target.id, True)
    await check_ordinary_reads()
    assert await fixture.stored_evidence(fixture.target.id) == ("101", None)


@pytest.fixture
async def execution_origin_binding(origin_binding: _OriginBinding) -> _OriginBinding:
    # The grant lock spans schemas, so workers racing these readers need separate grants.
    grant = str(uuid.uuid4())
    async with origin_binding.clock.sessions.begin() as db:
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == origin_binding.predecessor.id)
            .values(chat_session_id=grant)
        )
    origin_binding.grant = grant
    return origin_binding


async def _read_execution_origin(db, fixture, lock="none"):
    return await turn_origins.read_execution_origin(
        db,
        tenant_id=fixture.target.tenant_id,
        account_id=fixture.target.account_id,
        grant=fixture.grant,
        lock=lock,
    )


_FIRST_RELEASE = {
    "v": 1,
    "thread_type": 11,
    "category_id": "601",
    "viewer_ids": ["101"],
    "policy_digest": "none",
    "receivers": [
        {
            "name": "tools",
            "registration_digest": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "space_name": "north",
            "operation_agent": "agent_daimon",
            "tool_key": "tools/read",
            "rooms": ["discord:100:210"],
            "open_threads": ["discord:100:310"],
        }
    ],
}
_OTHER_RELEASE = {**_FIRST_RELEASE, "category_id": "602"}


@dataclass(frozen=True)
class _OriginRelease:
    binding: _OriginBinding
    stamp: ReadStamp

    @property
    def scope(self):
        return {
            "tenant_id": self.binding.predecessor.tenant_id,
            "account_id": self.binding.predecessor.account_id,
            "parent_channel_id": "parent",
            "thread_id": "thread",
        }

    async def read(self, db, **changes):
        identity = dict(
            self.scope,
            origin_id=self.stamp.origin_id,
            message_id=self.stamp.message_id,
            author_id=self.stamp.author_id,
        )
        return await turn_origins.read_origin_release_in(db, **(identity | changes))

    async def record(self, db, **changes):
        release = dict(
            self.scope, stamp=self.stamp, release_revision=0, release_evidence=_FIRST_RELEASE
        )
        return await turn_origins.record_door_release_in(db, **(release | changes))

    async def lock(self, db):
        await turn_origins.lock_origin_grant(db, grant=self.stamp.grant)
        locked = await _read_execution_origin(db, self.binding, "update")
        assert isinstance(locked, TurnOriginRow) and locked.id == self.stamp.origin_id, (
            "the caller must hold the original execution row"
        )


async def _stored_release(db, origin_id):
    return tuple(
        (
            await db.execute(
                select(
                    TurnOrigin.door_release_revision, TurnOrigin.door_release_evidence.cast(Text)
                ).where(TurnOrigin.id == origin_id)
            )
        ).one()
    )


async def _origin_snapshot(db, origin_id):
    columns = TurnOrigin.__table__.c
    row = (await db.execute(select(*columns).where(columns.id == origin_id))).mappings().one()
    return dict(row)


async def _lock_release_origin(db, origin_id):
    assert (
        await db.scalar(select(TurnOrigin.id).where(TurnOrigin.id == origin_id).with_for_update())
        == origin_id
    ), "lock the original row even when its execution no longer matches"


def _assert_released(row, revision=0, document=_FIRST_RELEASE):
    assert type(row) is tuple and len(row) == 2, "the reader returns an actual two-element tuple"
    assert type(row[0]) is int and row[0] == revision, "keep the original access-policy revision"
    assert type(row[1]) is str, "the store returns JSON text"
    parsed = release_disposition(row)
    assert parsed is not None, "a valid record remains a restricted release"
    assert (parsed[0], parsed[1].model_dump(mode="json")) == (revision, document), (
        "preserve the complete original release"
    )


def _assert_invalid_release(row):
    with pytest.raises(ValueError) as invalid:
        release_disposition(row)
    assert str(invalid.value) == "invalid receiver release", "an unreadable record is a refusal"


@asynccontextmanager
async def _observe_release_sql(db, *, checkouts=None):
    connection = await db.connection()
    statements: list[str] = []

    def observe_sql(conn, cursor, statement, params, context, many):
        statements.append(statement)

    def observe_checkout(*args):
        checkouts.append(args)

    event.listen(connection.sync_connection, "before_cursor_execute", observe_sql)
    if checkouts is not None:
        event.listen(connection.sync_engine, "checkout", observe_checkout)
    try:
        yield statements
    finally:
        if checkouts is not None:
            event.remove(connection.sync_engine, "checkout", observe_checkout)
        event.remove(connection.sync_connection, "before_cursor_execute", observe_sql)


@pytest.fixture
async def unreleased_origin(execution_origin_binding: _OriginBinding) -> _OriginRelease:
    fixture = execution_origin_binding
    origin_id = fixture.predecessor.id
    async with fixture.clock.sessions() as db:
        stamp = await read_stamp_in(
            db, origin_id=origin_id, grant=fixture.grant, lease=fixture.lease
        )
        assert stamp == ReadStamp(
            origin_id, "message-2", "101", fixture.principal.id, *fixture.stamp
        ), "use the real seven-field acquisition for the original invocation"
        assert await _stored_release(db, origin_id) == (None, None), "the origin starts unreleased"
        assert await _stored_release(db, fixture.target.id) == (7, None), (
            "the neighboring origin retains its preexisting revision"
        )
    return _OriginRelease(fixture, stamp)


async def test_origin_release_round_trips_the_first_record(unreleased_origin: _OriginRelease):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    async with fixture.clock.sessions.begin() as db:
        await release.lock(db)
        original = await _origin_snapshot(db, origin_id)
        target = await _origin_snapshot(db, fixture.target.id)
        row = await release.read(db)
        assert type(row) is tuple and row == (None, None), "an intact empty origin is ordinary"
        assert release_disposition(row) is None, "two SQL NULLs establish ordinary output"
        assert await release.record(db) is True, "the first release changes one origin"

    async with fixture.clock.sessions() as db:
        _assert_released(await release.read(db))
        assert await _origin_snapshot(db, origin_id) == original | {
            "door_release_revision": 0,
            "door_release_evidence": _FIRST_RELEASE,
        }, "only the two release columns can change"
        assert await _origin_snapshot(db, fixture.target.id) == target, "leave the neighbor alone"
        await release.lock(db)
        assert await release.record(db) is False, "an identical repeat is still refused"


@pytest.mark.parametrize(
    ("source", "field", "replacement"),
    [
        pytest.param("supplied", "origin_id", uuid.uuid4(), id="missing-origin"),
        pytest.param("supplied", "tenant_id", uuid.uuid4(), id="other-tenant"),
        pytest.param("supplied", "account_id", uuid.uuid4(), id="other-account"),
        pytest.param("supplied", "parent_channel_id", "mapping", id="other-parent"),
        pytest.param("supplied", "thread_id", "thread-other", id="other-thread"),
        pytest.param("supplied", "message_id", "message-1", id="other-message"),
        pytest.param("supplied", "author_id", " 101 ", id="other-author"),
        pytest.param("invalid", "parent_channel_id", "", id="empty-parent"),
        pytest.param("invalid", "parent_channel_id", "   ", id="blank-parent"),
        pytest.param("invalid", "parent_channel_id", "thread", id="parent-is-thread"),
        pytest.param("invalid", "thread_id", "", id="empty-thread"),
        pytest.param("invalid", "thread_id", "   ", id="blank-thread"),
        pytest.param("invalid", "message_id", "", id="empty-message"),
        pytest.param("invalid", "message_id", "   ", id="blank-message"),
        pytest.param("invalid", "author_id", "", id="empty-author"),
        pytest.param("invalid", "author_id", "   ", id="blank-author"),
        pytest.param("stored", "platform", "cli", id="other-platform"),
        pytest.param(
            "stored", "platform_message_id", "message-other", id="different-platform-message"
        ),
        pytest.param(
            "stored", "direct_mention_message_id", "message-other", id="different-mention"
        ),
        pytest.param("stored", "direct_mention_user_id", None, id="absent-author"),
        pytest.param("stored", "public_thread", False, id="private-thread"),
        pytest.param("stored", "shared_channel", True, id="shared-channel"),
        pytest.param("stored", "sender_foreign", True, id="foreign-sender"),
        pytest.param("stored", "is_setup", True, id="setup-origin"),
        pytest.param("stored", "helper_of", uuid.uuid4(), id="helper-origin"),
        pytest.param("stored", "helper_key", "key", id="helper-key"),
        pytest.param(
            "released",
            "direct_mention_message_id",
            "message-other",
            id="released-with-other-mention",
        ),
    ],
)
async def test_origin_release_requires_the_original_discord_invocation(
    unreleased_origin: _OriginRelease, source, field, replacement, subtests
):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    sessions = fixture.clock.sessions
    if source == "released":
        async with sessions.begin() as db:
            await release.lock(db)
            assert await release.record(db) is True, "establish a valid release first"
        async with sessions() as db:
            _assert_released(await release.read(db))
            original_pair = await _stored_release(db, origin_id)
    else:
        original_pair = (None, None)

    read_changes = {}
    write_changes = {}
    if source in ("supplied", "invalid"):
        read_changes[field] = replacement
        if field in ("origin_id", "message_id", "author_id"):
            write_changes["stamp"] = replace(release.stamp, **read_changes)
        else:
            write_changes = read_changes
    else:
        async with sessions.begin() as db:
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == origin_id).values({field: replacement})
            )

    async with sessions.begin() as db:
        if source in ("stored", "released"):
            await _lock_release_origin(db, origin_id)
        else:
            await release.lock(db)
        async with _observe_release_sql(db) as statements:
            row = await release.read(db, **read_changes)
            assert row is None, "a mismatched invocation yields no disposition"
            if source == "invalid":
                with subtests.test("reader SQL"):
                    assert statements == [], "invalid reader identity must be refused before SQL"
                statements.clear()
            if source == "released":
                _assert_invalid_release(row)
            else:
                changed = await release.record(db, **write_changes)
                assert changed is False, "a mismatched invocation cannot record a release"
                if source == "invalid":
                    with subtests.test("writer SQL"):
                        assert statements == [], (
                            "invalid writer identity must be refused before SQL"
                        )

    async with sessions() as db:
        assert await _stored_release(db, origin_id) == original_pair, "keep the original pair"
        assert await _stored_release(db, fixture.target.id) == (7, None), "leave the target alone"
        if source == "released":
            persisted = await _origin_snapshot(db, origin_id)
            assert (
                persisted["direct_mention_message_id"],
                persisted["platform_message_id"],
                persisted["direct_mention_user_id"],
            ) == ("message-other", "message-2", "101"), "only the mention was replaced"


@pytest.mark.parametrize(
    ("field", "value", "invalid"),
    [
        pytest.param("grant", "other-grant", False, id="wrong-grant"),
        pytest.param("holder", "other-worker", False, id="wrong-holder"),
        pytest.param("fence", 2, False, id="wrong-fence"),
        pytest.param("grant", "", True, id="empty-grant"),
        pytest.param("grant", "   ", True, id="blank-grant"),
        pytest.param("holder", "", True, id="empty-holder"),
        pytest.param("holder", "   ", True, id="blank-holder"),
        pytest.param("fence", 0, True, id="zero-fence"),
        pytest.param("fence", -1, True, id="negative-fence"),
    ],
)
async def test_record_door_release_requires_the_stamped_acquisition(
    unreleased_origin: _OriginRelease, field, value, invalid
):
    release = unreleased_origin
    async with release.binding.clock.sessions.begin() as db:
        await release.lock(db)
        stale = replace(release.stamp, **{field: value})
        async with _observe_release_sql(db) as statements:
            changed = await release.record(db, stamp=stale)
            assert changed is False, "a different acquisition cannot record a release"
            if invalid:
                assert statements == [], "malformed acquisition must be refused before SQL"
        assert await _stored_release(db, release.stamp.origin_id) == (None, None), (
            "refusal leaves both release fields empty"
        )
        assert await release.record(db) is True, "the current acquisition can still record"


@pytest.mark.parametrize(
    ("revision", "evidence", "expected_source"),
    [
        pytest.param(7, None, None, id="revision-only"),
        pytest.param(None, _FIRST_RELEASE, _FIRST_RELEASE, id="evidence-only"),
        pytest.param(None, "json-null", "null", id="json-null-alone"),
        pytest.param(7, "json-null", "null", id="json-null-with-revision"),
        pytest.param(7, {}, {}, id="empty-document"),
        pytest.param(7, {**_FIRST_RELEASE, "v": 2}, {**_FIRST_RELEASE, "v": 2}, id="unsupported"),
        pytest.param(-1, _FIRST_RELEASE, _FIRST_RELEASE, id="invalid-revision"),
        pytest.param(0, _FIRST_RELEASE, _FIRST_RELEASE, id="valid-record"),
    ],
)
async def test_origin_release_never_repairs_or_replaces_a_record(
    unreleased_origin: _OriginRelease, revision, evidence, expected_source, subtests
):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == origin_id)
            .values(
                door_release_revision=revision,
                door_release_evidence=text("'null'::jsonb")
                if evidence == "json-null"
                else evidence,
            )
        )
    async with sessions.begin() as db:
        await release.lock(db)
        original = await _stored_release(db, origin_id)
        changed = await release.record(db, release_revision=7, release_evidence=_OTHER_RELEASE)
        assert changed is False, "either populated column prevents replacement"
        row = await release.read(db)
        assert row is not None and row[0] == revision, "project the stored revision as it is"
        with subtests.test("raw release projection"):
            if isinstance(expected_source, dict):
                assert json.loads(row[1]) == expected_source, "project the full stored document"
            else:
                assert row[1] == expected_source, (
                    "preserve SQL NULL and JSON null as distinct values"
                )
        with subtests.test("release disposition"):
            if revision == 0:
                _assert_released(row)
            else:
                _assert_invalid_release(row)
        assert await _stored_release(db, origin_id) == original, "preserve both original columns"
        if (revision, evidence) in ((7, None), (None, _FIRST_RELEASE)):
            await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)

    if (revision, evidence) in ((7, None), (None, _FIRST_RELEASE)):
        async with sessions() as db:
            withdrawn = await release.read(db)
            assert withdrawn == original, "withdrawal still projects either populated column"
            _assert_invalid_release(withdrawn)


async def _clear_release_origin(db, release):
    await bind_origin_session(
        db,
        origin_id=release.stamp.origin_id,
        chat_session_id=None,
        expected_binding=release.binding.stamp,
    )


@pytest.mark.parametrize("released", [False, True], ids=["unreleased", "released"])
@pytest.mark.parametrize(
    "transition", ["clear", "displace", "stop", "stop-and-clear", "end-lease", "delete", "expire"]
)
async def test_origin_release_survives_clear_displacement_and_stop(
    unreleased_origin: _OriginRelease, released, transition
):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        if released:
            await release.lock(db)
            assert await release.record(db) is True, "start with a committed release"
        original = await release.read(db)
        if released:
            _assert_released(original)
        else:
            assert original == (None, None), "start with an intact ordinary disposition"

    if transition == "end-lease":
        await fixture.release()
    elif transition == "expire":
        await fixture.clock.set(fixture.predecessor.expires_at)
    else:
        async with sessions.begin() as db:
            if transition in ("stop", "stop-and-clear"):
                await revoke_origin_read_stamp(
                    db, origin_id=origin_id, expected_binding=fixture.stamp
                )
            if transition in ("clear", "stop-and-clear"):
                await _clear_release_origin(db, release)
            elif transition == "displace":
                assert await fixture.bind(db) == fixture.stamp, "the target takes the binding"
            elif transition == "delete":
                await db.execute(delete(TurnOrigin).where(TurnOrigin.id == origin_id))

    async with sessions.begin() as db:
        row = await release.read(db)
        if transition in ("delete", "expire") or (
            not released and transition in ("stop", "stop-and-clear")
        ):
            assert row is None, "an absent, expired, or empty withdrawn origin cannot be read"
            _assert_invalid_release(row)
        else:
            assert row == original, "a live release survives changes to execution ownership"
        if transition != "delete" and (released or transition != "end-lease"):
            await _lock_release_origin(db, origin_id)
            changed = await release.record(db, release_revision=7, release_evidence=_OTHER_RELEASE)
            assert changed is False, "a stale or repeated write cannot replace the disposition"
            expected = original if released else (None, None)
            assert await _stored_release(db, origin_id) == expected, "preserve the original columns"


async def test_origin_release_uses_database_time_after_the_lock(unreleased_origin: _OriginRelease):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    expiry = fixture.clock.now() + timedelta(microseconds=1)
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        await db.execute(
            update(TurnOrigin).where(TurnOrigin.id == origin_id).values(expires_at=expiry)
        )
    async with sessions() as db:
        await release.lock(db)
        assert await release.record(db) is True, (
            "a live origin can release immediately before expiry"
        )
        await db.rollback()
    async with sessions.begin() as db:
        await release.lock(db)
        await fixture.clock.set(expiry)
        changed = await release.record(db)
        assert changed is False, "the update checks database time after taking the lock"
        assert await release.read(db) is None, "equality with expiry is expired"
        assert await _stored_release(db, origin_id) == (None, None), (
            "expiry leaves storage untouched"
        )


@pytest.mark.parametrize("pending", ["insert", "update", "delete", "unrelated-account"])
async def test_origin_release_refuses_unflushed_origin_changes(
    unreleased_origin: _OriginRelease, pending
):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id
    sessions = fixture.clock.sessions
    async with sessions() as db:
        if pending == "unrelated-account":
            await release.lock(db)
        cached = await db.get(TurnOrigin, origin_id)
        assert cached is not None, "retain a clean ORM copy of the origin"
        if pending == "insert":
            origin = TurnOrigin(**(await _origin_snapshot(db, origin_id) | {"id": uuid.uuid4()}))
            db.add(origin)
            pending_collection = "new"
        elif pending == "update":
            origin = cached
            origin.attended = False
            pending_collection = "dirty"
        elif pending == "delete":
            origin = cached
            await db.delete(origin)
            pending_collection = "deleted"
        else:
            account = Account(tenant_id=fixture.predecessor.tenant_id)
            db.add(account)

        async with _observe_release_sql(db) as statements:
            if pending == "unrelated-account":
                assert await release.read(db) == (None, None), "an unrelated insert allows reads"
                assert await release.record(db) is True, "an unrelated insert allows writes"
                assert account in db.new, "do not autoflush the unrelated insert"
                assert cached.door_release_revision is None, (
                    "do not synchronize the cached revision"
                )
                assert "door_release_evidence" in inspect(cached).unloaded, "keep evidence deferred"
                _assert_released(await release.read(db))
            else:
                for operation in (release.read, release.record):
                    with pytest.raises(UnflushedReadState) as refused:
                        await operation(db)
                    assert str(refused.value) == (
                        f"unflushed {pending} on turn_origins before a persisted read"
                    ), "the operation reports which pending change blocked it"
                    assert statements == [], "refuse pending origin changes before SQL"
                    assert origin in getattr(db, pending_collection), (
                        "preserve the caller's pending state"
                    )
                    if pending == "update":
                        assert origin.attended is False, "preserve the unflushed value"
        await db.rollback()
    async with sessions() as db:
        assert await _stored_release(db, origin_id) == (None, None), "leave rollback to the caller"


@pytest.mark.parametrize(
    "case", ["visibility", "read-error", "read-only", "query-cancellation", "caller-cancellation"]
)
async def test_origin_release_follows_the_callers_transaction(
    unreleased_origin: _OriginRelease, monkeypatch: pytest.MonkeyPatch, case
):
    release = unreleased_origin
    origin_id = release.stamp.origin_id
    sessions = release.binding.clock.sessions

    if case == "visibility":
        async with sessions() as writer, sessions() as reader:
            cached = await reader.get(TurnOrigin, origin_id)
            assert cached is not None and cached.door_release_revision is None, (
                "cache the empty row"
            )
            pid = text("SELECT pg_backend_pid()")
            assert await reader.scalar(pid) != await writer.scalar(pid), (
                "use independent connections"
            )
            for commit in (False, True):
                await release.lock(writer)
                writer_tx = writer.get_transaction()
                writer_connection = await writer.connection()
                reader_tx = reader.get_transaction()
                reader_connection = await reader.connection()
                checkouts = []
                async with (
                    _observe_release_sql(writer, checkouts=checkouts) as writes,
                    _observe_release_sql(reader) as reads,
                ):
                    assert await release.record(writer) is True, "the current transaction can write"
                    assert writer.get_transaction() is writer_tx and writer_tx.is_active, (
                        "the writer leaves the caller's transaction active"
                    )
                    assert await writer.connection() is writer_connection, (
                        "keep the writer connection"
                    )
                    assert len(writes) == 1, (
                        "there is one conditional statement and no eligibility query"
                    )
                    _assert_released(await release.read(writer))
                    assert writer.get_transaction() is writer_tx and writer_tx.is_active
                    assert await writer.connection() is writer_connection
                    assert len(writes) == 2, "the reader uses one statement"
                    assert await release.read(reader) == (None, None), (
                        "uncommitted release is private"
                    )
                    assert reader.get_transaction() is reader_tx and reader_tx.is_active
                    assert await reader.connection() is reader_connection
                    assert len(reads) == 1 and checkouts == [], (
                        "neither operation opens a connection"
                    )
                if commit:
                    await writer.commit()
                else:
                    await writer.rollback()
                    async with sessions() as fresh:
                        assert await release.read(fresh) == (None, None), (
                            "rollback discards the release"
                        )
            assert cached.door_release_revision is None, "the previously loaded entity stays stale"
            _assert_released(await release.read(reader))
        return

    if case == "read-only":
        async with sessions() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            with pytest.raises(DBAPIError) as failed:
                await release.record(db)
            assert failed.value.orig.sqlstate == "25006", "propagate the database write refusal"
            await db.rollback()
    elif case == "caller-cancellation":
        with pytest.raises(asyncio.CancelledError):
            async with sessions.begin() as db:
                await release.lock(db)
                assert await release.record(db) is True, "the caller had a provisional release"
                raise asyncio.CancelledError
    else:
        failure = (
            RuntimeError("persisted read failed")
            if case == "read-error"
            else asyncio.CancelledError()
        )

        async def fail_execute(*args, **kwargs):
            raise failure

        async with sessions() as db:
            if case == "query-cancellation":
                await release.lock(db)
            with monkeypatch.context() as patch:
                patch.setattr(db, "execute", fail_execute)
                operations = (
                    (release.read,) if case == "read-error" else (release.read, release.record)
                )
                for operation in operations:
                    with pytest.raises(type(failure)) as failed:
                        await operation(db)
                    assert failed.value is failure, (
                        "propagate the original exception or cancellation"
                    )

    async with sessions() as db:
        assert await _stored_release(db, origin_id) == (None, None), "failures leave no release"


async def _overlap_release_transactions(release, first, second):
    sessions = release.binding.clock.sessions
    origin_id = release.stamp.origin_id
    pid = text("SELECT pg_backend_pid()")
    both_read = asyncio.Event()
    row_locked = asyncio.Event()
    conflict_seen = asyncio.Event()
    first_finished = asyncio.Event()

    async def writer(db):
        await both_read.wait()
        await _lock_release_origin(db, origin_id)
        row_locked.set()
        await conflict_seen.wait()
        await first(db)
        first_finished.set()

    async def competitor(db):
        await row_locked.wait()
        with pytest.raises(DBAPIError) as conflict:
            async with db.begin_nested():
                await db.scalar(
                    select(TurnOrigin.id)
                    .where(TurnOrigin.id == origin_id)
                    .with_for_update(nowait=True)
                )
        assert conflict.value.orig.sqlstate == "55P03", (
            "the other transaction holds the origin lock"
        )
        conflict_seen.set()
        await first_finished.wait()
        await second(db)

    async with sessions() as original, sessions() as competing:
        assert await original.scalar(pid) != await competing.scalar(pid), "use separate backends"
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            tasks.create_task(writer(original))
            tasks.create_task(competitor(competing))
            assert await release.read(original) == (None, None), (
                "the first caller sees an empty origin"
            )
            assert await release.read(competing) == (None, None), (
                "the second caller sees the same empty origin"
            )
            both_read.set()


@pytest.mark.parametrize("first_commits", [True, False], ids=["commit-first", "rollback-first"])
async def test_door_release_serializes_competing_writers(
    unreleased_origin: _OriginRelease, first_commits, subtests
):
    release = unreleased_origin

    async def first(db):
        assert await release.record(db) is True, "the first transaction can write"
        if first_commits:
            await db.commit()
        else:
            await db.rollback()

    async def second(db):
        locked = await _read_execution_origin(db, release.binding, "update")
        assert isinstance(locked, TurnOriginRow) and locked.id == release.stamp.origin_id, (
            "lock the same origin even when it already holds a release"
        )
        assert locked.door_release_revision == (0 if first_commits else None), (
            "observe the first outcome"
        )
        changed = await release.record(db, release_revision=7, release_evidence=_OTHER_RELEASE)
        if first_commits:
            with subtests.test("the second write"):
                assert changed is False, "the competing write cannot replace the committed winner"
        else:
            assert changed is True, "rollback leaves the first release available"
        await db.commit()

    await _overlap_release_transactions(release, first, second)
    async with release.binding.clock.sessions() as db:
        row = await release.read(db)
        with subtests.test("the committed winner"):
            if first_commits:
                _assert_released(row, 0, _FIRST_RELEASE)
            else:
                _assert_released(row, 7, _OTHER_RELEASE)
        assert await _stored_release(db, release.stamp.origin_id) == row, (
            "persist exactly one winner"
        )


@pytest.mark.parametrize("order", ["release-first", "stop-first", "stop-rollback", "clear-first"])
async def test_door_release_and_withdrawal_follow_commit_order(
    unreleased_origin: _OriginRelease, order
):
    release = unreleased_origin
    fixture = release.binding
    origin_id = release.stamp.origin_id

    async def stop(db):
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)

    async def first(db):
        if order == "release-first":
            assert await release.record(db) is True, "record the release before Stop"
        elif order == "clear-first":
            await _clear_release_origin(db, release)
        else:
            await stop(db)
        if order == "stop-rollback":
            await db.rollback()
        else:
            await db.commit()

    async def second(db):
        row = await release.read(db)
        if order == "release-first":
            _assert_released(row)
            await stop(db)
        else:
            if order == "stop-first":
                assert row is None, "the committed Stop withdraws the empty disposition"
            else:
                assert row == (None, None), (
                    "ordinary visibility survives clear or a rolled back Stop"
                )
            await _lock_release_origin(db, origin_id)
            changed = await release.record(db)
            assert changed is (order == "stop-rollback"), (
                "release requires an intact stamped binding"
            )
        await db.commit()

    await _overlap_release_transactions(release, first, second)
    async with fixture.clock.sessions() as db:
        stored = await _origin_snapshot(db, origin_id)
        assert (stored["platform_message_id"], stored["direct_mention_user_id"]) == (
            "message-2",
            "101",
        ), "Stop and clear preserve the original message and author"
        row = await release.read(db)
        if order in ("release-first", "stop-rollback"):
            _assert_released(row)
            assert await _stored_release(db, origin_id) == row, "keep the complete release"
        else:
            assert await _stored_release(db, origin_id) == (None, None), "refusals leave no release"
        if order in ("release-first", "stop-first"):
            assert stored["direct_mention_message_id"] is None, (
                "a committed Stop clears the mention"
            )
            assert (
                stored["chat_session_id"],
                stored["lease_holder"],
                stored["lease_fence"],
            ) == fixture.stamp, "Stop preserves the acquisition until cleanup"
        else:
            assert stored["direct_mention_message_id"] == "message-2", "the mention survives"
        if order == "stop-first":
            assert row is None, "a stopped empty origin establishes no disposition"
        if order == "clear-first":
            assert row == (None, None), "conditional clear preserves ordinary visibility"
            assert (stored["chat_session_id"], stored["lease_holder"], stored["lease_fence"]) == (
                None,
                None,
                None,
            ), "conditional clear removes the acquisition"


async def test_record_door_release_does_not_certify_lock_ownership(
    unreleased_origin: _OriginRelease,
):
    release = unreleased_origin
    sessions = release.binding.clock.sessions
    async with sessions() as db:
        assert await release.record(db) is True, (
            "a matching update can succeed without an explicit lock"
        )
        await db.rollback()
    async with sessions() as db:
        assert await _stored_release(db, release.stamp.origin_id) == (None, None), (
            "even an unlocked call leaves commit and rollback to the caller"
        )


@pytest.mark.parametrize("lock", ["none", "share", "update"])
async def test_execution_origin_counts_duplicates_before_eligibility(
    execution_origin_binding, lock
) -> None:
    fixture = execution_origin_binding
    async with fixture.clock.sessions.begin() as db:
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == fixture.target.id)
            .values(
                chat_session_id=fixture.grant,
                direct_mention_message_id=None,
                attended=False,
            )
        )
        assert await _read_execution_origin(db, fixture, lock) == "invalid"
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == fixture.target.id)
            .values(
                expires_at=fixture.clock.now(),
            )
        )
        found = await _read_execution_origin(db, fixture, lock)
        assert isinstance(found, TurnOriginRow) and found.id == fixture.predecessor.id
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == fixture.predecessor.id)
            .values(
                chat_session_id=None,
            )
        )
        assert await _read_execution_origin(db, fixture, lock) == "expired"
        await db.execute(update(TurnOrigin).values(chat_session_id=None))
        assert await _read_execution_origin(db, fixture, lock) == "missing"
        with pytest.raises(ValueError):
            await _read_execution_origin(db, fixture, "unknown")


@pytest.mark.parametrize("order", ["reader-first", "writer-commit", "writer-rollback"])
async def test_execution_grant_serializes_displacement(execution_origin_binding, order) -> None:
    from daimon.core.session_fence_retry import FenceUnavailable

    fixture = execution_origin_binding
    sessions = fixture.clock.sessions
    async with asyncio.TaskGroup() as group, sessions() as reader, sessions.begin() as writer:
        if order == "reader-first":
            await turn_origins.lock_origin_grant(reader, grant=fixture.grant)
            blocker = await reader.scalar(select(func.pg_backend_pid()))
            waiter = await writer.scalar(select(func.pg_backend_pid()))
            bind = group.create_task(fixture.bind(writer))
            try:
                await wait_for_origin_lock(sessions, blocker=blocker, waiter=waiter)
                found = await _read_execution_origin(reader, fixture, "share")
                assert isinstance(found, TurnOriginRow) and found.id == fixture.predecessor.id
            finally:
                await reader.commit()
            assert await bind == fixture.stamp
        else:
            assert await fixture.bind(writer) == fixture.stamp
            with pytest.raises(FenceUnavailable):
                await turn_origins.lock_origin_grant(reader, grant=fixture.grant)
            await reader.rollback()
            if order == "writer-rollback":
                await writer.rollback()

    async with sessions.begin() as db:
        await turn_origins.lock_origin_grant(db, grant=fixture.grant)
        found = await _read_execution_origin(db, fixture, "update")
        expected = fixture.predecessor.id if order == "writer-rollback" else fixture.target.id
        assert isinstance(found, TurnOriginRow) and found.id == expected


@pytest.mark.parametrize("withdraw_mention", [True, False])
async def test_execution_origin_refreshes_after_cached_read(
    execution_origin_binding, withdraw_mention
) -> None:
    fixture = execution_origin_binding
    async with fixture.clock.sessions() as reader:
        cached = await reader.get(TurnOrigin, fixture.predecessor.id)
        assert cached is not None and cached.direct_mention_message_id == "message-2"
        async with fixture.clock.sessions.begin() as writer:
            await writer.execute(
                update(TurnOrigin)
                .where(TurnOrigin.id == cached.id)
                .values(
                    **(
                        {"direct_mention_message_id": None}
                        if withdraw_mention
                        else {
                            "chat_session_id": None,
                            "lease_holder": None,
                            "lease_fence": None,
                        }
                    )
                )
            )
        found = await _read_execution_origin(reader, fixture, "share")
        if withdraw_mention:
            assert isinstance(found, TurnOriginRow)
            assert (
                found.direct_mention_message_id is None and found.platform_message_id == "message-2"
            )
        else:
            assert found == "missing"


_RELEASE_EVIDENCE = {
    "v": 1,
    "thread_type": 11,
    "category_id": "601",
    "viewer_ids": ["101"],
    "policy_digest": "example",
    "receivers": [],
}


@pytest.fixture
async def released_origin(execution_origin_binding: _OriginBinding) -> ReadStamp:
    fixture = execution_origin_binding
    async with fixture.clock.sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp, "the release needs a live binding"
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == fixture.target.id)
            .values(door_release_evidence=_RELEASE_EVIDENCE)
        )
    async with fixture.clock.sessions() as db:
        stamp = await fixture.read_stamp(db)
        assert stamp is not None, "the release needs a valid original stamp"
        return stamp


async def _withheld_row(db: AsyncSession, origin_id: uuid.UUID):
    return (
        await db.execute(
            select(TurnOrigin.id, TurnOrigin.private_answer_withheld).where(
                TurnOrigin.id == origin_id
            )
        )
    ).one_or_none()


async def _set_withheld(db: AsyncSession, origin_id: uuid.UUID, value: bool) -> None:
    await db.execute(
        update(TurnOrigin)
        .where(TurnOrigin.id == origin_id)
        .values({TurnOrigin.private_answer_withheld: value})
    )


async def _delete_withheld_origin(db: AsyncSession, origin_id: uuid.UUID):
    return (
        await db.execute(
            delete(TurnOrigin)
            .where(TurnOrigin.id == origin_id)
            .returning(TurnOrigin.id, turn_origins.private_answer_withheld_at_cleanup())
            .execution_options(synchronize_session=False)
        )
    ).one_or_none()


def _withheld_release(fixture: _OriginBinding, stamp: ReadStamp) -> dict:
    target = fixture.target
    return {
        "tenant_id": target.tenant_id,
        "account_id": target.account_id,
        "parent_channel_id": target.parent_channel_id,
        "thread_id": target.thread_id,
        "stamp": stamp,
        "release_revision": 7,
        "release_evidence": _RELEASE_EVIDENCE,
    }


async def test_withheld_mark_belongs_to_one_origin(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp
) -> None:
    fixture = execution_origin_binding
    origin_id, other_id = fixture.target.id, fixture.predecessor.id
    sessions = fixture.clock.sessions
    read_origin = text("SELECT * FROM turn_origins WHERE id = :id")
    params = {"id": origin_id}
    release = _withheld_release(fixture, released_origin)
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, None)
        assert await _withheld_row(db, other_id) == (other_id, None)
        before = dict((await db.execute(read_origin, params)).mappings().one())
    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is True
    async with sessions() as db:
        assert (await db.execute(read_origin, params)).mappings().one() == {
            **before,
            "private_answer_withheld": True,
        }
        assert await _withheld_row(db, other_id) == (other_id, None)
    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is False
    # A later negative result has no write to make.
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, True)
        assert await _withheld_row(db, other_id) == (other_id, None)


@pytest.mark.parametrize(
    "mismatch",
    [
        ("missing", {}, {"origin_id": uuid.UUID(int=1)}, {}),
        ("tenant", {"tenant_id": uuid.UUID(int=1)}, {}, {}),
        ("account", {"account_id": uuid.UUID(int=1)}, {}, {}),
        ("platform", {}, {}, {"platform": "cli"}),
        ("parent", {"parent_channel_id": "other-parent"}, {}, {}),
        ("thread", {"thread_id": "other-thread"}, {}, {}),
        ("original-message", {}, {}, {"platform_message_id": "other-message"}),
        ("withdrawn", {}, {}, {"direct_mention_message_id": None}),
        ("other-mention", {}, {}, {"direct_mention_message_id": "other-message"}),
        ("author", {}, {"author_id": "other-user"}, {}),
        ("grant", {}, {"grant": "other-grant"}, {}),
        ("holder", {}, {"holder": "other-worker"}, {}),
        ("fence", {}, {"fence": 2}, {}),
        ("revision", {"release_revision": 8}, {}, {}),
        ("no-evidence", {}, {}, {"door_release_evidence": None}),
        ("evidence", {"release_evidence": {**_RELEASE_EVIDENCE, "viewer_ids": ["102"]}}, {}, {}),
        ("expired", {}, {}, {"expires_at": _ORIGIN_INSTANT}),
        ("exact", {}, {}, {}),
    ],
    ids=lambda mismatch: mismatch[0],
)
async def test_withheld_mark_requires_the_exact_released_origin(
    execution_origin_binding: _OriginBinding,
    released_origin: ReadStamp,
    mismatch: tuple[str, dict, dict, dict],
) -> None:
    case, input_change, stamp_change, persisted_change = mismatch
    fixture = execution_origin_binding
    origin_id, other_id = fixture.target.id, fixture.predecessor.id
    release = _withheld_release(fixture, replace(released_origin, **stamp_change)) | input_change
    sessions = fixture.clock.sessions
    if persisted_change:
        async with sessions.begin() as db:
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == origin_id).values(**persisted_change)
            )
    async with sessions.begin() as db:
        changed = await turn_origins.mark_private_answer_withheld(db, **release)
        assert changed is (case == "exact"), f"unexpected transition for {case}"
    async with sessions() as db:
        expected = True if case == "exact" else None
        assert await _withheld_row(db, origin_id) == (origin_id, expected)
        assert await _withheld_row(db, other_id) == (other_id, None)


async def test_withheld_mark_follows_the_callers_transaction(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp
) -> None:
    fixture = execution_origin_binding
    origin_id = fixture.target.id
    sessions = fixture.clock.sessions
    release = _withheld_release(fixture, released_origin)
    async with sessions() as writer, sessions() as reader:
        assert await turn_origins.mark_private_answer_withheld(writer, **release) is True
        assert await _withheld_row(writer, origin_id) == (origin_id, True)
        assert await _withheld_row(reader, origin_id) == (origin_id, None)
        await writer.rollback()
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, None)

    with pytest.raises(DBAPIError) as failed:
        async with sessions.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            await turn_origins.mark_private_answer_withheld(db, **release)
    assert failed.value.orig.sqlstate == "25006", "the read-only write error must propagate"
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, None)

    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is True
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, True)


async def _create_withheld_test_origin(
    db: AsyncSession,
    clock: OriginClock,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    message_id: str = "message-3",
) -> TurnOriginRow:
    return await create_origin(
        db,
        tenant_id=tenant_id,
        account_id=account_id,
        platform="discord",
        parent_channel_id="parent",
        thread_id="thread",
        responder_ma_agent_id="agent-1",
        responder_name="example",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        platform_message_id=message_id,
        direct_mention_message_id=message_id,
        direct_mention_user_id="101",
        mention_check=lambda: True,
        public_thread=True,
        now=clock.now(),
        expires_at=clock.now() + timedelta(hours=1),
    )


async def test_withheld_mark_survives_other_origin_writes(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp
) -> None:
    fixture = execution_origin_binding
    origin_id = fixture.target.id
    sessions = fixture.clock.sessions
    release = _withheld_release(fixture, released_origin)
    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is True

    writes = (
        partial(
            turn_origins.update_origin_target,
            origin_id=origin_id,
            configuration_target_ma_agent_id="agent-2",
            configuration_target_name="example",
        ),
        partial(turn_origins.mark_serving_helpers, origin_id=origin_id),
        partial(turn_origins.mark_reach_read, origin_id=origin_id),
        partial(
            turn_origins.request_thread_archive,
            origin_id=origin_id,
            thread_id=fixture.target.thread_id,
            now=fixture.clock.now(),
        ),
        fixture.bind,
    )
    for write in writes:
        async with sessions.begin() as db:
            await write(db)
        async with sessions() as db:
            assert await _withheld_row(db, origin_id) == (origin_id, True)

    async with sessions.begin() as db:
        successor = await _create_withheld_test_origin(
            db,
            fixture.clock,
            tenant_id=fixture.target.tenant_id,
            account_id=fixture.target.account_id,
        )
        assert await fixture.read_stamp(db) == released_origin, "displace a still-bound origin"
        assert (
            await bind_origin_session(
                db,
                origin_id=successor.id,
                chat_session_id=fixture.grant,
                lease=fixture.lease,
                human_invocation=True,
                attended=True,
                direct_mention_message_id="message-3",
                direct_mention_user_id="101",
                mention_check=lambda: True,
            )
            == fixture.stamp
        )
    async with sessions() as db:
        assert (
            await db.scalar(select(TurnOrigin.chat_session_id).where(TurnOrigin.id == origin_id))
            is None
        ), "the replacement must displace the marked binding"
        assert await _withheld_row(db, origin_id) == (origin_id, True)
        assert await _withheld_row(db, successor.id) == (successor.id, None)
    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is False
    async with sessions() as db:
        assert await _withheld_row(db, successor.id) == (successor.id, None)

    async with sessions.begin() as db:
        assert await fixture.bind(db) == fixture.stamp
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) == (origin_id, True)
    async with sessions.begin() as db:
        await bind_origin_session(
            db, origin_id=origin_id, chat_session_id=None, expected_binding=fixture.stamp
        )
    async with sessions() as db:
        assert (
            await db.scalar(select(TurnOrigin.chat_session_id).where(TurnOrigin.id == origin_id))
            is None
        ), "the expected binding must actually be cleared"
        assert await _withheld_row(db, origin_id) == (origin_id, True)


@pytest.mark.parametrize(
    ("case", "stored", "projected"),
    [
        pytest.param("live", True, True, id="live-positive"),
        pytest.param("live", None, False, id="live-null"),
        pytest.param("live", False, False, id="live-false"),
        pytest.param("withdrawn", True, False, id="withdrawn"),
        pytest.param("expired", True, False, id="expired"),
        pytest.param("unbound", True, True, id="unbound"),
        pytest.param("missing", None, None, id="missing"),
    ],
)
async def test_withheld_cleanup_reads_the_deleted_row(
    execution_origin_binding: _OriginBinding,
    released_origin: ReadStamp,
    case: str,
    stored: bool | None,
    projected: bool | None,
) -> None:
    fixture = execution_origin_binding
    origin_id = released_origin.origin_id
    sessions = fixture.clock.sessions
    async with sessions.begin() as db:
        if stored is not None:
            await _set_withheld(db, origin_id, stored)
        if case == "withdrawn":
            await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)
        if case == "unbound":
            await bind_origin_session(
                db, origin_id=origin_id, chat_session_id=None, expected_binding=fixture.stamp
            )
        if case == "missing":
            await turn_origins.delete_origin(db, origin_id=origin_id)
    if case == "expired":
        await fixture.clock.set(fixture.target.expires_at)

    expected = None if projected is None else (origin_id, projected)
    if case == "live" and stored is True:
        async with sessions() as db:
            assert await _delete_withheld_origin(db, origin_id) == expected
            await db.rollback()
        async with sessions() as db:
            assert await _withheld_row(db, origin_id) == (origin_id, True)
    async with sessions.begin() as db:
        assert await _delete_withheld_origin(db, origin_id) == expected
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) is None


@pytest.mark.parametrize("order", ["mark-commits", "cleanup-first", "mark-rolls-back"])
async def test_withheld_mark_and_cleanup_serialize(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp, order: str
) -> None:
    fixture = execution_origin_binding
    origin_id = released_origin.origin_id
    sessions = fixture.clock.sessions
    release = _withheld_release(fixture, released_origin)
    async with sessions() as first, sessions() as second, asyncio.TaskGroup() as tasks:
        blocker = (await first.execute(select(func.pg_backend_pid()))).scalar_one()
        waiter = (await second.execute(select(func.pg_backend_pid()))).scalar_one()
        if order == "cleanup-first":
            assert await _delete_withheld_origin(first, origin_id) == (origin_id, False)
            mark = tasks.create_task(turn_origins.mark_private_answer_withheld(second, **release))
            await wait_for_origin_lock(sessions, blocker=blocker, waiter=waiter)
            await first.commit()
            assert await mark is False, "a late mark cannot recreate a deleted origin"
        else:
            assert await turn_origins.mark_private_answer_withheld(first, **release) is True
            cleanup = tasks.create_task(_delete_withheld_origin(second, origin_id))
            await wait_for_origin_lock(sessions, blocker=blocker, waiter=waiter)
            if order == "mark-commits":
                await first.commit()
                assert await cleanup == (origin_id, True)
            else:
                await first.rollback()
                assert await cleanup == (origin_id, False)
        await second.commit()
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) is None


async def test_stop_preserves_the_mark_but_withdraws_its_use(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp
) -> None:
    fixture = execution_origin_binding
    origin_id = released_origin.origin_id
    sessions = fixture.clock.sessions
    release = _withheld_release(fixture, released_origin)
    async with sessions.begin() as db:
        assert await turn_origins.mark_private_answer_withheld(db, **release) is True
    async with sessions.begin() as db:
        await revoke_origin_read_stamp(db, origin_id=origin_id, expected_binding=fixture.stamp)
    async with sessions() as db:
        stopped = (
            await db.execute(
                select(
                    TurnOrigin.private_answer_withheld,
                    TurnOrigin.direct_mention_user_id,
                    TurnOrigin.platform_message_id,
                    TurnOrigin.door_release_revision,
                    TurnOrigin.door_release_evidence,
                    TurnOrigin.direct_mention_message_id,
                ).where(TurnOrigin.id == origin_id)
            )
        ).one()
        assert stopped == (True, "101", "message-1", 7, _RELEASE_EVIDENCE, None)
    async with sessions.begin() as db:
        assert await _delete_withheld_origin(db, origin_id) == (origin_id, False)

    other_id = fixture.predecessor.id
    async with sessions.begin() as db:
        assert (
            await bind_origin_session(
                db,
                origin_id=other_id,
                chat_session_id=fixture.grant,
                lease=fixture.lease,
                human_invocation=True,
                attended=True,
                direct_mention_message_id="message-2",
                direct_mention_user_id="101",
                mention_check=lambda: True,
            )
            == fixture.stamp
        )
        await db.execute(
            update(TurnOrigin)
            .where(TurnOrigin.id == other_id)
            .values(door_release_revision=7, door_release_evidence=_RELEASE_EVIDENCE)
        )
    async with sessions() as db:
        stamp = await read_stamp_in(
            db, origin_id=other_id, grant=fixture.grant, lease=fixture.lease
        )
        assert stamp is not None, "the second origin qualified before Stop"
    async with sessions.begin() as db:
        await revoke_origin_read_stamp(db, origin_id=other_id, expected_binding=fixture.stamp)
    async with sessions.begin() as db:
        assert (
            await turn_origins.mark_private_answer_withheld(db, **_withheld_release(fixture, stamp))
            is False
        )
    async with sessions() as db:
        assert await _withheld_row(db, other_id) == (other_id, None)


async def test_withheld_mark_expires_with_the_origin(
    execution_origin_binding: _OriginBinding, released_origin: ReadStamp
) -> None:
    fixture = execution_origin_binding
    sessions = fixture.clock.sessions
    origin_id = released_origin.origin_id
    async with sessions.begin() as db:
        assert (
            await turn_origins.mark_private_answer_withheld(
                db, **_withheld_release(fixture, released_origin)
            )
            is True
        )
    await fixture.clock.set(fixture.target.expires_at)

    async with sessions() as db:
        expired = (
            await db.execute(
                select(TurnOrigin.id, turn_origins.private_answer_withheld_at_cleanup()).where(
                    TurnOrigin.id == origin_id
                )
            )
        ).one()
        assert expired == (origin_id, False), "expiry closes use before physical removal"
        assert await _withheld_row(db, origin_id) == (origin_id, True)
    async with sessions.begin() as db:
        successor = await _create_withheld_test_origin(
            db,
            fixture.clock,
            tenant_id=fixture.target.tenant_id,
            account_id=fixture.target.account_id,
        )
    async with sessions() as db:
        assert await _withheld_row(db, origin_id) is None
        assert await _withheld_row(db, successor.id) == (successor.id, None)


async def test_account_purge_removes_only_its_withheld_origins(
    execution_origin_binding: _OriginBinding,
) -> None:
    fixture = execution_origin_binding
    sessions = fixture.clock.sessions
    account_id = fixture.target.account_id
    async with sessions.begin() as db:
        other_tenant = await make_tenant(db)
        original_tenant = await tenants.get_tenant(db, fixture.target.tenant_id)
        assert original_tenant is not None, "the neighbor must be in the account's original tenant"
        neighbor = await make_account(db, tenant=original_tenant)
        separate = await make_account(db, tenant=other_tenant)
        cross_tenant, same_tenant_survivor, separate_survivor = [
            await _create_withheld_test_origin(
                db, fixture.clock, tenant_id=tenant_id, account_id=owner_id
            )
            for tenant_id, owner_id in (
                (other_tenant.id, account_id),
                (fixture.target.tenant_id, neighbor.id),
                (other_tenant.id, separate.id),
            )
        ]
        for origin_id in (
            fixture.target.id,
            fixture.predecessor.id,
            cross_tenant.id,
            same_tenant_survivor.id,
            separate_survivor.id,
        ):
            await _set_withheld(db, origin_id, True)
    await fixture.release()

    for _ in range(2):
        await purge_account(doors=(), confirmation=None, sm=sessions, account_id=account_id)
        async with sessions() as db:
            assert await db.get(Account, account_id) is None
            assert await _withheld_row(db, fixture.target.id) is None
            assert await _withheld_row(db, fixture.predecessor.id) is None
            assert await _withheld_row(db, cross_tenant.id) is None
            for survivor in (same_tenant_survivor, separate_survivor):
                assert await _withheld_row(db, survivor.id) == (survivor.id, True)


async def test_tenant_deletion_removes_its_withheld_origins(
    origin_clock: OriginClockFactory,
) -> None:
    async with origin_clock(_ORIGIN_INSTANT) as clock:
        sessions = clock.sessions
        async with sessions.begin() as db:
            departing = await make_tenant(db)
            remaining = await make_tenant(db)
            departing_account = await make_account(db, tenant=departing)
            remaining_account = await make_account(db, tenant=remaining)
            local, cross_tenant, survivor = [
                await _create_withheld_test_origin(
                    db, clock, tenant_id=tenant_id, account_id=account_id
                )
                for tenant_id, account_id in (
                    (departing.id, departing_account.id),
                    (departing.id, remaining_account.id),
                    (remaining.id, remaining_account.id),
                )
            ]
            for origin in (local, cross_tenant, survivor):
                await _set_withheld(db, origin.id, True)
        async with sessions.begin() as db:
            await tenants.delete_tenant(db, tenant_id=departing.id, doors=())
        async with sessions() as db:
            assert await db.get(Account, remaining_account.id) is not None
            assert await _withheld_row(db, local.id) is None
            assert await _withheld_row(db, cross_tenant.id) is None
            assert await _withheld_row(db, survivor.id) == (survivor.id, True)
