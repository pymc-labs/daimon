"""A server's member list follows the gateway: reload, joins, leaves, role changes, removal.
The list never decides a room fact: a reload only asks for the REST reconcile."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from daimon.adapters.discord.audience_sync import AudienceSync
from daimon.adapters.discord.member_sync import MemberSync, tenant_of
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.stores import audience_facts as facts_store
from daimon.core.stores import workspace_members as members_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from . import audience_fakes as fake
from .signed_support import OWNER, ActiveHandle, Clock, drain, hold_exit

_GUILD = 123456789012345678
_OWNER, _MOD, _PLAIN, _BOT = 11, 22, 33, 44


def _member(guild: Any, user_id: int, *, manage: bool = False, bot: bool = False) -> Any:
    member = MagicMock()
    member.id, member.bot, member.guild = user_id, bot, guild
    member.guild_permissions.administrator = False
    member.guild_permissions.manage_guild = manage
    return member


def _guild() -> Any:
    guild = MagicMock()
    guild.id, guild.name, guild.owner_id, guild.chunked = _GUILD, "Guild", _OWNER, False
    guild.unavailable = False
    guild.chunk = AsyncMock()
    guild.members = [
        _member(guild, _OWNER),
        _member(guild, _MOD, manage=True),
        _member(guild, _PLAIN),
        _member(guild, _BOT, bot=True),
    ]
    return guild


async def _rows(factory: async_sessionmaker[AsyncSession]) -> dict[str, bool]:
    async with factory() as session:
        rows = await session.execute(
            text("SELECT platform_user_id, is_admin FROM workspace_members")
        )
        return {user_id: is_admin for user_id, is_admin in rows.tuples()}


@pytest.mark.parametrize("outcome", ["normal", "timeout", "cancelled", "archived"])
async def test_mirror_brackets_the_real_reload_and_each_member_write(
    db_session, db_session_factory, monkeypatch, outcome
):
    from daimon.core.stores.tenants import set_provision_status

    audience, sync, gate = await _with_room_facts(db_session, db_session_factory)
    tenant = tenant_of(_GUILD)
    observer = ActiveHandle(OWNER, clock=Clock(), guilds=(_GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    monkeypatch.setattr(sync, "_signed_observer", observer)
    guild = _guild()
    request = audience.request_reconcile
    begin = db_session_factory.begin
    boundaries = []
    calls = []

    def active():
        return observer.writers[tenant].mirror_active

    def reconcile(actual):
        calls.append((actual, active(), [n.kind for n in drain(inbox)]))
        request(actual)

    @asynccontextmanager
    async def transaction():
        async with begin() as session:
            boundaries.append(("enter", active()))
            yield session
            boundaries.append(("exit", active()))

    factory = MagicMock()
    factory.begin = transaction
    monkeypatch.setattr(sync, "_sessionmaker", factory)
    monkeypatch.setattr(audience, "request_reconcile", reconcile)
    if outcome == "archived":
        await set_provision_status(db_session_factory, tenant_id=tenant, archive=True)
    if outcome in {"timeout", "cancelled"}:
        error = TimeoutError() if outcome == "timeout" else asyncio.CancelledError()
        guild.chunk.side_effect = error

    try:
        if outcome in {"timeout", "cancelled"}:
            with pytest.raises(type(error)) as caught:
                await sync.reload(guild)
            assert caught.value is error
        else:
            await sync.reload(guild)
        assert calls == [(guild, 1, ["mirror_started"])], (
            "reload entry precedes the actual reconcile request"
        )
        notices = drain(inbox)
        ok = outcome == "normal"
        assert [n.kind for n in notices] == ["mirror_finished"] + ([] if ok else ["invalidate"])
        finished = notices[0].payload
        assert (finished.state.mirror_active, finished.ok, finished.is_reload) == (0, ok, True)
        if not ok:
            assert notices[1].payload == "mirror_failed"
        assert boundaries == (
            [] if outcome in {"timeout", "cancelled"} else [("enter", 1), ("exit", 1)]
        )
        if not ok:
            return

        for operation, args in (
            (sync.joined, (_member(guild, 55),)),
            (sync.admins_changed, (guild, [guild.members[2]])),
            (sync.left, (_GUILD, 55)),
            (sync.removed, (_GUILD,)),
        ):
            boundaries.clear()
            await operation(*args)
            assert boundaries == [("enter", 1), ("exit", 1)]
            pair = drain(inbox)
            assert [n.kind for n in pair] == ["mirror_started", "mirror_finished"]
            assert all(n.tenant_id == tenant for n in pair)
            assert pair[0].payload.mirror_active == 1
            assert pair[1].payload.state.mirror_active == 0
            assert pair[1].payload.ok and not pair[1].payload.is_reload
        assert observer.lost_through == 0
    finally:
        gate.set()
        await asyncio.wait_for(audience.settle(), 5)
        observer.stop()


async def test_the_list_follows_reload_and_events(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    await make_tenant(db_session, platform="discord", workspace_id=str(_GUILD))
    await db_session.commit()
    sync = MemberSync(db_session_factory, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC))
    guild = _guild()

    await sync.reload(guild)
    guild.chunk.assert_awaited_once()
    assert await _rows(db_session_factory) == {"11": True, "22": True, "33": False}, (
        "humans only; the owner and Manage Server are admins"
    )

    guild.members[2].guild_permissions.administrator = True
    await sync.admins_changed(guild, [guild.members[2]])
    await sync.left(_GUILD, _MOD)
    await sync.joined(_member(guild, 55))
    assert await _rows(db_session_factory) == {"11": True, "33": True, "55": False}, (
        "a role change, a leave and a join each land"
    )

    await sync.removed(_GUILD)
    async with db_session_factory() as session:
        assert await members_store.list_synced(session, tenant_ids=[tenant_of(_GUILD)]) == {}
    assert await _rows(db_session_factory) == {}


async def test_a_server_without_an_install_is_not_listed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    observer = ActiveHandle(OWNER, clock=Clock(), guilds=(_GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    sync = MemberSync(db_session_factory, signed_observer=observer)
    try:
        await sync.reload(_guild())
        notices = drain(inbox)
        assert [notice.kind for notice in notices] == [
            "mirror_started",
            "mirror_finished",
            "invalidate",
        ], "skipped replacement still finishes the mirror operation"
        assert (notices[1].payload.ok, notices[1].payload.is_reload) == (False, True)
        assert notices[2].payload == "mirror_failed"
    finally:
        observer.stop()

    assert await _rows(db_session_factory) == {}


async def test_a_leave_and_a_demotion_during_a_reload_are_not_undone(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The reload's read still lists the member who left and the admin who lost the role;
    what the events wrote while it ran wins."""
    await make_tenant(db_session, platform="discord", workspace_id=str(_GUILD))
    await db_session.commit()
    sync = MemberSync(db_session_factory, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC))
    guild = _guild()

    async def events_while_chunking(**_: object) -> None:
        await sync.left(_GUILD, _PLAIN)
        demoted = _member(guild, _MOD)
        await sync.admins_changed(guild, [demoted])

    guild.chunk.side_effect = events_while_chunking
    await sync.reload(guild)

    assert await _rows(db_session_factory) == {"11": True, "22": False}, (
        "the stale read neither brings back the leaver nor restores admin"
    )


@pytest.mark.usefixtures("db_clean")
async def test_a_leave_landing_during_the_reload_write_is_written_again(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A leave noted after the reload laid events over its read, while it writes, is
    written once more after the reload commits."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as session:
        await make_tenant(session, platform="discord", workspace_id=str(_GUILD))
    observer = ActiveHandle(OWNER, clock=Clock(), guilds=(_GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    sync = MemberSync(
        factory, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC), signed_observer=observer
    )
    real = members_store.replace_members
    real_apply = members_store.apply_changes
    real_begin = factory.begin
    overlay_entered, finish_overlay = asyncio.Event(), asyncio.Event()
    overlay_session: AsyncSession | None = None
    leaves: list[asyncio.Task[None]] = []

    async def replace_with_a_leave(session: AsyncSession, **kwargs: Any) -> None:
        assert observer.writers[tenant_of(_GUILD)].mirror_active == 1, (
            "reload enters before writing"
        )
        leaves.append(asyncio.create_task(sync.left(_GUILD, _PLAIN)))
        await asyncio.wait_for(leaves[-1], 5)
        await real(session, **kwargs)

    async def overlay_with_reload_active(session: AsyncSession, **kwargs: Any) -> None:
        nonlocal overlay_session
        overlay_session = session
        await real_apply(session, **kwargs)

    @asynccontextmanager
    async def begin():
        async with real_begin() as session:
            yield session
            if session is overlay_session:
                overlay_entered.set()
                await finish_overlay.wait()

    monkeypatch.setattr(members_store, "replace_members", replace_with_a_leave)
    monkeypatch.setattr(members_store, "apply_changes", overlay_with_reload_active)
    monkeypatch.setattr(factory, "begin", begin)
    reload = asyncio.create_task(sync.reload(_guild()))
    barrier = asyncio.create_task(overlay_entered.wait())
    try:
        async with asyncio.timeout(5):
            done, _ = await asyncio.wait({reload, barrier}, return_when=asyncio.FIRST_COMPLETED)
            if reload in done:
                await reload
            assert overlay_entered.is_set(), "the late overlay reached transaction exit"
            assert observer.writers[tenant_of(_GUILD)].mirror_active == 1, (
                "reload spans the overlay commit"
            )
            assert "33" in await _rows(factory), "another transaction sees the pre-overlay list"
            finish_overlay.set()
            await reload
        started, left, left_done, reload_done = drain(inbox)
        assert [
            started.payload.mirror_active,
            left.payload.mirror_active,
            left_done.payload.state.mirror_active,
            reload_done.payload.state.mirror_active,
        ] == [1, 2, 1, 0], "the two committed operations have independent activity"
    finally:
        finish_overlay.set()
        barrier.cancel()
        await asyncio.wait_for(asyncio.gather(reload, barrier, return_exceptions=True), 5)
        observer.stop()

    assert "33" not in await _rows(factory), "the leave stands after the reload"


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize(
    "exit", ["normal", "sql", "timeout", "cancelled", "lost_ack", "commit_cancel"]
)
async def test_reload_overlay_completes_the_mirror_at_every_transaction_exit(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, exit: str
) -> None:
    """The reload-overlay family of the writer completion inventory: the late overlay's
    transaction exits normally, with an SQL error, a timeout, a cancellation or a lost
    commit acknowledgement, and the reload's mirror activity ends exactly once."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as session:
        await make_tenant(session, platform="discord", workspace_id=str(_GUILD))
    tenant = tenant_of(_GUILD)
    observer = ActiveHandle(OWNER, clock=Clock(), guilds=(_GUILD,))
    inbox = observer.bind(asyncio.get_running_loop())
    drain(inbox)
    sync = MemberSync(
        factory, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC), signed_observer=observer
    )
    real, real_apply, real_begin = (
        members_store.replace_members,
        members_store.apply_changes,
        factory.begin,
    )
    failure: BaseException | None = {
        "sql": OperationalError("UPDATE", {}, Exception("transaction failed")),
        "timeout": TimeoutError(),
        "cancelled": asyncio.CancelledError(),
        "lost_ack": OperationalError("COMMIT", {}, Exception("acknowledgement lost")),
    }.get(exit)
    overlay_session: AsyncSession | None = None
    barrier: list[int] = []

    async def replace_with_a_leave(session: AsyncSession, **kwargs: Any) -> None:
        await asyncio.wait_for(asyncio.create_task(sync.left(_GUILD, _PLAIN)), 5)
        await real(session, **kwargs)

    async def overlay(session: AsyncSession, **kwargs: Any) -> None:
        nonlocal overlay_session
        overlay_session = session
        await real_apply(session, **kwargs)
        if exit == "cancelled":
            barrier.append(observer.writers[tenant].mirror_active)
            drain(inbox)
            assert failure is not None
            raise failure

    @asynccontextmanager
    async def begin():
        chosen = False
        async with real_begin() as session:
            yield session
            if session is overlay_session:
                chosen = True
                barrier.append(observer.writers[tenant].mirror_active)
                drain(inbox)
                if failure is not None and exit != "lost_ack":
                    raise failure
        if chosen and failure is not None and exit == "lost_ack":
            raise failure

    monkeypatch.setattr(members_store, "replace_members", replace_with_a_leave)
    monkeypatch.setattr(members_store, "apply_changes", overlay)
    monkeypatch.setattr(factory, "begin", begin)
    try:
        if exit == "commit_cancel":
            completions = []
            offer = inbox.offer

            def observe(notice):
                if notice.kind == "mirror_finished" and notice.payload.is_reload:
                    completions.append(
                        (
                            notice.payload.state.mirror_active,
                            notice.payload.ok,
                            observer.lost_through,
                        )
                    )
                return offer(notice)

            monkeypatch.setattr(inbox, "offer", observe)
            reload = asyncio.create_task(sync.reload(_guild()))
            async with hold_exit(
                monkeypatch, reload, lambda session: session is overlay_session
            ) as committing:
                assert barrier == [1] and observer.writers[tenant].mirror_active == 1
                assert observer.lost_through == 0
                assert "33" in await _rows(factory)
                reload.cancel()
                (outcome,) = await asyncio.wait_for(
                    asyncio.gather(reload, return_exceptions=True), 5
                )
                assert isinstance(outcome, asyncio.CancelledError) and not committing.done()
                assert len(completions) == 1 and completions[0][:2] == (0, False)
                assert completions[0][2] > inbox.base_issued, (
                    "an unresolved overlay exit loses continuity before mirror completion"
                )
                assert inbox.lost and not observer._eligible_for_service()
                assert "33" in await _rows(factory)
            assert "33" not in await _rows(factory), "the interrupted overlay actually committed"
            assert observer.writers[tenant].mirror_active == 0
            assert observer.lost_through > inbox.base_issued
            return
        reload = asyncio.create_task(sync.reload(_guild()))
        (outcome,) = await asyncio.wait_for(asyncio.gather(reload, return_exceptions=True), 5)
        assert barrier == [1], "only the reload is active at its overlay's transaction exit"
        if failure is None:
            assert outcome is None
        else:
            assert type(outcome) is type(failure), "the overlay's failure propagates"
        notices = drain(inbox)
        assert [n.kind for n in notices] == ["mirror_finished"] + (
            ["invalidate"] if failure is not None else []
        ), "the mirror finishes once, and a failed exit invalidates"
        finished = notices[0].payload
        assert (finished.state.mirror_active, finished.ok, finished.is_reload) == (
            0,
            failure is None,
            True,
        )
        if failure is not None:
            assert notices[1].payload == "mirror_failed"
        assert observer.writers[tenant].mirror_active == 0
    finally:
        observer.stop()


async def test_a_stuck_or_failing_server_leaves_the_rest_to_load(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chunking that never finishes times out, and a database error on one server is
    logged; the servers after each still load."""
    stuck, failing, fine = _guild(), _guild(), _guild()
    stuck.id, failing.id, fine.id = 1, 2, 3
    for guild in (stuck, failing, fine):
        await make_tenant(db_session, platform="discord", workspace_id=str(guild.id))
    await db_session.commit()

    async def never(**_: object) -> None:
        raise TimeoutError

    stuck.chunk.side_effect = never
    real = members_store.replace_members

    async def fail_once(session: AsyncSession, **kwargs: Any) -> None:
        if kwargs["tenant_id"] == tenant_of(failing.id):
            raise OperationalError("INSERT", {}, Exception("connection reset"))
        await real(session, **kwargs)

    monkeypatch.setattr(members_store, "replace_members", fail_once)
    await MemberSync(db_session_factory).reload_all([stuck, failing, fine])

    async with db_session_factory() as session:
        synced = await members_store.list_synced(
            session, tenant_ids=[tenant_of(g.id) for g in (stuck, failing, fine)]
        )
    assert set(synced) == {tenant_of(fine.id)}, "only the healthy server loaded, and it did"


async def _with_room_facts(
    db_session: AsyncSession, factory: async_sessionmaker[AsyncSession]
) -> tuple[AudienceSync, MemberSync, asyncio.Event]:
    """An installed server with internal roles, its REST twin, and a gate that holds the
    publisher's next member read."""
    await make_tenant(db_session, platform="discord", workspace_id=str(_GUILD))
    await set_access_policy(
        db_session,
        tenant_id=tenant_of(_GUILD),
        policy=TenantAccessPolicy(internal_role_ids=(str(fake.CORE), str(fake.FRIEND))),
    )
    await db_session.commit()
    server = fake.RestServer(_GUILD)
    audience = AudienceSync(factory, reader=fake.RestDiscord(server).reader(), debounce_s=0)
    gate = asyncio.Event()
    held = [False]

    async def hold(_request: httpx.Request) -> None:
        if held[0]:
            await gate.wait()

    server.hooks["members"] = hold
    sync = MemberSync(factory, clock=lambda: datetime(2026, 5, 1, tzinfo=UTC), audience=audience)
    held[0] = True
    return audience, sync, gate


async def _usable(factory: async_sessionmaker[AsyncSession]) -> bool:
    async with factory() as session:
        status = await facts_store.read_status(
            session, tenant_id=tenant_of(_GUILD), now=datetime.now(UTC)
        )
    return status is not None and status.usable


async def test_a_reload_asks_for_a_reconcile_and_never_publishes_room_facts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    audience, sync, gate = await _with_room_facts(db_session, db_session_factory)

    await sync.reload(_guild())
    assert await _rows(db_session_factory), "the member list loaded"
    assert not await _usable(db_session_factory), "the gateway cache published nothing"

    gate.set()
    await audience.settle()
    assert await _usable(db_session_factory), "the REST read the reload asked for did"


async def test_a_failed_reload_leaves_the_room_facts_alone(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    audience, sync, gate = await _with_room_facts(db_session, db_session_factory)
    gate.set()
    assert await audience.reconcile(_guild())
    gate.clear()

    stuck = _guild()
    stuck.chunk.side_effect = TimeoutError
    await sync.reload_all([stuck])
    assert await _usable(db_session_factory), "a failed member reload withdraws nothing"
    gate.set()
    await audience.settle()


async def test_a_reload_that_crosses_a_disconnect_reads_nothing_until_the_next_ready(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """`reload_all` goes on to its next server after the gateway closed. That server's
    reconcile must not publish: events are lost until the next ready or resume."""
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory() as db_session:
        audience, sync, gate = await _with_room_facts(db_session, db_session_factory)
    gate.set()
    chunking = asyncio.Event()
    first = _guild()

    async def slow_chunk(**_kwargs: Any) -> None:
        await chunking.wait()

    first.chunk = AsyncMock(side_effect=slow_chunk)
    reloading = asyncio.create_task(sync.reload_all([first, _guild()]))
    while not first.chunk.await_count:  # the first reload asked for its read and chunks
        await asyncio.sleep(0)
    await audience.settle()
    assert await _usable(db_session_factory), "the first server's read published"

    reader = audience._reader  # pyright: ignore[reportPrivateUsage]
    assert reader is not None
    reads = [0]
    real_read = reader.read

    async def counted(*args: Any, **kwargs: Any) -> Any:
        reads[0] += 1
        return await real_read(*args, **kwargs)

    reader.read = counted  # type: ignore[method-assign]
    await audience.disconnected([first])
    chunking.set()
    await reloading  # the second server's reload asks for a reconcile now
    await audience.settle()
    assert reads == [0], "no read starts while disconnected"
    assert not await _usable(db_session_factory), "nothing published while disconnected"
    assert not await audience.reconcile(_guild())

    audience.connected()
    assert await audience.reconcile(_guild())
