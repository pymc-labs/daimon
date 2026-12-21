"""A lost owner connection fails stop; recovery waits out its live turns."""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from functools import partial
from secrets import randbits
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import aiohttp
import discord
import pytest
from asyncpg import CannotConnectNowError  # pyright: ignore[reportMissingTypeStubs]
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord import runtime as runtime_module
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import hold_worker_owner
from daimon.adapters.discord.signed_events import SignedObservationHandle
from daimon.core.stores.discord_message_admissions import claim_message
from daimon.core.stores.thread_sessions import (
    list_orphaned_turns,
    lock_orphaned_turn,
    mark_turn_active,
)
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.testing.builders import new_thread_session
from daimon.testing.db import build_test_engine, wipe_schema
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_tenant
from discord.gateway import DiscordWebSocket, KeepAliveHandler
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker


@pytest.fixture
async def owner_key(db_clean: None, db_engine: AsyncEngine, db_schema: str) -> AsyncIterator[int]:
    """Advisory locks are database-wide, even with separate xdist schemas."""
    yield randbits(30)
    await wipe_schema(db_engine, db_schema)


async def test_transient_owner_connection_loss_does_not_cancel_worker(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
) -> None:
    entered, stopped, ownership_lost = asyncio.Event(), asyncio.Event(), asyncio.Event()
    owner_engine = MagicMock(spec=AsyncEngine)
    attempts = 0

    def connect() -> AsyncConnection:
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            raise ConnectionRefusedError("database restarting")
        return db_nullpool_engine.connect()

    owner_engine.connect.side_effect = connect

    async def worker() -> None:
        async with hold_worker_owner(
            owner_engine,
            owner_key=owner_key,
            ownership_lost=ownership_lost,
            probe_interval_s=0.01,
        ):
            entered.set()
            await stopped.wait()

    task = asyncio.create_task(worker())
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    owner_pid = text("""
        SELECT pid FROM pg_locks
        WHERE locktype = 'advisory' AND granted AND classid = 0
          AND objid = :key AND objsubid = 1
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND pid IN (SELECT pid FROM pg_stat_activity
                      WHERE application_name = current_setting('application_name'))
    """)
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        async with factory() as session:
            pid = await session.scalar(owner_pid, {"key": owner_key})
            assert pid is not None
            assert await session.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
            await session.commit()
        await asyncio.wait_for(_wait_for_second_update(lambda: attempts - 1), timeout=5)
        await asyncio.wait_for(_wait_for_lock(db_nullpool_engine, owner_key), timeout=5)
        await asyncio.sleep(0.1)
        assert not ownership_lost.is_set()
        assert not task.done(), "the worker must keep serving after reconnection"
        stopped.set()
        await asyncio.wait_for(task, timeout=5)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_one_timed_out_heartbeat_recovers_without_stopping(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, owner_key: int
) -> None:
    lost = asyncio.Event()
    blocked = asyncio.Event()
    release = asyncio.Event()
    original_execute = AsyncConnection.execute
    updates = 0
    owner_connections: list[AsyncConnection] = []
    owner_engine = MagicMock(spec=AsyncEngine)

    def connect() -> AsyncConnection:
        connection = db_nullpool_engine.connect()
        owner_connections.append(connection)
        return connection

    owner_engine.connect.side_effect = connect

    async def block_first_update(
        self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal updates
        if self in owner_connections and str(statement).lstrip().startswith(
            "UPDATE discord_worker_heartbeats"
        ):
            updates += 1
            if updates == 1:
                blocked.set()
                await release.wait()
        return await original_execute(self, statement, *args, **kwargs)

    async with hold_worker_owner(
        owner_engine, owner_key=owner_key, ownership_lost=lost, probe_interval_s=0.01
    ):
        factory = async_sessionmaker(db_nullpool_engine)
        async with factory() as session:
            first_seen = await session.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        # Limit the stalled update to the known owner connection.
        monkeypatch.setattr(AsyncConnection, "execute", block_first_update)
        await asyncio.wait_for(blocked.wait(), timeout=2)
        await asyncio.sleep(5.1)
        release.set()
        await asyncio.wait_for(_wait_for_second_update(lambda: updates), timeout=5)
        await asyncio.sleep(0.05)
        assert not lost.is_set()
        async with factory() as session:
            second_seen = await session.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        assert first_seen is not None and second_seen is not None and second_seen > first_seen


async def _wait_for_second_update(count: Callable[[], int]) -> None:
    while count() < 2:
        await asyncio.sleep(0.01)


async def _wait_for_lock(engine: AsyncEngine, owner_key: int) -> None:
    factory = async_sessionmaker(engine)
    while True:
        async with factory() as session:
            held = await session.scalar(
                text("""SELECT EXISTS (SELECT 1 FROM pg_locks
                     WHERE locktype = 'advisory' AND granted AND classid = 0
                       AND objid = :key AND objsubid = 1)"""),
                {"key": owner_key},
            )
        if held:
            return
        await asyncio.sleep(0.02)


async def test_reconnect_after_grace_fails_stop(
    db_nullpool_engine: AsyncEngine, owner_key: int
) -> None:
    lost = asyncio.Event()
    owner_engine = MagicMock(spec=AsyncEngine)
    attempts = 0
    allow_reconnect = False

    def connect() -> AsyncConnection:
        nonlocal attempts
        attempts += 1
        if attempts > 1 and not allow_reconnect:
            raise ConnectionRefusedError("database unavailable")
        return db_nullpool_engine.connect()

    owner_engine.connect.side_effect = connect
    factory = async_sessionmaker(db_nullpool_engine)
    async with hold_worker_owner(
        owner_engine, owner_key=owner_key, ownership_lost=lost, probe_interval_s=0.01
    ):
        async with factory() as session:
            pid = await session.scalar(
                text("""SELECT pid FROM pg_locks WHERE locktype = 'advisory'
                     AND granted AND classid = 0 AND objid = :key AND objsubid = 1
                     AND pid IN (SELECT pid FROM pg_stat_activity
                                 WHERE application_name = current_setting('application_name'))"""),
                {"key": owner_key},
            )
            assert pid is not None
            assert await session.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
            await session.commit()
        await asyncio.wait_for(_wait_for_second_update(lambda: attempts), timeout=3)
        async with factory() as session:
            await session.execute(
                text("""UPDATE discord_worker_heartbeats
                     SET seen_at = clock_timestamp() - interval '181 seconds'
                     WHERE owner_key = :key"""),
                {"key": owner_key},
            )
            await session.commit()
        allow_reconnect = True
        await asyncio.wait_for(lost.wait(), timeout=5)
        assert attempts >= 3


async def test_startup_prunes_only_expired_heartbeats(
    db_nullpool_engine: AsyncEngine, owner_key: int
) -> None:
    factory = async_sessionmaker(db_nullpool_engine)
    locked = await db_nullpool_engine.connect()
    async with factory() as session:
        await session.execute(
            text("""INSERT INTO discord_worker_heartbeats (owner_key, seen_at)
                 VALUES (:expired, clock_timestamp() - interval '541 seconds'),
                        (:recent, clock_timestamp() - interval '179 seconds'),
                        (:locked, clock_timestamp() - interval '541 seconds')
                 ON CONFLICT (owner_key) DO UPDATE SET seen_at = EXCLUDED.seen_at"""),
            {"expired": owner_key + 1, "recent": owner_key + 2, "locked": owner_key + 3},
        )
        await session.commit()
    try:
        await locked.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner_key + 3})
        await locked.commit()
        async with (
            hold_worker_owner(
                db_nullpool_engine, owner_key=owner_key, ownership_lost=asyncio.Event()
            ),
            factory() as session,
        ):
            keys = set(
                (
                    await session.scalars(
                        text("""SELECT owner_key FROM discord_worker_heartbeats
                             WHERE owner_key IN (:expired, :recent, :owner, :locked)"""),
                        {
                            "expired": owner_key + 1,
                            "recent": owner_key + 2,
                            "owner": owner_key,
                            "locked": owner_key + 3,
                        },
                    )
                ).all()
            )
            assert keys == {owner_key, owner_key + 2, owner_key + 3}
    finally:
        await locked.close()


@pytest.mark.parametrize(
    "reconnect_error", [SQLAlchemyError, ConnectionRefusedError, CannotConnectNowError]
)
async def test_sustained_owner_loss_drains_without_cancellation(
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    reconnect_error: type[Exception],
    owner_key: int,
) -> None:
    from daimon.adapters.discord.__main__ import drain_on_owner_loss

    exit_process = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.__main__.os._exit", exit_process)
    monkeypatch.setattr("daimon.adapters.discord.runtime.OWNER_RETRY_BUDGET_S", 0.2)
    ownership_lost, stopped = asyncio.Event(), asyncio.Event()
    bot = MagicMock()
    bot.runtime.ownership_lost = ownership_lost
    bot._drain_and_close = AsyncMock(side_effect=lambda: stopped.set())
    watcher = asyncio.create_task(drain_on_owner_loss(bot))
    owner_connection = db_nullpool_engine.connect()
    owner_engine = MagicMock(spec=AsyncEngine)
    owner_engine.connect.side_effect = lambda: owner_connection
    original_execute = AsyncConnection.execute

    async def fail_owner_execute(
        self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any
    ) -> Any:
        if self is owner_connection:
            raise TimeoutError
        return await original_execute(self, statement, *args, **kwargs)

    try:
        async with hold_worker_owner(
            owner_engine,
            owner_key=owner_key,
            ownership_lost=ownership_lost,
            probe_interval_s=0.01,
        ):
            # Repeated failed probes exhaust the bounded reconnect period.
            monkeypatch.setattr(AsyncConnection, "execute", fail_owner_execute)
            reconnect = MagicMock(side_effect=reconnect_error("offline"))
            owner_engine.connect.side_effect = reconnect
            await asyncio.wait_for(stopped.wait(), timeout=5)
            await watcher
            assert reconnect.call_count >= 1
            bot._drain_and_close.assert_awaited_once()
            exit_process.assert_called_once_with(1)
            assert ownership_lost.is_set()
            current = asyncio.current_task()
            assert current is not None and current.cancelling() == 0
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)


@pytest.mark.parametrize("construction_error", [None, RuntimeError, asyncio.CancelledError])
@pytest.mark.usefixtures("db_clean")
async def test_runtime_tolerates_observer_construction_failure(
    db_nullpool_engine: AsyncEngine,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    construction_error,
) -> None:
    from pathlib import Path

    from daimon.adapters.discord.runtime import build_runtime
    from daimon.adapters.discord.signed_gateway import SignedGateway
    from daimon.core.config import Settings

    monkeypatch.setattr(
        runtime_module, "build_engine", partial(build_test_engine, schema=db_schema)
    )
    settings = Settings.model_validate(
        {
            "database": {
                "url": db_nullpool_engine.url.render_as_string(hide_password=False),
                "pool_size": 1,
                "max_overflow": 3,
            },
            "anthropic": {"api_key": "offline-test-key"},
            "crypto": {"allow_plaintext": True},
            "defaults_root": Path("defaults"),
        }
    )
    if construction_error:

        def broken_observer(self, config, **kwargs):
            raise construction_error("optional observer")

        monkeypatch.setattr(SignedGateway, "__init__", broken_observer)
    async with build_runtime(settings) as runtime:
        observer = runtime.signed_observer
        if construction_error:
            assert observer is None, "optional construction failed without affecting runtime"
        else:
            assert isinstance(observer, SignedGateway), "runtime uses the production producer"
            assert observer.issued == 1, "the runtime observer received initial owner acquisition"
            assert observer._config.owner_key == observer._verified_owner_key == runtime.owner_key
            assert observer._config.allow_plaintext
            assert observer._config.url == str(settings.database.url)
        bot = DaimonBot(runtime=runtime, intents=discord.Intents.default())
        assert bot.runtime.signed_observer is observer, "the bot kept the same observer"
        if observer is not None:
            assert bot._audience_sync._signed_observer is observer
            assert bot._member_sync._signed_observer is observer
            assert bot._connection._update_references is observer._state_wrapper, (
                "the SDK state callback is the observer's wrapper"
            )
            transport = AsyncMock(spec=aiohttp.ClientWebSocketResponse)
            transport.receive.return_value = aiohttp.WSMessage(
                aiohttp.WSMsgType.TEXT, '{"op":10,"d":{"heartbeat_interval":45000}}', ""
            )
            await bot._async_setup_hook()
            monkeypatch.setattr(bot.http, "ws_connect", AsyncMock(return_value=transport))
            monkeypatch.setattr(KeepAliveHandler, "start", lambda self: None)
            socket = await DiscordWebSocket.from_client(bot, initial=True)
            assert socket.log_receive is observer._receive_wrapper, (
                "the SDK socket callback is the observer's wrapper"
            )
            assert socket.received_message is observer._received_message_wrapper

            original_callback = None

            def fail_install(bot, _observer):
                nonlocal original_callback
                original_callback = bot._connection._update_references
                raise RuntimeError("observer installation failed")

            monkeypatch.setattr(bot_module, "install_signed_observer", fail_install)
            fallback_bot = DaimonBot(runtime=runtime, intents=discord.Intents.default())
            assert fallback_bot._connection._update_references == original_callback, (
                "an installation exception preserves the original state callback"
            )
        engine = runtime.sessionmaker.kw["bind"]
        # The context-provider warmup borrows a turn-pool connection at startup;
        # stop it so only a misplaced owner connection could still be checked out.
        await runtime.turn_deps.context_providers.aclose()
        assert engine.pool.checkedout() == 0, "the owner connection must not consume a turn slot"
        async with runtime.sessionmaker() as session:
            assert await owner_is_alive(session, runtime.owner_key)
    if observer is not None:
        assert observer._retired(), "runtime exit permanently retires the producer"
        assert observer.stopped, "acknowledged owner unlock permits final stop"
        assert observer._loop is None and observer._timer is None


async def test_connection_loss_cannot_reclaim_live_pending_message(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
) -> None:
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    lost = asyncio.Event()
    async with factory() as session:
        tenant = await make_tenant(session)
        await session.commit()
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, probe_interval_s=2
    ):
        async with factory() as session:
            assert await claim_message(
                session, tenant_id=tenant.id, channel_id="1", message_id="2", owner_key=owner_key
            )
            await session.commit()
            pid = await session.scalar(
                text("""SELECT pid FROM pg_locks WHERE locktype = 'advisory'
                     AND granted AND classid = 0 AND objid = :key AND objsubid = 1
                     AND pid IN (SELECT pid FROM pg_stat_activity
                                 WHERE application_name = current_setting('application_name'))"""),
                {"key": owner_key},
            )
            assert pid is not None
            assert await session.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
            await session.commit()
        async with factory() as session:
            assert not await claim_message(
                session,
                tenant_id=tenant.id,
                channel_id="1",
                message_id="2",
                owner_key=owner_key + 1,
            )
            await session.rollback()
        await asyncio.wait_for(_wait_for_lock(db_nullpool_engine, owner_key), timeout=5)
        assert not lost.is_set()


async def test_connection_loss_cannot_recover_live_card(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
) -> None:
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    lost = asyncio.Event()
    async with factory() as session:
        tenant = await make_tenant(session)
        row = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="owner-connection-loss",
            account_id=uuid4(),
            ma_session_id="owner-connection-loss",
        )
        await mark_turn_active(
            session,
            id=row.id,
            active_turn_message_id="live-card",
            now=datetime.now(UTC),
            owner_key=owner_key,
        )
        await session.commit()
        row = next(
            r for r in await list_orphaned_turns(session, platform="discord") if r.id == row.id
        )
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, probe_interval_s=2
    ):
        async with factory() as session:
            pid = await session.scalar(
                text("""SELECT pid FROM pg_locks WHERE locktype = 'advisory'
                     AND granted AND classid = 0 AND objid = :key AND objsubid = 1
                     AND pid IN (SELECT pid FROM pg_stat_activity
                                 WHERE application_name = current_setting('application_name'))"""),
                {"key": owner_key},
            )
            assert pid is not None
            assert await session.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
            await session.commit()
        async with factory() as session:
            assert await lock_orphaned_turn(session, row=row) is None
            await session.rollback()
        await asyncio.wait_for(_wait_for_lock(db_nullpool_engine, owner_key), timeout=5)
        assert not lost.is_set()


@pytest.fixture
def owner_probe(monkeypatch, db_clean):
    probe = asyncio.Event()
    waits = []

    async def sleep(delay):
        if delay == 1:
            waits.append("retry")
            return
        assert delay == 0, "the fixture controls only owner probe and retry waits"
        await probe.wait()
        probe.clear()

    runtime_asyncio = MagicMock(wraps=asyncio)
    runtime_asyncio.sleep = sleep
    runtime_asyncio.CancelledError = asyncio.CancelledError
    monkeypatch.setattr(runtime_module, "asyncio", runtime_asyncio)
    return probe, waits


async def _terminate_owner(engine, owner_key):
    async with engine.connect() as control:
        assert await control.scalar(
            text("""SELECT pg_terminate_backend(pid, 2000) FROM pg_locks
                 WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = :key
                   AND objsubid = 1 AND database =
                       (SELECT oid FROM pg_database WHERE datname = current_database())"""),
            {"key": owner_key},
        ), "the actual owner backend has shut down"


@pytest.mark.parametrize("observer_error", [None, RuntimeError, asyncio.CancelledError])
async def test_owner_observation_follows_probe_discard_and_verified_restore(
    db_nullpool_engine, owner_key, owner_probe, monkeypatch, observer_error
):
    engine = db_nullpool_engine
    probe, _ = owner_probe
    recovered, lost = asyncio.Event(), asyncio.Event()
    stages = []
    original_scalar = AsyncConnection.scalar

    class Sink:
        def offer(self, notice):
            stages.append(notice.kind)
            if stages.count("ownership_restored") == 2:
                recovered.set()
            if observer_error:
                raise observer_error("optional observer")
            return True

    async def verify(self, statement, params=None, **kwargs):
        result = await original_scalar(self, statement, params, **kwargs)
        if params and "acquired" in params:
            assert result is True, "the verified replacement still holds its own acquisition"
            stages.append("verified")
        return result

    monkeypatch.setattr(AsyncConnection, "scalar", verify)
    observer = SignedObservationHandle(sink=Sink())
    async with hold_worker_owner(
        engine,
        owner_key=owner_key,
        ownership_lost=lost,
        probe_interval_s=0,
        gateway_lock_key=owner_key + (1 << 30),
        signed_observer=observer,
    ) as lease:
        waited_ms = await lease.acquire(lost)
        assert waited_ms < 1000, "the owner acquires the gateway lease promptly"
        await _terminate_owner(engine, owner_key)
        probe.set()
        await asyncio.wait_for(recovered.wait(), timeout=3)
        assert not lost.is_set(), "observer failure does not stop the owner"
    assert stages == [
        "ownership_restored",
        "ownership_probe_failed",
        "ownership_discarding",
        "verified",
        "ownership_restored",
        "ownership_discarding",
    ], "owner notices follow the actual recovery and cleanup boundaries"
    assert observer.issued == 5 and observer.lost_through == (5 if observer_error else 0)


async def test_owner_retries_reconnect_error_but_stops_on_lease_mismatch(
    db_nullpool_engine, owner_key, owner_probe, monkeypatch
):
    engine = db_nullpool_engine
    probe, waits = owner_probe
    lost = asyncio.Event()
    observer = SignedObservationHandle()
    original_scalar = AsyncConnection.scalar
    failures = iter([SQLAlchemyError("temporary"), TimeoutError("temporary")])
    verification_attempts = []

    async def verify(self, statement, params=None, **kwargs):
        if params and "acquired" in params:
            verification_attempts.append("verify")
            failure = next(failures, None)
            if failure is not None:
                raise failure
            async with engine.begin() as writer:
                await writer.execute(
                    text("UPDATE discord_gateway_lease SET released_at = clock_timestamp()")
                )
        return await original_scalar(self, statement, params, **kwargs)

    monkeypatch.setattr(AsyncConnection, "scalar", verify)
    async with hold_worker_owner(
        engine,
        owner_key=owner_key,
        ownership_lost=lost,
        probe_interval_s=0,
        gateway_lock_key=owner_key + (1 << 30),
        signed_observer=observer,
    ) as lease:
        await lease.acquire(lost)
        await _terminate_owner(engine, owner_key)
        probe.set()
        await asyncio.wait_for(lost.wait(), timeout=3)
    assert verification_attempts == ["verify", "verify", "verify"], "mismatch ends verification"
    assert waits == ["retry", "retry"], "only uncertain outcomes retry"
    assert observer.issued == 3, "there is no restoration after a mismatch"
