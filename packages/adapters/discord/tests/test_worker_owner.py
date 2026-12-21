"""A lost owner connection fails stop; recovery waits out its live turns."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from secrets import randbits
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import aiohttp
import discord
import pytest
from asyncpg import CannotConnectNowError  # pyright: ignore[reportMissingTypeStubs]
from daimon.adapters.discord import bot as bot_module
from daimon.adapters.discord import runtime as runtime_module
from daimon.adapters.discord import signed_gateway as gateway_module
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import hold_worker_owner
from daimon.adapters.discord.signed_events import GatewayState, SignedObservationHandle
from daimon.adapters.discord.signed_gateway import SignedGateway
from daimon.adapters.discord.signed_worker import WorkerConfig
from daimon.core.config import Settings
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

from .harness import make_bot
from .signed_support import Clock, controlled_waits, private_gateway_key


@pytest.fixture
async def owner_key(db_clean: None, db_engine: AsyncEngine, db_schema: str) -> AsyncIterator[int]:
    """Advisory locks are database-wide, even with separate xdist schemas."""
    yield randbits(30)
    await wipe_schema(db_engine, db_schema)


async def test_transient_owner_connection_loss_does_not_cancel_worker(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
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
        ):
            entered.set()
            await stopped.wait()

    task = asyncio.create_task(worker())
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        await _terminate_owner(db_nullpool_engine, owner_key)
        (await owner_probe()).set()
        retry = await owner_probe(1)
        assert attempts == 2, "the failed replacement reached its retry boundary"
        retry.set()
        await owner_probe()
        await _assert_owner_lock(db_nullpool_engine, owner_key)
        assert not ownership_lost.is_set()
        assert not task.done(), "the worker must keep serving after reconnection"
        stopped.set()
        await asyncio.wait_for(task, timeout=5)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_one_timed_out_heartbeat_recovers_without_stopping(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, owner_key: int, owner_probe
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

    deadlines = []

    def timeout(delay):
        deadline = asyncio.timeout(delay)
        deadlines.append(deadline)
        return deadline

    monkeypatch.setattr(runtime_module.asyncio, "timeout", timeout)
    async with hold_worker_owner(owner_engine, owner_key=owner_key, ownership_lost=lost):
        factory = async_sessionmaker(db_nullpool_engine)
        async with factory() as session:
            first_seen = await session.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        # Limit the stalled update to the known owner connection.
        monkeypatch.setattr(AsyncConnection, "execute", block_first_update)
        try:
            (await owner_probe()).set()
            await asyncio.wait_for(blocked.wait(), timeout=2)
            deadlines[-1].reschedule(asyncio.get_running_loop().time())
            heartbeat = await owner_probe()
            assert updates == 1 and len(owner_connections) == 2, "the timed-out owner was replaced"
            heartbeat.set()
            await owner_probe()
            assert updates == 2, "the next heartbeat has committed"
        finally:
            release.set()
        assert not lost.is_set()
        async with factory() as session:
            second_seen = await session.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        assert first_seen is not None and second_seen is not None and second_seen > first_seen


async def _assert_owner_lock(engine: AsyncEngine, owner_key: int) -> None:
    async with engine.connect() as control:
        assert await control.scalar(
            text("""SELECT EXISTS (SELECT 1 FROM pg_locks
                 WHERE locktype = 'advisory' AND granted AND classid = 0
                   AND objid = :key AND objsubid = 1)"""),
            {"key": owner_key},
        ), "the replacement backend holds the owner lock"


async def test_reconnect_after_grace_fails_stop(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe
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
    async with hold_worker_owner(owner_engine, owner_key=owner_key, ownership_lost=lost):
        await _terminate_owner(db_nullpool_engine, owner_key)
        (await owner_probe()).set()
        retry = await owner_probe(1)
        async with factory() as session:
            await session.execute(
                text("""UPDATE discord_worker_heartbeats
                     SET seen_at = clock_timestamp() - interval '181 seconds'
                     WHERE owner_key = :key"""),
                {"key": owner_key},
            )
            await session.commit()
        allow_reconnect = True
        retry.set()
        await asyncio.wait_for(lost.wait(), timeout=5)
        assert attempts == 3, "the first retry sees the expired heartbeat"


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
    owner_probe,
) -> None:
    from daimon.adapters.discord.__main__ import drain_on_owner_loss

    exit_process = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.__main__.os._exit", exit_process)
    budgets = []

    def timeout_at(when):
        budget = asyncio.timeout_at(when)
        budgets.append(budget)
        return budget

    monkeypatch.setattr(runtime_module.asyncio, "timeout_at", timeout_at)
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
        ):
            # Repeated failed probes exhaust the bounded reconnect period.
            monkeypatch.setattr(AsyncConnection, "execute", fail_owner_execute)
            reconnect = MagicMock(side_effect=reconnect_error("offline"))
            owner_engine.connect.side_effect = reconnect
            (await owner_probe()).set()
            await owner_probe(1)
            budgets[-1].reschedule(asyncio.get_running_loop().time())
            await asyncio.wait_for(stopped.wait(), timeout=5)
            await watcher
            assert reconnect.call_count == 1, "the controlled retry budget expired"
            bot._drain_and_close.assert_awaited_once()
            exit_process.assert_called_once_with(1)
            assert ownership_lost.is_set()
            current = asyncio.current_task()
            assert current is not None and current.cancelling() == 0
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)


@pytest.fixture
def worker_settings(
    db_nullpool_engine: AsyncEngine,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(
        runtime_module, "build_engine", partial(build_test_engine, schema=db_schema)
    )
    return Settings.model_validate(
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


@pytest.mark.parametrize("construction_error", [None, RuntimeError, asyncio.CancelledError])
@pytest.mark.usefixtures("db_clean")
async def test_runtime_tolerates_observer_construction_failure(
    worker_settings,
    monkeypatch: pytest.MonkeyPatch,
    construction_error,
) -> None:
    if construction_error:

        def broken_observer(self, config, **kwargs):
            raise construction_error("optional observer")

        monkeypatch.setattr(SignedGateway, "__init__", broken_observer)
    async with runtime_module.build_runtime(worker_settings) as runtime:
        observer = runtime.signed_observer
        if construction_error:
            assert observer is None, "optional construction failed without affecting runtime"
        else:
            assert isinstance(observer, SignedGateway), "runtime uses the production producer"
            assert observer.issued == 1, "the runtime observer received initial owner acquisition"
            assert observer._config.owner_key == observer._verified_owner_key == runtime.owner_key
            assert observer._config.allow_plaintext
            assert observer._config.url == str(worker_settings.database.url)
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


@pytest.fixture
def controlled_worker(monkeypatch):
    class Worker:
        started = failed = exited = False

        def __init__(self, _config, inbox, *, runner):
            self.inbox = inbox
            self.stop = MagicMock(wraps=inbox.stop)

        def start(self):
            self.started = self.inbox.started = True

    monkeypatch.setattr(gateway_module, "SignedWorker", Worker)


@pytest.mark.parametrize(
    "outcome",
    [
        "unlocked",
        "false_unlock",
        "unlock_error",
        "lost_commit",
        "discard_error",
        "close_error",
        "retained_locks",
    ],
)
async def test_owner_teardown_requires_unlock_acknowledgement(
    worker_settings,
    db_nullpool_engine,
    db_schema,
    monkeypatch,
    owner_probe,
    controlled_worker,
    outcome,
):
    gateway_key = await private_gateway_key(db_nullpool_engine, db_schema, monkeypatch)
    monkeypatch.setattr(
        runtime_module, "GatewayLease", partial(runtime_module.GatewayLease, lock_key=gateway_key)
    )
    phases = []
    connection = None
    scalar, commit = AsyncConnection.scalar, AsyncConnection.commit
    close, discard = AsyncConnection.close, AsyncConnection.invalidate
    discarding = False

    async def unlock(actual, statement, params=None, **kwargs):
        nonlocal discarding
        if actual is connection and "pg_advisory_unlock" in str(statement):
            assert observer._retired() and not observer.stopped, "retire before owner unlock"
            phases.append("unlock")
            if outcome in {"unlock_error", "discard_error", "retained_locks"}:
                discarding = True
                raise OSError("owner unlock failed")
            if outcome == "false_unlock":
                return False
        return await scalar(actual, statement, params, **kwargs)

    async def acknowledge(actual):
        if actual is connection and phases == ["unlock"]:
            assert not observer.stopped, "unlock alone does not permit a stop"
            await commit(actual)
            phases.append("commit")
            if outcome == "lost_commit":
                raise OSError("owner commit acknowledgement lost")
            return
        await commit(actual)

    async def close_owner(actual):
        if actual is connection:
            phases.append("close")
            if outcome in {"unlocked", "close_error"}:
                assert observer.stopped, "the owner unlock and commit permitted stop before close"
            if outcome == "close_error" and not discarding:
                raise OSError("owner close failed")
            if outcome in {"retained_locks", "discard_error"}:
                return
        await close(actual)

    async def discard_owner(actual, *args, **kwargs):
        nonlocal discarding
        if actual is connection:
            discarding = True
            phases.append("discard")
            if outcome == "retained_locks":
                return
            if outcome == "discard_error":
                raise OSError("owner discard failed")
        await discard(actual, *args, **kwargs)

    monkeypatch.setattr(AsyncConnection, "scalar", unlock)
    monkeypatch.setattr(AsyncConnection, "commit", acknowledge)
    monkeypatch.setattr(AsyncConnection, "close", close_owner)
    monkeypatch.setattr(AsyncConnection, "invalidate", discard_owner)
    try:
        async with runtime_module.build_runtime(worker_settings) as runtime:
            lease, observer = runtime.gateway_lease, runtime.signed_observer
            assert lease is not None and isinstance(observer, SignedGateway)
            await asyncio.wait_for(lease.acquire(runtime.ownership_lost), 5)
            bot = make_bot(runtime)
            observer.start(state=bot._signed_state)
            assert observer._inbox.started and observer._timer is not None, "teardown starts live"
            await owner_probe()
            connection = lease._connection()
            assert connection is not None, "teardown acts on the actual owner backend"

        acknowledged = outcome in {"unlocked", "close_error"}
        assert observer.stopped is acknowledged and observer._inbox.stopped is acknowledged
        assert observer._worker.stop.call_count == int(acknowledged), (
            "only acknowledged owner unlock permits the stop request"
        )
        assert observer._retired() and observer._loop is None and observer._timer is None, (
            "runtime always detaches scheduling after retiring the producer"
        )
        if outcome == "retained_locks":
            async with db_nullpool_engine.connect() as control:
                assert await control.scalar(
                    text("""SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
                           AND granted AND pid = (SELECT pid FROM pg_locks WHERE locktype = 'advisory'
                               AND granted AND objsubid = 1
                               AND classid::bigint = (CAST(:owner AS bigint) >> 32)
                               AND objid::bigint = (CAST(:owner AS bigint) & 4294967295))
                           AND objsubid = 1
                           AND classid::bigint = (CAST(:gateway AS bigint) >> 32)
                           AND objid::bigint = (CAST(:gateway AS bigint) & 4294967295))"""),
                    {"owner": runtime.owner_key, "gateway": gateway_key},
                ), "successful local cleanup does not stand in for loss of the server lock pair"
    finally:
        if connection is not None and not connection.closed:
            await discard(connection)
            await close(connection)
        if connection is not None:
            observer.stop()


async def test_runtime_ends_scheduling_without_stopping_uncertain_worker(
    worker_settings, db_nullpool_engine, db_schema, monkeypatch, owner_probe, controlled_worker
):
    from daimon.adapters.discord import __main__ as entry

    gateway_key = await private_gateway_key(db_nullpool_engine, db_schema, monkeypatch)
    monkeypatch.setattr(
        runtime_module, "GatewayLease", partial(runtime_module.GatewayLease, lock_key=gateway_key)
    )
    phases = []
    exit_process = MagicMock()
    deadline = MagicMock()
    schedule_exit = MagicMock(return_value=deadline)
    monkeypatch.setattr(entry, "os", SimpleNamespace(_exit=exit_process))
    monkeypatch.setattr(
        entry,
        "asyncio",
        SimpleNamespace(
            **(
                vars(asyncio)
                | {"get_running_loop": lambda: SimpleNamespace(call_later=schedule_exit)}
            )
        ),
    )
    observer = None
    before_entry_retirement = []
    retire = entry._retire_signed
    disposed = []
    dispose = AsyncEngine.dispose

    def record_retirement(bot):
        before_entry_retirement.append(bot.runtime.signed_observer._retired())
        retire(bot)

    async def record_disposal(engine, *args, **kwargs):
        disposed.append((engine, observer._loop, observer._timer))
        return await dispose(engine, *args, **kwargs)

    monkeypatch.setattr(entry, "_retire_signed", record_retirement)
    monkeypatch.setattr(AsyncEngine, "dispose", record_disposal)
    try:
        async with runtime_module.build_runtime(worker_settings) as runtime:
            lease, observer = runtime.gateway_lease, runtime.signed_observer
            assert lease is not None and isinstance(observer, SignedGateway)
            await asyncio.wait_for(lease.acquire(runtime.ownership_lost), 5)
            bot = make_bot(runtime)
            observer.start(state=bot._signed_state)
            assert observer._inbox.started and observer._timer is not None, "teardown starts live"
            cleanup = []
            deps = runtime.turn_deps

            def watch_provider(provider, label):
                close = type(provider).aclose

                async def observed(actual, *args, **kwargs):
                    if actual is provider:
                        cleanup.append((label, observer._loop, observer._timer))
                    return await close(actual, *args, **kwargs)

                monkeypatch.setattr(type(provider), "aclose", observed)

            watch_provider(deps.context_providers, "context")
            watch_provider(deps.provider_clients, "clients")
            ordinary_engine = runtime.sessionmaker.kw["bind"]
            original_scalar = AsyncConnection.scalar

            async def no_restoration(connection, statement, params=None, **kwargs):
                if params and "acquired" in params:
                    phases.append("lease refused")
                    return False
                return await original_scalar(connection, statement, params, **kwargs)

            async def drain():
                assert observer._retired(), "permanent loss retired before hard-exit drain entry"
                assert not observer.stopped and not observer._inbox.stopped
                phases.append("drain")

            original_discard = observer.ownership_discarding

            def record_discard():
                phases.append("discard")
                original_discard()

            monkeypatch.setattr(AsyncConnection, "scalar", no_restoration)
            monkeypatch.setattr(bot, "_drain_and_close", drain)
            monkeypatch.setattr(observer, "ownership_discarding", record_discard)
            watcher = asyncio.create_task(entry.drain_on_owner_loss(bot))
            try:
                await _terminate_owner(db_nullpool_engine, runtime.owner_key)
                (await owner_probe()).set()
                await asyncio.wait_for(watcher, 5)
            finally:
                if not watcher.done():
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
            assert phases == ["discard", "lease refused", "drain"]
            schedule_exit.assert_called_once_with(entry.OWNER_HARD_EXIT_S, exit_process, 1)
            deadline.cancel.assert_called_once()
            exit_process.assert_called_once_with(1)
            assert lease._connection() is None, "no owner connection is available at teardown"
            assert observer._verified_owner_key is None, (
                "the failed revalidation cannot restore ownership"
            )
            assert observer._loop is not None, "runtime has not yet detached scheduling"
        assert observer._loop is None and observer._timer is None
        assert not observer.stopped and not observer._inbox.stopped
        observer._worker.stop.assert_not_called()
        assert before_entry_retirement == [True], (
            "the owner guard retired before the independently scheduled entrypoint ran"
        )
        assert cleanup == [("context", None, None), ("clients", None, None)]
        assert len(disposed) >= 2
        assert disposed[-1] == (ordinary_engine, None, None)
        assert all(loop is None and timer is None for _, loop, timer in disposed[-2:])
    finally:
        if observer is not None:
            observer.stop()


async def test_connection_loss_cannot_reclaim_live_pending_message(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
) -> None:
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    lost = asyncio.Event()
    async with factory() as session:
        tenant = await make_tenant(session)
        await session.commit()
    async with hold_worker_owner(db_nullpool_engine, owner_key=owner_key, ownership_lost=lost):
        async with factory() as session:
            assert await claim_message(
                session, tenant_id=tenant.id, channel_id="1", message_id="2", owner_key=owner_key
            )
            await session.commit()
        await _terminate_owner(db_nullpool_engine, owner_key)
        async with factory() as session:
            assert not await claim_message(
                session,
                tenant_id=tenant.id,
                channel_id="1",
                message_id="2",
                owner_key=owner_key + 1,
            )
            await session.rollback()
        (await owner_probe()).set()
        await owner_probe()
        await _assert_owner_lock(db_nullpool_engine, owner_key)
        assert not lost.is_set()


async def test_connection_loss_cannot_recover_live_card(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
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
    async with hold_worker_owner(db_nullpool_engine, owner_key=owner_key, ownership_lost=lost):
        await _terminate_owner(db_nullpool_engine, owner_key)
        async with factory() as session:
            assert await lock_orphaned_turn(session, row=row) is None
            await session.rollback()
        (await owner_probe()).set()
        await owner_probe()
        await _assert_owner_lock(db_nullpool_engine, owner_key)
        assert not lost.is_set()


@pytest.fixture
def owner_probe(monkeypatch, db_clean):
    wait = controlled_waits(monkeypatch, runtime_module)

    async def next_wait(delay=runtime_module.OWNER_PROBE_INTERVAL_S):
        return await wait(delay)

    return next_wait


async def _terminate_owner(engine, owner_key):
    async with engine.connect() as control:
        assert await control.scalar(
            text("""SELECT pg_terminate_backend(pid, 2000) FROM pg_locks
                 WHERE locktype = 'advisory' AND granted
                   AND classid::bigint = (CAST(:key AS bigint) >> 32)
                   AND objid::bigint = (CAST(:key AS bigint) & 4294967295)
                   AND objsubid = 1 AND database =
                       (SELECT oid FROM pg_database WHERE datname = current_database())"""),
            {"key": owner_key},
        ), "the actual owner backend has shut down"


@pytest.mark.parametrize(
    "observer_error, production",
    [(None, False), (RuntimeError, False), (asyncio.CancelledError, False), (None, True)],
    ids=["record", "raised", "cancelled", "production"],
)
async def test_owner_observation_follows_probe_discard_and_verified_restore(
    db_nullpool_engine,
    owner_key,
    owner_probe,
    monkeypatch,
    observer_error,
    production,
    controlled_worker,
):
    engine = db_nullpool_engine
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
    observer = (
        SignedGateway(WorkerConfig("", (), False, owner_key), clock=Clock())
        if production
        else SignedObservationHandle(sink=Sink())
    )
    reports = []
    if production:
        original_offer = observer._offer

        def observe(kind, guild, tenant, payload):
            if kind == "report":
                reports.append((payload.verified_owner_key, stages[-1]))
            else:
                stages.append(kind)
            original_offer(kind, guild, tenant, payload)

        monkeypatch.setattr(observer, "_offer", observe)
    async with hold_worker_owner(
        engine,
        owner_key=owner_key,
        ownership_lost=lost,
        gateway_lock_key=owner_key + (1 << 30),
        signed_observer=observer,
    ) as lease:
        await asyncio.wait_for(lease.acquire(lost), 5)
        if production:
            observer.start(
                state=lambda: GatewayState(frozenset(), True, None, False, True, False, 0)
            )
        await _terminate_owner(engine, owner_key)
        (await owner_probe()).set()
        if production:
            await owner_probe()  # a new probe is armed only after verified recovery
        else:
            await asyncio.wait_for(recovered.wait(), timeout=3)
        assert not lost.is_set(), "observer failure does not stop the owner"
    assert stages == [
        "ownership_restored",
        "ownership_probe_failed",
        "ownership_discarding",
        "verified",
        "ownership_restored",
        "ownership_discarding",
    ] + (["stop"] if production else []), (
        "owner notices follow the actual recovery and cleanup boundaries"
    )
    if production:
        assert reports == [
            (owner_key, "ownership_restored"),
            (None, "ownership_probe_failed"),
            (None, "ownership_discarding"),
            (owner_key, "ownership_restored"),
            (None, "ownership_discarding"),
        ], "active reports carry ownership evidence from the verified callback sequence"
    else:
        assert observer.issued == 5 and observer.lost_through == (5 if observer_error else 0)


async def test_owner_retries_reconnect_error_but_stops_on_lease_mismatch(
    db_nullpool_engine, owner_key, owner_probe, monkeypatch
):
    engine = db_nullpool_engine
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
        gateway_lock_key=owner_key + (1 << 30),
        signed_observer=observer,
    ) as lease:
        await lease.acquire(lost)
        await _terminate_owner(engine, owner_key)
        (await owner_probe()).set()
        (await owner_probe(1)).set()
        (await owner_probe(1)).set()
        await asyncio.wait_for(lost.wait(), timeout=3)
    assert verification_attempts == ["verify", "verify", "verify"], "mismatch ends verification"
    assert observer.issued == 3, "there is no restoration after a mismatch"
