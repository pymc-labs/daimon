"""A lost owner connection fails stop; recovery waits out its live turns."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from pathlib import Path
from secrets import randbits
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
import structlog
from asyncpg import CannotConnectNowError  # pyright: ignore[reportMissingTypeStubs]
from daimon.adapters.discord import runtime as runtime_module
from daimon.adapters.discord.runtime import hold_worker_owner
from daimon.core import db
from daimon.core.config import McpSettings, Settings
from daimon.core.process_owner import HardExit, OwnerHeartbeat
from daimon.core.stores.discord_message_admissions import claim_message
from daimon.core.stores.thread_sessions import (
    list_orphaned_turns,
    lock_orphaned_turn,
    mark_turn_active,
)
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.testing.builders import new_thread_session
from daimon.testing.db import build_test_engine, statements, wipe_schema
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, async_sessionmaker

from .harness import make_bot
from .shared_fakes import controlled_waits


@pytest.fixture
async def owner_key(db_clean: None, db_engine: AsyncEngine, db_schema: str) -> AsyncIterator[int]:
    """Advisory locks are database-wide, even with separate xdist schemas."""
    yield randbits(30)
    await wipe_schema(db_engine, db_schema)


async def test_owner_role_survives_short_idle_timeout(
    db_nullpool_engine: AsyncEngine, owner_key: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(
        db._ROLE_TIMEOUTS["advisory_lock"], "idle_in_transaction_session_timeout", "20"
    )
    owner_engine = db.build_engine(
        db_nullpool_engine.url.render_as_string(hide_password=False),
        role="advisory_lock",
        apply_role_timeouts=True,
    )
    # The worker heartbeat table belongs to this test's schema.
    from sqlalchemy import event

    async with db_nullpool_engine.connect() as control:
        schema = await control.scalar(text("SELECT current_schema()"))
        assert schema is not None

    @event.listens_for(owner_engine.sync_engine, "connect")
    def set_schema(connection, _record):
        connection.run_async(
            lambda driver: driver.execute(
                "SELECT set_config('search_path', $1, false)", f"{schema},public"
            )
        )

    lost = asyncio.Event()
    try:
        async with hold_worker_owner(
            owner_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
        ):
            async with db_nullpool_engine.connect() as control:
                await control.execute(text("SELECT pg_sleep(0.06)"))
            await _assert_owner_lock(db_nullpool_engine, owner_key)
            assert not lost.is_set()
    finally:
        await owner_engine.dispose()


async def test_a_first_start_may_take_longer_than_a_heartbeat(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, owner_key: int
) -> None:
    """On a busy machine the first connection alone can take longer than a heartbeat may."""
    async with AsyncExitStack() as stack:
        with monkeypatch.context() as heartbeat:
            heartbeat.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", 0)
            owner = hold_worker_owner(
                db_nullpool_engine,
                owner_key=owner_key,
                ownership_lost=asyncio.Event(),
                hard_exit=HardExit(),
                probe_interval_s=3600,  # no heartbeat runs in this test
            )
            try:
                await stack.enter_async_context(owner)
            except TimeoutError:
                pytest.fail("Discord gave up its first start at the limit of a running heartbeat")
        await _assert_owner_lock(db_nullpool_engine, owner_key)


async def test_transient_owner_connection_loss_does_not_cancel_worker(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
) -> None:
    entered, stopped, ownership_lost = asyncio.Event(), asyncio.Event(), asyncio.Event()
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)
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
            hard_exit=HardExit(),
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
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)

    def connect() -> AsyncConnection:
        connection = db_nullpool_engine.connect()
        owner_connections.append(connection)
        return connection

    owner_engine.connect.side_effect = connect

    async def block_first_update(
        self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal updates
        if self in owner_connections and "UPDATE discord_worker_heartbeats" in str(statement):
            updates += 1
            if updates == 1:
                blocked.set()
                await release.wait()
        return await original_execute(self, statement, *args, **kwargs)

    async with hold_worker_owner(
        owner_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
        factory = async_sessionmaker(db_nullpool_engine)
        async with factory() as session:
            first_seen = await session.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        # Limit the stalled update to the known owner connection.
        monkeypatch.setattr(AsyncConnection, "execute", block_first_update)
        try:
            with monkeypatch.context() as heartbeat_limit:
                heartbeat_limit.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", 0.05)
                (await owner_probe()).set()
                await asyncio.wait_for(blocked.wait(), timeout=2)
            heartbeat = await owner_probe()
            assert updates == 2 and len(owner_connections) == 2, "the timed-out owner was replaced"
            heartbeat.set()
            await owner_probe()
            assert updates == 3, "the next heartbeat has committed"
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
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)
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
        owner_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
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
        with statements(db_nullpool_engine) as sent:
            retry.set()
            await asyncio.wait_for(lost.wait(), timeout=5)
        assert attempts == 3, "the first retry sees the expired heartbeat"
        assert not [sql for sql in sent if "pg_try_advisory_lock" in sql], "nor is its key taken"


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
                db_nullpool_engine,
                owner_key=owner_key,
                ownership_lost=asyncio.Event(),
                hard_exit=HardExit(),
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
    hard_exit = HardExit(exit_process, later=MagicMock())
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
    watcher = asyncio.create_task(drain_on_owner_loss(bot, hard_exit))
    owner_connection = db_nullpool_engine.connect()
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)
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
            hard_exit=hard_exit,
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
    def engine_factory(url, *, role, apply_role_timeouts, **pool_options):
        assert role in ("app", "advisory_lock")
        assert not apply_role_timeouts
        return build_test_engine(url, schema=db_schema, **pool_options)

    monkeypatch.setattr(runtime_module, "build_engine", engine_factory)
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


@pytest.mark.usefixtures("db_clean")
async def test_runtime_owner_leaves_the_turn_pool_capacity_available(worker_settings) -> None:
    async with runtime_module.build_runtime(worker_settings) as runtime:
        engine = runtime.sessionmaker.kw["bind"]
        # The context-provider warmup borrows a turn-pool connection at startup;
        # stop it so only a misplaced owner connection could still be checked out.
        await runtime.turn_deps.context_providers.aclose()
        assert engine.pool.checkedout() == 0, "the owner connection must not consume a turn slot"
        async with runtime.sessionmaker() as session:
            assert await owner_is_alive(session, runtime.owner_key)


@pytest.mark.parametrize(
    ("last_seen", "alive"),
    [
        ("clock_timestamp()", True),
        ("clock_timestamp() - interval '120 seconds'", True),
        ("clock_timestamp() - interval '181 seconds'", False),
        ("NULL", False),
    ],
)
async def test_a_registered_message_worker_is_alive_inside_its_grace(
    db_nullpool_engine: AsyncEngine, owner_key: int, last_seen: str, alive: bool
) -> None:
    async with async_sessionmaker(db_nullpool_engine)() as session:
        assert not await owner_is_alive(session, owner_key)
        await session.execute(
            text(
                "INSERT INTO message_workers (owner_key, platform, mode, last_seen_at) "
                f"VALUES (:key, 'teams', 'reader', {last_seen})"
            ),
            {"key": owner_key},
        )
        assert await owner_is_alive(session, owner_key) is alive


@pytest.mark.parametrize("fault", [None, "unlock", "commit", "close"])
async def test_owner_teardown_frees_the_owner_key_even_when_a_step_fails(
    db_nullpool_engine, owner_key, owner_probe, monkeypatch, fault
):
    connection = None
    unlocking = False
    execute, commit, close = (
        AsyncConnection.execute,
        AsyncConnection.commit,
        AsyncConnection.close,
    )

    async def execute_owner(actual, statement, *args, **kwargs):
        nonlocal unlocking
        if actual is connection and "pg_advisory_unlock" in str(statement):
            unlocking = True
            if fault == "unlock":
                raise OSError("owner unlock failed")
        return await execute(actual, statement, *args, **kwargs)

    async def commit_owner(actual):
        if actual is connection and unlocking and fault == "commit":
            raise OSError("owner commit failed")
        await commit(actual)

    async def close_owner(actual):
        nonlocal fault
        if actual is connection and fault == "close":
            fault = None
            raise OSError("owner close failed")
        await close(actual)

    monkeypatch.setattr(AsyncConnection, "execute", execute_owner)
    monkeypatch.setattr(AsyncConnection, "commit", commit_owner)
    monkeypatch.setattr(AsyncConnection, "close", close_owner)
    lost = asyncio.Event()
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ) as lease:
        await owner_probe()
        await _assert_owner_lock(db_nullpool_engine, owner_key)
        connection = lease._line.usable
        assert connection is not None, "teardown acts on the actual owner backend"
    assert unlocking and connection.closed, "teardown reached the unlock and let the backend go"
    assert not lost.is_set(), "a failed teardown step is not a lost owner"
    async with db_nullpool_engine.connect() as control:
        assert await control.scalar(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": owner_key}
        ), "a successor can take the owner key at once"


async def test_a_lease_lost_on_reconnect_drains_closes_the_client_and_exits(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process took the gateway while this one had no database: it drains, closes its
    Discord client and ends with status 1."""
    from daimon.adapters.discord import __main__ as entry

    engine, gateway_key = db_nullpool_engine, owner_key + (1 << 30)
    settings = MagicMock()
    settings.mcp = McpSettings()
    settings.discord.max_concurrent_turns_per_tenant = 3
    settings.discord.thread_open_notice_after_s = 3.0
    bot = make_bot(
        discord_runtime(
            settings=settings,
            anthropic=AsyncMock(),
            sessionmaker=async_sessionmaker(engine),
            owner_key=owner_key,
        )
    )
    exits = []
    limits: list[float] = []

    def exit_process(status: int) -> None:
        exits.append((status, bot.draining, bot.is_closed()))

    def later(after_s: float, _: object) -> None:
        assert not bot.draining, "the limit counts from the loss, not from the drain's end"
        limits.append(after_s)

    hard_exit = HardExit(exit_process, later=later)
    lost = bot.runtime.ownership_lost
    async with hold_worker_owner(
        engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=hard_exit,
        gateway_lock_key=gateway_key,
    ) as lease:
        await asyncio.wait_for(lease.acquire(lost), 5)
        watcher = asyncio.create_task(entry.drain_on_owner_loss(bot, hard_exit))
        try:
            await _terminate_owner(engine, owner_key)
            async with engine.connect() as thief:
                assert await thief.scalar(
                    text("SELECT pg_try_advisory_lock(:key)"), {"key": gateway_key}
                ), "another process takes the gateway"
                await thief.commit()
                assert not bot.draining and not bot.is_closed()
                (await owner_probe()).set()
                await asyncio.wait_for(watcher, 5)
        finally:
            if not watcher.done():
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
    assert exits == [(1, True, True)], "status 1, once, after the drain closed the client"
    assert limits == [100]


@pytest.mark.parametrize("reconnects", [False, True])
async def test_a_loss_is_told_and_limited_before_anything_else(
    db_nullpool_engine: AsyncEngine, worker_settings, owner_probe, reconnects: bool
) -> None:
    """Nobody listens for it here, as while the process starts or its runtime closes. Its log is
    broken: the reader of it can be what ended first."""
    steps: list[object] = []

    def broken(_logger: object, _method: str, line: dict[str, object]) -> str:
        steps.append(line["event"])
        raise BrokenPipeError

    def later(after_s: float, _: object) -> None:
        steps.append((after_s, lost.is_set()))

    hard_exit = HardExit(pytest.fail, limit_s=200, later=later)
    processors = structlog.get_config()["processors"]  # a bound logger holds this very list
    was = processors.copy()
    async with runtime_module.build_runtime(worker_settings, hard_exit=hard_exit) as runtime:
        await runtime.turn_deps.context_providers.aclose()
        lost = runtime.ownership_lost
        guard = next(t for t in asyncio.all_tasks() if t.get_name() == "discord.worker_owner_guard")
        for sql in _aged(181).values():
            await _write(db_nullpool_engine, sql, runtime.owner_key)
        if reconnects:  # its tries are logged first
            await _terminate_owner(db_nullpool_engine, runtime.owner_key)
        else:
            processors[:] = [broken]
        try:
            (await owner_probe()).set()
            async with hang_limit("the loss"):
                await lost.wait()
                await asyncio.wait({guard})
        finally:
            processors[:] = was
        assert guard.exception() is None
    told = [] if reconnects else ["process_owner.stop_began", "discord.worker_owner_lost"]
    assert steps == [(100, True), *told], "its own 100 s, and before the log"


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
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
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
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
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


async def test_owner_retries_reconnect_error_but_stops_on_lease_mismatch(
    db_nullpool_engine, owner_key, owner_probe, monkeypatch
):
    engine = db_nullpool_engine
    lost = asyncio.Event()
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
        hard_exit=HardExit(),
        gateway_lock_key=owner_key + (1 << 30),
    ) as lease:
        await lease.acquire(lost)
        await _terminate_owner(engine, owner_key)
        (await owner_probe()).set()
        (await owner_probe(1)).set()
        (await owner_probe(1)).set()
        await asyncio.wait_for(lost.wait(), timeout=3)
    assert verification_attempts == ["verify", "verify", "verify"], "mismatch ends verification"


class _Clock:
    """A process clock that only a test moves."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


async def _beats(engine: AsyncEngine, owner_key: int) -> tuple[datetime | None, datetime | None]:
    """When each of the two tables last saw the process; None where it has no time."""
    async with engine.connect() as control:
        return (
            await control.scalar(
                text("SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            ),
            await control.scalar(
                text("SELECT last_seen_at FROM message_workers WHERE owner_key = :key"),
                {"key": owner_key},
            ),
        )


async def _write(engine: AsyncEngine, sql: str, owner_key: int) -> None:
    async with engine.begin() as control:
        await control.execute(text(sql), {"key": owner_key})


def _aged(seconds: int) -> dict[str, str]:
    """Statements that make each table's last beat that old."""
    return {
        table: f"UPDATE {table} SET {column} = clock_timestamp() - interval '{seconds} seconds' "
        "WHERE owner_key = :key"
        for table, column in (
            ("discord_worker_heartbeats", "seen_at"),
            ("message_workers", "last_seen_at"),
        )
    }


@pytest.mark.parametrize("mode", ["reader", "writer"])
async def test_a_process_registers_and_is_confirmed_before_it_serves(
    db_nullpool_engine: AsyncEngine, owner_key: int, mode: Any
) -> None:
    clock, heartbeat = _Clock(), OwnerHeartbeat()
    assert heartbeat.confirmed_at is None
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=asyncio.Event(),
        hard_exit=HardExit(),
        mode=mode,
        heartbeat=heartbeat,
        clock=clock,
        probe_interval_s=3600,
    ):
        assert heartbeat.confirmed_at == 1000.0
        seen, registered = await _beats(db_nullpool_engine, owner_key)
        assert seen is not None and registered is not None
        async with db_nullpool_engine.connect() as control:
            found = await control.execute(
                text("SELECT platform, mode FROM message_workers WHERE owner_key = :key"),
                {"key": owner_key},
            )
            assert found.all() == [("discord", mode)]


async def test_a_process_does_not_start_on_a_key_that_was_used(
    db_nullpool_engine: AsyncEngine, owner_key: int
) -> None:
    await _write(
        db_nullpool_engine,
        "INSERT INTO message_workers (owner_key, platform, mode) VALUES (:key, 'discord', 'writer')",
        owner_key,
    )
    owner = hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=asyncio.Event(),
        hard_exit=HardExit(),
    )
    with pytest.raises(RuntimeError, match="already registered"):
        await owner.__aenter__()
    assert await _beats(db_nullpool_engine, owner_key) == (None, None)


async def test_a_beat_counts_from_before_it_was_sent(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, heartbeat = _Clock(), OwnerHeartbeat()
    execute = AsyncConnection.execute

    async def slow(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if "UPDATE discord_worker_heartbeats" in str(statement):
            clock.now += 3
        return await execute(self, statement, *args, **kwargs)

    monkeypatch.setattr(AsyncConnection, "execute", slow)
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=asyncio.Event(),
        hard_exit=HardExit(),
        heartbeat=heartbeat,
        clock=clock,
    ):
        before = await _beats(db_nullpool_engine, owner_key)
        clock.now = 1005.0
        (await owner_probe()).set()
        await owner_probe()
        after = await _beats(db_nullpool_engine, owner_key)
        assert heartbeat.confirmed_at == 1005.0
        for earlier, later in zip(before, after, strict=True):
            assert earlier is not None and later is not None and later > earlier


@pytest.mark.parametrize("autocommit", [False, True], ids=["transactions", "autocommit"])
@pytest.mark.parametrize("table", ["discord_worker_heartbeats", "message_workers"])
@pytest.mark.parametrize("how", ["deleted", "aged"])
async def test_a_process_with_half_a_heartbeat_stops_for_good(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
    autocommit: bool,
    table: str,
    how: str,
) -> None:
    engine, lost, heartbeat = db_nullpool_engine, asyncio.Event(), OwnerHeartbeat()
    if autocommit:
        engine = engine.execution_options(isolation_level="AUTOCOMMIT")
    async with hold_worker_owner(
        engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit(), heartbeat=heartbeat
    ):
        spoil = f"DELETE FROM {table} WHERE owner_key = :key" if how == "deleted" else None
        await _write(db_nullpool_engine, spoil or _aged(181)[table], owner_key)
        before = await _beats(db_nullpool_engine, owner_key)
        with statements(db_nullpool_engine) as sent:
            (await owner_probe()).set()
            async with hang_limit("the loss"):
                await lost.wait()
        assert heartbeat.lost.is_set()
        assert await _beats(db_nullpool_engine, owner_key) == before, "neither beat was refreshed"
        assert not [sql for sql in sent if "pg_try_advisory_lock" in sql], "no reconnect"


@pytest.mark.parametrize("table", ["discord_worker_heartbeats", "message_workers"])
async def test_a_process_whose_beat_ran_out_while_it_was_away_never_retakes_its_key(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, table: str
) -> None:
    lost = asyncio.Event()
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
        await _terminate_owner(db_nullpool_engine, owner_key)
        await _write(db_nullpool_engine, _aged(181)[table], owner_key)
        before = await _beats(db_nullpool_engine, owner_key)
        with statements(db_nullpool_engine) as sent:
            (await owner_probe()).set()
            async with hang_limit("the loss"):
                await lost.wait()
        assert not [sql for sql in sent if "pg_try_advisory_lock" in sql]
        assert await _beats(db_nullpool_engine, owner_key) == before


async def test_a_process_away_for_less_than_the_grace_goes_on(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe
) -> None:
    lost, heartbeat, clock = asyncio.Event(), OwnerHeartbeat(), _Clock()
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        heartbeat=heartbeat,
        clock=clock,
    ):
        await _terminate_owner(db_nullpool_engine, owner_key)
        for sql in _aged(141).values():
            await _write(db_nullpool_engine, sql, owner_key)
        clock.now += 141
        (await owner_probe()).set()
        await owner_probe()
        assert not lost.is_set()
        assert heartbeat.confirmed_at == 1141.0
        await _assert_owner_lock(db_nullpool_engine, owner_key)


async def test_a_beat_that_runs_out_while_the_key_is_retaken_is_refused(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Others may judge this process dead right before it has its lock again."""
    lost, judged = asyncio.Event(), []
    scalar = AsyncConnection.scalar

    async def run_out_first(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any):
        if "pg_try_advisory_lock" in str(statement) and not judged:
            for sql in _aged(181).values():
                await _write(db_nullpool_engine, sql, owner_key)
            async with async_sessionmaker(db_nullpool_engine)() as session:
                judged.append(await owner_is_alive(session, owner_key))
        return await scalar(self, statement, *args, **kwargs)

    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ):
        await _terminate_owner(db_nullpool_engine, owner_key)
        monkeypatch.setattr(AsyncConnection, "scalar", run_out_first)
        (await owner_probe()).set()
        async with hang_limit("the loss"):
            await lost.wait()
        assert judged == [False]
        async with async_sessionmaker(db_nullpool_engine)() as session:
            assert not await owner_is_alive(session, owner_key), "it is not alive again either"


@pytest.mark.parametrize("connected", [True, False])
async def test_a_process_silent_by_its_own_clock_does_not_even_ask(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, connected: bool
) -> None:
    lost, clock = asyncio.Event(), _Clock()
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        clock=clock,
    ):
        if not connected:
            await _terminate_owner(db_nullpool_engine, owner_key)
        before = await _beats(db_nullpool_engine, owner_key)
        clock.now += 180
        with statements(db_nullpool_engine) as sent:
            (await owner_probe()).set()
            async with hang_limit("the loss"):
                await lost.wait()
        assert not [sql for sql in sent if "heartbeats" in sql or "advisory_lock" in sql]
        assert await _beats(db_nullpool_engine, owner_key) == before


async def test_a_loss_noticed_elsewhere_ends_the_beats(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe
) -> None:
    lost, heartbeat = asyncio.Event(), OwnerHeartbeat()
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        heartbeat=heartbeat,
    ):
        before = await _beats(db_nullpool_engine, owner_key)
        heartbeat.lost.set()
        (await owner_probe()).set()
        async with hang_limit("the loss"):
            await lost.wait()
        assert await _beats(db_nullpool_engine, owner_key) == before


async def test_a_clean_stop_is_recorded_before_the_key_is_free(
    db_nullpool_engine: AsyncEngine, owner_key: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    at_unlock: list[tuple[datetime | None, datetime | None]] = []
    execute = AsyncConnection.execute

    async def look(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if "pg_advisory_unlock" in str(statement):
            at_unlock.append(await _beats(db_nullpool_engine, owner_key))
            await _assert_owner_lock(db_nullpool_engine, owner_key)
        return await execute(self, statement, *args, **kwargs)

    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=asyncio.Event(),
        hard_exit=HardExit(),
        mode="writer",
    ):
        monkeypatch.setattr(AsyncConnection, "execute", look)
    assert at_unlock == [(None, None)]
    async with db_nullpool_engine.connect() as control:
        mode = await control.scalar(
            text("SELECT mode FROM message_workers WHERE owner_key = :key"), {"key": owner_key}
        )
    assert mode == "writer", "the registration outlives the process"


async def test_nothing_waits_for_the_pause_between_two_reconnects(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe
) -> None:
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)
    owner_engine.connect.side_effect = db_nullpool_engine.connect
    lost = asyncio.Event()
    owner = hold_worker_owner(
        owner_engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        gateway_lock_key=owner_key + (1 << 30),
    )
    lease = await owner.__aenter__()
    async with hang_limit("the gateway lease"):
        await lease.acquire(lost)
    await _terminate_owner(db_nullpool_engine, owner_key)
    owner_engine.connect.side_effect = ConnectionRefusedError("database away")
    (await owner_probe()).set()
    await owner_probe(1)  # the guard now waits, and its pause never ends by itself
    async with asyncio.timeout(4):  # sleep-ok: below the five seconds each would give up after
        await lease.release()
        await owner.__aexit__(None, None, None)
    assert not lost.is_set()


async def test_a_failed_lease_statement_does_not_cost_the_next_heartbeat(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe
) -> None:
    lost = asyncio.Event()
    async with hold_worker_owner(
        db_nullpool_engine, owner_key=owner_key, ownership_lost=lost, hard_exit=HardExit()
    ) as lease:
        connection = lease._line.usable
        assert connection is not None
        with pytest.raises(SQLAlchemyError):
            await connection.execute(text("SELECT 1 / 0"))  # and no rollback
        before = await _beats(db_nullpool_engine, owner_key)
        (await owner_probe()).set()
        await owner_probe()
        after = await _beats(db_nullpool_engine, owner_key)
        assert before[1] is not None and after[1] is not None and after[1] > before[1]
        assert lease._line.usable is connection, "the same connection went on"


@pytest.mark.parametrize(("silent_s", "tries_s"), [(0, 40), (10, 30), (35, 5), (39, 5), (141, 5)])
def test_the_time_for_tries_counts_from_the_last_beat(silent_s: float, tries_s: float) -> None:
    """Five seconds of pause, five for the beat and thirty for tries: a late start or a late
    beat does not add to them, and one try is always left."""
    assert runtime_module.time_for_tries(silent_s, 5.0) == tries_s


async def test_the_first_beat_after_a_slow_start_is_not_late_too(
    db_nullpool_engine: AsyncEngine, owner_key: int, owner_probe, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock, heartbeat = _Clock(), OwnerHeartbeat()
    execute = AsyncConnection.execute

    async def slow(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if "INSERT INTO discord_worker_heartbeats" in str(statement):
            clock.now += 20
        return await execute(self, statement, *args, **kwargs)

    monkeypatch.setattr(AsyncConnection, "execute", slow)
    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=asyncio.Event(),
        hard_exit=HardExit(),
        heartbeat=heartbeat,
        clock=clock,
    ):
        assert heartbeat.confirmed_at == 1000.0
        (await owner_probe(0)).set()
        await owner_probe()
        assert heartbeat.confirmed_at == 1020.0


@pytest.mark.parametrize("away", [True, False], ids=["reconnecting", "beating"])
@pytest.mark.parametrize("how", ["noticed elsewhere", "by its clock"])
async def test_a_loss_during_a_statement_is_seen_right_after_it(
    db_nullpool_engine: AsyncEngine,
    owner_key: int,
    owner_probe,
    monkeypatch: pytest.MonkeyPatch,
    away: bool,
    how: str,
) -> None:
    """The lock is not taken again, and the beat does not count."""
    lost, heartbeat, clock = asyncio.Event(), OwnerHeartbeat(), _Clock()
    asked = "SELECT EXISTS" if away else "UPDATE discord_worker_heartbeats"
    real = {name: getattr(AsyncConnection, name) for name in ("scalar", "execute")}

    def patched(name: str) -> Any:
        async def run(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any) -> Any:
            if asked in str(statement):
                if how == "by its clock":
                    clock.now += 180
                else:
                    heartbeat.lost.set()
            return await real[name](self, statement, *args, **kwargs)

        return run

    async with hold_worker_owner(
        db_nullpool_engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        heartbeat=heartbeat,
        clock=clock,
    ):
        if away:
            await _terminate_owner(db_nullpool_engine, owner_key)
        for name in real:
            monkeypatch.setattr(AsyncConnection, name, patched(name))
        with statements(db_nullpool_engine) as sent:
            (await owner_probe()).set()
            async with hang_limit("the loss"):
                await lost.wait()
        assert heartbeat.confirmed_at == 1000.0 and heartbeat.lost.is_set()
        assert [sql for sql in sent if asked in sql], "it did ask"
        assert not [sql for sql in sent if "pg_try_advisory_lock" in sql]


async def test_a_cancel_during_the_owners_teardown_reaches_its_caller(
    db_nullpool_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, owner_key: int
) -> None:
    """The teardown waits for a reconnect that is slow to end, and a second stop comes then."""
    ending, let_go = asyncio.Event(), asyncio.Event()
    owner_engine = MagicMock(spec=AsyncEngine, sync_engine=db_nullpool_engine.sync_engine)
    owner_engine.connect.side_effect = db_nullpool_engine.connect
    reconnecting, over = asyncio.Event(), asyncio.Event()

    async def reconnect() -> AsyncConnection:
        reconnecting.set()
        try:
            await asyncio.Event().wait()
        finally:
            ending.set()
            await let_go.wait()
        raise AssertionError("it is only ever cancelled")

    async def process() -> None:
        async with hold_worker_owner(
            owner_engine,
            owner_key=owner_key,
            ownership_lost=asyncio.Event(),
            hard_exit=HardExit(),
            probe_interval_s=0.01,
        ):
            owner_engine.connect.side_effect = reconnect
            await _terminate_owner(db_nullpool_engine, owner_key)
            await over.wait()

    running = asyncio.create_task(process())
    try:
        with monkeypatch.context() as teardown:
            async with hang_limit("the teardown"):
                await reconnecting.wait()
                teardown.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", 0.05)
                over.set()
                await ending.wait()
        running.cancel()
        await asyncio.sleep(0)
        let_go.set()
        async with hang_limit("the process to end"):
            await asyncio.wait({running})
    finally:
        let_go.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
    assert running.cancelled(), "the second stop was swallowed"
