"""The Discord gateway lease decides which overlapping process may connect."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from secrets import randbits
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import pytest
import structlog
from daimon.adapters.discord import runtime as runtime_module
from daimon.adapters.discord.__main__ import connect_gateway, start_when_leased
from daimon.adapters.discord.runtime import DiscordRuntime, hold_worker_owner
from daimon.core.audience_facts import RoomFacts
from daimon.core.config import McpSettings
from daimon.core.process_owner import HardExit, OwnerConnection
from daimon.core.stores import audience_facts as audience_store
from daimon.core.stores import discord_gateway_lease
from daimon.core.stores import workspace_members as members_store
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.discord_gateway_lease import GatewayLease
from daimon.core.stores.worker_ownership import OWNER_LOSS_GRACE_S
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import wipe_schema
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from discord.ext import commands
from sqlalchemy import event as sa_event
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
)

from .harness import make_bot
from .shared_fakes import controlled_waits


@pytest.fixture
async def lock_key(db_clean: None, db_engine: AsyncEngine, db_schema: str) -> AsyncIterator[int]:
    """Advisory locks are database-wide, even with separate xdist schemas."""
    yield randbits(30)
    await wipe_schema(db_engine, db_schema)


@pytest.fixture
def lease_poll(monkeypatch):
    wait = controlled_waits(monkeypatch, discord_gateway_lease)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(discord_gateway_lease, "time", SimpleNamespace(monotonic=lambda: clock.now))

    async def next_poll():
        return await wait(discord_gateway_lease.GATEWAY_POLL_INTERVAL_S)

    return next_poll, clock


@asynccontextmanager
async def _process(engine: AsyncEngine, lock_key: int, **kwargs: Any):
    """One Discord process's owner connection and gateway lease."""
    lost = asyncio.Event()
    owner_key = randbits(30)
    async with hold_worker_owner(
        engine,
        owner_key=owner_key,
        ownership_lost=lost,
        hard_exit=HardExit(),
        gateway_lock_key=lock_key,
        **kwargs,
    ) as lease:
        yield lease, lost


@asynccontextmanager
async def _standby(lease: GatewayLease) -> AsyncIterator[asyncio.Task[int]]:
    waiter = asyncio.create_task(lease.acquire(asyncio.Event()))
    try:
        yield waiter
    finally:
        if not waiter.done():
            waiter.cancel()
        await asyncio.wait_for(asyncio.gather(waiter, return_exceptions=True), 5)


async def _row(engine: AsyncEngine) -> Any:
    async with async_sessionmaker(engine)() as session:
        return (
            await session.execute(
                text("""SELECT holder_owner_key, released_at FROM discord_gateway_lease
                     WHERE id = 1""")
            )
        ).first()


async def _lock_granted(engine: AsyncEngine, lock_key: int) -> bool:
    async with async_sessionmaker(engine)() as session:
        return bool(
            await session.scalar(
                text("""SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
                     AND granted AND classid = 0 AND objid = :key AND objsubid = 1)"""),
                {"key": lock_key},
            )
        )


async def test_first_process_takes_the_lease_immediately(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    async with _process(db_nullpool_engine, lock_key) as (lease, _):
        waited_ms = await asyncio.wait_for(lease.acquire(asyncio.Event()), timeout=3)
        assert waited_ms == 0, "the uncontended acquisition needs no poll"
        assert lease.held
        row = await _row(db_nullpool_engine)
        assert row.holder_owner_key == lease.owner_key
        assert row.released_at is None
        await lease.release()
        row = await _row(db_nullpool_engine)
        assert row.holder_owner_key == lease.owner_key
        assert row.released_at is not None
        assert not lease.held


async def test_a_lease_taken_as_the_wait_is_cancelled_is_handed_back(
    db_nullpool_engine: AsyncEngine, lock_key: int
) -> None:
    """A stop that comes in that moment: nobody will connect on the lease."""
    async with _process(db_nullpool_engine, lock_key) as (lease, lost):

        def taken(_logger: object, _method: str, entry: Any) -> Any:
            if entry["event"] == "discord.gateway_lease_acquired":
                waiter.cancel()
            return entry

        processors = structlog.get_config()["processors"]
        processors.insert(0, taken)
        try:
            waiter = asyncio.create_task(lease.acquire(lost))
            async with hang_limit("the cancelled wait"):
                await asyncio.wait({waiter})
        finally:
            processors.remove(taken)
        assert waiter.cancelled() and not lease.held
        assert (await _row(db_nullpool_engine)).released_at is not None
        assert not await _lock_granted(db_nullpool_engine, lock_key)


async def test_second_process_waits_for_a_clean_release_then_goes_at_once(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    next_poll, clock = lease_poll
    async with (
        _process(db_nullpool_engine, lock_key) as (old, _),
        _process(db_nullpool_engine, lock_key) as (new, _),
    ):
        await asyncio.wait_for(old.acquire(asyncio.Event()), 3)
        async with _standby(new) as waiter:
            poll = await next_poll()
            assert not waiter.done(), "the standby must not connect while the old holder holds"
            assert not new.held

            await old.release()
            clock.now = 0.125
            poll.set()

            # A clean release allows takeover while the old owner connection is still alive.
            waited_ms = await asyncio.wait_for(waiter, timeout=2)
            assert waited_ms == 125, "one controlled pause elapsed before acquisition"
            assert new.held
            assert (await _row(db_nullpool_engine)).holder_owner_key == new.owner_key
            await new.release()


async def test_unclean_holder_loss_makes_the_successor_wait_for_liveness_to_expire(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    dead_key = randbits(30)
    next_poll, _ = lease_poll
    factory = async_sessionmaker(db_nullpool_engine)
    async with factory() as session:
        # The previous holder's connection died (its lock is gone) without a
        # release, but it may still be connected to Discord until it fails stop.
        await session.execute(
            text("""INSERT INTO discord_gateway_lease
                 (id, holder_owner_key, acquired_at, released_at)
                 VALUES (1, :key, clock_timestamp(), NULL)"""),
            {"key": dead_key},
        )
        await session.execute(
            text("""INSERT INTO discord_worker_heartbeats (owner_key, seen_at)
                 VALUES (:key, clock_timestamp())"""),
            {"key": dead_key},
        )
        await session.commit()
    try:
        async with _process(db_nullpool_engine, lock_key) as (new, _), _standby(new) as waiter:
            poll = await next_poll()
            assert not waiter.done(), "the lock is free but the old holder may still be connected"
            assert (await _row(db_nullpool_engine)).holder_owner_key == dead_key

            async with factory() as session:
                await session.execute(
                    text("""UPDATE discord_worker_heartbeats
                         SET seen_at = clock_timestamp() - (:age * interval '1 second')
                         WHERE owner_key = :key"""),
                    {"key": dead_key, "age": OWNER_LOSS_GRACE_S + 1},
                )
                await session.commit()
            poll.set()
            await asyncio.wait_for(waiter, timeout=3)
            assert new.held
            assert (await _row(db_nullpool_engine)).holder_owner_key == new.owner_key
    finally:
        async with factory() as session:
            await session.execute(
                text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": dead_key},
            )
            await session.commit()


async def test_cancelled_wait_leaves_the_lease_alone(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    dead_key = randbits(30)
    next_poll, _ = lease_poll
    factory = async_sessionmaker(db_nullpool_engine)
    async with factory() as session:
        await session.execute(
            text("""INSERT INTO discord_gateway_lease
                 (id, holder_owner_key, acquired_at, released_at)
                 VALUES (1, :key, clock_timestamp(), NULL)"""),
            {"key": dead_key},
        )
        await session.execute(
            text("""INSERT INTO discord_worker_heartbeats (owner_key, seen_at)
                 VALUES (:key, clock_timestamp())"""),
            {"key": dead_key},
        )
        await session.commit()
    try:
        async with _process(db_nullpool_engine, lock_key) as (new, _), _standby(new) as waiter:
            await next_poll()
            assert await _lock_granted(db_nullpool_engine, lock_key)
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
            assert not new.held
            assert not await _lock_granted(db_nullpool_engine, lock_key)
            assert (await _row(db_nullpool_engine)).holder_owner_key == dead_key
    finally:
        async with factory() as session:
            await session.execute(
                text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": dead_key},
            )
            await session.commit()


async def _kill_owner_backend(engine: AsyncEngine, owner_key: int) -> None:
    async with async_sessionmaker(engine)() as session:
        pid = await session.scalar(
            text("""SELECT pid FROM pg_locks
                 WHERE locktype = 'advisory' AND granted AND objsubid = 1
                   AND classid = 0 AND objid = :key"""),
            {"key": owner_key},
        )
        assert pid is not None
        assert await session.scalar(
            text("SELECT pg_terminate_backend(:pid, 2000)"), {"pid": pid}
        ), "the actual owner backend has shut down"
        await session.commit()
        assert not await session.scalar(
            text("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = :pid)"), {"pid": pid}
        ), "the old backend released its locks"


async def test_holder_keeps_the_lease_across_a_brief_connection_loss(
    db_nullpool_engine: AsyncEngine, lock_key: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    wait = controlled_waits(monkeypatch, runtime_module)
    async with _process(db_nullpool_engine, lock_key, probe_interval_s=0) as (lease, lost):
        await asyncio.wait_for(lease.acquire(asyncio.Event()), 3)
        await _kill_owner_backend(db_nullpool_engine, lease.owner_key)
        (await wait(0)).set()
        await wait(0)
        assert not lost.is_set()
        assert await _lock_granted(db_nullpool_engine, lock_key)
        await lease.release()


async def test_lease_taken_during_a_connection_loss_fails_the_old_holder_stop(
    db_nullpool_engine: AsyncEngine, lock_key: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    thief_acquired = asyncio.Event()
    wait = controlled_waits(monkeypatch, runtime_module)
    original_confirm = GatewayLease.confirm_after_reconnect

    async def confirm_after_thief(lease: GatewayLease, connection: AsyncConnection) -> bool:
        # Choose the loss/takeover interleaving before the real lease check.
        await thief_acquired.wait()
        return await original_confirm(lease, connection)

    monkeypatch.setattr(GatewayLease, "confirm_after_reconnect", confirm_after_thief)
    async with _process(db_nullpool_engine, lock_key, probe_interval_s=0) as (lease, lost):
        await asyncio.wait_for(lease.acquire(asyncio.Event()), 3)
        await _kill_owner_backend(db_nullpool_engine, lease.owner_key)
        async with db_nullpool_engine.connect() as thief:
            assert await thief.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": lock_key})
            await thief.commit()
            thief_acquired.set()
            (await wait(0)).set()
            await asyncio.wait_for(lost.wait(), timeout=5)


def _fake_lease(
    events: list[str],
    gate: asyncio.Event | None = None,
    *,
    entered: asyncio.Event | None = None,
) -> GatewayLease:
    lease = MagicMock(spec=GatewayLease)

    async def acquire(_lost: asyncio.Event) -> int:
        events.append("acquire_begin")
        if entered is not None:
            entered.set()
        if gate is not None:
            await gate.wait()
        events.append("acquired")
        return 0

    async def release() -> None:
        events.append("release")

    lease.acquire = acquire
    lease.release = AsyncMock(side_effect=release)
    return cast(GatewayLease, lease)


def _runtime(lease: GatewayLease) -> DiscordRuntime:
    settings = MagicMock()
    settings.mcp = McpSettings()
    settings.defaults_root = MagicMock()
    settings.discord.max_concurrent_turns_per_tenant = 3
    settings.discord.thread_open_notice_after_s = 3.0
    return discord_runtime(
        settings=settings,
        anthropic=AsyncMock(),
        sessionmaker=MagicMock(spec=async_sessionmaker),
        gateway_lease=lease,
    )


async def test_without_a_lease_to_take_the_bot_starts_at_once() -> None:
    bot = MagicMock()
    bot.runtime = dataclasses.replace(_runtime(_fake_lease([])), gateway_lease=None)
    started = asyncio.Event()

    async def connect(_token: str) -> None:
        assert started.is_set(), "a stop that comes from here on must drain"

    bot.start = AsyncMock(side_effect=connect)
    await start_when_leased(bot, "token", stop=asyncio.Event(), started=started)
    bot.start.assert_awaited_once_with("token")


@pytest.mark.parametrize("failure", [RuntimeError, asyncio.CancelledError])
async def test_a_failed_release_reaches_the_caller(failure: type[BaseException]) -> None:
    events: list[str] = []
    bot = _started_bot(events)
    bot.runtime.gateway_lease.release = AsyncMock(side_effect=failure("release failed"))
    with pytest.raises(failure):
        await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    bot.close.assert_awaited_once()


async def test_an_error_while_serving_ends_the_intake_before_anything_waits() -> None:
    events: list[str] = []
    bot = _started_bot(events)
    bot.start = AsyncMock(side_effect=RuntimeError("the gateway broke"))
    bot.is_closed = MagicMock(return_value=True)
    bot.stop_intake = MagicMock(side_effect=lambda: events.append("intake"))
    bot.close = AsyncMock(side_effect=lambda: events.append("close"))
    with pytest.raises(RuntimeError, match="the gateway broke"):
        await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    assert events == ["acquire_begin", "acquired", "intake", "close", "release"]


async def test_bot_does_not_start_before_the_lease_is_held() -> None:
    events: list[str] = []
    gate, entered = asyncio.Event(), asyncio.Event()
    bot = MagicMock()
    bot.runtime = _runtime(_fake_lease(events, gate, entered=entered))

    async def record_start(_token: str) -> None:
        events.append("start")

    bot.start = AsyncMock(side_effect=record_start)
    bot.is_closed = MagicMock(return_value=False)
    started = asyncio.Event()
    task = asyncio.create_task(
        start_when_leased(bot, "token", stop=asyncio.Event(), started=started)
    )
    try:
        await asyncio.wait_for(entered.wait(), 2)
        bot.start.assert_not_called()
        assert not started.is_set()
    finally:
        gate.set()
    await asyncio.wait_for(task, timeout=2)
    assert events == ["acquire_begin", "acquired", "start"]


async def test_stop_while_waiting_exits_without_starting_or_touching_the_lease() -> None:
    events: list[str] = []
    gate, entered = asyncio.Event(), asyncio.Event()
    bot = MagicMock()
    bot.runtime = _runtime(_fake_lease(events, gate, entered=entered))
    bot.start = AsyncMock()
    stop, started = asyncio.Event(), asyncio.Event()
    task = asyncio.create_task(start_when_leased(bot, "token", stop=stop, started=started))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        stop.set()
        await asyncio.wait_for(task, timeout=2)
    finally:
        gate.set()
    bot.start.assert_not_called()
    bot.runtime.gateway_lease.release.assert_not_called()  # pyright: ignore[reportAttributeAccessIssue,reportOptionalMemberAccess]
    assert not started.is_set()


def _started_bot(events: list[str], *, closes: bool = True) -> MagicMock:
    bot = MagicMock()
    bot.runtime = _runtime(_fake_lease(events))
    closed = False

    async def run(_token: str) -> None:
        nonlocal closed
        events.append("start")
        closed = closes
        events.append("start_returned")

    bot.start = AsyncMock(side_effect=run)
    bot.is_closed = MagicMock(side_effect=lambda: closed)
    bot.close = AsyncMock()
    return bot


async def test_lease_is_released_when_start_returns_after_a_clean_close() -> None:
    """In the main task, before the runtime tears down the owner connection."""
    events: list[str] = []
    bot = _started_bot(events)
    await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    assert events == ["acquire_begin", "acquired", "start", "start_returned", "release"]


async def test_lease_waits_for_an_in_progress_close_to_finish() -> None:
    """is_closed() is true once closing starts; start() may return before it ends."""
    events: list[str] = []
    bot = _started_bot(events)
    gate, entered = asyncio.Event(), asyncio.Event()

    async def close() -> None:
        entered.set()
        await gate.wait()
        events.append("closed")

    bot.close = AsyncMock(side_effect=close)
    task = asyncio.create_task(
        start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    )
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert "release" not in events
    finally:
        gate.set()
    await asyncio.wait_for(task, timeout=2)
    assert events[-2:] == ["closed", "release"]


async def test_failed_close_does_not_release_the_lease() -> None:
    events: list[str] = []
    bot = _started_bot(events)
    bot.close = AsyncMock(side_effect=OSError("close frame not sent"))
    await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    assert "release" not in events


async def test_drain_does_not_release_the_lease_itself() -> None:
    """The drain task racing the runtime teardown on the owner connection failed on staging."""
    events: list[str] = []
    bot = make_bot(_runtime(_fake_lease(events)))
    bot.close = AsyncMock(side_effect=lambda: events.append("close"))  # type: ignore[method-assign]
    await bot._drain_and_close()  # pyright: ignore[reportPrivateUsage]
    assert events == ["close"]


async def test_gateway_still_open_does_not_release_the_lease() -> None:
    events: list[str] = []
    bot = _started_bot(events, closes=False)
    await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    assert "release" not in events


async def test_ownership_loss_does_not_release_the_lease() -> None:
    events: list[str] = []
    bot = _started_bot(events)
    bot.runtime.ownership_lost.set()
    await start_when_leased(bot, "token", stop=asyncio.Event(), started=asyncio.Event())
    assert "release" not in events


def test_runtime_fields_include_the_lease() -> None:
    assert "gateway_lease" in {f.name for f in dataclasses.fields(DiscordRuntime)}


async def test_empty_lease_row_waits_for_an_unrecorded_live_owner(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    """A process from before the lease is connected without ever recording itself."""
    legacy_key = randbits(30)
    next_poll, _ = lease_poll
    factory = async_sessionmaker(db_nullpool_engine)
    async with factory() as session:
        await session.execute(
            text(
                "INSERT INTO discord_worker_heartbeats (owner_key, seen_at)"
                " VALUES (:key, clock_timestamp())"
            ),
            {"key": legacy_key},
        )
        await session.commit()
    try:
        async with _process(db_nullpool_engine, lock_key) as (new, _), _standby(new) as waiter:
            poll = await next_poll()
            assert not waiter.done(), "the legacy process is still connected"
            async with factory() as session:  # it exits gracefully: its row goes
                await session.execute(
                    text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                    {"key": legacy_key},
                )
                await session.commit()
            poll.set()
            await asyncio.wait_for(waiter, timeout=3)
            assert new.held
    finally:
        async with factory() as session:
            await session.execute(
                text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": legacy_key},
            )
            await session.commit()


async def test_recorded_lease_still_waits_for_a_live_pre_lease_owner(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    """After a rollback to pre-lease code, a cleanly released row is left behind."""
    legacy_key = randbits(30)
    next_poll, _ = lease_poll
    factory = async_sessionmaker(db_nullpool_engine)
    async with factory() as session:
        await session.execute(
            text("""INSERT INTO discord_gateway_lease
                 (id, holder_owner_key, acquired_at, released_at)
                 VALUES (1, :key, clock_timestamp(), clock_timestamp())"""),
            {"key": randbits(30)},
        )
        await session.execute(
            text(
                "INSERT INTO discord_worker_heartbeats (owner_key, seen_at)"
                " VALUES (:key, clock_timestamp())"
            ),
            {"key": legacy_key},
        )
        await session.commit()
    try:
        async with _process(db_nullpool_engine, lock_key) as (new, _):
            interrupted = RuntimeError("standby assertion interrupted")
            waiter = None
            try:
                with pytest.raises(RuntimeError) as caught:
                    async with _standby(new) as waiter:
                        await next_poll()
                        assert not waiter.done(), "the rolled-back process is still connected"
                        raise interrupted
                assert caught.value is interrupted
                assert waiter is not None and waiter.cancelled(), (
                    "exceptional standby exit cancels and joins its acquisition"
                )
            finally:
                if waiter is not None and not waiter.done():
                    waiter.cancel()
                    await asyncio.wait_for(asyncio.gather(waiter, return_exceptions=True), 5)
    finally:
        async with factory() as session:
            await session.execute(
                text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": legacy_key},
            )
            await session.commit()


async def test_own_unreleased_row_is_retaken_at_once(
    db_nullpool_engine: AsyncEngine, lock_key: int
) -> None:
    """A take that committed but lost its acknowledgement must not wait on itself."""
    async with _process(db_nullpool_engine, lock_key) as (lease, _):
        async with async_sessionmaker(db_nullpool_engine)() as session:
            await session.execute(
                text("""INSERT INTO discord_gateway_lease
                     (id, holder_owner_key, acquired_at, released_at)
                     VALUES (1, :key, clock_timestamp(), NULL)"""),
                {"key": lease.owner_key},
            )
            await session.commit()
        await asyncio.wait_for(lease.acquire(asyncio.Event()), timeout=2)
        assert lease.held


async def test_a_take_whose_answer_was_lost_does_not_hold_the_next_process_up(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The row names a process that lives but is not connected: two would wait for ever."""
    next_poll, _ = lease_poll
    next_beat = controlled_waits(monkeypatch, runtime_module)
    execute, commit = AsyncConnection.execute, AsyncConnection.commit
    took: list[AsyncConnection] = []

    async def watch(self: AsyncConnection, statement: Any, *args: Any, **kwargs: Any) -> Any:
        if "INSERT INTO discord_gateway_lease" in str(statement) and not took:
            took.append(self)
        return await execute(self, statement, *args, **kwargs)

    async def lose_one_answer(self: AsyncConnection) -> None:
        await commit(self)
        if took == [self]:
            took.append(self)
            raise ConnectionResetError("the commit landed, its answer did not")

    monkeypatch.setattr(AsyncConnection, "execute", watch)
    monkeypatch.setattr(AsyncConnection, "commit", lose_one_answer)
    async with _process(db_nullpool_engine, lock_key, probe_interval_s=0) as (first, first_lost):
        first_beat = await next_beat(0)
        async with _standby(first) as first_wait:
            first_poll = await next_poll()
            assert not first.held
            assert (await _row(db_nullpool_engine)) == (first.owner_key, None)
            await _kill_owner_backend(db_nullpool_engine, first.owner_key)
            async with _process(db_nullpool_engine, lock_key, probe_interval_s=0) as (second, _):
                await next_beat(0)
                async with _standby(second) as second_wait:
                    second_poll = await next_poll()
                    assert await _lock_granted(db_nullpool_engine, lock_key)
                    first_beat.set()
                    await next_beat(0)  # the first process is back, and alive
                    first_poll.set()
                    await next_poll()
                    second_poll.set()
                    async with hang_limit("the second process to connect"):
                        await second_wait
                    assert second.held and not first.held and not first_wait.done()
                    assert not first_lost.is_set()
                    assert (await _row(db_nullpool_engine)) == (second.owner_key, None)


async def test_leaving_the_runtime_without_release_frees_the_successor_at_once(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    """bot.start raising or any runtime exit: the heartbeat row goes, so no liveness wait."""
    async with _process(db_nullpool_engine, lock_key) as (old, _):
        await asyncio.wait_for(old.acquire(asyncio.Event()), 3)
    async with _process(db_nullpool_engine, lock_key) as (new, _):
        waited_ms = await asyncio.wait_for(new.acquire(asyncio.Event()), timeout=2)
        assert waited_ms == 0, "the uncontended acquisition needs no poll"


async def test_taking_the_lease_overwrites_an_earlier_holders_clean_release(
    db_nullpool_engine: AsyncEngine, lock_key: int, lease_poll
) -> None:
    """A stale released_at must not let a third process connect beside the holder."""
    next_poll, _ = lease_poll
    factory = async_sessionmaker(db_nullpool_engine)
    async with factory() as session:
        await session.execute(
            text("""INSERT INTO discord_gateway_lease
                 (id, holder_owner_key, acquired_at, released_at)
                 VALUES (1, :key, clock_timestamp(), clock_timestamp())"""),
            {"key": randbits(30)},
        )
        await session.commit()
    # A long probe interval keeps A from reconnecting after its connection dies.
    async with (
        _process(db_nullpool_engine, lock_key, probe_interval_s=60) as (first, _),
        _process(db_nullpool_engine, lock_key) as (third, _),
    ):
        await asyncio.wait_for(first.acquire(asyncio.Event()), 3)
        row = await _row(db_nullpool_engine)
        assert row.holder_owner_key == first.owner_key
        assert row.released_at is None

        # The first holder's connection dies uncleanly; it may still be on Discord.
        await _kill_owner_backend(db_nullpool_engine, first.owner_key)
        async with _standby(third) as waiter:
            await next_poll()
            assert not waiter.done()


def test_heartbeat_grace_outlasts_the_holders_fail_stop_bound() -> None:
    """A successor waits out OWNER_LOSS_GRACE_S; the old holder must have stopped by then."""
    from daimon.core.stores.worker_ownership import (
        OWNER_HARD_EXIT_S,
        OWNER_PROBE_INTERVAL_S,
        OWNER_PROBE_TIMEOUT_S,
        OWNER_RETRY_BUDGET_S,
    )

    fail_stop_bound = (
        OWNER_PROBE_INTERVAL_S + OWNER_PROBE_TIMEOUT_S + OWNER_RETRY_BUDGET_S + OWNER_HARD_EXIT_S
    )
    assert fail_stop_bound < OWNER_LOSS_GRACE_S


def _intents_bot(*, members: bool) -> MagicMock:
    bot = MagicMock()
    bot.intents = discord.Intents.default()
    bot.intents.members = members
    bot.start = AsyncMock(side_effect=discord.PrivilegedIntentsRequired(None))
    bot.connect = AsyncMock()
    return bot


async def test_without_the_members_intent_the_bot_connects_without_it() -> None:
    """The Server Members intent is optional: refused, the bot connects again without it
    and member lists stay unloaded."""
    bot = _intents_bot(members=True)

    with patch(
        "daimon.adapters.discord.__main__.members_store.clear_platform_lists", AsyncMock()
    ) as clear:
        await connect_gateway(bot, "token")

    bot.connect.assert_awaited_once()
    clear.assert_awaited_once()
    assert clear.await_args is not None
    assert clear.await_args.kwargs == {"platform": "discord"}, (
        "lists loaded while the intent was on are cleared, so sign-ins decide again"
    )
    assert bot._connection._intents.members is False, "identifies again without members"
    assert bot._connection._intents.message_content == bot.intents.message_content


async def test_a_refusal_without_the_members_intent_still_fails() -> None:
    """Message Content cannot be dropped: the bot could not read mentions."""
    bot = _intents_bot(members=False)

    with pytest.raises(discord.PrivilegedIntentsRequired):
        await connect_gateway(bot, "token")
    bot.connect.assert_not_awaited()


async def test_the_members_intent_swap_reaches_a_real_bots_intents() -> None:
    """The swap writes a private attribute of discord.py's connection state; on a real
    bot it must still turn the public `intents.members` off, or a rename there would
    leave the bot identifying with the intent unnoticed."""
    intents = discord.Intents.default()
    intents.members = True
    bot = commands.Bot(command_prefix="!", intents=intents)
    assert bot.intents.members is True, "the bot starts with the intent on"
    bot.runtime = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]  # stand-in for DaimonRuntime
    bot.start = AsyncMock(side_effect=discord.PrivilegedIntentsRequired(None))  # pyright: ignore[reportAttributeAccessIssue]
    bot.connect = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]

    with patch("daimon.adapters.discord.__main__.members_store.clear_platform_lists", AsyncMock()):
        await connect_gateway(cast("Any", bot), "token")

    assert bot.intents.members is False, "the real bot no longer asks for the members intent"
    bot.connect.assert_awaited_once()


async def _seed_loaded_server(factory: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    """A Discord server with a loaded list of seven members and a usable set of room facts."""
    now = datetime.now(UTC)
    async with factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="1")
        await members_store.replace_members(
            session,
            tenant_id=tenant.id,
            members={str(user_id): False for user_id in range(11, 18)},
            workspace_name="Example",
            now=now,
        )
        await audience_store.publish_facts(
            session,
            tenant_id=tenant.id,
            rooms={"5": StoredRoom(RoomFacts(contained=True, narrow=False))},
            now=now,
            fresh_until=now + timedelta(minutes=3),
        )
        return tenant.id


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize("fail_at", [None, "clear", "unknown", "commit"])
@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_the_intent_fallback_identifies_again_only_after_its_clearing_commits(
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    fail_at: str | None,
    failure: type[BaseException],
) -> None:
    """Lists and room facts from the refused connection must be gone before the bot connects
    without the events that keep them current."""
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id = await _seed_loaded_server(factory)
    runtime = dataclasses.replace(_runtime(_fake_lease([])), sessionmaker=factory)
    bot = make_bot(runtime)
    bot._connection._intents.members = True
    original = bot._connection._intents
    real_begin = factory.begin
    events: list[str] = []

    async def stored() -> Any:
        async with factory() as session:  # never commits, so `on_commit` sees only the clearing
            return (
                await session.execute(
                    text("""SELECT generation, complete, fresh_until,
                              (SELECT count(*) FROM workspace_members
                               WHERE tenant_id = :tenant) AS members,
                              (SELECT count(*) FROM workspace_member_syncs
                               WHERE tenant_id = :tenant) AS syncs
                         FROM discord_audience_state WHERE tenant_id = :tenant"""),
                    {"tenant": tenant_id},
                )
            ).one()

    before = await stored()
    assert before.generation == 1 and before.complete and before.fresh_until is not None
    assert (before.members, before.syncs) == (7, 1)

    def step(name: str) -> None:
        events.append(name)
        if fail_at == name:
            raise failure(name)

    def on_statement(_conn, _cursor, statement, _params, _context, _many) -> None:
        if statement.startswith("DELETE FROM workspace_members "):
            step("clear")
        elif statement.startswith("UPDATE discord_audience_state "):
            step("unknown")

    def on_commit(_conn) -> None:
        if events[-1:] == ["unknown"]:
            step("commit")

    @asynccontextmanager
    async def begin():
        async with real_begin() as session:
            yield session
            assert await stored() == before, "nothing is visible before the commit"
            assert bot._connection._intents is original and bot.intents.members, (
                "the SDK keeps the refused intents until the clearing commits"
            )

    async def reconnect() -> None:
        after = await stored()
        assert (after.generation, after.complete, after.fresh_until) == (2, False, None)
        assert (after.members, after.syncs) == (0, 0)
        assert not bot.intents.members
        events.append("connect")

    monkeypatch.setattr(factory, "begin", begin)
    monkeypatch.setattr(
        bot, "start", AsyncMock(side_effect=discord.PrivilegedIntentsRequired(None))
    )
    monkeypatch.setattr(bot, "connect", reconnect)
    engine = db_committing_engine.sync_engine
    sa_event.listen(engine, "before_cursor_execute", on_statement)
    sa_event.listen(engine, "commit", on_commit)
    try:
        if fail_at is None:
            await connect_gateway(bot, "token")
        else:
            with pytest.raises(failure):
                await connect_gateway(bot, "token")
    finally:
        sa_event.remove(engine, "before_cursor_execute", on_statement)
        sa_event.remove(engine, "commit", on_commit)
    if fail_at is None:
        assert events == ["clear", "unknown", "commit", "connect"]
        return
    assert events[-1] == fail_at, "a failed clearing never connects"
    assert bot._connection._intents is original and bot.intents.members
    assert await stored() == before, "a failed clearing leaves the stored state as it was"


async def _acquired_at(executor: AsyncConnection, /):
    return await executor.scalar(text("SELECT acquired_at FROM discord_gateway_lease WHERE id = 1"))


async def test_reconnect_commits_advance_before_gateway_retake(
    db_nullpool_engine: AsyncEngine, lock_key: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = db_nullpool_engine
    reached_retake, allow_retake = asyncio.Event(), asyncio.Event()
    original_scalar = AsyncConnection.scalar

    async def pause_before_retake(self, statement, params=None, **kwargs):
        if params == {"key": lock_key} and str(statement) == "SELECT pg_try_advisory_lock(:key)":
            reached_retake.set()
            await allow_retake.wait()
        return await original_scalar(self, statement, params, **kwargs)

    async with _process(engine, lock_key, probe_interval_s=60) as (lease, _):
        await asyncio.wait_for(lease.acquire(asyncio.Event()), 3)
        async with engine.connect() as reader:
            before = await _acquired_at(reader)
        await _kill_owner_backend(engine, lease.owner_key)
        async with engine.connect() as candidate:
            assert await candidate.scalar(
                text("SELECT pg_try_advisory_lock(:key)"), {"key": lease.owner_key}
            ), "the replacement owns the worker key"
            await candidate.commit()
            monkeypatch.setattr(AsyncConnection, "scalar", pause_before_retake)
            retake = asyncio.create_task(lease.confirm_after_reconnect(candidate))
            try:
                await asyncio.wait_for(reached_retake.wait(), timeout=3)
                async with engine.connect() as reader:
                    advanced = await _acquired_at(reader)
                assert advanced > before, "the advance is committed independently of the retake"
                assert not await _lock_granted(engine, lock_key), "the gateway lock is still free"
            finally:
                allow_retake.set()
                confirmed = await asyncio.wait_for(retake, 5)
            assert confirmed and await _lock_granted(engine, lock_key), "the lock is retaken"
            async with engine.connect() as reader:
                assert await _acquired_at(reader) == advanced, (
                    "the retake matches the committed advance"
                )


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("DELETE FROM discord_gateway_lease", None),
        ("UPDATE discord_gateway_lease SET released_at = clock_timestamp()", None),
        ("UPDATE discord_gateway_lease SET holder_owner_key = 0", None),
        ("locked", None),
        (None, "UPDATE discord_gateway_lease SET holder_owner_key = 0"),
        (None, "UPDATE discord_gateway_lease SET released_at = clock_timestamp()"),
        (None, "UPDATE discord_gateway_lease SET acquired_at = acquired_at + interval '1 second'"),
    ],
    ids=[
        "absent",
        "released",
        "foreign",
        "locked",
        "holder-race",
        "release-race",
        "acquisition-race",
    ],
)
async def test_reconnect_requires_the_same_unreleased_acquisition(
    db_nullpool_engine, lock_key, monkeypatch, before, after
):
    engine = db_nullpool_engine
    original_scalar = AsyncConnection.scalar
    async with (
        _process(engine, lock_key, probe_interval_s=60) as (lease, _),
        engine.connect() as competitor,
        engine.connect() as candidate,
    ):
        await asyncio.wait_for(lease.acquire(asyncio.Event()), 3)
        await _kill_owner_backend(engine, lease.owner_key)
        assert await candidate.scalar(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": lease.owner_key}
        ), "the replacement owns the worker key"
        await candidate.commit()
        original_time = await _acquired_at(competitor)
        if before == "locked":
            assert await competitor.scalar(
                text("SELECT pg_try_advisory_lock(:key)"), {"key": lock_key}
            ), "a second backend owns the gateway key"
        elif before is not None:
            await competitor.execute(text(before))
        await competitor.commit()
        retakes = []

        async def change_after_retake(self, statement, params=None, **kwargs):
            result = await original_scalar(self, statement, params, **kwargs)
            if self is candidate and params == {"key": lock_key}:
                retakes.append(result)
                if after is not None:
                    await competitor.execute(text(after))
                    await competitor.commit()
            return result

        monkeypatch.setattr(AsyncConnection, "scalar", change_after_retake)
        assert not await lease.confirm_after_reconnect(candidate), "reacquisition was invalidated"
        assert lease.held, "the owner remains responsible for fail-stop cleanup"
        assert retakes == ([True] if after else [False] if before == "locked" else []), (
            "the gateway key is attempted only after advancing an unreleased row"
        )
        after_time = await _acquired_at(competitor)
        if after is not None or before == "locked":
            assert after_time > original_time, "the committed advance survives failure"
        else:
            assert after_time == (None if before.startswith("DELETE") else original_time), (
                "an ineligible row was left alone"
            )


@pytest.mark.parametrize("stage", ["advance", "commit", "retake", "verify"])
async def test_reconnect_propagates_database_and_commit_failures(stage):
    from sqlalchemy.exc import SQLAlchemyError

    lease = GatewayLease(1, OwnerConnection(MagicMock()), lock_key=2)
    candidate = AsyncMock(spec=AsyncConnection)
    result = MagicMock()
    result.scalar_one_or_none.return_value = datetime(2026, 5, 1, tzinfo=UTC)
    candidate.execute.return_value = result
    candidate.scalar.side_effect = [True, True]
    failure = SQLAlchemyError(stage)
    if stage == "verify":
        candidate.scalar.side_effect = [True, failure]
    elif stage == "retake":
        candidate.scalar.side_effect = failure
    else:
        getattr(candidate, {"advance": "execute", "commit": "commit"}[stage]).side_effect = failure
    with pytest.raises(SQLAlchemyError) as raised:
        await lease.confirm_after_reconnect(candidate)
    assert raised.value is failure, "uncertain database outcomes preserve the original error"
