"""The owner guard and the gateway lease when the network to the database swallows everything.

No reset and no hang-up: every socket stays open and nobody answers. A statement that is only
cancelled then waits for ever, because the driver first asks the server to cancel it.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from secrets import randbits
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.discord import __main__ as entrypoint
from daimon.adapters.discord import runtime as runtime_module
from daimon.adapters.discord.runtime import hold_worker_owner
from daimon.core import process_owner
from daimon.core.process_owner import HardExit
from daimon.core.stores.discord_gateway_lease import GatewayLease, GatewayLeaseUnavailable
from daimon.testing.database_network import Network, through_a_network
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.testing import capture_logs

# A probe or a reconnect that still works must fit inside these on a busy machine.
INTERVAL_S, PROBE_S, BUDGET_S, HARD_EXIT_S = 0.05, 1, 1.2, 0.1
#: From the silence to the exit: three times what is due, for a busy machine.
GONE_WITHIN_S = 3 * (INTERVAL_S + PROBE_S + BUDGET_S + HARD_EXIT_S)
#: For work whose connection is cut to end: far longer than any test here waits. Work that does
#: not end then fails the test's own limit, and a slow machine fails nothing.
CUT_TASK_WAIT_S = 20 * GONE_WITHIN_S
NO_PROBE_S = 3600
#: The limit of one call, long enough to reach the statement that stalls.
CALL_S = 1


class Process:
    """One Discord process's owner connection, and what the database shows of it."""

    def __init__(self, direct: AsyncEngine, path: Network, engine: AsyncEngine) -> None:
        self.direct, self.path, self.engine = direct, path, engine
        self.key, self.gateway_key = randbits(63), randbits(63)
        self.lost = asyncio.Event()
        self.hard_exit = HardExit()

    @asynccontextmanager
    async def running(self, *, probe_interval_s: float = INTERVAL_S) -> AsyncIterator[GatewayLease]:
        async with hold_worker_owner(
            self.engine,
            owner_key=self.key,
            ownership_lost=self.lost,
            hard_exit=self.hard_exit,
            probe_interval_s=probe_interval_s,
            gateway_lock_key=self.gateway_key,
        ) as lease:
            lease._op_timeout_s, lease._poll_interval_s = CALL_S, 0.01
            yield lease

    async def ask(self, sql: str, **params: object) -> Any:
        async with self.direct.begin() as admin:
            rows = await admin.execute(text(sql), params)
            return rows.scalar() if rows.returns_rows else None

    async def lock_holder(self, key: int) -> int | None:
        return await self.ask(
            """SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = 1
               AND classid = CAST(:upper AS oid) AND objid = CAST(:lower AS oid)""",
            upper=key >> 32,
            lower=key & 0xFFFFFFFF,
        )

    async def nothing_is_left(self) -> None:
        """No connection is open, though the network is still silent."""

        async def hung_up() -> bool:
            return self.path.clients == 0

        assert await eventually(hung_up), "a socket is still open"
        assert not self.path.let_go.is_set()


@asynccontextmanager
async def _process(direct: AsyncEngine, **engine_kwargs: object) -> AsyncIterator[Process]:
    async with through_a_network(direct, **engine_kwargs) as (path, engine):  # pyright: ignore[reportArgumentType]
        yield Process(direct, path, engine)


async def _returns(process: Process, work: Awaitable[object], what: str) -> None:
    """`work` ends by itself while the network is silent."""
    task = asyncio.ensure_future(work)
    done, _ = await asyncio.wait({task}, timeout=GONE_WITHIN_S)
    if not done:
        process.path.let_go.set()  # so that the test can end
        task.cancel()
        pytest.fail(f"{what} still waits for a silent database")
    await task


async def _a_heartbeat_after(process: Process, before: object) -> None:
    async def probed() -> bool:
        return await process.ask(_SEEN, key=process.key) > before

    assert await eventually(probed)


async def _between_probes(process: Process) -> None:
    await _a_heartbeat_after(process, await process.ask(_SEEN, key=process.key))
    process.path.go_dark()


def _commit_after(statement: str) -> Callable[[str], bool]:
    """The COMMIT that ends the transaction of `statement`, not one before it. For one stall:
    it remembers that the statement ran."""
    ran = False

    def match(sql: str) -> bool:
        nonlocal ran
        ran = ran or statement in sql
        return ran and "COMMIT" in sql

    return match


def _runs(statement: str) -> Callable[[str], bool]:
    return lambda sql: statement in sql


def _at(statement: str) -> Callable[[Process], Awaitable[None]]:
    async def silence(process: Process) -> None:
        process.path.stall(lambda sql: statement in sql, "request", everywhere=True)

    return silence


async def _reconnect(process: Process) -> None:
    pid = await process.lock_holder(process.key)
    await process.ask("SELECT pg_terminate_backend(:pid)", pid=pid)


async def _at_the_next_connection(process: Process) -> None:
    def connecting(*_: object) -> None:
        process.path.go_dark()

    event.listen(process.engine.sync_engine, "do_connect", connecting)
    await _reconnect(process)


async def _at_the_next_lock(process: Process) -> None:
    await _at("pg_try_advisory_lock")(process)
    await _reconnect(process)


_SEEN = "SELECT seen_at FROM discord_worker_heartbeats WHERE owner_key = :key"
_AUTOCOMMIT: dict[str, object] = {"isolation_level": "AUTOCOMMIT"}


@pytest.mark.parametrize(
    ("goes_silent", "engine_kwargs"),
    [
        pytest.param(_between_probes, {}, id="between-probes"),
        pytest.param(_between_probes, _AUTOCOMMIT, id="between-probes-autocommit"),
        pytest.param(_at("UPDATE discord_worker"), {}, id="probe"),
        pytest.param(_at("UPDATE discord_worker"), _AUTOCOMMIT, id="probe-autocommit"),
        pytest.param(_at("COMMIT"), {}, id="probe-commit"),
        pytest.param(_at_the_next_connection, {}, id="reconnect-opening"),
        pytest.param(_at_the_next_lock, {}, id="reconnect-lock"),
    ],
)
async def test_a_process_cut_off_from_its_database_gives_up_and_exits_in_time(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    goes_silent: Callable[[Process], Awaitable[None]],
    engine_kwargs: dict[str, object],
) -> None:
    """Later, and its replacement could connect to Discord beside it."""
    exited = asyncio.Event()

    async def never_drains() -> None:
        await asyncio.Event().wait()

    later = asyncio.get_running_loop().call_later
    hard_exit = HardExit(lambda _: exited.set(), later=later)
    async with _process(db_nullpool_engine, **engine_kwargs) as process:
        process.hard_exit = hard_exit
        bot = SimpleNamespace(
            runtime=SimpleNamespace(ownership_lost=process.lost), _drain_and_close=never_drains
        )
        async with process.running():  # Its first connection may be slow.
            with monkeypatch.context() as limits:
                limits.setattr(process_owner, "CUT_TASK_WAIT_S", CUT_TASK_WAIT_S)
                limits.setattr(runtime_module, "OWNER_HARD_EXIT_S", HARD_EXIT_S)
                limits.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", PROBE_S)
                limits.setattr(runtime_module, "OWNER_RETRY_BUDGET_S", BUDGET_S)
                drain = asyncio.create_task(
                    entrypoint.drain_on_owner_loss(cast(Any, bot), hard_exit)
                )
                try:
                    await goes_silent(process)
                    async with hang_limit("the network to go silent"):
                        await process.path.held.wait()
                    await _returns(process, exited.wait(), "the process")
                finally:
                    drain.cancel()
                    await asyncio.wait({drain})
            assert process.lost.is_set()
        await process.nothing_is_left()


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param(partial(_runs, "pg_catalog"), id="opening"),
        pytest.param(partial(_runs, "pg_try_advisory_lock"), id="lock"),
        pytest.param(partial(_commit_after, "INSERT INTO discord_worker_heartbeats"), id="commit"),
    ],
)
async def test_a_start_cut_off_from_its_database_fails_in_time(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    statement: Callable[[], Callable[[str], bool]],
) -> None:
    async with _process(db_nullpool_engine) as process:
        process.path.stall(statement(), "request", everywhere=True)

        async def start() -> None:
            async with process.running():
                pytest.fail("the process went on to connect")

        with monkeypatch.context() as limits:
            limits.setattr(process_owner, "CUT_TASK_WAIT_S", CUT_TASK_WAIT_S)
            limits.setattr(runtime_module, "OWNER_RETRY_BUDGET_S", CALL_S)
            with pytest.raises(TimeoutError):
                await _returns(process, start(), "the start")
        assert process.path.held.is_set()
        await process.nothing_is_left()


@pytest.mark.parametrize("statement", ["DELETE FROM discord_worker", "unlock", "COMMIT"])
async def test_a_clean_stop_cut_off_from_its_database_ends_in_time(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    statement: str,
) -> None:
    async with _process(db_nullpool_engine) as process:
        owner = process.running(probe_interval_s=NO_PROBE_S)
        await owner.__aenter__()
        process.path.stall(_runs(statement), "request", everywhere=True)
        with monkeypatch.context() as limits:
            limits.setattr(process_owner, "CUT_TASK_WAIT_S", CUT_TASK_WAIT_S)
            limits.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", CALL_S)
            await _returns(process, owner.__aexit__(None, None, None), "the stop")
        assert process.path.held.is_set()
        await process.nothing_is_left()
        assert not process.lost.is_set()
        seen = await process.ask(_SEEN, key=process.key)
        if statement == "unlock":
            assert seen is None, "recorded before the unlock: nobody waits out the grace"
        else:
            assert seen, "a successor waits out the grace"


async def test_a_clean_stop_lets_a_running_heartbeat_finish(
    db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """Cut off, it would take the connection along, and the stop would go unrecorded."""
    async with _process(db_nullpool_engine) as process:
        owner = process.running()
        await owner.__aenter__()
        process.path.stall(_runs("UPDATE discord_worker"), "request")
        async with hang_limit("a heartbeat to stall"):
            await process.path.held.wait()
        stopping = asyncio.create_task(owner.__aexit__(None, None, None))

        async def begun() -> bool:
            return any(t.get_name() == "discord.worker_owner_stop" for t in asyncio.all_tasks())

        assert await eventually(begun)
        process.path.let_go.set()
        async with hang_limit("the stop"):
            await stopping
        assert await process.ask(_SEEN, key=process.key) is None, "the stop is recorded"


@pytest.mark.parametrize(
    ("call", "statement", "at"),
    [
        pytest.param(
            "acquire", partial(_runs, "pg_try_advisory_lock"), "request", id="acquire-lock"
        ),
        pytest.param(
            "acquire", partial(_runs, "INSERT INTO discord_gateway"), "request", id="acquire-row"
        ),
        pytest.param(
            "acquire",
            partial(_commit_after, "INSERT INTO discord_gateway"),
            "request",
            id="acquire-commit",
        ),
        pytest.param(
            "acquire",
            partial(_commit_after, "INSERT INTO discord_gateway"),
            "answer",
            id="acquire-commit-answer",
        ),
        pytest.param("release", partial(_runs, "SET released_at"), "request", id="release-row"),
        pytest.param(
            "release", partial(_runs, "pg_advisory_unlock"), "request", id="release-unlock"
        ),
        pytest.param(
            "abandon", partial(_runs, "pg_advisory_unlock"), "request", id="abandon-unlock"
        ),
    ],
)
async def test_a_lease_query_cut_off_from_its_database_gives_the_connection_up(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    statement: Callable[[], Callable[[str], bool]],
    at: str,
) -> None:
    """The lock went with the connection: this process must take it again to have it."""
    async with _process(db_nullpool_engine) as process:
        async with process.running(probe_interval_s=NO_PROBE_S) as lease:
            waiting: asyncio.Task[int] | None = None
            if call == "release":
                await lease.acquire(process.lost)
            if call == "abandon":  # Another holder is still alive, so this one takes only the lock.
                await process.ask(
                    """WITH alive AS (INSERT INTO discord_worker_heartbeats
                                        (owner_key, seen_at, lease_aware)
                                      VALUES (1, clock_timestamp(), true))
                       INSERT INTO discord_gateway_lease (id, holder_owner_key, acquired_at)
                       VALUES (1, 1, clock_timestamp())"""
                )
                lease._poll_interval_s = NO_PROBE_S  # The cancel comes between two queries.
                waiting = asyncio.create_task(lease.acquire(process.lost))

                async def locked() -> bool:
                    return await process.lock_holder(process.gateway_key) is not None

                assert await eventually(locked)
                async with lease._line.lock:
                    pass
            with monkeypatch.context() as limits:
                limits.setattr(process_owner, "CUT_TASK_WAIT_S", CUT_TASK_WAIT_S)
                process.path.stall(statement(), at, everywhere=True)
                if call == "release":
                    await _returns(process, lease.release(), "the release")
                else:
                    waiting = waiting or asyncio.create_task(lease.acquire(process.lost))
                    if call == "acquire":
                        async with hang_limit("the query to be given up"):
                            await process.path.held.wait()

                        async def given_up() -> bool:
                            return lease._line.usable is None

                        assert await eventually(given_up, seconds=GONE_WITHIN_S), "it still waits"
                    waiting.cancel()
                    await _returns(process, asyncio.wait({waiting}), "the lease")
                    assert waiting.cancelled()
            assert process.path.held.is_set()
            assert lease._line.usable is None, "the connection is still in use"
            assert lease.held is (call == "release"), "what the guard must confirm"
            if at == "answer":
                holder = await process.ask("SELECT holder_owner_key FROM discord_gateway_lease")
                assert holder == process.key, "committed, though this process does not know"
        await process.nothing_is_left()


class _Polls(asyncio.Event):
    """An ownership loss that comes at the third poll without a connection."""

    def __init__(self, lease: GatewayLease) -> None:
        super().__init__()
        self.lease, self.without = lease, 0

    def is_set(self) -> bool:
        self.without += self.lease._line.usable is None
        return self.without > 3


async def test_a_given_up_lease_query_takes_no_lock_on_another_connection(
    db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """Only the guard replaces the connection: a lease taken beside the owner key would be
    dropped, or kept, without anybody noticing."""
    async with (
        _process(db_nullpool_engine) as process,
        process.running(probe_interval_s=NO_PROBE_S) as lease,
    ):
        process.path.stall(_commit_after("INSERT INTO discord_gateway"), "request")
        opened = process.path.opened
        async with hang_limit("three polls without a connection"):
            with pytest.raises(GatewayLeaseUnavailable):
                await lease.acquire(_Polls(lease))
        assert process.path.held.is_set()
        assert process.path.opened == opened and not lease.held


async def test_a_cut_connection_is_out_of_use_at_once(
    db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """Before the driver or SQLAlchemy notices."""
    async with (
        _process(db_nullpool_engine) as process,
        process.running(probe_interval_s=NO_PROBE_S) as lease,
    ):
        assert lease._line.usable is not None
        lease._line.cut()
        assert lease._line.usable is None


async def _both_locks_on_a_new_connection(process: Process, first: int | None) -> None:
    async def moved() -> bool:
        holder = await process.lock_holder(process.gateway_key)
        return holder not in (None, first) and holder == await process.lock_holder(process.key)

    assert await eventually(moved)


async def _the_guard_goes_on(process: Process, lease: GatewayLease) -> None:
    async with lease._line.lock:  # The reconnect is over: its own heartbeat does not count.
        before = await process.ask(_SEEN, key=process.key)
    await _a_heartbeat_after(process, before)
    assert lease.held and not process.lost.is_set()


@pytest.mark.parametrize("call", ["acquire", "release"])
async def test_the_guard_replaces_a_connection_that_a_lease_query_gave_up(
    db_clean: None, db_nullpool_engine: AsyncEngine, call: str
) -> None:
    async with _process(db_nullpool_engine) as process, process.running() as lease:
        first = await process.lock_holder(process.key)
        if call == "release":
            await lease.acquire(process.lost)
        query = "SET released_at" if call == "release" else "INSERT INTO discord_gateway"
        process.path.stall(_runs(query), "request")
        async with hang_limit("the lease"):
            await (lease.release() if call == "release" else lease.acquire(process.lost))
        assert process.path.held.is_set()
        await _both_locks_on_a_new_connection(process, first)
        await _the_guard_goes_on(process, lease)


@pytest.mark.parametrize("rival", [False, True])
async def test_a_cut_probe_leaves_the_lease_to_be_confirmed_or_lost(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    rival: bool,
) -> None:
    """One connection falls silent while others work: both locks are taken again on the next
    one, or the process stops because a rival got the gateway's first."""
    with capture_logs() as logs:
        async with (
            _process(db_nullpool_engine) as process,
            process.running() as lease,
            db_nullpool_engine.connect() as other,
        ):
            await lease.acquire(process.lost)
            first = await process.lock_holder(process.gateway_key)
            assert first == await process.lock_holder(process.key), "they share a connection"
            queued: asyncio.Task[Any] | None = None
            if rival:  # In line for the lock, so it has it the moment the old connection is gone.
                pid = await other.scalar(text("SELECT pg_backend_pid()"))
                queued = asyncio.create_task(
                    other.execute(
                        text("SELECT pg_advisory_lock(:key)"), {"key": process.gateway_key}
                    )
                )

                async def in_line() -> bool:
                    return bool(
                        await process.ask(
                            "SELECT count(*) FROM pg_locks WHERE pid = :pid AND NOT granted",
                            pid=pid,
                        )
                    )

                assert await eventually(in_line)
            with monkeypatch.context() as limits:
                limits.setattr(process_owner, "CUT_TASK_WAIT_S", CUT_TASK_WAIT_S)
                limits.setattr(runtime_module, "OWNER_PROBE_TIMEOUT_S", PROBE_S)
                process.path.stall(_runs("UPDATE discord_worker"), "request")
                async with hang_limit("the probe to be given up"):
                    await process.path.held.wait()

                    async def cut() -> bool:
                        return lease._line.usable is None or process.path.opened > 1

                    assert await eventually(cut)
            if queued is not None:
                async with hang_limit("the loss"):
                    await process.lost.wait()
                await queued
                lost = [entry for entry in logs if entry["event"] == "discord.worker_owner_lost"]
                assert [entry["error_type"] for entry in lost] == ["GatewayLeaseExpired"]
                assert await process.ask("SELECT holder_owner_key FROM discord_gateway_lease") == (
                    process.key
                ), "only the lock was taken"
                return
            await _both_locks_on_a_new_connection(process, first)
            await _the_guard_goes_on(process, lease)


async def test_a_lease_query_waits_for_a_reconnect_to_finish(
    db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """Two statements at once would break the new connection."""
    async with _process(db_nullpool_engine) as process, process.running() as lease:
        first = await process.lock_holder(process.key)
        process.path.stall(_runs("pg_try_advisory_lock"), "request")
        await _reconnect(process)
        async with hang_limit("the reconnect to stall"):
            await process.path.held.wait()
        assert lease._line.usable is not None and lease._line.lock.locked()
        waiting = asyncio.create_task(lease.acquire(process.lost))

        async def asking() -> bool:
            return any(t.get_name() == "discord.gateway_lease_query" for t in asyncio.all_tasks())

        assert await eventually(asking)
        process.path.let_go.set()
        async with hang_limit("the lease"):
            await waiting
        await _both_locks_on_a_new_connection(process, first)
        assert process.path.opened == 2 and lease.held and not process.lost.is_set()


async def test_a_call_still_waiting_for_its_turn_cuts_nothing(
    db_clean: None, db_nullpool_engine: AsyncEngine
) -> None:
    """The statement that runs is another's, and may be a heartbeat."""
    async with (
        _process(db_nullpool_engine) as process,
        process.running(probe_interval_s=NO_PROBE_S) as lease,
    ):
        await lease.acquire(process.lost)
        holder = await process.lock_holder(process.key)
        lease._op_timeout_s = 0.01
        async with lease._line.lock:
            await lease.release()
        assert lease.held and lease._line.usable is not None
        assert holder is not None and holder == await process.lock_holder(process.key)
