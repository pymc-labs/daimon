"""How a process holds, keeps and gives up its owner key, against a real database."""

from __future__ import annotations

import asyncio
import inspect
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from secrets import randbits
from typing import Any, Literal, cast

import pytest
import structlog
from daimon.core import process_owner
from daimon.core.process_owner import (
    HardExit,
    OwnerHeartbeat,
    close_engine,
    hold_owner_key,
    stop_on_owner_loss,
)
from daimon.core.stores.message_workers import beat_worker, stop_worker
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.testing.database_network import Network, through_a_network
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import Engine, event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, Pool, QueuePool
from structlog.testing import capture_logs


def _on_the_loop(after_s: float, work: Callable[[], object]) -> None:
    asyncio.get_running_loop().call_later(after_s, work)


@contextmanager
def _a_broken_log(steps: list[str]) -> Iterator[None]:
    """The reader of the log can be what ended first: then a write hangs, or raises."""

    def broken(*_: object) -> str:
        steps.append("log")
        raise BrokenPipeError

    processors = structlog.get_config()["processors"]  # a bound logger holds this very list
    was = processors.copy()
    processors[:] = [broken]
    try:
        yield
    finally:
        processors[:] = was


class Owner:
    """One process's owner key as the database shows it, and that process's own database."""

    def __init__(self, engine: AsyncEngine, admin: AsyncConnection) -> None:
        self.engine, self.admin, self.key = engine, admin, randbits(63)
        self.now, self.tick = 1000.0, 0.0
        self.platform, self.mode = "teams", "reader"
        self.start_s, self.beat_s, self.stop_s = 30.0, 5.0, 5.0
        self.hard_exit_s = 0.0
        self.exits: list[int] = []
        self.connecting: Callable[[], Awaitable[None]] | None = None
        self.give_up_s = self.silent_for_s = 140.0
        self.down = False
        self.refused = 0

    @property
    def sync_engine(self) -> Engine:
        return self.engine.sync_engine

    async def connect(self) -> AsyncConnection:
        if self.down:
            self.refused += 1
            raise ConnectionRefusedError("database unavailable")
        if self.connecting is not None:
            await self.connecting()
        return await self.engine.connect()

    def hold(self) -> Any:
        return hold_owner_key(
            cast(AsyncEngine, self),
            self.key,
            self.platform,
            cast(Literal["reader", "writer"], self.mode),
            give_up_s=self.give_up_s,
            silent_for_s=self.silent_for_s,
            start_s=self.start_s,
            interval_s=0.01,
            beat_s=self.beat_s,
            stop_s=self.stop_s,
            hard_exit_s=self.hard_exit_s,
            hard_exit=HardExit(self.exits.append, later=_on_the_loop),
            clock=self.clock,
        )

    def clock(self) -> float:
        self.now += self.tick
        return self.now

    async def ask(self, sql: str, **params: object) -> Any:
        rows = await self.admin.execute(text(sql), {"key": self.key, **params})
        row = rows.one_or_none() if rows.returns_rows else None
        await self.admin.commit()
        return row

    async def lock_holder(self) -> int | None:
        row = await self.ask(
            """SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = 1
               AND classid = CAST(:upper AS oid) AND objid = CAST(:lower AS oid)""",
            upper=self.key >> 32,
            lower=self.key & 0xFFFFFFFF,
        )
        return row and row[0]

    async def registration(self) -> Any:
        return await self.ask(
            "SELECT platform, mode, last_seen_at FROM message_workers WHERE owner_key = :key"
        )

    async def register(self, age: int | None, platform: str = "teams", mode: str = "reader") -> Any:
        """Somebody's registration of this key, last seen `age` seconds ago; None: stopped."""
        await self.ask(
            """INSERT INTO message_workers (owner_key, platform, mode, last_seen_at) VALUES (:key,
               :platform, :mode, clock_timestamp() - CAST(:age AS integer) * interval '1 second')""",
            platform=platform,
            mode=mode,
            age=age,
        )
        return await self.registration()

    async def alive(self) -> bool:
        async with AsyncSession(self.engine) as session:
            return await owner_is_alive(session, self.key)

    async def lose_connection(self) -> None:
        """Its connection drops and no new one opens, until `down` is cleared."""
        self.down = True
        pid = await self.lock_holder()
        await self.ask("SELECT pg_terminate_backend(:pid, 5000)", pid=pid)

        async def noticed() -> bool:
            return self.refused > 0

        assert await eventually(noticed)


@pytest.fixture
async def owner(db_clean: None, db_nullpool_engine: AsyncEngine) -> AsyncIterator[Owner]:
    async with db_nullpool_engine.connect() as admin:
        yield Owner(db_nullpool_engine, admin)


def _task(name: str) -> asyncio.Task[Any] | None:
    return next((t for t in asyncio.all_tasks() if t.get_name() == name), None)


async def _until_no_more_beats(owner: Owner) -> None:
    async def ended() -> bool:
        return _task(f"{owner.platform}.owner-key-watch") is None

    assert await eventually(ended, seconds=10), "it goes on beating"  # sleep-ok: a failure's wait


def _beat(sql: str) -> bool:
    return sql.startswith("UPDATE message_workers") and "last_seen_at >" in sql


def _stop(sql: str) -> bool:
    return sql.startswith("UPDATE message_workers") and "last_seen_at >" not in sql


@asynccontextmanager
async def _through_a_network(
    owner: Owner, poolclass: type[Pool] = NullPool
) -> AsyncIterator[Network]:
    direct = owner.engine
    async with through_a_network(direct, poolclass) as (path, owner.engine):
        try:
            yield path
        finally:
            owner.engine = direct


async def _nothing_is_left(path: Network) -> None:
    """No task of the owner key runs, and no connection is open, with the network still silent."""
    names = {t.get_name() for t in asyncio.all_tasks()}
    left = {"owner-key-work", "teams.owner-key-watch", "teams.owner-key-stop"} & names
    assert left == set(), "it returned with work still running"

    async def hung_up() -> bool:
        return path.clients == 0

    assert await eventually(hung_up), "a socket is still open"
    assert not path.let_go.is_set()


@pytest.mark.parametrize(("process", "does"), [("teams", "reader"), ("slack", "writer")])
async def test_a_starting_process_holds_its_key_and_registers(
    owner: Owner, process: str, does: str
) -> None:
    owner.platform, owner.mode = process, does
    async with owner.hold() as heartbeat:
        assert await owner.lock_holder() is not None
        platform, mode, seen = await owner.registration()
        assert (platform, mode, seen is not None) == (process, does, True)
        assert not heartbeat.lost.is_set()


@pytest.mark.parametrize(
    ("platform", "mode", "age"),
    [
        ("slack", "reader", 0),
        ("teams", "writer", 0),
        ("teams", "reader", 0),
        ("teams", "reader", 181),
        ("teams", "reader", None),
    ],
)
async def test_a_key_that_was_registered_before_is_not_started_on(
    owner: Owner, platform: str, mode: str, age: int | None
) -> None:
    """Two processes under one key would each pass for the other."""
    before = await owner.register(age, platform, mode)
    with pytest.raises(RuntimeError, match="owner key is already registered"):
        async with owner.hold():
            pytest.fail("the process went on to connect")
    assert await owner.registration() == before
    assert await owner.lock_holder() is None


async def test_of_two_starts_on_one_key_one_wins(owner: Owner) -> None:
    done = asyncio.Event()

    async def start(owner: Owner) -> str:
        try:
            async with owner.hold():
                served.append(1)
                await done.wait()
                return "served"
        except RuntimeError as refused:
            done.set()  # The winner goes on until the other has failed.
            return str(refused)

    served: list[int] = []
    other = Owner(sibling_nullpool_engine(owner.engine), owner.admin)  # An engine for each key.
    other.key = owner.key
    async with hang_limit("the loser to fail while the winner holds the key"):
        ended = await asyncio.gather(start(owner), start(other))
    assert sorted(ended) == ["owner key is held by another process", "served"]
    assert served == [1]


async def test_a_start_that_takes_too_long_serves_nothing(owner: Owner) -> None:
    assert inspect.signature(hold_owner_key).parameters["start_s"].default == 30
    owner.start_s = 0.01

    async def never() -> None:
        await asyncio.Event().wait()

    owner.connecting = never
    with pytest.raises(TimeoutError):
        async with owner.hold():
            pytest.fail("the process went on to connect")
    owner.connecting = None
    assert await owner.registration() is None
    assert await owner.lock_holder() is None


@pytest.mark.parametrize(
    ("takes", "confirmed"), [(3, [1000.0, 1000.0, 1003.0]), (6, [1000.0, 1000.0, 1000.0])]
)
async def test_a_beat_counts_from_when_it_was_sent_and_only_if_it_was_in_time(
    owner: Owner, monkeypatch: pytest.MonkeyPatch, takes: int, confirmed: list[float]
) -> None:
    """Six seconds are over the limit of five, though the answer is there."""
    seen: list[float | None] = []
    enough = asyncio.Event()

    async def slow_beat(session: AsyncSession, *, owner_key: int, silent_for_s: float) -> bool:
        seen.append(heartbeat.confirmed_at)
        if len(seen) == 3:
            enough.set()
        owner.now += takes
        return await beat_worker(session, owner_key=owner_key, silent_for_s=silent_for_s)

    monkeypatch.setattr(process_owner, "beat_worker", slow_beat)
    async with owner.hold() as heartbeat:
        first, holder = (await owner.registration())[2], await owner.lock_holder()
        async with hang_limit("three beats"):
            await enough.wait()
        assert (await owner.registration())[2] > first, "others see it too"
        assert await owner.lock_holder() == holder, "the connection is as good as before"
    assert seen[:3] == confirmed


async def test_a_dropped_connection_neither_kills_the_process_nor_loses_its_key(
    owner: Owner,
) -> None:
    sent: list[str] = []

    def statement(_connection: object, _cursor: object, sql: str, *_: object) -> None:
        sent.append(sql)

    async with owner.hold() as heartbeat:
        first = await owner.lock_holder()
        await owner.lose_connection()
        assert await owner.lock_holder() is None
        assert await owner.alive(), "its heartbeat is recent"

        event.listen(owner.engine.sync_engine, "before_cursor_execute", statement)
        owner.down = False

        async def relocked() -> bool:
            return await owner.lock_holder() not in (None, first)

        assert await eventually(relocked), "a new connection holds the key"
        assert not heartbeat.lost.is_set()
    event.remove(owner.engine.sync_engine, "before_cursor_execute", statement)
    mine = [sql for sql in sent if "statement_timeout" in sql or "try_adv" in sql or _beat(sql)]
    assert "statement_timeout" in mine[0], "the server's own limit comes first"
    assert _beat(mine[1]) and "pg_try_advisory_lock" in mine[2], "and a beat before the key"


async def test_a_key_the_server_still_holds_is_taken_once_it_is_free(owner: Owner) -> None:
    """The network drops; the server has not noticed, so the old session keeps the lock."""
    owner.beat_s = 600  # A beat cut off on a slow machine would reconnect, and try the lock then.
    async with owner.hold() as heartbeat, owner.engine.connect() as old_session:
        await owner.lose_connection()
        await old_session.execute(text("SELECT pg_advisory_lock(:key)"), {"key": owner.key})
        old = await owner.lock_holder()
        before = (await owner.registration())[2]
        with structlog.testing.capture_logs() as logs:
            owner.down = False

            async def beats() -> bool:
                return (await owner.registration())[2] > before

            async def said_so() -> bool:
                return {"event": "teams.owner_key.still_held", "log_level": "info"} in logs

            assert await eventually(said_so)
        assert await eventually(beats), "its heartbeat alone keeps it alive"
        assert await owner.lock_holder() == old and not heartbeat.lost.is_set()
        await old_session.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner.key})

        async def taken_again() -> bool:
            return await owner.lock_holder() not in (None, old)

        assert await eventually(taken_again)


async def test_a_process_paused_for_too_long_gives_up_with_its_database_in_reach(
    owner: Owner,
) -> None:
    """Its connection and lock survived the pause: only its own clock tells."""
    async with owner.hold() as heartbeat:
        owner.now += 200
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()
        assert await owner.lock_holder() is not None
        assert await owner.alive(), "to others nothing has changed"
        await _until_no_more_beats(owner)


@pytest.mark.parametrize("paused", ["while-connecting", "after-the-beat"])
async def test_a_process_paused_during_a_reconnect_does_not_take_its_key_again(
    owner: Owner, paused: str
) -> None:
    async with owner.hold() as heartbeat:
        await owner.lose_connection()
        before = await owner.registration()

        async def pause() -> None:
            if paused == "while-connecting":
                owner.now += 200
            else:
                pauses.append(200)

        pauses: list[int] = []

        def after(_connection: object, _cursor: object, sql: str, *_: object) -> None:
            while pauses and _beat(sql):
                owner.now += pauses.pop()

        event.listen(owner.engine.sync_engine, "after_cursor_execute", after)
        owner.connecting, owner.down = pause, False
        try:
            async with hang_limit("the loss"):
                await heartbeat.lost.wait()
        finally:
            event.remove(owner.engine.sync_engine, "after_cursor_execute", after)
            owner.connecting = None
        assert await owner.lock_holder() is None
        beaten = await owner.registration() != before
        assert beaten is (paused == "after-the-beat")


@pytest.mark.parametrize("severed", [False, True], ids=["hang-up-arrives", "severed"])
@pytest.mark.parametrize("at", ["request", "answer"])
async def test_a_beat_that_stalls_costs_the_process_its_connection_and_no_more(
    owner: Owner, at: str, severed: bool
) -> None:
    """The database is in reach: the next beat goes through while the first is still stuck."""
    owner.beat_s = 0.5
    async with _through_a_network(owner) as path, owner.hold() as heartbeat:
        first = await owner.lock_holder()
        path.stall(_beat, at, severed=severed)
        async with hang_limit("a beat to stall"):
            await path.held.wait()
        owner.now += 139

        async def beat_again() -> bool:
            return (heartbeat.confirmed_at or 0) >= 1139

        assert await eventually(beat_again), "on a new connection"
        assert not heartbeat.lost.is_set() and not path.let_go.is_set()
        assert path.clients == 1, "the stalled one is closed"

        async def holds_its_key() -> bool:
            return await owner.lock_holder() not in (None, first)

        if severed:  # The server knows nothing of it: the old session keeps the key.
            assert await owner.lock_holder() == first
        else:
            assert await eventually(holds_its_key)


async def test_a_beat_that_runs_but_never_commits_does_not_block_the_next(owner: Owner) -> None:
    """Only its Sync is held back, and the hang-up: the row stays locked in the old session."""
    if await owner.ask("SELECT 1 FROM pg_settings WHERE name = 'transaction_timeout'") is None:
        pytest.skip("the server has no transaction_timeout, which PostgreSQL 17 brought")
    owner.beat_s = 1
    async with _through_a_network(owner) as path, owner.hold() as heartbeat:
        first = await owner.lock_holder()
        path.stall(_beat, "sync", severed=True)
        async with hang_limit("a beat to stall"):
            await path.held.wait()

        async def row_is_locked() -> bool:
            row = "SELECT 1 FROM message_workers WHERE owner_key = :key FOR UPDATE SKIP LOCKED"
            return await owner.ask(row) is None

        assert await eventually(row_is_locked)
        owner.now += 100

        async def beat_again() -> bool:
            return (heartbeat.confirmed_at or 0) >= 1100

        assert await eventually(beat_again), "on a new connection"

        async def holds_its_key() -> bool:
            return await owner.lock_holder() not in (None, first)

        assert await eventually(holds_its_key), "the server ended the old session"
        assert not heartbeat.lost.is_set() and not path.let_go.is_set()


async def test_a_beat_that_arrives_after_the_loss_counts_for_others_only(owner: Owner) -> None:
    assert inspect.signature(hold_owner_key).parameters["beat_s"].default == 5
    owner.beat_s, owner.tick = 0.5, 1e-6  # No two beats start at the same time.
    async with _through_a_network(owner) as path, owner.hold() as heartbeat:
        start = heartbeat.confirmed_at or 0

        async def beat_before() -> bool:
            return (heartbeat.confirmed_at or 0) > start

        # The first one on a connection is prepared there too, which starts the server's limit.
        assert await eventually(beat_before)
        path.stall(_beat, "request", severed=True)
        async with hang_limit("a beat to stall"):
            await path.held.wait()
        owner.down = True
        confirmed, before = heartbeat.confirmed_at, (await owner.registration())[2]
        owner.now += 139

        async def abandoned() -> bool:
            return owner.refused > 0

        assert await eventually(abandoned), "it tries another connection"
        assert path.clients == 0
        assert heartbeat.confirmed_at == confirmed and not heartbeat.lost.is_set()
        assert (await owner.registration())[2] == before
        owner.now += 1
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()

        path.let_go.set()

        async def arrived() -> bool:
            return (await owner.registration())[2] > before

        assert await eventually(arrived), "the server runs it all the same"
        assert heartbeat.confirmed_at == confirmed
        assert heartbeat.lost.is_set() and await owner.alive()
        await _until_no_more_beats(owner)


async def test_a_beat_counts_though_taking_the_key_again_stalls(owner: Owner) -> None:
    owner.beat_s = 0.5
    async with _through_a_network(owner) as path, owner.hold() as heartbeat:
        await owner.lose_connection()
        owner.now += 100
        path.stall(lambda sql: "pg_try_advisory_lock" in sql, "request")
        owner.down = False
        async with hang_limit("the lock to stall"):
            await path.held.wait()
        assert heartbeat.confirmed_at == 1100


async def test_a_key_that_expired_never_comes_back(owner: Owner) -> None:
    """The database's clock decides, whatever this process's own says."""
    async with owner.hold() as heartbeat:
        await owner.lose_connection()
        await owner.ask(
            """UPDATE message_workers SET last_seen_at = clock_timestamp() - interval '181 seconds'
               WHERE owner_key = :key"""
        )
        expired = await owner.registration()
        owner.down = False
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()
        assert await owner.lock_holder() is None, "the grace is checked before the lock"
        assert not await owner.alive()
        assert await owner.registration() == expired


@pytest.mark.parametrize("give_up_s", [140, 40])
async def test_a_process_without_a_database_gives_up_when_told_to(
    owner: Owner, give_up_s: int
) -> None:
    owner.give_up_s = give_up_s
    async with owner.hold() as heartbeat:
        await owner.lose_connection()
        owner.now += give_up_s - 1
        seen = owner.refused

        async def tried_again() -> bool:
            return owner.refused > seen + 1

        assert await eventually(tried_again)
        assert not heartbeat.lost.is_set()
        owner.now += 1
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()


@pytest.mark.parametrize("limit", [140, 180])
@pytest.mark.parametrize(("past_limit", "accepted"), [(-1, True), (1, False)])
async def test_a_beat_after_a_long_silence_is_the_last_one_when_refused(
    owner: Owner, monkeypatch: pytest.MonkeyPatch, limit: int, past_limit: int, accepted: bool
) -> None:
    owner.silent_for_s = limit
    answers: list[bool] = []

    async def beat(session: AsyncSession, *, owner_key: int, silent_for_s: float) -> bool:
        if not answers:
            await session.execute(
                text("""UPDATE message_workers SET last_seen_at =
                        clock_timestamp() - CAST(:age AS integer) * interval '1 second'
                        WHERE owner_key = :key"""),
                {"age": limit + past_limit, "key": owner_key},
            )
        answers.append(await beat_worker(session, owner_key=owner_key, silent_for_s=silent_for_s))
        return answers[-1]

    monkeypatch.setattr(process_owner, "beat_worker", beat)
    async with owner.hold() as heartbeat:

        async def answered() -> bool:
            return len(answers) >= (3 if accepted else 1)

        assert await eventually(answered)
        if accepted:
            assert answers[:3] == [True, True, True] and not heartbeat.lost.is_set()
            return
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()
        assert not heartbeat.fresh(within_s=limit, clock=lambda: owner.now), "though it just beat"
        await _until_no_more_beats(owner)
        assert answers == [False], "nothing is sent after it"
    assert owner.exits == [1], "it gave up once"


@pytest.mark.parametrize("answered", [True, False], ids=["answered-late", "hangs"])
async def test_a_beat_in_flight_at_the_limit_does_not_put_the_loss_off(
    owner: Owner, monkeypatch: pytest.MonkeyPatch, answered: bool
) -> None:
    """It starts just before 140 seconds of silence and is still out at 140."""
    owner.beat_s = 600  # Its own limit must not end it here.
    entered, last = asyncio.Event(), asyncio.Event()

    async def beat(session: AsyncSession, *, owner_key: int, silent_for_s: float) -> bool:
        if not last.is_set():
            entered.set()
            await last.wait()  # Its answer never comes in time to count.
            raise ConnectionResetError
        owner.now += 0.1
        if not answered:
            await asyncio.Event().wait()
        return await beat_worker(session, owner_key=owner_key, silent_for_s=silent_for_s)

    monkeypatch.setattr(process_owner, "beat_worker", beat)
    async with owner.hold() as heartbeat:
        async with hang_limit("a beat"):
            await entered.wait()
        confirmed = heartbeat.confirmed_at
        owner.now += 139.9
        last.set()
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()
        assert heartbeat.confirmed_at == confirmed == 1000
        await _until_no_more_beats(owner)
    assert owner.exits == [1]


async def test_a_process_whose_registration_is_gone_stops_and_does_not_register_again(
    owner: Owner,
) -> None:
    async with owner.hold() as heartbeat:
        await owner.ask("DELETE FROM message_workers WHERE owner_key = :key")
        async with hang_limit("the loss"):
            await heartbeat.lost.wait()
        assert await owner.registration() is None
        assert await owner.lock_holder() is not None, "it keeps a lock it holds while it drains"
    assert await owner.lock_holder() is None


async def test_a_clean_stop_is_recorded_before_the_key_is_free(owner: Owner) -> None:
    """Committed, not only written: a successor that gets the key must see the stop."""

    async def process() -> None:
        async with owner.hold():
            path.stall(lambda sql: "pg_advisory_unlock" in sql, "request", severed=True)

    async with _through_a_network(owner) as path:
        running = asyncio.create_task(process())
        async with hang_limit("the unlock to stall"):
            await path.held.wait()
        assert tuple(await owner.registration()) == ("teams", "reader", None)
        assert await owner.lock_holder() is not None
        path.let_go.set()
        async with hang_limit("the stop"):
            await running
    assert await owner.lock_holder() is None
    assert not await owner.alive(), "a successor need not wait out the grace"


async def test_a_stop_lets_a_running_beat_finish(
    owner: Owner, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cutting it off would drop the connection, and the key with it, before the stop."""
    entered, leave = asyncio.Event(), asyncio.Event()
    holders: list[int | None] = []

    async def stop(session: AsyncSession, *, owner_key: int) -> None:
        holders.append(await owner.lock_holder())
        await stop_worker(session, owner_key=owner_key)

    monkeypatch.setattr(process_owner, "stop_worker", stop)

    async def process() -> None:
        async with owner.hold():
            entered.set()
            await leave.wait()

    running = asyncio.create_task(process())
    try:
        async with hang_limit("the start"):
            await entered.wait()
        first = await owner.lock_holder()
        async with owner.engine.connect() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM message_workers WHERE owner_key = :key FOR UPDATE"),
                {"key": owner.key},
            )
            pid = await blocker.scalar(text("SELECT pg_backend_pid()"))

            async def beat_waits() -> bool:
                row = await owner.ask(
                    "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))",
                    pid=pid,
                )
                return row[0] > 0

            assert await eventually(beat_waits)
            watcher = _task("teams.owner-key-watch")
            assert watcher is not None
            leave.set()

            async def stopping() -> bool:
                return _task("teams.owner-key-stop") is not None

            assert await eventually(stopping)
            assert watcher.cancelling() == 0 and await beat_waits(), "the stop cut the beat off"
            await blocker.rollback()
        async with hang_limit("the stop"):
            await running
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
    assert holders == [first], "the connection that took the key still held it"
    assert (await owner.registration())[2] is None


async def test_a_stop_that_hangs_is_given_up_in_time_and_not_recorded(
    owner: Owner, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Behind a beat that waits for a row lock, or waiting for it itself."""
    assert inspect.signature(hold_owner_key).parameters["stop_s"].default == 5
    blocks: dict[int, Callable[[], Awaitable[None]]] = {}

    async def stop(session: AsyncSession, *, owner_key: int) -> None:
        await blocks[owner_key]()
        await stop_worker(session, owner_key=owner_key)

    monkeypatch.setattr(process_owner, "stop_worker", stop)

    async def process(owner: Owner, hung: str) -> None:
        owner.stop_s = 0.3
        owner.beat_s = 5 if hung == "beat" else 1
        async with owner.engine.connect() as blocker:

            async def block() -> None:
                await blocker.execute(
                    text("SELECT 1 FROM message_workers WHERE owner_key = :key FOR UPDATE"),
                    {"key": owner.key},
                )

            async def beat_waits() -> bool:
                pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
                row = await owner.ask(
                    "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))",
                    pid=pid,
                )
                return row[0] > 0

            blocks[owner.key] = block
            async with owner.hold():
                if hung == "beat":
                    await block()
                    assert await eventually(beat_waits)

            async def key_is_free() -> bool:
                return await owner.lock_holder() is None

            if hung == "stop":  # The server ends it by itself, at the limit of a beat.
                assert await eventually(key_is_free), "while the row is still locked"
        assert (await owner.registration())[2] is not None, "no stop is recorded"

    with structlog.testing.capture_logs() as logs:
        async with owner.engine.connect() as admin:
            other = Owner(sibling_nullpool_engine(owner.engine), admin)
            await asyncio.gather(process(owner, "beat"), process(other, "stop"))
    # Both stops hit their own deadline, including the one waiting for the beat.
    assert [entry["event"] for entry in logs if entry["event"].startswith("teams.owner_key.")] == [
        "teams.owner_key.stop_abandoned",
        "teams.owner_key.stop_abandoned",
    ]


@pytest.mark.parametrize(
    ("hung", "at", "recorded"),
    [(_beat, "request", False), (_stop, "request", False), (_stop, "answer", True)],
    ids=["beat", "stop", "stop-answered-too-late"],
)
async def test_a_stop_that_the_network_swallows_leaves_nothing_running(
    owner: Owner, hung: Callable[[str], bool], at: str, recorded: bool
) -> None:
    """A task that waits for ever would keep the event loop, and the process, from ending. The
    beat may take 5 s, the stop far less."""
    owner.stop_s = 0.2 if hung is _beat else 1  # Time for the stop to be sent on a slow machine.
    async with _through_a_network(owner) as path:
        async with owner.hold():
            path.stall(hung, at, severed=True)
            if hung is _beat:
                async with hang_limit("a beat to stall"):
                    await path.held.wait()
        assert path.held.is_set()
        await _nothing_is_left(path)
        assert ((await owner.registration())[2] is None) is recorded


@pytest.mark.parametrize("when", ["start", "reconnect"])
async def test_a_connection_that_stalls_while_it_opens_is_given_up(owner: Owner, when: str) -> None:
    """The driver asks the server questions of its own first; nobody holds the connection yet."""
    owner.start_s, owner.beat_s = 0.5, 0.5
    async with _through_a_network(owner) as path:
        if when == "start":
            path.stall(lambda sql: bool(sql), "request", severed=True)
            with pytest.raises(TimeoutError):
                async with owner.hold():
                    pytest.fail("the process went on to connect")
            await _nothing_is_left(path)
            return
        async with owner.hold() as heartbeat:
            await owner.lose_connection()
            owner.now += 100
            path.stall(lambda sql: bool(sql), "request", severed=True)
            owner.down = False

            async def beat_again() -> bool:
                return (heartbeat.confirmed_at or 0) >= 1100

            assert await eventually(beat_again), "on the connection after it"
            assert path.held.is_set()
        await _nothing_is_left(path)


async def test_a_process_cancelled_again_and_again_leaves_nothing_running(owner: Owner) -> None:
    async def process() -> None:
        async with owner.hold():
            path.stall(_beat, "answer", severed=True)
            await asyncio.Event().wait()

    async with _through_a_network(owner, AsyncAdaptedQueuePool) as path:
        running = asyncio.create_task(process())
        async with hang_limit("a beat to stall"):
            await path.held.wait()
        while not running.done():
            running.cancel()
            await asyncio.sleep(0)
        pool = owner.engine.sync_engine.pool
        assert isinstance(pool, QueuePool) and pool.checkedout() == 0, "no connection is kept"

        async def ended() -> bool:
            return _task("owner-key-work") is None and _task("teams.owner-key-watch") is None

        assert await eventually(ended)
        await _nothing_is_left(path)


def test_a_heartbeat_is_fresh_until_its_limit_and_never_after_a_loss() -> None:
    heartbeat = OwnerHeartbeat(confirmed_at=1000.0)
    assert heartbeat.fresh(within_s=140, clock=lambda: 1139.0)
    assert not heartbeat.fresh(within_s=140, clock=lambda: 1140.0)
    heartbeat.lost.set()
    assert not heartbeat.fresh(within_s=140, clock=lambda: 1000.0)
    assert not OwnerHeartbeat().fresh(within_s=140), "it never beat"


async def test_a_lost_process_exits_whatever_it_is_doing(owner: Owner) -> None:
    """Nobody listens for the loss here, as while a process still starts or already cleans up."""
    limits = inspect.signature(hold_owner_key).parameters
    assert limits["hard_exit_s"].default == 100
    assert limits["hard_exit"].default is inspect.Parameter.empty, "each caller hands its own in"

    async def exited() -> bool:
        return owner.exits == [1]

    async with owner.hold():
        owner.now += 140
        assert await eventually(exited)
        await _until_no_more_beats(owner)
    assert owner.exits == [1]


async def test_a_loss_is_told_and_limited_though_its_log_is_broken(owner: Owner) -> None:
    steps: list[str] = []

    async def exited() -> bool:
        return owner.exits == [1]

    async with owner.hold() as heartbeat:
        watch = _task("teams.owner-key-watch")
        assert watch is not None
        with _a_broken_log(steps):
            owner.now += 140
            async with hang_limit("the loss"):
                await heartbeat.lost.wait()
            assert await eventually(exited)
        assert watch.done() and watch.exception() is None
    assert steps


async def test_a_clean_stop_forces_no_exit(owner: Owner) -> None:
    async with owner.hold():
        owner.now += 139
    assert _task("teams.owner-key-watch") is None
    assert owner.exits == []


async def test_a_loss_begins_the_shutdown() -> None:
    lost = asyncio.Event()
    calls: list[str] = []
    watching = asyncio.create_task(stop_on_owner_loss(lost, lambda: calls.append("stop")))
    await asyncio.sleep(0)
    assert calls == []
    lost.set()
    await watching
    assert calls == ["stop"]


async def test_an_engine_whose_network_went_silent_closes_in_time(
    owner: Owner, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The driver says goodbye on a pooled connection and waits for an answer without a limit."""
    async with _through_a_network(owner, AsyncAdaptedQueuePool) as path:
        async with owner.engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
        path.go_dark()
        with monkeypatch.context() as limits, capture_logs() as logs:
            limits.setattr(process_owner, "ENGINE_CLOSE_S", 60)  # the one that is given counts
            closing = asyncio.create_task(close_engine(owner.engine, "app", limit_s=0.05))
            await asyncio.wait({closing}, timeout=5)  # sleep-ok: a failure's wait
        ended = closing.done()
        path.let_go.set()  # so that a close without a limit ends too
        await closing
        assert ended, "it waited for the network"
    assert [(line["event"], line["engine"]) for line in logs] == [
        ("process_owner.engine_close_timed_out", "app")
    ]


def test_a_stop_is_limited_from_its_first_sign_and_a_loss_can_only_shorten_it() -> None:
    timers: list[float] = []
    hard_exit = HardExit(lambda _: None, later=lambda after, _: timers.append(after))
    hard_exit.begin()
    hard_exit.begin()
    assert timers == [100]
    hard_exit.begin(200)
    assert timers == [100], "a stop under way gets no more time"
    hard_exit.begin(50)
    assert timers == [100, 50]
    unarmed = HardExit(later=lambda after, _: timers.append(after))
    unarmed.begin()
    unarmed.now()
    assert timers == [100, 50], "a test that runs a service sets no timer, and goes on"


def test_a_stop_is_limited_though_its_log_is_broken() -> None:
    steps: list[str] = []
    with _a_broken_log(steps):
        HardExit(lambda _: None, later=lambda *_: steps.append("timer")).begin()
    assert steps == ["timer", "log"]


@pytest.mark.parametrize(
    ("left", "limit_s", "code"), [("a thread", 0.2, 1), ("a task", 0.2, 1), ("nothing", 20, 0)]
)
def test_what_is_left_after_main_does_not_keep_the_process(
    left: str, limit_s: float, code: int
) -> None:
    """Python waits for both without a limit, when the event loop's own timers are gone or
    nobody can add one. One that leaves nothing ends at once, with its own code. Only a real
    process shows that."""
    script = f"""
import asyncio, os, threading
from daimon.core.process_owner import HardExit

async def deaf():
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pass

async def main():
    async with HardExit(os._exit, limit_s={limit_s}).leaving():
        if {left!r} == "a thread":
            threading.Thread(target=threading.Event().wait).start()
        elif {left!r} == "a task":
            main.task = asyncio.create_task(deaf())
            await asyncio.sleep(0)

asyncio.run(main())
"""
    ended = subprocess.run([sys.executable, "-c", script], timeout=30, check=False)
    assert ended.returncode == code
