"""How a chat process holds its owner key, shows that it is alive, and stops when it cannot.

One rule for every platform: the key and the heartbeat share a connection, a process that
fell silent never comes back, and one that gave up is made to exit.

The exit after a loss needs a running event loop. A bound in wall time, for a process that is
paused, takes a supervisor outside it. A lock ends with its connection as the server sees it:
cut off by the network, it can outlast the grace, and nobody takes over before it is released.

Any process that stops also comes to its end: `close_engine` waits for no silent connection,
and `HardExit` ends what still hangs.
"""

from __future__ import annotations

import asyncio
import math
import os
import threading
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Literal

import structlog
from daimon.core.stores.message_workers import beat_worker, register_worker, stop_worker
from daimon.core.stores.worker_ownership import (
    OWNER_HARD_EXIT_S,
    OWNER_PROBE_INTERVAL_S,
    OWNER_PROBE_TIMEOUT_S,
    OWNER_RETRY_BUDGET_S,
)
from sqlalchemy import AdaptedConnection, event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

log = structlog.get_logger()

# How long a task may take to end once its connection is cut. It has nothing left to wait for;
# one that takes longer is logged and left behind, so that its caller still returns in time.
CUT_TASK_WAIT_S = 1
# How long an engine has to close. To close a pooled connection the driver waits, without a
# limit of its own, until the server hangs up; over a network that went silent that never comes.
ENGINE_CLOSE_S = 2.0


@dataclass
class OwnerHeartbeat:
    """What this process knows about its own liveness (`hold_owner_key`)."""

    # `time.monotonic()` just before the last committed beat was sent: never later than
    # the database's own time for it. None until the first one.
    confirmed_at: float | None = None
    # Set once, for good, when this process must stop: others may soon count it as dead.
    lost: asyncio.Event = field(default_factory=asyncio.Event)

    def silent_for(self, *, clock: Callable[[], float] = time.monotonic) -> float:
        """Seconds since the last committed beat; without one, longer than any limit."""
        return math.inf if self.confirmed_at is None else clock() - self.confirmed_at

    def fresh(
        self,
        *,
        within_s: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> bool:
        """Whether nobody can count this process as dead yet, as far as it knows."""
        return not self.lost.is_set() and self.silent_for(clock=clock) < within_s


async def wait_for_end(task: asyncio.Task[Any]) -> None:
    """Wait for a task whose connection is cut: nothing it awaits is left to come.

    A caller cancelled meanwhile, again and again too, first waits to the end: what it cleans
    up here would otherwise be left behind.
    """
    now = asyncio.get_running_loop().time
    until, again = now() + CUT_TASK_WAIT_S, None
    while not task.done() and (left := until - now()) > 0:
        try:
            await asyncio.wait({task}, timeout=left)
        except asyncio.CancelledError as cancelled:
            again = cancelled
    if not task.done():
        log.error("process_owner.work_left", task=task.get_name())
    elif not task.cancelled():
        task.exception()  # Seen: how it failed no longer matters.
    if again is not None:
        raise again


async def _within[T](
    limit_s: float,
    work: Coroutine[Any, Any, T],
    cut: Callable[[], None],
    *,
    name: str = "owner-key-work",
) -> T:
    """The result of `work`, or a TimeoutError once it has run for `limit_s`.

    `cut` drops its connection, and comes before the cancel. A cancelled statement first
    waits for the server's answer without a limit, for ever when the network drops
    everything, and neither `asyncio.timeout` nor a second cancel closes its socket. Both are
    given at once, so a caller cancelled in here leaves nothing running either.
    """
    task = asyncio.create_task(work, name=name)
    try:
        await asyncio.wait({task}, timeout=limit_s)
        if task.done():
            return task.result()
    finally:
        if not task.done():
            cut()
            task.cancel()
            await wait_for_end(task)
    raise TimeoutError


async def close_engine(engine: AsyncEngine, name: str, *, limit_s: float | None = None) -> None:
    """Close an engine as its process ends, within `limit_s` or else `ENGINE_CLOSE_S`.

    An engine that fails to close raises nothing: the process keeps the error or the exit code
    that it ends with. What is still open then closes with the process.
    """
    limit = ENGINE_CLOSE_S if limit_s is None else limit_s
    try:
        await _within(limit, engine.dispose(), lambda: None, name=f"{name}-engine-close")
    except TimeoutError:
        log.warning("process_owner.engine_close_timed_out", engine=name)
    except Exception:
        log.warning("process_owner.engine_close_failed", engine=name, exc_info=True)


def _in_a_thread(delay_s: float, work: Callable[[], object]) -> None:
    timer = threading.Timer(delay_s, work)
    timer.daemon = True  # It must not keep alive the process that it is there to end.
    timer.start()


@dataclass
class HardExit:
    """Ends a process that has begun to stop and does not come to its end.

    The last resort, for work without a limit of its own. It runs in a thread: after `main`
    Python still waits for the tasks and threads that are left, and the event loop's timers are
    gone by then. Nothing cancels it, and it ends with the process. Without `exit_process` it
    does nothing: only a service's own start hands in the real one.
    """

    exit_process: Callable[[int], object] | None = None
    limit_s: float = OWNER_HARD_EXIT_S
    later: Callable[[float, Callable[[], object]], object] = _in_a_thread
    _ends_at: float = math.inf

    def begin(self, limit_s: float | None = None) -> None:
        """The process stops from now on. Said again, this only ever brings the end forward."""
        limit = self.limit_s if limit_s is None else limit_s
        ends_at = time.monotonic() + limit
        if self.exit_process is None or ends_at >= self._ends_at:
            return
        self._ends_at = ends_at
        self.later(limit, partial(self.exit_process, 1))
        # After the timer: a log whose reader hangs blocks, and one whose reader is gone raises.
        with suppress(Exception):
            log.info("process_owner.stop_began", limit_s=limit)

    def now(self) -> None:
        """The process ends here, whatever it still runs."""
        if self.exit_process is not None:
            self.exit_process(1)

    @asynccontextmanager
    async def leaving(self) -> AsyncIterator[None]:
        """However the block is left, by an error too, the process stops from there on."""
        try:
            yield
        finally:
            self.begin()


@dataclass
class OwnerConnection:
    """A connection that carries session locks, and that can be cut at any moment.

    `engine` must be its own: another connection opened on it at the same moment could be
    taken for this one, and cut in its place.
    """

    engine: AsyncEngine
    # Held by whoever uses the connection, where several do.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _connection: AsyncConnection | None = None
    _driver: Any = None
    _open: bool = False

    @property
    def usable(self) -> AsyncConnection | None:
        """The connection, or None from the moment it is cut or broke. SQLAlchemy would quietly
        open another in its place at the next statement, which holds none of the locks."""
        connection = self._connection
        if not self._open or connection is None or connection.invalidated or connection.closed:
            return None
        return connection

    async def open(self) -> AsyncConnection:
        # First in line: before it is handed over, a new connection already asks the server
        # questions of its own, which can stall like any other.
        pool = self.engine.sync_engine
        event.listen(pool, "connect", self._opened, insert=True)
        try:
            self._connection = await self.engine.connect()
        finally:
            event.remove(pool, "connect", self._opened)
        self._driver = (await self._connection.get_raw_connection()).driver_connection
        self._open = True
        return self._connection

    def _opened(self, connection: AdaptedConnection, _record: object) -> None:
        self._driver = connection.driver_connection

    def cut(self) -> None:
        """Drop the connection at once: a statement in flight fails, nothing is waited for."""
        self._open = False
        if self._driver is not None:
            self._driver.terminate()

    async def drop(self) -> None:
        self.cut()
        connection, self._connection, self._driver = self._connection, None, None
        if connection is not None:
            await wait_for_end(asyncio.create_task(_release(connection), name="owner-key-release"))

    async def close(self) -> None:
        """Give the connection back to the pool, for good: never `open` this handle again (a
        pooled reopen pings before `cut` can reach it). Unlock its session locks first: they
        stay with it. The handle is kept until the close returns, so a stalled close can be cut."""
        self._open = False
        if self._connection is not None:
            await self._connection.close()
        self._connection = self._driver = None

    async def within[T](self, limit_s: float, work: Coroutine[Any, Any, T], *, name: str) -> T:
        """The result of `work` on this connection, which is cut at the limit (`_within`)."""
        return await _within(limit_s, work, self.cut, name=name)

    async def alone[T](
        self, limit_s: float, work: Callable[[], Coroutine[Any, Any, T]], *, name: str
    ) -> T:
        """`within` for one of several users of this connection, the wait for `lock` included.

        One that is still waiting at the limit cuts nothing: the statement is another's.
        """
        using = False

        async def turn() -> T:
            nonlocal using
            async with self.lock:
                using = True
                try:
                    return await work()
                finally:
                    using = False

        return await _within(limit_s, turn(), lambda: self.cut() if using else None, name=name)


@dataclass
class _Line(OwnerConnection):
    """The connection that carries the owner key.

    Each statement commits by itself, on the server, when it has run. With a commit of its
    own, a beat whose network stopped in between would leave the registration locked, and
    every later beat waiting behind it. One statement is all a registration, a beat or a stop
    needs.
    """

    owner_key: int = field(kw_only=True)
    locked: bool = False

    async def open(self) -> AsyncConnection:
        connection = await super().open()
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        return connection

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        assert self._connection is not None
        async with AsyncSession(self._connection) as session, session.begin():
            yield session

    async def _ask(self, sql: str, **params: object) -> object:
        async with self.session() as session:
            return await session.scalar(text(sql), params)

    async def limit(self, seconds: float) -> None:
        """Have the server end a statement that waits longer, even with nobody left to hear it.

        A statement commits at the protocol's Sync, which the network can hold back after the
        rest: its row stays locked, and only a limit on the transaction ends that. Twice as
        long, or it would come before the statement's own. PostgreSQL 17 and later have it.
        """
        await self._ask(
            """SELECT set_config(name, CASE name WHEN 'statement_timeout' THEN :ms ELSE :twice END,
                                 false)
               FROM pg_settings WHERE name IN ('statement_timeout', 'transaction_timeout')""",
            ms=str(math.ceil(seconds * 1000)),
            twice=str(math.ceil(seconds * 2000)),
        )

    async def try_lock(self) -> bool:
        self.locked = bool(await self._ask("SELECT pg_try_advisory_lock(:key)", key=self.owner_key))
        return self.locked

    async def unlock(self) -> None:
        await self._ask("SELECT pg_advisory_unlock(:key)", key=self.owner_key)

    async def drop(self) -> None:
        self.locked = False
        await super().drop()


async def _release(connection: AsyncConnection) -> None:
    with suppress(Exception):
        await connection.invalidate()
        await connection.close()


@asynccontextmanager
async def hold_owner_key(
    engine: AsyncEngine,
    owner_key: int,
    platform: str,
    mode: Literal["reader", "writer"],
    *,
    give_up_s: float,
    silent_for_s: float,
    start_s: float = OWNER_RETRY_BUDGET_S,
    interval_s: float = OWNER_PROBE_INTERVAL_S,
    beat_s: float = OWNER_PROBE_TIMEOUT_S,
    stop_s: float = OWNER_PROBE_TIMEOUT_S,
    hard_exit_s: float = OWNER_HARD_EXIT_S,
    exit_process: Callable[[int], object] = os._exit,
    clock: Callable[[], float] = time.monotonic,
) -> AsyncIterator[OwnerHeartbeat]:
    """Hold `owner_key` as a session advisory lock and beat on the same connection, for life.

    `engine` must be this key's own: another connection opened on it at the same moment could
    be taken for this one, and cut in its place.

    Others count this process as alive while it holds the lock or its last beat is
    inside the grace, so a dropped connection alone costs nothing: the next beat
    opens another and takes the key again. A process that could not beat for
    `give_up_s` by its own clock, or that the database refuses because it was silent
    for `silent_for_s`, sets `lost` and never beats again. Each platform states both;
    neither may exceed the grace, after which others take its messages.

    A beat that takes longer than `beat_s` is not counted here, though the server may have
    run it. Others then see this process alive for the grace after it, and leave what it had
    waiting for that long.

    From the moment of a loss the process has `hard_exit_s` left, whatever it is doing:
    `exit_process` is set then and never cancelled, because a shutdown can wait on work
    that has no limit of its own, and must not run on beside its successor. A clean exit
    marks the process stopped, so that a successor need not wait out the grace. All of
    the exit, a beat still running included, has `stop_s`: past that the connection is cut,
    and unless the stop had reached the server a successor does wait.
    """
    line = _Line(engine, owner_key=owner_key)

    async def start() -> None:
        """Take the key, then register, before anything can be claimed under it.

        Only a key nobody has used: one that is locked or registered is another process's.
        """
        await line.open()
        if not await line.try_lock():
            raise RuntimeError("owner key is held by another process")
        async with line.session() as session:
            registered = await register_worker(
                session, owner_key=owner_key, platform=platform, mode=mode
            )
        if not registered:
            raise RuntimeError("owner key is already registered")
        await line.limit(beat_s)

    started = clock()
    try:
        # Nothing is owned yet, so a slow start may take longer than a beat.
        await _within(start_s, start(), line.cut)
    except BaseException:
        await line.drop()
        raise
    heartbeat = OwnerHeartbeat(confirmed_at=started)
    # Held while a beat runs: cutting it off would drop the connection and the key.
    beating = asyncio.Lock()

    def fresh() -> bool:
        return heartbeat.fresh(within_s=give_up_s, clock=clock)

    async def beat() -> bool:
        if line.usable is None:
            await line.open()
            await line.limit(beat_s)
            if not fresh():  # The new connection took too long to open.
                return False
        async with line.session() as session:
            return await beat_worker(session, owner_key=owner_key, silent_for_s=silent_for_s)

    def lose(reason: str) -> None:
        asyncio.get_running_loop().call_later(hard_exit_s, exit_process, 1)
        log.error(f"{platform}.owner_key.expired", reason=reason)
        heartbeat.lost.set()

    async def watch() -> None:
        while True:
            left = give_up_s - heartbeat.silent_for(clock=clock)
            await asyncio.sleep(max(0.0, min(interval_s, left)))
            async with beating:
                if not fresh():
                    lose("silent")
                    return
                started = clock()
                limit = min(beat_s, give_up_s - heartbeat.silent_for(clock=clock))
                try:
                    accepted = await _within(limit, beat(), line.cut)
                    # Late by the clock too: a process paused meanwhile gets its answer at once.
                    if accepted and fresh() and clock() - started <= beat_s:
                        heartbeat.confirmed_at = started
                        # Only after a beat that counts, which an expired key never passes.
                        if not line.locked:
                            relocked = await _within(beat_s, line.try_lock(), line.cut)
                            log.info(
                                f"{platform}.owner_key.{'relocked' if relocked else 'still_held'}"
                            )
                except Exception as exc:
                    log.warning(f"{platform}.owner_key.beat_failed", error_type=type(exc).__name__)
                    await line.drop()
                    continue
                if not accepted or not fresh():
                    lose("refused" if fresh() else "silent")
                    return

    async def stop() -> None:
        async with beating:
            watcher.cancel()
        await asyncio.wait({watcher})
        if line.usable is None:
            return
        async with line.session() as session:
            await stop_worker(session, owner_key=owner_key)
        await line.unlock()

    watcher = asyncio.create_task(watch(), name=f"{platform}.owner-key-watch")
    try:
        yield heartbeat
    finally:
        try:
            await _within(stop_s, stop(), line.cut, name=f"{platform}.owner-key-stop")
        except TimeoutError:
            log.warning(f"{platform}.owner_key.stop_abandoned")
        except Exception as exc:
            log.warning(f"{platform}.owner_key.stop_failed", error_type=type(exc).__name__)
        finally:
            # A beat that hung is ended here too, whatever its own limit.
            watcher.cancel()
            line.cut()
            try:
                await wait_for_end(watcher)
            finally:
                await line.drop()


async def stop_on_owner_loss(lost: asyncio.Event, stop: Callable[[], None]) -> None:
    """Call `stop`, which ends intake and begins the ordinary shutdown, once the key is lost."""
    await lost.wait()
    stop()
