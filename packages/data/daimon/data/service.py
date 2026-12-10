"""The copy worker as a long-running process: its loop, its heartbeat and the tasks beside it.

`run_service` runs the worker's loop (`Worker.loop`), the heartbeat (`beat`, every
`BEAT_EVERY` seconds) and each side task as separate asyncio tasks, under `stall_watch`, so a
callback that blocks the event loop is logged with its stack. On stop it ends the run in flight
at its next boundary, which gives the lease back (`Worker.stop_now`), and gives the run and the
side tasks `STOP_WAIT` seconds to finish; a request waits at most 30 seconds, so a run ends
within that wait. Then, all within one deadline `CLEANUP_WAIT` later, each phase in a slice of
its own that an earlier phase cannot take: what is still running is cancelled, every lease the
store still holds is given back, and a last beat is written. So the stop ends inside
`STOP_GRACE`, the time Compose waits before it kills the process, however many leases there
are and however slowly cancelled work ends. The stop's log line says whether every lease was
given back, as the database answered.

A side task (`SideTask`) is the one way work runs beside the copy loop, never inside it: slow
work there would freeze the heartbeat and the lease's renewals. It runs on the event loop and
does its blocking work on a thread, through `SideContext.off_loop`, one call at a time, in
batches of at most `SIDE_BATCH`, and checks `SideContext.stop` between calls: a stopping
worker waits for the call in flight only as long as `STOP_WAIT`. A call still running after
that is left to its thread, which does not hold the process open. A side task that needs its
own process gets that mode with the first such task, which tracks the processes it owns and
ends only those. A side task that raises is logged and started again after `SIDE_RETRY`
seconds, doubling up to `SIDE_RETRY_MAX`; it never ends the worker. Its progress is never the
copy's: the heartbeat counts the copy's committed units only.

`serve` opens the store as every process does; `run_until_stopped` is the process, until
SIGINT or SIGTERM. `check` is `daimon-data-worker --check`: one line per problem.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final

import structlog
from daimon.core.config import Settings, load_settings
from daimon.core.data_store.failures import log_failure
from daimon.core.data_store.open import open_data_store
from daimon.core.db import build_engine
from daimon.core.logging_setup import configure_logging
from daimon.core.release import current_release
from daimon.core.runtime_health import stall_watch
from daimon.data.beats import BEAT_EVERY, beat
from daimon.data.copy import NoStore, ProviderKind, Runner, Store, Worker
from daimon.data.copy.schema import SchemaHeads, built_head, schema_heads
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

#: Seconds Compose waits for a stopping worker before it kills it (`stop_grace_period`).
STOP_GRACE: Final = 45.0
#: Of those, the seconds the run in flight and the side tasks get to end by themselves.
STOP_WAIT: Final = 35.0
#: The most all the steps after that take together: cancelling, giving the leases back, the
#: last beat.
CLEANUP_WAIT: Final = 8.0
#: The share of `CLEANUP_WAIT` that cancelling may use, and the share kept for the last beat;
#: giving the leases back has what lies between. A phase may use what an earlier one left,
#: never a later one's share.
_CANCEL_SHARE: Final = 0.25
_BEAT_SHARE: Final = 0.25
#: The most items a side task's batch holds.
SIDE_BATCH: Final = 8
#: Seconds before a side task that raised starts again, doubling each time, up to the most.
SIDE_RETRY: Final = 60.0
SIDE_RETRY_MAX: Final = 3600.0

#: What `check` says of a deployment with no bot token.
NO_TOKEN: Final = "the bot's token is missing"
#: The probe of the store: the heartbeat's own table, which the worker writes.
_PROBE = "SELECT 1 FROM data.worker_beats LIMIT 1"


@dataclass
class SideContext:
    """What a side task is given: the store's engine, the worker's stop, which it checks
    between calls, and its batch size."""

    engine: AsyncEngine
    stop: asyncio.Event
    batch: int
    _one: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    async def off_loop[*Ts, R](self, fn: Callable[[*Ts], R], *args: *Ts) -> R:
        """`fn(*args)` off the event loop, one call at a time, on a thread of its own that does
        not hold the process open."""
        async with self._one:
            answer = _Answer[R](asyncio.get_running_loop())
            threading.Thread(target=answer.call, args=(fn, *args), daemon=True).start()
            return await answer.done


class _Answer[R]:
    """A call's answer, settled from its thread onto `loop`; once the loop has closed, nobody
    waits and it is dropped."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.done: asyncio.Future[R] = loop.create_future()

    def call(self, fn: Callable[..., R], *args: object) -> None:
        try:
            result = fn(*args)
        except BaseException as err:  # handed to the awaiting task, as an executor does
            self.failed(err)
        else:
            self.ok(result)

    def ok(self, result: R) -> None:
        self._settle(lambda: self.done.set_result(result))

    def failed(self, err: BaseException) -> None:
        self._settle(lambda: self.done.set_exception(err))

    def _settle(self, how: Callable[[], None]) -> None:
        def here() -> None:
            if not self.done.done():
                how()

        with contextlib.suppress(RuntimeError):
            self.loop.call_soon_threadsafe(here)


@dataclass(frozen=True, slots=True)
class SideTask:
    """Work that runs beside the copy loop until the worker stops."""

    name: str
    run: Callable[[SideContext], Awaitable[None]]


async def self_check(
    engine: AsyncEngine, token: SecretStr | None, built_for: str | None = None
) -> list[str]:
    """What stops this worker from doing its work, one line each; empty when it is ready. A
    database at another migration than the one this worker was built for (``built_for``, by
    default `built_head`) is one: the worker would start no copy pass on it."""
    problems = _token(token)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(_PROBE))
        heads = await schema_heads(engine, built_head() if built_for is None else built_for)
    except Exception as err:
        problems.append(store_unusable(type(err).__name__))
        return problems
    if not heads.match:
        problems.append(wrong_version(heads))
    return problems


def wrong_version(heads: SchemaHeads) -> str:
    database = heads.database or "a migration from before it could say"
    return (
        f"the database is at {database} but this worker was built for {heads.built_for}: "
        "finish the deploy or the migration"
    )


def store_unusable(error: str) -> str:
    return f"the store is not usable ({error})"


def _token(token: SecretStr | None) -> list[str]:
    return [] if token is not None and token.get_secret_value() else [NO_TOKEN]


async def check(settings: Settings) -> list[str]:
    """`--check`: `self_check` on the store as the worker opens it; a store that cannot be
    opened is not usable."""
    token = None if settings.discord is None else settings.discord.bot_token
    try:
        engine = await open_store(settings)
    except Exception as err:
        return [*_token(token), store_unusable(type(err).__name__)]
    try:
        return await self_check(engine, token)
    finally:
        await engine.dispose()


async def open_store(settings: Settings) -> AsyncEngine:
    """The store's engine, opened and checked as every process opens it; `NoStore` when the
    deployment names none."""
    main = build_engine(str(settings.database.url), pool_size=2, max_overflow=2)
    try:
        engine = await open_data_store(settings, main)
    finally:
        await main.dispose()
    if engine is None:
        raise NoStore("the data copy needs DAIMON_DATA_STORE__URL")
    return engine


@dataclass(frozen=True, slots=True)
class Timing:
    """The service's periods and waits, in seconds; a test shortens them."""

    beat_every: float = BEAT_EVERY
    side_retry: float = SIDE_RETRY
    stop_wait: float = STOP_WAIT
    cleanup_wait: float = CLEANUP_WAIT


async def run_service(
    engine: AsyncEngine,
    worker: Worker,
    stop: asyncio.Event,
    *,
    side_tasks: Sequence[SideTask] = (),
    timing: Timing | None = None,
) -> None:
    """Run the worker's loop, its heartbeat and `side_tasks` until `stop`; then end the run in
    flight, give it and the side tasks `stop_wait` seconds to finish, cancel what is left, give
    back a lease the store still holds and write a last beat, each within `cleanup_wait`. The
    stop is best effort: a release that hangs past its share, or a kill, leaves the lease to
    expire (`LEASE`), and every write was fenced, so nothing is lost or doubled."""
    release = current_release()
    timing = timing or Timing()
    beat_every, side_retry = timing.beat_every, timing.side_retry
    stop_wait, cleanup_wait = timing.stop_wait, timing.cleanup_wait

    async def report() -> None:
        units, failed = worker.store.progress, worker.failed_steps
        await beat(engine, worker.name, units, failed_steps=failed, release=release)

    async def beating() -> None:
        while True:
            try:
                await report()
            except Exception as err:
                log_failure(log, "data.worker.beat_failed", err, name=worker.name)
            await asyncio.sleep(beat_every)

    names = [t.name for t in side_tasks]
    log.info("data.worker.started", name=worker.name, release=release, side_tasks=names)
    async with stall_watch():
        loop = asyncio.create_task(worker.loop(stop))
        heart = asyncio.create_task(beating())
        sides = [
            asyncio.create_task(_keep_running(t, SideContext(engine, stop, SIDE_BATCH), side_retry))
            for t in side_tasks
        ]
        await stop.wait()
        log.info("data.worker.stopping", name=worker.name)
        worker.stop_now()
        _, late = await asyncio.wait({loop, *sides}, timeout=stop_wait)
        cancelled_by, released_by, deadline = _phase_ends(cleanup_wait)
        for task in (*late, heart):
            task.cancel()
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout_at(cancelled_by):
                await asyncio.wait({*late, heart})
        given_back = await _give_back(worker.store, released_by)
        try:
            async with asyncio.timeout_at(deadline):
                await report()
        except Exception as err:
            log_failure(log, "data.worker.beat_failed", err, name=worker.name)
    log.info(
        "data.worker.stopped",
        name=worker.name,
        run_cut_short=loop in late,
        lease_given_back=given_back,
    )


def _phase_ends(cleanup_wait: float) -> tuple[float, float, float]:
    """When, on the event loop's clock, each cleanup phase must end: its own share after the
    ones before it."""
    now = asyncio.get_running_loop().time()
    deadline = now + cleanup_wait
    return now + cleanup_wait * _CANCEL_SHARE, deadline - cleanup_wait * _BEAT_SHARE, deadline


async def _give_back(store: Store, deadline: float) -> bool:
    """Give back each lease `store` still holds, all by the event loop's `deadline`: whether
    all are."""
    try:
        async with asyncio.timeout_at(deadline):
            for lease in list(store.holding.values()):
                await store.release(lease)
    except TimeoutError as err:
        log_failure(log, "data.copy.release_failed", err, leases_left=len(store.holding))
    return not store.holding


async def _keep_running(task: SideTask, ctx: SideContext, retry: float) -> None:
    """Run `task` until it returns or the worker stops, starting it again after it raises."""
    wait = retry
    while not ctx.stop.is_set():
        try:
            await task.run(ctx)
            return
        except Exception as err:
            log_failure(log, "data.worker.side_task_failed", err, task=task.name, retry_in_s=wait)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ctx.stop.wait(), timeout=wait)
        wait = min(wait * 2, SIDE_RETRY_MAX)


async def serve(
    settings: Settings,
    stop: asyncio.Event,
    runners: Mapping[ProviderKind, Runner],
    side_tasks: Sequence[SideTask] = (),
) -> None:
    """Open the store and run the deployment's worker as a service until `stop`."""
    engine = await open_store(settings)
    try:
        worker = Worker.for_deployment(Store(engine, settings), settings, runners)
        await run_service(engine, worker, stop, side_tasks=side_tasks)
    finally:
        await engine.dispose()


async def run_until_stopped(
    runners: Mapping[ProviderKind, Runner], side_tasks: Sequence[SideTask]
) -> None:
    """The worker's process: the deployment's settings, until SIGINT or SIGTERM."""
    settings = load_settings()
    configure_logging(settings.log.level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await serve(settings, stop, runners, side_tasks)
