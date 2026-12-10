"""The copy worker as a long-running process: its loop, its heartbeat and the tasks beside it.

`run_service` runs the worker's loop (`Worker.loop`), the heartbeat (`beat`, every
`BEAT_EVERY` seconds) and each side task as separate asyncio tasks, under `stall_watch`, so a
callback that blocks the event loop is logged with its stack. On stop it ends the run in flight
at its next boundary, which gives the lease back (`Worker.stop_now`), gives the run and the
side tasks `STOP_WAIT` seconds to finish, writes a last beat and returns. A request waits at
most 30 seconds, so a run ends within that wait.

A side task (`SideTask`) is the one way work runs beside the copy loop, never inside it: slow
work there would freeze the heartbeat and the lease's renewals. It does its blocking work
through `SideContext.off_loop`, one call at a time, on a thread or in another process as it
chooses, in batches of at most `SIDE_BATCH`. A side task that raises is logged and started
again after `SIDE_RETRY` seconds, doubling up to `SIDE_RETRY_MAX`; it never ends the worker.
Its progress is never the copy's: the heartbeat counts the copy's committed units only.

`serve` opens the store as every process does; `run_until_stopped` is the process, until
SIGINT or SIGTERM. `check` is `daimon-data-worker --check`: one line per problem.
"""

from __future__ import annotations

import asyncio
import contextlib
import multiprocessing
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Final, Literal

import structlog
from daimon.core.config import Settings, load_settings
from daimon.core.data_store.open import open_data_store
from daimon.core.db import build_engine
from daimon.core.logging_setup import configure_logging
from daimon.core.release import current_release
from daimon.core.runtime_health import stall_watch
from daimon.data.beats import BEAT_EVERY, beat
from daimon.data.copy import NoStore, ProviderKind, Runner, Store, Worker
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

#: Seconds a stopping worker gives its side tasks to finish their batch.
STOP_WAIT: Final = 45.0
#: The most items a side task's batch holds.
SIDE_BATCH: Final = 8
#: Seconds before a side task that raised starts again, doubling each time, up to the most.
SIDE_RETRY: Final = 60.0
SIDE_RETRY_MAX: Final = 3600.0

#: What `check` says of a deployment with no bot token.
NO_TOKEN: Final = "the bot's token is missing"
#: The probe of the store: the heartbeat's own table, which the worker writes.
_PROBE = "SELECT 1 FROM data.worker_beats LIMIT 1"

type Mode = Literal["thread", "process"]
"""Where a side task's blocking work runs: a thread suits a runtime that releases the GIL; a
process keeps its memory apart."""


@dataclass
class SideContext:
    """What a side task is given: the store's engine, the worker's stop, its batch size and
    where its blocking work runs."""

    engine: AsyncEngine
    stop: asyncio.Event
    batch: int
    mode: Mode
    _pool: Executor | None = field(default=None, init=False, repr=False)

    async def off_loop[*Ts, R](self, fn: Callable[[*Ts], R], *args: *Ts) -> R:
        """`fn(*args)` off the event loop, one call at a time."""
        if self._pool is None:
            self._pool = (
                ThreadPoolExecutor(max_workers=1)
                if self.mode == "thread"
                else ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("forkserver"))
            )
        # Submitted from a thread: a process pool's first submit starts its process.
        done = await asyncio.to_thread(self._pool.submit, fn, *args)
        return await asyncio.wrap_future(done)

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=False, cancel_futures=True)


@dataclass(frozen=True, slots=True)
class SideTask:
    """Work that runs beside the copy loop until the worker stops."""

    name: str
    run: Callable[[SideContext], Awaitable[None]]
    mode: Mode = "thread"


async def self_check(engine: AsyncEngine, token: SecretStr | None) -> list[str]:
    """What stops this worker from doing its work, one line each; empty when it is ready."""
    problems = _token(token)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(_PROBE))
    except Exception as err:
        problems.append(store_unusable(type(err).__name__))
    return problems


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


async def run_service(
    engine: AsyncEngine,
    worker: Worker,
    stop: asyncio.Event,
    *,
    side_tasks: Sequence[SideTask] = (),
    beat_every: float = BEAT_EVERY,
    side_retry: float = SIDE_RETRY,
) -> None:
    """Run the worker's loop, its heartbeat and `side_tasks` until `stop`; then end the run in
    flight, give it and the side tasks `STOP_WAIT` seconds to finish, and write a last beat."""
    release = current_release()

    async def report() -> None:
        units, failed = worker.store.progress, worker.failed_steps
        await beat(engine, worker.name, units, failed_steps=failed, release=release)

    async def beating() -> None:
        while True:
            try:
                await report()
            except Exception:
                log.exception("data.worker.beat_failed", name=worker.name)
            await asyncio.sleep(beat_every)

    names = [t.name for t in side_tasks]
    log.info("data.worker.started", name=worker.name, release=release, side_tasks=names)
    async with stall_watch():
        loop = asyncio.create_task(worker.loop(stop))
        heart = asyncio.create_task(beating())
        sides = [
            asyncio.create_task(
                _keep_running(t, SideContext(engine, stop, SIDE_BATCH, t.mode), side_retry)
            )
            for t in side_tasks
        ]
        await stop.wait()
        log.info("data.worker.stopping", name=worker.name)
        worker.stop_now()
        done, late = await asyncio.wait({loop, *sides}, timeout=STOP_WAIT)
        for task in late:
            task.cancel()
        await asyncio.gather(*late, return_exceptions=True)
        heart.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heart
        await report()
    log.info("data.worker.stopped", name=worker.name, lease_given_back=loop in done)


async def _keep_running(task: SideTask, ctx: SideContext, retry: float) -> None:
    """Run `task` until it returns or the worker stops, starting it again after it raises."""
    wait = retry
    try:
        while not ctx.stop.is_set():
            try:
                await task.run(ctx)
                return
            except Exception as err:
                log.exception(
                    "data.worker.side_task_failed",
                    task=task.name,
                    error=type(err).__name__,
                    retry_in_s=wait,
                )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(ctx.stop.wait(), timeout=wait)
            wait = min(wait * 2, SIDE_RETRY_MAX)
    finally:
        ctx.close()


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
