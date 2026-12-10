"""The copy worker as a service and the status every part of the copy adds its lines to.

`run_service` runs a worker over the stand-in with short ticks (`beat_every` and the worker's
`idle` of 0.02 to 0.05 s); a run is held at a boundary with `At`. Heartbeats are rows of
`data.worker_beats`, set back in time where a test needs an old one; nothing waits out a
limit. Each test has a database of its own: the heartbeat table is the deployment's, and a
worker takes any due source.
"""

from __future__ import annotations

import ast
import asyncio
import json
import os
import re
import secrets
import threading
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Literal

import pytest
import pytest_asyncio
import yaml
from daimon.core.audience import scope
from daimon.core.config import Settings
from daimon.core.features.registry import FEATURES
from daimon.core.ids import SourceId, TenantId
from daimon.data import service
from daimon.data.beats import READ_BEATS, Limits, WorkerPart, beat
from daimon.data.connectors.discord import person_key
from daimon.data.copy import DayWrite, Lease, RunEnd, Store, Worker
from daimon.data.copy.schema import built_head
from daimon.data.runners import SIDE_TASKS
from daimon.data.service import (
    NO_TOKEN,
    SideContext,
    SideTask,
    Timing,
    check,
    run_service,
    self_check,
)
from daimon.data.sources import commands
from daimon.data.sources.commands import Place
from daimon.data.sources.parts import HeadPart, HiddenPart, LatePart
from daimon.data.sources.status import source_reports
from daimon.data.status import SLOTS, Context, Line, Part, Slot
from daimon.data.status_parts import PARTS
from daimon.testing.copy_env import SETTINGS, TOKEN
from daimon.testing.data_template import DataTemplate, clone_database, drop_database
from daimon.testing.data_world import DataDb
from daimon.testing.discord_copy import At, DiscordEnv, discord_env
from daimon.testing.discord_standin import GENERIC_403, GUILD, MISSING_PERMISSIONS
from daimon.testing.migrations import load_migration
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from structlog.testing import capture_logs

DATA = Path(__file__).resolve().parents[1] / "daimon" / "data"
REPO = Path(__file__).resolve().parents[3]
TEAM, GENERAL = "201", "202"
TICK = 0.02
#: How long ago a worker's row says it reported, or last did a unit of work.
NOW, FIVE_MIN, STALLED = timedelta(seconds=1), timedelta(minutes=5), timedelta(minutes=31)
#: Words that stand for copied content in an error's message, its cause or a statement's
#: parameters: no log line may hold them.
PLANTED = "planted private words"
BEAT_ARGS = {"beat_max": Limits().beat_max}
#: A statement whose parameter the driver refuses, quoting it in its error.
QUOTES_ITS_PARAMETER = text("SELECT CAST(:t AS integer)")


def logged(out: str) -> dict[str, dict[str, object]]:
    """Production's log lines, by event: the last of each."""
    lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    return {str(line["event"]): line for line in lines}


@pytest_asyncio.fixture
async def db(data_template: DataTemplate) -> AsyncIterator[DataDb]:
    name = await clone_database(data_template, f"s{secrets.token_hex(4)}")
    try:
        yield DataDb(data_template, name)
    finally:
        await drop_database(data_template, name)


@pytest_asyncio.fixture
async def env(db: DataDb) -> AsyncIterator[DiscordEnv]:
    async with discord_env(db, rooms=(TEAM, GENERAL)) as env:
        yield env


@pytest_asyncio.fixture
async def bare(db: DataDb) -> AsyncIterator[DiscordEnv]:
    async with discord_env(db, publication=None) as env:
        yield env


def quick(worker: Worker) -> Worker:
    worker.idle = TICK
    return worker


async def until(check: Callable[[], Awaitable[bool]], what: str) -> None:
    """Poll `check` every tick, for at most 10 s."""
    for _ in range(500):
        if await check():
            return
        await asyncio.sleep(TICK)
    raise AssertionError(f"never: {what}")


@dataclass
class Running:
    """A service run in the background; it is stopped when the block ends."""

    stop: asyncio.Event
    task: asyncio.Task[None]

    async def __aenter__(self) -> Running:
        return self

    async def __aexit__(self, *_: object) -> None:
        self.stop.set()
        await asyncio.wait_for(self.task, 30)


def start(
    engine: AsyncEngine, worker: Worker, side_tasks: Sequence[SideTask] = (), **kw: float
) -> Running:
    stop = asyncio.Event()
    timing = Timing(**{"beat_every": TICK, **kw})
    run = run_service(engine, worker, stop, side_tasks=side_tasks, timing=timing)
    return Running(stop, asyncio.create_task(run))


async def report_of(env: DiscordEnv, parts: Sequence[Part] = PARTS) -> list[str]:
    [found] = await source_reports(env.app, SETTINGS, env.tenant, parts, now=env.clock.now())
    return found.render()


async def beat_row(env: DiscordEnv, worker: str) -> tuple[int, int] | None:
    async with env.app.connect() as conn:
        got = await conn.execute(
            text("SELECT units, failed_steps FROM data.worker_beats WHERE worker = :w"),
            {"w": worker},
        )
        row = got.first()
    return None if row is None else (row.units, row.failed_steps)


# --- the service --------------------------------------------------------------------------


async def test_stopping_gives_the_lease_back_and_connections_stay_bounded(
    env: DiscordEnv, db: DataDb
) -> None:
    """A stop while a run waits on Discord's answer: the run ends at its next boundary and
    gives its lease back, the stop is logged with that, and the loop and the heartbeat never
    hold more than the store's two pooled connections between them."""
    t = db.template
    engine = create_async_engine(t.url(t.app_role, db.name), pool_size=2, max_overflow=2)
    out = {"now": 0, "peak": 0}

    @event.listens_for(engine.sync_engine, "checkout")
    def _out(*_: object) -> None:
        out["now"] += 1
        out["peak"] = max(out["peak"], out["now"])

    @event.listens_for(engine.sync_engine, "checkin")
    def _in(*_: object) -> None:
        out["now"] -= 1

    hold = At("response", nth=2)
    worker = quick(Worker(Store(engine, SETTINGS, now=env.clock.now), TOKEN, "w", pause=hold))
    worker.transport, worker.runners = env.transport, env.runners
    lease = "SELECT lease_holder FROM data.source_work WHERE source_id = :s"
    with capture_logs() as logs:
        async with start(engine, worker) as running:
            await asyncio.wait_for(hold.reached.wait(), 10)
            assert await env.value(lease) == "w"
            running.stop.set()
            hold.go.set()
    assert await env.value(lease) is None
    runs = [(e["end"], e["why"]) for e in logs if e["event"] == "data.copy.run"]
    assert runs == [("continue", "deadline")], "the run stopped at its next boundary"
    stopped = [e for e in logs if e["event"] == "data.worker.stopped"]
    assert [e["lease_given_back"] for e in stopped] == [True]
    assert out["peak"] <= 2
    await engine.dispose()


@pytest.mark.parametrize("release_blocked", [False, True], ids=["given_back", "blocked"])
async def test_a_run_that_does_not_end_in_time_is_cut_short_and_its_lease_given_back(
    env: DiscordEnv, release_blocked: bool
) -> None:
    """A run held past the stop's wait is cancelled; the service gives its lease back and
    writes a last beat, each within its own short wait, and says whether the lease went back
    as the database answered: a release another session blocks is not."""
    hold = At("response", nth=2)  # never let go: only the stop's wait ends this run
    worker = quick(env.worker("w", pause=hold))
    lease = "SELECT lease_holder FROM data.source_work WHERE source_id = :s"
    with capture_logs() as logs:
        quiet = start(env.app, worker, beat_every=600.0, stop_wait=0.1, cleanup_wait=0.5)
        async with quiet as running:
            await asyncio.wait_for(hold.reached.wait(), 10)
            async with env.owner.begin() as conn:
                await conn.execute(text("DELETE FROM data.worker_beats"))
            async with env.app.connect() as blocker:
                if release_blocked:
                    await scope(blocker, env.tenant)
                    await blocker.execute(
                        text("SELECT 1 FROM data.source_work WHERE source_id = :s FOR UPDATE"),
                        {"s": env.source},
                    )
                running.stop.set()
                await asyncio.wait_for(running.task, 10)
    assert await env.value(lease) == ("w" if release_blocked else None)
    [stopped] = [e for e in logs if e["event"] == "data.worker.stopped"]
    assert (stopped["run_cut_short"], stopped["lease_given_back"]) == (True, not release_blocked)
    assert await beat_row(env, "w") is not None, "the last beat was written"


@dataclass
class _CutAfterCommit(Store):
    """A store whose next transaction is cancelled once it has committed, as a cancellation
    while its connection goes back to the pool would be."""

    cut: bool = True

    @asynccontextmanager
    async def _begin(
        self, tenant: TenantId, *, floored: bool = False
    ) -> AsyncGenerator[AsyncConnection]:
        async with super()._begin(tenant, floored=floored) as conn:
            yield conn
        if self.cut:
            self.cut = False
            raise asyncio.CancelledError


async def test_a_lease_whose_take_was_cancelled_after_its_commit_is_given_back(
    env: DiscordEnv,
) -> None:
    """The take commits and is cancelled before it returns: the lease is the worker's in the
    database all the same, and the stop gives it back."""
    store = _CutAfterCommit(env.app, SETTINGS, now=env.clock.now)
    worker = quick(Worker(store, TOKEN, "w", transport=env.transport, runners=env.runners))
    lease = "SELECT lease_holder FROM data.source_work WHERE source_id = :s"

    async def taken() -> bool:
        return not store.cut and await env.value(lease) == "w"

    with capture_logs() as logs:
        async with start(env.app, worker) as running:
            await until(taken, "the take committed and was cancelled")
            await asyncio.sleep(5 * TICK)
            assert running.task.done() is False
    assert await env.value(lease) is None
    [stopped] = [e for e in logs if e["event"] == "data.worker.stopped"]
    assert stopped["lease_given_back"] is True


@dataclass
class _ReleaseHangs(Store):
    """A store whose release never answers, as a statement behind another session's lock."""

    async def release(
        self, lease: Lease, *, continue_at: datetime | None = None, wait: bool = False
    ) -> bool:
        await asyncio.Event().wait()
        return True


async def test_the_stop_ends_by_one_deadline_however_many_leases_it_holds(
    bare: DiscordEnv,
) -> None:
    """Five leases whose release never answers: the stop gives up on all of them, and the last
    beat, by one deadline, and says they were not given back."""
    store = _ReleaseHangs(bare.app, SETTINGS, now=bare.clock.now)
    for n in range(5):
        source = SourceId(uuid.uuid4())
        store.holding[source] = Lease(bare.tenant, source, n, "w")
    with capture_logs() as logs:
        running = start(bare.app, quick(Worker(store, TOKEN, "w")), cleanup_wait=0.3)
        await asyncio.sleep(TICK)
        began = time.monotonic()
        running.stop.set()
        await asyncio.wait_for(running.task, 10)
    assert time.monotonic() - began < 0.3 + 0.25
    [stopped] = [e for e in logs if e["event"] == "data.worker.stopped"]
    assert stopped["lease_given_back"] is False


async def test_the_last_beat_keeps_its_share_when_cancelling_is_slow(
    bare: DiscordEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A side task that holds on through its cancellation past the whole cleanup: the stop
    still ends by its deadline, and the last beat, written in its own share, is there."""
    cancelled, let_go = asyncio.Event(), asyncio.Event()
    after: list[bool] = []
    real = beat

    async def timed(engine: AsyncEngine, worker: str, units: int, **kw: str | int) -> None:
        await real(engine, worker, units, failed_steps=0, release="test")
        after.append(cancelled.is_set())

    async def holds_on(ctx: SideContext) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await let_go.wait()
            raise

    monkeypatch.setattr(service, "beat", timed)
    side = [SideTask("holds-on", holds_on)]
    running = start(bare.app, quick(bare.worker()), side, stop_wait=0.1, cleanup_wait=1.0)
    try:
        await until(lambda: asyncio.sleep(0, bool(after)), "the first beat")
        began = time.monotonic()
        running.stop.set()
        await asyncio.wait_for(running.task, 10)
        assert time.monotonic() - began < 0.1 + 1.0 + 0.3
    finally:
        let_go.set()
        await asyncio.sleep(0)
    assert after.count(True) == 1, "one beat after the cancel: the last one"


def test_the_stop_ends_inside_the_time_compose_gives_it() -> None:
    """The run's wait, then cancelling, giving the leases back and the last beat, all within
    one `CLEANUP_WAIT`, end before Compose kills the worker, and Compose
    waits `STOP_GRACE`."""
    lane = yaml.safe_load((REPO / "deploy" / "lanes" / "compose.lane.yml").read_text())
    grace = lane["services"]["data-worker"]["stop_grace_period"]
    assert grace == f"{service.STOP_GRACE:.0f}s"
    assert service.STOP_WAIT + service.CLEANUP_WAIT < service.STOP_GRACE


async def test_the_check_says_ready_or_names_the_token_and_the_store(env: DiscordEnv) -> None:
    """`--check` on the tables of this release: ready with a token and a store the worker can
    use; else one line for a missing token, one for a store it cannot use or open, and one for
    a database at another migration than the worker was built for."""
    assert await self_check(env.app, TOKEN) == []
    assert await self_check(env.app, None) == [NO_TOKEN]
    older = str(load_migration("data_scrub").down_revision)
    assert await self_check(env.app, TOKEN, built_for=older) == [
        f"the database is at {built_head()} but this worker was built for {older}: "
        "finish the deploy or the migration"
    ]
    gone = create_async_engine(env.app.url.set(database="daimon_test_nc_no_such_db"))
    assert await self_check(gone, TOKEN) == ["the store is not usable (InvalidCatalogNameError)"]
    await gone.dispose()
    no_store = Settings.model_validate({"database": {"url": "postgresql+asyncpg://u:p@h/d"}})
    assert await check(no_store) == [NO_TOKEN, "the store is not usable (NoStore)"]


#: How long the side task blocks: long enough for a beat to land beside it on a free loop.
_BLOCK = 0.5
#: When the side task's block began and ended, on the monotonic clock.
_HELD: list[float] = []


def _block() -> None:
    _HELD[:] = [time.monotonic()]
    time.sleep(_BLOCK)
    _HELD.append(time.monotonic())


async def _sleeps(ctx: SideContext) -> None:
    await ctx.off_loop(_block)


async def _sleeps_inline(ctx: SideContext) -> None:
    del ctx
    _block()  # the unsafe variant: blocking work on the event loop


@pytest.mark.parametrize(
    ("task", "frozen"),
    [
        pytest.param(SideTask("sleeper", _sleeps), False, id="thread"),
        pytest.param(SideTask("sleeper", _sleeps_inline), True, id="inline"),
    ],
)
async def test_a_side_task_off_the_loop_does_not_freeze_the_heartbeat(
    bare: DiscordEnv, monkeypatch: pytest.MonkeyPatch, task: SideTask, frozen: bool
) -> None:
    """A side task that blocks: on its thread the loop stays free and a beat starts while it
    blocks; on the event loop itself no beat starts until the block ends. The count does not
    depend on how fast the runner writes a beat."""
    beats_at: list[float] = []
    real = beat

    async def timed(engine: AsyncEngine, worker: str, units: int, **kw: str | int) -> None:
        beats_at.append(time.monotonic())
        await real(engine, worker, units, failed_steps=0, release="test")

    monkeypatch.setattr(service, "beat", timed)
    done = asyncio.Event()

    async def run(ctx: SideContext) -> None:
        await task.run(ctx)
        done.set()
        await ctx.stop.wait()

    async with start(bare.app, quick(bare.worker()), [SideTask(task.name, run)]):
        await asyncio.wait_for(done.wait(), 10)
        await asyncio.sleep(5 * TICK)
    began, ended = _HELD
    during = sum(began < at < ended for at in beats_at)
    assert during == 0 if frozen else during >= 1, (during, beats_at, _HELD)


#: Lets a blocked side call in this process end once its test is over.
_LET_GO = threading.Event()


def _blocks(where: str) -> None:
    """A side call that does not end by itself in time: it says where it runs, then waits."""
    Path(where).write_text(f"{os.getpid()} {int(threading.current_thread().daemon)}")
    _LET_GO.wait(30)


async def test_a_side_call_running_at_the_stop_does_not_outlive_the_worker(
    bare: DiscordEnv, tmp_path: Path
) -> None:
    """A side call still running when the stop's wait ends: the worker stops anyway, and the
    call's thread does not hold the process open (a daemon thread)."""
    where = tmp_path / "call"

    async def run(ctx: SideContext) -> None:
        await ctx.off_loop(_blocks, str(where))

    async def called() -> bool:
        return where.exists() and bool(where.read_text())

    _LET_GO.clear()
    try:
        side = [SideTask("stuck", run)]
        async with start(bare.app, quick(bare.worker()), side, stop_wait=0.1, cleanup_wait=0.5):
            await until(called, "the side call started")
        pid, daemon = map(int, where.read_text().split())
        assert (pid, daemon) == (os.getpid(), 1)
    finally:
        _LET_GO.set()


async def test_a_side_task_that_raises_is_restarted_and_the_worker_goes_on(
    bare: DiscordEnv, production_log: Callable[[], str]
) -> None:
    """A side task that raises is logged by its type alone and started again after its wait;
    the worker's start names it, and the heartbeat goes on throughout."""
    calls: list[int] = []

    async def flaky(ctx: SideContext) -> None:
        calls.append(len(calls))
        if len(calls) == 1:
            raise RuntimeError(f"could not embed {PLANTED}") from ValueError(PLANTED)
        await ctx.stop.wait()

    async def restarted() -> bool:
        return len(calls) == 2 and await beat_row(bare, "w") is not None

    worker = quick(bare.worker("w"))
    async with start(bare.app, worker, [SideTask("flaky", flaky)], side_retry=TICK) as running:
        await until(restarted, "the side task started again and the worker beat")
    out = production_log()
    assert PLANTED not in out
    events = logged(out)
    assert events["data.worker.started"]["side_tasks"] == ["flaky"]
    failed = events["data.worker.side_task_failed"]
    assert (failed["task"], failed["error_type"], failed["retry_in_s"]) == (
        "flaky",
        "RuntimeError",
        TICK,
    )
    assert not running.task.exception()


async def test_a_side_tasks_progress_is_not_the_copys(bare: DiscordEnv) -> None:
    """A side task that works through batches leaves the copy's count of units where it was:
    a worker whose copy loop does nothing does not look busy because its side task is."""
    worked = asyncio.Event()

    async def busy(ctx: SideContext) -> None:
        for _ in range(ctx.batch):
            await ctx.off_loop(sum, (1, 2, 3))
        worked.set()
        await ctx.stop.wait()

    worker = quick(bare.worker("w"))
    async with start(bare.app, worker, [SideTask("busy", busy)]):
        await asyncio.wait_for(worked.wait(), 10)
    assert await beat_row(bare, "w") == (0, 0)


async def test_progress_counts_the_run_in_flight(env: DiscordEnv) -> None:
    """The heartbeat reports the units a run has committed while the run is still going, not
    when it ends: a run held after its second unit has already reported both."""
    hold = At("committed", nth=2)

    async def reported() -> bool:
        row = await beat_row(env, "w")
        return row is not None and row[0] >= 2

    worker = quick(env.worker("w", pause=hold))
    async with start(env.app, worker):
        await asyncio.wait_for(hold.reached.wait(), 10)
        await until(reported, "the units of the run in flight were reported")
        assert worker.store.deadline is not None, "the run is still in flight"
        hold.go.set()


async def test_failing_steps_are_counted_shown_and_reset_by_a_step_that_returns(
    env: DiscordEnv,
) -> None:
    """A loop whose steps raise counts them in a row and reports the count, `status` shows it;
    the first step that returns sets it back to 0 and the line goes."""

    @dataclass
    class Flaky(Store):
        failing: bool = True

        async def due(self) -> tuple[tuple[TenantId, SourceId], ...]:
            if self.failing:
                raise RuntimeError("the database went away")
            return await super().due()

    store = Flaky(env.app, SETTINGS, now=env.clock.now)
    worker = quick(Worker(store, TOKEN, "w", transport=env.transport, runners=env.runners))

    def failed(n: int) -> Callable[[], Awaitable[bool]]:
        async def reported() -> bool:
            row = await beat_row(env, "w")
            return row is not None and (row[1] >= n if n else row[1] == 0)

        return reported

    async with start(env.app, worker):
        await until(failed(3), "three failed steps were reported")
        failing = [line for line in await report_of(env) if "steps failed" in line]
        assert len(failing) == 1 and re.fullmatch(
            r"  The copy worker's last \d+ steps failed\. Look at its log\.", failing[0]
        )
        store.failing = False
        await until(failed(0), "a step that returned was reported")
    assert not [line for line in await report_of(env) if "failed" in line]


async def test_a_copy_write_that_fails_is_logged_by_its_type_alone(
    env: DiscordEnv, production_log: Callable[[], str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A day's write that the database refuses, its statement holding what was copied: the
    failed step is logged and counted, and no line holds the words. The failed run keeps its
    source's lease, so the steps after it find nothing to run: the count stands, and the next
    beat still reports it."""

    @dataclass
    class Refuses(Store):
        async def commit_day(self, lease: Lease, write: DayWrite) -> None:
            async with self.engine.connect() as conn:
                await conn.execute(QUOTES_ITS_PARAMETER, {"t": f"{PLANTED} {write.day}"})

    store = Refuses(env.app, SETTINGS, now=env.clock.now)
    worker = quick(Worker(store, TOKEN, "w", transport=env.transport, runners=env.runners))
    steps: list[str] = []
    once = worker.once

    async def counted() -> RunEnd | Literal["idle"]:
        try:
            end = await once()
        except Exception:
            steps.append("failed")
            raise
        steps.append(end)
        return end

    async def idle_after_the_failure() -> bool:
        return "idle" in steps[steps.index("failed") :] if "failed" in steps else False

    async def beat_again() -> bool:
        return await beat_row(env, "w") is not None

    monkeypatch.setattr(worker, "once", counted)
    async with start(env.app, worker):
        await until(idle_after_the_failure, "a step found nothing to run after the failure")
        async with env.owner.begin() as conn:
            await conn.execute(text("DELETE FROM data.worker_beats WHERE worker = 'w'"))
        await until(beat_again, "a beat after that step")
        row = await beat_row(env, "w")
        assert row is not None and row[1] == 1
    out = production_log()
    assert PLANTED not in out
    assert logged(out)["data.copy.step_failed"]["error_type"] == "DBAPIError"


def test_the_copy_module_imports_no_embedder() -> None:
    """Embedding runs beside the copy as a side task, never inside it: nothing in the copy's
    package imports an embedding model's code, numpy or an ONNX runtime."""
    banned = re.compile(
        r"(numpy|onnx|onnxruntime|torch|sentence_transformers)(\.|$)|daimon\.data\.(embed|store\.embeddings)"
    )
    found = [
        f"{path.name}: {name}"
        for path in sorted((DATA / "copy").glob("*.py"))
        for name in _imported(ast.parse(path.read_text()))
        if banned.match(name)
    ]
    assert found == []


def _imported(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            names += [node.module, *(f"{node.module}.{a.name}" for a in node.names)]
    return names


def test_every_side_task_is_in_side_tasks() -> None:
    """A `SideTask` made at a module's top level runs only if the worker's process lists it."""
    made = [
        f"{path.relative_to(DATA)}:{node.lineno}"
        for path in sorted(DATA.rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "SideTask"
    ]
    assert len(made) == len(SIDE_TASKS), made


def test_no_new_env_setting_or_feature_for_worker_and_monitor() -> None:
    """The worker's limits and periods are constants: no setting and no feature names them."""

    def fields(model: type[object], prefix: str = "") -> list[str]:
        out: list[str] = []
        for name, f in getattr(model, "model_fields", {}).items():
            out.append(f"{prefix}{name}")
            if isinstance(f.annotation, type):
                out += fields(f.annotation, f"{prefix}{name}__")
        return out

    worker = re.compile(r"worker|beat|stall|side_task")
    names = [*fields(Settings), *map(str, FEATURES)]
    assert [n for n in names if worker.search(n)] == []


# --- the status ---------------------------------------------------------------------------


async def test_status_parts_are_registered_and_ordered(env: DiscordEnv) -> None:
    """Every part in the package is in `PARTS`, in slot order. A source where every part has
    something to say prints the head, then the problems, then what waits, then the notes,
    each in slot order, with keys unique."""
    defined = {
        node.name
        for path in DATA.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.ClassDef)
        and not any(isinstance(b, ast.Name) and b.id == "Protocol" for b in node.bases)
        and any(isinstance(f, ast.AsyncFunctionDef) and f.name == "lines" for f in node.body)
    }
    assert defined == {type(p).__name__ for p in PARTS}
    slots = [SLOTS.index(p.slot) for p in PARTS]
    assert slots == sorted(slots)

    env.server.answers[f"archived:{TEAM}"] = GENERIC_403
    env.server.answers[f"messages:{GENERAL}"] = MISSING_PERMISSIONS
    await env.until_done()
    day = date(2026, 1, 1)
    await env.mark(TEAM, "delete", day)
    await env.sql("UPDATE data.sources SET word_handling = 'plain' WHERE id = :s")
    first, second = person_key(GUILD, "1"), person_key(GUILD, "2")
    async with env.owner.begin() as conn:  # two erased accounts, as main's purge asks
        ask = "SELECT data.erase_from_copies(:t, :g, ARRAY[:one, :two], true)"
        await conn.execute(text(ask), {"t": env.tenant, "g": GUILD, "one": first, "two": second})
    blocked = '[{"connection": "900", "purging": true, "days": 2}]'  # another server's purge
    await env.sql(
        "UPDATE data.erasures SET refused = 'old_copy', blocked = CAST(:b AS jsonb) "
        "WHERE person_key = :k",
        b=blocked,
        k=first,
    )
    at = await env.value("SELECT continue_at FROM data.source_work WHERE source_id = :s")
    p = Place(env.tenant, GUILD, env.clock.now())
    [found] = await commands.status(SETTINGS, p, env.app)
    assert [line.key for line in found.lines] == [
        "refused.cannot_read.0",
        "erasure.old_copy",
        "worker.silent",
        "hidden.marks",
        "refused.held.0",
        "erasure.waiting",
        "search.word_handling",
        "worker.changes_now",
    ]
    assert found.render() == [
        f"Server {GUILD}: copying, not yet readable. Not up to date. Part of it is waiting on "
        f"Discord. Tried again at {at:%H:%M} UTC.",
        "  #general: the bot is not allowed to read this channel, so it is not copied. What was "
        "copied from it stays hidden until the bot can read it again.",
        "  The names of 1 erased account can't be taken out yet: some days were copied before "
        "the copy kept who each day names. The copy worker takes the names out on its own once "
        "they are gone. Server 900 has 2 days of a purge that stopped part way. Finish the "
        "purge: daimon sources purge --guild 900",
        "  No copy worker has reported. Check that it is running.",
        "  1 day is hidden until read again.",
        "  #team: Discord refused the list of its archived threads.",
        "  Taking the names of 1 erased account out of the copied days. The copy worker does it "
        "on its own.",
        f"  Word handling is changing to plain: {await chunks(env)} chunks are left to rewrite.",
        "  1 change to read now.",
    ]


async def chunks(env: DiscordEnv) -> object:
    return await env.value("SELECT count(*) FROM data.chunks WHERE source_id = :s")


async def test_status_json_matches_the_text(env: DiscordEnv) -> None:
    """`status --json` is a list with each source's state, whether it is readable, its head and
    its lines: the same words as the text, each line with its key and severity."""
    await env.mark(TEAM, "delete", date(2026, 1, 1))
    p = Place(env.tenant, None, env.clock.now())
    found = await commands.status(SETTINGS, p, env.app)
    [got] = json.loads(commands.status_json(found))
    assert (got["source"], got["guild"], got["state"], got["readable"]) == (
        str(env.source),
        GUILD,
        "first_copy",
        False,
    )
    lines = [f"  {line['text']}" for line in got["lines"]]
    assert [got["head"], *lines] == commands.status_text(p, found)
    assert {line["key"]: line["severity"] for line in got["lines"]} == {
        "hidden.marks": "waiting",
        "worker.silent": "problem",
        "worker.changes_now": "note",
    }


@dataclass(frozen=True)
class _Broken:
    slot: Slot = "review"

    async def lines(self, at: Context) -> Sequence[Line]:
        await at.conn.execute(text("SELECT * FROM data.no_such_table"))
        return ()


@dataclass(frozen=True)
class _Quotes:
    slot: Slot = "review"

    async def lines(self, at: Context) -> Sequence[Line]:
        await at.conn.execute(QUOTES_ITS_PARAMETER, {"t": PLANTED})
        return ()


async def test_one_failing_part_does_not_hide_the_others(
    env: DiscordEnv, production_log: Callable[[], str]
) -> None:
    """A part that fails in the database becomes one problem line with a key of its own, the
    error is logged by its type alone, and the parts after it still read in the same
    transaction."""
    await env.mark(TEAM, "delete", date(2026, 1, 1))
    parts = (HeadPart(), HiddenPart(), _Broken(), LatePart(), _Quotes())
    [found] = await source_reports(env.app, SETTINGS, env.tenant, parts, now=env.clock.now())
    assert found.render() == [
        f"Server {GUILD}: copying, not yet readable. The first copy is running.",
        "  Part of this status could not be read (review). The log says why.",
        "  Part of this status could not be read (review). The log says why.",
        "  1 day is hidden until read again.",
        "  1 change to read now.",
    ]
    assert [line.key for line in found.lines][:2] == [
        "review.part_failed._Broken",
        "review.part_failed._Quotes",
    ]
    out = production_log()
    assert PLANTED not in out
    failed = [json.loads(line) for line in out.splitlines() if "data.status.part_failed" in line]
    assert [(e["part"], e["error_type"]) for e in failed] == [
        ("_Broken", "ProgrammingError"),
        ("_Quotes", "DBAPIError"),
    ]


async def test_stalled_counts_only_work_a_worker_can_do_now(env: DiscordEnv) -> None:
    """A worker that reports and has done nothing for thirty minutes is stalled only while the
    source has work it could do: not while the source waits on Discord, even in its first
    copy, and while it waits on Discord for one part and another part is due, it is."""
    await env.sql(
        "INSERT INTO data.worker_beats (worker, progress_at) "
        "VALUES ('w', now() - CAST(:p AS interval))",
        p=STALLED,
    )
    stalled = "  The copy worker has done no work since"

    async def says() -> tuple[str, bool]:
        [found] = await source_reports(
            env.app, SETTINGS, env.tenant, (HeadPart(), WorkerPart()), now=env.clock.now()
        )
        return found.state, any(line.startswith(stalled) for line in found.render())

    assert await says() == ("first_copy", True)
    later = env.clock.now() + timedelta(hours=1)
    await env.sql(
        "UPDATE data.source_work SET continue_at = :c, continue_wait = true WHERE source_id = :s",
        c=later,
    )
    assert await says() == ("first_copy", False), "Discord's wait is not the worker's"

    await env.sql("UPDATE data.source_work SET continue_at = NULL WHERE source_id = :s")
    env.server.answers[f"archived:{TEAM}"] = GENERIC_403
    await env.until_done()
    assert await says() == ("waiting", False), "nothing else to do until its retry"
    await env.mark(TEAM, "delete", date(2026, 1, 1))
    assert await says() == ("waiting", True), "a change is due beside the wait"


async def test_the_heartbeat_read_does_not_scan_old_reports(env: DiscordEnv) -> None:
    """Every process start adds a row: the status reads the fresh ones and the latest through
    an index, never the whole history, however long it grows."""
    async with env.owner.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO data.worker_beats (worker, beat_at) SELECT 'old-' || n, "
                "now() - make_interval(mins => n) FROM generate_series(3, 20000) n"
            )
        )
    async with env.owner.connect() as conn:
        await conn.execute(text("ANALYZE data.worker_beats"))
        got = await conn.execute(text(f"EXPLAIN {READ_BEATS}"), BEAT_ARGS)
        plan = "\n".join(str(row[0]) for row in got)
    assert "worker_beats_beat_at" in plan and "Seq Scan" not in plan, plan


@pytest.mark.parametrize(
    ("rows", "said"),
    [
        pytest.param([], ["No copy worker has reported. Check that it is running."], id="none"),
        pytest.param(
            [("old", FIVE_MIN, FIVE_MIN, 0)],
            ["The copy worker has not reported since {beat} UTC. Check that it is running."],
            id="silent",
        ),
        pytest.param(
            [("w", NOW, STALLED, 0)],
            [
                "The copy worker has done no work since {progress} UTC. Look at its log, then "
                "restart it."
            ],
            id="stalled",
        ),
        pytest.param(
            [("w", NOW, NOW, 3)],
            ["The copy worker's last 3 steps failed. Look at its log."],
            id="failing",
        ),
        pytest.param(
            [("old", FIVE_MIN, FIVE_MIN, 7), ("w", NOW, NOW, 0)],
            [],
            id="the_freshest_counts",
        ),
    ],
)
async def test_the_worker_part_says_silent_stalled_and_failing(
    env: DiscordEnv, rows: list[tuple[str, timedelta, timedelta, int]], said: list[str]
) -> None:
    """For a source in its first copy: no report within two minutes, reports with no unit done
    for thirty, and steps failing in a row each give one line; a healthy worker gives none,
    and an old row of a process that ended is not read."""
    for worker, beat_ago, progress_ago, failed in rows:
        await env.sql(
            "INSERT INTO data.worker_beats (worker, beat_at, progress_at, failed_steps) "
            "VALUES (:w, now() - CAST(:b AS interval), now() - CAST(:p AS interval), :f)",
            w=worker,
            b=beat_ago,
            p=progress_ago,
            f=failed,
        )
    stamp = (
        "SELECT to_char(max(beat_at) AT TIME ZONE 'UTC', 'DD Mon HH24:MI') AS beat, "
        "to_char(min(progress_at) AT TIME ZONE 'UTC', 'DD Mon HH24:MI') AS progress "
        "FROM data.worker_beats"
    )
    async with env.app.connect() as conn:
        times = (await conn.execute(text(stamp))).mappings().one()
    got = await report_of(env, (HeadPart(), WorkerPart(Limits())))
    assert got[1:] == [f"  {s.format(**times)}" for s in said]
