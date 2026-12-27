"""End-to-end routines runtime: scheduler tick -> fake MA -> record_result.

This is the canonical proof that the routines integration coverage closes:

1. ``last_result_tail`` is populated on success.
2. ``last_error`` is populated on failure (``session.error`` event).
3. The advisory lock blocks a second scheduler until the first loses its session.

The tests take a real ``AsyncEngine`` bound to the test Postgres from the
``schema_engine`` fixture, an own pooled engine on the worker's test schema. The
scheduler's ``run`` is invoked through its ``_engine_override`` and
``_anthropic_factory`` test seams so production wiring is exercised
end-to-end without touching real network or the live Anthropic API.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import sys
import uuid
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from functools import partial
from typing import Any

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from anthropic.types.beta.sessions import BetaManagedAgentsSessionEvent
from anthropic.types.beta.sessions.beta_managed_agents_agent_message_event import (
    BetaManagedAgentsAgentMessageEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_retry_status_terminal import (
    BetaManagedAgentsRetryStatusTerminal,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_end_turn import (
    BetaManagedAgentsSessionEndTurn,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_error_event import (
    BetaManagedAgentsSessionErrorEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import (
    BetaManagedAgentsSessionStatusIdleEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import (
    BetaManagedAgentsTextBlock,
)
from anthropic.types.beta.sessions.beta_managed_agents_unknown_error import (
    BetaManagedAgentsUnknownError,
)
from daimon.adapters.scheduler import main as scheduler_main
from daimon.adapters.scheduler.main import run as scheduler_run
from daimon.core.agent_chat_turns import AgentChats
from daimon.core.config import Settings
from daimon.core.features import deployment
from daimon.core.scheduler import RoutineDispatcher, RoutineFireStore
from daimon.core.stores import tenant_ledger
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import INTERRUPTED_ERROR, create_routine, get_routine
from daimon.core.turn import driver as turn_driver
from daimon.core.turn.io import MuxTurnIO, TurnIO
from daimon.core.turn.outcomes import current_outcome
from daimon.core.turn.termination import TerminationReason
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    json_body,
    list_response,
    make_fake_memory_store_handler,
    send_events_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_config, ma_session
from mux.testing.drivers.anthropic.ma_transport import ScriptedTransport
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker


@contextmanager
def _scheduler_settings_without_dotenv() -> Iterator[None]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            scheduler_main, "load_settings", partial(scheduler_main.load_settings, _env_file=None)
        )
        patch.setattr(
            deployment, "FeatureEnvSettings", partial(deployment.FeatureEnvSettings, _env_file=None)
        )
        deployment.env_features.cache_clear()
        try:
            yield
        finally:
            deployment.env_features.cache_clear()


@pytest.fixture(autouse=True)
def isolate_scheduler_process_setup(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep the live scheduler path while leaving the pytest worker's hooks alone."""
    monkeypatch.setattr(scheduler_main, "configure_logging", lambda _level: None)
    monkeypatch.setattr(scheduler_main, "init_sentry", lambda **_kwargs: None)
    monkeypatch.setattr(scheduler_main, "mark_shutting_down", lambda: None)
    with _scheduler_settings_without_dotenv():
        yield


@pytest.fixture
def turn_io_spy(monkeypatch: pytest.MonkeyPatch) -> list[TurnIO]:
    """Every turn I/O the driver built during the test, in order.

    The headless runner reaches ``turn_io`` through the driver, so wrapping the
    driver's binding records which implementation a fire really ran on.
    """
    built: list[TurnIO] = []
    real = turn_driver.turn_io  # pyright: ignore[reportPrivateImportUsage]

    def spy(*args: object, **kwargs: object) -> TurnIO:
        io = real(*args, **kwargs)  # pyright: ignore[reportArgumentType]
        built.append(io)
        return io

    monkeypatch.setattr(turn_driver, "turn_io", spy)
    return built


def _assert_ran_on_configured_path(built: list[TurnIO], *, fires: int) -> None:
    """Each fire built exactly one mux turn I/O."""
    assert len(built) == fires, f"expected {fires} turn I/O for {fires} fire(s), got {built!r}"
    assert all(type(io) is MuxTurnIO for io in built), built


_NOW = dt.datetime(2026, 5, 8, 12, 0, 0, tzinfo=dt.UTC)


def _test_dsn() -> str:
    url = os.environ.get("DAIMON_DATABASE__TEST_URL")
    if not url:
        pytest.skip("DAIMON_DATABASE__TEST_URL must be set for integration tests")
    return url


def _set_required_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """``load_settings()`` requires database + anthropic + mcp.jwt_secret."""
    monkeypatch.setenv("DAIMON_DATABASE__URL", _test_dsn())
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "test-key")
    monkeypatch.setenv("DAIMON_MCP__JWT_SECRET", "x" * 32)
    monkeypatch.delenv("DAIMON_DISCORD__BOT_TOKEN", raising=False)
    monkeypatch.delenv("DAIMON_FEATURES__ROUTINES", raising=False)
    monkeypatch.delenv("DAIMON_SCHEDULER__MAX_AGE_S", raising=False)
    # public_url makes _validate_mcp_settings pass and drives create_session
    # down the vault-attach branch. Set it explicitly so the test does not
    # depend on a local .env (absent in CI).
    monkeypatch.setenv("DAIMON_MCP__PUBLIC_URL", "https://mcp.test.example")
    # Use a unique advisory-lock key per test so they don't contend with
    # each other or with any other scheduler on this DB.
    monkeypatch.setenv("DAIMON_SCHEDULER__ADVISORY_LOCK_KEY", str(uuid.uuid4().int >> 65))


def _anthropic_factory(
    *,
    agents: list[BetaManagedAgentsAgent],
    environments: list[BetaEnvironment],
    events: list[BetaManagedAgentsSessionEvent],
) -> Callable[[Settings], Awaitable[AsyncAnthropic]]:
    """Serve a routine fire through the real SDK and an isolated MA transport."""
    router = MARouter()
    router.add_agent_list(*(agent for agent in agents if agent.archived_at is None))
    router.add_environment_list(*environments)
    for agent in agents:
        router.add_agent(agent)
    for environment in environments:
        router.add_environment(environment)

    memory_handler = make_fake_memory_store_handler()
    router.add("POST", r"/v1/memory_stores", lambda request, _match: memory_handler(request))
    router.add("GET", r"/v1/vaults", lambda _request, _match: list_response([]))
    router.add(
        "POST",
        r"/v1/vaults",
        lambda _request, _match: httpx.Response(200, json={"id": "vault_test"}),
    )
    router.add(
        "POST",
        r"/v1/vaults/vault_test/credentials",
        lambda _request, _match: httpx.Response(200, json={}),
    )

    created_sessions = 0

    def create_session(request: httpx.Request, _match: object) -> httpx.Response:
        nonlocal created_sessions
        created_sessions += 1
        body = json_body(request)
        agent = next(agent for agent in agents if agent.id == body["agent"])
        session = ma_session(
            id="ses_test" if created_sessions == 1 else f"ses_test_{created_sessions}",
            agent=agent,
            environment_id=body["environment_id"],
            metadata=body.get("metadata", {}),
            resources=body.get("resources", []),
            vault_ids=body.get("vault_ids", []),
        )
        router.add_session(session)
        return httpx.Response(200, json=session.model_dump(mode="json"))

    router.add("POST", r"/v1/sessions", create_session)
    router.add("GET", r"/v1/sessions", lambda _request, _match: list_response([]))
    router.add(
        "POST",
        r"/v1/sessions/ses_test(?:_\d+)?/events",
        lambda _request, _match: send_events_response(),
    )
    router.add(
        "GET",
        r"/v1/sessions/ses_test(?:_\d+)?/events/stream",
        lambda _request, _match: sse_response([event.model_dump(mode="json") for event in events]),
    )
    router.add(
        "GET",
        r"/v1/sessions/ses_test(?:_\d+)?/events",
        lambda _request, _match: list_response([event.model_dump(mode="json") for event in events]),
    )
    transport = ScriptedTransport(router=router)

    async def factory(_settings: Settings) -> AsyncAnthropic:
        return transport.client(max_retries=0)

    return factory


def _build_fake_anthropic_factory(
    events: list[BetaManagedAgentsSessionEvent],
    *,
    tenant_id: uuid.UUID,
    agent_id: str = "agent_x",
    agent_name: str = "daimon",
    env_id: str = "env_default",
) -> Callable[[Settings], Awaitable[AsyncAnthropic]]:
    now_dt = dt.datetime.now(dt.UTC)
    return _anthropic_factory(
        agents=[
            ma_agent(
                id=agent_id,
                name=agent_name,
                model=ma_model_config(speed="standard"),
                tenant_id=tenant_id,
                created_at=now_dt,
            )
        ],
        environments=[
            ma_environment(
                id=env_id, name="default", tenant_id=tenant_id, created_at=now_dt.isoformat()
            )
        ],
        events=events,
    )


async def test_end_to_end_tick_populates_last_result_tail(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
    turn_io_spy: list[TurnIO],
) -> None:
    engine, sm, tenant_id = schema_engine
    _set_required_env(monkeypatch)

    # Seed one due routine.
    async with sm() as s, s.begin():
        row = await create_routine(
            s,
            created_by_user_id="u1",
            agent_id="agent_x",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="ROUTINE_FIRED",
            next_fire_at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tenant_id=tenant_id,
        )

    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="ROUTINE_FIRED")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]

    rc = await scheduler_run(
        ["--once"],
        _anthropic_factory=_build_fake_anthropic_factory(events, tenant_id=tenant_id),
        _engine_override=engine,
    )
    assert rc == 0, "scheduler --once should exit 0 on success"
    _assert_ran_on_configured_path(turn_io_spy, fires=1)

    async with sm() as s:
        refreshed = await get_routine(s, row.id, tenant_id=tenant_id)
    assert refreshed is not None
    assert refreshed.last_result_tail == "ROUTINE_FIRED", (
        "tail should carry the agent.message text from the fake MA"
    )
    assert refreshed.last_error is None, "no error should be recorded on success"
    assert refreshed.last_fired_at is not None, "claim sets last_fired_at"


@pytest.mark.usefixtures("fire_error_write_budget")
async def test_failure_records_last_error(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
    turn_io_spy: list[TurnIO],
) -> None:
    engine, sm, tenant_id = schema_engine
    _set_required_env(monkeypatch)

    async with sm() as s, s.begin():
        row = await create_routine(
            s,
            created_by_user_id="u1",
            agent_id="agent_x",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="will-fail",
            next_fire_at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tenant_id=tenant_id,
        )

    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsSessionErrorEvent(
            id="evt_err_1",
            type="session.error",
            processed_at=_NOW,
            error=BetaManagedAgentsUnknownError(
                type="unknown_error",
                message="upstream boom",
                retry_status=BetaManagedAgentsRetryStatusTerminal(type="terminal"),
            ),
        ),
    ]

    rc = await scheduler_run(
        ["--once"],
        _anthropic_factory=_build_fake_anthropic_factory(events, tenant_id=tenant_id),
        _engine_override=engine,
    )
    assert rc == 0, "scheduler exits 0 even when a fire fails — error is per-routine"
    _assert_ran_on_configured_path(turn_io_spy, fires=1)

    async with sm() as s:
        refreshed = await get_routine(s, row.id, tenant_id=tenant_id)
    assert refreshed is not None
    assert refreshed.last_result_tail is None, "no tail on failure"
    assert refreshed.last_error is not None, "last_error must be recorded"
    # Post-19-09: headless_runner delegates its drain to the core turn
    # driver, which raises the failed turn's own TurnError (kind-prefixed,
    # e.g. "upstream: ...") rather than the old bespoke
    # RuntimeError("session.error: ..."). scheduler.py's catch-all records
    # `f"{type(err).__name__}: {err}"`.
    assert refreshed.last_error.startswith("TurnError: upstream:"), (
        f"unexpected error format: {refreshed.last_error!r}"
    )


async def _run_replacement(schema: str, tenant_id: str) -> int:
    engine = build_test_engine(_test_dsn(), schema, pool_pre_ping=True)
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="took over")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    try:
        with _scheduler_settings_without_dotenv():
            return await scheduler_run(
                ["--once"],
                _anthropic_factory=_build_fake_anthropic_factory(
                    events, tenant_id=uuid.UUID(tenant_id)
                ),
                _engine_override=engine,
            )
    finally:
        await engine.dispose()


async def _seed_lock_test_routines(
    sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, due: dt.datetime
) -> list[RoutineRow]:
    async with sm.begin() as s:
        return [
            await create_routine(
                s,
                created_by_user_id="u1",
                agent_id="agent_x",
                agent_name="daimon",
                cron_expr="0 0 1 1 *",
                timezone_="UTC",
                trigger_message="takes over once",
                next_fire_at=due,
                tenant_id=tenant_id,
            )
            for _ in range(2)
        ]


async def test_advisory_lock_blocks_second_run(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    turn_io_spy: list[TurnIO],
) -> None:
    engine, sm, tenant_id = schema_engine
    _set_required_env(monkeypatch)
    monkeypatch.setenv("DAIMON_SCHEDULER__TICK_INTERVAL_S", "3600")

    monkeypatch.setenv("DAIMON_SCHEDULER__MAX_CONCURRENT_FIRES", "1")
    due = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5)
    rows = await _seed_lock_test_routines(sm, tenant_id, due)

    started, draining, finish_drain = asyncio.Event(), asyncio.Event(), asyncio.Event()
    fired: list[uuid.UUID] = []

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_running"
        started.set()
        await asyncio.Future()

    async def build_fire(**_kwargs: object) -> Callable[[RoutineRow], Awaitable[None]]:
        return fire

    async def drain_chats(_chats: AgentChats) -> None:
        draining.set()
        await finish_drain.wait()

    ticked = asyncio.Event()
    entered = {name: asyncio.Event() for name in ("housekeeping", "erasure")}
    ended: set[str] = set()
    acquired: list[AsyncConnection | None] = []
    backend: int | None = None
    acquire = scheduler_main._acquire_advisory_lock  # pyright: ignore[reportPrivateUsage]
    tick = scheduler_main._run_one_tick_step  # pyright: ignore[reportPrivateUsage]

    async def record_acquisition(db: AsyncEngine, key: int) -> AsyncConnection | None:
        nonlocal backend
        connection = await acquire(db, key)
        if not acquired and connection is not None:
            backend = await connection.scalar(text("SELECT pg_backend_pid()"))
            await connection.rollback()
        acquired.append(connection)
        return connection

    async def observe_tick(**kwargs: Any) -> None:
        await tick(**kwargs)
        if not kwargs.get("wait_for_completion"):
            assert not ticked.is_set(), "the old scheduler reached another tick"
            ticked.set()

    def parked(name: str) -> Callable[..., Awaitable[None]]:
        async def hold(*_args: object, **_kwargs: object) -> None:
            entered[name].set()
            try:
                await asyncio.Future()
            finally:
                ended.add(name)

        return hold

    async def run(*args: str) -> int:
        return await scheduler_run(
            list(args),
            _anthropic_factory=_build_fake_anthropic_factory([], tenant_id=tenant_id),
            _engine_override=engine,
        )

    monkeypatch.setattr(scheduler_main, "_acquire_advisory_lock", record_acquisition)
    monkeypatch.setattr(scheduler_main, "_run_one_tick_step", observe_tick)
    async with hang_limit("the routine owner to release its work"), asyncio.TaskGroup() as runs:
        with monkeypatch.context() as first:
            first.setattr(scheduler_main, "_send_held_owner_notices", parked("housekeeping"))
            first.setattr(scheduler_main, "sweep_erasure", parked("erasure"))
            first.setattr(scheduler_main, "_build_fire", build_fire)
            first.setattr(AgentChats, "wait", drain_chats)
            owner = runs.create_task(run())
            try:
                await ticked.wait()
                for barrier in entered.values():
                    await barrier.wait()

                await started.wait()
                assert len(fired) == 1
                running = next(row for row in rows if row.id == fired[0])
                queued = next(row for row in rows if row.id != fired[0])

                assert await run("--once") == 1
                async with sm() as s:
                    observed = await get_routine(s, queued.id, tenant_id=tenant_id)
                    assert observed is not None and observed.last_fired_at is not None
                assert len(fired) == 1, "the owner has one running and one queued fire"

                assert backend is not None
                async with engine.connect() as control:
                    assert await control.scalar(
                        text("SELECT pg_terminate_backend(:pid)"), {"pid": backend}
                    )
                await draining.wait()
                assert not owner.done()
                assert ended == set(entered)
                async with sm() as s:
                    interrupted = await get_routine(s, running.id, tenant_id=tenant_id)
                    returned = await get_routine(s, queued.id, tenant_id=tenant_id)
                assert interrupted is not None and interrupted.last_error == INTERRUPTED_ERROR
                assert returned is not None and returned.next_fire_at == due

                child = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    "import asyncio, runpy, sys; "
                    "run = runpy.run_path(sys.argv[1])['_run_replacement']; "
                    "sys.exit(asyncio.run(run(*sys.argv[2:])))",
                    __file__,
                    db_schema,
                    str(tenant_id),
                )
                try:
                    async with hang_limit("the replacement routine process to finish"):
                        assert await child.wait() == 0
                finally:
                    if child.returncode is None:
                        child.kill()
                        await child.wait()

                async with sm() as s:
                    after = await get_routine(s, queued.id, tenant_id=tenant_id)
                assert after is not None and after.last_fired_at is not None
                assert after.last_error is None and after.last_result_tail == "took over"
                assert not owner.done() and fired == [running.id]
            finally:
                finish_drain.set()
            assert await owner == 1
            assert len(acquired) == 2 and acquired[1] is None
            assert acquired[0] is not None and acquired[0].closed
    _assert_ran_on_configured_path(turn_io_spy, fires=0)


async def test_once_returns_queued_routine_when_lock_is_lost(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, sm, tenant_id = schema_engine
    _set_required_env(monkeypatch)
    monkeypatch.setenv("DAIMON_SCHEDULER__MAX_CONCURRENT_FIRES", "1")
    due = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5)
    rows = await _seed_lock_test_routines(sm, tenant_id, due)
    started, queued = asyncio.Event(), asyncio.Event()
    fired: list[uuid.UUID] = []
    interruptions: list[str] = []
    acquired_after_loss: list[bool] = []
    dispatcher: RoutineDispatcher | None = None
    backend: int | None = None

    watch = scheduler_main._SchedulerLock.watch  # pyright: ignore[reportPrivateUsage]
    disconnect = scheduler_main._SchedulerLock.on_disconnect  # pyright: ignore[reportPrivateUsage]
    start_claim = RoutineDispatcher.start_claim
    fail = RoutineFireStore.fail

    async def record_backend(owner) -> None:
        nonlocal backend
        await watch(owner)
        backend = int(owner.raw.get_server_pid())

    def free_slot_on_disconnect(owner, raw: object) -> None:
        disconnect(owner, raw)
        assert owner.lost.is_set() and dispatcher is not None
        dispatcher.semaphore.release()

    def track_dispatcher(holder: RoutineDispatcher, row: RoutineRow, work: Any) -> None:
        nonlocal dispatcher
        if dispatcher is None:
            dispatcher = holder
            acquire_slot = holder.semaphore.acquire
            attempts = 0

            async def acquire() -> bool:
                nonlocal attempts
                attempts += 1
                if attempts == 2:
                    queued.set()
                result = await acquire_slot()
                if attempts == 2:
                    acquired_after_loss.append(True)
                return result

            monkeypatch.setattr(holder.semaphore, "acquire", acquire)
        start_claim(holder, row, work)

    async def fire(row: RoutineRow) -> None:
        fired.append(row.id)
        observation = current_outcome.get()
        assert observation is not None
        observation.session_id = "ses_running"
        started.set()
        await asyncio.Future()

    async def build_fire(**_kwargs: object) -> Callable[[RoutineRow], Awaitable[None]]:
        return fire

    async def record_failure(
        store: RoutineFireStore,
        session: AsyncSession,
        *,
        error: str,
        reason: TerminationReason | None,
    ) -> bool | None:
        if reason is TerminationReason.INTERRUPTED:
            interruptions.append(error)
        return await fail(store, session, error=error, reason=reason)

    monkeypatch.setattr(scheduler_main._SchedulerLock, "watch", record_backend)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(scheduler_main._SchedulerLock, "on_disconnect", free_slot_on_disconnect)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(scheduler_main, "_build_fire", build_fire)
    monkeypatch.setattr(RoutineDispatcher, "start_claim", track_dispatcher)
    monkeypatch.setattr(RoutineFireStore, "fail", record_failure)
    async with hang_limit("the concurrent routine runs"), asyncio.TaskGroup() as runs:
        owner = runs.create_task(
            scheduler_run(
                ["--once"],
                _anthropic_factory=_build_fake_anthropic_factory([], tenant_id=tenant_id),
                _engine_override=engine,
            )
        )
        await started.wait()
        await queued.wait()
        assert len(fired) == 1 and backend is not None
        async with engine.connect() as control:
            assert await control.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": backend})
        assert await owner == 1

    assert not acquired_after_loss and len(fired) == 1
    assert interruptions == [INTERRUPTED_ERROR]
    running = next(row for row in rows if row.id == fired[0])
    waiting = next(row for row in rows if row.id != fired[0])
    async with sm() as session:
        interrupted = await get_routine(session, running.id, tenant_id=tenant_id)
        returned = await get_routine(session, waiting.id, tenant_id=tenant_id)
    assert interrupted is not None and interrupted.last_error == INTERRUPTED_ERROR
    assert returned is not None and returned.next_fire_at == due and returned.last_error is None


def _build_archived_agent_factory(
    events: list[BetaManagedAgentsSessionEvent],
    *,
    tenant_id: uuid.UUID,
    stale_agent_id: str,
    fresh_agent_id: str,
    agent_name: str = "daimon",
    env_id: str = "env_default",
) -> Callable[[Settings], Awaitable[AsyncAnthropic]]:
    now_dt = dt.datetime.now(dt.UTC)
    archived_agent = ma_agent(
        id=stale_agent_id,
        name=agent_name,
        model=ma_model_config(speed="standard"),
        tenant_id=tenant_id,
        created_at=now_dt,
        archived_at=now_dt,
    )
    fresh_agent = ma_agent(
        id=fresh_agent_id,
        name=agent_name,
        model=ma_model_config(speed="standard"),
        tenant_id=tenant_id,
        created_at=now_dt,
    )
    return _anthropic_factory(
        agents=[archived_agent, fresh_agent],
        environments=[
            ma_environment(
                id=env_id, name="default", tenant_id=tenant_id, created_at=now_dt.isoformat()
            )
        ],
        events=events,
    )


async def test_fire_heals_archived_agent_id(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
    turn_io_spy: list[TurnIO],
) -> None:
    """Acceptance test: routine has an archived ``agent_id``;
    fire resolves a fresh id via tag lookup, persists the heal, and completes
    the turn successfully.
    """
    engine, sm, tenant_id = schema_engine
    _set_required_env(monkeypatch)

    async with sm() as s, s.begin():
        row = await create_routine(
            s,
            created_by_user_id="u1",
            agent_id="ag_stale",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="HEALED",
            next_fire_at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tenant_id=tenant_id,
        )

    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg_1",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="HEALED")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle_1",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]

    rc = await scheduler_run(
        ["--once"],
        _anthropic_factory=_build_archived_agent_factory(
            events,
            tenant_id=tenant_id,
            stale_agent_id="ag_stale",
            fresh_agent_id="ag_fresh",
        ),
        _engine_override=engine,
    )
    assert rc == 0, "scheduler --once should exit 0 on success"
    _assert_ran_on_configured_path(turn_io_spy, fires=1)

    async with sm() as s:
        refreshed = await get_routine(s, row.id, tenant_id=tenant_id)
    assert refreshed is not None
    assert refreshed.agent_id == "ag_fresh", (
        "resolver should heal the archived agent_id to the fresh tag-lookup match"
    )
    assert refreshed.last_result_tail == "HEALED", (
        "fire should complete the turn after the resolver heals the stale id"
    )
    assert refreshed.last_error is None, "no error should be recorded on heal-then-succeed"


def _build_two_tenant_fake_anthropic_factory(
    *,
    tenant_id_a: uuid.UUID,
    tenant_id_b: uuid.UUID,
    agent_id_a: str = "agent_a",
    agent_id_b: str = "agent_b",
    env_id_a: str = "env_a",
    env_id_b: str = "env_b",
) -> Callable[[Settings], Awaitable[AsyncAnthropic]]:
    """Both tenants share one SDK transport and resolve their own MA resources."""
    now_dt = dt.datetime.now(dt.UTC)
    events: list[BetaManagedAgentsSessionEvent] = [
        BetaManagedAgentsAgentMessageEvent(
            id="evt_msg",
            type="agent.message",
            processed_at=_NOW,
            content=[BetaManagedAgentsTextBlock(type="text", text="FIRED_OK")],
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id="evt_idle",
            type="session.status_idle",
            processed_at=_NOW,
            stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
        ),
    ]
    return _anthropic_factory(
        agents=[
            ma_agent(
                id=agent_id_a,
                name="daimon",
                model=ma_model_config(speed="standard"),
                tenant_id=tenant_id_a,
                created_at=now_dt,
            ),
            ma_agent(
                id=agent_id_b,
                name="daimon",
                model=ma_model_config(speed="standard"),
                tenant_id=tenant_id_b,
                created_at=now_dt,
            ),
        ],
        environments=[
            ma_environment(
                id=env_id_a, name="default", tenant_id=tenant_id_a, created_at=now_dt.isoformat()
            ),
            ma_environment(
                id=env_id_b, name="default", tenant_id=tenant_id_b, created_at=now_dt.isoformat()
            ),
        ],
        events=events,
    )


async def test_end_to_end_tick_fires_each_routine_under_own_tenant(
    schema_engine: tuple[AsyncEngine, async_sessionmaker[AsyncSession], uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
    turn_io_spy: list[TurnIO],
) -> None:
    """SCHED-01 end-to-end proof: each routine fires under its own tenant_id.

    Two tenants, one routine each. A single --once tick resolves agent and
    environment per row.tenant_id (not a shared boot singleton), producing
    each routine's trigger_message in its own last_result_tail.
    """
    engine, sm, tenant_id_a = schema_engine
    _set_required_env(monkeypatch)

    # Seed a second tenant in the test body (fixture seeds the first).
    async with sm() as s, s.begin():
        tenant_b_row = await make_tenant(s, platform="discord", workspace_id="e2e-guild-b")
        tenant_id_b = tenant_b_row.id
        # Positive balance so the admission gate (is_over_balance) does not block tenant B's fire.
        await tenant_ledger.insert_entry(
            s,
            tenant_id=tenant_id_b,
            delta_usd=Decimal("100"),
            reason="test-seed",
            idempotency_key=f"test-seed:{tenant_id_b}",
        )

    async with sm() as s, s.begin():
        row_a = await create_routine(
            s,
            created_by_user_id="ua",
            agent_id="agent_a",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="FIRED_A",
            next_fire_at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tenant_id=tenant_id_a,
        )
        row_b = await create_routine(
            s,
            created_by_user_id="ub",
            agent_id="agent_b",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="FIRED_B",
            next_fire_at=dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5),
            tenant_id=tenant_id_b,
        )

    rc = await scheduler_run(
        ["--once"],
        _anthropic_factory=_build_two_tenant_fake_anthropic_factory(
            tenant_id_a=tenant_id_a,
            tenant_id_b=tenant_id_b,
        ),
        _engine_override=engine,
    )
    assert rc == 0, "scheduler --once should exit 0 on success"
    _assert_ran_on_configured_path(turn_io_spy, fires=2)

    async with sm() as s:
        refreshed_a = await get_routine(s, row_a.id, tenant_id=tenant_id_a)
        refreshed_b = await get_routine(s, row_b.id, tenant_id=tenant_id_b)

    assert refreshed_a is not None
    assert refreshed_a.last_result_tail == "FIRED_OK", (
        f"tenant_a routine must complete with tail 'FIRED_OK', got {refreshed_a.last_result_tail!r}"
    )
    assert refreshed_a.last_error is None, (
        f"tenant_a routine must have no error, got {refreshed_a.last_error!r}"
    )

    assert refreshed_b is not None
    assert refreshed_b.last_result_tail == "FIRED_OK", (
        f"tenant_b routine must complete with tail 'FIRED_OK', got {refreshed_b.last_result_tail!r}"
    )
    assert refreshed_b.last_error is None, (
        f"tenant_b routine must have no error, got {refreshed_b.last_error!r}"
    )
