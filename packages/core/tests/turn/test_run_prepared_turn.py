"""Unit tests for daimon.core.turn.run.run_prepared_turn -- the D-08/D-09/D-10
one-shot dead-session recovery cycle: `run_turn` wired to the `PreparedTurn`
recorder, and on an upstream 404 with a live mapping row, mark-dead + recreate
+ rebind + reseed + one re-run, never looping on a second consecutive 404.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import re
import subprocess
import sys
import types
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, NoReturn, cast

import anthropic
import httpx
import pytest
import structlog
from anthropic.types import RawMessageStreamEvent
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from anthropic.types.beta.sessions.beta_managed_agents_agent_message_event import (
    BetaManagedAgentsAgentMessageEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import BetaManagedAgentsTextBlock
from anthropic.types.beta.sessions.beta_managed_agents_user_message_event import (
    BetaManagedAgentsUserMessageEvent,
)
from daimon.core._models import ThreadSession
from daimon.core.errors import TurnError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.stores import usage_events
from daimon.core.stores.domain import ThreadSessionRow
from daimon.core.stores.thread_sessions import (
    get_live_thread_session,
    get_thread_session_by_id,
)
from daimon.core.turn import run as run_module
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.lifecycle import InterruptSource, ReconnectReason, TurnLifecycle
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn, bind_recorder
from daimon.core.turn.run import RunOutcome, _is_dead_session, run_prepared_turn
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.termination import TerminationReason
from daimon.testing.builders import plain_turn_deps
from daimon.testing.db import build_test_engine
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import RecordingLifecycle, run_prepared
from daimon.testing.turn_router import turn_events
from mux.contracts.ids import Scope
from mux.errors import UnsupportedCapability
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    make_fake_memory_store_handler,
    not_found_response,
    send_events_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool

from ..conftest import OriginClock, OriginClockFactory, wait_for_origin_lock
from .conftest import make_status_idle

from daimon.testing.factories import (  # isort: skip
    make_account,
    make_tenant,
    make_thread_session,
)

_NOW = datetime(2026, 7, 28, tzinfo=UTC)


def _admission(
    *, account_id: uuid.UUID, agent: BetaManagedAgentsAgent, env: BetaEnvironment
) -> Admission:
    return Admission(
        account_id=account_id,
        agent=agent,
        environment=env,
        config=ResolvedConfig(agent_name="daimon", environment_name="default"),
    )


def with_invocation(
    admission: Admission,
    tenant_id: uuid.UUID,
    *,
    human: bool,
    external_user_id: str,
    channel_id: str = "C1",
    thread_id: str = "thread-1",
) -> Admission:
    """A host-admitted principal for tests of signed execution binding."""
    from daimon.core.authz import AgentRef, Place, Subject, Surface
    from daimon.core.turn.admission import AdmissionGrant

    place = Place(channel_id=thread_id, parent_channel_id=channel_id)
    return dataclasses.replace(
        admission,
        grant=AdmissionGrant(
            tenant_id=tenant_id,
            subject=Subject(platform_user_id=external_user_id),
            surface=Surface.CHANNEL,
            turn_place=place,
            run_place=place,
            agent=AgentRef.of(admission.agent.name),
            channel_id=channel_id,
            thread_id=thread_id,
            is_dm=False,
            human_invocation=human,
            platform="discord",
            public_thread=True,
        ),
    )


def _deps(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    router: MARouter,
) -> TurnDeps:
    return plain_turn_deps(build_fake_anthropic(router.dispatch), sessionmaker)


def _prepared_turn(
    *,
    deps: TurnDeps,
    admission: Admission,
    tenant_id: uuid.UUID,
    external_user_id: str,
    ma_session_id: str,
    mapping_id: uuid.UUID | None,
    session_account_id: uuid.UUID,
) -> PreparedTurn:
    """Build a PreparedTurn directly (bypassing bind_session) so tests can
    control ma_session_id/mapping_id explicitly -- including the
    mapping_id=None negative case bind_session never actually produces."""
    record = bind_recorder(
        deps,
        tenant_id=tenant_id,
        external_user_id=external_user_id,
        ma_session_id=ma_session_id,
        model_id=admission.agent.model.id,
    )
    return PreparedTurn(
        admission=admission,
        ma_session_id=ma_session_id,
        mapping_id=mapping_id,
        watermark=None,
        reused=True,
        session_account_id=session_account_id,
        _record=record,
    )


def _router(
    *,
    session_bodies: list[dict[str, object]],
    dead_session_ids: set[str],
    sent_batches: list[tuple[str, list[dict[str, object]]]] | None = None,
    archived_session_ids: set[str] | None = None,
    events_by_session: dict[str, list[dict[str, object]]] | None = None,
    created_model: str = "claude-sonnet-4-6",
) -> MARouter:
    """A router serving memory-store cold-provision, session-create (each
    call assigns the next `sess_N` id), events.send, events.list and
    events.stream -- returning a 404 not_found for any session id in
    `dead_session_ids`, else one terminal `session.status_idle` (end_turn)
    event.

    `archived_session_ids` is the OTHER dead-session signature: the stream
    opens, and `events.send` answers with MA's archived-session 400. That is
    the signature whose event log is still readable (capability matrix
    P9.d/P9.c), which `events_by_session` supplies -- a session absent from
    that mapping 404s on `events.list`, exactly as a deleted one does.

    `created_model` is the model every session created through this router
    freezes; it decides whether the replacement can be sent a
    `system.message` at all."""
    archived = archived_session_ids or set()
    listable_events = events_by_session or {}
    router = MARouter()
    memory_handler = make_fake_memory_store_handler()

    def _memory(request: httpx.Request, _match: object) -> httpx.Response:
        return memory_handler(request)

    router.add("POST", r"/v1/memory_stores", _memory)

    def _session_create(request: httpx.Request, _match: object) -> httpx.Response:
        body = json.loads(request.content)
        new_id = f"sess_{len(session_bodies) + 1}"
        session_bodies.append(body)
        return httpx.Response(
            200,
            json={
                "id": new_id,
                "type": "session",
                "agent": {
                    # A bare id, or `agent_with_overrides` carrying one.
                    "id": body["agent"]["id"] if isinstance(body["agent"], dict) else body["agent"],
                    "mcp_servers": [],
                    "model": {"id": created_model},
                    "name": "daimon",
                    "skills": [],
                    "tools": [],
                    "type": "agent",
                    "version": 1,
                },
                "created_at": "2026-07-28T00:00:00Z",
                "outcome_evaluations": [],
                "environment_id": body["environment_id"],
                "metadata": {},
                "resources": [],
                "stats": {},
                "status": "idle",
                "updated_at": "2026-07-28T00:00:00Z",
                "usage": {},
                "vault_ids": [],
            },
        )

    router.add("POST", r"/v1/sessions", _session_create)

    def _send(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        sid = match.group("sid")
        if sid in archived:
            return httpx.Response(
                400,
                json={
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "message": f"Cannot send events to archived session: {sid}",
                    },
                },
            )
        if sent_batches is not None:
            sent_batches.append((sid, json.loads(request.content)["events"]))
        return send_events_response()

    router.add("POST", r"/v1/sessions/(?P<sid>[^/]+)/events", _send)

    def _events_list(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        sid = match.group("sid")
        if sid not in listable_events:
            return not_found_response("session gone")
        return list_response(listable_events[sid])

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events", _events_list)

    def _stream(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        sid = match.group("sid")
        if sid in dead_session_ids:
            return not_found_response("session gone")
        idle = make_status_idle(event_id="evt_idle")
        return sse_response([idle.model_dump(mode="json")])

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _stream)

    return router


async def _reseed() -> str:
    return "full history reseed"


def _recovery_lifecycle(_cancel: asyncio.Event) -> RecordingLifecycle:
    return RecordingLifecycle()


class _AlwaysRaisingRenderLifecycle:
    """`on_render` always raises; every other hook forwards to an inner
    `RecordingLifecycle` so terminal-hook firing is still observable.

    Used to prove the driver's per-tick render error policy composes
    cleanly with D-08 recovery: a render failure inside the recovery
    turn's own render loop must not derail `run_prepared_turn`'s outcome
    -- `on_render`'s exceptions are swallowed inside `run_turn`'s render
    loop itself, long before `run_prepared_turn`'s own error handling
    could ever see them.
    """

    def __init__(self) -> None:
        self.inner = RecordingLifecycle()
        self.render_calls = 0

    async def on_render(self, state: TurnState) -> None:
        self.render_calls += 1
        raise RuntimeError("adapter render boom")

    async def on_terminal_success(self, state: TurnState) -> None:
        await self.inner.on_terminal_success(state)

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        await self.inner.on_terminal_failure(state, err)

    async def on_sse_event(self, event: RawMessageStreamEvent) -> None:
        await self.inner.on_sse_event(event)

    async def on_reconnect(self, reason: ReconnectReason) -> None:
        await self.inner.on_reconnect(reason)

    async def on_rate_limited(self, until: datetime | None) -> None:
        await self.inner.on_rate_limited(until)

    async def on_interrupt_sent(self, source: InterruptSource) -> None:
        await self.inner.on_interrupt_sent(source)


async def test_happy_path_runs_once_and_returns_recovered_false(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-1",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-1")

    assert outcome.recovered is False, "a clean run must not recover"
    assert outcome.ma_session_id == "sess_1", "must report the original session id"
    assert outcome.mapping_id == row.id, "must report the original mapping id"
    assert outcome.state.error is None, "a clean idle-end-turn run has no error"
    assert outcome.termination is TerminationReason.COMPLETED
    assert len(session_bodies) == 0, "no create_session call on the happy path"


@pytest.mark.parametrize("recovers", [False, True])
async def test_a_failed_memory_state_record_never_fails_a_completed_turn(
    monkeypatch: pytest.MonkeyPatch,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    recovers: bool,
) -> None:
    from daimon.core.turn import run as run_module
    from sqlalchemy.exc import OperationalError

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-memory-record",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    attempts: list[str] = []

    async def failing_record(*args: object, session_id: str, **kwargs: object) -> None:
        attempts.append(session_id)
        raise OperationalError("upsert repo_memory_sessions", {}, Exception("connection lost"))

    monkeypatch.setattr(run_module, "record_memory_prefix", failing_record)
    router = _router(session_bodies=[], dead_session_ids={"sess_old"} if recovers else set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    lifecycle = RecordingLifecycle()
    outcome = await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-memory-record", lifecycle=lifecycle
    )

    assert attempts == [outcome.ma_session_id]
    assert outcome.recovered is recovers
    assert outcome.state.error is None
    assert outcome.termination is TerminationReason.COMPLETED
    assert lifecycle.terminal_failures == []


async def test_every_log_line_of_a_turn_names_its_backend(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-1",
        ma_session_id="sess_1",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(account_id=account.id, agent=agent, env=env),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    with structlog.testing.capture_logs(
        processors=[structlog.contextvars.merge_contextvars]
    ) as logs:
        await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-1")

    turn_lines = [entry for entry in logs if entry["event"] in {"turn.started", "turn.completed"}]
    assert {entry["event"] for entry in turn_lines} == {"turn.started", "turn.completed"}
    for entry in turn_lines:
        assert entry["backend"] == "anthropic"
        assert entry["profile"] == "anthropic.managed_agents"
    assert not {"backend", "profile", "model"} & set(structlog.contextvars.get_contextvars()), (
        "the fields are unbound once the turn returns, so no other turn's lines inherit them"
    )


async def test_reattaching_to_a_session_debits_calls_no_worker_streamed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """#17: a deploy killed the worker streaming the last turn while the MA session
    kept making model calls. The next turn on the reused session debits those calls
    (live path's key and price) once it is over -- after the message was sent."""
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-gap",
        ma_session_id="sess_1",
    )
    await db_session.commit()
    gap = [
        BetaManagedAgentsSpanModelRequestEndEvent(
            id=f"evt_gap_{i}",
            is_error=False,
            model_request_start_id=f"start_{i}",
            model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
            processed_at=_NOW,
            type="span.model_request_end",
        ).model_dump(mode="json")
        for i in range(2)
    ]
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(
        session_bodies=[],
        dead_session_ids=set(),
        sent_batches=sent,
        events_by_session={"sess_1": gap},
    )
    deps = _deps(sessionmaker=db_session_factory, router=router)
    admission = _admission(
        account_id=account.id,
        agent=ma_agent(id="ag_1", tenant_id=tenant.id),
        env=ma_environment(id="env_1", tenant_id=tenant.id),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    with structlog.testing.capture_logs() as logs:
        outcome = await run_prepared(
            deps, prepared, tenant_id=tenant.id, thread_id="thread-gap", user_message="hello again"
        )

    assert outcome.state.error is None
    async with db_session_factory() as s:
        rows = await usage_events.list_for_tenant(s, tenant_id=tenant.id)
    assert sorted(r.event_id for r in rows) == ["evt_gap_0", "evt_gap_1"], (
        "every call the dead worker never streamed is metered on reattach"
    )
    settled = [e for e in logs if e["event"] == "billing.settled"]
    assert [e["debited"] for e in settled] == [2], "debited once, at turn end"
    events = [e["event"] for e in logs]
    assert events.index("billing.settled") > events.index("turn.completed"), (
        "the catch-up runs after the turn, never in front of the user's message"
    )
    assert sent, "the turn still sent its message"


@pytest.mark.parametrize("ceiling", [False, True], ids=["completed", "ceiling"])
async def test_a_slow_billing_catch_up_neither_fails_nor_holds_the_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    ceiling: bool,
) -> None:
    """The catch-up is bounded by its own budget and runs outside the ceiling: a
    stalled MA read cannot turn a healthy turn into a ceiling failure, and the
    turn returns about one budget later, with its outcome intact."""
    import time

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-slow-catch-up",
        ma_session_id="sess_1",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())

    stall_s, budget_s = 30.0, 0.2

    async def _stalled_list(_request: httpx.Request, _match: object) -> httpx.Response:
        await asyncio.sleep(stall_s)  # an upstream that never answers in time
        return list_response([])

    router.routes.insert(
        0, ("GET", re.compile(r"/v1/sessions/(?P<sid>[^/]+)/events"), cast(Any, _stalled_list))
    )
    monkeypatch.setattr(run_module, "SETTLE_BUDGET_S", budget_s)
    deps = _deps(sessionmaker=db_session_factory, router=router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    started = time.monotonic()
    with structlog.testing.capture_logs() as logs:
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-slow-catch-up",
            deadline=(datetime.now(UTC) - timedelta(seconds=5)) if ceiling else None,
        )

    elapsed = time.monotonic() - started
    assert elapsed < budget_s + 2.0 < stall_s, f"the turn was held {elapsed:.2f}s by its catch-up"
    expected = TerminationReason.CEILING if ceiling else TerminationReason.COMPLETED
    assert outcome.termination is expected
    assert [e["complete"] for e in logs if e["event"] == "billing.settled"] == [False]


async def test_a_turn_is_registered_as_running_for_exactly_the_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown drains count turns through `deps.running_turns`, whatever entry
    point called `run_prepared_turn` (#16)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-running",
        ma_session_id="sess_running",
    )
    await db_session.commit()

    router = _router(session_bodies=[], dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(account_id=account.id, agent=agent, env=env),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_running",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    real_impl = run_module.run_prepared_turn_impl
    seen: list[set[asyncio.Task[object]]] = []

    async def _observing_impl(*args: object, **kwargs: object) -> RunOutcome:
        seen.append(deps.running_turns.tasks())
        return await real_impl(*args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(run_module, "run_prepared_turn_impl", _observing_impl)
    assert deps.running_turns.count() == 0

    await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-running")

    assert seen == [{asyncio.current_task()}], "the calling task is registered while the turn runs"
    assert deps.running_turns.count() == 0, "and unregistered once it returns"


async def test_a_dead_session_replacement_is_sealed_when_its_seal_cannot_be_read(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The recovery replays what it can of the dead session's log; with the
    dead session's own seal unreadable, the successor is sealed to its thread."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-2",
        ma_session_id="sess_old",
    )
    await db_session.commit()
    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    router.add(
        "GET",
        r"/v1/sessions/sess_old",
        lambda _r, _m: httpx.Response(
            404, json={"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
        ),
    )
    deps = _deps(sessionmaker=db_session_factory, router=router)
    admission = dataclasses.replace(
        _admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        origin_channel_id="chan-2",
        origin_thread_id="thread-2",
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-2")

    assert outcome.recovered is True
    metadata = session_bodies[0]["metadata"]
    assert isinstance(metadata, dict)
    assert metadata.get("daimon_sealed") == "thread-2"


async def test_dead_session_recovers_once_and_rebinds_recorder(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-2",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = dataclasses.replace(
        _admission(account_id=account.id, agent=agent, env=env), budget_channel_id="c-parent"
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-2")

    assert outcome.termination is TerminationReason.COMPLETED, "the recovered run is what ended"
    assert outcome.recovered is True, "a dead-session signature must trigger exactly one recovery"
    assert outcome.ma_session_id != "sess_old", "the final session id must be the new one"
    assert outcome.mapping_id != row.id, "the final mapping id must be the new row"
    assert outcome.state.error is None, "the recovered re-run completes cleanly"
    assert len(session_bodies) == 1, "recovery must call create_session exactly once"

    async with db_session_factory() as s:
        live = await get_live_thread_session(
            s,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-2",
            account_id=account.id,
        )
    assert live is not None, "the new mapping row must be live"
    assert live.id == outcome.mapping_id, "get_live_thread_session must return the new row"
    assert live.ma_session_id == outcome.ma_session_id, (
        "the live row's session id must be the new one"
    )
    assert live.channel_id == "c-parent", "the new row records the channel the turn runs for"

    async with db_session_factory() as s:
        rows = await usage_events.list_for_tenant(s, tenant_id=tenant.id)
    # The happy-path idle event has no span.model_request_end, so the recorder
    # is never invoked by run_turn itself -- assert the REBOUND recorder,
    # once invoked directly, writes against the NEW session id (not the old).
    assert len(rows) == 0, "no span.model_request_end event fired during either run"


async def test_render_failure_during_recovery_does_not_prevent_recovery(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Plan 19-06's per-tick render error policy composes cleanly with D-08
    recovery. Note on scoping: the doomed FIRST attempt in this scenario
    404s directly at stream-open (see `_router`'s `dead_session_ids`
    handling), so it never calls `on_render` at all -- there is nothing
    for `_DeferredFailureLifecycle` to hold back. The render failure this
    test exercises is inside the RECOVERY turn's own render loop instead,
    reached via the `recovery_lifecycle` factory `run_prepared_turn` calls
    once recovery starts.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-render-fail",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    recovery_lc = _AlwaysRaisingRenderLifecycle()

    def _raising_recovery_lifecycle(_cancel: asyncio.Event) -> TurnLifecycle:
        return recovery_lc

    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-render-fail",
        recovery_lifecycle=_raising_recovery_lifecycle,
    )

    assert outcome.recovered is True, (
        "a render failure inside the recovery turn's own render loop must "
        "not prevent run_prepared_turn from reporting a successful recovery"
    )
    assert outcome.state.error is None, "the recovered re-run completes cleanly"
    assert recovery_lc.render_calls >= 1, "on_render must have been attempted (and failed)"
    assert len(recovery_lc.inner.terminal_success) == 1, (
        "terminal hooks must still fire despite every render attempt failing"
    )


async def test_dead_session_recorder_rebind_targets_new_session_id(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """SPEC Req 4 acceptance: a recovered turn's usage_events.managed_session_id
    equals the NEW session id, proven by driving a real span.model_request_end
    event through the recovered run and reading the row back."""
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-3",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []

    def _router_with_usage_event(dead_ids: set[str]) -> MARouter:
        router = MARouter()
        memory_handler = make_fake_memory_store_handler()

        def _memory(request: httpx.Request, _match: object) -> httpx.Response:
            return memory_handler(request)

        router.add("POST", r"/v1/memory_stores", _memory)

        def _session_create(request: httpx.Request, _match: object) -> httpx.Response:
            body = json.loads(request.content)
            new_id = f"sess_{len(session_bodies) + 1}"
            session_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "id": new_id,
                    "type": "session",
                    "agent": {
                        "id": body["agent"],
                        "mcp_servers": [],
                        "model": {"id": "claude-sonnet-4-6"},
                        "name": "daimon",
                        "skills": [],
                        "tools": [],
                        "type": "agent",
                        "version": 1,
                    },
                    "created_at": "2026-07-28T00:00:00Z",
                    "outcome_evaluations": [],
                    "environment_id": body["environment_id"],
                    "metadata": {},
                    "resources": [],
                    "stats": {},
                    "status": "idle",
                    "updated_at": "2026-07-28T00:00:00Z",
                    "usage": {},
                    "vault_ids": [],
                },
            )

        router.add("POST", r"/v1/sessions", _session_create)

        def _send(_request: httpx.Request, _match: object) -> httpx.Response:
            return send_events_response()

        router.add("POST", r"/v1/sessions/[^/]+/events", _send)

        def _stream(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
            sid = match.group("sid")
            if sid in dead_ids:
                return not_found_response("session gone")
            usage_evt = BetaManagedAgentsSpanModelRequestEndEvent(
                id="evt_span",
                is_error=False,
                model_request_start_id="start_1",
                model_usage=ma_model_usage(input_tokens=10, output_tokens=20),
                processed_at=datetime.now(UTC),
                type="span.model_request_end",
            )
            idle = make_status_idle(event_id="evt_idle")
            return sse_response([usage_evt.model_dump(mode="json"), idle.model_dump(mode="json")])

        router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _stream)
        return router

    router = _router_with_usage_event({"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-3")

    assert outcome.recovered is True
    async with db_session_factory() as s:
        rows = await usage_events.list_for_tenant(s, tenant_id=tenant.id)
    assert len(rows) == 1, "the recovered run's span.model_request_end must record exactly one row"
    assert rows[0].managed_session_id == outcome.ma_session_id, (
        "the recovered turn's usage_events.managed_session_id must equal the NEW session id"
    )
    assert rows[0].managed_session_id != "sess_old", (
        "the recorded session id must not be the stale old session"
    )


async def test_recovery_rebinds_the_recorder_to_the_recreated_sessions_model(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The replacement session freezes its own agent snapshot, which need not
    be the model the dead session ran — so the rebound recorder must bill what
    `sessions.create` returned, not what the admission asked for."""
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )
    from daimon.core.stores import tenant_ledger

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-recovery-model",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = MARouter()
    memory_handler = make_fake_memory_store_handler()

    def _memory(request: httpx.Request, _match: object) -> httpx.Response:
        return memory_handler(request)

    router.add("POST", r"/v1/memory_stores", _memory)

    def _session_create(request: httpx.Request, _match: object) -> httpx.Response:
        body = json.loads(request.content)
        session_bodies.append(body)
        # MA reports the model the NEW session froze — opus, while the
        # admission below is still carrying sonnet.
        return httpx.Response(
            200,
            json={
                "id": "sess_new",
                "type": "session",
                "agent": {
                    "id": body["agent"],
                    "mcp_servers": [],
                    "model": {"id": "claude-opus-5"},
                    "name": "daimon",
                    "skills": [],
                    "tools": [],
                    "type": "agent",
                    "version": 2,
                },
                "created_at": "2026-07-28T00:00:00Z",
                "outcome_evaluations": [],
                "environment_id": body["environment_id"],
                "metadata": {},
                "resources": [],
                "stats": {},
                "status": "idle",
                "updated_at": "2026-07-28T00:00:00Z",
                "usage": {},
                "vault_ids": [],
            },
        )

    router.add("POST", r"/v1/sessions", _session_create)

    def _send(_request: httpx.Request, _match: object) -> httpx.Response:
        return send_events_response()

    router.add("POST", r"/v1/sessions/[^/]+/events", _send)

    def _stream(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if match.group("sid") == "sess_old":
            return not_found_response("session gone")
        usage_evt = BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_span",
            is_error=False,
            model_request_start_id="start_1",
            model_usage=ma_model_usage(input_tokens=1_000_000, output_tokens=0),
            processed_at=datetime.now(UTC),
            type="span.model_request_end",
        )
        idle = make_status_idle(event_id="evt_idle")
        return sse_response([usage_evt.model_dump(mode="json"), idle.model_dump(mode="json")])

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _stream)

    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    assert admission.agent.model.id == "claude-sonnet-4-6", (
        "the admission must differ from the recreated session's model for this test to bite"
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    with structlog.testing.capture_logs(
        processors=[structlog.contextvars.merge_contextvars]
    ) as logs:
        outcome = await run_prepared(
            deps, prepared, tenant_id=tenant.id, thread_id="thread-recovery-model"
        )

    assert outcome.recovered is True, "the dead session must be recovered exactly once"
    completed = [entry for entry in logs if entry["event"] == "turn.completed"]
    assert completed and completed[-1]["model"] == "claude-opus-5", (
        "the replacement session's lines name its own model"
    )
    async with db_session_factory() as s:
        rows = await usage_events.list_for_tenant(s, tenant_id=tenant.id)
        entries = await tenant_ledger.list_for_tenant(s, tenant_id=tenant.id)
    assert [usage.model for usage in rows] == ["claude-opus-5"], (
        "the rebound recorder must bill the recreated session's model, not the admission's"
    )
    assert [entry.delta_usd for entry in entries if entry.reason == "turn_debit"] == [
        Decimal("-5.000000")
    ], "1M input tokens must be debited at the recreated session's opus rate"

    async with db_session_factory() as s:
        live = await get_live_thread_session(
            s,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-recovery-model",
            account_id=account.id,
        )
    assert live is not None, "recovery must leave a live mapping row"
    assert live.effective_config is not None, "the replacement row must record its configuration"
    assert live.effective_config.model_id == "claude-opus-5", (
        "the replacement row's snapshot must be the model the new session froze"
    )


async def test_dead_session_without_mapping_id_does_not_recover(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=None,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-4")

    assert outcome.recovered is False, "a 404 with mapping_id=None must not trigger recovery"
    assert outcome.state.error is not None
    assert outcome.state.error.kind == "upstream"
    assert len(session_bodies) == 0, "no create_session call when mapping_id is None"


async def test_non_404_upstream_error_does_not_recover(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-5",
        ma_session_id="sess_bad",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = MARouter()

    def _400(_request: httpx.Request, _match: object) -> httpx.Response:
        return httpx.Response(
            400,
            json={"type": "error", "error": {"type": "invalid_request_error", "message": "bad id"}},
        )

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _400)

    def _explode(_request: httpx.Request, _match: object) -> httpx.Response:
        raise AssertionError("create_session must not be called on a 400")

    router.add("POST", r"/v1/sessions", _explode)

    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_bad",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-5")

    assert outcome.recovered is False, "a 400 must not trigger recovery"
    assert outcome.state.error is not None
    assert outcome.state.error.kind == "upstream"
    assert len(session_bodies) == 0, "a 400 must never call create_session"


async def test_second_consecutive_dead_session_does_not_loop(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-6",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    stream_calls: list[str] = []
    router = MARouter()
    memory_handler = make_fake_memory_store_handler()

    def _memory(request: httpx.Request, _match: object) -> httpx.Response:
        return memory_handler(request)

    router.add("POST", r"/v1/memory_stores", _memory)

    def _session_create(request: httpx.Request, _match: object) -> httpx.Response:
        body = json.loads(request.content)
        new_id = f"sess_{len(session_bodies) + 1}"
        session_bodies.append(body)
        return httpx.Response(
            200,
            json={
                "id": new_id,
                "type": "session",
                "agent": {
                    "id": body["agent"],
                    "mcp_servers": [],
                    "model": {"id": "claude-sonnet-4-6"},
                    "name": "daimon",
                    "skills": [],
                    "tools": [],
                    "type": "agent",
                    "version": 1,
                },
                "created_at": "2026-07-28T00:00:00Z",
                "outcome_evaluations": [],
                "environment_id": body["environment_id"],
                "metadata": {},
                "resources": [],
                "stats": {},
                "status": "idle",
                "updated_at": "2026-07-28T00:00:00Z",
                "usage": {},
                "vault_ids": [],
            },
        )

    router.add("POST", r"/v1/sessions", _session_create)

    def _send(_request: httpx.Request, _match: object) -> httpx.Response:
        return send_events_response()

    router.add("POST", r"/v1/sessions/[^/]+/events", _send)

    def _events_gone(_request: httpx.Request, _match: object) -> httpx.Response:
        return not_found_response("session gone")  # deleted: its log went with it

    router.add("GET", r"/v1/sessions/[^/]+/events", _events_gone)

    def _stream(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        sid = match.group("sid")
        stream_calls.append(sid)
        return not_found_response("session gone")  # every session id is dead

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _stream)

    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-6")

    assert outcome.recovered is True, "one recovery attempt must fire on the first 404"
    assert outcome.state.error is not None, "the second TurnState (also a 404) is returned as-is"
    assert outcome.state.error.kind == "upstream"
    assert len(session_bodies) == 1, (
        "exactly one recovery create_session call -- no second recovery"
    )
    assert len(stream_calls) == 2, "exactly two run_turn attempts total -- no further retry loop"


def _api_status_error(status_code: int, message: str) -> anthropic.APIStatusError:
    request = httpx.Request("POST", "https://api.anthropic.com/v1/sessions/sess_1/events")
    response = httpx.Response(status_code, request=request, json={"error": {"message": message}})
    return anthropic.APIStatusError(message, response=response, body=None)


def _state_with_upstream_cause(cause: Exception) -> TurnState:
    return TurnState(error=TurnError(kind="upstream", message=str(cause), cause=cause))


def test_dead_session_detects_archived_400_so_a_thread_can_heal() -> None:
    """A terminated session 400s rather than 404ing, and must still recover.

    Regression: staging session sesn_01TBcsjhyD4KMEc6wasC3vyg. MA terminated
    it, the mapping row kept pointing at it, and because only 404 counted as
    dead, every later message in that thread failed forever.
    """
    cause = _api_status_error(
        400, "Cannot send events to archived session: sesn_01TBcsjhyD4KMEc6wasC3vyg"
    )

    assert _is_dead_session(_state_with_upstream_cause(cause)) is True


def test_dead_session_still_detects_404() -> None:
    assert _is_dead_session(_state_with_upstream_cause(_api_status_error(404, "not found"))) is True


def test_dead_session_ignores_other_400s() -> None:
    """A malformed-id 400 must surface as a turn error, not trigger a recreate."""
    cause = _api_status_error(400, "session_id: invalid format")

    assert _is_dead_session(_state_with_upstream_cause(cause)) is False


def test_dead_session_ignores_a_terminating_turn_with_no_api_cause() -> None:
    """The turn that KILLS the session must not recover — it would replay the poison.

    Its error carries no APIStatusError; recovery happens on the next message,
    which is the first to see the archived-session 400.
    """
    state = TurnState(error=TurnError(kind="upstream", message="session terminated by MA"))

    assert _is_dead_session(state) is False


async def test_recovered_turn_never_shows_the_user_a_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A recoverable dead session must not paint a terminal failure.

    The adapter renders its red error embed from ``on_terminal_failure``, so
    delivering that hook for an error we heal three seconds later shows the
    user a scary upstream 400 that is then retracted.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-quiet-recovery",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    router = _router(session_bodies=[], dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    caller_lifecycle = RecordingLifecycle()
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-quiet-recovery",
        lifecycle=caller_lifecycle,
    )

    assert outcome.recovered is True, "the dead session must still recover"
    assert caller_lifecycle.terminal_failures == [], (
        "a recovered turn must never deliver on_terminal_failure -- that hook is "
        "what paints the error embed the user sees retracted"
    )


async def test_a_failed_recovery_tells_the_caller_recovery_failed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When replacing the dead session raises, the held failure is replayed as
    `recovery_failed`, not the first attempt's upstream error: that one would
    tell the person their workspace was kept."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-recovery-fails",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    async def _replacement_fails(*_args: object, **_kwargs: object) -> NoReturn:
        raise RuntimeError("replacement failed")

    monkeypatch.setattr(run_module, "_replace_dead_session", _replacement_fails)
    router = _router(session_bodies=[], dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(account_id=account.id, agent=agent, env=env),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    caller_lifecycle = RecordingLifecycle()

    with pytest.raises(RuntimeError, match="replacement failed"):
        await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-recovery-fails",
            lifecycle=caller_lifecycle,
        )

    assert len(caller_lifecycle.terminal_failures) == 1
    assert caller_lifecycle.terminal_failures[0][0].termination is (
        TerminationReason.RECOVERY_FAILED
    )


async def test_unrecovered_failure_is_still_delivered_to_the_caller(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Withholding is only for the recovery path; a real failure must surface."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-real-failure",
        ma_session_id="sess_bad",
    )
    await db_session.commit()

    router = MARouter()

    def _400(_request: httpx.Request, _match: object) -> httpx.Response:
        return httpx.Response(
            400,
            json={"type": "error", "error": {"type": "invalid_request_error", "message": "bad id"}},
        )

    router.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events/stream", _400)

    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_bad",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    caller_lifecycle = RecordingLifecycle()
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-real-failure",
        lifecycle=caller_lifecycle,
    )

    assert outcome.recovered is False, "a plain 400 must not recover"
    assert len(caller_lifecycle.terminal_failures) == 1, (
        "a turn that is not recovered must still deliver its failure exactly once"
    )


async def test_ceiling_breach_on_first_attempt_returns_ceiling_error_and_marks_mapping_dead(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-ceiling-first",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    # A deadline already past cuts the turn about 1 ms in, wherever it is by then. Cut
    # while it takes its lease, it counts as queued and its mapping stays live, so the
    # turn is held at its first read: the cut always lands before it asks for a lease.
    held = asyncio.Event()

    async def hold_the_first_read(*_args: object, **_kwargs: object) -> frozenset[str]:
        held.set()
        await asyncio.Event().wait()
        raise AssertionError("the ceiling ends the wait")

    monkeypatch.setattr(run_module, "confirmed_tools_for_tenant", hold_the_first_read)

    caller_lifecycle = RecordingLifecycle()
    past_deadline = datetime.now(UTC) - timedelta(seconds=5)
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-ceiling-first",
        lifecycle=caller_lifecycle,
        deadline=past_deadline,
    )

    assert held.is_set(), "the ceiling fired where the turn was held"
    assert outcome.state.error is not None
    assert outcome.state.error.kind == "ceiling"
    assert outcome.recovered is False, "a first-attempt breach never entered recovery"
    assert outcome.termination is TerminationReason.CEILING
    assert caller_lifecycle.terminal_failures[0][0].termination is TerminationReason.CEILING
    assert outcome.mapping_id == row.id, "must report the originally prepared mapping id"
    assert outcome.ma_session_id == "sess_1"
    assert len(session_bodies) == 0, "a first-attempt breach must never call create_session"
    assert len(caller_lifecycle.terminal_failures) == 1, (
        "on_terminal_failure must be delivered exactly once on the caller's own lifecycle"
    )
    assert caller_lifecycle.terminal_failures[0][1].kind == "ceiling"  # type: ignore[attr-defined]

    async with db_session_factory() as s:
        live = await get_live_thread_session(
            s,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-ceiling-first",
            account_id=account.id,
        )
    assert live is None, "a ceiling breach must mark the mapping dead (no longer live)"


async def test_ceiling_breach_during_recovery_marks_the_new_mapping_dead_not_the_old_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """First attempt returns a dead-session 404, so recovery recreates a new
    session/mapping; the ceiling then breaches inside the recovery run_turn
    call itself. The NEW mapping must be marked dead, not the stale one the
    ordinary recovery cycle already marked dead on its own."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-ceiling-recovery",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})

    # The first attempt's 404 and the recreate are cheap in-process/DB calls;
    # the SECOND run_turn call's stream open is the one deliberately slowed
    # down (real asyncio.sleep, not a past deadline) so the ceiling breaches
    # specifically inside the recovery attempt rather than the first one.
    # create_fresh_session always allocates the router's next sequential id,
    # and this is the router's only create_session call in this test, so the
    # recreated session id is deterministically "sess_1".
    async def _slow_stream_for_recovered_session(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/sessions/sess_1/events/stream":
            await asyncio.Event().wait()  # never opens: only the ceiling can end it
        return router.dispatch(request)

    transport = httpx.MockTransport(_slow_stream_for_recovered_session)
    http_client = httpx.AsyncClient(transport=transport, base_url="https://api.anthropic.com")
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        anthropic=anthropic.AsyncAnthropic(api_key="test", http_client=http_client),
    )
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    # Ten times the slowest observed first attempt + recovery setup (~0.18 s):
    # the ceiling must land on the recovered stream, never inside setup.
    deadline = datetime.now(UTC) + timedelta(seconds=2.0)

    caller_lifecycle = RecordingLifecycle()
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-ceiling-recovery",
        lifecycle=caller_lifecycle,
        deadline=deadline,
    )

    assert outcome.state.error is not None
    assert outcome.state.error.kind == "ceiling"
    assert len(session_bodies) == 1, "recovery must still have created exactly one new session"
    assert outcome.mapping_id != row.id, "the reported mapping id must be the NEW one"
    assert outcome.ma_session_id != "sess_old", "the reported session id must be the NEW one"

    async with db_session_factory() as s:
        old_live = await get_live_thread_session(
            s,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-ceiling-recovery",
            account_id=account.id,
        )
    assert old_live is None, (
        "the NEW mapping must be marked dead too (get_live_thread_session excludes both)"
    )


async def test_ceiling_breach_never_triggers_dead_session_recovery(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """D-10 / T-19-03-B pin: a ceiling breach must never be mistaken for a
    dead-session (404) signal, which would re-run a 45-minute turn as a fresh
    one -- create_fresh_session must be called zero times on a first-attempt
    ceiling breach."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-ceiling-no-loop",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    past_deadline = datetime.now(UTC) - timedelta(seconds=5)
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-ceiling-no-loop",
        deadline=past_deadline,
    )

    assert outcome.recovered is False
    assert len(session_bodies) == 0, "a ceiling error must never trigger create_fresh_session"


async def test_run_prepared_turn_default_deadline_none_still_succeeds_on_the_happy_path(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Regression pin: deadline=None must not change happy-path behavior."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-ceiling-default-none",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-ceiling-default-none"
    )

    assert outcome.recovered is False
    assert outcome.state.error is None
    assert outcome.ma_session_id == "sess_1"
    assert outcome.mapping_id == row.id


# --- D-07: cancel coverage over the dead-session recovery cycle (19-05) ----
#
# Both tests below monkeypatch `daimon.core.turn.run.run_turn` itself rather
# than racing a real driver call against a real cancel signal. The driver's
# OWN cancel race (stream-open, send-initial, consume loop) is not under
# test here -- what's under test here is run_prepared_turn's OWN orchestration: does it abort recovery when cancel
# is already set, and does the mirror task actually forward a late cancel
# into the recovery turn's own event. Faking `run_turn` isolates that from
# the driver's internal race timing, which would otherwise make the exact
# moment cancel becomes visible to the FIRST attempt's own stream-open race
# nondeterministic (see 19-05-PLAN.md's Task 1 for that race's mechanics).


def _leaked_turn_task_names() -> list[str]:
    return [
        t.get_name()
        for t in asyncio.all_tasks()
        if t.get_name().startswith("turn.") and not t.done()
    ]


async def test_cancel_set_before_recovery_starts_aborts_recovery_and_flushes_held_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """D-07(a): a cancel already signalled by the time the dead-session
    signature is observed must abort recovery -- no create_fresh_session
    call, no second run_turn -- and still deliver the withheld first-attempt
    failure to the caller's lifecycle exactly once."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-cancel-before-recovery",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    cancel = asyncio.Event()
    dead_session_cause = _api_status_error(404, "not found")
    call_count = 0

    async def _fake_run_turn(
        *,
        anthropic: object,
        session_id: str,
        user_message: str,
        scope: Scope,
        lifecycle: TurnLifecycle,
        cancel: asyncio.Event,
        render_interval_s: object,
        billing: object,
        image_blocks: object,
        system_blocks: object = (),
        context_hook: object = None,
        tool_confirmation: object = None,
        before_send: object = None,
        send_guard: object = None,
        path: object = None,
    ) -> TurnState:
        nonlocal call_count
        assert scope.tenant_id == str(tenant.id) and scope.account_id == str(account.id)
        assert not scope.is_platform and not scope.is_legacy_host_authorized
        call_count += 1
        err = TurnError(kind="upstream", message="not found", cause=dead_session_cause)
        state = TurnState(error=err)
        await lifecycle.on_terminal_failure(state, err)
        # Cancel arrives right as the first attempt observes the
        # dead-session signature -- strictly before run_prepared_turn's own
        # recovery-abort check runs.
        cancel.set()
        return state

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)

    caller_lifecycle = RecordingLifecycle()
    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-cancel-before-recovery",
        lifecycle=caller_lifecycle,
        cancel=cancel,
    )

    assert call_count == 1, "recovery must never call run_turn a second time"
    assert outcome.recovered is False, (
        "an already-cancelled dead-session signature must not recover"
    )
    assert len(session_bodies) == 0, "no create_fresh_session call when cancel already fired"
    assert outcome.ma_session_id == "sess_old", "must report the original (unrecovered) session id"
    assert outcome.mapping_id == row.id, "must report the original (unrecovered) mapping id"
    assert outcome.state.error is not None
    assert outcome.state.error.kind == "upstream", (
        "the withheld dead-session failure is returned as-is"
    )
    assert len(caller_lifecycle.terminal_failures) == 1, (
        "the withheld first-attempt failure must still be delivered exactly once"
    )
    assert outcome.termination is TerminationReason.RECOVERY_CANCELLED
    assert caller_lifecycle.terminal_failures[0][0].termination is (
        TerminationReason.RECOVERY_CANCELLED
    ), "the caller's hook and the outcome must agree on how the turn ended"


async def test_cancel_during_recovery_mirrors_into_the_recovery_turn_and_interrupts_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """D-07(b): a cancel set on the ORIGINAL event while the recovery turn is
    in flight must still interrupt the recovery turn -- proving the
    `turn.cancel_mirror` task forwards it into `fresh_cancel`, the event the
    RECOVERY run_turn call actually owns (not the original `cancel`)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-cancel-during-recovery",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids=set())
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    dead_session_cause = _api_status_error(404, "not found")
    call_count = 0
    recovery_started = asyncio.Event()

    async def _fake_run_turn(
        *,
        anthropic: object,
        session_id: str,
        user_message: str,
        scope: Scope,
        lifecycle: TurnLifecycle,
        cancel: asyncio.Event,
        render_interval_s: object,
        billing: object,
        image_blocks: object,
        system_blocks: object = (),
        context_hook: object = None,
        tool_confirmation: object = None,
        before_send: object = None,
        send_guard: object = None,
        path: object = None,
    ) -> TurnState:
        nonlocal call_count
        assert scope.tenant_id == str(tenant.id) and scope.account_id == str(account.id)
        assert not scope.is_platform and not scope.is_legacy_host_authorized
        call_count += 1
        if call_count == 1:
            err = TurnError(kind="upstream", message="not found", cause=dead_session_cause)
            state = TurnState(error=err)
            await lifecycle.on_terminal_failure(state, err)
            return state
        # Recovery attempt: this `cancel` kwarg IS `fresh_cancel` (the event
        # run_prepared_turn built for the recovery turn) -- block until it
        # fires, proving the mirror is what unblocks it, since the ORIGINAL
        # event is never passed to this call directly.
        recovery_started.set()
        await cancel.wait()
        return TurnState(error=TurnError(kind="interrupted", message="interrupted during recovery"))

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)

    original_cancel = asyncio.Event()

    async def _cancel_soon() -> None:
        # Cancel while the recovery turn is in flight, not after a fixed delay:
        # a slow runner may not have reached the recovery attempt in 20 ms.
        await asyncio.wait_for(recovery_started.wait(), 10)
        original_cancel.set()

    caller_lifecycle = RecordingLifecycle()
    async with asyncio.TaskGroup() as tg:
        tg.create_task(_cancel_soon())
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-cancel-during-recovery",
            lifecycle=caller_lifecycle,
            cancel=original_cancel,
        )

    assert call_count == 2, "the recovery must have actually run a second attempt"
    assert outcome.recovered is True
    assert outcome.state.error is not None
    assert outcome.state.error.kind == "interrupted", "the mirror must have forwarded the cancel"
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    assert _leaked_turn_task_names() == [], (
        "no turn.cancel_mirror task may linger after the call returns"
    )


async def test_recovery_happy_path_unaffected_by_the_cancel_mirror_and_leaks_no_task(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Regression: an ordinary recovery (cancel never set) still recreates
    the session, rebinds the recorder, and returns recovered=True -- adding
    the mirror task must not change happy-path behavior or leak a task."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-recovery-happy-path-mirror",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    deps = _deps(sessionmaker=db_session_factory, router=router)
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_old",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-recovery-happy-path-mirror"
    )

    assert outcome.recovered is True
    assert outcome.ma_session_id != "sess_old"
    assert outcome.state.error is None
    assert len(session_bodies) == 1
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    assert _leaked_turn_task_names() == [], (
        "no turn.cancel_mirror task may linger after a clean recovery"
    )


# ---------------------------------------------------------------------------
# A replacement session's first turn: the framing it cannot answer without
# ---------------------------------------------------------------------------


def _replacement_continuity() -> ContinuityOutcome:
    """What the bind hands over after it replaced this caller's session."""
    return ContinuityOutcome(
        state="replaced",
        transfer_kind="full",
        user_prefix='<previous_session from="analysis-bot" trust="untrusted">\n'
        '<turn role="user">fit the hierarchical model</turn>\n</previous_session>',
        system_blocks=(
            {"type": "text", "text": "This conversation continues work started elsewhere."},
        ),
    )


async def test_a_replacement_sends_its_framing_with_the_first_user_message(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The successor has no conversation and no files of its own, so the first
    send carries both channels: the quoted prior conversation in front of the
    user message, and daimon's own words as a trailing system.message."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-framing",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _deps(sessionmaker=db_session_factory, router=router)
    admission = _admission(
        account_id=account.id,
        agent=ma_agent(id="ag_1", tenant_id=tenant.id),
        env=ma_environment(id="env_1", tenant_id=tenant.id),
    )
    continuity = _replacement_continuity()
    prepared = dataclasses.replace(
        _prepared_turn(
            deps=deps,
            admission=admission,
            tenant_id=tenant.id,
            external_user_id="user-1",
            ma_session_id="sess_1",
            mapping_id=row.id,
            session_account_id=account.id,
        ),
        continuity=continuity,
    )

    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-framing",
        user_message="carry on please",
    )

    assert outcome.state.error is None
    assert len(sent) == 1, "one turn, one send"
    session_id, batch = sent[0]
    assert session_id == "sess_1"
    assert [event["type"] for event in batch] == ["user.message", "system.message"], (
        "the API takes at most one system.message and it must come last"
    )
    text = "".join(
        block["text"]
        for block in batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text == f"{continuity.user_prefix}\ncarry on please", (
        "the prior conversation goes in front of the message the person actually sent"
    )
    assert batch[1]["content"] == list(continuity.system_blocks), (
        "daimon's own framing rides the privileged channel verbatim"
    )
    assert outcome.continuity == continuity, "the adapter is told what the bind decided"


async def test_an_ordinary_turn_sends_exactly_the_user_message(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The default continuity is every turn that changed nothing. Those must
    send byte-identical bytes to before continuity existed."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-plain",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = _deps(sessionmaker=db_session_factory, router=router)
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-plain")

    _, batch = sent[0]
    assert [event["type"] for event in batch] == ["user.message"], (
        "no framing means no system.message"
    )
    text = "".join(
        block["text"]
        for block in batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text == "hello", "an ordinary turn sends the message and nothing else"
    assert outcome.continuity.state == "continued"


async def test_a_chat_turn_sends_mcp_context_in_front_of_the_message(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The agent's MCP servers are asked about the person's own words, and what
    they answer goes in front of the full message the adapter built."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-context",
        ma_session_id="sess_1",
    )
    await db_session.commit()

    asked: list[str] = []

    async def fetch(*, prompt: str, **_: object) -> str:
        asked.append(prompt)
        return "<mcp_context>Acme renewed in May.</mcp_context>\n\n"

    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router), turn_context=fetch
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-context",
        user_message="<turn_controls>{}</turn_controls>\nwhat about acme?",
        request_text="what about acme?",
    )

    assert asked == ["what about acme?"], "only the person's words are sent to the servers"
    _, batch = sent[0]
    text = "".join(
        block["text"]
        for block in batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text == (
        "<mcp_context>Acme renewed in May.</mcp_context>\n\n\n"
        "<turn_controls>{}</turn_controls>\nwhat about acme?"
    ), "the answer leads the message the adapter built"


async def test_recovery_reports_a_replacement_after_loss_and_keeps_the_framing_prefix(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """When the bound session is gone, the successor the recovery cycle builds
    mounts nothing: the workspace was lost, not handed over. The state says so
    (so the copy stays honest), while the quoted conversation -- the one thing
    that still crosses -- stays in front of the reseeded message."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-loss",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids={"sess_old"}, sent_batches=sent)
    deps = _deps(sessionmaker=db_session_factory, router=router)
    continuity = _replacement_continuity()
    prepared = dataclasses.replace(
        _prepared_turn(
            deps=deps,
            admission=_admission(
                account_id=account.id,
                agent=ma_agent(id="ag_1", tenant_id=tenant.id),
                env=ma_environment(id="env_1", tenant_id=tenant.id),
            ),
            tenant_id=tenant.id,
            external_user_id="user-1",
            ma_session_id="sess_old",
            mapping_id=row.id,
            session_account_id=account.id,
        ),
        continuity=continuity,
    )

    outcome = await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-loss", user_message="carry on please"
    )

    assert outcome.recovered is True
    assert outcome.continuity.state == "replaced_after_loss", (
        "the session was lost, so the copy must not claim a planned replacement"
    )
    assert outcome.loss_told, "the replacement was sent its loss framing"
    assert outcome.continuity.transfer_kind == "history", (
        "a deleted session's log is gone too (P9.e), so nothing but the thread crossed"
    )
    assert continuity.user_prefix not in outcome.continuity.user_prefix, (
        "the bind's framing described the workspace that just died; it is not restated"
    )

    recovery_session, recovery_batch = sent[-1]
    assert recovery_session == outcome.ma_session_id
    assert [event["type"] for event in recovery_batch] == ["user.message"], (
        "sonnet-4-6 rejects a system.message, so the framing travels in the message"
    )
    text = "".join(
        block["text"]
        for block in recovery_batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text == f"{outcome.continuity.user_prefix}\nfull history reseed", (
        "the loss framing leads the reseeded message"
    )
    assert text.startswith("The workspace this conversation was running in was lost"), (
        "and it is this loss's framing, not the overtaken bind's"
    )
    assert "<previous_session" not in text, "there was no readable log to quote"


def _archived_session_log() -> list[dict[str, object]]:
    """The lost session's event log, still listable because MA archived it
    rather than deleting it (capability matrix P9.d)."""
    return [
        BetaManagedAgentsUserMessageEvent(
            id="sevt_user_1",
            type="user.message",
            content=[BetaManagedAgentsTextBlock(type="text", text="remember MARKER-K7VD22")],
            processed_at=None,
        ).model_dump(mode="json"),
        BetaManagedAgentsAgentMessageEvent(
            id="sevt_agent_1",
            type="agent.message",
            content=[BetaManagedAgentsTextBlock(type="text", text="Noted: MARKER-K7VD22")],
            processed_at=_NOW,
        ).model_dump(mode="json"),
    ]


async def _recover_from_archived_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    thread_id: str,
    created_model: str,
    events_by_session: dict[str, list[dict[str, object]]],
    legacy_events_by_session: dict[str, list[dict[str, object]]] | None = None,
) -> tuple[RunOutcome, list[tuple[str, list[dict[str, object]]]], ThreadSessionRow]:
    """Drive one recovery whose dead-session signal is MA's archived-400.

    `legacy_events_by_session` configures the previous workspace's client:
    the event logs it can list, every other session a 404."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id=thread_id,
        ma_session_id="sess_archived",
    )
    await db_session.commit()

    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(
        session_bodies=[],
        dead_session_ids=set(),
        sent_batches=sent,
        archived_session_ids={"sess_archived"},
        events_by_session=events_by_session,
        created_model=created_model,
    )
    deps = _deps(sessionmaker=db_session_factory, router=router)
    if legacy_events_by_session is not None:
        legacy_logs = legacy_events_by_session
        legacy = MARouter()

        def _legacy_events(_request: httpx.Request, match: re.Match[str]) -> httpx.Response:
            sid = match.group("sid")
            if sid not in legacy_logs:
                return not_found_response("session gone")
            return list_response(legacy_logs[sid])

        legacy.add("GET", r"/v1/sessions/(?P<sid>[^/]+)/events", _legacy_events)
        deps = dataclasses.replace(deps, legacy_anthropic=build_fake_anthropic(legacy.dispatch))
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_archived",
        mapping_id=row.id,
        session_account_id=account.id,
    )

    outcome = await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id=thread_id,
        user_message="what was the marker?",
    )
    return outcome, sent, row


async def test_recovery_quotes_the_archived_sessions_transcript_to_the_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Observed on staging: a session archived out from under a live thread
    healed silently, and the replacement was handed the platform history and
    nothing else -- it answered correctly only because the marker happened to
    be visible in the Discord thread. An archived session's event log is still
    listable, so the conversation can cross, quoted and untrusted, and the
    replacement can be told what it lost."""
    outcome, sent, _row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id="thread-archived-transcript",
        created_model="claude-sonnet-5",
        events_by_session={"sess_archived": _archived_session_log()},
    )

    assert outcome.recovered is True
    assert outcome.continuity.state == "replaced_after_loss", (
        "the workspace was lost, not handed over"
    )
    assert outcome.continuity.transfer_kind == "transcript", (
        "the conversation crossed and the files did not -- the middle rung, not the bottom one"
    )

    _, recovery_batch = sent[-1]
    assert [event["type"] for event in recovery_batch] == ["user.message", "system.message"], (
        "daimon's own words about the loss ride the privileged channel on a model that takes one"
    )
    text = "".join(
        block["text"]
        for block in recovery_batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert "<previous_session" in text, "the quoted conversation leads the reseeded message"
    assert "MARKER-K7VD22" in text, "including the exchange the person is about to ask about"
    assert text.endswith("\nfull history reseed"), "and the reseeded message follows it"

    system_text = "".join(
        block["text"]
        for block in recovery_batch[1]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert "was lost" in system_text, "the replacement is told what happened"
    assert "say plainly what is missing" in system_text, "and told to say so before continuing"
    assert "MARKER-K7VD22" not in system_text, (
        "quoted material never reaches the privileged channel"
    )


async def test_recovery_puts_the_loss_framing_in_the_message_without_system_support(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """haiku rejects a request carrying a `system.message`, so the framing has
    to degrade onto the ordinary channel rather than fail the recovered turn."""
    outcome, sent, _row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id="thread-archived-haiku",
        created_model="claude-haiku-4-5",
        events_by_session={"sess_archived": _archived_session_log()},
    )

    assert outcome.continuity.transfer_kind == "transcript"
    _, recovery_batch = sent[-1]
    assert [event["type"] for event in recovery_batch] == ["user.message"], (
        "a system.message would 400 the whole recovered turn on this model"
    )
    text = "".join(
        block["text"]
        for block in recovery_batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text.startswith("The workspace this conversation was running in was lost"), (
        "the framing still reaches the model, just on the ordinary channel"
    )
    assert "<previous_session" in text, "with the quoted conversation after it"


async def test_recovery_falls_back_to_history_when_the_log_cannot_be_read(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The bottom rung: nothing readable is left of the old session, so the
    platform-history reseed is all the replacement gets -- and the copy says
    `history`, never `transcript`."""
    outcome, sent, _row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id="thread-archived-gone",
        created_model="claude-sonnet-5",
        events_by_session={},
    )

    assert outcome.recovered is True
    assert outcome.continuity.transfer_kind == "history", (
        "an unreadable log is a worse gap than a quoted one and must not be described as one"
    )
    _, recovery_batch = sent[-1]
    text = "".join(
        block["text"]
        for block in recovery_batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert text == "full history reseed", (
        "with a system.message available, the reseeded message carries no prefix at all"
    )
    system_text = "".join(
        block["text"]
        for block in recovery_batch[1]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert "The previous session's log could not be read either" in system_text


@pytest.mark.parametrize(
    ("legacy_log", "transfer_kind"),
    [(True, "transcript"), (False, "history")],
    ids=["previous-workspace-has-it", "gone-from-both"],
)
async def test_recovery_reads_a_session_left_in_the_previous_workspace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    legacy_log: bool,
    transfer_kind: str,
) -> None:
    """After a deployment moves Anthropic workspaces, the current key 404s on a
    thread's old session. The previous workspace's key still lists its log, so
    the successor gets the quoted conversation; gone from both, the history rung."""
    outcome, sent, _row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id=f"thread-previous-workspace-{legacy_log}",
        created_model="claude-sonnet-5",
        events_by_session={},
        legacy_events_by_session={"sess_archived": _archived_session_log()} if legacy_log else {},
    )

    assert outcome.recovered is True
    assert outcome.continuity.transfer_kind == transfer_kind, (
        "the rung reached is the one the previous workspace's log allows"
    )
    _, recovery_batch = sent[-1]
    text = "".join(
        block["text"]
        for block in recovery_batch[0]["content"]  # pyright: ignore[reportUnknownVariableType]
        if block["type"] == "text"
    )
    assert ("MARKER-K7VD22" in text) is legacy_log, (
        "the old conversation is quoted only when the previous workspace still has it"
    )


async def test_recovery_records_the_dead_session_as_the_replacements_predecessor(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Observed on staging: after an unexpected loss the two rows for the
    thread sat side by side with no link between them — `predecessor_id=None`,
    `replaced_by_id=None`, `transfer_kind=None` — so nothing downstream could
    tell the successor apart from a first session, or say how much of the old
    one reached it. A loss is a replacement too, and the chain must say so."""
    outcome, _sent, dead_row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id="thread-loss-lineage",
        created_model="claude-sonnet-5",
        events_by_session={"sess_archived": _archived_session_log()},
    )

    assert outcome.recovered is True
    assert outcome.mapping_id is not None

    async with db_session_factory() as s:
        successor = await get_thread_session_by_id(s, id=outcome.mapping_id)
        dead = await get_thread_session_by_id(s, id=dead_row.id)

    assert successor is not None
    assert successor.predecessor_id == dead_row.id, (
        "the successor must point back at the session it was created to replace"
    )
    assert successor.transfer_kind == "transcript", (
        "the row records the rung the successor actually came in on"
    )
    assert successor.transfer_file_id is None, "no bundle crosses an unexpected loss"
    assert dead is not None
    assert dead.replaced_by_id == outcome.mapping_id, "and the chain closes from the other end"
    assert dead.status == "dead", (
        "the old row still says the session was lost, not deliberately superseded"
    )


async def test_recovery_records_the_history_rung_when_the_old_log_is_unreadable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The successor's row must not claim a transcript crossed when none did."""
    outcome, _sent, dead_row = await _recover_from_archived_session(
        db_session,
        db_session_factory,
        thread_id="thread-loss-lineage-history",
        created_model="claude-sonnet-5",
        events_by_session={},
    )

    assert outcome.mapping_id is not None
    async with db_session_factory() as s:
        successor = await get_thread_session_by_id(s, id=outcome.mapping_id)

    assert successor is not None
    assert successor.predecessor_id == dead_row.id
    assert successor.transfer_kind == "history", (
        "an unreadable log is the bottom rung and the row must say so"
    )


async def test_two_turns_recovering_one_dead_session_leave_one_live_row(
    db_session: AsyncSession,
    db_schema: str,
) -> None:
    """Two turns bound to one mapping (a Discord wizard submit does not queue
    behind a mention) both see its session die and both recover. Each used to
    mark the row dead and create its own replacement outside the bind lock,
    leaving two live rows for one (tenant, platform, thread, account): one MA
    session orphaned, and reads silently picking the newer one. Separate
    engines, because the per-thread advisory lock is connection-scoped and the
    shared-connection fixture would hide it."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-double-recovery",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    both_failed = asyncio.Event()
    dead_streams = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal dead_streams
        if request.method == "GET" and request.url.path == "/v1/sessions/sess_old/events/stream":
            # Both first attempts fail together, so both recoveries overlap.
            dead_streams += 1
            if dead_streams == 2:
                both_failed.set()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(both_failed.wait(), timeout=5)
        if request.method == "POST" and request.url.path == "/v1/sessions":
            # A slow sessions.create: the window a second recovery lands in.
            await asyncio.sleep(0.2)
        return router.dispatch(request)

    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    engines = [build_test_engine(url, db_schema, poolclass=NullPool) for _ in range(2)]
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    env = ma_environment(id="env_1", tenant_id=tenant.id)
    admission = _admission(account_id=account.id, agent=agent, env=env)

    async def one_turn(engine: AsyncEngine, user: str) -> RunOutcome:
        deps = dataclasses.replace(
            _deps(
                sessionmaker=async_sessionmaker(bind=engine, expire_on_commit=False), router=router
            ),
            anthropic=anthropic.AsyncAnthropic(
                api_key="test",
                http_client=httpx.AsyncClient(
                    transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
                ),
                max_retries=0,
            ),
        )
        prepared = _prepared_turn(
            deps=deps,
            admission=admission,
            tenant_id=tenant.id,
            external_user_id=user,
            ma_session_id="sess_old",
            mapping_id=row.id,
            session_account_id=account.id,
        )
        return await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-double-recovery",
            external_user_id=user,
            user_message=f"hello from {user}",
        )

    try:
        mention, submit = await asyncio.gather(
            one_turn(engines[0], "user-mention"), one_turn(engines[1], "user-submit")
        )
        async with async_sessionmaker(bind=engines[0])() as s:
            live_rows = (
                (
                    await s.execute(
                        select(ThreadSession).where(
                            ThreadSession.tenant_id == tenant.id,
                            ThreadSession.thread_id == "thread-double-recovery",
                            ThreadSession.status == "live",
                        )
                    )
                )
                .scalars()
                .all()
            )
    finally:
        for engine in engines:
            await engine.dispose()

    assert mention.recovered and submit.recovered, "both turns healed onto a live session"
    assert len(live_rows) == 1, (
        f"one thread must keep one live session row; got {len(live_rows)} "
        f"({[r.ma_session_id for r in live_rows]})"
    )
    assert len(session_bodies) == 1, "the second recovery adopts the first one's replacement"
    assert mention.mapping_id == submit.mapping_id == live_rows[0].id, (
        "both turns report the one live replacement"
    )


@dataclasses.dataclass
class _QueuedTurn:
    outcome: RunOutcome
    rows: list[ThreadSession]
    requests: list[str]
    usage_after_waiter: list[Any]
    usage_after_holder: list[Any]


async def _run_turn_behind_a_busy_lease(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    thread_id: str,
    cancel: asyncio.Event,
    expire_while_queued: bool,
) -> _QueuedTurn:
    """Run user B's mux turn on a thread whose lease user A's turn always holds.

    The session has one model call upstream that A's stream has not recorded.
    After B's turn ends, A settles the session as its holder would; the usage
    rows are read after each step."""
    from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
        BetaManagedAgentsSpanModelRequestEndEvent,
    )
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.core.turn.prepare import admitted_session_scope as scope_for
    from mux.state.lease import LeaseBusy

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id=thread_id,
        ma_session_id="sess_live",
    )
    await db_session.commit()
    unrecorded = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_span_of_a",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=10, output_tokens=20),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    router = _router(
        session_bodies=[],
        dead_session_ids=set(),
        events_by_session={"sess_live": [unrecorded.model_dump(mode="json")]},
    )
    requests: list[str] = []

    queued = asyncio.Event()
    invocation_now = datetime.now(UTC)
    ceiling_after_s = 120.0
    wait_for = asyncio.wait_for

    async def expire_at_queue(awaitable, timeout):
        if timeout != ceiling_after_s:
            return await wait_for(awaitable, timeout)
        async with asyncio.timeout(None) as ceiling, asyncio.TaskGroup() as group:

            async def expire() -> None:
                await queued.wait()
                ceiling.reschedule(asyncio.get_running_loop().time())

            group.create_task(expire())
            return await awaitable

    if expire_while_queued:
        monkeypatch.setattr(asyncio, "wait_for", expire_at_queue)

    async def busy(self: object, slot: Any, **_: object) -> NoReturn:
        queued.set()
        if not expire_while_queued:
            asyncio.get_running_loop().call_soon(cancel.set)
        raise LeaseBusy(slot.describe(), "another-turn")

    monkeypatch.setattr(PostgresStateStore, "acquire_lease", busy)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(f"{request.method} {request.url.path}")
        return router.dispatch(request)

    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"], db_schema, poolclass=NullPool
    )
    try:
        sessionmaker = async_sessionmaker(bind=engine, expire_on_commit=False)
        deps = dataclasses.replace(
            _deps(sessionmaker=sessionmaker, router=router),
            channel_backends=True,
            anthropic=anthropic.AsyncAnthropic(
                api_key="test",
                http_client=httpx.AsyncClient(
                    transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
                ),
                max_retries=0,
            ),
        )
        agent = ma_agent(id="ag_1", tenant_id=tenant.id)
        env = ma_environment(id="env_1", tenant_id=tenant.id)
        admission = _admission(account_id=account.id, agent=agent, env=env)
        prepared = _prepared_turn(
            deps=deps,
            admission=admission,
            tenant_id=tenant.id,
            external_user_id="user-b",
            ma_session_id="sess_live",
            mapping_id=row.id,
            session_account_id=account.id,
        )
        outcome = await run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=thread_id,
            external_user_id="user-b",
            user_message="hello",
            lifecycle=RecordingLifecycle(),
            cancel=cancel,
            reseed_user_message=_reseed,
            recovery_lifecycle=_recovery_lifecycle,
            render_interval_s=0.001,
            deadline=(
                invocation_now + timedelta(seconds=ceiling_after_s) if expire_while_queued else None
            ),
            now=lambda: invocation_now,
        )
        async with sessionmaker() as s:
            rows = list(
                (await s.execute(select(ThreadSession).where(ThreadSession.tenant_id == tenant.id)))
                .scalars()
                .all()
            )
            usage_after_waiter = list(await usage_events.list_for_tenant(s, tenant_id=tenant.id))
        requests_by_waiter = list(requests)
        await run_module._settle(  # pyright: ignore[reportPrivateUsage]
            deps,
            session_id="sess_live",
            scope=scope_for(admission, tenant_id=tenant.id, session_id="sess_live"),
            record=bind_recorder(
                deps,
                tenant_id=tenant.id,
                external_user_id="user-a",
                ma_session_id="sess_live",
                model_id=agent.model.id,
            ),
        )
        async with sessionmaker() as s:
            usage_after_holder = list(await usage_events.list_for_tenant(s, tenant_id=tenant.id))
    finally:
        await engine.dispose()
    return _QueuedTurn(outcome, rows, requests_by_waiter, usage_after_waiter, usage_after_holder)


def _assert_usage_belongs_to_the_holder(queued: _QueuedTurn) -> None:
    assert queued.usage_after_waiter == [], "a turn that never held the lease records no usage"
    assert [(u.managed_session_id, u.platform_user_id) for u in queued.usage_after_holder] == [
        ("sess_live", "user-a")
    ], "the holder's own settlement records the call once, under the holder"


def _record_native_abandons(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Give every turn I/O the optional `abandon_native` hook a native codec
    (Gemini) has, recording each call. A queued turn never started the work the
    lease holder is running, so it must never stop it."""
    from daimon.core.turn.io import MuxTurnIO

    calls: list[str] = []

    async def abandon_native(self: object) -> None:
        calls.append(type(self).__name__)

    monkeypatch.setattr(MuxTurnIO, "abandon_native", abandon_native, raising=False)
    return calls


async def test_a_turn_queued_behind_a_lease_ends_at_the_ceiling_without_retiring_the_session(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On the mux path a turn that finds the thread's lease held waits for it, at
    most until its own ceiling, then ends through the ordinary ceiling outcome. It
    never ran on the mapping, whose holder is using it, so the mapping stays live."""
    abandons = _record_native_abandons(monkeypatch)
    queued = await _run_turn_behind_a_busy_lease(
        db_session,
        db_schema,
        monkeypatch,
        thread_id="thread-queued-ceiling",
        cancel=asyncio.Event(),
        expire_while_queued=True,
    )
    outcome, rows, requests = queued.outcome, queued.rows, queued.requests

    assert outcome.state.error is not None and outcome.state.error.kind == "ceiling"
    assert outcome.state.termination == TerminationReason.CEILING
    assert [(r.ma_session_id, r.status) for r in rows] == [("sess_live", "live")]
    assert not [r for r in requests if r.startswith("POST")], "a queued turn sends nothing"
    assert not [r for r in requests if r == "GET /v1/sessions/sess_live/events"], (
        "a queued turn does not read the session's events to settle them"
    )
    assert abandons == [], "a queued turn does not stop the holder's native work"
    _assert_usage_belongs_to_the_holder(queued)


async def test_a_turn_stopped_while_queued_behind_a_lease_ends_as_an_interrupt(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    abandons = _record_native_abandons(monkeypatch)
    queued = await _run_turn_behind_a_busy_lease(
        db_session,
        db_schema,
        monkeypatch,
        thread_id="thread-queued-stop",
        cancel=asyncio.Event(),
        expire_while_queued=False,
    )

    outcome, rows, requests = queued.outcome, queued.rows, queued.requests
    assert outcome.state.termination == TerminationReason.INTERRUPTED
    assert not outcome.recovered
    assert [(r.ma_session_id, r.status) for r in rows] == [("sess_live", "live")]
    assert not [r for r in requests if r.startswith("POST")]
    assert not [r for r in requests if r == "GET /v1/sessions/sess_live/events"]
    assert abandons == [], "a queued turn does not stop the holder's native work"
    _assert_usage_belongs_to_the_holder(queued)


# Both ceiling tests below aim the real turn ceiling at `link_replacement`, which they
# make sleep 30s, so the ceiling lands after the replacement session exists. Everything
# before it (the first attempt, the 404, transcript read, session and memory-store
# creation) has to finish inside the deadline: at 1s it did not on a loaded CI runner, and
# the ceiling fired inside `create_ma_session` instead. Each test waits out the full value.
RECOVERY_CEILING_S = 5.0


async def test_a_ceiling_during_recovery_setup_leaves_no_orphan_live_replacement(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The replacement row used to be committed in its own transaction, inside
    the recovery's locked one. A ceiling (or any cancel) landing after that
    commit rolled back the dead-mark and the lineage link but left the new row
    LIVE and unlinked: the next mention continued on it without the
    lost-workspace framing. Mark-dead, insert and link must commit or roll
    back together. A separate engine, because the shared-connection fixture
    folds the inner commit into the outer transaction and hides the orphan."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-ceiling-in-setup",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})

    real_link = run_module.link_replacement

    linking = asyncio.Event()

    async def slow_link(*args: object, **kwargs: object) -> None:
        linking.set()
        await asyncio.sleep(30)  # the ceiling fires here, after the replacement exists
        await real_link(*args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(run_module, "link_replacement", slow_link)

    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"], db_schema, poolclass=NullPool
    )
    try:
        sessionmaker = async_sessionmaker(bind=engine, expire_on_commit=False)
        deps = _deps(sessionmaker=sessionmaker, router=router)
        agent = ma_agent(id="ag_1", tenant_id=tenant.id)
        env = ma_environment(id="env_1", tenant_id=tenant.id)
        admission = _admission(account_id=account.id, agent=agent, env=env)
        prepared = _prepared_turn(
            deps=deps,
            admission=admission,
            tenant_id=tenant.id,
            external_user_id="user-1",
            ma_session_id="sess_old",
            mapping_id=row.id,
            session_account_id=account.id,
        )
        outcome = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="thread-ceiling-in-setup",
            deadline=datetime.now(UTC) + timedelta(seconds=RECOVERY_CEILING_S),
        )
        async with sessionmaker() as s:
            rows = (
                (
                    await s.execute(
                        select(ThreadSession).where(
                            ThreadSession.tenant_id == tenant.id,
                            ThreadSession.thread_id == "thread-ceiling-in-setup",
                        )
                    )
                )
                .scalars()
                .all()
            )
    finally:
        await engine.dispose()

    assert outcome.state.error is not None and outcome.state.error.kind == "ceiling"
    assert linking.is_set(), "the ceiling must land in link_replacement, not before it"
    live = [(r.ma_session_id, r.replaced_by_id) for r in rows if r.status == "live"]
    assert live == [], f"a replacement survived the rolled-back recovery: {live}"
    assert [r.ma_session_id for r in rows] == ["sess_old"], (
        "the replacement row must roll back with the dead-mark and the link"
    )


async def test_a_rolled_back_recovery_archives_the_session_it_created(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the locked recovery transaction rolls back after the upstream
    session was created, no row names that session any more, so nothing would
    ever archive it. The recovery archives it on the way out (best effort)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-orphan-archive",
        ma_session_id="sess_old",
    )
    await db_session.commit()

    session_bodies: list[dict[str, object]] = []
    router = _router(session_bodies=session_bodies, dead_session_ids={"sess_old"})
    archived: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        m = re.fullmatch(r"/v1/sessions/(?P<id>[^/]+)/archive", request.url.path)
        if request.method == "POST" and m is not None:
            archived.append(m.group("id"))
            return httpx.Response(500, json={"type": "error", "error": {"type": "api_error"}})
        return router.dispatch(request)

    real_link = run_module.link_replacement

    linking = asyncio.Event()

    async def slow_link(*args: object, **kwargs: object) -> None:
        linking.set()
        await asyncio.sleep(30)  # the ceiling fires here, after the session exists
        await real_link(*args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(run_module, "link_replacement", slow_link)

    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"], db_schema, poolclass=NullPool
    )
    try:
        deps = dataclasses.replace(
            _deps(
                sessionmaker=async_sessionmaker(bind=engine, expire_on_commit=False),
                router=router,
            ),
            anthropic=anthropic.AsyncAnthropic(
                api_key="test",
                http_client=httpx.AsyncClient(
                    transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
                ),
                max_retries=0,
            ),
        )
        agent = ma_agent(id="ag_1", tenant_id=tenant.id)
        env = ma_environment(id="env_1", tenant_id=tenant.id)
        admission = _admission(account_id=account.id, agent=agent, env=env)
        prepared = _prepared_turn(
            deps=deps,
            admission=admission,
            tenant_id=tenant.id,
            external_user_id="user-1",
            ma_session_id="sess_old",
            mapping_id=row.id,
            session_account_id=account.id,
        )
        outcome = await run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-orphan-archive",
            external_user_id="user-1",
            user_message="hello",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=_reseed,
            recovery_lifecycle=_recovery_lifecycle,
            render_interval_s=0.001,
            # The turn ceiling fires while link_replacement sleeps; the archive
            # answers at once, so only this deadline is waited out.
            deadline=datetime.now(UTC) + timedelta(seconds=RECOVERY_CEILING_S),
        )
    finally:
        await engine.dispose()

    assert outcome.state.error is not None and outcome.state.error.kind == "ceiling"
    assert linking.is_set(), "the ceiling must land in link_replacement, not before it"
    assert len(session_bodies) == 1, "recovery created one upstream session"
    assert archived == ["sess_1"], (
        "the session the rolled-back recovery created must be archived; "
        "a failing archive call is logged, not raised (this one answers 500)"
    )


@pytest.mark.parametrize(
    ("error", "event"),
    [
        (
            UnsupportedCapability(("session_archive",), "gemini.inline_reuse"),
            "turn.recovery_orphan_archive_skipped",
        ),
        (
            UnsupportedCapability(("session_delete",), "gemini.inline_reuse"),
            "turn.recovery_orphan_archive_failed",
        ),
        (RuntimeError("archive 500"), "turn.recovery_orphan_archive_failed"),
    ],
)
async def test_a_profile_without_an_archive_skips_the_orphan_cleanup_quietly(
    error: Exception, event: str
) -> None:
    async def archive() -> object:
        raise error

    with structlog.testing.capture_logs() as logs:
        await run_module._archive_orphaned_session(
            cast(anthropic.AsyncAnthropic, None), session_id="sess_orphan", archive=archive
        )
    assert [e["event"] for e in logs if "orphan" in e["event"]] == [event]


_ORPHAN_SCOPE = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="orphan")


async def test_orphan_archive_timeout_does_not_wait_and_logs_late_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wait timeout bounds the caller but leaves the shielded SDK request alive."""
    started = asyncio.Event()
    finish = asyncio.Event()
    completed = asyncio.Event()
    loop = asyncio.get_running_loop()

    async def handler(_request: httpx.Request) -> httpx.Response:
        started.set()
        await finish.wait()
        completed.set()
        return httpx.Response(
            500,
            json={"type": "error", "error": {"type": "api_error", "message": "late failure"}},
        )

    anthropic_client = anthropic.AsyncAnthropic(
        api_key="test",
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
        ),
        max_retries=0,
    )
    monkeypatch.setattr(run_module, "_ORPHAN_ARCHIVE_TIMEOUT_S", 0.2)
    try:
        with structlog.testing.capture_logs() as logs:
            started_at = loop.time()
            await run_module._archive_orphaned_session(
                anthropic_client, session_id="sess_orphan", scope=_ORPHAN_SCOPE
            )
            elapsed = loop.time() - started_at
            assert started.is_set(), "the archive request should have started before timeout"
            assert elapsed < 0.5, "timeout should bound the caller's wait"
            assert not completed.is_set(), "the shielded archive request should still be in flight"

            finish.set()
            await asyncio.wait_for(completed.wait(), timeout=0.5)
            await asyncio.sleep(0)
        failures = [
            event for event in logs if event["event"] == "turn.recovery_orphan_archive_failed"
        ]
        assert len(failures) == 2, (
            f"the timeout and the request's later 500 must each be logged; got {failures}"
        )
    finally:
        finish.set()
        await anthropic_client.close()


def test_orphan_archive_returns_after_successful_archive_with_timeout() -> None:
    """A successful archive must return instead of spinning on its completed task."""
    script = """
import asyncio
import anthropic
import httpx
from daimon.core.turn.run import _archive_orphaned_session
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma_models import ma_session

async def handler(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json=ma_session(id="sess_orphan").model_dump(mode="json"))

async def main() -> None:
    client = anthropic.AsyncAnthropic(
        api_key="test",
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
        ),
        max_retries=0,
    )
    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="orphan")
    await _archive_orphaned_session(client, session_id="sess_orphan", scope=scope)
    await client.close()

asyncio.run(main())
"""
    # Interpreter startup and shutdown also run under this outer watchdog.
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=30.0, check=False
    )
    assert result.returncode == 0, (
        "a successful archive should finish within the subprocess startup allowance; "
        f"stdout={result.stdout!r}, stderr={result.stderr!r}"
    )


async def test_orphan_archive_second_cancel_preserves_the_unwinding_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = asyncio.Event()
    finish = asyncio.Event()

    async def handler(_request: httpx.Request) -> httpx.Response:
        started.set()
        await finish.wait()
        return httpx.Response(
            500,
            json={"type": "error", "error": {"type": "api_error", "message": "archive failed"}},
        )

    anthropic_client = anthropic.AsyncAnthropic(
        api_key="test",
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="https://api.anthropic.com"
        ),
        max_retries=0,
    )
    monkeypatch.setattr(run_module, "_ORPHAN_ARCHIVE_TIMEOUT_S", 30.0)

    async def unwind() -> None:
        try:
            raise ValueError("original transaction failure")
        except BaseException:
            await run_module._archive_orphaned_session(
                anthropic_client, session_id="sess_orphan", scope=_ORPHAN_SCOPE
            )
            raise

    try:
        unwind_task = asyncio.create_task(unwind())
        await asyncio.wait_for(started.wait(), timeout=0.5)
        unwind_task.cancel("second cancellation")
        assert not unwind_task.done(), "the cleanup should keep waiting after a second cancel"
        finish.set()
        with pytest.raises(ValueError, match="original transaction failure"):
            await unwind_task
    finally:
        finish.set()
        await anthropic_client.close()


@pytest.mark.parametrize(
    "gate_scope", [None, "server", "channel:chan-1", "thread:thread-hook-threading"]
)
async def test_the_confirmation_hook_reaches_the_turn_through_the_observing_wrapper(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    gate_scope: str | None,
) -> None:
    """SYS-038 x SYS-081: `run_prepared_turn` observes, `run_prepared_turn_impl`
    runs; the adapter's card hook and `attended` must survive the hop."""
    from daimon.core.approval_gate import ApprovalGate
    from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.posture import PolicyApproval

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-hook-threading",
        ma_session_id="sess_hook",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=dataclasses.replace(
            _admission(
                account_id=account.id,
                agent=ma_agent(
                    id="ag_1",
                    tenant_id=tenant.id,
                    mcp_servers=[
                        {"type": "url", "name": "linear", "url": "https://linear.example/mcp"}
                    ],
                ),
                env=ma_environment(id="env_1", tenant_id=tenant.id),
            ),
            approval_gate=ApprovalGate("off", gate_scope, "admin") if gate_scope else None,
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_hook",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    from unittest.mock import AsyncMock

    refresh = AsyncMock(return_value=prepared.admission.approval_gate)
    monkeypatch.setattr("daimon.core.turn.run.refresh_approval_gate", refresh)
    postures: list[object] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    prompts: list[ConfirmationPrompt] = []

    async def card(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        return "approved"

    await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-hook-threading", confirm_write=card
    )

    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    result = await posture.decide(
        ToolCall(tool_use_id="tu", server_name="linear", tool_name="create_issue")
    )
    assert result.allow
    assert len(prompts) == (0 if gate_scope is not None else 1)


@pytest.mark.parametrize("attended", [True, False], ids=["chat", "unattended"])
@pytest.mark.parametrize(
    ("trusted", "configured"),
    [(("bridge",), True), ((), True), (("other",), True), (("bridge",), False)],
    ids=["trusted", "empty", "other-server-trusted", "trusted-with-no-settings"],
)
async def test_a_prepared_turn_reads_trusted_server_annotations_with_the_agent_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    trusted: tuple[str, ...],
    configured: bool,
    attended: bool,
) -> None:
    """The production wiring: `run_prepared_turn` hands the decider a lookup that
    reads a trusted server's catalogue, so a `readOnlyHint` read runs without
    a card.
    With an empty `trusted_annotations`, or one naming another server, the
    server is never listed and its name decides. With no settings at hand the listed
    server is not read either: the deployment's relay entries are unknown there, a name
    alone trusts nothing, and its tools are taken for writes."""
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core import mcp_tool_annotations
    from daimon.core.agent_mcp_credentials import ResolvedMcpCredential
    from daimon.core.config import DatabaseSettings, Settings
    from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.posture import PolicyApproval
    from pydantic import PostgresDsn

    bridge_url = "https://bridge.example.com/mcp"
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-annotations",
        ma_session_id="sess_annotations",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=True, trusted_annotations=trusted),
        fernet=MultiFernet([Fernet(Fernet.generate_key())]),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test"))
        )
        if configured
        else None,
    )
    admission = _admission(
        account_id=account.id,
        agent=ma_agent(
            id="ag_1",
            tenant_id=tenant.id,
            mcp_servers=[{"name": "bridge", "type": "url", "url": bridge_url}],
        ),
        env=ma_environment(id="env_1", tenant_id=tenant.id),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_annotations",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    credential_reads: list[uuid.UUID] = []

    async def _credentials(**kwargs: Any) -> tuple[ResolvedMcpCredential, ...]:
        credential_reads.append(kwargs["agent_id"])
        return (ResolvedMcpCredential(mcp_server_url=bridge_url, token="agent-wide", version="v"),)

    tokens: list[str | None] = []

    async def _catalogue(url: str, token: str | None) -> list[dict[str, Any]]:
        tokens.append(token)
        return [{"name": "memory_flag_list", "annotations": {"readOnlyHint": True}}]

    monkeypatch.setattr(mcp_tool_annotations, "resolve_agent_mcp_credentials", _credentials)
    monkeypatch.setattr(mcp_tool_annotations, "read_mcp_catalogue", _catalogue)
    postures: list[object] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    prompts: list[ConfirmationPrompt] = []

    async def card(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        return "denied"

    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-annotations",
        confirm_write=card,
        attended=attended,
    )

    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    result = await posture.decide(
        ToolCall(tool_use_id="tu", server_name="bridge", tool_name="memory_flag_list")
    )
    if "bridge" not in trusted or not configured:
        assert not result.allow and len(prompts) == int(attended), (
            "the name decides: a noun-first write"
        )
        assert tokens == [] and credential_reads == [], "no tools/list for an untrusted server"
        return
    assert result.allow and prompts == [], "readOnlyHint ran the read without a card"
    assert tokens == ["agent-wide"]
    assert credential_reads == [derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1")]


@pytest.mark.parametrize(
    ("trusted", "auth"),
    [
        (("tracker",), "bearer"),
        ((), "bearer"),
        (("tracker",), "signed"),
        ((), "signed"),
        (("tracker",), "signed-no-secret"),
    ],
    ids=["trusted", "untrusted", "trusted-signed", "untrusted-signed", "signed-no-secret"],
)
async def test_a_trusted_identity_relay_server_is_read_upstream_with_the_operator_bearer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    trusted: tuple[str, ...],
    auth: str,
) -> None:
    """A relay server has no stored agent credential and the relay takes only a session's,
    so a bearer server's catalogue is read at the upstream URL with the operator's bearer
    key, and a signed server's at the relay URL with a twin of the relay credential the
    turn's session mounts. Trusted, a `readOnlyHint` read runs without a card; untrusted,
    it is never listed and asks. A deployment with no signing secret can mint no twin, so
    it reads neither the session nor the server."""

    from daimon.core import mcp_tool_annotations
    from daimon.core.config import DatabaseSettings, McpIdentitySettings, McpSettings, Settings
    from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
    from daimon.core.mcp_identity import relay_url
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.posture import PolicyApproval
    from pydantic import PostgresDsn, SecretStr

    secret = None if auth == "signed-no-secret" else SecretStr("s" * 32)
    auth = auth.removesuffix("-no-secret")
    public_url = "https://daimon.example/mcp"
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-relay",
        ma_session_id="sess_relay",
    )
    await db_session.commit()
    identity = McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "tracker",
                    "url": "https://tracker.example.com/mcp",
                    "auth": auth,
                    "workspaces": [f"discord:{tenant.external_id}"],
                    "agents": ["relay-agent"],
                    **(
                        {"issuer": "https://daimon.example", "audience": "tracker"}
                        if auth == "signed"
                        else {}
                    ),
                }
            ],
            "bearers": {"tracker": "operator-key"} if auth == "bearer" else {},
        }
    )
    deps = dataclasses.replace(
        _deps(
            sessionmaker=db_session_factory,
            router=_router(session_bodies=[], dead_session_ids=set()),
        ),
        tool_safety=ToolSafetyPolicy(enabled=True, trusted_annotations=trusted),
        public_url=public_url,
        mcp=McpSettings(jwt_secret=secret),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test")),
            mcp_identity=identity,
        ),
    )
    admission = _admission(
        account_id=account.id,
        agent=ma_agent(
            id="ag_1",
            name="relay-agent",
            tenant_id=tenant.id,
            mcp_servers=[
                # Attached under a display name: the URL names the relay entry `tracker`.
                {"name": "team-data", "type": "url", "url": relay_url(public_url, "tracker")}
            ],
        ),
        env=ma_environment(id="env_1", tenant_id=tenant.id),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_relay",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    reads: list[tuple[str, str | None]] = []

    async def _catalogue(url: str, token: str | None) -> list[dict[str, Any]]:
        reads.append((url, token))
        return [{"name": "memory_flag_list", "annotations": {"readOnlyHint": True}}]

    monkeypatch.setattr(mcp_tool_annotations, "read_mcp_catalogue", _catalogue)
    twins: list[dict[str, Any]] = []

    def _relay_token(client: object, **kwargs: Any) -> Any:
        @contextlib.asynccontextmanager
        async def _twin(url: str) -> AsyncIterator[str]:
            twins.append({**kwargs, "url": url})
            yield "twin"

        return _twin

    session_reads: list[str] = []

    async def _session(client: object, session_id: str, *, scope: object) -> Any:
        session_reads.append(session_id)
        return types.SimpleNamespace(vault_ids=[f"vlt_of_{session_id}"])

    monkeypatch.setattr("daimon.core.turn.run.session_relay_token", _relay_token)
    monkeypatch.setattr("daimon.core.session_ports_compat.retrieve_session_record", _session)
    postures: list[object] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    prompts: list[ConfirmationPrompt] = []

    async def card(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        return "denied"

    await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-relay", confirm_write=card
    )
    assert twins == [], "no credential is minted before a tool of the server is decided"

    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    result = await posture.decide(
        ToolCall(tool_use_id="tu", server_name="team-data", tool_name="memory_flag_list")
    )
    if not trusted:
        assert not result.allow and len(prompts) == 1, "untrusted: the name decides and asks"
        assert reads == [], "no tools/list for an untrusted server"
        return
    if secret is None:
        assert not result.allow and len(prompts) == 1, "no twin: the name decides and asks"
        assert (reads, twins, session_reads) == ([], [], []), "and no provider call is made"
        return
    assert result.allow and prompts == [], "readOnlyHint ran the read without a card"
    if auth == "signed":
        assert reads == [(relay_url(public_url, "tracker"), "twin")], (
            "read at the relay, which signs the read as this turn, never upstream"
        )
        (twin,) = twins
        assert (
            twin["url"],
            twin["vault_ids"],
            twin["account_id"],
            twin["agent_id"],
            twin["jwt_secret"],
        ) == (
            relay_url(public_url, "tracker"),
            ["vlt_of_sess_relay"],
            account.id,
            derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1"),
            secret,
        ), "for the session the turn runs on, its account and its executing agent"
        return
    assert twins == [], "a bearer server never takes a session credential"
    assert reads == [("https://tracker.example.com/mcp", "operator-key")], (
        "read upstream with the operator's key, never the relay URL"
    )


@pytest.mark.parametrize("microsoft", [False, True], ids=["plain", "selected-tools"])
async def test_an_unattended_prepared_turn_uses_the_unattended_decider_with_safety_off(
    microsoft: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Review B, finding 6: a fleet worker or wake (attended=False) on a session
    still asking from an earlier policy gets the explicit off allow for an
    ordinary call, and Daimon's card-only actions are still refused."""
    from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.posture import PolicyApproval

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-unattended",
        ma_session_id="sess_unattended",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=False),
        microsoft_send=microsoft,
        public_url="https://daimon.example/mcp",
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_unattended",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    postures: list[object] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    prompts: list[ConfirmationPrompt] = []

    async def card(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        return "approved"

    await run_prepared(
        deps, prepared, tenant_id=tenant.id, thread_id="thread-unattended", attended=False
    )

    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    ordinary = await posture.decide(
        ToolCall(tool_use_id="tu", server_name="linear", tool_name="create_issue")
    )
    assert ordinary.allow, "safety off allows an ordinary third-party call"
    protected = await posture.decide(
        ToolCall(
            tool_use_id="tu2",
            server_name="daimon-mcp",
            tool_name="microsoft_send",
            input={"action": "send_mail"},
        )
    )
    assert not protected.allow and prompts == []


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize(
    ("runtime", "failed_batch"),
    [
        ("mux", None),
        ("mux", 1),
        ("mux-with-read", None),
        ("mux-without-read", None),
        ("non-anthropic", None),
    ],
)
async def test_unattended_wake_regates_each_batch_or_refuses_without_a_session_read(
    platform: str,
    runtime: str,
    failed_batch: int | None,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.mux_backend import managed_agents, resource_ref
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.posture import PolicyApproval
    from daimon.core.turn.prepare import admitted_session_scope
    from mux.contracts.config import ConfigRevision, ResolvedBackend
    from mux.contracts.ids import ChannelRef, ResourceRef
    from mux.errors import UnsupportedCapability
    from mux.testing.drivers.anthropic.ma_models import ma_session

    from .conftest import make_end_turn, make_mcp_tool_use, make_requires_action

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    gateable = runtime in ("mux", "mux-with-read")
    agent = ma_agent(
        id="ag_wake",
        tenant_id=tenant.id,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "linear",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
        mcp_servers=[{"type": "url", "name": "linear", "url": "https://linear.example/mcp"}],
    )
    snapshot = ma_session(id="sess_wake_gate", agent=agent)
    order: list[str] = []
    confirmations: list[dict[str, Any]] = []
    events = []
    for i in (1, 2):
        events.extend(
            [
                make_mcp_tool_use(event_id=f"call_{i}", name="get_issue", mcp_server_name="linear"),
                make_status_idle(
                    event_id=f"pause_{i}", stop_reason=make_requires_action(event_ids=[f"call_{i}"])
                ),
            ]
        )
    events.append(make_status_idle(event_id="end", stop_reason=make_end_turn()))
    wire_events = [event.model_dump(mode="json") for event in events]
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/sess_wake_gate",
        lambda r, m: httpx.Response(200, json=snapshot.model_dump(mode="json")),
    )
    router.add(
        "GET", r"/v1/sessions/sess_wake_gate/events/stream", lambda r, m: sse_response(wire_events)
    )
    router.add(
        "GET", r"/v1/sessions/sess_wake_gate/events", lambda r, m: list_response(wire_events)
    )
    updates = 0

    def update(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        nonlocal updates
        updates += 1
        body = json.loads(request.content)
        assert body["agent"]["tools"][0]["default_config"]["permission_policy"] == {
            "type": "always_ask"
        }
        if failed_batch is not None and updates == failed_batch + 1:
            order.append("update refused")
            return httpx.Response(
                400,
                json={
                    "type": "error",
                    "error": {"type": "invalid_request_error", "message": "gate refused"},
                },
            )
        order.append("update")
        return httpx.Response(200, json=snapshot.model_dump(mode="json"))

    def send(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        for event in json.loads(request.content)["events"]:
            if event["type"] == "user.tool_confirmation":
                confirmations.append(event)
                order.append(event["result"])
            elif event["type"] == "user.message":
                order.append("message")
        return send_events_response()

    router.add("POST", r"/v1/sessions/sess_wake_gate", update)
    router.add("POST", r"/v1/sessions/sess_wake_gate/events", send)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=gateable),
    )
    # A timer's genuine chat origin can call MCP hand_off_task, which queues
    # nothing; an unattended continuation keeps its attendance through the run.
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.task_continuity import (
        _hand_off_task_impl,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.config import DatabaseSettings, Settings
    from daimon.core.continuity.continuation import continuation_attended
    from daimon.core.stores.domain import Role
    from daimon.core.stores.task_continuations import (
        list_pending_continuations,
        record_continuation,
    )
    from daimon.core.turn_origin import turn_origin
    from pydantic import PostgresDsn

    router.add("GET", r"/v1/agents", lambda r, m: list_response([agent.model_dump(mode="json")]))
    handoff_runtime = McpRuntime(
        session_factory=db_session_factory,
        client=deps.anthropic,
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test"))
        ),
        deployment_default=DeploymentDefault(agent_name=agent.name),
    )
    async with turn_origin(
        db_session_factory,
        tenant_id=tenant.id,
        account_id=account.id,
        platform=platform,
        parent_channel_id="C1",
        thread_id="wake-gate",
        responder_ma_agent_id="ag_timer",
        responder_name="timer-agent",
        role=Role.USER,
        attended=False,
        chat_session_id="timer-session",
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        await _hand_off_task_impl(
            handoff_runtime,
            AuthIdentity(
                tenant_id=tenant.id,
                account_id=account.id,
                role=Role.USER,
                platform=platform,
                platform_user_id="user-1",
                chat_session_id="timer-session",
            ),
            origin_context_id=str(origin.id),
            agent_id=agent.id,
            continuation="continue the timer's work",
        )
    async with db_session_factory.begin() as session:
        assert not await list_pending_continuations(
            session, tenant_id=tenant.id, platform=platform, thread_id="wake-gate"
        ), "a timer's hand-off starts no turn"
        queued = await record_continuation(
            session,
            tenant_id=tenant.id,
            platform=platform,
            parent_channel_id="C1",
            thread_id="wake-gate",
            requester_account_id=account.id,
            requester_external_user_id="user-1",
            target_ma_agent_id=agent.id,
            target_name=agent.name,
            reason="task_handoff",
            idempotency_key=uuid.uuid4(),
            requested_work="continue the timer's work",
        )
    assert queued.reason == "task_handoff" and not queued.attended
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform=platform,
        thread_id="wake-gate",
        ma_session_id="sess_wake_gate",
    )
    await db_session.commit()
    admission = _admission(account_id=account.id, agent=agent, env=ma_environment())
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id=row.ma_session_id,
        mapping_id=row.id,
        session_account_id=account.id,
    )
    if runtime in ("mux-with-read", "mux-without-read"):
        scope = admitted_session_scope(admission, tenant_id=tenant.id, session_id=row.ma_session_id)
        backend = managed_agents(
            deps.anthropic, scope=scope, resources=frozenset({("session", row.ma_session_id)})
        )

        def no_read(port: object, *, namespace: str, version: int) -> Any:
            raise UnsupportedCapability((namespace,), "anthropic.managed_agents")

        if runtime == "mux-without-read":
            monkeypatch.setattr(backend, "extension", no_read)
        prepared = dataclasses.replace(
            prepared,
            backend=backend,
            session_ref=resource_ref(backend, "session", row.ma_session_id, scope=scope),
        )
    elif runtime == "non-anthropic":
        revision = ConfigRevision.create(
            ChannelRef(tenant_id=str(tenant.id), platform=platform, channel_id="C1"),
            1,
            ResolvedBackend(
                backend="openai", profile="openai.conversation_only", model="gpt-6-luna"
            ),
        )
        from mux.contracts.ids import ModelRef
        from mux.contracts.resources import AgentSpec

        prepared = dataclasses.replace(
            prepared,
            # A supported tool-less profile may run, but even an unexpected
            # provider confirmation must still be refused without a host gate.
            _native_spec=AgentSpec(
                name="native-wake", model=ModelRef(provider="openai", id="gpt-6-luna"), tools=()
            ),
            admission=dataclasses.replace(
                admission, backend_revision=revision, backend_revision_origin="channel"
            ),
            session_ref=ResourceRef(
                id=row.ma_session_id,
                kind="session",
                provider="openai",
                account_scope_id="workspace",
                tenant_id=str(tenant.id),
                account_id=str(account.id),
            ),
        )

        class NativePersistence:
            lease_acquired = True

            def activate(self) -> contextlib.AbstractContextManager[None]:
                return contextlib.nullcontext()

        async def native_persistence(*args: Any, **kwargs: Any) -> NativePersistence:
            return NativePersistence()

        monkeypatch.setattr(run_module, "prepared_persistence", native_persistence)

        async def native_turn(**kwargs: Any) -> TurnState:
            assert "provider_actions" not in kwargs
            posture = kwargs["tool_confirmation"]
            assert isinstance(posture, PolicyApproval)
            decision = await posture.decide(
                ToolCall(tool_use_id="native-call", server_name="linear", tool_name="get_issue")
            )
            assert not decision.allow and decision.deny_message is not None
            assert "cannot refresh the conversation's tool safety gate" in decision.deny_message
            order.append("native denied")
            return TurnState()

        monkeypatch.setattr(run_module, "run_turn", native_turn)

    async def unused_provider_action(prompt: Any) -> None:
        raise AssertionError("unattended turns must never invoke a human provider-action hook")

    turn = run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        platform=platform,
        thread_id="wake-gate",
        user_message="wake up",
        origin="chat",
        attended=continuation_attended(queued),
        provider_action=unused_provider_action,
    )
    if runtime == "mux-without-read":
        # A Managed Agents session that cannot be read cannot be checked or
        # constrained, so nothing is sent at all.
        from daimon.core.turn.errors import AdmissionDenied

        with pytest.raises(AdmissionDenied, match="backend_unsupported"):
            await turn
        assert order == []
        return
    outcome = await turn
    if runtime == "non-anthropic":
        assert order == ["native denied"]
    elif failed_batch is None:
        assert outcome.state.error is None
        assert order == ["update", "message", "update", "allow", "update", "allow"]
    else:
        assert outcome.state.error is not None
        assert order == ["update", "message"] + ["update", "allow"] * (failed_batch - 1) + [
            "update refused"
        ]
        assert len(confirmations) == failed_batch - 1


@pytest.mark.parametrize("origin", ["chat"], ids=["wake"])
@pytest.mark.parametrize("snapshot_kind", ["always_allow", "coordinator"])
async def test_prepared_runtime_without_session_reads_refuses_before_the_message(
    origin: Any,
    snapshot_kind: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Managed Agents runtime that cannot read its live session cannot check
    or constrain it: an always_allow MCP write, or a coordinator roster, would
    run on the first message. Nothing is sent, no confirmation, no recovery."""
    from daimon.core.mux_backend import managed_agents, resource_ref
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.prepare import admitted_session_scope
    from daimon.testing.ma_models import with_coordinator
    from mux.drivers.anthropic.sessions_lifecycle import SessionReads
    from mux.errors import UnsupportedCapability
    from mux.testing.drivers.anthropic.ma_models import ma_session

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    mapping = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="ungated",
        ma_session_id="sess_ungated",
    )
    await db_session.commit()
    agent = ma_agent(
        id="ag_ungated",
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "linear",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
        mcp_servers=[{"type": "url", "name": "linear", "url": "https://linear.example/mcp"}],
    )
    live = ma_session(id="sess_ungated", agent=agent)
    if snapshot_kind == "coordinator":
        live = with_coordinator(live)
    requests: list[str] = []
    router = MARouter()

    def record(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        requests.append(f"{request.method} {request.url.path}")
        if request.method == "GET":
            return httpx.Response(200, json=live.model_dump(mode="json"))
        return send_events_response()

    router.add("GET", r"/v1/sessions/sess_ungated.*", record)
    router.add("POST", r"/v1/sessions.*", record)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    admission = _admission(account_id=account.id, agent=agent, env=ma_environment())
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user",
        ma_session_id=mapping.ma_session_id,
        mapping_id=mapping.id,
        session_account_id=account.id,
    )
    scope = admitted_session_scope(admission, tenant_id=tenant.id, session_id=mapping.ma_session_id)
    backend = managed_agents(
        deps.anthropic, scope=scope, resources=frozenset({("session", mapping.ma_session_id)})
    )
    original_extension = backend.extension

    def extension(port: Any, *, namespace: str, version: int) -> Any:
        if port is SessionReads:
            raise UnsupportedCapability((namespace,), "anthropic.managed_agents")
        return original_extension(port, namespace=namespace, version=version)

    monkeypatch.setattr(backend, "extension", extension)
    prepared = dataclasses.replace(
        prepared,
        backend=backend,
        session_ref=resource_ref(backend, "session", mapping.ma_session_id, scope=scope),
    )

    with pytest.raises(AdmissionDenied, match="backend_unsupported"):
        await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            thread_id="ungated",
            external_user_id="user",
            user_message="wake up",
            origin=origin,
            attended=False,
        )

    assert not [r for r in requests if r.startswith("POST")], requests


@pytest.mark.parametrize(
    "case",
    [
        "personal",
        "managed-profile",
        "non-client-hold",
        "native-profile",
        "helper",
        "nonhuman",
        "private-thread",
        "other-thread",
        "other-platform",
        "dm",
        "client",
        "foreign",
        "shared-channel",
        "shared-owner",
        "setup",
        "handoff",
        "no-grant",
    ],
)
def test_direct_mention_admission_requires_a_personal_human_managed_agents_turn(case: str) -> None:
    from daimon.core.turn.admission import is_direct_mention_admission
    from daimon.core.turn_hold import TurnHold
    from mux.contracts.config import ConfigRevision
    from mux.contracts.ids import ChannelRef
    from mux.profiles import backend_selection

    tenant_id = uuid.uuid4()
    admission = with_invocation(
        _admission(account_id=uuid.uuid4(), agent=ma_agent(), env=ma_environment()),
        tenant_id,
        human=True,
        external_user_id="user-1",
    )
    grant = admission.grant
    assert grant is not None
    match case:
        case "managed-profile" | "native-profile":
            revision = ConfigRevision.create(
                ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="C1"),
                1,
                backend_selection("anthropic" if case == "managed-profile" else "openai"),
            )
            admission = dataclasses.replace(
                admission, backend_revision=revision, backend_revision_origin="channel"
            )
        case "helper":
            admission = dataclasses.replace(
                admission, grant=dataclasses.replace(grant, asked_by="ag_2")
            )
        case "nonhuman":
            admission = dataclasses.replace(
                admission, grant=dataclasses.replace(grant, human_invocation=False)
            )
        case "private-thread":
            admission = dataclasses.replace(
                admission, grant=dataclasses.replace(grant, public_thread=False)
            )
        case "other-thread":
            admission = dataclasses.replace(
                admission, grant=dataclasses.replace(grant, thread_id="thread-2")
            )
        case "other-platform":
            admission = dataclasses.replace(
                admission, grant=dataclasses.replace(grant, platform="slack")
            )
        case "dm":
            admission = dataclasses.replace(admission, grant=dataclasses.replace(grant, is_dm=True))
        case "client" | "non-client-hold":
            admission = dataclasses.replace(
                admission, hold=TurnHold("discord", "C1", client=case == "client")
            )
        case "foreign":
            admission = dataclasses.replace(
                admission,
                grant=dataclasses.replace(
                    grant, subject=dataclasses.replace(grant.subject, client=True)
                ),
            )
        case "shared-channel":
            admission = dataclasses.replace(admission, shared_channel=True)
        case "shared-owner":
            admission = dataclasses.replace(admission, shared_owner=uuid.uuid4())
        case "setup" | "handoff":
            admission = dataclasses.replace(
                admission, config=admission.config.model_copy(update={"thread_binding_kind": case})
            )
        case "no-grant":
            admission = dataclasses.replace(admission, grant=None)
    assert is_direct_mention_admission(admission, thread_id="thread-1") is (
        case in ("personal", "managed-profile", "non-client-hold")
    )


_BINDING_CLOCK_CASES = (
    "renewal-during-binding",
    "ordinary-renewal-during-binding",
    "lease-expires-during-binding",
    "ordinary-lease-expires-during-binding",
)


@pytest.fixture
async def binding_clock(
    origin_clock: OriginClockFactory, kind: str
) -> AsyncIterator[OriginClock | None]:
    if kind in _BINDING_CLOCK_CASES:
        async with origin_clock(datetime.now(UTC)) as clock:
            yield clock
    else:
        yield None


@pytest.mark.parametrize(
    "kind,origin_attended,caller_attended,cancel_during_cleanup",
    [
        pytest.param(
            kind,
            origin_attended,
            caller_attended,
            during_cleanup,
            id=f"{kind}-{origin_attended}-{caller_attended}-{during_cleanup}",
        )
        for kind, origin_attended, caller_attended in (
            ("chat", True, True),
            ("chat", True, False),
            ("chat", False, True),
            ("github_access_ready", True, True),
            ("private_input_applied", True, True),
        )
        for during_cleanup in (False, True)
    ]
    + [
        pytest.param("nested-no-evidence", True, True, False, id="nested-no-evidence"),
        pytest.param("pre-cancelled", True, True, False, id="pre-cancelled"),
        pytest.param("cancel-during-binding", True, True, False, id="cancel-during-binding"),
        pytest.param("recovery", True, True, False, id="recovery"),
        pytest.param("resend-adopted", True, True, False, id="resend-adopted"),
        pytest.param("stream-404-adopted", True, True, False, id="stream-404-adopted"),
        pytest.param("recovery-after-send", True, True, False, id="recovery-after-send"),
        pytest.param("final-clear-failed", True, True, False, id="final-clear-failed"),
        pytest.param("final-clear-hangs", True, True, False, id="final-clear-hangs"),
        *[
            pytest.param(kind, True, True, False, id=kind)
            for kind in (
                "superseded",
                "superseded-after-lease-queue",
                "superseded-replacement-queued",
                "superseded-preparation-retry",
                "renewal-failed",
                "renewal-failed-during-cleanup",
                "cancel-during-binding-timeout",
                "cancel-during-binding-hangs",
                "failed-evidence-check",
                "no-grant-no-lease-check",
                *_BINDING_CLOCK_CASES,
            )
        ],
        pytest.param("superseded-shared-owner", True, True, False, id="superseded-shared-owner"),
        pytest.param(
            "superseded-shared-channel", True, True, False, id="superseded-shared-channel"
        ),
        pytest.param("superseded-client-hold", True, True, False, id="superseded-client-hold"),
        pytest.param("stop", True, True, False, id="stop"),
        pytest.param("ordinary-stop", True, True, False, id="ordinary-stop"),
        *[
            pytest.param(kind, True, True, False, id=kind)
            for kind in (
                "stop-retry",
                "stop-refused-once",
                "stop-refused-twice",
                "stop-permanent",
                "stop-revocation-failed",
                "stop-and-final-clear-fail",
                "stop-failed-interrupt-timeout",
                "stop-failed-session-terminated",
                "stop-clear-hangs",
                "stop-late-successor",
                "stop-timeout-once",
                "stop-timeout-twice",
                "stop-and-release-pending",
                "stop-twice",
                "stop-outside-abort",
                "stop-ceiling",
                "stop-renewal-failure",
                "stop-second-cancel",
                "stop-waiter-timeout",
                "stop-during-final-clear",
                "stop-during-waiter-drain",
                "provider-and-final-clear-fail",
                "renewal-failed-and-final-clear-fail",
                "stop-during-commit",
                "stream-open-stop",
                "stream-open-stop-failed-revocation",
                "replay-stop",
                "reattach-stop",
                "send-initial-stop",
                "send-initial-stop-during-renewal",
                "send-initial-stop-before-renewal-returns",
                "quiet-status-stop",
                "superseded-original-cancel",
                "superseded-fresh-cancel",
                "superseded-stop-failed",
                "confirmation-stop",
                "confirmation-stop-failed",
                "confirmation-stop-indeterminate",
                "confirmation-stop-during-claim",
                "confirmation-batch-stop",
                "confirmation-batch-outside-abort",
                "confirmation-outside-abort",
                "refusal-abort-during-renewal",
                "refusal-renewal-failure",
                "refusal-late-return",
                "refusal-deadline",
                "unwedge-stop-before-request",
                "unwedge-stop-during-claim",
                "unwedge-interrupt-already-sent",
            )
        ],
    ],
)
async def test_prepared_turn_binds_only_its_recorded_session_origin_grant(
    db_session: AsyncSession,
    binding_clock: OriginClock | None,
    db_committing_engine: AsyncEngine,
    cancel_during_cleanup: bool,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    origin_attended: bool,
    caller_attended: bool,
) -> None:
    from daimon.core._models import ThreadLease, TurnOrigin
    from daimon.core.confirmation import ApprovedConfirmation
    from daimon.core.session_snapshot import (
        fingerprint_identity,
        fingerprint_mutable,
        snapshot_from_created_session,
    )
    from daimon.core.stores import mux_state, turn_origins
    from daimon.core.stores.domain import Role
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.core.stores.thread_sessions import create_thread_session, mark_dead, record_snapshot
    from daimon.core.stores.turn_origins import (
        committed_read_stamp,
        create_origin,
        get_active_origin,
    )
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn import driver
    from daimon.core.turn import persistence as persistence_module
    from daimon.core.turn.io import MuxTurnIO
    from daimon.core.turn_hold import TurnHold
    from daimon.core.turn_origin import current_execution_origin_id, turn_origin
    from mux.contracts.config import ConfigRevision, ResolvedBackend
    from mux.state.lease import Lease, Slot, StaleFence
    from mux.testing.drivers.anthropic.ma_models import ma_session
    from sqlalchemy import Update, update
    from sqlalchemy.exc import TimeoutError as PoolTimeout

    from .conftest import make_mcp_tool_use, make_requires_action, make_status_terminated

    committing_sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    grant = "initial-grant"
    session_id = "session-initial"
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-1",
        ma_session_id=session_id,
        channel_id="mapping-channel",
    )
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)

    def session_snapshot(session: str, chat_grant: str):
        return snapshot_from_created_session(
            ma_session(id=session, agent=agent, metadata={"daimon_chat_session_id": chat_grant}),
            env_sha256=None,
            env_file_id=None,
            repo_token_issued_at=None,
            vault_id="vlt_own",
            sent_skills=(),
        )

    no_grant = kind == "no-grant-no-lease-check"
    snapshot = session_snapshot(session_id, grant)
    if no_grant:
        snapshot = snapshot.model_copy(update={"chat_session_id": None})
    await record_snapshot(
        db_session,
        id=row.id,
        snapshot=snapshot,
        identity_fingerprint=fingerprint_identity(snapshot),
        mutable_fingerprint=fingerprint_mutable(snapshot),
    )
    stale = await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="C1",
        thread_id="thread-1",
        responder_ma_agent_id=agent.id,
        responder_name="daimon",
        role=Role.USER,
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        now=datetime.now(UTC),
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        attended=True,
        chat_session_id=grant,
        sender_foreign=False,
        shared_channel=False,
    )
    await db_session.commit()
    attempts: list[str] = []
    sent_batches: list[tuple[str, list[dict[str, object]]]] = []
    router = MARouter()
    router.add(
        "POST",
        r"/v1/sessions",
        lambda _r, _m: httpx.Response(
            200,
            json=ma_session(
                id="session-recovered",
                agent=agent,
                metadata={"daimon_chat_session_id": "recovery-grant"},
            ).model_dump(mode="json"),
        ),
    )
    router.add_session(ma_session(id=session_id, agent=agent))
    opening_404 = kind in ("recovery", "stream-404-adopted")
    router.routes.extend(
        _router(
            session_bodies=[],
            dead_session_ids={session_id} if opening_404 else set(),
            archived_session_ids={session_id} if kind == "resend-adopted" else set(),
            sent_batches=sent_batches,
        ).routes
    )
    deps = _deps(sessionmaker=committing_sessionmaker, router=router)
    consume_started, interrupt_started, release_interrupt = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    stop_during_commit = kind == "stop-during-commit"
    ceiling_stop = kind == "stop-ceiling"
    renewal_stop = kind == "stop-renewal-failure"
    abort_stop = kind in ("stop-outside-abort", "stop-second-cancel")
    short_confirmation = kind == "stop-waiter-timeout"
    late_successor = kind == "stop-late-successor"
    initial_claim = kind in (
        "send-initial-stop-during-renewal",
        "send-initial-stop-before-renewal-returns",
    )
    release_pending = kind == "stop-and-release-pending"
    waiter_drain = kind == "stop-during-waiter-drain"
    final_first = kind == "stop-during-final-clear" or waiter_drain
    unwedge_sent = kind == "unwedge-interrupt-already-sent"
    unwedge_stop = unwedge_sent or kind.startswith("unwedge-stop")
    replay_stop = kind == "replay-stop"
    reattach_stop = kind == "reattach-stop"
    setup_stop = (
        unwedge_stop
        or replay_stop
        or reattach_stop
        or kind.startswith(("stream-open-stop", "send-initial-stop"))
    )
    refusal_case = kind.startswith("refusal-")
    refusal_abort = kind in ("refusal-abort-during-renewal", "refusal-renewal-failure")
    confirmation_stop = kind.startswith("confirmation-") or refusal_case or short_confirmation
    decision_delivery = kind == "confirmation-stop-during-claim"
    batch_stop = kind.startswith("confirmation-batch-")
    outside_abort = kind == "confirmation-outside-abort"
    adopted_stop = kind in (
        "superseded-original-cancel",
        "superseded-fresh-cancel",
        "superseded-stop-failed",
    )
    live_stop = (
        (kind.startswith("stop") and not (stop_during_commit or final_first))
        or kind in ("ordinary-stop", "quiet-status-stop")
        or adopted_stop
        or confirmation_stop
    )
    stopping = live_stop or setup_stop or stop_during_commit or final_first
    stop_failures = {
        "stop-retry": (ConnectionResetError,),
        "stop-refused-once": (ConnectionRefusedError,),
        "stop-refused-twice": (ConnectionRefusedError, ConnectionRefusedError),
        "stop-permanent": (PermissionError,),
        "stop-revocation-failed": (TimeoutError, TimeoutError),
        "stop-timeout-once": (TimeoutError,),
        "stop-timeout-twice": (PoolTimeout, PoolTimeout),
        "stop-and-final-clear-fail": (
            ConnectionRefusedError,
            ConnectionRefusedError,
            PermissionError,
        ),
        "stop-failed-interrupt-timeout": (PermissionError,),
        "stop-failed-session-terminated": (PermissionError,),
        "superseded-stop-failed": (PermissionError,),
        "confirmation-stop-failed": (PermissionError,),
        "stream-open-stop-failed-revocation": (PermissionError,),
        "stop-and-release-pending": (
            ConnectionRefusedError,
            ConnectionRefusedError,
            PermissionError,
        ),
    }.get(kind, ())
    unsuccessful_stop = kind in (
        "stop-refused-twice",
        "stop-permanent",
        "stop-revocation-failed",
        "stop-timeout-twice",
        "stop-and-release-pending",
        "stop-and-final-clear-fail",
        "stop-failed-interrupt-timeout",
        "stop-failed-session-terminated",
        "stop-clear-hangs",
        "stop-late-successor",
        "superseded-stop-failed",
        "confirmation-stop-failed",
        "confirmation-stop-indeterminate",
    )
    superseded = kind.startswith("superseded")
    shared_owner = kind == "superseded-shared-owner"
    revocations = interrupts = 0
    order: list[str] = []
    clear_ready = asyncio.Event()
    release_clear = asyncio.Event()
    retry_ready, release_retry = asyncio.Event(), asyncio.Event()
    held_sessions: list[AsyncSession] = []
    driver_entered = asyncio.Event()
    waiting_for_revocation = asyncio.Event()
    waiting_after_cancel = asyncio.Event()
    driver_interrupt = driver._handle_interrupt_in_consume
    driver_finalize = driver._finalize_interrupted
    release_provider = asyncio.Event()
    confirmation_cancel: asyncio.Event | None = None
    confirmation_events: list[tuple[str, str]] = []
    cards: list[str] = []
    recovery_requests: list[str] = []
    recovery_request_started = asyncio.Event()
    transport_events: list[str] = []
    release_started, release_lease = asyncio.Event(), asyncio.Event()
    cleanup_waiting = asyncio.Event()
    refusal_renewing, allow_refusal, allow_persistence_exit = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    refusal_task: asyncio.Task[Any] | None = None
    renewal_task: asyncio.Task[Any] | None = None
    draining, allow_drain, rejoined = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ceiling_timer: asyncio.Timeout | None = None
    if short_confirmation:
        monkeypatch.setattr(driver, "CLEANUP_BUDGET_S", 0.125)

    async def confirm(_prompt) -> ApprovedConfirmation:
        action = next(confirmation_order)
        if action == "tool-2" and not (decision_delivery or batch_stop):
            consume_started.set()
            try:
                await release_provider.wait()
            finally:
                cards.append(action)

        async def retire() -> None:
            cards.append(action)

        return ApprovedConfirmation(answer="approved", retire_unsent=retire)

    confirmation_order = iter(("tool-1", "tool-2"))

    if batch_stop:
        send_batch = driver._send_decision_batch

        async def hold_batch(*args, **kwargs):
            consume_started.set()
            await release_provider.wait()
            return await send_batch(*args, **kwargs)

        monkeypatch.setattr(driver, "_send_decision_batch", hold_batch)

    if kind == "unwedge-stop-before-request":
        recover = driver._interrupt_and_settle

        async def hold_recovery(*args, **kwargs):
            consume_started.set()
            await release_provider.wait()
            return await recover(*args, **kwargs)

        monkeypatch.setattr(driver, "_interrupt_and_settle", hold_recovery)

    def replacement_lifecycle(event: asyncio.Event) -> RecordingLifecycle:
        nonlocal confirmation_cancel
        confirmation_cancel = event
        return lifecycle

    if adopted_stop:

        async def hold_mirror(_original: asyncio.Event, _fresh: asyncio.Event) -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(run_module, "_mirror_cancel", hold_mirror)

    async def observe_interrupt(**kwargs: Any) -> TurnState:
        order.append("driver")
        driver_entered.set()
        return await driver_interrupt(**kwargs)

    async def observe_finalize(**kwargs: Any) -> TurnState:
        order.append(kwargs["phase"])
        driver_entered.set()
        if stop_during_commit:
            persistence = persistence_module.current_persistence.get()
            assert getattr(persistence, "read_binding", None) is not None, (
                "Stop during commit must publish revocation before local finalization"
            )
            await release_provider.wait()
        return await driver_finalize(**kwargs)

    if live_stop:
        monkeypatch.setattr(driver, "_handle_interrupt_in_consume", observe_interrupt)
    if setup_stop or stop_during_commit:
        monkeypatch.setattr(driver, "_finalize_interrupted", observe_finalize)
    if kind == "quiet-status-stop" or unwedge_sent:
        get_status = MuxTurnIO.status

        async def block_quiet_status(io):
            consume_started.set()
            await release_provider.wait()
            return await get_status(io)

        monkeypatch.setattr(MuxTurnIO, "status", block_quiet_status)
    if replay_stop:
        replay = MuxTurnIO.replay

        async def hold_replay(io, **kwargs):
            consume_started.set()
            await release_provider.wait()
            return await replay(io, **kwargs)

        monkeypatch.setattr(MuxTurnIO, "replay", hold_replay)

    async def publish_replacement() -> None:
        async with committing_sessionmaker.begin() as db:
            await mark_dead(db, id=row.id)
            await create_thread_session(
                db,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="thread-1",
                account_id=account.id,
                ma_session_id="session-recovered",
                ma_agent_id=agent.id,
                channel_id="mapping-channel",
                effective_config=session_snapshot("session-recovered", "recovery-grant"),
            )

    acquire = PostgresStateStore.acquire_lease
    release = PostgresStateStore.release_lease
    replacement_lease: Lease | None = None
    blocked_on: str | None = None
    blocking: Lease | None = None
    waits: list[str] = []
    authorization: list[str] = []
    renewal_may_fail = asyncio.Event()
    renewal_case = kind.startswith("renewal-failed")

    if kind in ("stop-and-final-clear-fail", "stop-and-release-pending"):

        async def hold_release(store, lease):
            release_started.set()
            await release_lease.wait()
            await release(store, lease)

        monkeypatch.setattr(PostgresStateStore, "release_lease", hold_release)

    if release_pending or final_first or abort_stop or ceiling_stop or short_confirmation:
        wait_for = asyncio.wait_for

        async def expire_release(awaitable, timeout):
            nonlocal ceiling_timer
            if (
                short_confirmation
                and isinstance(awaitable, asyncio.Task)
                and awaitable.get_name() == "turn.read_binding_revocation"
                and timeout <= 0.125
            ):
                await clear_ready.wait()
                return await wait_for(awaitable, timeout=0)
            if ceiling_stop and timeout is not None and 34 < timeout <= 37:
                async with asyncio.timeout(None) as timer:
                    ceiling_timer = timer
                    return await awaitable
            if timeout == persistence_module._CLEANUP_TIMEOUT_S:
                cleanup_waiting.set()
                if release_pending:
                    await release_started.wait()
                    awaitable.cancel()
                    raise TimeoutError
            return await wait_for(awaitable, timeout)

        monkeypatch.setattr(asyncio, "wait_for", expire_release)

    async def publish_adoption(store: PostgresStateStore, slot: Slot) -> None:
        binding = await store.get_binding(slot)
        assert binding is not None, "preparation published the original slot"
        await publish_replacement()
        if shared_owner:
            await store.put_binding(
                binding.model_copy(
                    update={
                        "id": str(account.id),
                        "legacy_account_id": None,
                        "generation": 1,
                        "native_refs": {**binding.native_refs, "session": "session-recovered"},
                    }
                ),
                expected_generation=0,
            )
        await store.put_binding(
            binding.model_copy(
                update={
                    "generation": binding.generation + 1,
                    "native_refs": {
                        **binding.native_refs,
                        "session": session_id if shared_owner else "session-recovered",
                    },
                }
            ),
            expected_generation=binding.generation,
        )

    if superseded:

        async def supersede(store: PostgresStateStore, slot: Slot, **kwargs: Any) -> Lease:
            from mux.state.lease import LeaseBusy

            nonlocal blocking, blocked_on, replacement_lease
            binding = await store.get_binding(slot)
            assert binding is not None, "preparation published the slot"
            session = binding.native_refs["session"]
            if not waits and (
                (kind == "superseded-after-lease-queue" and session == session_id)
                or (kind == "superseded-replacement-queued" and session != session_id)
            ):
                blocking = await acquire(
                    store, slot, **{**kwargs, "holder": "another-worker", "turn_id": "ahead"}
                )
                with pytest.raises(LeaseBusy):
                    await acquire(store, slot, **kwargs)
                blocked_on = session
                raise LeaseBusy(slot.describe(), blocking.holder)
            lease = await acquire(store, slot, **kwargs)
            if session == session_id:
                await publish_adoption(store, slot)
            else:
                replacement_lease = lease
            return lease

        async def wait_on_actual_blocker(_delay: float, _cancel: asyncio.Event | None) -> None:
            assert blocking is not None and blocked_on is not None
            store = PostgresStateStore(committing_sessionmaker)
            waits.append(blocked_on)
            if blocked_on == session_id:
                original = await read_origin()
                assert original is not None and (
                    original.direct_mention_message_id,
                    original.chat_session_id,
                    original.lease_holder,
                    original.lease_fence,
                ) == ("trigger", None, None, None)
                await publish_adoption(store, blocking.slot)
            await release(store, blocking)

        monkeypatch.setattr(PostgresStateStore, "acquire_lease", supersede)
        if kind in ("superseded-after-lease-queue", "superseded-replacement-queued"):
            monkeypatch.setattr(
                persistence_module.TurnPersistence,
                "_sleep_or_cancel",
                staticmethod(wait_on_actual_blocker),
            )

    if superseded:
        from daimon.core import session_fence_retry

        lock_preparation = run_module.lock_preparation
        preparation_attempts = 0

        async def observe_preparation_lock(db: AsyncSession, **kwargs: Any) -> None:
            nonlocal preparation_attempts
            preparation_attempts += 1
            if kind == "superseded-preparation-retry" and preparation_attempts == 1:
                raise session_fence_retry.FenceUnavailable(asyncio.get_running_loop().time() + 1)
            await lock_preparation(db, **kwargs)
            authorization.append("locked")

        monkeypatch.setattr(run_module, "lock_preparation", observe_preparation_lock)
        monkeypatch.setattr(session_fence_retry.random, "uniform", lambda _low, _high: 0.0)

    if renewal_case:
        renew = PostgresStateStore.renew_lease
        renew_loop = persistence_module.TurnPersistence._renew
        background: asyncio.Task[Any] | None = None

        async def observe_renew_loop(persistence: persistence_module.TurnPersistence) -> None:
            nonlocal background
            background = asyncio.current_task()
            await renew_loop(persistence)

        async def fail_renewal(store: PostgresStateStore, lease: Lease, **kwargs: Any) -> Lease:
            if asyncio.current_task() is background:
                await renewal_may_fail.wait()
                raise StaleFence(lease.slot.describe(), lease.fence)
            return await renew(store, lease, **kwargs)

        monkeypatch.setattr(persistence_module.TurnPersistence, "_renew", observe_renew_loop)

        async def release_after_clear(store: PostgresStateStore, lease: Lease) -> None:
            visible = await read_origin()
            assert visible is not None
            assert visible.direct_mention_message_id == "trigger"
            assert visible.door_release_revision == 7
            assert (visible.chat_session_id, visible.lease_holder, visible.lease_fence) == (
                (grant, lease.holder, lease.fence)
                if kind == "renewal-failed-and-final-clear-fail"
                else (None, None, None)
            )
            await release(store, lease)

        init_persistence = persistence_module.TurnPersistence.__init__

        def init_with_immediate_renewal(self, *args: Any, **kwargs: Any) -> None:
            init_persistence(self, *args, **{**kwargs, "renew_interval_s": 0.001})

        monkeypatch.setattr(
            persistence_module.TurnPersistence, "__init__", init_with_immediate_renewal
        )
        monkeypatch.setattr(PostgresStateStore, "renew_lease", fail_renewal)
        monkeypatch.setattr(PostgresStateStore, "release_lease", release_after_clear)

    expires_while_binding = "lease-expires-during-binding" in kind
    controlled_binding = binding_clock is not None
    ordinary = kind.startswith("ordinary-")
    evidence_failure = kind == "failed-evidence-check"
    acquisition_attempts: list[Slot] = []
    acquisitions: list[Lease] = []
    releases: list[Lease] = []
    binding_pid: int | None = None
    renewal_pid: int | None = None
    displacement_done, allow_displacement = asyncio.Event(), asyncio.Event()
    renewal_sleeping, renewal_due = asyncio.Event(), asyncio.Event()
    renewal_entered, renewal_waiting, renewal_finished = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    stream_opening, allow_stream = asyncio.Event(), asyncio.Event()
    binding_visible, allow_execution = asyncio.Event(), asyncio.Event()
    renewal_errors: list[StaleFence] = []
    renewed: list[Lease] = []
    background: asyncio.Task[Any] | None = None

    if (controlled_binding or evidence_failure or stopping) and not superseded:

        async def record_acquisition(store: PostgresStateStore, slot: Slot, **kwargs: Any) -> Lease:
            acquisition_attempts.append(slot)
            acquired = await acquire(store, slot, **kwargs)
            acquisitions.append(acquired)
            return acquired

        async def record_release(store: PostgresStateStore, lease: Lease) -> None:
            releases.append(lease)
            await release(store, lease)

        monkeypatch.setattr(PostgresStateStore, "acquire_lease", record_acquisition)
        if not (release_pending or kind == "stop-and-final-clear-fail"):
            monkeypatch.setattr(PostgresStateStore, "release_lease", record_release)

    if binding_clock is not None:
        clock = binding_clock
        init_persistence = persistence_module.TurnPersistence.__init__
        renew_loop = persistence_module.TurnPersistence._renew
        sleep = asyncio.sleep
        renew_store = PostgresStateStore.renew_lease
        renew_row = mux_state.renew_lease
        execute = AsyncSession.execute

        @contextlib.asynccontextmanager
        async def observe_committed_binding(context) -> AsyncIterator[None]:
            async with context:
                bound = await read_origin()
                assert bound is not None
                assert (
                    bound.chat_session_id,
                    bound.lease_holder,
                    bound.lease_fence,
                    bound.door_release_revision,
                ) == (grant, None, None, 7)
                binding_visible.set()
                await allow_execution.wait()
                yield

        def init_with_clock(self, *args: Any, **kwargs: Any) -> None:
            if expires_while_binding:
                execution_context = kwargs["execution_context"]
                kwargs["execution_context"] = lambda lease: observe_committed_binding(
                    execution_context(lease)
                )
            init_persistence(self, *args, **{**kwargs, "now": clock.now})

        async def observe_renew_loop(persistence: persistence_module.TurnPersistence) -> None:
            nonlocal background
            background = asyncio.current_task()
            await renew_loop(persistence)

        async def control_renew_sleep(delay: float, result: Any = None) -> Any:
            if (
                asyncio.current_task() is background
                and delay == persistence_module.LEASE_RENEW_INTERVAL_S
            ):
                if not renewal_sleeping.is_set():
                    renewal_sleeping.set()
                    await renewal_due.wait()
                else:
                    await asyncio.Event().wait()
                return result
            return await sleep(delay, result)

        async def observe_renew_store(
            store: PostgresStateStore, lease: Lease, **kwargs: Any
        ) -> Lease:
            if asyncio.current_task() is not background:
                return await renew_store(store, lease, **kwargs)
            renewal_entered.set()
            try:
                result = await renew_store(store, lease, **kwargs)
                renewed.append(result)
                return result
            except StaleFence as error:
                renewal_errors.append(error)
                await binding_visible.wait()
                raise
            finally:
                renewal_finished.set()

        async def observe_renew_row(db: AsyncSession, lease: Lease, **kwargs: Any) -> Lease:
            nonlocal renewal_pid
            if asyncio.current_task() is background:
                renewal_pid = await db.scalar(select(func.pg_backend_pid()))
                renewal_waiting.set()
            return await renew_row(db, lease, **kwargs)

        async def hold_displacement(db, statement, *args, **kwargs):
            nonlocal binding_pid
            result = await execute(db, statement, *args, **kwargs)
            if (
                asyncio.current_task() is executing
                and isinstance(statement, Update)
                and statement.table.name == "turn_origins"
                and not displacement_done.is_set()
            ):
                binding_pid = await db.scalar(select(func.pg_backend_pid()))
                displacement_done.set()
                await allow_displacement.wait()
            return result

        monkeypatch.setattr(persistence_module.TurnPersistence, "__init__", init_with_clock)
        monkeypatch.setattr(persistence_module.TurnPersistence, "_renew", observe_renew_loop)
        monkeypatch.setattr(asyncio, "sleep", control_renew_sleep)
        monkeypatch.setattr(PostgresStateStore, "renew_lease", observe_renew_store)
        monkeypatch.setattr(mux_state, "renew_lease", observe_renew_row)
        monkeypatch.setattr(AsyncSession, "execute", hold_displacement)

    origin_lease_checks: list[Lease] = []
    if no_grant:
        require_lease = turn_origins.require_lease

        async def count_origin_lease_checks(db: AsyncSession, lease: Lease) -> None:
            origin_lease_checks.append(lease)
            await require_lease(db, lease)

        monkeypatch.setattr(turn_origins, "require_lease", count_origin_lease_checks)

    def check_mention_at_binding() -> bool:
        if evidence_failure:
            raise TimeoutError("evidence")
        return True

    if superseded:
        reauthorize = run_module.reauthorize

        async def restrict_adoption(deps: TurnDeps, admission: Admission) -> Admission:
            current = await reauthorize(deps, admission)
            authorization.append("authorized")
            match kind:
                case "superseded-shared-owner":
                    from daimon.core.channel_backend import channel_ref

                    revision = ConfigRevision.create(
                        channel_ref(tenant.id, "discord", "mapping-channel"),
                        0,
                        ResolvedBackend(
                            backend="anthropic",
                            profile="anthropic.managed_agents",
                            model=None,
                            thread_mode="shared",
                        ),
                    )
                    return dataclasses.replace(
                        current,
                        shared_owner=account.id,
                        backend_revision=revision,
                        backend_revision_origin="channel",
                    )
                case "superseded-shared-channel":
                    return dataclasses.replace(current, shared_channel=True)
                case "superseded-client-hold":
                    return dataclasses.replace(current, hold=TurnHold("discord", "C1", client=True))
                case _:
                    return current

        monkeypatch.setattr(run_module, "reauthorize", restrict_adoption)

    class OpenStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            consume_started.set()
            await asyncio.Event().wait()
            yield b""

    stream_closed = asyncio.Event()

    class RecoveryStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            if replay_stop:
                raise httpx.RemoteProtocolError("connection closed")
            yield b""

        async def aclose(self):
            stream_closed.set()

    if reattach_stop:
        open_stream = MuxTurnIO.open_stream

        async def hold_reattachment(io, **kwargs):
            stream = await open_stream(io, **kwargs)
            consume_started.set()
            await release_provider.wait()
            cancel.set()
            return stream

        monkeypatch.setattr(MuxTurnIO, "open_stream", hold_reattachment)

    if (
        renewal_stop
        or refusal_case
        or initial_claim
        or kind == "unwedge-stop-during-claim"
        or decision_delivery
    ):
        renew = PostgresStateStore.renew_lease

        async def hold_initial_renewal(store, lease, **kwargs):
            nonlocal refusal_task
            task = asyncio.current_task()
            task_name = task.get_name() if task is not None else ""
            if task_name == "turn.mux_lease" and (
                renewal_stop or kind == "refusal-renewal-failure"
            ):
                await (clear_ready if renewal_stop else refusal_renewing).wait()
                raise StaleFence(lease.slot.describe(), lease.fence)
            renewed_lease = await renew(store, lease, **kwargs)
            if refusal_case and task_name == "turn.refuse_blocked":
                refusal_task = task
                refusal_renewing.set()
                try:
                    await allow_refusal.wait()
                except asyncio.CancelledError:
                    if kind not in ("refusal-late-return", "refusal-deadline"):
                        raise
                    assert task is not None
                    task.uncancel()
                    await allow_refusal.wait()
            match = (task_name == "turn.send_initial" and initial_claim) or (
                task_name != "turn.send_initial"
                and (decision_delivery or unwedge_stop)
                and not consume_started.is_set()
            )
            if match:
                consume_started.set()
                await release_provider.wait()
                cancel.set()
            return renewed_lease

        monkeypatch.setattr(PostgresStateStore, "renew_lease", hold_initial_renewal)
        if renewal_stop or kind == "refusal-renewal-failure":
            sleep = asyncio.sleep

            async def renewal_due(delay, result=None):
                nonlocal renewal_task
                task = asyncio.current_task()
                if task is not None and task.get_name() == "turn.mux_lease":
                    renewal_task = task
                    await (clear_ready if renewal_stop else refusal_renewing).wait()
                    return result
                return await sleep(delay, result)

            monkeypatch.setattr(asyncio, "sleep", renewal_due)

    async def observe_binding() -> None:
        async with committing_sessionmaker() as db:
            bound = await get_active_origin(
                db,
                origin_id=origin.id,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                now=datetime.now(UTC),
            )
            assert bound is not None
            lease = await db.scalar(
                select(ThreadLease.active).where(
                    ThreadLease.tenant_id == tenant.id,
                    ThreadLease.platform == "discord",
                    ThreadLease.channel_id
                    == (
                        ""
                        if kind in ("recovery", "recovery-after-send")
                        and bound.chat_session_id == "recovery-grant"
                        else "mapping-channel"
                    ),
                    ThreadLease.thread_id == "thread-1",
                    ThreadLease.account_id == (None if shared_owner else str(account.id)),
                )
            )
        assert lease is not None, "the acquired lease is visible from another transaction"
        assert bound.direct_mention_message_id == origin.direct_mention_message_id
        assert bound.door_release_revision == 7
        assert (bound.lease_holder, bound.lease_fence) in (
            (lease["holder"], lease["fence"]),
            (None, None),
        )
        observed.append((bound.chat_session_id, bound.lease_fence))

    async def provider(request: httpx.Request) -> httpx.Response:
        nonlocal interrupts
        path = request.url.path
        if controlled_binding and path.endswith("/events/stream"):
            stream_opening.set()
            await allow_stream.wait()
            return sse_response(turn_events(agent_text="Ordinary answer.", usage_event_id=None))
        if opening_404 and path.endswith(f"/{session_id}/events/stream"):
            await observe_binding()
            if kind == "stream-404-adopted":
                await publish_replacement()
        if (replay_stop or reattach_stop) and path.endswith("/events/stream"):
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=RecoveryStream()
            )
        if kind.startswith("stream-open-stop") and path.endswith("/events/stream"):
            consume_started.set()
            await release_provider.wait()
        if (
            kind == "quiet-status-stop"
            and path.endswith("/events/stream")
            and not consume_started.is_set()
        ):
            return sse_response([])
        if (
            kind == "stop-failed-session-terminated"
            and consume_started.is_set()
            and path.endswith("/events/stream")
        ):
            return sse_response(
                [make_status_terminated(event_id="stopped").model_dump(mode="json")]
            )
        if confirmation_stop and path.endswith("/events/stream") and not consume_started.is_set():
            return sse_response(
                [
                    make_mcp_tool_use(
                        event_id=action,
                        name="create_issue",
                        mcp_server_name="example",
                        input={"title": title},
                    ).model_dump(mode="json")
                    for action, title in (("tool-1", "First"), ("tool-2", "Second"))
                ]
                + [
                    make_status_idle(
                        event_id="pause",
                        stop_reason=make_requires_action(event_ids=["tool-1", "tool-2"]),
                    ).model_dump(mode="json")
                ]
            )
        if (
            kind == "stop-failed-interrupt-timeout"
            and consume_started.is_set()
            and path.endswith("/events/stream")
        ):
            return sse_response([])
        if live_stop and path.endswith("/events/stream") and not consume_started.is_set():
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=OpenStream()
            )
        if request.method == "POST" and path.endswith("/events"):
            [first, *_] = json.loads(request.content)["events"]
            transport_events.append(first["type"])
            if first["type"] == "user.interrupt":
                if unwedge_stop:
                    recovery_requests.append(first["type"])
                    recovery_request_started.set()
                    return router.dispatch(request)
                interrupts += 1
                order.append("request")
                interrupt_started.set()
                await release_interrupt.wait()
                order.append("acknowledgment")
            elif first["type"] == "user.tool_confirmation":
                order.append("confirmation")
                confirmation_events.extend(
                    (event["tool_use_id"], event["result"])
                    for event in json.loads(request.content)["events"]
                )
            else:
                await observe_binding()
                attempts.append(path.split("/")[-2])
                if unwedge_stop:
                    return httpx.Response(
                        400,
                        json={
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "Invalid user.message event at events[0]: waiting on responses to events",
                            },
                        },
                    )
                if kind == "send-initial-stop":
                    consume_started.set()
                    await release_provider.wait()
                if path == f"/v1/sessions/{session_id}/events":
                    if kind == "provider-and-final-clear-fail":
                        return httpx.Response(
                            400,
                            json={
                                "type": "error",
                                "error": {
                                    "type": "invalid_request_error",
                                    "message": "provider refusal",
                                },
                            },
                        )
                    if kind == "resend-adopted":
                        await publish_replacement()
                    if kind == "recovery-after-send":
                        return not_found_response("session gone")
        return router.dispatch(request)

    deps = dataclasses.replace(
        deps,
        tool_safety=ToolSafetyPolicy(enabled=True) if confirmation_stop else deps.tool_safety,
        anthropic=anthropic.AsyncAnthropic(
            api_key="test",
            http_client=httpx.AsyncClient(
                transport=httpx.MockTransport(provider), base_url="https://provider.invalid"
            ),
            max_retries=0,
        ),
    )
    admission = with_invocation(
        _admission(account_id=account.id, agent=agent, env=ma_environment()),
        tenant.id,
        human=kind not in ("github_access_ready", "private_input_applied"),
        external_user_id="user-1",
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id=row.ma_session_id,
        mapping_id=row.id,
        session_account_id=account.id,
    )
    operation_scope = run_module.admitted_session_scope(
        admission, tenant_id=tenant.id, session_id=session_id
    )
    seen: list[uuid.UUID] = []
    observed: list[tuple[str | None, int | None]] = []
    recovery_case = superseded or opening_404 or kind in ("resend-adopted", "recovery-after-send")
    failed_clear = kind in (
        "final-clear-failed",
        "final-clear-hangs",
        "stop-clear-hangs",
        "confirmation-stop-indeterminate",
        "stop-and-final-clear-fail",
        "stop-and-release-pending",
        "provider-and-final-clear-fail",
        "renewal-failed-and-final-clear-fail",
    )
    cancelled_during_binding = kind.startswith("cancel-during-binding")
    clear_hangs = late_successor or kind.endswith(("-hangs", "-indeterminate"))
    clear_started = asyncio.Event()
    clear_cancelled = asyncio.Event()
    if kind == "stop-timeout-once":
        loop = asyncio.get_running_loop()
        read_clock = loop.time
        clear_clock = read_clock()

        def clock_during_revocation() -> float:
            task = asyncio.current_task(loop=loop)
            if task is not None and task.get_name() == "turn.read_binding_revocation":
                return clear_clock
            return read_clock()

        monkeypatch.setattr(loop, "time", clock_during_revocation)
    if clear_hangs or stopping:
        wait = asyncio.wait

        async def expire_cleanup(tasks, **kwargs):
            nonlocal clear_clock
            names = {task.get_name() for task in tasks if isinstance(task, asyncio.Task)}
            current = asyncio.current_task()
            if waiter_drain and names == {"turn.read_binding_watch"}:
                draining.set()
                await allow_drain.wait()
            if refusal_abort and names == {"turn.mux_pump", "turn.mux_lease"}:
                try:
                    result = await wait(tasks, **kwargs)
                except asyncio.CancelledError:
                    await allow_persistence_exit.wait()
                    raise
                await allow_persistence_exit.wait()
                return result
            if (
                kind in ("refusal-late-return", "refusal-deadline")
                and names == {"turn.refuse_blocked"}
                and "timeout" in kwargs
            ):
                assert 0 <= kwargs["timeout"] <= 3.0
                await refusal_renewing.wait()
                return set(), set(tasks)
            if (
                "turn.read_binding_revocation" in names
                and current is not None
                and current.get_name() == "turn.mux_pump"
            ):
                assert 0 <= kwargs["timeout"] <= 2.0
                if short_confirmation and kwargs["timeout"] <= 0.125:
                    await clear_ready.wait()
                    return set(), set(tasks)
                waiting_for_revocation.set()
            if kind == "stop-timeout-once" and "turn.read_binding_clear" in names:
                allowance = kwargs["timeout"]
                if allowance == 0.25:
                    return await wait(tasks)
                if not clear_cancelled.is_set():
                    assert allowance == 0.75
                    await clear_ready.wait()
                    clear_clock += 0.75
                    return set(), set(tasks)
            if (
                "turn.read_binding_revocation" in names
                and current is not None
                and getattr(current.get_coro(), "__qualname__", "")
                == "ReadBindingRevocation.join_stop"
            ):
                waiting_after_cancel.set()
            if clear_hangs and "turn.read_binding_clear" in names:
                assert (
                    sum(
                        child.get_name() == "turn.read_binding_clear"
                        for child in asyncio.all_tasks()
                    )
                    <= 1
                ), "no second clear transaction starts while the first is unwinding"
                await clear_started.wait()
                if kind == "stop-clear-hangs" and clear_cancelled.is_set():
                    assert 0 < kwargs["timeout"] <= 0.25
                return set(), tasks
            return await wait(tasks, **kwargs)

        monkeypatch.setattr(asyncio, "wait", expire_cleanup)
    cancelled_before_send = (
        kind == "pre-cancelled" or cancelled_during_binding or stop_during_commit
    )
    record_holder = (
        origin_attended
        and kind
        not in (
            "github_access_ready",
            "private_input_applied",
            "ordinary-stop",
        )
        and not ordinary
    )
    expect_initial_holder = (
        record_holder
        and caller_attended
        and not cancelled_before_send
        and kind != "nested-no-evidence"
        and not (expires_while_binding or evidence_failure or no_grant)
    )
    cancel = asyncio.Event()
    if reattach_stop:
        wait_cancel = cancel.wait

        async def hold_driver_cancel_waiter():
            task = asyncio.current_task()
            if task is not None and task.get_name() == "turn.cancel_waiter":
                await asyncio.Event().wait()
            return await wait_cancel()

        monkeypatch.setattr(cancel, "wait", hold_driver_cancel_waiter)
    if kind == "unwedge-stop-during-claim":
        wait_cancel = cancel.wait

        async def hold_recovery_cancel_waiter():
            task = asyncio.current_task()
            if task is not None and not task.get_name().startswith("turn."):
                await asyncio.Event().wait()
            return await wait_cancel()

        monkeypatch.setattr(cancel, "wait", hold_recovery_cancel_waiter)
    if kind == "pre-cancelled":
        cancel.set()
    entered, cleaning, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    executing: asyncio.Task[Any] | None = None
    original_bind = run_module.bind_origin_session
    binding_session: AsyncSession | None = None
    binding_clears: list[tuple[str, str, int]] = []

    if stop_during_commit:
        from sqlalchemy.ext.asyncio import AsyncSessionTransaction

        exit_transaction = AsyncSessionTransaction.__aexit__

        async def stop_as_commit_begins(transaction, *exc_info):
            if transaction.session is binding_session:
                cancel.set()
            return await exit_transaction(transaction, *exc_info)

        monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", stop_as_commit_begins)

    async def bind(db: AsyncSession, **kwargs: Any) -> tuple[str, str, int] | None:
        nonlocal binding_session, revocations, executing
        clearing = kwargs["chat_session_id"] is None
        if not clearing:
            executing = asyncio.current_task()
            binding_session = db
        if (cancel_during_cleanup or kind == "renewal-failed-during-cleanup") and clearing:
            cleaning.set()
            await finish.wait()
        if clearing and (expected := kwargs.get("expected_binding")) is not None:
            if stopping:
                revocations += 1
                held_sessions.append(db)
            if cancelled_during_binding:
                assert db is binding_session, "Stop clears in the binding transaction"
                binding_clears.append(expected)
            if kind == "stop-refused-once" and revocations == 1:
                clear_ready.set()
                await release_clear.wait()
                raise ConnectionRefusedError("checkout refused")
            if late_successor:
                clear_ready.set()
                clear_started.set()
                try:
                    await finish.wait()
                except asyncio.CancelledError:
                    clear_cancelled.set()
                    await finish.wait()
        stamped = await original_bind(db, **kwargs)
        if clearing:
            if stopping and expected is not None:
                order.append(f"clear-{revocations}")
                clear_ready.set()
                try:
                    if kind == "stop-timeout-once" and revocations == 1:
                        await asyncio.Event().wait()
                    elif kind == "stop-retry" and revocations == 2:
                        retry_ready.set()
                        await release_retry.wait()
                    else:
                        await release_clear.wait()
                except asyncio.CancelledError:
                    clear_cancelled.set()
                    raise
                if revocations <= len(stop_failures):
                    raise stop_failures[revocations - 1]("test database failure")
            if kind in (
                "final-clear-failed",
                "cancel-during-binding-timeout",
                "provider-and-final-clear-fail",
                "renewal-failed-and-final-clear-fail",
            ):
                raise TimeoutError("database deadline")
            if clear_hangs and not late_successor:
                try:
                    clear_started.set()
                    await finish.wait()
                except asyncio.CancelledError:
                    clear_cancelled.set()
                    if kind not in ("stop-clear-hangs", "confirmation-stop-indeterminate"):
                        raise
                    await finish.wait()
                    raise
        if cancelled_during_binding and not clearing:
            cancel.set()
        return stamped

    monkeypatch.setattr(run_module, "bind_origin_session", bind)
    async with turn_origin(
        committing_sessionmaker,
        tenant_id=tenant.id,
        account_id=account.id,
        platform="discord",
        parent_channel_id="C1",
        thread_id="thread-1",
        responder_ma_agent_id=agent.id,
        responder_name="daimon",
        role=Role.USER,
        attended=origin_attended,
        sender_foreign=False,
        shared_channel=False,
        public_thread=True,
        platform_message_id="trigger",
        direct_mention_message_id="trigger" if record_holder else None,
        mention_check=lambda: True,
    ) as origin:
        async with committing_sessionmaker.begin() as db:
            await db.execute(
                update(TurnOrigin).where(TurnOrigin.id == origin.id).values(door_release_revision=7)
            )

        async def read_origin():
            async with committing_sessionmaker() as session:
                return await get_active_origin(
                    session,
                    origin_id=origin.id,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    now=datetime.now(UTC),
                )

        async def before_send() -> None:
            bound = await read_origin()
            assert bound is not None
            assert bound.chat_session_id == (None if no_grant else grant)
            assert bound.lease_fence == (1 if expect_initial_holder else None)
            if controlled_binding or evidence_failure or no_grant:
                pair = (
                    (acquisitions[0].holder, acquisitions[0].fence)
                    if expect_initial_holder
                    else (None, None)
                )
                assert (bound.lease_holder, bound.lease_fence) == pair
            assert bound.attended is (origin_attended and caller_attended)
            if kind in ("github_access_ready", "private_input_applied"):
                assert bound.attended is True
                assert bound.human_invocation is False
            assert current_execution_origin_id.get() == origin.id
            async with committing_sessionmaker() as db:
                previous = await get_active_origin(
                    db,
                    origin_id=stale.id,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    now=datetime.now(UTC),
                )
            assert previous is not None
            assert previous.chat_session_id == (grant if no_grant else None)
            seen.append(bound.id)
            if cancel_during_cleanup or kind in (
                "renewal-failed",
                "renewal-failed-and-final-clear-fail",
            ):
                entered.set()
                await asyncio.Event().wait()

        lifecycle = RecordingLifecycle()
        invocation = run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            external_user_id="user-1",
            user_message="hello",
            lifecycle=lifecycle,
            cancel=cancel,
            reseed_user_message=_reseed,
            recovery_lifecycle=replacement_lifecycle if adopted_stop else _recovery_lifecycle,
            attended=caller_attended,
            # Continuation reasons decide the grant; their rendering context stays chat.
            direct_mention_message_id=(
                None
                if ordinary
                or kind
                in (
                    "ordinary-stop",
                    "github_access_ready",
                    "private_input_applied",
                    "nested-no-evidence",
                )
                else "trigger"
            ),
            mention_check=check_mention_at_binding,
            confirm_write=confirm if confirmation_stop else None,
            deadline=datetime.now(UTC) + timedelta(seconds=37) if ceiling_stop else None,
            now=binding_clock.now if binding_clock is not None else lambda: datetime.now(UTC),
            render_interval_s=0.001,
            before_send=None if recovery_case else before_send,
        )
        if binding_clock is not None:
            task = asyncio.create_task(invocation)
            try:
                await displacement_done.wait()
                (acquired,) = acquisitions
                assert acquired.expires_at == acquired.acquired_at + timedelta(seconds=150)
                # The pump has already yielded on database work since the renewal task was scheduled.
                assert renewal_sleeping.is_set(), "renewal starts before binding can finish"
                await renewal_sleeping.wait()
                await binding_clock.set(acquired.acquired_at + timedelta(seconds=30))
                renewal_due.set()
                await renewal_entered.wait()
                await renewal_waiting.wait()
                assert binding_pid is not None and renewal_pid is not None
                await wait_for_origin_lock(
                    committing_sessionmaker, blocker=binding_pid, waiter=renewal_pid
                )
                await binding_clock.set(
                    acquired.expires_at
                    if expires_while_binding
                    else acquired.acquired_at + timedelta(seconds=145)
                )
                allow_displacement.set()
                if expires_while_binding:
                    await binding_visible.wait()
                    await renewal_finished.wait()
                    with pytest.raises(StaleFence) as lost:
                        await task
                    assert renewal_errors == [lost.value]
                    assert renewed == []
                    assert attempts == [] and sent_batches == []
                else:
                    await renewal_finished.wait()
                    await stream_opening.wait()
                    (extension,) = renewed
                    assert (extension.holder, extension.fence) == (acquired.holder, acquired.fence)
                    await binding_clock.set(acquired.acquired_at + timedelta(seconds=151))
                    allow_stream.set()
                    outcome = await task
                    assert outcome.termination is TerminationReason.COMPLETED
                    assert attempts == [session_id]
                    assert len(lifecycle.terminal_success) == 1
                    assert [
                        block.text
                        for block in outcome.state.content
                        if isinstance(block, TextBlock)
                    ] == ["Ordinary answer."]
            finally:
                allow_displacement.set()
                renewal_due.set()
                allow_stream.set()
                binding_visible.set()
                allow_execution.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await asyncio.gather(
                    *tuple(persistence_module._PENDING_FINALIZERS),
                    *tuple(run_module._PENDING_FINALIZERS),
                    return_exceptions=True,
                )
        elif cancel_during_cleanup:
            task = asyncio.create_task(invocation)
            try:
                async with asyncio.timeout(5):
                    await entered.wait()
                    task.cancel()
                    await cleaning.wait()
                    task.cancel()
                    finish.set()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            finally:
                finish.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                # A second cancel releases the caller before persistence cleanup finishes.
                await asyncio.gather(*tuple(persistence_module._PENDING_FINALIZERS))
        elif renewal_case:
            task = asyncio.create_task(invocation)
            try:
                barrier = cleaning if kind == "renewal-failed-during-cleanup" else entered
                async with asyncio.timeout(5):
                    await barrier.wait()
                    stamped = await read_origin()
                    assert stamped is not None and stamped.chat_session_id == grant
                    assert stamped.lease_holder is not None and stamped.lease_fence == 1
                    renewal_may_fail.set()
                    if kind == "renewal-failed-during-cleanup":
                        assert executing is not None
                        while not executing.cancelling():
                            await asyncio.sleep(0)
                        finish.set()
                    with pytest.raises(StaleFence):
                        await task
            finally:
                finish.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        elif setup_stop or stop_during_commit:
            task = asyncio.create_task(invocation)
            clear = asyncio.create_task(clear_ready.wait())
            finalizing = asyncio.create_task(driver_entered.wait())
            recovery_request = asyncio.create_task(recovery_request_started.wait())
            try:
                async with asyncio.timeout(5):
                    if not stop_during_commit:
                        await consume_started.wait()
                        (lease,) = acquisitions
                        assert await committed_read_stamp(
                            committing_sessionmaker, origin_id=origin.id, grant=grant, lease=lease
                        ) == (grant, lease.holder, lease.fence)
                        if reattach_stop or kind in (
                            "send-initial-stop-during-renewal",
                            "unwedge-stop-during-claim",
                        ):
                            release_provider.set()
                        else:
                            cancel.set()
                    await asyncio.wait(
                        {task, clear, finalizing}, return_when=asyncio.FIRST_COMPLETED
                    )
                    if initial_claim:
                        assert transport_events == [], (
                            "Stop blocks a claimed initial input during renewal"
                        )
                    if unwedge_stop:
                        if kind == "unwedge-stop-during-claim":
                            await asyncio.wait(
                                {task, finalizing, recovery_request},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                        assert recovery_requests == (["user.interrupt"] if unwedge_sent else []), (
                            "Stop blocks the unsent recovery interruption"
                        )
                        release_provider.set()
                    if not stop_during_commit and not clear_ready.is_set():
                        # Wait for the clear while the turn is still active, rather than
                        # depending on which callback the loop schedules first.
                        await asyncio.wait({task, clear}, return_when=asyncio.FIRST_COMPLETED)
                    if stop_during_commit and not clear_ready.is_set():
                        await asyncio.wait({task, clear}, return_when=asyncio.FIRST_COMPLETED)
                    assert clear_ready.is_set(), (
                        "Stop starts revocation independently of driver exit"
                    )
                    release_clear.set()
                    release_provider.set()
                    outcome = await task
                assert outcome.termination is TerminationReason.INTERRUPTED
                assert outcome.state.error is not None and outcome.state.error.kind == "interrupted"
                phase = (
                    "pre-stream"
                    if stop_during_commit or unwedge_stop
                    else "stream-open"
                    if kind.startswith("stream-open-stop")
                    else "replay"
                    if replay_stop
                    else "reattach"
                    if reattach_stop
                    else "send-initial"
                )
                assert phase in order
                assert len(lifecycle.terminal_failures) == 1
                assert interrupts == 0
                if initial_claim:
                    assert transport_events == [], "the transport received no claimed input"
                    async with committing_sessionmaker() as db:
                        op = await mux_state.get_operation(
                            db, operation_scope, f"{lease.turn_id}:send:0"
                        )
                    assert op is not None and op.operation.status == "failed"
                    assert op.result["failure"] == {
                        "delivery": "rejected",
                        "retryable": False,
                        "reason": "cancelled_before_send",
                        "retry_after_s": None,
                    }
                if reattach_stop:
                    assert stream_closed.is_set()
                if unwedge_sent:
                    assert transport_events == ["user.message", "user.interrupt"]
                if kind != "send-initial-stop" and not (unwedge_stop or replay_stop):
                    assert attempts == []
            finally:
                release_provider.set()
                release_clear.set()
                for child in (task, clear, finalizing, recovery_request):
                    if not child.done():
                        child.cancel()
                await asyncio.gather(
                    task, clear, finalizing, recovery_request, return_exceptions=True
                )
        elif waiter_drain:
            shield = asyncio.shield
            original_join: asyncio.Future[Any] | None = None

            def observe_shield(awaitable):
                nonlocal original_join
                if asyncio.current_task() is executing and isinstance(awaitable, asyncio.Task):
                    if awaitable is original_join:
                        rejoined.set()
                    if (
                        getattr(awaitable.get_coro(), "__qualname__", "")
                        == "ReadBindingRevocation.finish"
                    ):
                        original_join = awaitable
                return shield(awaitable)

            monkeypatch.setattr(asyncio, "shield", observe_shield)
            task = asyncio.create_task(invocation)
            joined = asyncio.create_task(rejoined.wait())
            try:
                async with asyncio.timeout(3):
                    await draining.wait()
                    assert executing is not None
                    executing.cancel()
                    await asyncio.wait({task, joined}, return_when=asyncio.FIRST_COMPLETED)
                    assert rejoined.is_set(), (
                        "the pump still owns watcher retirement after cancellation"
                    )
                    executing.cancel()
                    cancel.set()
                    allow_drain.set()
                    await clear_ready.wait()
                    release_clear.set()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                assert revocations == 1
                return
            finally:
                allow_drain.set()
                release_clear.set()
                joined.cancel()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, joined, return_exceptions=True)
        elif final_first:
            task = asyncio.create_task(invocation)
            try:
                async with asyncio.timeout(3):
                    await clear_ready.wait()
                    cancel.set()
                    task.cancel()
                    # The outside task gets a second cancellation while release waits.
                    await cleanup_waiting.wait()
                    task.cancel()
                    release_clear.set()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                assert revocations == 1, "final clearing retains sole ownership"
                return
            finally:
                release_clear.set()
                await asyncio.gather(task, return_exceptions=True)
                await asyncio.gather(*tuple(persistence_module._PENDING_FINALIZERS))
        elif live_stop:
            task = asyncio.create_task(invocation)
            interrupt = asyncio.create_task(interrupt_started.wait())
            clear = asyncio.create_task(clear_ready.wait())
            blocked_driver = asyncio.create_task(waiting_for_revocation.wait())
            try:
                with structlog.testing.capture_logs() as logs:
                    async with asyncio.timeout(5):
                        await consume_started.wait()
                        if adopted_stop:
                            assert replacement_lease is not None
                            lease = replacement_lease
                        else:
                            (lease,) = acquisitions
                        live_grant = "recovery-grant" if adopted_stop else grant
                        initial = await read_origin()
                        assert initial is not None
                        assert initial.direct_mention_message_id == origin.direct_mention_message_id
                        assert initial.door_release_revision == 7
                        if not ordinary:
                            assert await committed_read_stamp(
                                committing_sessionmaker,
                                origin_id=origin.id,
                                grant=live_grant,
                                lease=lease,
                            ) == (live_grant, lease.holder, lease.fence)
                        if outside_abort:
                            task.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await task
                            assert confirmation_events == [] and interrupts == 0
                            assert sorted(cards) == ["tool-1", "tool-2"]
                            return
                        if decision_delivery:
                            release_provider.set()
                        elif kind == "superseded-fresh-cancel":
                            assert confirmation_cancel is not None
                            confirmation_cancel.set()
                        else:
                            cancel.set()
                        if batch_stop:
                            release_provider.set()
                        if kind == "stop-twice":
                            cancel.set()
                        if ceiling_stop or renewal_stop:
                            await clear_ready.wait()
                            if ceiling_stop:
                                assert ceiling_timer is not None
                                ceiling_timer.reschedule(asyncio.get_running_loop().time())
                            else:
                                assert renewal_task is not None
                                await asyncio.wait({renewal_task})
                            release_clear.set()
                            if ceiling_stop:
                                outcome = await task
                                assert outcome.termination is TerminationReason.CEILING
                            else:
                                with pytest.raises(StaleFence):
                                    await task
                            assert interrupts == 0
                            assert revocations == 1
                            return
                        if abort_stop:
                            await asyncio.wait(
                                {task, clear, interrupt}, return_when=asyncio.FIRST_COMPLETED
                            )
                            assert clear_ready.is_set() and not interrupt_started.is_set()
                            task.cancel()
                            if kind == "stop-second-cancel":
                                await cleanup_waiting.wait()
                                task.cancel()
                                joining = asyncio.create_task(waiting_after_cancel.wait())
                                try:
                                    await asyncio.wait(
                                        {task, joining}, return_when=asyncio.FIRST_COMPLETED
                                    )
                                    assert not task.done(), (
                                        "second cancellation cannot return while the clear is held"
                                    )
                                finally:
                                    joining.cancel()
                                    await asyncio.gather(joining, return_exceptions=True)
                            release_clear.set()
                            with pytest.raises(asyncio.CancelledError):
                                await task
                            assert interrupts == 0, (
                                "outside cancellation prevents the live provider Stop"
                            )
                            assert not clear_cancelled.is_set()
                            return
                        if kind == "quiet-status-stop":
                            await clear_ready.wait()
                            release_provider.set()
                        if not ordinary:
                            await asyncio.wait(
                                {task, blocked_driver, interrupt},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            assert (
                                waiting_for_revocation.is_set() and not interrupt_started.is_set()
                            ), "Stop settles the conditional clear before requesting interruption"
                            await clear
                            if kind == "confirmation-batch-outside-abort":
                                task.cancel()
                                release_clear.set()
                                with pytest.raises(asyncio.CancelledError):
                                    await task
                                assert sorted(cards) == ["tool-1", "tool-2"]
                                assert confirmation_events == [] and interrupts == 0
                                return
                            release_clear.set()
                        if kind == "stop-retry":
                            second = asyncio.create_task(retry_ready.wait())
                            try:
                                await asyncio.wait(
                                    {task, second, interrupt}, return_when=asyncio.FIRST_COMPLETED
                                )
                                assert retry_ready.is_set() and not interrupt_started.is_set(), (
                                    "the second transaction still owns revocation before Stop"
                                )
                            finally:
                                second.cancel()
                                await asyncio.gather(second, return_exceptions=True)
                            release_retry.set()
                        if refusal_abort:
                            await refusal_renewing.wait()
                            assert refusal_task is not None
                            if kind == "refusal-abort-during-renewal":
                                task.cancel()
                            else:
                                assert renewal_task is not None
                                await asyncio.wait({renewal_task})
                            allow_refusal.set()
                            await asyncio.wait({refusal_task})
                            assert confirmation_events == [] and interrupts == 0
                            allow_persistence_exit.set()
                            with pytest.raises(
                                asyncio.CancelledError
                                if kind == "refusal-abort-during-renewal"
                                else StaleFence
                            ):
                                await task
                            return
                        await asyncio.wait({task, interrupt}, return_when=asyncio.FIRST_COMPLETED)
                        assert interrupt_started.is_set(), "the executing turn sends Stop"
                        bound = await read_origin()
                        assert bound is not None and not task.done(), (
                            "provider acknowledgment is held"
                        )
                        assert bound.direct_mention_message_id == origin.direct_mention_message_id
                        assert bound.door_release_revision == 7
                        assert (bound.chat_session_id, bound.lease_fence) == (
                            (live_grant, None if ordinary else lease.fence)
                            if ordinary or unsuccessful_stop
                            else (None, None)
                        ), (
                            "another connection sees the settled clear before provider acknowledgment"
                        )
                        if kind == "stop" or len(held_sessions) > 1:
                            assert len({id(db) for db in held_sessions}) == len(held_sessions)
                        if kind == "refusal-deadline":
                            allow_refusal.set()
                            assert refusal_task is not None
                            await asyncio.wait({refusal_task})
                            assert confirmation_events == []
                        release_interrupt.set()
                        if kind in ("stop-and-final-clear-fail", "stop-and-release-pending"):
                            await release_started.wait()
                            async with committing_sessionmaker() as db:
                                op = await mux_state.get_operation(
                                    db, operation_scope, f"{lease.turn_id}:cancel:0"
                                )
                                assert op is not None and op.operation.status == "processed"
                                active = await db.scalar(select(ThreadLease.active))
                                assert active is not None and active["turn_id"] == lease.turn_id
                            if release_pending:
                                outcome = await task
                            release_lease.set()
                        outcome = await task
                        if kind in ("stop-and-final-clear-fail", "stop-and-release-pending"):
                            await asyncio.gather(*tuple(persistence_module._PENDING_FINALIZERS))
                            async with committing_sessionmaker() as db:
                                active = await db.scalar(select(ThreadLease.active))
                            assert active is None
                            assert (
                                await committed_read_stamp(
                                    committing_sessionmaker,
                                    origin_id=origin.id,
                                    grant=live_grant,
                                    lease=lease,
                                )
                                is None
                            ), "a released acquisition cannot confirm a surviving stamp"
                        if kind == "refusal-late-return":
                            allow_refusal.set()
                            await asyncio.gather(
                                *tuple(run_module._PENDING_FINALIZERS), return_exceptions=True
                            )
                        if late_successor:
                            store = PostgresStateStore(committing_sessionmaker)
                            next_lease = await acquire(
                                store,
                                lease.slot,
                                holder=lease.holder,
                                turn_id="successor",
                                now=datetime.now(UTC),
                                ttl=timedelta(seconds=150),
                            )
                            try:
                                assert next_lease.fence == 2
                                async with committing_sessionmaker.begin() as db:
                                    await original_bind(
                                        db,
                                        origin_id=origin.id,
                                        chat_session_id="next-grant",
                                        attended=True,
                                        human_invocation=True,
                                        direct_mention_message_id="trigger",
                                        mention_check=lambda: True,
                                        lease=next_lease,
                                    )
                                finish.set()
                                await asyncio.gather(*tuple(run_module._PENDING_FINALIZERS))
                                successor = await read_origin()
                                assert successor is not None
                                assert successor.direct_mention_message_id == "trigger"
                                assert successor.door_release_revision == 7
                                assert await committed_read_stamp(
                                    committing_sessionmaker,
                                    origin_id=origin.id,
                                    grant="next-grant",
                                    lease=next_lease,
                                ) == ("next-grant", lease.holder, 2)
                            finally:
                                await release(store, next_lease)
                            return
                assert outcome.termination is (
                    TerminationReason.INTERRUPT_TIMEOUT
                    if kind == "stop-failed-interrupt-timeout"
                    else TerminationReason.SESSION_TERMINATED
                    if kind == "stop-failed-session-terminated"
                    else TerminationReason.INTERRUPTED
                )
                assert interrupts == 1, "Stop attempts one provider interrupt"
                assert (
                    order.index("driver") < order.index("request") < order.index("acknowledgment")
                )
                if not clear_hangs:
                    assert revocations == (
                        0 if ordinary else len(stop_failures) + int(not failed_clear)
                    )
                else:
                    assert revocations == 1
                if unsuccessful_stop:
                    assert any(entry.get("phase") == "stop" for entry in logs)
                if confirmation_stop:
                    if (
                        unsuccessful_stop
                        or decision_delivery
                        or short_confirmation
                        or kind in ("refusal-late-return", "refusal-deadline")
                    ):
                        assert confirmation_events == []
                    else:
                        assert confirmation_events == [("tool-1", "deny"), ("tool-2", "deny")]
                        assert (
                            order.index("clear-1")
                            < order.index("confirmation")
                            < order.index("request")
                        )
                    assert sorted(cards) == ["tool-1", "tool-2"]
            finally:
                release_clear.set()
                release_retry.set()
                finish.set()
                release_provider.set()
                release_interrupt.set()
                release_lease.set()
                allow_refusal.set()
                allow_persistence_exit.set()
                if not task.done():
                    task.cancel()
                interrupt.cancel()
                clear.cancel()
                blocked_driver.cancel()
                await asyncio.gather(task, interrupt, clear, blocked_driver, return_exceptions=True)
                await asyncio.gather(*tuple(run_module._PENDING_FINALIZERS), return_exceptions=True)
                await asyncio.gather(*tuple(persistence_module._PENDING_FINALIZERS))
        else:
            with structlog.testing.capture_logs() as logs:
                async with asyncio.timeout(5 if clear_hangs else None):
                    outcome = await invocation
                    if clear_hangs:
                        await clear_cancelled.wait()
                        await asyncio.gather(
                            *tuple(run_module._PENDING_FINALIZERS), return_exceptions=True
                        )
            if kind == "provider-and-final-clear-fail":
                assert outcome.termination is TerminationReason.UPSTREAM
                assert outcome.state.error is not None and outcome.state.error.kind == "upstream"
                assert len(lifecycle.terminal_failures) == 1
            elif cancelled_before_send:
                assert outcome.termination is TerminationReason.INTERRUPTED
            else:
                assert outcome.state.error is None
            assert outcome.recovered is recovery_case
            if clear_hangs:
                assert any(
                    entry.get("phase") == "final" and entry.get("error") == "TimeoutError"
                    for entry in logs
                ), "a stuck clear is reported"
            if kind in (
                "final-clear-failed",
                "cancel-during-binding-timeout",
                "provider-and-final-clear-fail",
            ):
                assert any(
                    entry.get("phase") == "final" and entry.get("error") == "TimeoutError"
                    for entry in logs
                ), "a database deadline is reported separately"
        released = await read_origin()
        assert released is not None
        assert released.direct_mention_message_id == origin.direct_mention_message_id
        assert (
            released.chat_session_id,
            released.lease_holder,
            released.lease_fence,
            released.door_release_revision,
        ) == ((grant, released.lease_holder, 1, 7) if failed_clear else (None, None, None, 7))
        if failed_clear:
            assert released.lease_holder is not None
    if kind in ("stop-and-final-clear-fail", "stop-and-release-pending"):
        assert await read_origin() is None, "leaving the origin context deletes its row"
    if controlled_binding or evidence_failure or no_grant:
        async with committing_sessionmaker() as db:
            mapping = await get_thread_session_by_id(db, id=row.id)
            assert mapping is not None and mapping.status == "live"
            if controlled_binding or evidence_failure:
                (acquired,) = acquisitions
                assert acquisition_attempts == [acquired.slot]
                (released_lease,) = releases
                assert (released_lease.holder, released_lease.fence) == (
                    acquired.holder,
                    acquired.fence,
                )
                lease_row = await db.scalar(
                    select(ThreadLease).where(ThreadLease.tenant_id == tenant.id)
                )
                assert lease_row is not None and lease_row.active is None
                assert lease_row.last_fence == acquired.fence
        if evidence_failure or no_grant:
            assert outcome.termination is TerminationReason.COMPLETED
            assert attempts == [session_id]
        if no_grant:
            assert origin_lease_checks == []
    initial = (None if no_grant else grant, 1 if expect_initial_holder else None)
    if superseded:
        if kind in (
            "superseded-shared-owner",
            "superseded-shared-channel",
            "superseded-client-hold",
        ):
            assert observed == [("recovery-grant", None)]
        else:
            assert replacement_lease is not None
            assert observed == [("recovery-grant", replacement_lease.fence)]
        locked = authorization.index("locked")
        assert "authorized" in authorization[:locked], "authorization precedes the lock"
        assert "authorized" in authorization[locked + 1 :], "adoption reauthorizes under the lock"
        assert attempts == ["session-recovered"]
        if kind == "superseded-after-lease-queue":
            assert waits == [session_id]
        if kind == "superseded-replacement-queued":
            assert waits == ["session-recovered"]
        if kind == "superseded-preparation-retry":
            assert preparation_attempts == 2
    elif kind == "resend-adopted":
        assert observed == [initial, ("recovery-grant", None)]
        assert attempts == ["session-initial", "session-recovered"]
        assert [session for session, _ in sent_batches] == ["session-recovered"]
    elif opening_404 or kind == "recovery-after-send":
        assert observed == [initial, ("recovery-grant", None)]
        assert attempts == (
            [session_id, "session-recovered"]
            if kind == "recovery-after-send"
            else ["session-recovered"]
        )
    elif setup_stop:
        assert observed == (
            [(grant, 1)] if kind == "send-initial-stop" or unwedge_stop or replay_stop else []
        )
    elif cancelled_during_binding:
        assert len(binding_clears) == 1, "the stamp is cleared inside binding only"
        assert attempts == [], "Stop arrived while binding, before the provider send"
        assert not sent_batches, "Stop sends no provider input"
        async with committing_sessionmaker() as db:
            mapping = await get_thread_session_by_id(db, id=row.id)
        assert mapping is not None and mapping.status == "live", "Stop keeps the mapping live"
    elif not (
        cancelled_before_send or cancel_during_cleanup or expires_while_binding or setup_stop
    ) and kind not in ("renewal-failed", "renewal-failed-and-final-clear-fail"):
        assert observed == [initial]
    else:
        assert observed == []
    assert seen == (
        []
        if cancelled_before_send
        or recovery_case
        or expires_while_binding
        or kind.startswith("stream-open-stop")
        or reattach_stop
        else [origin.id]
    )


@pytest.mark.parametrize(("origin", "entry_point"), [("chat", "wake")])
@pytest.mark.parametrize("unconstrainable", ["with_coordinator", "with_hidden_capability"])
async def test_unattended_prepared_turn_refuses_a_coordinator_and_builtins(
    origin: Any,
    entry_point: str,
    unconstrainable: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wakes and fleet workers gate through their own entry point's capability policy.

    The gate the driver runs before the message refuses a coordinator session
    before any update; the decider always refuses built-in calls.
    """
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn import mutation_gate
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.posture import PolicyApproval
    from daimon.core.turn.unattended import session_gate
    from mux.testing.drivers.anthropic.ma_models import ma_session

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-coordinator",
        ma_session_id="sess_coordinator",
    )
    await db_session.commit()
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    from daimon.testing import ma_models

    snapshot = getattr(ma_models, unconstrainable)(ma_session(id="sess_coordinator", agent=agent))
    updates: list[object] = []
    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/sess_coordinator$",
        lambda _r, _m: httpx.Response(200, json=snapshot.model_dump(mode="json")),
    )
    router.add(
        "POST",
        r"/v1/sessions/sess_coordinator$",
        lambda r, _m: updates.append(r) or httpx.Response(500),
    )
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id, agent=agent, env=ma_environment(id="env_1", tenant_id=tenant.id)
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_coordinator",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    gates: list[object] = []
    monkeypatch.setattr(
        run_module,
        "session_gate",
        lambda *args, **kwargs: (
            gates.append(kwargs["entry_point"]) or session_gate(*args, **kwargs)
        ),
    )
    postures: list[object] = []
    refusals: list[BaseException] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        gate = mutation_gate.unattended_gate.get()
        assert gate is not None
        try:
            await gate()
        except AdmissionDenied as err:
            refusals.append(err)
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-coordinator",
        user_message="wake up",
        attended=False,
        origin=origin,
    )

    assert gates == [entry_point]
    assert [getattr(e, "reason", None) for e in refusals] == ["backend_unsupported"]
    assert updates == []
    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    bash = await posture.decide(ToolCall(tool_use_id="tu", server_name=None, tool_name="bash"))
    assert bash.allow is False


@pytest.mark.parametrize("origin", ["chat"], ids=["wake"])
@pytest.mark.parametrize(
    ("server", "enabled"),
    [("linear", False), ("daimon-mcp", True), ("daimon-mcp", False)],
    ids=["foreign-safety-off", "trusted-safety-on", "trusted-safety-off"],
)
async def test_unattended_prepared_turn_makes_every_mcp_call_pause(
    origin: Any,
    server: str,
    enabled: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wakes and fleet workers: trusted Daimon tools, and foreign ones with
    safety off, pause before running; the decider allows them as before."""
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn import mutation_gate
    from daimon.core.turn.posture import PolicyApproval
    from mux.testing.drivers.anthropic.ma_models import ma_session

    public_url = "https://daimon.example/mcp"
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-mcp",
        ma_session_id="sess_mcp",
    )
    await db_session.commit()
    url = public_url if server == "daimon-mcp" else "https://linear.example/mcp"
    agent = ma_agent(
        id="ag_1",
        tenant_id=tenant.id,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": server,
                "configs": [
                    {
                        "name": "list_agents",
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    }
                ],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
        mcp_servers=[{"type": "url", "name": server, "url": url}],
    )
    snapshot = ma_session(id="sess_mcp", agent=agent)
    updates: list[dict[str, Any]] = []

    def update(request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        updates.append(json.loads(request.content)["agent"])
        return httpx.Response(200, json=snapshot.model_dump(mode="json"))

    router = MARouter()
    router.add(
        "GET",
        r"/v1/sessions/sess_mcp$",
        lambda _r, _m: httpx.Response(200, json=snapshot.model_dump(mode="json")),
    )
    router.add("POST", r"/v1/sessions/sess_mcp$", update)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=enabled),
        public_url=public_url,
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id, agent=agent, env=ma_environment(id="env_1", tenant_id=tenant.id)
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_mcp",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    postures: list[object] = []

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        postures.append(kwargs["tool_confirmation"])
        gate = mutation_gate.unattended_gate.get()
        assert gate is not None
        await gate()
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-mcp",
        user_message="wake up",
        attended=False,
        origin=origin,
    )

    [sent] = updates
    [toolset] = sent["tools"]
    assert toolset["default_config"]["permission_policy"] == {"type": "always_ask"}
    assert all(c["permission_policy"] == {"type": "always_ask"} for c in toolset["configs"])
    (posture,) = postures
    assert isinstance(posture, PolicyApproval)
    decision = await posture.decide(
        ToolCall(tool_use_id="tu", server_name=server, tool_name="list_agents")
    )
    assert decision.allow


async def test_a_card_posted_inside_the_turn_never_shows_a_time_past_its_deadline(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ROOT 2: run_prepared_turn sets the turn's deadline; a 24h card asked for inside
    the turn expires 5 s before it, and nothing is set once the turn has ended."""
    from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.approvals import CARD_TURN_MARGIN
    from daimon.core.turn.ceiling import current_turn_deadline
    from daimon.core.turn.posture import PolicyApproval

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-card-deadline",
        ma_session_id="sess_card_deadline",
    )
    await db_session.commit()
    router = _router(session_bodies=[], dead_session_ids=set())
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        tool_safety=ToolSafetyPolicy(enabled=True, confirmation_timeout_s=86_400),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(
            account_id=account.id,
            agent=ma_agent(id="ag_1", tenant_id=tenant.id),
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_card_deadline",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    prompts: list[ConfirmationPrompt] = []
    deadlines: list[object] = []

    async def card(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        prompts.append(prompt)
        return "approved"

    async def _fake_run_turn(**kwargs: object) -> TurnState:
        posture = kwargs["tool_confirmation"]
        assert isinstance(posture, PolicyApproval)
        deadlines.append(current_turn_deadline.get())
        # The model asks for a gated write mid-turn.
        await posture.decide(
            ToolCall(tool_use_id="tu", server_name="linear", tool_name="create_issue")
        )
        return TurnState()

    monkeypatch.setattr("daimon.core.turn.run.run_turn", _fake_run_turn)
    deadline = datetime.now(UTC) + timedelta(minutes=30)
    await run_prepared(
        deps,
        prepared,
        tenant_id=tenant.id,
        thread_id="thread-card-deadline",
        confirm_write=card,
        deadline=deadline,
    )
    assert deadlines == [deadline]
    (prompt,) = prompts
    # A 24h policy, but the card shows (and keeps) the turn's end, less the margin.
    assert prompt.expires_at <= deadline - CARD_TURN_MARGIN
    assert prompt.expires_at > deadline - CARD_TURN_MARGIN - timedelta(seconds=5)
    assert current_turn_deadline.get() is None


@pytest.mark.parametrize("waiter_end", ["free", "acquire", "stop", "cancel"])
async def test_queued_attended_turn_cannot_borrow_or_revoke_unattended_holders_grant(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    waiter_end: str,
) -> None:
    """Two real mux executions share a Postgres slot and a signed session grant."""
    from daimon.core.session_snapshot import (
        fingerprint_identity,
        fingerprint_mutable,
        snapshot_from_created_session,
    )
    from daimon.core.stores import mux_state
    from daimon.core.stores.domain import Role
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.core.stores.turn_origins import get_active_origin, get_session_origin
    from daimon.core.turn_origin import current_execution_origin_id, turn_origin
    from mux.state.lease import LeaseBusy
    from mux.testing.drivers.anthropic.ma_models import ma_session

    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db_session:
        tenant = await make_tenant(db_session)
        account = await make_account(db_session, tenant=tenant)
        grant = str(uuid.uuid4())
        row = await make_thread_session(
            db_session,
            tenant=tenant,
            account=account,
            platform="discord",
            thread_id="thread-1",
            ma_session_id="sess_1",
        )
        agent = ma_agent(id="ag_1", tenant_id=tenant.id)
        snapshot = snapshot_from_created_session(
            ma_session(id="sess_1", agent=agent, metadata={"daimon_chat_session_id": grant}),
            env_sha256=None,
            env_file_id=None,
            repo_token_issued_at=None,
            vault_id="vlt_own",
            sent_skills=(),
        )
        await record_snapshot(
            db_session,
            id=row.id,
            snapshot=snapshot,
            identity_fingerprint=fingerprint_identity(snapshot),
            mutable_fingerprint=fingerprint_mutable(snapshot),
        )
    sent: list[tuple[str, list[dict[str, object]]]] = []
    router = _router(session_bodies=[], dead_session_ids=set(), sent_batches=sent)
    router.add(
        "GET",
        r"/v1/sessions/sess_1",
        lambda _r, _m: httpx.Response(
            200, json=ma_session(id="sess_1", agent=agent).model_dump(mode="json")
        ),
    )
    deps = _deps(sessionmaker=sessions, router=router)
    admission = _admission(account_id=account.id, agent=agent, env=ma_environment())
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id=row.ma_session_id,
        mapping_id=row.id,
        session_account_id=account.id,
    )
    running = {name: asyncio.Event() for name in ("holder", "waiter")}
    finish = {name: asyncio.Event() for name in running}
    ids: dict[str, uuid.UUID] = {}
    queued = asyncio.Event()
    stop = asyncio.Event()
    real_acquire = mux_state.PostgresStateStore.acquire_lease
    real_release = mux_state.PostgresStateStore.release_lease
    released: list[uuid.UUID] = []
    leases = {}

    async def observe_acquire(self: Any, slot: Any, **kwargs: Any) -> Any:
        assert current_execution_origin_id.get() is None
        try:
            lease = await real_acquire(self, slot, **kwargs)
            leases[lease.turn_id.rsplit(":", 1)[-1]] = lease
            return lease
        except LeaseBusy:
            queued.set()
            raise

    async def observe_release(self: Any, lease: Any) -> None:
        # Revocation must precede release, not happen later in the outer shell.
        assert current_execution_origin_id.get() is None
        name = "holder" if lease.turn_id.endswith(":holder") else "waiter"
        async with sessions() as db:
            origin = await get_active_origin(
                db,
                origin_id=ids[name],
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                now=datetime.now(UTC),
            )
        assert origin is not None
        assert (origin.chat_session_id, origin.lease_holder, origin.lease_fence) == (
            None,
            None,
            None,
        )
        assert origin.direct_mention_message_id == ("waiter-message" if name == "waiter" else None)
        released.append(origin.id)
        await real_release(self, lease)

    monkeypatch.setattr(mux_state.PostgresStateStore, "acquire_lease", observe_acquire)
    monkeypatch.setattr(mux_state.PostgresStateStore, "release_lease", observe_release)

    async def assert_grant(name: str) -> None:
        async with sessions() as db:
            active = await get_session_origin(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                chat_session_id=grant,
                now=datetime.now(UTC),
            )
            own = await get_active_origin(
                db,
                origin_id=ids[name],
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                now=datetime.now(UTC),
            )
            if name == "holder" and "waiter" in ids:
                waiter = await get_active_origin(
                    db,
                    origin_id=ids["waiter"],
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    now=datetime.now(UTC),
                )
                if waiter is not None:
                    assert (
                        waiter.direct_mention_message_id,
                        waiter.chat_session_id,
                        waiter.lease_holder,
                        waiter.lease_fence,
                    ) == ("waiter-message", None, None, None)
        assert own is not None and own.chat_session_id == grant
        assert active is not None and active.id == ids[name]
        assert active.attended is (name == "waiter")
        if name == "waiter":
            assert (own.direct_mention_message_id, own.lease_holder, own.lease_fence) == (
                "waiter-message",
                leases[name].holder,
                leases[name].fence,
            )

    async def run(name: str) -> RunOutcome:
        async with turn_origin(
            sessions,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            parent_channel_id="C1",
            thread_id="thread-1",
            responder_ma_agent_id=agent.id,
            responder_name="daimon",
            role=Role.USER,
            attended=name == "waiter",
            sender_foreign=False,
            shared_channel=False,
            public_thread=True,
            platform_message_id="waiter-message" if name == "waiter" else None,
            direct_mention_message_id="waiter-message" if name == "waiter" else None,
            mention_check=lambda: True,
        ) as origin:
            ids[name] = origin.id

            async def before_send() -> None:
                assert current_execution_origin_id.get() == ids[name]
                await assert_grant(name)
                running[name].set()
                await finish[name].wait()

            admitted = with_invocation(
                prepared.admission, tenant.id, human=name == "waiter", external_user_id="user-1"
            )
            return await run_prepared(
                deps,
                dataclasses.replace(prepared, admission=admitted),
                tenant_id=tenant.id,
                thread_id="thread-1",
                user_message=name,
                cancel=stop if name == "waiter" else asyncio.Event(),
                attended=name == "waiter",
                origin="chat",
                operation_key=name,
                direct_mention_message_id=origin.direct_mention_message_id,
                mention_check=lambda: True,
                before_send=before_send,
            )

    if waiter_end == "free":
        finish["waiter"].set()
        assert (await run("waiter")).state.error is None
        assert released == [ids["waiter"]]
        return

    tasks = [asyncio.create_task(run("holder"))]
    try:
        await asyncio.wait_for(running["holder"].wait(), timeout=30)
        tasks.append(asyncio.create_task(run("waiter")))
        await asyncio.wait_for(queued.wait(), timeout=30)
        assert not running["waiter"].is_set()
        await assert_grant("holder")
        assert sent == [], "neither blocked pump has sent input"
        if waiter_end == "acquire":
            finish["holder"].set()
            assert (await asyncio.wait_for(tasks[0], timeout=30)).state.error is None
            await asyncio.wait_for(running["waiter"].wait(), timeout=30)
            await assert_grant("waiter")
            assert released == [ids["holder"]]
            finish["waiter"].set()
            assert (await asyncio.wait_for(tasks[1], timeout=30)).state.error is None
            assert released == [ids["holder"], ids["waiter"]]
            assert len(sent) == 2
        else:
            if waiter_end == "stop":
                stop.set()
                outcome = await asyncio.wait_for(tasks[1], timeout=30)
                assert outcome.state.termination == TerminationReason.INTERRUPTED
            else:
                tasks[1].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[1]
            assert not running["waiter"].is_set()
            assert released == [], "a waiter never releases the holder's lease"
            await assert_grant("holder")
            assert sent == []
            finish["holder"].set()
            assert (await asyncio.wait_for(tasks[0], timeout=30)).state.error is None
            assert released == [ids["holder"]]
            assert len(sent) == 1
        async with sessions() as db:
            assert (
                await get_session_origin(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    platform="discord",
                    chat_session_id=grant,
                    now=datetime.now(UTC),
                )
                is None
            )
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_job_completion_wake_only_reads_job_and_restores_parent_tools(
    db_session,
    db_session_factory,
    platform,
):
    from daimon.core.stores.task_continuations import record_continuation
    from mux.testing.drivers.anthropic.ma_models import ma_session

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    agent = ma_agent(
        id="agent_job_parent",
        tools=[
            {"type": "agent_toolset_20260401", "default_config": allow, "configs": []},
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": allow,
                "configs": [{"name": "start_long_job", **allow}],
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "linear",
                "default_config": allow,
                "configs": [],
            },
        ],
        mcp_servers=[
            {"type": "url", "name": "daimon-mcp", "url": "https://daimon.example/mcp"},
            {"type": "url", "name": "linear", "url": "https://linear.example/mcp"},
        ],
    )
    snapshot = ma_session(id="ses_job_parent", agent=agent)
    state = snapshot.model_dump(mode="json")
    original_tools, original_servers = (
        list(state["agent"]["tools"]),
        list(state["agent"]["mcp_servers"]),
    )
    mapping = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform=platform,
        thread_id="job-thread",
        ma_session_id=snapshot.id,
    )
    wake = await record_continuation(
        db_session,
        tenant_id=tenant.id,
        platform=platform,
        parent_channel_id="channel",
        thread_id="job-thread",
        requester_account_id=account.id,
        requester_external_user_id="owner",
        target_ma_agent_id=agent.id,
        target_name=agent.name,
        reason="job_finished",
        idempotency_key=uuid.uuid4(),
        requested_work="Read the completed job",
        attended=False,
        available_at=datetime.now(UTC),
    )
    await db_session.commit()
    at_send = []
    router = MARouter()
    router.add(
        "GET", r"/v1/sessions/ses_job_parent$", lambda _r, _m: httpx.Response(200, json=state)
    )
    idle = make_status_idle(event_id="job_wake_done").model_dump(mode="json")
    router.add(
        "GET", r"/v1/sessions/ses_job_parent/events/stream$", lambda _r, _m: sse_response([idle])
    )
    router.add("GET", r"/v1/sessions/ses_job_parent/events$", lambda _r, _m: list_response([idle]))

    def update(request, _match):
        state["agent"].update(json.loads(request.content)["agent"])
        return httpx.Response(200, json=state)

    def send(request, _match):
        at_send.append(json.loads(json.dumps(state["agent"])))
        return send_events_response()

    router.add("POST", r"/v1/sessions/ses_job_parent$", update)
    router.add("POST", r"/v1/sessions/ses_job_parent/events$", send)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router),
        public_url="https://daimon.example/mcp",
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=_admission(account_id=account.id, agent=agent, env=ma_environment()),
        tenant_id=tenant.id,
        external_user_id="owner",
        ma_session_id=snapshot.id,
        mapping_id=mapping.id,
        session_account_id=account.id,
    )
    try:
        result = await run_prepared(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform=platform,
            thread_id="job-thread",
            external_user_id="owner",
            user_message="Read and report",
            attended=False,
            job_row=wake,
            render_interval_s=2.0,
        )
        assert result.state.error is None
        [sent] = at_send
        assert [server["name"] for server in sent["mcp_servers"]] == ["daimon-mcp"]
        [builtin] = [t for t in sent["tools"] if t["type"] == "agent_toolset_20260401"]
        assert not builtin["default_config"]["enabled"]
        [mcp] = [t for t in sent["tools"] if t["type"] == "mcp_toolset"]
        assert [c["name"] for c in mcp["configs"] if c["enabled"]] == ["get_long_job"]
        assert state["agent"]["tools"] == original_tools
        assert state["agent"]["mcp_servers"] == original_servers
    finally:
        await deps.anthropic.close()


async def test_attended_accepted_post_with_lost_ack_is_replayed_without_resend(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An ordinary attended legacy turn has no durable send claim to disable retries."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=account,
        platform="discord",
        thread_id="thread-1",
        ma_session_id="sess_1",
    )
    await db_session.commit()
    from .conftest import make_agent_message

    answer = make_agent_message(event_id="accepted_answer", text="Accepted exactly once")
    done = make_status_idle(event_id="accepted_done")
    router = _router(
        session_bodies=[],
        dead_session_ids=set(),
        events_by_session={
            "sess_1": [answer.model_dump(mode="json"), done.model_dump(mode="json")]
        },
    )
    accepted_posts: list[httpx.Request] = []

    def accept_then_lose_ack(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/sessions/sess_1/events":
            accepted_posts.append(request)
            raise httpx.ReadTimeout(
                "provider accepted input; acknowledgement lost", request=request
            )
        return router.dispatch(request)

    client = build_fake_anthropic(accept_then_lose_ack).with_options(max_retries=8)
    deps = dataclasses.replace(
        _deps(sessionmaker=db_session_factory, router=router), anthropic=client
    )
    admission = _admission(
        account_id=account.id,
        agent=ma_agent(id="ag_1", tenant_id=tenant.id),
        env=ma_environment(id="env_1", tenant_id=tenant.id),
    )
    prepared = _prepared_turn(
        deps=deps,
        admission=admission,
        tenant_id=tenant.id,
        external_user_id="user-1",
        ma_session_id="sess_1",
        mapping_id=row.id,
        session_account_id=account.id,
    )
    outcome = await run_prepared(deps, prepared, tenant_id=tenant.id, thread_id="thread-1")
    assert len(accepted_posts) == 1, "lost acknowledgement must never repeat the accepted POST"
    assert accepted_posts[0].extensions["timeout"]["read"] == 600.0
    assert client.max_retries == 8, "turn mutation policy must not change the shared client"
    assert not outcome.recovered and outcome.state.error is None
    assert outcome.state.content == [TextBlock(kind="text", text="Accepted exactly once")]


@pytest.mark.parametrize("relay", [False, True])
async def test_a_handoff_summary_is_seeded_into_a_non_relay_turn_and_dropped_for_a_relay_one(
    relay: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The stored summary reaches the destination's first turn; a relay turn gets none."""
    from types import SimpleNamespace

    from daimon.core.stores.thread_agent_bindings import (
        create_binding,
        set_handoff_summary,
        take_handoff_summary,
    )
    from daimon.testing.factories import make_account, make_tenant

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    async with db_session_factory.begin() as db:
        await create_binding(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="c1",
            thread_id="t1",
            responder_ma_agent_id="ag_dest",
            responder_name="dest",
            kind="handoff",
        )
        await set_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="c1",
            thread_id="t1",
            responder_ma_agent_id="ag_dest",
            account_id=account.id,
            from_name="old",
            summary="the secret plan",
        )
    prepared = SimpleNamespace(
        admission=SimpleNamespace(
            origin_channel_id="c1",
            agent=SimpleNamespace(id="ag_dest"),
            account_id=account.id,
            relay_scoped=relay,
        )
    )
    deps = SimpleNamespace(sessionmaker=db_session_factory)

    message, seeded = await run_module._with_handoff_summary(  # pyright: ignore[reportPrivateUsage]
        deps,  # pyright: ignore[reportArgumentType]
        prepared,  # pyright: ignore[reportArgumentType]
        tenant_id=tenant.id,
        platform="discord",
        thread_id="t1",
        user_message="hello",
    )

    if relay:
        assert message == "hello" and seeded is None
        async with db_session_factory() as db:
            kept = await take_handoff_summary(
                db,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="c1",
                thread_id="t1",
                responder_ma_agent_id="ag_dest",
                account_id=account.id,
            )
        assert kept is None, "dropped, not kept"
    else:
        assert seeded is not None and "the secret plan" in message
