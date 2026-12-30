"""One-shot timers on the wake queue, against real Postgres.

Exit check for FEAT-084: a timer fires once, at its time, and a cancelled
timer never fires.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from daimon.core.channel_backend import set_channel_backend
from daimon.core.continuity import timers as timers_module
from daimon.core.continuity.continuation import (
    ContinuationRequest,
    HumanMessage,
    RecentMessages,
    decide_continuation,
)
from daimon.core.continuity.messages import render_timer_seed
from daimon.core.continuity.timers import (
    MAX_PENDING_TIMERS,
    TimerError,
    cancel_timer,
    list_timers,
    parse_fire_at,
    schedule_timer,
)
from daimon.core.continuity.wakes import (
    claim_wake,
    list_due_wake_threads,
    settle_wake,
    start_wake,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_models import put_thread_consent, set_thread_model
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef, Provider
from mux.profiles import backend_profile
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

_NOW = datetime(2026, 9, 28, 12, 0, tzinfo=UTC)


async def _schedule(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    account_id: uuid.UUID,
    fire_at: datetime,
    note: str = "check whether the nightly build went green",
    thread_id: str = "thread-1",
) -> uuid.UUID:
    return await schedule_timer(
        sessionmaker,
        tenant_id=tenant_id,
        platform="discord",
        parent_channel_id="channel-1",
        thread_id=thread_id,
        requester_account_id=account_id,
        requester_external_user_id="discord-user-1",
        target_ma_agent_id="agent_stats",
        target_name="stats-bot",
        note=note,
        fire_at=fire_at,
    )


async def _tenant(sessionmaker: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with sessionmaker.begin() as session:
        return (await make_tenant(session)).id


async def _agent_on(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID, backend: Provider
) -> None:
    await agent_backends.put_revision(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        local=1,
        backend=backend,
        model=None if backend == "anthropic" else "m",
        digest="d",
        previous_local=None,
        agent_name="stats-bot",
        preview_digest="d",
    )


async def _pick_in(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    conversation: str,
    backend: Provider,
) -> None:
    await set_thread_model(
        session,
        tenant_id=tenant_id,
        platform="discord",
        thread_id=conversation,
        model="m",
        provider=backend,
        agent_id=agent_id,
    )
    await put_thread_consent(
        session,
        platform="discord",
        thread_id=conversation,
        revision=AgentBackendRevision(
            tenant_id=tenant_id,
            agent_id=agent_id,
            local=1,
            backend=backend,
            model="m",
            agent_name="stats-bot",
            preview_digest="p",
            digest="d",
            previous_local=None,
            created_at=_NOW,
        ),
    )


@pytest.mark.parametrize(
    ("agent", "channel", "thread", "refused"),
    [
        (None, None, None, False),
        ("anthropic", None, None, False),
        ("gemini", None, None, False),
        ("selfhosted", None, None, False),
        ("openai", None, None, True),
        ("anthropic", None, "openai", True),
        ("openai", None, "anthropic", False),
        ("anthropic", "openai", None, True),
        ("openai", "gemini", None, False),
    ],
)
async def test_a_timer_is_refused_where_its_turn_could_never_run(
    db_session_factory: async_sessionmaker[AsyncSession],
    agent: Provider | None,
    channel: Provider | None,
    thread: Provider | None,
    refused: bool,
) -> None:
    """The provider that decides is the one the timer's turn would run on: the channel's own,
    else the conversation's pick, else the agent's. Only OpenAI can't run it."""
    tenant_id = await _tenant(db_session_factory)
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_stats")
    async with db_session_factory.begin() as session:
        if agent is not None:
            await _agent_on(session, tenant_id, agent_id, agent)
        if channel is not None:
            await set_channel_backend(
                session,
                ChannelRef(tenant_id=str(tenant_id), platform="discord", channel_id="channel-1"),
                BackendConfig(backend=channel, model="m", profile=backend_profile(channel)),
            )
        if thread is not None:
            await _pick_in(session, tenant_id, agent_id, "thread-1", thread)
    account_id = uuid.uuid4()
    expected = (
        pytest.raises(TimerError, match="runs on OpenAI.*Nothing was saved.*another provider")
        if refused
        else contextlib.nullcontext()
    )
    with expected:
        await _schedule(
            db_session_factory, tenant_id, account_id=account_id, fire_at=_NOW + timedelta(hours=2)
        )
    pending = await list_timers(db_session_factory, tenant_id=tenant_id, account_id=account_id)
    assert len(pending) == (0 if refused else 1), pending


@pytest.mark.parametrize(
    ("agent", "picked", "refused"), [("openai", "anthropic", True), ("anthropic", "openai", False)]
)
async def test_in_a_private_chat_the_agents_own_provider_decides(
    db_session_factory: async_sessionmaker[AsyncSession],
    agent: Provider,
    picked: Provider,
    refused: bool,
) -> None:
    """A Discord private chat's timer fires in a new scope, where the chat's pick does not reach."""
    tenant_id = await _tenant(db_session_factory)
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_stats")
    chat = "dm:0b7e"
    async with db_session_factory.begin() as session:
        await _agent_on(session, tenant_id, agent_id, agent)
        await _pick_in(session, tenant_id, agent_id, chat, picked)
    expected = (
        pytest.raises(TimerError, match="This agent runs on OpenAI.*private chat.*Nothing was")
        if refused
        else contextlib.nullcontext()
    )
    account_id = uuid.uuid4()
    with expected as refusal:
        await _schedule(
            db_session_factory,
            tenant_id,
            account_id=account_id,
            fire_at=_NOW + timedelta(hours=2),
            thread_id=chat,
        )
    assert refusal is None or "pick a model" not in str(refusal.value), "a pick would not help"
    pending = await list_timers(db_session_factory, tenant_id=tenant_id, account_id=account_id)
    assert len(pending) == (0 if refused else 1), pending


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("tomorrow at nine", "not an ISO 8601"),
        ("2026-09-28T15:00:00", "needs a UTC offset"),
        ("2026-09-28T12:00:30+00:00", "at least one minute"),
        ("2027-09-28T12:00:00+00:00", "within 90 days"),
    ],
)
def test_parse_fire_at_refuses_what_it_cannot_schedule(value: str, message: str) -> None:
    with pytest.raises(TimerError, match=message):
        parse_fire_at(value, now=_NOW)


def test_parse_fire_at_normalises_the_offset_to_utc() -> None:
    assert parse_fire_at("2026-09-28T16:00:00+02:00", now=_NOW) == _NOW + timedelta(hours=2)


async def test_a_timer_fires_once_at_its_time(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    fire_at = _NOW + timedelta(hours=2)
    timer_id = await _schedule(
        db_session_factory, tenant_id, account_id=uuid.uuid4(), fire_at=fire_at
    )

    early = fire_at - timedelta(seconds=1)
    assert await list_due_wake_threads(db_session_factory, platform="discord", now=early) == []
    assert await claim_wake(db_session_factory, idempotency_key=timer_id, now=early) is None

    claims = [
        await claim_wake(db_session_factory, idempotency_key=timer_id, now=fire_at)
        for _ in range(3)
    ]
    assert sum(claim is not None for claim in claims) == 1, (
        "a timer fires exactly once (the cross-connection race is in test_wakes)"
    )
    winner = next(claim for claim in claims if claim is not None)
    assert await start_wake(db_session_factory, winner, now=fire_at)
    assert await settle_wake(db_session_factory, winner, status="delivered", now=fire_at)
    later = fire_at + timedelta(days=1)
    assert await claim_wake(db_session_factory, idempotency_key=timer_id, now=later) is None
    assert await list_due_wake_threads(db_session_factory, platform="discord", now=later) == []


async def test_a_cancelled_timer_never_fires(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    owner, stranger = uuid.uuid4(), uuid.uuid4()
    fire_at = _NOW + timedelta(hours=2)
    timer_id = await _schedule(db_session_factory, tenant_id, account_id=owner, fire_at=fire_at)

    assert not await cancel_timer(
        db_session_factory,
        tenant_id=tenant_id,
        timer_id=timer_id,
        account_id=stranger,
        is_admin=False,
    ), "only the person who set it (or an admin) may cancel it"
    assert await cancel_timer(
        db_session_factory, tenant_id=tenant_id, timer_id=timer_id, account_id=owner, is_admin=False
    )
    assert not await cancel_timer(
        db_session_factory, tenant_id=tenant_id, timer_id=timer_id, account_id=owner, is_admin=False
    ), "cancelling twice reports nothing to cancel"

    assert await claim_wake(db_session_factory, idempotency_key=timer_id, now=fire_at) is None
    assert await list_due_wake_threads(db_session_factory, platform="discord", now=fire_at) == []
    assert await list_timers(db_session_factory, tenant_id=tenant_id, account_id=owner) == []


async def test_a_fired_timer_can_no_longer_be_cancelled(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    owner = uuid.uuid4()
    fire_at = _NOW + timedelta(hours=2)
    timer_id = await _schedule(db_session_factory, tenant_id, account_id=owner, fire_at=fire_at)
    assert await claim_wake(db_session_factory, idempotency_key=timer_id, now=fire_at)

    assert not await cancel_timer(
        db_session_factory, tenant_id=tenant_id, timer_id=timer_id, account_id=owner, is_admin=True
    )


async def test_list_timers_is_the_callers_pending_timers_soonest_first(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    owner = uuid.uuid4()
    later = await _schedule(
        db_session_factory, tenant_id, account_id=owner, fire_at=_NOW + timedelta(hours=5)
    )
    sooner = await _schedule(
        db_session_factory, tenant_id, account_id=owner, fire_at=_NOW + timedelta(hours=1)
    )
    await _schedule(
        db_session_factory, tenant_id, account_id=uuid.uuid4(), fire_at=_NOW + timedelta(hours=1)
    )

    rows = await list_timers(db_session_factory, tenant_id=tenant_id, account_id=owner)
    assert [row.idempotency_key for row in rows] == [sooner, later]


async def test_pending_timers_per_person_are_capped(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _tenant(db_session_factory)
    owner = uuid.uuid4()
    for _ in range(MAX_PENDING_TIMERS):
        await _schedule(
            db_session_factory, tenant_id, account_id=owner, fire_at=_NOW + timedelta(hours=1)
        )

    with pytest.raises(TimerError, match="already has"):
        await _schedule(
            db_session_factory, tenant_id, account_id=owner, fire_at=_NOW + timedelta(hours=1)
        )


async def test_a_fired_timer_dispatches_its_note_even_after_newer_messages(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Unlike a handoff, a timer is not superseded by the person talking since it was set."""
    tenant_id = await _tenant(db_session_factory)
    fire_at = _NOW + timedelta(hours=2)
    timer_id = await _schedule(
        db_session_factory, tenant_id, account_id=uuid.uuid4(), fire_at=fire_at
    )
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=timer_id)
    assert row is not None
    agent = ma_agent(id="agent_stats", name="stats-bot", tenant_id=tenant_id)
    anthropic = build_stub_anthropic(
        lambda _request: httpx.Response(200, json=agent.model_dump(mode="json"))
    )
    request = ContinuationRequest(
        tenant_id=tenant_id,
        platform="discord",
        parent_channel_id=row.parent_channel_id,
        thread_id=row.thread_id,
        requester_account_id=row.requester_account_id,
        requester_external_user_id=row.requester_external_user_id,
        target_ma_agent_id=row.target_ma_agent_id,
        target_name=row.target_name,
        requested_work=row.requested_work,
        reason="timer",
        idempotency_key=timer_id,
    )

    decision = await decide_continuation(
        db_session_factory,
        anthropic,
        request=request,
        now=fire_at,
        recent_messages=RecentMessages(
            (HumanMessage(row.requester_external_user_id, fire_at - timedelta(minutes=5)),)
        ),
        active_turn=False,
    )

    assert decision.action == "dispatch"
    assert decision.seed_user_message == render_timer_seed(
        "check whether the nightly build went green", set_at=row.created_at
    )


async def test_two_concurrent_creators_cannot_pass_the_cap_together(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At 24 pending, two creators racing on separate connections leave exactly 25.

    Separate engines stand in for two MCP processes; default schema with a
    fresh tenant, so parallel workers cannot collide. Each creator is held
    after its count until the other has counted too (or 1 s passes), which
    is the interleaving that let both insert before the per-person lock: with
    the lock the second cannot count until the first commits.
    """
    real_count = timers_module.count_pending_timer_rows
    counted = 0
    both_counted = asyncio.Event()

    async def _count_then_wait(*args: object, **kwargs: object) -> int:
        nonlocal counted
        result = await real_count(*args, **kwargs)  # pyright: ignore[reportArgumentType]
        counted += 1
        if counted == 2:
            both_counted.set()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(both_counted.wait(), timeout=1.0)
        return result

    dsn = os.environ.get("DAIMON_DATABASE__TEST_URL")
    if not dsn:
        pytest.skip("DAIMON_DATABASE__TEST_URL must be set for the multi-engine test")
    engine_a, engine_b = create_async_engine(dsn), create_async_engine(dsn)
    factory_a = async_sessionmaker(engine_a, expire_on_commit=False)
    factory_b = async_sessionmaker(engine_b, expire_on_commit=False)
    try:
        tenant_id = await _tenant(factory_a)
        owner = uuid.uuid4()
        fire_at = datetime.now(UTC) + timedelta(hours=1)
        for _ in range(MAX_PENDING_TIMERS - 1):
            await _schedule(factory_a, tenant_id, account_id=owner, fire_at=fire_at)
        monkeypatch.setattr(timers_module, "count_pending_timer_rows", _count_then_wait)

        results = await asyncio.gather(
            _schedule(factory_a, tenant_id, account_id=owner, fire_at=fire_at),
            _schedule(factory_b, tenant_id, account_id=owner, fire_at=fire_at),
            return_exceptions=True,
        )

        assert sum(isinstance(r, uuid.UUID) for r in results) == 1, results
        assert sum(isinstance(r, TimerError) for r in results) == 1, results
        pending = await list_timers(factory_a, tenant_id=tenant_id, account_id=owner)
        assert len(pending) == MAX_PENDING_TIMERS
    finally:
        await engine_a.dispose()
        await engine_b.dispose()
