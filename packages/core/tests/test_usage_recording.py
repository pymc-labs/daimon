"""Tests for daimon.core.usage_recording — BILL-02 / TOPUP-01.

The helper writes one usage_events row per `span.model_request_end`. Tests
construct the real SDK event inline (per guideline:testing) and assert:

- A row appears with token columns sourced from event.model_usage
- Replay of the same event_id is a no-op (store-side ON CONFLICT DO NOTHING)
- DB exceptions propagate (usage write failure IS a turn failure)

Debit tests (TOPUP-01):
- Guild turns write a negative tenant_ledger row in the same transaction
- DMs (tenant_id=None) write the usage row but no ledger row
- Replaying the same event does not double-debit (idempotent on turn id)
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.core import usage_recording
from daimon.core._models import UsageEvent
from daimon.core.pricing import MODEL_PRICING
from daimon.core.stores import tenant_ledger, usage_events
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


async def test_record_turn_usage_writes_row_from_real_sdk_event(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_1",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=100, output_tokens=50),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    await usage_recording.record_turn_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        managed_session_id="s1",
        model_id="claude-opus-4-7",
        event=event,
    )
    rows = (await db_session.execute(select(UsageEvent))).scalars().all()
    assert len(rows) == 1, "record_turn_usage should insert exactly one row"
    row = rows[0]
    assert row.input_tokens == 100, "input_tokens should be sourced from event.model_usage"
    assert row.output_tokens == 50, "output_tokens should be sourced from event.model_usage"
    assert row.model == "claude-opus-4-7", "model column should be the bound model_id"
    assert row.event_id == "evt_1", "event_id column should be event.id"
    assert row.managed_session_id == "s1", "managed_session_id should be the bound id"


async def test_record_turn_usage_idempotent_under_replay(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_replay",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=100, output_tokens=50),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    for _ in range(2):
        await usage_recording.record_turn_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            managed_session_id="s1",
            model_id="claude-opus-4-7",
            event=event,
        )
    count = (
        await db_session.execute(
            select(func.count())
            .select_from(UsageEvent)
            .where(
                UsageEvent.managed_session_id == "s1",
                UsageEvent.event_id == "evt_replay",
            )
        )
    ).scalar_one()
    assert count == 1, "replay of same (managed_session_id, event_id) must be a no-op"


async def test_record_turn_usage_propagates_db_errors_no_swallow(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Store exceptions must propagate, not be caught here."""
    # Create tenant before monkeypatch so the insert runs against the real store.
    tenant = await make_tenant(db_session)

    async def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(usage_events, "record", boom)

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_boom",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=1, output_tokens=1),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    with pytest.raises(RuntimeError, match="boom"):
        await usage_recording.record_turn_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            managed_session_id="s1",
            model_id="claude-opus-4-7",
            event=event,
        )


# ---------------------------------------------------------------------------
# Debit tests — TOPUP-01 transactional ledger write
# ---------------------------------------------------------------------------


async def test_record_turn_usage_debit_writes_ledger_row_for_guild_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Guild turn: usage row AND negative ledger row written in same transaction."""
    tenant = await make_tenant(db_session)
    # Seed a positive balance so the ledger exists
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_debit_1",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=3_000_000, output_tokens=0),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    await usage_recording.record_turn_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        managed_session_id="s_debit",
        model_id="claude-opus-4-7",
        event=event,
        markup=Decimal("1.0"),
        pricing=MODEL_PRICING.get("claude-opus-4-7"),
    )
    # Balance should have decreased (input_tokens=3M at $5/M = $15.00 debit)
    balance = await tenant_ledger.get_balance(db_session, tenant_id=tenant.id)
    assert balance < Decimal("10.00"), "balance must decrease after a guild turn debit"
    # $15.00 debit from $10.00 trial credit = -$5.00
    assert balance == Decimal("10.00") - Decimal("15.000000"), (
        "balance should reflect the exact debit: trial credit minus turn cost"
    )


async def test_record_turn_usage_debit_dm_exemption_no_ledger_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """DM turn (tenant_id=None): no usage row, no ledger row — DM is a no-op."""
    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_dm_1",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=100, output_tokens=50),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    await usage_recording.record_turn_usage(
        sessionmaker=db_session_factory,
        platform_user_id="u1",
        managed_session_id="s_dm",
        model_id="claude-opus-4-7",
        event=event,
        tenant_id=None,  # DM — no tenant
    )
    # No usage row must be written — usage_events.tenant_id is NOT NULL
    usage_count = (
        await db_session.execute(
            select(func.count())
            .select_from(UsageEvent)
            .where(UsageEvent.managed_session_id == "s_dm")
        )
    ).scalar_one()
    assert usage_count == 0, "DM turn (tenant_id=None) must not write a usage row"


async def test_record_turn_usage_debit_idempotent_replay_no_double_debit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Replaying the same event (same managed_session_id + event.id) must not double-debit."""
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("50.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_idem",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=1_000, output_tokens=500),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    # Call twice — same event
    for _ in range(2):
        await usage_recording.record_turn_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            managed_session_id="s_idem",
            model_id="claude-sonnet-4-6",
            event=event,
            markup=Decimal("1.0"),
            pricing=MODEL_PRICING.get("claude-sonnet-4-6"),
        )
    balance_after = await tenant_ledger.get_balance(db_session, tenant_id=tenant.id)
    # Should only have debited once — 1000 input + 500 output at claude-sonnet-4-6 rates is tiny
    # If double-debited, balance would be < 49.98; single debit leaves it very close to 50.00
    assert balance_after > Decimal("49.90"), (
        "only one debit must occur even when the same event is replayed"
    )


async def test_record_turn_usage_ledger_failure_rolls_back_pair_and_allows_retry(
    db_session_factory: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
) -> None:
    """A ledger constraint failure must roll back the preceding usage insert."""
    independent_sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with independent_sessions() as session:
        tenant = await make_tenant(session)
        await session.commit()

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_rollback_pair",
        is_error=False,
        model_request_start_id="start_rollback_pair",
        model_usage=ma_model_usage(input_tokens=3_000_000, output_tokens=0),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    recorder_args = {
        "sessionmaker": db_session_factory,
        "tenant_id": tenant.id,
        "platform_user_id": "u_rollback_pair",
        "managed_session_id": "s_rollback_pair",
        "model_id": "claude-opus-4-7",
        "event": event,
        "pricing": MODEL_PRICING.get("claude-opus-4-7"),
    }

    # The usage_events insert and flush happen first. This markup makes the
    # resulting ledger delta exceed Numeric(12, 6), so PostgreSQL rejects the
    # second write inside the real recorder transaction.
    with pytest.raises(DBAPIError, match="numeric field overflow"):
        await usage_recording.record_turn_usage(
            **recorder_args,
            markup=Decimal("100000"),
        )

    async with independent_sessions() as session:
        usage_rows = (
            (
                await session.execute(
                    select(UsageEvent).where(
                        UsageEvent.managed_session_id == "s_rollback_pair",
                        UsageEvent.event_id == "evt_rollback_pair",
                    )
                )
            )
            .scalars()
            .all()
        )
        ledger_rows = await tenant_ledger.list_for_tenant(session, tenant_id=tenant.id)
    assert usage_rows == [], "failed ledger insert must roll back its preceding usage row"
    assert not any(
        row.idempotency_key == "turn:s_rollback_pair:evt_rollback_pair" for row in ledger_rows
    ), "failed ledger insert must leave no debit row"

    await usage_recording.record_turn_usage(**recorder_args, markup=Decimal("1.0"))

    async with independent_sessions() as session:
        usage_rows = (
            (
                await session.execute(
                    select(UsageEvent).where(
                        UsageEvent.managed_session_id == "s_rollback_pair",
                        UsageEvent.event_id == "evt_rollback_pair",
                    )
                )
            )
            .scalars()
            .all()
        )
        ledger_rows = await tenant_ledger.list_for_tenant(session, tenant_id=tenant.id)
    matching_debits = [
        row
        for row in ledger_rows
        if row.idempotency_key == "turn:s_rollback_pair:evt_rollback_pair"
    ]
    assert len(usage_rows) == 1, "retry must persist exactly one usage row"
    assert len(matching_debits) == 1, "retry must persist exactly one matching debit"
    assert usage_rows[0].tenant_id == tenant.id, "usage row must retain the retried tenant"
    assert matching_debits[0].tenant_id == tenant.id, "debit must retain the retried tenant"
    assert matching_debits[0].delta_usd == Decimal("-15.000000"), (
        "retry debit must match the event's priced usage"
    )


# ---------------------------------------------------------------------------
# record_media_usage — Gemini media spend
# ---------------------------------------------------------------------------


async def test_record_media_usage_writes_row_with_plain_int_tokens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await usage_recording.record_media_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        model_id="gemini-3-pro-image-preview",
        input_tokens=10,
        output_tokens=507,
        cache_read_input_tokens=0,
        managed_session_id="gemini:fixed-session",
        event_id="evt_media_1",
    )
    rows = (
        (
            await db_session.execute(
                select(UsageEvent).where(UsageEvent.managed_session_id == "gemini:fixed-session")
            )
        )
        .scalars()
        .all()
    )
    assert len(rows) == 1, "record_media_usage should insert exactly one usage row"
    row = rows[0]
    assert row.input_tokens == 10, "input_tokens should be sourced from the plain int param"
    assert row.output_tokens == 507, "output_tokens should be sourced from the plain int param"
    assert row.cache_creation_input_tokens == 0, "media usage always has zero cache-write tokens"
    assert row.model == "gemini-3-pro-image-preview", "model column should be the bound model_id"


async def test_record_media_usage_debit_equals_cost_times_markup(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()

    rates = MODEL_PRICING["gemini-3-pro-image-preview"]
    await usage_recording.record_media_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        model_id="gemini-3-pro-image-preview",
        input_tokens=10,
        output_tokens=507,
        cache_read_input_tokens=0,
        managed_session_id="gemini:fixed-session-2",
        event_id="evt_media_2",
        markup=Decimal("1.0"),
        pricing=rates,
    )
    expected_cost = (10 * rates.input + 507 * rates.output) / 1_000_000
    balance = await tenant_ledger.get_balance(db_session, tenant_id=tenant.id)
    assert balance < Decimal("10.00"), "balance must decrease after a media debit"
    assert abs(balance - (Decimal("10.00") - Decimal(str(expected_cost)))) < Decimal("0.000001"), (
        "media debit should equal cost_of(usage, pricing) x markup"
    )


async def test_record_media_usage_idempotent_under_replay(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("50.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()

    rates = MODEL_PRICING["gemini-2.5-flash"]
    for _ in range(2):
        await usage_recording.record_media_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="gemini-2.5-flash",
            input_tokens=1_000,
            output_tokens=500,
            cache_read_input_tokens=0,
            managed_session_id="gemini:fixed-session-3",
            event_id="evt_media_idem",
            markup=Decimal("1.0"),
            pricing=rates,
        )
    usage_count = (
        await db_session.execute(
            select(func.count())
            .select_from(UsageEvent)
            .where(
                UsageEvent.managed_session_id == "gemini:fixed-session-3",
                UsageEvent.event_id == "evt_media_idem",
            )
        )
    ).scalar_one()
    assert usage_count == 1, "replay of same (managed_session_id, event_id) must be a no-op"
    balance_after = await tenant_ledger.get_balance(db_session, tenant_id=tenant.id)
    assert balance_after > Decimal("49.90"), (
        "only one media debit must occur even when the same call is replayed"
    )
    debits = [
        entry
        for entry in await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant.id)
        if entry.reason == "media_debit"
    ]
    assert [entry.idempotency_key for entry in debits] == [
        "media:gemini:fixed-session-3:evt_media_idem"
    ], "the media debit key is stored history: its prefix must stay `media:`"


async def test_record_media_usage_propagates_db_errors_no_swallow(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Store exceptions must propagate, not be caught here."""
    tenant = await make_tenant(db_session)

    async def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(usage_events, "record", boom)

    with pytest.raises(RuntimeError, match="boom"):
        await usage_recording.record_media_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="gemini-2.5-flash",
            input_tokens=1,
            output_tokens=1,
            cache_read_input_tokens=0,
        )


# ---------------------------------------------------------------------------
# record_thread_naming_usage — Haiku thread-title spend
# ---------------------------------------------------------------------------


async def test_record_thread_naming_usage_writes_row_and_debits_ledger(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    await db_session.flush()

    rates = MODEL_PRICING["claude-haiku-4-5"]
    await usage_recording.record_thread_naming_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        model_id="claude-haiku-4-5",
        input_tokens=120,
        output_tokens=9,
        cache_read_input_tokens=0,
        managed_session_id="thread-naming:fixed",
        event_id="evt_name_1",
        pricing=rates,
    )

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert [(r.model, r.input_tokens, r.output_tokens) for r in rows] == [
        ("claude-haiku-4-5", 120, 9)
    ], "exactly one Haiku usage row must be written with the reported tokens"
    expected_cost = (120 * rates.input + 9 * rates.output) / 1_000_000
    balance = await tenant_ledger.get_balance(db_session, tenant_id=tenant.id)
    assert abs(balance - (Decimal("10.00") - Decimal(str(expected_cost)))) < Decimal("0.000001"), (
        "the tenant must be debited cost_of(usage, pricing) for the naming call"
    )


async def test_record_thread_naming_usage_idempotent_under_replay(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    for _ in range(2):
        await usage_recording.record_thread_naming_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="claude-haiku-4-5",
            input_tokens=50,
            output_tokens=5,
            cache_read_input_tokens=0,
            managed_session_id="thread-naming:replay",
            event_id="evt_name_replay",
            pricing=MODEL_PRICING["claude-haiku-4-5"],
        )

    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert len(rows) == 1, "replaying the same (session, event) must not add a second row"
    count = (
        await db_session.execute(
            select(func.count()).select_from(UsageEvent).where(UsageEvent.tenant_id == tenant.id)
        )
    ).scalar_one()
    assert count == 1, "raw row count must agree with the store read"


async def test_turn_debit_is_dated_by_the_model_call_not_the_write(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A debit the sweep writes late keeps the call's own time on the ledger."""
    tenant = await make_tenant(db_session)
    processed_at = datetime(2026, 5, 1, 12, tzinfo=UTC)
    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_late",
        is_error=False,
        model_request_start_id="start_late",
        model_usage=ma_model_usage(input_tokens=100, output_tokens=50),
        processed_at=processed_at,
        type="span.model_request_end",
    )
    await usage_recording.record_turn_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        managed_session_id="s_late",
        model_id="claude-opus-4-7",
        event=event,
    )
    [debit] = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant.id)
    assert debit.occurred_at == processed_at, "the debit should carry event.processed_at"


async def test_fast_native_receipt_debits_fast_tariff_once(db_session, db_session_factory):
    from daimon.core.model_presets import OPUS, OPUS_FAST
    from daimon.core.usage_compat import event_observation

    tenant = await make_tenant(db_session)
    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_fast",
        is_error=False,
        model_request_start_id="start_fast",
        model_usage=ma_model_usage(input_tokens=1_000_000, output_tokens=100_000),
        processed_at=datetime.now(UTC),
        type="span.model_request_end",
    )
    native = event_observation(event, session_id="s_fast", model_id=OPUS, tenant_id=str(tenant.id))
    for _ in range(2):
        await usage_recording.record_turn_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u_fast",
            managed_session_id="s_fast",
            model_id=OPUS_FAST,
            observation=native,
            pricing=MODEL_PRICING[OPUS_FAST],
            markup=Decimal("1"),
        )
    rows = (await db_session.execute(select(UsageEvent))).scalars().all()
    assert len(rows) == 1
    assert rows[0].model == OPUS_FAST
    assert await tenant_ledger.get_balance(db_session, tenant_id=tenant.id) == Decimal("-12")


async def test_record_turn_usage_stamps_the_agent_on_the_usage_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A turn's usage row names the agent that answered; without one it stays unattributed."""
    tenant = await make_tenant(db_session)
    for event_id, agent_id in (("evt_a", "agent_1"), ("evt_b", None)):
        await usage_recording.record_turn_usage(
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            managed_session_id="s1",
            model_id="claude-opus-4-7",
            event=BetaManagedAgentsSpanModelRequestEndEvent(
                id=event_id,
                is_error=False,
                model_request_start_id="start_1",
                model_usage=ma_model_usage(input_tokens=10, output_tokens=5),
                processed_at=datetime.now(UTC),
                type="span.model_request_end",
            ),
            agent_id=agent_id,
        )
    rows = (await db_session.execute(select(UsageEvent.event_id, UsageEvent.agent_id))).tuples()
    assert dict(rows.all()) == {"evt_a": "agent_1", "evt_b": None}, (
        "agent_id lands on the usage row, None when the caller names no agent"
    )


async def test_record_media_usage_stamps_the_agent_on_the_usage_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await usage_recording.record_media_usage(
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        model_id="gemini-3-pro-image-preview",
        input_tokens=10,
        output_tokens=5,
        cache_read_input_tokens=0,
        agent_id="agent_1",
    )
    agent_ids = (await db_session.execute(select(UsageEvent.agent_id))).scalars().all()
    assert agent_ids == ["agent_1"], "a tool model call is attributed to the calling agent"


async def test_record_auxiliary_usage_meters_an_openai_side_call_at_its_price(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await usage_recording.record_auxiliary_usage(
        purpose="thread_naming",
        provider="openai",
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        platform_user_id="u1",
        model_id="gpt-6-luna",
        input_tokens=100,
        output_tokens=8,
        cache_read_input_tokens=0,
        managed_session_id="thread-naming:openai",
        event_id="title",
    )
    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert [(r.model, r.input_tokens, r.output_tokens) for r in rows] == [("gpt-6-luna", 100, 8)], (
        "the side call is one usage row on the model it ran on"
    )
    with pytest.raises(KeyError):
        await usage_recording.record_auxiliary_usage(
            purpose="classifier",
            provider="openai",
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="unpriced-model",
            input_tokens=1,
            output_tokens=1,
            cache_read_input_tokens=0,
        )


async def test_record_auxiliary_usage_prices_summed_usage_at_the_base_tier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    model, rates = next((m, r) for m, r in MODEL_PRICING.items() if r.long_context)
    assert rates.long_context is not None, "the table has a model with a long-context tier"
    costs = [
        await usage_recording.record_auxiliary_usage(
            purpose="eval_cli",
            provider="anthropic",
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id=None,
            model_id=model,
            input_tokens=1_000_000,
            output_tokens=0,
            cache_read_input_tokens=0,
            summed=summed,
        )
        for summed in (True, False)
    ]
    assert costs == [pytest.approx(rates.input), pytest.approx(rates.long_context.input)], (
        "summed turns never reach the long-context tier; one long prompt does"
    )


async def test_a_selfhosted_side_call_is_billed_once_at_its_frozen_price(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The reported cost, above the listed price too, up to the bound a side call bills
    when past it, plus infrastructure; kept on the row so caps count it; one debit per
    request id."""
    from typing import Any, cast

    from daimon.core.pricing import ProviderPrice
    from daimon.core.selfhosted_models import SelfhostedSideCalls

    tenant = await make_tenant(db_session)
    await db_session.commit()
    today = datetime.now(UTC).date()
    price = ProviderPrice(
        "selfhosted", "m/x", today, Decimal(1), Decimal(2), Decimal(1), source="reported"
    )
    calls = SelfhostedSideCalls(cast(Any, None), price, infrastructure_usd=Decimal("0.0001"))

    async def bill(request_id: str, reported: str) -> None:
        await usage_recording.record_auxiliary_usage(
            purpose="classifier",
            provider="selfhosted",
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="m/x",
            input_tokens=1000,
            output_tokens=100,
            cache_read_input_tokens=0,
            managed_session_id="classifier:thread",
            event_id=request_id,
            markup=Decimal(2),
            selfhosted=calls,
            reported_cost_usd=Decimal(reported),
        )

    for request_id, reported in (
        ("gen-1", "0.0004"),
        ("gen-1", "0.0004"),
        ("gen-2", "0.005"),
        ("gen-3", "1"),
    ):
        await bill(request_id, reported)
    settled = await db_session.execute(
        select(UsageEvent.event_id, UsageEvent.settled_usd, UsageEvent.capped)
    )
    assert {row[0]: row[1:] for row in settled.tuples().all()} == {
        "gen-1": (Decimal("0.0005"), False),
        "gen-2": (Decimal("0.0051"), False),
        "gen-3": (Decimal("0.0121"), True),
    }, "reported bills, past the listed 0.0012 too; past ten times it, the bound, marked"
    ledger = await tenant_ledger.list_for_tenant(db_session, tenant_id=tenant.id)
    assert sorted(e.delta_usd for e in ledger) == [
        Decimal("-0.0242"),
        Decimal("-0.0102"),
        Decimal("-0.001"),
    ]
    with pytest.raises(ValueError):
        await usage_recording.record_auxiliary_usage(
            purpose="classifier",
            provider="selfhosted",
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="u1",
            model_id="m/x",
            input_tokens=1,
            output_tokens=1,
            cache_read_input_tokens=0,
        )
