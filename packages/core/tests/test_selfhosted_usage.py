"""Selfhosted tariff admission, honest settlement and replay recovery."""

import asyncio
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
import pytest_asyncio
from daimon.core.selfhosted_usage import (
    ChargedTo,
    SelfhostedTariff,
    SelfhostedTariffAdmission,
    admit_selfhosted_usage,
    record_selfhosted_usage,
)
from daimon.core.stores import mux_state, tenant_ledger, usage_events
from daimon.core.stores import selfhosted_usage as contexts
from daimon.core.stores.accounting_outbox import list_pending_usage
from daimon.core.stores.model_spend import provider_spend_today
from daimon.core.stores.turn_outcomes import list_for_tenant
from daimon.core.turn.daily_model_cap import ProviderCeiling
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.outcomes import TurnObservation, current_outcome, drain_outcomes
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.contracts.usage import UsageObservation
from mux.drivers.selfhosted import ModelAbilities
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

TENANT = uuid.UUID(int=86)
NOW = datetime(2026, 10, 20, 12, tzinfo=UTC)


@pytest.fixture(autouse=True)
def fixed_billing_clock(monkeypatch):
    # Fix both admission and lookup time, so UTC midnight cannot move a tariff window.
    import daimon.core.selfhosted_usage as metering

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(metering, "datetime", Clock)


# Deliberately synthetic rates. No frozen infrastructure cost, so `record` passes it.
TARIFF = SelfhostedTariff(
    model_id="underlying-model",
    name="Underlying",
    source="table",
    as_of=date(2026, 1, 1),
    input=Decimal("2"),
    output=Decimal("10"),
    cache_read=Decimal("0.5"),
)
PRICIER = TARIFF.model_copy(update={"input": Decimal(20), "output": Decimal(100)})
# Frozen per request: 0.0027 tokens + 0.001 request fee.
REPORTED = TARIFF.model_copy(update={"source": "reported", "request": Decimal("0.001")})
FREE = TARIFF.model_copy(
    update={"source": "free", "input": Decimal(0), "output": Decimal(0), "cache_read": Decimal(0)}
)


def observation(**changes):
    return UsageObservation.model_validate(
        {
            "id": "selfhosted:request:request-1",
            "revision": 1,
            "session": ResourceRef(
                id="session",
                kind="session",
                provider="selfhosted",
                account_scope_id="harness",
                tenant_id=str(TENANT),
            ),
            "turn_id": "turn-1",
            "model": ModelRef(provider="selfhosted", id="underlying-model"),
            "grain": "model_request",
            "basis": "increment",
            "input_tokens": 1000,
            "input_cached_tokens": 200,
            "output_tokens": 100,
            "output_reasoning_tokens": 60,
            "native_meter": {"request_id": "request-1"},
            "completeness": "measured",
            "observed_at": NOW,
            **changes,
        }
    )


@pytest.mark.parametrize("value", ["-1", "NaN", "Infinity"])
def test_invalid_model_rates_are_rejected(value):
    with pytest.raises(ValidationError):
        SelfhostedTariff.model_validate({**TARIFF.model_dump(), "input": value})


def test_tariff_price_carries_the_long_context_tier():
    tiered = SelfhostedTariff.model_validate(
        {
            **TARIFF.model_dump(),
            "long_context_above_tokens": 200_000,
            "long_context_input_multiplier": "2",
            "long_context_output_multiplier": "1.5",
        }
    )
    price = tiered.price(NOW.date())
    assert price.max_priced_input_tokens == 200_000
    assert price.long_context_multipliers == (Decimal(2), Decimal("1.5"))
    assert TARIFF.price().long_context_multipliers is None


@pytest_asyncio.fixture
async def sessions(db_engine, db_clean):
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    async with sm() as session, session.begin():
        await make_tenant(session, id=TENANT)
    await mux_state.PostgresStateStore(sm).put_binding(
        ProviderBinding(
            id="selfhosted-binding",
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(TENANT), platform="teams", channel_id="channel"),
                thread_id="thread",
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "session"},
            generation=1,
            config_revision=1,
        ),
        expected_generation=0,
    )
    await admit(sm)
    return sm


async def admit(sessions, *, tariff=TARIFF, key="turn-admission-1", charged_to=None):
    return await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key=key,
        tariff=tariff,
        charged_to=charged_to,
    )


async def record(sessions, usage, **changes):
    return await record_selfhosted_usage(
        **{
            "sessionmaker": sessions,
            "binding_id": "selfhosted-binding",
            "observation": usage,
            "tenant_id": TENANT,
            "platform_user_id": "user",
            "admission_key": "turn-admission-1",
            "infrastructure_usd": Decimal(0),
            "markup": Decimal("1.5"),
            "channel_id": "channel",
            **changes,
        }
    )


async def balance(sessions):
    async with sessions() as session:
        return await tenant_ledger.get_balance(session, tenant_id=TENANT)


async def pending(sessions, tenant=TENANT):
    async with sessions() as session:
        return (await list_pending_usage(session, tenant_id=tenant)).rows


async def spent(sessions, tenant=TENANT):
    """What the tenant's spend caps and summaries count, before markup."""
    async with sessions() as session:
        return await usage_events.cost_for_tenant_since(
            session, tenant_id=tenant, since=NOW - timedelta(days=1)
        )


async def test_metered_request_debits_once_with_cached_and_reasoning_subsets(sessions):
    usage = observation()
    results = await asyncio.gather(record(sessions, usage), record(sessions, usage))
    assert sorted(results) == [False, True]
    # (800 * 2 + 200 * .5 + 100 * 10) / 1M * 1.5; reasoning is within output.
    assert await balance(sessions) == Decimal("-0.004050")
    assert not await record(sessions, usage)
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []
    async with sessions() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=TENANT)
    assert len(rows) == 1
    assert rows[0].input_tokens == 800 and rows[0].cache_read_input_tokens == 200


async def test_a_request_stored_late_is_dated_and_counts_toward_the_daily_ceiling(sessions):
    """Its price was admitted with its turn, so no day's tariff applies: the debit has the
    request's own time, and the row, which the ceiling sums, the time it is stored."""
    async with sessions() as session, session.begin():
        before = await session.scalar(text("SELECT now()"))
    late = {"input_tokens": 0, "input_cached_tokens": 0, "output_reasoning_tokens": 0}
    for name, output in (("today", 19_950_000), ("late", 100_000)):  # at 10 per 1M
        usage = observation(id=f"selfhosted:request:{name}", output_tokens=output, **late)
        assert await record(sessions, usage, markup=Decimal(1))
    async with sessions() as session:
        after = await session.scalar(text("SELECT now()"))
        rows = (await session.scalars(text("SELECT occurred_at FROM usage_events"))).all()
        entries = (await session.scalars(text("SELECT occurred_at FROM tenant_ledger"))).all()
    assert entries == [NOW, NOW] and all(before <= each <= after for each in rows)
    # Both stored on one day, whatever day the test runs: the day after they were observed.
    stored = NOW + timedelta(days=1)
    async with sessions() as session, session.begin():
        await session.execute(text("UPDATE usage_events SET occurred_at = :at"), {"at": stored})
    async with sessions() as session:
        spent = await provider_spend_today(session, provider="selfhosted", now=stored)
    assert spent == Decimal("200.50"), "199.50 and 1.00, by the day they were stored"
    await ProviderCeiling({"selfhosted": Decimal("200.51")}).check(
        sessions, provider="selfhosted", now=stored
    )
    with pytest.raises(AdmissionDenied):
        await ProviderCeiling({"selfhosted": Decimal("200.50")}).check(
            sessions, provider="selfhosted", now=stored
        )


async def test_a_workers_request_bills_once_to_the_reply_and_counts_in_its_caps(sessions):
    usage = observation(thread_id="w1")
    assert await record(sessions, usage)
    assert not await record(sessions, usage)
    assert await balance(sessions) == Decimal("-0.004050")
    assert await spent(sessions) == pytest.approx(0.0027)


@pytest.mark.parametrize("counts", [True, False])
async def test_unknown_usage_is_visible_and_held_until_measured_revision(sessions, counts):
    usage = observation(
        completeness="unknown",
        **(
            {}
            if counts
            else {"input_tokens": None, "input_cached_tokens": None, "output_tokens": None}
        ),
    )
    outcome = TurnObservation(sessions, TENANT, "teams", session_id="session")
    token = current_outcome.set(outcome)
    try:
        assert not await record(sessions, usage)
    finally:
        current_outcome.reset(token)
    outcome.finish()
    await drain_outcomes()
    assert await balance(sessions) == 0
    gaps = await pending(sessions)
    assert len(gaps) == 1 and gaps[0].completeness == "unknown"
    assert gaps[0].observation_id == usage.id
    assert await pending(sessions, uuid.UUID(int=87)) == []
    async with sessions() as session:
        outcomes = await list_for_tenant(session, TENANT)
    assert outcomes[0].cost_usd is None and outcomes[0].unpriced_calls == 1
    assert await record(sessions, observation(revision=2))
    assert await balance(sessions) == Decimal("-0.004050")
    assert not await record(sessions, observation(revision=2))
    # A superseded pending row may be acknowledged, without another debit.
    await record(sessions, usage)
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []


async def test_missing_infrastructure_and_unexpected_model_remain_pending(sessions):
    assert not await record(sessions, observation(), infrastructure_usd=None)
    assert await balance(sessions) == 0
    assert len(await pending(sessions)) == 1
    assert await record(sessions, observation())
    foreign = observation(id="request-2", model=ModelRef(provider="selfhosted", id="surprise"))
    assert not await record(sessions, foreign)
    assert await balance(sessions) == Decimal("-0.004050")
    gaps = await pending(sessions)
    assert len(gaps) == 1 and gaps[0].model == "surprise"


def test_a_reported_image_request_is_within_its_token_bound():
    """A live report for one image to qwen/qwen3.7-flash counts the image in its 85 input
    tokens (one media item, no charge of its own): the reported cost is exactly its tokens
    at the listed rates, so the bound, which prices tokens only, holds."""
    from daimon.core.pricing import provider_cost_of
    from daimon.core.selfhosted_usage import reported_bound

    model = "qwen/qwen3.7-flash"
    rates = {"model_id": model, "input": Decimal("0.03"), "output": Decimal("0.13")}
    price = TARIFF.model_copy(update=rates).price(NOW.date())
    usage = observation(
        model=ModelRef(provider="selfhosted", id=model),
        input_tokens=85,
        input_cached_tokens=0,
        output_tokens=99,
        output_reasoning_tokens=94,
        reported_cost_usd=Decimal("0.00001542"),
    )
    listed = observation(**{**usage.model_dump(), "reported_cost_usd": None})
    assert provider_cost_of(listed, price, infrastructure_usd=Decimal(0)) == Decimal("0.00001542")
    bound = reported_bound(usage, price)
    assert bound is not None and usage.reported_cost_usd is not None
    assert usage.reported_cost_usd <= bound


@pytest.mark.parametrize(
    ("tariff", "changes", "reason"),
    [
        (TARIFF, {"web_searches": 1}, "web_search_unpriced"),
        (REPORTED, {"web_searches": 1, "reported_cost_usd": None}, "web_search_unpriced"),
        (REPORTED, {"output_tokens": None}, "usage_counts_missing"),
        (REPORTED, {"model": ModelRef(provider="selfhosted", id="other-model")}, "model_mismatch"),
    ],
    ids=["table_search", "unreported_search", "counts", "model"],
)
async def test_an_unknown_cost_stays_pending_under_its_reason(sessions, tariff, changes, reason):
    """Nothing bounds these costs: no listed rate and no reported cost, or no counts."""
    await admit(sessions, tariff=tariff, key="reported")
    usage = observation(**{"reported_cost_usd": Decimal("0.001"), **changes})
    assert not await record(sessions, usage, admission_key="reported")
    assert await balance(sessions) == 0, "an unknown cost is never billed"
    gaps = await pending(sessions)
    assert [gap.reason for gap in gaps] == [reason], "and never dropped"
    assert await spent(sessions) == 0, "nor counted toward a cap at a guess"


@pytest.mark.parametrize(
    ("tariff", "reported", "debit"),
    [
        (REPORTED, "0.001", "-0.001500"),
        # Above the listed 0.0037: the gateway routed to a dearer endpoint, and that bills.
        (REPORTED, "0.01", "-0.015000"),
        (TARIFF, "0.001", "-0.004050"),
    ],
    ids=["reported_below", "reported_above_listed", "table_ignores_reported"],
)
async def test_a_reported_cost_bills_as_reported_once(sessions, tariff, reported, debit):
    await admit(sessions, tariff=tariff, key="priced")
    usage = observation(reported_cost_usd=Decimal(reported))
    assert await record(sessions, usage, admission_key="priced")
    assert not await record(sessions, usage, admission_key="priced"), "a replay is no receipt"
    assert await balance(sessions) == Decimal(debit), "billed once, with markup"
    assert await spent(sessions) == pytest.approx(float(Decimal(debit) / Decimal("-1.5")))


async def test_a_reported_cost_past_its_bound_bills_the_bound_marked_for_the_operator(
    sessions,
):
    """Ten times the listed 0.0037 bounds it, every count the record may lack at its
    dearest: the bound bills, settled, with one warning and a marked row."""
    from daimon.core._models import UsageEvent
    from daimon.core.selfhosted_usage import reported_bound
    from sqlalchemy import select
    from structlog.testing import capture_logs

    await admit(sessions, tariff=REPORTED, key="absurd")
    assert reported_bound(observation(), REPORTED.price(NOW.date())) == Decimal("0.037")
    usage = observation(reported_cost_usd=Decimal("0.04"))
    with capture_logs() as logs:
        assert await record(sessions, usage, admission_key="absurd")
        assert not await record(sessions, usage, admission_key="absurd")
    assert await balance(sessions) == Decimal("-0.055500"), "the bound, with markup"
    assert await pending(sessions) == [], "nothing stays held"
    warned = [e for e in logs if e["event"] == "selfhosted.reported_cost_above_bound"]
    assert [(e["request_id"], e["reported_usd"], e["bound_usd"]) for e in warned] == [
        (usage.id, "0.04", "0.0370")
    ]
    async with sessions() as db:
        assert (await db.scalars(select(UsageEvent.capped))).all() == [True]


@pytest.mark.parametrize(
    ("tariff", "changes", "debit"),
    [
        # The reported 0.004 bills: the unlisted rate never caps it.
        (REPORTED, {"input_cache_write_tokens": 50}, "-0.006000"),
        (REPORTED, {"web_searches": 1}, "-0.006000"),
        # Unreported: the 50 written tokens bill at the input rate, 0.0027 + 0.001 in all.
        (REPORTED, {"input_cache_write_tokens": 50, "reported_cost_usd": None}, "-0.005550"),
        # 50 of 800 uncached input tokens written: (750 * 2 + 50 * 2 + 200 * .5 + 1000) / 1M.
        (TARIFF, {"input_cache_write_tokens": 50}, "-0.004050"),
        # A record with no cache-write count: its input counts as uncached.
        (TARIFF.model_copy(update={"cache_write": Decimal(3)}), {}, "-0.004050"),
    ],
    ids=["reported_write", "reported_search", "unreported_write", "table_write", "uncounted"],
)
async def test_a_rate_the_model_does_not_list_never_leaves_a_request_unbilled(
    sessions, tariff, changes, debit
):
    """A reported cost bills as reported; otherwise a cache write bills as input. A side
    call and the reply limit count the same."""
    from daimon.core.selfhosted_usage import selfhosted_cost
    from daimon.core.turn.host_spend_cap import priced_cents

    await admit(sessions, tariff=tariff, key="unlisted")
    usage = observation(**{"reported_cost_usd": Decimal("0.004"), **changes})
    assert await record(sessions, usage, admission_key="unlisted"), "billed, not pending"
    assert await pending(sessions) == []
    assert await balance(sessions) == Decimal(debit)
    cost = Decimal(debit) / Decimal("-1.5")
    assert await spent(sessions) == pytest.approx(float(cost))
    price = tariff.price(NOW.date())
    assert selfhosted_cost(usage, price, infrastructure_usd=Decimal(0)) == cost, "a side call"
    assert priced_cents([usage], price, "selfhosted") == cost * 100, "the reply limit"


@pytest.mark.parametrize(
    ("changes", "debit"),
    [
        ({}, "-0.005550"),
        # A search the model lists no rate for: 0.05 each, 0.0537 in all.
        ({"web_searches": 1}, "-0.080550"),
    ],
    ids=["tokens", "unlisted_search"],
)
async def test_an_estimate_bills_at_the_listed_price_until_the_report_replaces_it(
    sessions, changes, debit
):
    """The harness's estimate of a request the gateway never reported bills, never waits,
    and its usage row says so; a report read later replaces it."""
    from daimon.core._models import UsageEvent
    from sqlalchemy import select

    async def marked() -> list[bool]:
        async with sessions() as db:
            return list(await db.scalars(select(UsageEvent.estimated)))

    await admit(sessions, tariff=REPORTED, key="estimate")
    estimate = observation(revision=2, estimated=True, **changes)
    assert await record(sessions, estimate, admission_key="estimate")
    assert await pending(sessions) == []
    assert await balance(sessions) == Decimal(debit)
    assert await marked() == [True]
    exact = observation(revision=3, reported_cost_usd=Decimal("0.001"), **changes)
    assert await record(sessions, exact, admission_key="estimate")
    assert await balance(sessions) == Decimal("-0.001500"), "the report replaces it"
    assert await marked() == [False]
    assert await spent(sessions) == pytest.approx(0.001)


async def test_a_long_jobs_stored_cost_is_marked_until_its_report_is_read(sessions):
    """A long job's stored cost follows its worker's requests: an estimate marks it, and
    the report, read by whichever process, makes it exact and unmarked. Usage its admission
    does not name the job by never re-prices it."""
    from daimon.core._models import LongJobRecord, Tenant
    from daimon.core.stores import long_jobs
    from daimon.testing.factories import make_account

    async with sessions.begin() as db:
        account = await make_account(db, tenant=await db.get(Tenant, TENANT))
        job = LongJobRecord(
            tenant_id=TENANT,
            owner_account_id=account.id,
            owner_external_user_id="user",
            agent_id="agent",
            agent_name="a",
            agent_version=1,
            environment_id="env",
            environment_updated_at=NOW,
            platform="discord",
            parent_channel_id="channel",
            thread_id="thread",
            parent_session_id="parent",
            tool_use_id="tool",
            command="true",
            title="job",
            deadline_minutes=60,
            max_usd=Decimal(5),
            state="succeeded",
            worker_session_id="session",
            finished_at=NOW,
        )
        db.add(job)

    async def cost() -> tuple[Decimal, bool]:
        async with sessions.begin() as db:
            row = await long_jobs.get(db, job.id, tenant_id=TENANT, owner_account_id=account.id)
        assert row is not None
        return row.cost_usd, row.cost_estimated

    charged = ChargedTo(
        platform_user_id="user", channel_id="channel", agent_id="agent", long_job_id=job.id
    )
    await admit(sessions, tariff=REPORTED, key="estimate", charged_to=charged)
    estimate = observation(revision=2, estimated=True)
    assert await record(sessions, estimate, admission_key="estimate")
    usd, marked = await cost()
    assert marked and usd > 0
    exact = observation(revision=3, reported_cost_usd=Decimal("0.001"))
    assert await record(sessions, exact, admission_key="estimate")
    assert await cost() == (Decimal("0.001"), False)
    other = observation(id="selfhosted:request:request-2", native_meter={"request_id": "2"})
    assert await record(sessions, other)
    assert await cost() == (Decimal("0.001"), False)


async def test_a_turns_stored_cost_is_marked_until_its_report_is_read(sessions):
    """A turn's cost follows its requests once it has ended: an estimate marks it, and the
    report, read by whichever process, makes it exact and unmarked."""
    from daimon.core._models import UsageEvent
    from daimon.core.stores import turn_outcomes, turn_usage
    from daimon.core.turn.termination import TerminationReason
    from sqlalchemy import select

    await admit(sessions, tariff=REPORTED, key="estimate")
    assert await record(sessions, observation(revision=2, estimated=True), admission_key="estimate")
    async with sessions.begin() as db:
        event_id = await db.scalar(select(UsageEvent.event_id))
        # Stored at the turn's end, before the estimate was read.
        await turn_outcomes.record(
            db,
            turn_outcomes.OutcomeRecord(
                id=uuid.uuid4(), tenant_id=TENANT, account_id=None, platform="discord",
                channel_id="channel", thread_id=None, agent_id="agent", session_id="session",
                origin="chat", reason=TerminationReason.COMPLETED, started_at=NOW,
                ended_at=NOW, duration_ms=1, recovered=False, error_class=None, release="test",
                usage_refs=[{"session_id": "session", "event_id": event_id}], model_calls=1,
                cost_usd=None, unpriced_calls=1,
            ),
        )  # fmt: skip

    async def cost() -> tuple[Decimal | None, int, int | None, bool]:
        async with sessions.begin() as db:
            [row] = await turn_usage.list_turn_usage(db, tenant_id=TENANT, since=NOW)
            stats = await turn_outcomes.answer_stats(
                db, tenant_id=TENANT, since=NOW, until=NOW + timedelta(seconds=1)
            )
        assert stats.cost_usd == (row.cost_usd or 0)
        return row.cost_usd, row.estimated_calls, row.unpriced_calls, stats.estimated

    usd, estimated, unpriced, marked = await cost()
    assert usd and usd > 0 and estimated == 1 and unpriced == 0 and marked
    exact = observation(revision=3, reported_cost_usd=Decimal("0.001"))
    assert await record(sessions, exact, admission_key="estimate")
    assert await cost() == (Decimal("0.001"), 0, 0, False)


async def test_a_web_replys_cost_is_marked_until_its_report_is_read(sessions):
    """A web reply's cost is priced from its requests when read: an estimate marks it, and
    the report, read by whichever process, makes it exact and unmarked."""
    from daimon.core._models import UsageEvent
    from daimon.core.stores import web_chat
    from daimon.core.stores.domain import WebMessageBlocks, WebMessageRow
    from sqlalchemy import select

    await admit(sessions, tariff=REPORTED, key="estimate")
    assert await record(sessions, observation(revision=2, estimated=True), admission_key="estimate")
    async with sessions.begin() as db:
        event_id = await db.scalar(select(UsageEvent.event_id))
    # Stored as the reply ended, before the estimate was read.
    reply = WebMessageRow(
        id=uuid.uuid4(), tenant_id=TENANT, thread_id=uuid.uuid4(), role="assistant",
        content="ok", blocks=WebMessageBlocks(), turn_id=None, status="done", cost_usd=None,
        duration_ms=1, feedback=None, seq=1, created_at=NOW,
        usage_refs=[{"session_id": "session", "event_id": event_id}],
    )  # fmt: skip

    async def cost() -> tuple[Decimal | None, bool]:
        async with sessions.begin() as db:
            [row] = await web_chat.priced(db, [reply], markup=Decimal(2))
        return row.cost_usd, row.cost_estimated

    usd, marked = await cost()
    assert usd and usd > 0 and marked
    exact = observation(revision=3, reported_cost_usd=Decimal("0.001"))
    assert await record(sessions, exact, admission_key="estimate")
    assert await cost() == (Decimal("0.002"), False)


async def test_a_workflow_runs_stored_cost_is_marked_until_its_report_is_read(sessions):
    """A workflow run's and attempt's costs follow their lane's requests: an estimate marks
    them, and the report, read by whichever process, makes them exact and unmarked."""
    from daimon.core._models import Tenant, WorkflowAttempt
    from daimon.core.stores import workflow_runs
    from daimon.testing.workflows import make_world
    from sqlalchemy import update

    async with sessions() as db:
        nodes = {"a": {"kind": "agent", "instructions": "x"}}
        world = await make_world(db, nodes, "a", tenant=await db.get(Tenant, TENANT))
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with sessions.begin() as db:
        await db.execute(
            update(WorkflowAttempt)
            .where(WorkflowAttempt.step_id == claimed.step.id)
            .values(session_id="session", started_at=NOW - timedelta(minutes=1))
        )

    async def figures() -> tuple[Decimal, bool, Decimal, bool]:
        async with sessions() as db:
            row = await workflow_runs.get_run(db, run.id)
            ((*_, attempt_usd, attempt_marked),) = await workflow_runs.list_attempt_costs(
                db, run.id
            )
        assert row is not None
        return row.cost_usd, row.estimates > 0, attempt_usd, attempt_marked

    await admit(sessions, tariff=REPORTED, key="estimate")
    estimate = observation(revision=2, estimated=True)
    assert await record(sessions, estimate, admission_key="estimate")
    usd, marked, attempt_usd, attempt_marked = await figures()
    assert marked and attempt_marked and usd == attempt_usd > 0
    exact = observation(revision=3, reported_cost_usd=Decimal("0.001"))
    assert await record(sessions, exact, admission_key="estimate")
    assert await figures() == (Decimal("0.0015"), False, Decimal("0.0015"), False)


async def test_the_reply_limit_counts_each_requests_infrastructure():
    """A reply's limit counts what it is billed before markup, infrastructure included."""
    from daimon.core.turn.host_spend_cap import SpendGuard

    async def notify() -> None: ...

    # Each request bills 0.0027 USD of tokens and 0.01 of infrastructure: 3 reach 3.81 cents.
    usage = [observation(id=f"request-{n}") for n in range(3)]

    async def read():
        return usage

    price = TARIFF.price(NOW.date())
    counted = SpendGuard(
        limit_cents=3,
        price=price,
        notify=notify,
        provider="selfhosted",
        infrastructure_usd=Decimal("0.01"),
    )
    assert await counted.exceeded(read), "3.81 cents passes a 3 cent limit"
    tokens_only = SpendGuard(limit_cents=3, price=price, notify=notify, provider="selfhosted")
    assert not await tokens_only.exceeded(read), "0.81 cents of tokens alone does not"


async def test_the_reply_limit_holds_a_started_request_at_the_dearest_measured_quietly():
    """Requests running side by side, not yet measured, count at the dearest measured one,
    so the reply stops before they all land; they are no miss to warn about."""
    from daimon.core.turn.host_spend_cap import SpendGuard
    from structlog.testing import capture_logs

    async def notify() -> None: ...

    # One measured request bills 0.27 cents; two started ones are held at as much: 0.81.
    started = observation(completeness="unknown", input_tokens=None, output_tokens=None,
                          input_cached_tokens=None, output_reasoning_tokens=None)  # fmt: skip
    usage = [observation(), *(started.model_copy(update={"id": f"s-{n}"}) for n in range(2))]

    async def read():
        return usage

    price = TARIFF.price(NOW.date())
    with capture_logs() as logs:
        guard = SpendGuard(limit_cents=1, price=price, notify=notify, provider="selfhosted")
        assert not await guard.exceeded(read), "0.81 cents is under 1 cent"
        usage.append(started.model_copy(update={"id": "s-2"}))
        guard = SpendGuard(limit_cents=1, price=price, notify=notify, provider="selfhosted")
        assert await guard.exceeded(read), "a third started request reaches 1.08 cents"
    assert not [log for log in logs if log["event"] == "turn.host_spend_cap_missed"]


async def test_the_reply_limit_counts_an_unlisted_cache_write_as_its_bill_does():
    """A cache write the tariff lists no rate for counts as input, as it is billed."""
    from daimon.core.turn.host_spend_cap import SpendGuard

    async def notify() -> None: ...

    # Each request bills 0.0027 USD, its 50 written tokens at the input rate: 4 reach 1.08 cents.
    usage = [observation(id=f"request-{n}", input_cache_write_tokens=50) for n in range(4)]

    async def read():
        return usage

    guard = SpendGuard(
        limit_cents=1, price=TARIFF.price(NOW.date()), notify=notify, provider="selfhosted"
    )
    assert await guard.exceeded(read), "priced, not left unpriced"


async def test_usage_read_in_a_later_turn_bills_whom_its_own_turn_billed(sessions):
    """In a shared thread B's turn reads A's leftover request: it bills A, A's channel and
    agent. An admission saved before it named them bills the caller, as before."""
    from daimon.core.selfhosted_usage import ChargedTo

    await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key="turn-a",
        tariff=TARIFF,
        charged_to=ChargedTo(platform_user_id="person-a", channel_id="channel", agent_id="agent-a"),
    )
    leftover = observation(id="selfhosted:request:a-1")
    assert await record(
        sessions, leftover, admission_key="turn-a", platform_user_id="person-b", agent_id="agent-b"
    )
    older = observation(id="selfhosted:request:old-1")
    assert await record(sessions, older, platform_user_id="person-b", agent_id="agent-b")
    async with sessions() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=TENANT)
    billed = {row.event_id.rsplit(":", 1)[-1]: (row.platform_user_id, row.agent_id) for row in rows}
    assert billed == {"a-1": ("person-a", "agent-a"), "old-1": ("person-b", "agent-b")}


async def test_usage_of_a_turn_no_person_pays_for_is_neither_recorded_nor_charged(
    sessions, monkeypatch
):
    """An exempt turn (an operator's, an internal caller's) prices its requests for its
    footer but leaves no usage row and no debit, as an exempt Claude turn does."""
    from daimon.core.provider_turn_cost import LateTurnCosts
    from daimon.core.selfhosted_usage import ChargedTo
    from daimon.core.usage_totals import ProviderUsageTotals

    await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key="exempt",
        tariff=TARIFF,
        charged_to=ChargedTo(
            platform_user_id="operator", channel_id="channel", agent_id="agent", exempt=True
        ),
    )
    costs = LateTurnCosts()
    monkeypatch.setattr("daimon.core.provider_turn_cost.LATE_TURN_COSTS", costs)
    usage = observation(id="selfhosted:request:exempt-1")
    assert not await record(sessions, usage, admission_key="exempt"), "nothing is settled"
    async with sessions() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=TENANT)
    assert rows == [], "an exempt turn's usage leaves no usage row"
    assert await balance(sessions) == 0, "an exempt turn is never debited"

    async def show(debit: float, *, estimated: bool = False) -> bool:
        return True

    totals = ProviderUsageTotals().add_observation(usage)
    debit = costs.turn_debit(totals, markup=Decimal("1.5"), show=show)
    assert debit is not None and debit > 0, "the turn's cost is still known to its caller"


async def test_a_free_model_settles_infrastructure_only_whatever_it_reports(sessions):
    await admit(sessions, tariff=FREE, key="free")
    usage = observation(
        input_cache_write_tokens=50, web_searches=2, reported_cost_usd=Decimal("0.5")
    )
    assert await record(sessions, usage, admission_key="free", infrastructure_usd=Decimal("0.01"))
    assert await pending(sessions) == []
    assert await balance(sessions) == Decimal("-0.015000")
    assert await spent(sessions) == pytest.approx(0.01)


async def test_one_tenants_admission_never_prices_another_tenants_request(sessions):
    other = uuid.UUID("87000000-0000-0000-0000-000000000000")
    async with sessions() as db, db.begin():
        await make_tenant(db, id=other)
    await mux_state.PostgresStateStore(sessions).put_binding(
        ProviderBinding(
            id="other-binding",
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(other), platform="teams", channel_id="channel"),
                thread_id="thread",
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "other-session"},
            generation=1,
            config_revision=1,
        ),
        expected_generation=0,
    )
    session = observation().session.model_copy(
        update={"id": "other-session", "tenant_id": str(other)}
    )
    usage = observation(session=session)
    assert not await record(sessions, usage, tenant_id=other, binding_id="other-binding"), (
        "the same admission key under another tenant finds nothing to price with"
    )
    async with sessions() as db:
        assert await tenant_ledger.get_balance(db, tenant_id=other) == 0
    assert [gap.reason for gap in await pending(sessions, other)] == ["admission_missing"]
    assert await balance(sessions) == 0 and await pending(sessions) == []


async def test_missing_admission_preserves_receipt_for_reconciliation(sessions):
    assert not await record(sessions, observation(), admission_key=None)
    assert await balance(sessions) == 0
    gaps = await pending(sessions)
    assert gaps[0].reason == "admission_missing"


@pytest.mark.parametrize("initial_key", [None, "wrong-key"])
@pytest.mark.parametrize("initial_model", [None, "underlying-model"])
async def test_unassociated_receipt_adopts_existing_admission_once(
    sessions, initial_key, initial_model
):
    usage = observation(
        model=ModelRef(provider="selfhosted", id=initial_model) if initial_model else None
    )
    assert not await record(sessions, usage, admission_key=initial_key)
    assert (await pending(sessions))[0].reason == "admission_missing"
    # Model-less usage needs a measured correction with the recovered identity.
    repaired = observation(revision=2 if initial_model is None else 1)
    assert await record(sessions, repaired)
    assert await balance(sessions) == Decimal("-0.004050")
    await admit(sessions, tariff=PRICIER, key="different-admission")
    correction = repaired.model_copy(
        update={"revision": repaired.revision + 1, "output_tokens": 200}
    )
    assert await record(sessions, correction, admission_key="different-admission")
    assert await balance(sessions) == Decimal("-0.005550")
    assert not await record(sessions, correction)
    assert await pending(sessions) == []
    key = contexts.context_key("receipt", "selfhosted-binding", usage.id)
    async with sessions() as db:
        saved = await contexts.read_context(
            db, tenant_id=TENANT, binding_id="selfhosted-binding", key=key
        )
    assert saved["admission"]["admission_key"] == "turn-admission-1"
    assert saved["native_models"]["1"] == (
        usage.model.model_dump(mode="json") if usage.model else None
    )


async def test_a_recovered_admission_charges_the_channel_it_was_admitted_for(sessions):
    """Kept with the reader's own channel, then settled for the one its turn was admitted for."""
    assert not await record(sessions, observation(), admission_key=None, channel_id="fallback")
    charged_to = ChargedTo(platform_user_id="asker", channel_id="admitted", agent_id=None)
    await admit(sessions, key="recovered", charged_to=charged_to)
    assert await record(sessions, observation(), admission_key="recovered", channel_id="fallback")
    async with sessions() as session:
        entries = await session.execute(text("SELECT delta_usd, channel_id FROM tenant_ledger"))
        assert [tuple(each) for each in entries] == [(Decimal("-0.004050"), "admitted")]
    assert await pending(sessions) == []


@pytest.mark.parametrize("lag_ms, expected", [(300, True), (5000, True), (5001, False)])
async def test_harness_clock_lag_uses_frozen_tolerance(sessions, lag_ms, expected):
    usage = observation(observed_at=NOW - timedelta(milliseconds=lag_ms))
    assert await record(sessions, usage) is expected
    assert await balance(sessions) == (Decimal("-0.004050") if expected else 0)
    if not expected:
        assert (await pending(sessions))[0].reason == "admission_after_request"


async def test_wrong_existing_admission_does_not_pin_receipt(sessions):
    other = TARIFF.model_copy(update={"model_id": "other-model"})
    await admit(sessions, tariff=other, key="wrong-existing")
    assert not await record(sessions, observation(), admission_key="wrong-existing")
    assert (await pending(sessions))[0].reason == "model_mismatch"
    assert await record(sessions, observation())
    assert await balance(sessions) == Decimal("-0.004050")


async def test_adoption_cannot_hide_original_request_before_admission(sessions):
    early = observation(observed_at=NOW - timedelta(seconds=10))
    assert not await record(sessions, early, admission_key=None)
    # A later correction timestamp cannot validate an admission made too late
    # for the original request, even if the correction itself is recent.
    assert not await record(sessions, observation(revision=2))
    assert await balance(sessions) == 0
    assert (await pending(sessions))[0].reason == "tariff_context_invalid"
    key = contexts.context_key("receipt", "selfhosted-binding", early.id)
    async with sessions() as db:
        saved = await contexts.read_context(
            db, tenant_id=TENANT, binding_id="selfhosted-binding", key=key
        )
    assert saved["admission"] is None


async def test_concurrent_adoption_settles_once(sessions):
    usage = observation()
    assert not await record(sessions, usage, admission_key=None)
    assert sorted(await asyncio.gather(record(sessions, usage), record(sessions, usage))) == [
        False,
        True,
    ]
    assert await balance(sessions) == Decimal("-0.004050")


async def test_catalog_change_never_changes_admitted_tariff_or_corrections(sessions):
    original = await admit(sessions)
    # Idempotent recovery loads the original admission, even after a catalog change.
    recovered = await admit(sessions, tariff=PRICIER)
    assert recovered == original
    assert recovered.tariff == TARIFF
    usage = observation()
    assert not await record(sessions, usage, infrastructure_usd=None)
    assert await record(sessions, usage)
    assert await balance(sessions) == Decimal("-0.004050")
    assert await record(sessions, usage.model_copy(update={"revision": 2, "output_tokens": 200}))
    assert await balance(sessions) == Decimal("-0.005550")
    assert not await record(sessions, usage)


async def test_a_turns_abilities_come_from_its_admitted_snapshot(sessions):
    plain = TARIFF.model_copy(update={"supports": ("tools",), "input_kinds": ("text",)})
    capable = TARIFF.model_copy(
        update={
            "supports": ("effort", "tools", "web_search"),
            "input_kinds": ("image", "text"),
            "web_search": Decimal("0.01"),
        }
    )
    first = await admit(sessions, tariff=plain, key="abilities-1")
    assert first.tariff.abilities() == ModelAbilities(
        effort=False, web_search=False, input=frozenset({"text"})
    )
    assert capable.abilities() == ModelAbilities(
        effort=True, web_search=True, input=frozenset({"image", "text"})
    )
    unpriced = capable.model_copy(update={"web_search": None})
    assert unpriced.abilities().web_search is False, "a search with no known price is absent"
    retried = await admit(sessions, tariff=capable, key="abilities-1")
    assert retried.tariff.abilities() == first.tariff.abilities(), "a retry reads the snapshot"


async def test_one_tenants_snapshot_never_gives_abilities_to_another_tenants_turn(sessions):
    other = uuid.UUID("87000000-0000-0000-0000-000000000001")
    async with sessions() as db, db.begin():
        await make_tenant(db, id=other)
    await mux_state.PostgresStateStore(sessions).put_binding(
        ProviderBinding(
            id="other-binding",
            thread=ThreadRef(
                channel=ChannelRef(tenant_id=str(other), platform="teams", channel_id="channel"),
                thread_id="thread",
            ),
            provider="selfhosted",
            profile="selfhosted.loop",
            native_refs={"session": "other-session"},
            generation=1,
            config_revision=1,
        ),
        expected_generation=0,
    )
    mine = TARIFF.model_copy(update={"supports": ("effort",)})
    await admit(sessions, tariff=mine, key="abilities-2")
    session = observation().session.model_copy(
        update={"id": "other-session", "tenant_id": str(other)}
    )
    theirs = await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=other,
        binding_id="other-binding",
        session_ref=session,
        admission_key="abilities-2",
        tariff=TARIFF.model_copy(update={"supports": ()}),
    )
    assert theirs.tariff.abilities().effort is False
    assert (await admit(sessions, key="abilities-2")).tariff.abilities().effort is True


async def test_restarted_recorder_uses_persisted_tariff_not_current_catalog(sessions):
    usage = observation(input_cached_tokens=0, output_tokens=20, output_reasoning_tokens=0)
    assert not await record(sessions, usage, infrastructure_usd=None, markup=Decimal(1))
    # Recreate the factory, as recovery does, without retaining an admission object.
    recovered_sessions = async_sessionmaker(sessions.kw["bind"], expire_on_commit=False)
    recovered = await admit(recovered_sessions, tariff=PRICIER)
    assert recovered.tariff == TARIFF
    key = contexts.context_key("receipt", "selfhosted-binding", usage.id)
    async with recovered_sessions() as db:
        saved = await contexts.read_context(
            db, tenant_id=TENANT, binding_id="selfhosted-binding", key=key
        )
    assert saved["admission"]["model_id"] == "underlying-model"
    assert saved["admission"]["tariff"]["as_of"] == "2026-01-01"
    # The receipt association alone suffices; no live settings or key are needed.
    assert await record(recovered_sessions, usage, admission_key=None, markup=Decimal(1))
    assert await balance(recovered_sessions) == Decimal("-0.002200")
    assert not await record(recovered_sessions, usage, admission_key=None, markup=Decimal(1))
    assert await balance(recovered_sessions) == Decimal("-0.002200")


@pytest.mark.parametrize("completeness", ["unknown", "measured"])
@pytest.mark.parametrize(
    ("first_model", "next_model"),
    [("underlying-model", "underlying-model"), (None, "underlying-model")],
)
async def test_corrections_retain_one_accounting_identity(
    sessions, first_model, next_model, completeness
):
    from daimon.core._models import AccountingOutbox
    from mux.state.usage_ledger import OutboxRow
    from sqlalchemy import select

    first = observation(
        completeness=completeness,
        model=ModelRef(provider="selfhosted", id=first_model) if first_model else None,
    )
    assert await record(sessions, first) is (completeness == "measured" and first_model is not None)
    corrected = observation(
        revision=2,
        output_tokens=200,
        model=ModelRef(provider="selfhosted", id=next_model),
    )
    assert await record(sessions, corrected)
    assert await balance(sessions) == Decimal("-0.005550")
    assert not await record(sessions, corrected)
    assert not await record(sessions, first)
    assert await balance(sessions) == Decimal("-0.005550")
    assert await spent(sessions) == pytest.approx(0.0037), "caps count the correction once"
    assert await pending(sessions) == []
    # Keep reported models for audit while native token meters stay untouched.
    key = contexts.context_key("receipt", "selfhosted-binding", first.id)
    async with sessions() as db:
        saved = await contexts.read_context(
            db, tenant_id=TENANT, binding_id="selfhosted-binding", key=key
        )
        bodies = await db.scalars(
            select(AccountingOutbox.row).where(AccountingOutbox.tenant_id == TENANT)
        )
        captured = [OutboxRow.model_validate(body).observation for body in bodies]
    assert len(captured) == 2
    assert all(value.model.id == "underlying-model" for value in captured)
    assert all(value.native_meter == first.native_meter for value in captured)
    assert saved["native_models"]["1"] == (
        first.model.model_dump(mode="json") if first.model else None
    )
    assert saved["native_models"]["2"] == corrected.model.model_dump(mode="json")
    assert first.native_meter == corrected.native_meter == {"request_id": "request-1"}


async def test_rate_change_cannot_reprice_pending_receipt(sessions):
    original = await admit(sessions)
    assert not await record(sessions, observation(), infrastructure_usd=None)
    recovered = await admit(sessions, tariff=PRICIER)
    assert recovered.tariff == original.tariff
    # A newly admitted turn sees the new rate. Old receipts never consult it.
    fresh = await admit(sessions, tariff=PRICIER, key="new-turn")
    assert fresh.tariff.input == Decimal("20")
    assert await record(sessions, observation())
    assert await balance(sessions) == Decimal("-0.004050")
    assert await record(
        sessions, observation(revision=2, output_tokens=200), admission_key="new-turn"
    )
    assert await balance(sessions) == Decimal("-0.005550")


async def test_frozen_infrastructure_cost_wins_over_the_current_one(sessions):
    frozen = TARIFF.model_copy(update={"infrastructure_usd": Decimal("0.001")})
    await admit(sessions, tariff=frozen, key="with-infrastructure")
    assert await record(
        sessions, observation(), admission_key="with-infrastructure", infrastructure_usd=None
    )
    # (0.0027 tokens + 0.001 infrastructure) * 1.5.
    assert await balance(sessions) == Decimal("-0.005550")


async def test_old_snapshot_settles_at_its_old_rates(sessions):
    old = {
        "admission_key": "old-turn",
        "binding_id": "selfhosted-binding",
        "session": observation().session.model_dump(mode="json"),
        "deployment": "acme-production",
        "underlying_model": "underlying-model",
        "tariff_effective_from": "2026-01-01",
        "tariff": {
            "effective_from": "2026-01-01",
            "input": "2",
            "output": "10",
            "cache_read": "0.5",
        },
        "admitted_at": NOW.isoformat(),
        "admission_clock_skew_s": 5,
    }
    async with sessions() as db, db.begin():
        await contexts.create_context(
            db,
            tenant_id=TENANT,
            binding_id="selfhosted-binding",
            key=contexts.context_key("admission", "selfhosted-binding", "old-turn"),
            value=old,
        )
    usage = observation(model=ModelRef(provider="selfhosted", id="acme-production"))
    assert await record(sessions, usage, admission_key="old-turn")
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []
    with pytest.raises(ValidationError):
        SelfhostedTariffAdmission.model_validate({**old, "tariff_effective_from": "2026-02-01"})


async def test_bad_pricing_context_does_not_drop_the_native_receipt(sessions):
    from daimon.core._models import MuxOperation
    from sqlalchemy import select, update

    key = contexts.context_key("admission", "selfhosted-binding", "turn-admission-1")
    async with sessions() as db, db.begin():
        value = await contexts.read_context(
            db, tenant_id=TENANT, binding_id="selfhosted-binding", key=key
        )
        value["tariff"] = {"invalid": True}
        # Simulate corrupted historical tariff metadata, not a fake recorder.
        from mux.state.operations import OperationRecord

        body = await db.scalar(select(MuxOperation.record).where(MuxOperation.key == key))
        saved = OperationRecord.model_validate(body)
        saved = saved.model_copy(update={"result": value})
        await db.execute(
            update(MuxOperation)
            .where(MuxOperation.key == key)
            .values(record=saved.model_dump(mode="json"))
        )
    assert not await record(sessions, observation())
    assert await balance(sessions) == 0
    gaps = await pending(sessions)
    assert gaps[0].reason == "tariff_context_invalid"
    captured = await mux_state.PostgresStateStore(sessions).pending_outbox(limit=10)
    assert captured[0].observation == observation()


@pytest.mark.parametrize("settled_first", [False, True])
@pytest.mark.parametrize("corruption", ["rates", "identity", "changed_identity", "record"])
async def test_corrupt_receipt_tariff_keeps_correction_durable(sessions, settled_first, corruption):
    from daimon.core._models import MuxOperation
    from mux.state.operations import OperationRecord
    from sqlalchemy import select, update

    first = observation()
    assert (
        await record(sessions, first, infrastructure_usd=Decimal(0) if settled_first else None)
        is settled_first
    )
    key = contexts.context_key("receipt", "selfhosted-binding", first.id)
    async with sessions() as db, db.begin():
        body = await db.scalar(select(MuxOperation.record).where(MuxOperation.key == key))
        saved = OperationRecord.model_validate(body)
        if corruption == "record":
            damaged = {"invalid": "operation record"}
        else:
            result = dict(saved.result)
            admission = dict(result["admission"])
            if corruption == "rates":
                admission["tariff"] = {"invalid": True}
            elif corruption == "changed_identity":
                admission["model_id"] = "different-model"
            else:
                del admission["model_id"]
            result["admission"] = admission
            damaged = saved.model_copy(update={"result": result}).model_dump(mode="json")
        await db.execute(update(MuxOperation).where(MuxOperation.key == key).values(record=damaged))
    correction = observation(
        revision=2,
        output_tokens=200,
        native_meter={"request_id": "request-1", "corrected": True},
    )
    assert not await record(sessions, correction)
    assert not await record(sessions, correction)
    assert await balance(sessions) == (Decimal("-0.004050") if settled_first else 0)
    gaps = await pending(sessions)
    assert len(gaps) == 1
    assert gaps[0].revision == 2 and gaps[0].reason == "tariff_context_invalid"
    captured = await mux_state.PostgresStateStore(sessions).pending_outbox(limit=10)
    captured_correction = next(row.observation for row in captured if row.revision == 2)
    assert captured_correction.model == ModelRef(provider="selfhosted", id="underlying-model")
    assert captured_correction.output_tokens == 200
    assert captured_correction.native_meter == correction.native_meter
    # Repairing the saved context can settle the unchanged durable correction.
    async with sessions() as db, db.begin():
        await db.execute(update(MuxOperation).where(MuxOperation.key == key).values(record=body))
    assert await record(sessions, correction)
    assert not await record(sessions, correction)
    assert await balance(sessions) == Decimal("-0.005550")


async def test_midnight_clock_lag_prices_from_frozen_admission_date(sessions, monkeypatch):
    import daimon.core.selfhosted_usage as metering
    from daimon.core._models import AccountingOutbox
    from mux.state.usage_ledger import OutboxRow
    from sqlalchemy import select

    host_at = datetime(2026, 10, 20, 0, 0, 0, 200000, tzinfo=UTC)
    harness_at = datetime(2026, 10, 19, 23, 59, 59, 900000, tzinfo=UTC)

    class MidnightClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return host_at

    monkeypatch.setattr(metering, "datetime", MidnightClock)
    tariff = TARIFF.model_copy(update={"as_of": host_at.date()})
    admitted = await admit(sessions, tariff=tariff, key="midnight")
    assert admitted.tariff.as_of == host_at.date()
    assert admitted.price().checked_on == admitted.price().admitted_on == host_at.date()
    usage = observation(observed_at=harness_at)
    assert await record(sessions, usage, admission_key="midnight")
    assert not await record(sessions, usage, admission_key="midnight")
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []
    corrected = usage.model_copy(update={"revision": 2, "output_tokens": 200})
    assert await record(sessions, corrected, admission_key="midnight")
    assert await balance(sessions) == Decimal("-0.005550")
    async with sessions() as db:
        bodies = await db.scalars(
            select(AccountingOutbox.row).where(AccountingOutbox.tenant_id == TENANT)
        )
        captured = [OutboxRow.model_validate(body).observation for body in bodies]
    assert len(captured) == 2
    assert all(value.observed_at == harness_at for value in captured)


async def test_pagination_reaches_beyond_one_thousand_pending_requests(sessions):
    async with sessions() as db, db.begin():
        for index in range(1005):
            await mux_state.record_usage(
                db,
                "selfhosted-binding",
                observation(
                    id=f"pending-{index:04}",
                    completeness="unknown",
                ),
            )
    async with sessions() as db:
        first = await list_pending_usage(db, tenant_id=TENANT, limit=1000)
        assert first.truncated and first.next_cursor is not None
        assert len(first.rows) == 1000
        second = await list_pending_usage(
            db, tenant_id=TENANT, limit=1000, cursor=first.next_cursor
        )
        assert not second.truncated and second.next_cursor is None
        assert len(second.rows) == 5
        assert len({row.observation_id for row in first.rows + second.rows}) == 1005
        with pytest.raises(ValueError, match="another tenant"):
            await list_pending_usage(db, tenant_id=uuid.UUID(int=87), cursor=first.next_cursor)
        with pytest.raises(ValueError, match="invalid"):
            await list_pending_usage(db, tenant_id=TENANT, cursor="not a cursor")


async def test_bad_row_is_flagged_without_hiding_other_pending_rows(sessions):
    from daimon.core._models import AccountingOutbox
    from sqlalchemy import update

    assert not await record(sessions, observation(), infrastructure_usd=None)
    assert not await record(sessions, observation(id="good-row", completeness="unknown"))
    async with sessions() as db, db.begin():
        await db.execute(
            update(AccountingOutbox)
            .where(
                AccountingOutbox.observation_id == observation().id,
            )
            .values(row={"invalid": "body"})
        )
    async with sessions() as db:
        page = await list_pending_usage(db, tenant_id=TENANT)
    assert len(page.rows) == 2 and page.invalid_rows == 1
    assert {row.reason for row in page.rows} == {"invalid_observation", "usage_unknown"}
    assert next(row for row in page.rows if row.reason == "invalid_observation").session_id is None


def _harness_event(seq, type_, data):
    return {
        "seq": seq,
        "session_id": "session",
        "turn_id": "turn-a",
        "at": NOW.isoformat(),
        "type": type_,
        "data": data,
    }


HARNESS_EVENTS = [
    _harness_event(1, "model_request_started", {"request_id": "r1", "model": "underlying-model"}),
    _harness_event(2, "turn_ended", {"outcome": "interrupted"}),
    # Reported some seconds after the turn ended, once nobody reads the session.
    _harness_event(
        3,
        "usage",
        {
            "request_id": "r1",
            "model": "underlying-model",
            "input_tokens": 1000,
            "cached_input_tokens": 200,
            "output_tokens": 100,
            "reasoning_tokens": 60,
        },
    ),
]


async def _replay(sessions, events, *, after, person, turn_id=None):
    from daimon.core.selfhosted_usage import replay_usage
    from mux.drivers.selfhosted import wire

    async def record_one(value):
        return await record(
            sessions, value, admission_key="selfhosted:turn:turn-a", platform_user_id=person
        )

    return await replay_usage(
        sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        native=observation().session,
        events=[wire.Event.model_validate(event) for event in events],
        after=after,
        record=record_one,
        turn_id=turn_id,
    )


CUT = _harness_event(
    1,
    "error",
    {"kind": "usage_unavailable", "message": "cut", "retryable": False, "request_id": "r1"},
)


@pytest.mark.parametrize("charged", [True, False], ids=["charged", "older-admission"])
@pytest.mark.parametrize("first", [HARNESS_EVENTS[0], CUT], ids=["started", "cut"])
async def test_the_scheduler_bills_usage_the_harness_reported_after_its_turn(
    sessions, monkeypatch, first, charged
):
    """A reply's reader stopped after the request started, or after the harness said a cut
    stream's usage was unavailable; nobody writes there again. The scheduler reads the
    session past its cursor and bills the reply's person once, and a turn reading the same
    events later neither bills again nor moves the cursor back. An admission saved before
    it named whom it bills bills the setup's agent."""
    events = [first, *HARNESS_EVENTS[1:]]
    from types import SimpleNamespace

    from daimon.core import selfhosted_models
    from daimon.core.selfhosted_usage import ChargedTo
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key="selfhosted:turn:turn-a",
        tariff=TARIFF,
        charged_to=ChargedTo(platform_user_id="person-a", channel_id="channel", agent_id="agent")
        if charged
        else None,
    )
    assert await _replay(sessions, events[:1], after=0, person="person-a") == 1
    reads = []

    class Harness:
        async def request(self, method, path, *, session_id, after_seq, **_):
            reads.append((method, path, after_seq))
            return {"events": [e for e in events if e["seq"] > after_seq], "complete": True}

    async def transport(*_):
        return Harness()

    async def setup(*_, **__):
        return SimpleNamespace(infrastructure_usd=Decimal(0), agent_id="setup-agent")

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    monkeypatch.setattr(selfhosted_catalog, "get_setup", setup)
    rereads = SelfhostedRereads()
    run = rereads.run
    assert await run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(seconds=30)) == 0
    assert reads == [], "the reply's own reads come first"
    assert await run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=2)) == 1
    await rereads.wait()
    path = "/v0/sessions/session/events?after_seq=1&if_room=true"
    assert reads == [("GET", path, 1)], "in a slot no reply could need"
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []
    async with sessions() as db:
        rows = await usage_events.list_for_tenant(db, tenant_id=TENANT)
        cursor = await contexts.replay_cursor(db, tenant_id=TENANT, binding_id="selfhosted-binding")
    assert [row.platform_user_id for row in rows] == ["person-a"] and cursor == 3
    assert [row.agent_id for row in rows] == ["agent" if charged else "setup-agent"]
    # A turn that read from the old cursor records nothing twice, and the cursor stays.
    assert await _replay(sessions, events[:2], after=0, person="person-b") == 2
    async with sessions() as db:
        cursor = await contexts.replay_cursor(db, tenant_id=TENANT, binding_id="selfhosted-binding")
    assert cursor == 3 and await balance(sessions) == Decimal("-0.004050")
    assert await run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(hours=1)) == 0


@pytest.mark.parametrize("exempt", [False, True], ids=["paid", "exempt"])
async def test_a_conversations_cost_follows_its_requests_whichever_process_reads_them(
    sessions, monkeypatch, exempt
):
    """A reply's request still unmeasured when it ends shows at the estimate of what it
    sent, marked; the scheduler's later read measures it and the conversation's cost
    follows. One no person pays for writes no usage row and no debit: a mark lists it
    for that read, which clears it."""
    from daimon.core import selfhosted_models
    from daimon.core._models import Account, SelfHostedEnvironmentRecord
    from daimon.core.selfhosted_usage import ChargedTo
    from daimon.core.stores import agent_chat_conversations as conversations
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.stores.domain import SelfHostedSetupRow
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    conversation = uuid.uuid4()
    key = {"tenant_id": TENANT, "conversation_id": conversation}
    async with sessions() as db, db.begin():
        db.add(SelfHostedEnvironmentRecord(id="env", tenant_id=TENANT, name="env", spec={}))
        await db.flush()
        await selfhosted_catalog.upsert_setup(
            db,
            SelfHostedSetupRow(
                tenant_id=TENANT,
                environment_id="env",
                agent_id="setup-agent",
                harness_origin="https://harness.example",
                auth_ref="TOKEN",
                default_model="model",
            ),
        )
        account = Account(tenant_id=TENANT)
        db.add(account)
        await db.flush()
        await conversations.create(
            db,
            **key,
            account_id=account.id,
            external_user_id="person-a",
            agent_id="agent",
            agent_name="helper",
            platform="discord",
            channel_id="channel",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt="mcp-internal-caller" if exempt else None,
            agent_revision="revision",
            title=None,
            now=NOW,
        )
        await conversations.begin_turn(db, **key, turn_id="t1", message="hi", now=NOW)
        await conversations.set_session(db, **key, session_id="session")
    await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key="selfhosted:turn:turn-a",
        tariff=TARIFF,
        charged_to=ChargedTo(
            platform_user_id="person-a", channel_id="channel", agent_id="agent", exempt=exempt
        ),
    )
    started = _harness_event(
        1,
        "model_request_started",
        {"request_id": "r1", "model": "underlying-model", "estimated_input_tokens": 500},
    )
    events = [started, *HARNESS_EVENTS[1:]]
    with TurnObservation(sessions, TENANT, "discord", session_id="session").activate():
        await _replay(sessions, events[:1], after=0, person="person-a", turn_id="turn-a")
    async with sessions() as db, db.begin():
        ended = await conversations.finish_turn(
            db, **key, turn_id="t1", error=None, cost_usd=None, now=NOW
        )
        waiting = await contexts.awaited_usage(
            db,
            seen_since=NOW - timedelta(days=1),
            estimated_since=NOW - timedelta(days=1),
            limit=10,
        )
    assert ended is not None and (ended.cost_usd, ended.cost_estimated) == (
        Decimal("0.001000"),
        True,
    ), "its 500 sent tokens at 2 per million, marked as an estimate"
    assert [w.request_id for w in waiting] == ["selfhosted:session:turn-a:request:r1"]

    class Harness:
        async def request(self, method, path, *, session_id, after_seq, **_):
            return {"events": [e for e in events if e["seq"] > after_seq], "complete": True}

    async def transport(*_):
        return Harness()

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    rereads = SelfhostedRereads()
    assert await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=2)) == 1
    await rereads.wait()
    async with sessions() as db:
        row = await conversations.get(db, **key)
        waiting = await contexts.awaited_usage(
            db,
            seen_since=NOW - timedelta(days=1),
            estimated_since=NOW - timedelta(days=1),
            limit=10,
        )
        rows = await usage_events.list_for_tenant(db, tenant_id=TENANT)
    assert row is not None and (row.cost_usd, row.cost_estimated) == (Decimal("0.002700"), False)
    assert waiting == [], "a measured request is read no more"
    await _replay(sessions, events, after=0, person="person-a", turn_id="turn-a")
    async with sessions() as db:
        again = await conversations.get(db, **key)
    assert again is not None and again.cost_usd == row.cost_usd, "a second read counts nothing"
    assert (len(rows), await balance(sessions)) == ((0, 0) if exempt else (1, Decimal("-0.004050")))


@pytest.mark.parametrize("reply", ["turn-a", "turn-b"])
async def test_a_reply_costs_only_its_own_turns_replayed_usage(sessions, reply):
    """A reply that reads an earlier turn's late report bills it, but not in its own cost."""
    await admit_selfhosted_usage(
        sessionmaker=sessions,
        tenant_id=TENANT,
        binding_id="selfhosted-binding",
        session_ref=observation().session,
        admission_key="selfhosted:turn:turn-a",
        tariff=TARIFF,
    )
    outcome = TurnObservation(sessions, TENANT, "teams", session_id="session")
    with outcome.activate():
        await _replay(sessions, HARNESS_EVENTS, after=0, person="person-a", turn_id=reply)
    assert await balance(sessions) == Decimal("-0.004050")
    expected = Decimal("0.004050") if reply == "turn-a" else None
    assert outcome.billed_cost(Decimal("1.5")) == expected


async def test_a_request_cut_in_a_later_read_than_its_start_stays_pending_without_error(
    sessions,
):
    """The person stops a reply after one read saw its request start; the next read holds
    the cut. Both are the request's unknown revision: the read records it and moves on."""
    await admit(sessions, key="selfhosted:turn:turn-a")
    assert await _replay(sessions, HARNESS_EVENTS[:1], after=0, person="person-a") == 1
    cut = {**CUT, "seq": 2}
    assert await _replay(sessions, [cut], after=1, person="person-a") == 2
    assert [row.reason for row in await pending(sessions)] == ["usage_unknown"], (
        "the cut request stays visible until its usage arrives"
    )


async def test_the_replay_cursor_never_moves_back_under_two_writers(db_clean, db_committing_engine):
    """A reader that holds an older position waits for the newer one, then leaves the cursor."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    where = {"tenant_id": TENANT, "binding_id": "selfhosted-binding"}
    async with sessions() as seed, seed.begin():
        await make_tenant(seed, id=TENANT)
        await contexts.advance_replay_cursor(seed, seq=1, **where)
    async with sessions() as newer, newer.begin():
        await contexts.advance_replay_cursor(newer, seq=10, **where)

        async def older() -> None:
            async with sessions() as db, db.begin():
                await contexts.advance_replay_cursor(db, seq=5, **where)

        task = asyncio.create_task(older())
        await asyncio.sleep(0.3)
    await task
    async with sessions() as db:
        assert await contexts.replay_cursor(db, **where) == 10


async def test_the_scheduler_reads_a_stopped_long_jobs_last_request(sessions, monkeypatch):
    """A long job records its requests itself and keeps no replay cursor; once it stopped,
    the scheduler reads its session from the start."""
    from types import SimpleNamespace

    from daimon.core import selfhosted_models
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
    from mux.drivers.selfhosted import normalize, wire

    started = normalize.usage(wire.Event.model_validate(HARNESS_EVENTS[0]), observation().session)
    await record(sessions, started, admission_key="turn-admission-1")
    reads = []

    class Harness:
        async def request(self, method, path, *, session_id, after_seq, **_):
            reads.append(after_seq)
            return {"events": [e for e in HARNESS_EVENTS if e["seq"] > after_seq], "complete": True}

    async def transport(*_):
        return Harness()

    async def setup(*_, **__):
        return SimpleNamespace(infrastructure_usd=Decimal(0), agent_id="a")

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    monkeypatch.setattr(selfhosted_catalog, "get_setup", setup)
    rereads = SelfhostedRereads()
    assert await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=2))
    await rereads.wait()
    assert reads == [0]
    assert await balance(sessions) == Decimal("-0.004050")
    assert await pending(sessions) == []


async def test_the_scheduler_stops_reading_a_failed_request_once_its_reply_could_end(
    sessions, monkeypatch
):
    """A failed request is never reported: the first read that succeeds after the reply's
    deadline is the last, while a read that fails is retried."""
    from types import SimpleNamespace

    import httpx
    from daimon.core import selfhosted_models
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
    from structlog.testing import capture_logs

    events = [CUT, HARNESS_EVENTS[1]]
    assert await _replay(sessions, events[:1], after=0, person="person-a") == 1
    down, reads = [True], []

    class Harness:
        async def request(self, method, path, *, session_id, after_seq, **_):
            reads.append(after_seq)
            if down[0]:
                raise httpx.ConnectError("unreachable")
            return {"events": [e for e in events if e["seq"] > after_seq], "complete": True}

    async def transport(*_):
        return Harness()

    async def setup(*_, **__):
        return SimpleNamespace(infrastructure_usd=Decimal(0))

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    monkeypatch.setattr(selfhosted_catalog, "get_setup", setup)
    rereads = SelfhostedRereads()
    with capture_logs() as logs:
        for minutes, up in ((40, False), (47, True), (60, True)):
            down[0] = not up
            await rereads.run(sessions, markup=Decimal(1), now=NOW + timedelta(minutes=minutes))
            await rereads.wait()
    assert reads == [1, 1], "a failed read is retried, a late one that succeeds is the last"
    last = [log for log in logs if log["event"] == "selfhosted_late_usage.last_read"]
    assert len(last) == 1, "logged once"
    assert len(await pending(sessions)) == 1, "left pending, never dropped"
    # Hours later a new reply there leaves its own request waiting: it is read.
    later = NOW + timedelta(hours=4)
    newer = {**HARNESS_EVENTS[0], "seq": 3, "at": later.isoformat()}
    newer["data"] = {**newer["data"], "request_id": "r2"}
    events.append(newer)
    assert await _replay(sessions, [newer], after=2, person="person-a") == 3
    await rereads.run(sessions, markup=Decimal(1), now=later + timedelta(minutes=2))
    await rereads.wait()
    assert reads == [1, 1, 3], "a newer request on an ended binding starts fresh"


async def test_the_scheduler_reads_in_the_background_one_read_per_request(sessions, monkeypatch):
    """A slow harness never holds the scheduler's pass, and a read still running is not
    started again."""
    from daimon.core.turn import selfhosted_late_usage

    assert await _replay(sessions, HARNESS_EVENTS[:1], after=0, person="person-a") == 1
    release, tried = asyncio.Event(), []

    async def reread(*args, **_):
        tried.append(args)
        await release.wait()
        return True

    monkeypatch.setattr(selfhosted_late_usage, "reread", reread)
    rereads = selfhosted_late_usage.SelfhostedRereads()
    for minutes in (2, 3):
        now = NOW + timedelta(minutes=minutes)
        async with asyncio.timeout(5):
            assert await rereads.run(sessions, markup=Decimal(1), now=now) == (minutes == 2)
        await asyncio.sleep(0)
    release.set()
    await rereads.wait()
    assert len(tried) == 1


async def test_the_scheduler_gives_up_on_unreported_usage_after_a_day(sessions, monkeypatch):
    from daimon.core.turn import selfhosted_late_usage
    from structlog.testing import capture_logs

    assert await _replay(sessions, HARNESS_EVENTS[:1], after=0, person="person-a") == 1
    tried = []

    async def reread(*args, **_):
        tried.append(args)
        return True

    monkeypatch.setattr(selfhosted_late_usage, "reread", reread)
    rereads = selfhosted_late_usage.SelfhostedRereads()
    with capture_logs() as logs:
        for hours in (25, 26):
            now = NOW + timedelta(hours=hours)
            assert await rereads.run(sessions, markup=Decimal(1), now=now) == 0
    assert tried == [], "never read once given up"
    gave_up = [log for log in logs if log["event"] == "selfhosted_late_usage.gave_up"]
    assert len(gave_up) == 1, "logged once"
    assert len(await pending(sessions)) == 1, "left pending, never dropped"


async def marked(sessions):
    from daimon.core._models import UsageEvent
    from sqlalchemy import select

    async with sessions() as db:
        return list(await db.scalars(select(UsageEvent.estimated)))


async def awaited(sessions, now=NOW):
    async with sessions() as db:
        found = await contexts.awaited_usage(
            db,
            seen_since=now - timedelta(days=2),
            estimated_since=now - timedelta(days=1),
            limit=10,
        )
    return [(each.request_id, each.estimated) for each in found]


@pytest.mark.parametrize("named", [True, False], ids=["named", "unnamed"])
async def test_an_estimate_naming_its_generation_is_awaited_until_its_record(sessions, named):
    meter = {"request_id": "request-1"} | ({"generation_id": "gen-1"} if named else {})
    estimate = observation(revision=2, estimated=True, native_meter=meter, output_tokens=0)
    assert await record(sessions, estimate.model_copy(update={"output_reasoning_tokens": 0}))
    assert await awaited(sessions) == ([(estimate.id, True)] if named else [])
    assert await record(sessions, observation(revision=3, native_meter=meter))
    assert await awaited(sessions) == []
    assert await balance(sessions) == Decimal("-0.004050"), "the record replaces the estimate"


def _estimate_then_record():
    named = {"request_id": "r1", "model": "underlying-model", "generation_id": "gen-1"}
    started = {**named, "estimated_input_tokens": 500}
    estimate = {
        **named,
        "input_tokens": 500,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "reasoning_tokens": 0,
        "estimated": True,
    }
    return [
        _harness_event(1, "model_request_started", started),
        _harness_event(2, "usage", estimate),
        _harness_event(3, "turn_ended", {"outcome": "interrupted"}),
        _harness_event(4, "usage", {**HARNESS_EVENTS[2]["data"], "generation_id": "gen-1"}),
    ]


def _harness(monkeypatch, events):
    """The scheduler's harness serving `events`, and the reads it saw."""
    from types import SimpleNamespace

    from daimon.core import selfhosted_models
    from daimon.core.stores import selfhosted_catalog

    reads = []

    class Harness:
        async def request(self, method, path, *, session_id, after_seq, **_):
            reads.append(after_seq)
            return {"events": [e for e in events if e["seq"] > after_seq], "complete": True}

    async def transport(*_):
        return Harness()

    async def setup(*_, **__):
        return SimpleNamespace(infrastructure_usd=Decimal(0), agent_id="a")

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    monkeypatch.setattr(selfhosted_catalog, "get_setup", setup)
    return reads


async def test_the_scheduler_reads_on_until_the_record_replaces_an_estimate(sessions, monkeypatch):
    """Past the reply's deadline a request billed by an estimate naming its generation is
    still read; the record that appears later settles it, and nothing more is read."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit(sessions, key="selfhosted:turn:turn-a")
    events = _estimate_then_record()
    assert await _replay(sessions, events[:3], after=0, person="person-a") == 3
    assert await balance(sessions) == Decimal("-0.001500")
    served = events[:3]
    reads, rereads = _harness(monkeypatch, served), SelfhostedRereads()
    for minutes in (50, 52, 54):
        if minutes == 52:
            served.append(events[3])  # the gateway's record reached the harness
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=minutes))
        await rereads.wait()
    assert reads == [3, 3]
    assert await balance(sessions) == Decimal("-0.004050")
    assert await awaited(sessions) == []
    assert await marked(sessions) == [False], "the record replaces the estimate"


@pytest.mark.parametrize("ends", ["gave_up", "last_read"])
async def test_a_request_never_reported_is_billed_its_estimate_once(sessions, monkeypatch, ends):
    """When the scheduler stops waiting on a request still unknown, its estimate is billed,
    marked; a later pass, or the harness's own estimate, bills nothing more."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit(sessions, key="selfhosted:turn:turn-a")
    started = _estimate_then_record()[0]
    assert await _replay(sessions, [started], after=0, person="person-a") == 1
    reads, rereads = _harness(monkeypatch, [started]), SelfhostedRereads()
    first = timedelta(hours=25) if ends == "gave_up" else timedelta(minutes=50)
    for at in (first, first + timedelta(hours=2)):
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + at)
        await rereads.wait()
    assert reads == ([] if ends == "gave_up" else [1])
    assert await balance(sessions) == Decimal("-0.001500")
    assert await pending(sessions) == [] and await marked(sessions) == [True]
    late = _estimate_then_record()[1]
    late["data"] = {**late["data"], "output_tokens": 40}  # counted from a cut stream
    assert await _replay(sessions, [late], after=1, person="person-a") == 2
    assert await balance(sessions) == Decimal("-0.001500"), "a second estimate adds nothing"


def _closed_then_reported():
    """A request the harness closed with its estimate, then reported: that estimate (the
    output it saw, the generation it named), then the gateway's record."""
    named = {"request_id": "r1", "model": "underlying-model"}
    estimate = {"input_tokens": 500, "output_tokens": 40}
    closure = {
        "kind": "usage_unavailable",
        "request_id": "r1",
        "message": "cut",
        "retryable": False,
        "estimate": estimate,
        "generation_id": "gen-1",
    }
    usage = {**named, **estimate, "cached_input_tokens": 0, "reasoning_tokens": 0}
    return [
        _harness_event(1, "model_request_started", {**named, "estimated_input_tokens": 500}),
        _harness_event(2, "error", closure),
        _harness_event(3, "turn_ended", {"outcome": "interrupted"}),
        _harness_event(4, "usage", {**usage, "estimated": True, "generation_id": "gen-1"}),
        _harness_event(5, "usage", {**HARNESS_EVENTS[2]["data"], "generation_id": "gen-1"}),
    ]


@pytest.mark.parametrize("read", ["together", "apart"])
@pytest.mark.parametrize("reports", [True, False], ids=["reports", "never_reports"])
async def test_a_request_the_harness_closed_is_billed_the_harnesss_estimate(
    sessions, monkeypatch, read, reports
):
    """Past the reply's deadline the scheduler bills no estimate of its own for a request
    the harness closed with one: it reads on, the harness's estimate (output seen) is billed,
    and the gateway's record still replaces it. A harness that never reports is billed its
    estimate when the wait ends."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit(sessions, key="selfhosted:turn:turn-a")
    events = _closed_then_reported()
    for batch in [events[:3]] if read == "together" else [events[:1], events[1:3]]:
        await _replay(sessions, batch, after=batch[0]["seq"] - 1, person="person-a")
    served = events[:3]
    reads, rereads = _harness(monkeypatch, served), SelfhostedRereads()
    steps = [(50, None), (52, 3), (54, 4)] if reports else [(50, None), (60 * 25, None)]
    for minutes, more in steps:
        if more is not None:
            served.append(events[more])
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=minutes))
        await rereads.wait()
        if minutes == 50:
            assert await balance(sessions) == 0, "the harness reports it"
        if minutes == 52:
            assert await balance(sessions) == Decimal("-0.002100"), "the harness's estimate"
    assert await pending(sessions) == []
    if reports:
        assert reads == [3, 3, 4]
        assert await balance(sessions) == Decimal("-0.004050"), "the record replaces it"
        assert await marked(sessions) == [False]
    else:
        assert await balance(sessions) == Decimal("-0.002100")
        assert await marked(sessions) == [True]


async def test_a_closed_request_the_harness_never_reports_is_read_briefly(sessions, monkeypatch):
    """The harness reports a request it closed within seconds, or when its container next
    starts; one still silent a few minutes past the reply's end is billed its estimate
    and read no more, not re-read for a day (each read can start a container)."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit(sessions, key="selfhosted:turn:turn-a")
    served = _closed_then_reported()[:3]
    assert await _replay(sessions, served, after=0, person="person-a") == 3
    reads, rereads = _harness(monkeypatch, served), SelfhostedRereads()
    minutes = [*range(1, 120), *range(120, 25 * 60, 30)]
    ended = None
    for minute in minutes:
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=minute))
        await rereads.wait()
        if minute == 119:
            ended = len(reads)
    assert 2 <= ended <= 8 and len(reads) == ended, "read for minutes, not for a day"
    assert await balance(sessions) == Decimal("-0.002100")
    assert await awaited(sessions, NOW + timedelta(minutes=119)) == []


async def test_a_closure_recorded_without_its_start_is_billed_its_own_estimate(
    sessions, monkeypatch
):
    """A closure the replay met first (its start was skipped) holds no sent count of its own;
    the scheduler bills the closure's counts when the wait ends."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    await admit(sessions, key="selfhosted:turn:turn-a")
    closure = _closed_then_reported()[1]
    assert await _replay(sessions, [closure], after=1, person="person-a") == 2
    _harness(monkeypatch, [closure])
    await SelfhostedRereads().run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(hours=25))
    assert await balance(sessions) == Decimal("-0.002100")
    assert await marked(sessions) == [True]


async def test_an_estimate_is_read_past_the_harnesss_last_lookup_then_no_more(
    sessions, monkeypatch
):
    """The harness asks for the record last a day after the estimate, so the scheduler reads
    a little past that; then the estimate leaves the pass, never crowding out an older
    request still unknown, which is billed its estimate when its wait ends."""
    from daimon.core.turn import selfhosted_late_usage

    meter = {"request_id": "request-2", "generation_id": "gen-1"}
    estimate = observation(
        id="selfhosted:request:request-2",
        revision=2,
        estimated=True,
        native_meter=meter,
        observed_at=NOW + timedelta(hours=4),
    )
    unknown = observation(
        completeness="unknown",
        native_meter={"request_id": "request-1", "estimated_input_tokens": 500},
    )
    assert await record(sessions, estimate)
    await record(sessions, unknown)
    _harness(monkeypatch, [])
    tried = []

    async def reread(_, waiting, **__):
        tried.append(waiting.request_id)
        return True

    monkeypatch.setattr(selfhosted_late_usage, "reread", reread)
    monkeypatch.setattr(selfhosted_late_usage, "PASS_ROWS", 1)
    rereads = selfhosted_late_usage.SelfhostedRereads()
    await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(hours=28, minutes=10))
    await rereads.wait()
    assert tried == [estimate.id], "read past a day"
    await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(hours=30))
    assert tried == [estimate.id]
    assert await pending(sessions) == [], "the older request is billed"
    assert await balance(sessions) == Decimal("-0.005550")


async def test_a_billed_estimate_is_read_a_few_times_a_day_and_never_from_a_full_pool(
    sessions, monkeypatch
):
    """Each read may start the conversation's container, so an estimate is read in a few pairs
    over the day, only in a free slot, and a full pool's refusal uses up none of them."""
    from daimon.core import selfhosted_models
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
    from mux.errors import ProviderError

    await admit(sessions, key="selfhosted:turn:turn-a")
    assert await _replay(sessions, _estimate_then_record()[:3], after=0, person="person-a") == 3
    _harness(monkeypatch, [])
    paths, read, full = [], [], range(30, 100)

    class Harness:
        async def request(self, method, path, **_):
            paths.append(path)
            if minute in full:
                raise ProviderError("rate_limited", retryable=True, native_error_code="pool_full")
            read.append(minute)
            return {"events": [], "complete": True}

    async def transport(*_):
        return Harness()

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    rereads = SelfhostedRereads()
    for minute in range(1, 26 * 60):
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=minute))
        await rereads.wait()
    assert len(read) == 8 and read[:2] == [1, 3] and read[2] >= 100, read
    assert len([a for a, b in zip([-60, *read], read, strict=False) if b - a > 15]) == 4
    assert len(paths) - len(read) <= 8, "a full pool is asked every ten minutes"
    assert all(path.endswith("&if_room=true") for path in paths)


async def test_an_unmeasured_request_takes_a_replys_slot_only_in_its_last_hour(
    sessions, monkeypatch
):
    """A session the harness refuses, or a pool with no room, is asked again all day."""
    from daimon.core import selfhosted_models
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads
    from mux.errors import ProviderError

    assert await _replay(sessions, HARNESS_EVENTS[:1], after=0, person="person-a") == 1
    _harness(monkeypatch, [])
    paths = {}

    class Harness:
        async def request(self, method, path, **_):
            paths[minute] = path
            raise ProviderError("rate_limited", retryable=True, native_error_code="pool_full")

    async def transport(*_):
        return Harness()

    monkeypatch.setattr(selfhosted_models, "harness_transport", transport)
    rereads = SelfhostedRereads()
    for minute in range(1, 25 * 60):
        await rereads.run(sessions, markup=Decimal("1.5"), now=NOW + timedelta(minutes=minute))
        await rereads.wait()
    taking = [minute for minute, path in paths.items() if not path.endswith("&if_room=true")]
    assert 0 < len(taking) <= 6 and min(taking) > 23 * 60, taking
    assert len(paths) <= 24 * 6, "every ten minutes"


@pytest.mark.timeout(5)
async def test_waiting_for_rereads_yields_to_a_finished_reads_removal(sessions):
    """A read can be done while the callback that forgets it is still queued."""
    from daimon.core.turn.selfhosted_late_usage import SelfhostedRereads

    assert await _replay(sessions, HARNESS_EVENTS[:1], after=0, person="person-a") == 1
    rereads = SelfhostedRereads()
    now = NOW + timedelta(minutes=2)
    assert await rereads.run(sessions, markup=Decimal(1), now=now, environ={}) == 1
    (task,) = [
        task
        for task in asyncio.all_tasks()
        if task.get_coro().__qualname__ == "SelfhostedRereads._read"
    ]
    while not task.done():
        await asyncio.sleep(0)
    await rereads.wait()
