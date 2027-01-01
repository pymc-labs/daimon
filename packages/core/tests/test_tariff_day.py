"""Usage is debited, and its spend read, at the tariff of the day it was observed.

Gemini 3.8 Flash costs 0.75/3.75/0.075 USD per 1M input/output/cached tokens through
2026-12-31 and twice that from 2027-01-01. Gemini 4 Neon costs 3/15/0.15, and from
2027-01-12 also 3.75 per 1M cache-write tokens. The day is the UTC day of the first reading
stored, until money is booked: then it is the day of the first ledger entry, for good.

The drain runs on the real day, which is after Flash's change: the price it holds is not the
one December usage is charged at.
"""

import ast
import json
import re
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest
from daimon.core import pricing, usage_recording
from daimon.core.accounting_outbox import apply_usage_outbox, record_observation_usage
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.stores import (
    mux_state,
    spend_allowances,
    tenant_ledger,
    thread_sessions,
    usage_events,
)
from daimon.core.stores.accounting_outbox import list_pending_usage, pending_revision
from daimon.core.stores.model_spend import provider_spend_today
from daimon.core.turn.daily_model_cap import ProviderCeiling
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini_prepare import _settle_hold
from daimon.core.turn.host_spend_cap import priced_cents
from daimon.core.turn.outcomes import TurnObservation
from daimon.core.usage_outbox_drain import drain_pending_usage
from daimon.core.usage_recording import record_provider_usage
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.ids import ModelRef, ResourceRef
from mux.contracts.usage import UsageObservation
from mux.errors import ScopeViolation
from sqlalchemy import text

from .native_usage_support import seed_binding
from .native_usage_support import sm as sm

FLASH, NEON = "gemini-3.8-flash", "gemini-4-neon"
ROOT = Path(__file__).resolve().parents[3]


def at(month: int, day: int, hour: int = 12, minute: int = 0) -> datetime:
    return datetime(2027 if month < 6 else 2026, month, day, hour, minute, tzinfo=UTC)


def observed(session: ResourceRef, model: str, when: datetime, /, **changes) -> UsageObservation:
    """1M input tokens, 200k of them cached, and 100k output tokens."""
    fields = dict(
        id="gemini:i1:usage",
        revision=1,
        session=session,
        model=ModelRef(provider="gemini", id=model),
        turn_id="turn",
        grain="turn",
        basis="cumulative",
        input_tokens=1_000_000,
        input_cached_tokens=200_000,
        output_tokens=100_000,
        observed_at=when,
        completeness="measured",
        final=True,
    )
    return UsageObservation.model_validate(fields | changes)


def session_of(binding) -> ResourceRef:
    return ResourceRef(
        id=binding.native_refs["session"],
        kind="session",
        provider="gemini",
        account_scope_id="project",
        tenant_id=binding.thread.channel.tenant_id,
        account_id=binding.legacy_account_id,
    )


async def keep_pending(
    sm, binding, usage: UsageObservation, *, person="tester", channel="channel"
) -> None:
    """Record usage whose debit waits: its price was not known when it was seen."""
    async with sm.begin() as db:
        assert not await record_observation_usage(
            db,
            binding_id=binding.id,
            observation=usage,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            platform_user_id=person,
            pricing=None,
            provider_price=None,
            infrastructure_usd=Decimal(0),
            billing_grain="turn",
            channel_id=channel,
        ), "expected the debit to wait"


async def older_release_stored(sm, usage: UsageObservation, body: dict) -> None:
    """Leave the stored `usage` as an older release wrote it."""
    async with sm.begin() as db:
        for column, table in (("applied", "usage_observation"), ("row", "accounting_outbox")):
            await db.execute(
                text(
                    f"UPDATE {table} "
                    f"SET {column} = jsonb_set({column}, '{{observation}}', CAST(:body AS jsonb)) "
                    "WHERE observation_id = :id AND revision = :revision"
                ),
                {"body": json.dumps(body), "id": usage.id, "revision": usage.revision},
            )


async def settle_live(
    sm, binding, usage: UsageObservation, price, *, person="tester", channel="channel", agent=None
) -> bool:
    return await record_provider_usage(
        sessionmaker=sm,
        binding_id=binding.id,
        observation=usage,
        tenant_id=UUID(binding.thread.channel.tenant_id),
        platform_user_id=person,
        provider_price=price,
        infrastructure_usd=Decimal(0),
        billing_grain="turn",
        channel_id=channel,
        agent_id=agent,
    )


async def debits_and_read(sm, binding) -> tuple[list[Decimal], float]:
    """Each debit in USD, and the spend the reads show for the workspace."""
    tenant_id = UUID(binding.thread.channel.tenant_id)
    async with sm() as db:
        deltas = (await db.scalars(text("SELECT delta_usd FROM tenant_ledger ORDER BY id"))).all()
        spend = await usage_events.cost_for_tenant_since(
            db, tenant_id=tenant_id, since=datetime(2026, 1, 1, tzinfo=UTC)
        )
    return [-delta for delta in deltas if delta], spend


@pytest.mark.parametrize(
    ("model", "seen", "usd"),
    [
        # 800k x 0.75 + 200k x 0.075 + 100k x 3.75, per 1M
        pytest.param(FLASH, at(12, 31), "0.990000", id="flash-day-before"),
        pytest.param(FLASH, at(12, 31, 23, 59), "0.990000", id="flash-2359"),
        # 800k x 1.50 + 200k x 0.15 + 100k x 7.50
        pytest.param(FLASH, at(1, 1, 0, 1), "1.980000", id="flash-after"),
        # 800k x 3 + 200k x 0.15 + 100k x 15
        pytest.param(NEON, at(1, 11, 23, 59), "3.930000", id="neon-before"),
    ],
)
async def test_usage_drained_later_is_debited_once_at_its_own_days_tariff(sm, model, seen, usd):
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), model, seen)
    await keep_pending(sm, binding, usage)

    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 1
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 0, "debited once"
    debits, spend = await debits_and_read(sm, binding)
    assert debits == [Decimal(usd)]
    assert spend == pytest.approx(float(usd)), "the spend read agrees with the debit"


@pytest.mark.parametrize(
    ("model", "began", "seen", "written", "usd"),
    [
        pytest.param(FLASH, at(12, 31), at(12, 31, 23, 59), None, "0.990000", id="flash-2359"),
        pytest.param(FLASH, at(12, 31), at(1, 1, 0, 1), None, "1.980000", id="flash-0001"),
        # 700k x 3 + 200k x 0.15 + 100k written x 3.75 + 100k x 15
        pytest.param(NEON, at(1, 11), at(1, 12, 0, 1), 100_000, "4.005000", id="neon-0001"),
    ],
)
async def test_a_turn_that_ends_past_midnight_settles_at_the_day_it_was_observed(
    sm, model, began, seen, written, usd
):
    """The turn holds the tariff of its first minute; its row is stored after the change."""
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), model, seen, input_cache_write_tokens=written)
    held = pricing.provider_price_on(model, began.date())
    assert await settle_live(sm, binding, usage, held), "settled at once, not left pending"
    debits, spend = await debits_and_read(sm, binding)
    assert (debits, spend) == ([Decimal(usd)], pytest.approx(float(usd)))


async def test_a_correction_read_after_the_change_keeps_the_first_days_tariff(sm):
    """Half the output was seen at 23:59 and the rest at 00:01: one turn, one tariff."""
    binding = await seed_binding(sm)
    session = session_of(binding)
    first = observed(session, FLASH, at(12, 31, 23, 59), output_tokens=50_000, final=False)
    last = observed(session, FLASH, at(1, 1, 0, 1), revision=2)
    for usage in (first, last):
        held = pricing.provider_price_on(FLASH, usage.observed_at.date())
        assert await settle_live(sm, binding, usage, held)
    debits, spend = await debits_and_read(sm, binding)
    # 50k output tokens less is 0.1875 less.
    assert sorted(debits) == [Decimal("0.187500"), Decimal("0.802500")]
    assert spend == pytest.approx(0.99)


@pytest.mark.parametrize(
    ("model", "seen", "changes"),
    [
        pytest.param(FLASH, at(12, 31), {"completeness": "unknown"}, id="unknown"),
        pytest.param(FLASH, at(12, 31), {"completeness": "partial"}, id="partial"),
        pytest.param(NEON, datetime(2026, 11, 23, tzinfo=UTC), {}, id="no-tariff-that-day"),
    ],
)
async def test_usage_that_cannot_be_priced_stays_pending_and_undebited(sm, model, seen, changes):
    binding = await seed_binding(sm)
    await keep_pending(sm, binding, observed(session_of(binding), model, seen, **changes))
    assert await drain_pending_usage(sm, markup=Decimal(1)) == (0, Decimal(0))
    assert await debits_and_read(sm, binding) == ([], 0.0)
    async with sm() as db:
        waiting = "SELECT count(*) FROM accounting_outbox WHERE applied_at IS NULL"
        assert await db.scalar(text(waiting)) == 1


async def test_a_side_call_reads_at_the_rates_it_was_debited(sm, monkeypatch):
    """Its one instant picks its rates and dates both its rows, whenever they are stored."""
    binding = await seed_binding(sm)
    seen = at(12, 31, 23, 59)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return seen

    monkeypatch.setattr(usage_recording, "datetime", Clock)  # patch-ok: only the time
    cost = await usage_recording.record_auxiliary_usage(
        purpose="thread_naming",
        sessionmaker=sm,
        tenant_id=UUID(binding.thread.channel.tenant_id),
        platform_user_id="tester",
        model_id=FLASH,
        input_tokens=800_000,
        output_tokens=100_000,
        cache_read_input_tokens=200_000,
        provider="gemini",
        channel_id="channel",
    )
    assert cost == pytest.approx(0.99)
    assert await debits_and_read(sm, binding) == ([Decimal("0.990000")], pytest.approx(0.99))
    assert await ledger_by_period(sm) == {seen: Decimal("0.990000")}
    assert await row_times(sm) == [seen]


async def row_times(sm) -> list[datetime]:
    async with sm() as db:
        found = await db.scalars(text("SELECT occurred_at FROM usage_events ORDER BY occurred_at"))
        return list(found.all())


async def test_a_correction_redates_the_row_an_older_version_stored_late(sm):
    """It dated a row when it stored it: just after midnight here, for December usage."""
    touched, untouched = await seed_binding(sm), await seed_binding(sm)
    stored = at(1, 1, 0, 2)
    half = dict(output_tokens=50_000, final=False)
    for binding in (touched, untouched):
        usage = observed(session_of(binding), FLASH, at(12, 31, 23, 59), **half)
        price = pricing.provider_price_on(FLASH, date(2026, 12, 31))
        assert await settle_live(sm, binding, usage, price)
    async with sm.begin() as db:
        await db.execute(text("UPDATE usage_events SET occurred_at = :at"), {"at": stored})

    last = observed(session_of(touched), FLASH, at(1, 1, 0, 3), revision=2)
    today = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert await settle_live(sm, touched, last, today)

    assert await row_times(sm) == [at(12, 31, 23, 59), stored], "only the corrected row moves"
    async with sm() as db:
        owner = {"tenant": UUID(touched.thread.channel.tenant_id)}
        debited = await db.scalar(
            text("SELECT -sum(delta_usd) FROM tenant_ledger WHERE tenant_id = :tenant"), owner
        )
        spend = await usage_events.cost_for_tenant_since(
            db, tenant_id=owner["tenant"], since=datetime(2026, 1, 1, tzinfo=UTC)
        )
    assert debited == Decimal("0.990000") and spend == pytest.approx(0.99)


async def test_a_copy_of_a_redated_row_moves_with_it(sm):
    """An eval's usage is copied to its workspace. An older version dated the first reading when
    it stored it, after midnight; the correction moves the row, and the next copy follows."""
    binding, workspace = await seed_binding(sm), await seed_binding(sm)
    session, seen, stored = session_of(binding), at(12, 31, 23, 59), at(1, 1, 0, 2)
    source, target = (UUID(each.thread.channel.tenant_id) for each in (binding, workspace))

    async def copied() -> list[tuple[list[datetime], float]]:
        """The dates and the spend read of the source and of its copy, after one more copy."""
        async with sm.begin() as db:
            await usage_events.copy_channel_events(
                db,
                tenant_id=source,
                channel_id="channel",
                to_tenant_id=target,
                platform_user_id="starter",
                prefix="eval:",
            )
        async with sm() as db:
            return [
                (
                    [
                        row.occurred_at
                        for row in await usage_events.list_for_tenant(db, tenant_id=t)
                    ],
                    await usage_events.cost_for_tenant_since(
                        db, tenant_id=t, since=datetime(2026, 1, 1, tzinfo=UTC)
                    ),
                )
                for t in (source, target)
            ]

    half = observed(session, FLASH, seen, output_tokens=50_000, final=False)
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert await settle_live(sm, binding, half, january)
    async with sm.begin() as db:
        await db.execute(text("UPDATE usage_events SET occurred_at = :at"), {"at": stored})
    # 800k x 1.50 + 200k x 0.15 + 50k x 7.50, per 1M: January's price, by the row's date
    assert await copied() == [([stored], pytest.approx(1.605))] * 2

    last = observed(session, FLASH, at(1, 1, 0, 3), revision=2)
    assert await settle_live(sm, binding, last, january)
    assert await copied() == [([seen], pytest.approx(0.99))] * 2, "one copy, at December's price"


@pytest.mark.parametrize(
    ("seen", "usd"),
    [
        pytest.param("2027-01-01T07:59:00+08:00", "0.990000", id="east-before"),
        pytest.param("2027-01-01T08:00:00+08:00", "1.980000", id="east-after"),
        pytest.param("2026-12-31T18:59:00-05:00", "0.990000", id="west-before"),
        pytest.param("2026-12-31T19:00:00-05:00", "1.980000", id="west-after"),
    ],
)
@pytest.mark.parametrize("held_on", [date(2026, 12, 31), date(2027, 1, 1)], ids=["old", "new"])
async def test_the_day_is_the_utc_day_whatever_the_offset(sm, seen, usd, held_on):
    """Settled once, whichever tariff the turn holds."""
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), FLASH, datetime.fromisoformat(seen))
    assert await settle_live(sm, binding, usage, pricing.provider_price_on(FLASH, held_on))
    debits, spend = await debits_and_read(sm, binding)
    assert (debits, spend) == ([Decimal(usd)], pytest.approx(float(usd)))


async def test_a_time_without_an_offset_is_refused(sm):
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), FLASH, datetime(2026, 12, 31, 23, 59))
    price = pricing.provider_price_on(FLASH, date(2026, 12, 31))
    with pytest.raises(ValueError, match="offset"):
        await settle_live(sm, binding, usage, price)
    assert await debits_and_read(sm, binding) == ([], 0.0)


async def test_a_changed_copy_of_a_listed_price_never_bills(sm):
    """Only a price admitted with its turn stands; its row keeps what it settled at."""
    listed = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert listed is not None
    dearer = replace(listed, input=Decimal("1.60"))
    admitted = replace(dearer, admitted_on=date(2027, 1, 1))
    # 800k x 1.50 against 800k x 1.60, each + 200k x 0.15 + 100k x 7.50
    for price, usd in ((dearer, "1.980000"), (admitted, "2.060000")):
        binding = await seed_binding(sm)
        usage = observed(session_of(binding), FLASH, at(1, 1))
        assert await settle_live(sm, binding, usage, price)
        async with sm() as db:
            tenant_id = UUID(binding.thread.channel.tenant_id)
            debited = await db.scalar(
                text("SELECT -sum(delta_usd) FROM tenant_ledger WHERE tenant_id = :id"),
                {"id": tenant_id},
            )
            spend = await usage_events.cost_for_tenant_since(
                db, tenant_id=tenant_id, since=datetime(2026, 1, 1, tzinfo=UTC)
            )
        assert (debited, spend) == (Decimal(usd), pytest.approx(float(usd)))


@pytest.mark.parametrize("held_on", [date(2027, 1, 11), date(2027, 1, 12)], ids=["turn", "later"])
async def test_cache_writes_the_first_days_tariff_cannot_price_wait_for_reconciliation(sm, held_on):
    """Read on January 11, corrected on the 12th to report cache writes: no price, no guess."""
    binding = await seed_binding(sm)
    session, tenant_id = session_of(binding), UUID(binding.thread.channel.tenant_id)
    first = observed(session, NEON, at(1, 11, 23, 59), final=False)
    last = observed(session, NEON, at(1, 12, 0, 1), revision=2, input_cache_write_tokens=100_000)
    assert await settle_live(sm, binding, first, pricing.provider_price_on(NEON, date(2027, 1, 11)))
    held = pricing.provider_price_on(NEON, held_on)
    turn = TurnObservation(sm, tenant_id, "discord")
    with turn.activate():
        assert not await settle_live(sm, binding, last, held), "kept, not raised into the turn"
    await _settle_hold(Holds(), last, held)
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 0

    # 800k x 3 + 200k x 0.15 + 100k x 15: the first reading's debit stands.
    assert await debits_and_read(sm, binding) == ([Decimal("3.930000")], pytest.approx(3.93))
    async with sm() as db:
        waiting = await list_pending_usage(db, tenant_id=tenant_id)
    assert [(row.observation_id, row.revision, row.reason) for row in waiting.rows] == [
        ("gemini:i1:usage", 2, "reconciliation_required")
    ]


def stored_by_main(binding, seen: str, *, id: str, revision: int = 1, final: bool = True) -> dict:
    """The observation of `observed`, as an older release stores it."""
    return {
        "id": id,
        "revision": revision,
        "native_revision": None,
        "session": {
            "id": binding.native_refs["session"],
            "kind": "session",
            "provider": "gemini",
            "account_scope_id": "project",
            "tenant_id": binding.thread.channel.tenant_id,
            "account_id": binding.legacy_account_id,
        },
        "turn_id": "turn",
        "thread_id": None,
        "model": {"provider": "gemini", "id": "gemini-3.8-flash", "options": {}},
        "grain": "turn",
        "basis": "cumulative",
        "input_tokens": 1_000_000,
        "input_cached_tokens": 200_000,
        "input_cache_write_tokens": None,
        "output_tokens": 100_000,
        "output_reasoning_tokens": None,
        "native_meter": {},
        "completeness": "measured",
        "observed_at": seen,
        "covers": [],
    } | ({"final": True} if final else {})


@pytest.mark.parametrize(
    ("seen", "usd"), [("2026-12-31T23:59:00Z", "0.990000"), ("2027-01-01T00:01:00Z", "1.980000")]
)
@pytest.mark.parametrize("before_columns", [False, True], ids=["columns", "json-only"])
async def test_a_row_an_older_release_stored_is_priced_on_its_own_observed_day(
    sm, seen, usd, before_columns
):
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), FLASH, at(1, 2), id="old")
    await keep_pending(sm, binding, usage)
    await older_release_stored(sm, usage, stored_by_main(binding, seen, id="old"))
    async with sm.begin() as db:
        columns = "provider = NULL, observed_at = NULL" if before_columns else "observed_at = :at"
        await db.execute(
            text(f"UPDATE usage_observation SET {columns}"),
            {} if before_columns else {"at": datetime.fromisoformat(seen)},
        )
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 1
    assert await debits_and_read(sm, binding) == ([Decimal(usd)], pytest.approx(float(usd)))


async def channel_spend(sm, binding, channel="channel") -> Decimal:
    """What the channel's budget counts."""
    async with sm() as db:
        return await tenant_ledger.get_channel_spend(
            db,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            channel_id=channel,
            since=None,
            until=None,
        )


async def allowance_spend(sm, binding, person: str, agent: str | None = None) -> Decimal:
    """What the person's allowance counts, on one agent when given."""
    async with sm() as db:
        return await spend_allowances.used_since(
            db,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            platform_user_ids=[person],
            agent_id=agent,
            since=datetime(2026, 1, 1, tzinfo=UTC),
            markup=Decimal(1),
        )


async def ledger_by_period(sm) -> dict[datetime, Decimal]:
    async with sm() as db:
        rows = await db.execute(
            text("SELECT occurred_at, -sum(delta_usd) FROM tenant_ledger GROUP BY occurred_at")
        )
        return {when: usd for when, usd in rows}


async def older_release_settles(
    sm,
    binding,
    usage: UsageObservation,
    first: datetime,
    usd: str,
    *,
    person: str | None = "tester",
    channel: str | None = "channel",
):
    """Store and settle `usage` as the release before this rule does: the entry has the time of
    the first reading stored, the usage row keeps its date, and `usd` is at its own price."""
    await keep_pending(sm, binding, usage, person=person, channel=channel)
    tenant_id = UUID(binding.thread.channel.tenant_id)
    async with sm.begin() as db:
        row = await pending_revision(db, binding.id, usage.id, usage.revision)
        assert row is not None and await mux_state.mark_outbox_applied(db, row)
        if usage.final:
            await mux_state.close_superseded_outbox(db, row)
        listed = pricing.provider_price_on(usage.model.id, usage.observed_at.date())
        await usage_events.project_revision(
            db,
            tenant_id=tenant_id,
            platform_user_id=person,
            observation=usage,
            initial=row.prior_applied_revision is None,
            channel_id=channel,
            projected_tokens=pricing.provider_usage_tokens(usage, listed),
        )
        await tenant_ledger.insert_entry(
            db,
            tenant_id=tenant_id,
            delta_usd=-Decimal(usd),
            reason="turn_debit",
            idempotency_key=f"turn:{usage.session.id}:{usage.id}"
            if usage.revision == 1
            else f"adjust:{binding.id}:{usage.id}:{usage.revision}",
            channel_id=channel,
            occurred_at=first,
        )


BEFORE, AFTER = at(12, 31, 23, 59), at(1, 1, 0, 1)


@pytest.mark.parametrize(
    ("unknown", "seen", "dated"),
    [
        pytest.param([], [BEFORE, AFTER, at(1, 1, 0, 5)], BEFORE, id="in-order"),
        pytest.param([BEFORE], [AFTER, at(1, 1, 0, 3), at(1, 1, 0, 5)], BEFORE, id="unknown-first"),
        # Two workers' clocks differ: the second reading stored names an earlier time.
        pytest.param([], [AFTER, BEFORE, at(1, 1, 0, 5)], AFTER, id="clocks-differ"),
        pytest.param(
            [AFTER], [BEFORE, at(1, 1, 0, 3), at(1, 1, 0, 5)], AFTER, id="clocks-differ-unknown"
        ),
    ],
)
@pytest.mark.parametrize("stored_from", [1, 2], ids=["from-revision-1", "from-revision-2"])
@pytest.mark.parametrize("old_settles", [{2}, {1, 3}], ids=["new-old-new", "old-new-old"])
async def test_an_old_and_a_new_settler_date_an_observation_alike(
    sm, unknown, seen, dated, stored_from, old_settles
):
    """Across a month's end, with no price change: whoever settles, one period has all of it, as
    with the release before this rule alone."""
    binding = await seed_binding(sm)
    session, price = session_of(binding), pricing.provider_price_on(NEON, date(2027, 1, 1))
    for when in unknown:
        uncounted = {"completeness": "unknown", "revision": stored_from, "final": False}
        await keep_pending(sm, binding, observed(session, NEON, when, **uncounted))
    first = stored_from + len(unknown)
    # 800k x 3 + 200k x 0.15 + 50k x 15, then twice 25k more output.
    charges, booked = ("3.180000", "0.375000", "0.375000"), Decimal(0)
    for nth, (when, output, usd) in enumerate(
        zip(seen, (50_000, 75_000, 100_000), charges, strict=True), 1
    ):
        usage = observed(
            session, NEON, when, revision=first + nth - 1, output_tokens=output, final=nth == 3
        )
        if nth in old_settles:
            await older_release_settles(sm, binding, usage, dated, usd)
        else:
            assert await settle_live(sm, binding, usage, price)
        booked += Decimal(usd)
        # The balance, the channel's budget and the usage row agree after every step.
        assert await channel_spend(sm, binding) == booked
        debits, spend = await debits_and_read(sm, binding)
        assert sum(debits) == booked and spend == pytest.approx(float(booked))
    debits = (await debits_and_read(sm, binding))[0]
    assert sorted(debits) == sorted(Decimal(usd) for usd in charges)
    assert await ledger_by_period(sm) == {dated: Decimal("3.930000")}


@pytest.mark.parametrize("final", [False, True], ids=["corrected-again", "final"])
async def test_a_correction_after_an_older_release_settled_at_the_new_price(sm, final):
    """After a rollback across a price change that release charges the whole at its own day's
    price, and the usage row, dated on the first day, reads less than the balance. The next
    revision settled here prices it on the first day and books the difference. A final revision
    has no next one: the two stay apart."""
    binding = await seed_binding(sm)
    session, seen = session_of(binding), at(12, 31, 23, 59)
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    half = observed(session, FLASH, seen, output_tokens=50_000, final=False)
    assert await settle_live(sm, binding, half, january)
    whole = observed(session, FLASH, at(1, 1, 0, 1), revision=2, final=final)
    await older_release_settles(sm, binding, whole, seen, "1.177500")
    # 0.8025 then 1.98 in all on the ledger; the row reads 0.99.
    assert await ledger_by_period(sm) == {seen: Decimal("1.980000")}
    assert await channel_spend(sm, binding) == Decimal("1.980000")
    assert await allowance_spend(sm, binding, "tester") == Decimal("0.990000")
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 0
    if final:
        assert not await settle_live(sm, binding, whole, january), "nothing repairs it by itself"
        assert await channel_spend(sm, binding) == Decimal("1.980000")
        return
    last = observed(session, FLASH, at(1, 1, 0, 5), revision=3)
    assert await settle_live(sm, binding, last, january)
    debits = (await debits_and_read(sm, binding))[0]
    assert sorted(debits) == [Decimal("-0.990000"), Decimal("0.802500"), Decimal("1.177500")]
    assert await ledger_by_period(sm) == {seen: Decimal("0.990000")}
    assert await channel_spend(sm, binding) == Decimal("0.990000")
    assert await allowance_spend(sm, binding, "tester") == Decimal("0.990000")
    assert await row_times(sm) == [seen]


@pytest.mark.parametrize("first", ["bob", "scheduler"])
async def test_late_usage_is_charged_to_whoever_it_was_first_recorded_for(sm, first):
    """Bob's turn in a shared conversation fails early and reads Alice's last usage again. Alice
    is charged, in her channel and on the agent that ran, whoever settles it first."""
    binding = await seed_binding(sm)
    async with sm.begin() as db:  # where the scheduler finds the session's agent
        await thread_sessions.create_thread_session(
            db,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            platform=binding.thread.channel.platform,
            thread_id=binding.thread.thread_id,
            account_id=UUID(binding.legacy_account_id),
            ma_session_id="thread-session",
            ma_agent_id="ran",
        )
    usage = observed(session_of(binding), FLASH, at(12, 31, 23, 59))
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    await keep_pending(sm, binding, usage, person="alice", channel="hers")

    async def bob() -> bool:
        return await settle_live(
            sm, binding, usage, january, person="bob", channel="his", agent="ran"
        )

    if first == "bob":
        assert await bob()
        assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 0
    else:
        assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 1
        assert not await bob(), "already settled, and his turn goes on"
    assert await allowance_spend(sm, binding, "alice") == Decimal("0.990000")
    assert await allowance_spend(sm, binding, "alice", "ran") == Decimal("0.990000")
    assert await allowance_spend(sm, binding, "bob") == 0
    assert await channel_spend(sm, binding, "hers") == Decimal("0.990000")
    assert await channel_spend(sm, binding, "his") == 0


@pytest.mark.parametrize("booked", ["bob", None], ids=["person", "no-person"])
async def test_a_correction_stays_with_the_person_already_charged(sm, booked):
    """First recorded for Alice; an older release then charged it to Bob, or to nobody."""
    binding = await seed_binding(sm)
    session, price = session_of(binding), pricing.provider_price_on(NEON, date(2027, 1, 1))
    first = at(1, 5)
    unknown = observed(session, NEON, first, completeness="unknown", final=False)
    await keep_pending(sm, binding, unknown, person="alice", channel="hers")
    half = observed(session, NEON, first, revision=2, output_tokens=50_000, final=False)
    await older_release_settles(
        sm, binding, half, first, "3.180000", person=booked, channel="charged"
    )
    whole = observed(session, NEON, first, revision=3)
    assert await settle_live(sm, binding, whole, price, person="alice", channel="hers")
    async with sm() as db:
        rows = await db.execute(text("SELECT platform_user_id, channel_id FROM usage_events"))
        assert [tuple(each) for each in rows] == [(booked, "charged")]
    # 3.18, then 50k more output x 15 per 1M.
    assert await channel_spend(sm, binding, "charged") == Decimal("3.930000")
    assert await channel_spend(sm, binding, "hers") == 0
    assert await allowance_spend(sm, binding, "alice") == 0
    if booked is not None:
        assert await allowance_spend(sm, binding, booked) == Decimal("3.930000")


async def test_the_first_ledger_entry_dates_a_correction_not_the_first_reading(sm):
    """Money booked on January 1 for a reading of December 31 stays January's."""
    binding = await seed_binding(sm)
    session, booked = session_of(binding), at(1, 1, 0, 2)
    half = observed(session, FLASH, at(12, 31, 23, 59), output_tokens=50_000, final=False)
    # 800k x 1.50 + 200k x 0.15 + 50k x 7.50, per 1M
    await older_release_settles(sm, binding, half, booked, "1.605000")
    whole = observed(session, FLASH, at(1, 1, 0, 5), revision=2)
    december = pricing.provider_price_on(FLASH, date(2026, 12, 31))
    assert await settle_live(sm, binding, whole, december)
    debits, spend = await debits_and_read(sm, binding)
    assert sorted(debits) == [Decimal("0.375000"), Decimal("1.605000")]
    assert await ledger_by_period(sm) == {booked: Decimal("1.980000")}
    assert await row_times(sm) == [booked] and spend == pytest.approx(1.98)


async def test_a_newer_revision_is_charged_where_the_first_was_recorded(sm):
    binding = await seed_binding(sm)
    session = session_of(binding)
    first = observed(session, FLASH, at(12, 31, 23, 58), output_tokens=50_000, final=False)
    await keep_pending(sm, binding, first, person="alice", channel="hers")
    last = observed(session, FLASH, at(12, 31, 23, 59), revision=2)
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert await settle_live(sm, binding, last, january, person="bob", channel="his")
    assert await channel_spend(sm, binding, "hers") == Decimal("0.990000")
    assert await channel_spend(sm, binding, "his") == 0
    assert await allowance_spend(sm, binding, "alice") == Decimal("0.990000")


@pytest.mark.parametrize("settler", ["alice", "bob", "drain"])
@pytest.mark.parametrize("booked", ["hers", None], ids=["channel", "no-channel"])
async def test_a_correction_recorded_elsewhere_follows_the_booked_charge(sm, settler, booked):
    """Alice was charged 3.18, in her channel or outside any; the correction is kept with Bob."""
    binding = await seed_binding(sm)
    session, price = session_of(binding), pricing.provider_price_on(NEON, date(2027, 1, 1))
    half = observed(session, NEON, at(1, 1), output_tokens=50_000, final=False)
    assert await settle_live(sm, binding, half, price, person="alice", channel=booked)
    whole = observed(session, NEON, at(1, 1, 12, 5), revision=2)
    await keep_pending(sm, binding, whole, person="bob", channel="his")
    if settler == "drain":
        assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 1
    else:
        channel = booked if settler == "alice" else "his"
        assert await settle_live(sm, binding, whole, price, person=settler, channel=channel)
    async with sm() as db:
        entries = await db.execute(text("SELECT delta_usd, channel_id FROM tenant_ledger"))
        # 800k x 3 + 200k x 0.15 + 50k x 15, then 50k more x 15.
        assert sorted(tuple(each) for each in entries) == [
            (Decimal("-3.180000"), booked),
            (Decimal("-0.750000"), booked),
        ]
    assert await allowance_spend(sm, binding, "alice") == Decimal("3.930000")
    assert await allowance_spend(sm, binding, "bob") == 0


async def test_usage_at_an_admitted_price_is_charged_as_its_caller_says(sm):
    """A price the list does not date keeps its caller's person and channel."""
    binding = await seed_binding(sm)
    usage = observed(session_of(binding), FLASH, at(1, 1))
    listed = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert listed is not None
    await keep_pending(sm, binding, usage, person="alice", channel="hers")
    admitted = replace(listed, admitted_on=date(2027, 1, 1))
    assert await settle_live(sm, binding, usage, admitted, person="bob", channel="his")
    assert await channel_spend(sm, binding, "his") == Decimal("1.980000")
    assert await allowance_spend(sm, binding, "bob") == Decimal("1.980000")


async def test_another_workspace_cannot_settle_the_usage(sm):
    binding, other = await seed_binding(sm), await seed_binding(sm)
    usage = observed(session_of(binding), FLASH, at(1, 1))
    await keep_pending(sm, binding, usage)
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    with pytest.raises(ScopeViolation, match="another tenant"):
        async with sm.begin() as db:
            row = await pending_revision(db, binding.id, usage.id, 1)
            assert row is not None
            await apply_usage_outbox(
                db,
                row,
                tenant_id=UUID(other.thread.channel.tenant_id),
                platform_user_id="tester",
                pricing=None,
                provider_price=january,
                infrastructure_usd=Decimal(0),
                billing_grain="turn",
                channel_id="channel",
            )
    assert await ledger_by_period(sm) == {}


async def test_a_pending_reading_kept_without_a_context_takes_the_callers(sm):
    binding = await seed_binding(sm)
    seen = at(1, 1, 0, 1)
    usage = observed(session_of(binding), FLASH, seen)
    await keep_pending(sm, binding, usage)
    async with sm.begin() as db:  # as rows were stored before they named it
        await db.execute(
            text("UPDATE accounting_outbox SET channel_id = NULL, platform_user_id = NULL")
        )
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert await settle_live(sm, binding, usage, january, person="bob", channel="another")
    assert await channel_spend(sm, binding, "another") == Decimal("1.980000")
    assert await allowance_spend(sm, binding, "bob") == Decimal("1.980000")


async def test_usage_whose_first_day_has_no_tariff_is_not_charged_at_a_later_days(sm):
    """Neon is listed from November 24. Read without counts on the 23rd and with them on the
    24th, the usage is the 23rd's: nothing is charged, and a person decides."""
    binding = await seed_binding(sm)
    session, tenant_id = session_of(binding), UUID(binding.thread.channel.tenant_id)
    first = datetime(2026, 11, 23, 23, 59, tzinfo=UTC)
    listed = pricing.provider_price_on(NEON, date(2026, 11, 24))
    assert listed is not None
    unknown = observed(session, NEON, first, completeness="unknown", final=False)
    assert not await settle_live(sm, binding, unknown, listed)
    measured = observed(session, NEON, datetime(2026, 11, 24, 0, 1, tzinfo=UTC), revision=2)
    assert not await settle_live(sm, binding, measured, listed)
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[0] == 0
    assert await debits_and_read(sm, binding) == ([], 0.0) and await row_times(sm) == []
    async with sm() as db:
        waiting = await list_pending_usage(db, tenant_id=tenant_id)
    assert [(row.revision, row.reason) for row in waiting.rows] == [(2, "reconciliation_required")]


async def test_a_list_price_without_dates_dates_nothing_differently(sm):
    """Claude rates have no days: the entry has the reading's time, the row the time it was
    stored, as releases before this rule wrote them."""
    binding = await seed_binding(sm, provider="anthropic")
    session = session_of(binding).model_copy(update={"provider": "anthropic"})
    usage = observed(
        session,
        "claude-haiku-4-5",
        at(12, 31, 23, 59),
        id="span",
        model=ModelRef(provider="anthropic", id="claude-haiku-4-5"),
        grain="model_request",
        basis="increment",
        input_cache_write_tokens=0,
    )
    async with sm.begin() as db:
        assert await record_observation_usage(
            db,
            binding_id=binding.id,
            observation=usage,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            platform_user_id="tester",
            pricing=pricing.MODEL_PRICING["claude-haiku-4-5"],
            billing_grain="model_request",
            channel_id="channel",
        )
        stored = await db.scalar(text("SELECT now()"))
    # 800k x 1 + 200k x 0.10 + 100k x 5, per 1M
    assert await ledger_by_period(sm) == {at(12, 31, 23, 59): Decimal("1.320000")}
    assert await row_times(sm) == [stored]


async def settle_selfhosted(sm) -> datetime:
    """Late usage of a self-hosted model that an admin named like a listed one, at a price
    that carries no admission date; when it was stored."""
    binding = await seed_binding(sm, provider="selfhosted")
    usage = observed(
        session_of(binding).model_copy(update={"provider": "selfhosted"}),
        FLASH,
        at(12, 31, 23, 59),
        model=ModelRef(provider="selfhosted", id=FLASH),
    )
    given = pricing.ProviderPrice(
        provider="selfhosted",
        model=FLASH,
        checked_on=date(2026, 12, 1),
        input=Decimal(2),
        output=Decimal(10),
        cache_read=Decimal(1),
    )
    async with sm.begin() as db:
        assert await record_observation_usage(
            db,
            binding_id=binding.id,
            observation=usage,
            tenant_id=UUID(binding.thread.channel.tenant_id),
            platform_user_id="tester",
            pricing=None,
            provider_price=given,
            infrastructure_usd=Decimal(0),
            billing_grain="turn",
            channel_id="channel",
        )
        return await db.scalar(text("SELECT now()"))


async def test_a_price_the_list_does_not_have_stands_as_given(sm):
    """Its row keeps no settled cost, as only an admitted price's does: the self-hosted daily
    limit adds up every cost kept."""
    stored = await settle_selfhosted(sm)
    # 800k x 2 + 200k x 1 + 100k x 10, per 1M
    assert await ledger_by_period(sm) == {at(12, 31, 23, 59): Decimal("2.800000")}
    assert await row_times(sm) == [stored]
    async with sm() as db:
        kept = await db.scalars(text("SELECT settled_usd FROM usage_events"))
        assert kept.all() == [None]
        assert await provider_spend_today(db, provider="selfhosted", now=stored) == 0


async def test_cache_writes_an_admitted_price_has_no_rate_for_are_refused(sm):
    """Only a listed tariff leaves them pending; any other price refuses the meter."""
    binding = await seed_binding(sm)
    listed = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    assert listed is not None
    usage = observed(session_of(binding), FLASH, at(1, 1), input_cache_write_tokens=100_000)
    with pytest.raises(ValueError, match="inapplicable cache-write stage"):
        await settle_live(sm, binding, usage, replace(listed, admitted_on=date(2027, 1, 1)))
    async with sm() as db:
        assert await db.scalar(text("SELECT count(*) FROM accounting_outbox")) == 0


async def test_a_daily_limit_counts_a_late_reading_as_before(sm):
    """It reads `observed_at`, the reading's own time: a correction read today counts whole
    today, at today's price, whatever day its debit has; yesterday's reading stays out."""
    corrected, late = await seed_binding(sm), await seed_binding(sm)
    january = pricing.provider_price_on(FLASH, date(2027, 1, 1))
    seen, now = at(12, 31, 23, 59), at(1, 1)
    half = observed(session_of(corrected), FLASH, seen, output_tokens=50_000, final=False)
    whole = observed(session_of(corrected), FLASH, now, revision=2)
    await settle_live(sm, corrected, half, january)
    await settle_live(sm, corrected, whole, january)
    await settle_live(sm, late, observed(session_of(late), FLASH, seen), january)
    for binding in (corrected, late):
        assert await channel_spend(sm, binding) == Decimal("0.990000"), "what each was debited"
    async with sm() as db:
        assert await provider_spend_today(db, provider="gemini", now=now) == Decimal("1.98")
    await ProviderCeiling({"gemini": Decimal("1.99")}).check(sm, provider="gemini", now=now)
    with pytest.raises(AdmissionDenied):
        await ProviderCeiling({"gemini": Decimal("1.98")}).check(sm, provider="gemini", now=now)


class Holds:
    def __init__(self) -> None:
        self.settled: list[Decimal] = []

    async def settle(self, *, interaction_id: str, model: str, actual_usd: Decimal) -> bool:
        self.settled.append(actual_usd)
        return True


# What a person sees, and what limits a turn, still price usage as before this rule: at the
# tariff the caller holds and the day of the latest reading. These pin those numbers.


@pytest.mark.parametrize(
    ("held_on", "changes", "cents"),
    [
        pytest.param(date(2026, 12, 31), {}, None, id="began-before"),
        pytest.param(date(2027, 1, 1), {}, Decimal(198), id="began-after"),
        pytest.param(date(2026, 12, 31), {"completeness": "partial"}, None, id="partial"),
    ],
)
async def test_the_reply_cap_and_the_hold_are_unchanged(held_on, changes, cents):
    session = ResourceRef(
        id="s", kind="session", provider="gemini", account_scope_id="project", tenant_id="t"
    )
    held = pricing.provider_price_on(FLASH, held_on)
    assert held is not None
    half = observed(session, FLASH, at(12, 31, 23, 59), output_tokens=50_000, final=False)
    whole = observed(session, FLASH, at(1, 1, 0, 1), revision=2, **changes)
    assert priced_cents([half, whole], held, "gemini") == cents
    holds = Holds()
    await _settle_hold(holds, whole, held)
    assert holds.settled == ([] if cents is None else [Decimal("1.98")])


async def test_the_footer_outcome_and_drain_total_are_unchanged(sm):
    """A correction across midnight: each shows 1.98 where 0.99 was debited."""
    binding = await seed_binding(sm)
    session, tenant_id = session_of(binding), UUID(binding.thread.channel.tenant_id)
    half = observed(session, FLASH, at(12, 31, 23, 59), output_tokens=50_000, final=False)
    whole = observed(session, FLASH, at(1, 1, 0, 1), revision=2)
    turn = TurnObservation(sm, tenant_id, "discord")

    async def show(debit: float, *, estimated: bool = False) -> bool:
        return True

    with turn.activate():
        for usage in (half, whole):
            held = pricing.provider_price_on(FLASH, usage.observed_at.date())
            await settle_live(sm, binding, usage, held)
        totals = ProviderUsageTotals().add_observation(whole)
        assert LATE_TURN_COSTS.turn_debit(totals, markup=Decimal(1), show=show) == 1.98
    assert [sample.cost for sample in turn._samples.values()] == [Decimal("1.98")]
    assert await channel_spend(sm, binding) == Decimal("0.990000")

    drained = await seed_binding(sm)
    for usage in (half, whole):
        usage = usage.model_copy(update={"session": session_of(drained)})
        await keep_pending(sm, drained, usage)
    assert (await drain_pending_usage(sm, markup=Decimal(1)))[1] == Decimal("1.980000")
    assert await channel_spend(sm, drained) == Decimal("0.990000")


#: The calls that pick a tariff, and the position of the day they pick it for (or by name).
DAY_ARGUMENT = {
    "provider_prices": 1,
    "provider_price_on": 1,
    "tariff_at": 1,
    "side_call_rates": 2,
}
DAY_WORDS = {"on", "seen"}
COST_CALLS = {"provider_cost_of", "provider_cost_of_bucket", "minimum_cost_of"}
#: The `usage_events` store's writers.
WRITES = {"record", "project_revision"}

#: Where the tariff is today's, by call: one more of any, even in a function named here, fails.
TODAY = {
    # Before the work runs: what may run, and what a person is told it costs.
    "agent_model_names.agent_catalog: provider_prices(selection.profile)": 1,
    "auxiliary_models.side_call_priced: side_call_rates(AUXILIARY_MODELS[provider])": 1,
    "channel_backend._default_cost: provider_prices(agent_selection(target, model).profile)": 1,
    "channel_backend.require_current_tariff: provider_prices(revision.profile)": 1,
    "evals.cost.call_usd: side_call_rates(model, tokens[0])": 1,
    "evals.cost.priced: side_call_rates(live.model)": 1,
    "github_reviews.workers.NeonWorker.run: provider_price_on(MODEL, datetime.now(UTC).date())": 1,
    "github_reviews.workers.NeonWorker._plain: "
    "provider_price_on(MODEL, datetime.now(UTC).date())": 1,
    # The model whose tariff settlement then picks for the usage's own day (`tariff_at`).
    "evals.runner.gemini.GeminiArms.runtime: provider_prices(PROFILE)": 1,
    "evals.runner.openai.OpenAIArms.runtime: provider_prices(OPENAI.profile)": 1,
    "turn.gemini_deployment.build_gemini_runtime: provider_prices(PROFILE)": 2,
    "turn.openai_deployment.build_openai_runtime: provider_prices(deployment.profile)": 1,
    "turn.openai_late_usage._reread: provider_prices(settlement.profile)": 1,
    "usage_outbox_drain.drain_pending_usage: provider_prices(settlement.profile)": 1,
    # The default of a caller that gives no day, each listed here.
    "pricing.side_call_rates: tariff_at(model, seen or datetime.now(UTC))": 1,
    # Limits and meters priced apart from the debit, and a review's cost: still the clock's.
    "evals.runner.cli.live_usage: side_call_rates(use.model)": 1,
    "evals.scoring.judges.rates_for: side_call_rates(model.model, prompt_tokens)": 1,
    "github_reviews.workers._spent: provider_price_on(MODEL, datetime.now(UTC).date())": 1,
    "helpers._price_of: provider_prices(profile)": 1,
    "stores.model_spend.provider_spend_today: provider_price_on(model, now.date())": 1,
}

#: Each cost, by the usage and the tariff it is handed.
COSTED = {
    # The debit and the read, at the tariff `tariff_at` picked for the usage's day.
    "accounting_outbox.apply_usage_outbox: provider_cost_of(priced, provider_price)": 2,
    "stores.usage_events._bucket_cost: provider_cost_of_bucket(usage, price)": 1,
    # Admitted with the turn: no table prices it.
    "selfhosted_usage.record_selfhosted_usage: provider_cost_of(billing_observation, price)": 1,
    "selfhosted_usage.record_selfhosted_usage: provider_cost_of(estimate, shown_price)": 1,
    "selfhosted_usage.reported_bound: provider_cost_of(counted, dearest)": 1,
    "selfhosted_usage.selfhosted_cost: provider_cost_of(usage, billable)": 1,
    # Shown, limited or reported apart from the debit, at the tariff the caller holds.
    "github_reviews.workers.NeonWorker._plain: provider_cost_of_bucket(UsageTokens("
    "usage.input_tokens, usage.output_tokens, 0, usage.cache_read_input_tokens), price)": 1,
    "github_reviews.workers._spent: "
    "provider_cost_of_bucket(UsageTokens(fresh, output, 0, cached), price)": 1,
    "provider_turn_cost.observation_debit: provider_cost_of(observation, price)": 1,
    "stores.model_spend._cost: minimum_cost_of(effective, rates)": 1,
    "stores.model_spend._cost: provider_cost_of(effective, rates)": 1,
    "turn.gemini_prepare._settle_hold: provider_cost_of(observation, price)": 1,
    "turn.host_spend_cap._cents: provider_cost_of(counted, billable)": 1,
    "turn.host_spend_cap._cents: provider_cost_of(counted, floor)": 1,
    "turn.outcomes.TurnObservation.note_usage: provider_cost_of(event, price)": 1,
    "usage_outbox_drain.drain_pending_usage: provider_cost_of(observation, price)": 1,
}

#: Rows the database dates when it stores them.
STAMPED_WHEN_STORED = {
    # List-priced Claude models, whose rates have no dates.
    "usage_recording.record_turn_usage: record": 1,
    "usage_recording._record_web_search: record": 1,
    # A review, priced and debited as its run ends.
    "stores.github_asks.record_run: record": 1,
}


#: The time each settlement and spend read is given: the exact expression, and where a name in it
#: is set, in order, with the branch that sets it. `listed_at` is set on the listed branch only.
LISTED_AT = (
    "listed_at = None",
    "if provider_price is not None and dated_by_list(provider_price): listed_at = "
    "await accounting_outbox.usage_date(session, row, "
    "first_read=revisions.occurred_at, tenant_id=tenant_id)",
)
TIMES = {
    "accounting_outbox.apply_usage_outbox: tariff_at": [("listed_at", *LISTED_AT)],
    "accounting_outbox.apply_usage_outbox: project_revision": [("listed_at", *LISTED_AT)],
    "accounting_outbox.apply_usage_outbox: insert_entry": [
        (
            "listed_at or revisions.occurred_at",
            "revisions = await accounting_outbox.load_revisions(session, row, tenant_id=tenant_id)",
            *LISTED_AT,
        )
    ],
    # The row's own date.
    "stores.usage_events._bucket_cost: tariff_at": [("datetime.combine(day, time.min, UTC)",)],
    # A side call is one instant, for its rates, its row and its debit.
    "usage_recording.record_auxiliary_usage: side_call_rates": [
        ("observed_at", "observed_at = datetime.now(UTC) if listed else None")
    ],
    "usage_recording._record_tool_model_usage: record": [("observed_at",)],
    "usage_recording._record_tool_model_usage: insert_entry": [("observed_at",)],
    "pricing.side_call_rates: tariff_at": [("seen or datetime.now(UTC)",)],
    # Claude, whose rates have no dates.
    "usage_recording.record_turn_usage: insert_entry": [
        (
            "event_time.processed_at",
            "event_time = _UsageEventTime(processed_at=observation.observed_at)",
        )
    ],
    "usage_recording._record_web_search: insert_entry": [("call.processed_at",)],
}


def renamed(tree: ast.AST) -> dict[str, str]:
    """Each imported name that has another name here, with its own."""
    return {
        name.asname: name.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for name in node.names
        if name.asname is not None
    }


def times(source: str, module: str) -> dict[str, list[tuple[str, ...]]]:
    """Each time handed to a tariff, a usage row or a debit, as `TIMES` writes it."""
    found: dict[str, list[tuple[str, ...]]] = {}
    tree = ast.parse(source)
    aliases = renamed(tree)

    def function(node: ast.FunctionDef | ast.AsyncFunctionDef, place: str) -> None:
        sets: list[tuple[set[str], str]] = []
        calls_here: list[ast.Call] = []

        def visit(each: ast.AST, branch: str) -> None:
            if isinstance(each, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                return
            if isinstance(each, ast.If):
                visit(each.test, branch)
                for part in each.body:
                    visit(part, f"{branch}if {ast.unparse(each.test)}: ")
                for part in each.orelse:
                    visit(part, f"{branch}else of {ast.unparse(each.test)}: ")
                return
            if isinstance(each, ast.Name) and isinstance(each.ctx, ast.Store):
                sets.append(({each.id}, f"{branch}{each.id} in another form"))
            if isinstance(each, ast.Assign | ast.AnnAssign) and each.value is not None:
                targets = each.targets if isinstance(each, ast.Assign) else [each.target]
                if all(isinstance(target, ast.Name) for target in targets):
                    names = [ast.unparse(target) for target in targets]
                    text_of = f"{branch}{' = '.join(names)} = {ast.unparse(each.value)}"
                    sets.append((set(names), text_of))
                    visit(each.value, branch)
                    return
            if isinstance(each, ast.Call):
                calls_here.append(each)
            for child in ast.iter_child_nodes(each):
                visit(child, branch)

        for part in node.body:
            visit(part, "")
        for call in calls_here:
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            name = aliases.get(name, name)
            words = {word.arg: word.value for word in call.keywords}
            given = {
                "tariff_at": call.args[1] if name == "tariff_at" else None,
                "side_call_rates": words.get("seen"),
                "record": words.get("occurred_at"),
                "project_revision": words.get("occurred_at"),
                "insert_entry": words.get("occurred_at"),
            }.get(name)
            if given is None:
                continue
            used = {each.id for each in ast.walk(given) if isinstance(each, ast.Name)}
            origins = [text_of for names, text_of in sets if names & used]
            found.setdefault(f"{place}: {name}", []).append((ast.unparse(given), *origins))

    def walk(node: ast.AST, place: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = place
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                inner = f"{place}.{child.name}"
                if not isinstance(child, ast.ClassDef):
                    function(child, inner)
            walk(child, inner)

    walk(tree, module)
    return found


def calls(source: str, module: str) -> list[tuple[str, str, ast.Call]]:
    """Each pricing call and row write in `source`: where it is, its name, the call."""
    found: list[tuple[str, str, ast.Call]] = []
    tree = ast.parse(source)
    aliases = renamed(tree)

    def walk(node: ast.AST, place: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = place
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                inner = f"{place}.{child.name}"
            if isinstance(child, ast.Call):
                func = child.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
                name = aliases.get(name, name)
                owner = ast.unparse(func.value) if isinstance(func, ast.Attribute) else ""
                if (
                    name in DAY_ARGUMENT
                    or name in COST_CALLS
                    or name in WRITES
                    and aliases.get(owner, owner).endswith("usage_events")
                ):
                    found.append((place, name, child))
            walk(child, inner)

    walk(tree, module)
    return found


def site(place: str, name: str, call: ast.Call) -> str:
    return f"{place}: {name}({', '.join(ast.unparse(each) for each in call.args)})"


def no_day(given: list[ast.expr]) -> bool:
    """No day, None, or the clock's."""
    return not given or bool(
        re.search(r"\b(None|now|today|utcnow)\b", " ".join(map(ast.unparse, given)))
    )


def undated(found: list[tuple[str, str, ast.Call]]) -> Counter[str]:
    """The calls that pick a tariff for today."""
    return Counter(
        site(place, name, call)
        for place, name, call in found
        if (position := DAY_ARGUMENT.get(name)) is not None
        and no_day(
            [word.value for word in call.keywords if word.arg in DAY_WORDS] or call.args[position:]
        )
    )


def undated_writes(found: list[tuple[str, str, ast.Call]]) -> Counter[str]:
    """The rows the database dates, by when it stores them."""
    return Counter(
        f"{place}: {name}"
        for place, name, call in found
        if name in WRITES
        and no_day([word.value for word in call.keywords if word.arg == "occurred_at"])
    )


def product_sources() -> Iterator[tuple[str, str]]:
    for package in ROOT.glob("packages/**/daimon"):
        if {".venv", "node_modules", "testing"} & set(package.parts):
            continue
        for path in package.rglob("*.py"):
            source = path.read_text()
            if "usage_events" in source or "pricing" in source:
                module = ".".join(path.relative_to(package).with_suffix("").parts)
                yield source, module.removeprefix("core.")


def test_every_tariff_is_picked_for_the_usages_own_day():
    found = [each for source, module in product_sources() for each in calls(source, module)]
    assert undated(found) == TODAY, "pass the usage's day, or say here why today is right"
    costed = Counter(site(*each) for each in found if each[1] in COST_CALLS)
    assert costed == COSTED, "say here which usage and tariff this cost is for"
    assert undated_writes(found) == STAMPED_WHEN_STORED, "date the row as its debit is dated"


def test_one_predicate_says_whether_the_list_dates_a_price():
    """`pricing.dated_by_list`. Outside `pricing` an admission date alone decides only whether
    the row keeps its settled cost."""
    asked: Counter[str] = Counter()
    for source, module in product_sources():
        if module == "pricing":
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("dated_by_list"):
                asked[f"{module}: {ast.unparse(node)}"] += 1
            if isinstance(node, ast.Attribute) and node.attr == "admitted_on":
                asked[f"{module}: {ast.unparse(node)}"] += 1
    assert asked == {
        "accounting_outbox: dated_by_list(provider_price)": 1,
        "accounting_outbox: provider_price.admitted_on": 1,
    }


def test_every_settlement_and_spend_read_uses_the_required_time():
    found: dict[str, list[tuple[str, ...]]] = {}
    for source, module in product_sources():
        found |= times(source, module)
    assert found == TIMES, "the debit, the row and the tariff share the usage's one date"


SETTLEMENT = ROOT / "packages/core/daimon/core/accounting_outbox.py"
TARIFF_CALL = "provider_price = tariff_at(provider_price.model, listed_at)"


@pytest.mark.parametrize(
    ("right", "wrong"),
    [
        pytest.param(
            "listed_at or revisions.occurred_at", "revisions.occurred_at or listed_at", id="order"
        ),
        pytest.param(TARIFF_CALL, f"{TARIFF_CALL}; listed_at = None", id="overwritten"),
        pytest.param(
            "and dated_by_list(provider_price)", "and not dated_by_list(provider_price)", id="swap"
        ),
        pytest.param(
            "first_read=revisions.occurred_at", "first_read=observation.observed_at", id="latest"
        ),
        pytest.param(
            TARIFF_CALL,
            "stamp = datetime.now(UTC); provider_price = tariff_at(provider_price.model, stamp)",
            id="clock",
        ),
        pytest.param(
            TARIFF_CALL,
            "provider_price = priced_at(provider_price.model, observation.observed_at)",
            id="renamed-import",
        ),
    ],
)
def test_another_time_in_the_settlement_is_flagged(right, wrong):
    source = SETTLEMENT.read_text()
    assert source.count(right) == 1
    changed = "from daimon.core.pricing import tariff_at as priced_at\n" + source.replace(
        "from __future__ import annotations\n", ""
    ).replace(right, wrong)
    expected = {place: each for place, each in TIMES.items() if place.startswith("accounting_out")}
    assert times(source, "accounting_outbox") == expected
    assert times(changed, "accounting_outbox") != expected


PERMITTED = "def permitted():\n    provider_prices(profile)\n    {}\n"


@pytest.mark.parametrize(
    ("call", "flagged"),
    [
        ("provider_prices(profile)", "provider_prices(profile)"),
        ("provider_prices(profile, on=None)", "provider_prices(profile)"),
        ("prices_of(profile)", "provider_prices(profile)"),
        ("pricing.provider_prices(other, on=datetime.now(UTC).date())", "provider_prices(other)"),
        ("provider_price_on(model, now.date())", "provider_price_on(model, now.date())"),
        ("tariff_at(model, datetime.now(UTC))", "tariff_at(model, datetime.now(UTC))"),
        ("side_call_rates(model, tokens)", "side_call_rates(model, tokens)"),
        ("side_call_rates(model, seen=None)", "side_call_rates(model)"),
        ("provider_prices(profile, on=usage.observed_at.date())", None),
        ("tariff_at(model, seen)", None),
    ],
)
def test_one_more_undated_tariff_in_a_permitted_function_is_flagged(call, flagged):
    source = "from daimon.core.pricing import provider_prices as prices_of\n"
    found = undated(calls(source + PERMITTED.format(call), "m"))
    added = found - Counter({"m.permitted: provider_prices(profile)": 1})
    assert added == Counter([f"m.permitted: {flagged}"] if flagged else [])


@pytest.mark.parametrize(
    ("call", "flagged"),
    [
        ("usage_events.record(db, model=model)", True),
        ("usage_events.record(db, occurred_at=None)", True),
        ("rows.project_revision(db, occurred_at=None)", True),
        ("usage_events.record(db, occurred_at=seen)", False),
    ],
)
def test_a_row_written_without_its_time_is_flagged(call, flagged):
    source = f"from daimon.core.stores import usage_events as rows\nasync def f():\n    {call}\n"
    assert undated_writes(calls(source, "m")).total() == flagged


def test_a_cost_of_other_usage_or_another_tariff_is_another_site():
    source = "def f():\n    provider_cost_of(dated, price)\n    provider_cost_of(usage, held)\n"
    assert [site(*each) for each in calls(source, "m")] == [
        "m.f: provider_cost_of(dated, price)",
        "m.f: provider_cost_of(usage, held)",
    ]
