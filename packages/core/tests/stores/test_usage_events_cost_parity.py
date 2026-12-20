"""Randomized parity: the SQL-bucketed spend reads equal pricing every row on its own."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core._models import UsageEvent
from daimon.core.pricing import LONG_CONTEXT_PROMPT_TOKENS, MODEL_PRICING, cost_of
from daimon.core.stores import usage_events
from daimon.core.stores.domain import TenantRow
from daimon.testing.factories import make_tenant, make_usage_event
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

# Tiered, flat, snapshot-suffixed, tool, unpriced and empty model ids.
_MODELS = [
    "claude-haiku-5-5",
    "claude-haiku-5-5-20260901",
    "claude-opus-4-7",
    "claude-sonnet-5-5",
    "gemini-2.5-flash",
    "not-a-priced-model",
    "",
]
_USERS = ["u1", "u2", None]


def _tokens(rng: random.Random) -> tuple[int, int, int, int]:
    """(input, output, cache write, cache read); prompts cluster at the long-context threshold."""
    if rng.random() < 0.15:
        return 0, 0, 0, 0
    prompt = LONG_CONTEXT_PROMPT_TOKENS + rng.choice([-1, 0, 1, rng.randint(-99_000, 300_000)])
    cache_write = rng.choice([0, rng.randint(0, prompt)])
    cache_read = rng.choice([0, rng.randint(0, prompt - cache_write)])
    return (
        prompt - cache_write - cache_read,
        rng.choice([0, rng.randint(0, 50_000)]),
        cache_write,
        cache_read,
    )


@pytest.mark.parametrize("seed", [1, 7, 42])
async def test_cost_reads_equal_per_row_pricing_on_random_rows(
    db_session: AsyncSession, seed: int
) -> None:
    """Random rows over models, both tiers, the exact threshold, window edges, other users and tenants."""
    rng = random.Random(seed)
    tenant, other = await make_tenant(db_session), await make_tenant(db_session)
    since = datetime(2026, 10, 1, tzinfo=UTC)
    offsets = [
        timedelta(0),
        -timedelta(microseconds=1),
        timedelta(microseconds=1),
        timedelta(days=3),
    ]
    for _ in range(80):
        inp, out, cw, cr = _tokens(rng)
        row = await make_usage_event(
            db_session,
            tenant=rng.choice([tenant, tenant, other]),
            platform_user_id=rng.choice(_USERS),
            model=rng.choice(_MODELS),
            input_tokens=inp,
            output_tokens=out,
            cache_creation_input_tokens=cw,
            cache_read_input_tokens=cr,
        )
        await db_session.execute(
            update(UsageEvent)
            .where(UsageEvent.event_id == row.event_id)
            .values(occurred_at=since + rng.choice(offsets))
        )
    stored = (await db_session.execute(select(UsageEvent))).scalars().all()

    def per_row(user: str | None) -> float:
        """The former per-row sum, over the same filters."""
        total = 0.0
        for r in stored:
            if r.tenant_id != tenant.id or r.occurred_at < since:
                continue
            if user is not None and r.platform_user_id != user:
                continue
            usage = ma_model_usage(
                input_tokens=r.input_tokens,
                output_tokens=r.output_tokens,
                cache_creation_input_tokens=r.cache_creation_input_tokens,
                cache_read_input_tokens=r.cache_read_input_tokens,
            )
            total += cost_of(usage, MODEL_PRICING.get(r.model)) or 0.0
        return total

    tenant_total = await usage_events.cost_for_tenant_since(
        db_session, tenant_id=tenant.id, since=since
    )
    assert tenant_total == pytest.approx(per_row(None), rel=1e-12, abs=1e-12), (
        "tenant aggregate must equal the per-row priced sum"
    )
    for user in ("u1", "u2"):
        spent = await usage_events.cost_for_user_in_tenant_since(
            db_session, tenant_id=tenant.id, platform_user_id=user, since=since
        )
        assert spent == pytest.approx(per_row(user), rel=1e-12, abs=1e-12), (
            f"{user} aggregate must equal that user's per-row priced sum"
        )
    assert tenant_total > 0, "fixture must exercise real costs"


_SINCE = datetime(2026, 10, 1, tzinfo=UTC)
# Every spend read a cap or a summary uses, by name; each result as a flat mapping.
_READS = {
    "person": lambda db, t: usage_events.cost_for_user_in_tenant_since(
        db, tenant_id=t, platform_user_id="u1", since=_SINCE
    ),
    "person_ids": lambda db, t: usage_events.cost_for_users_in_tenant_since(
        db, tenant_id=t, platform_user_ids=["u1", "u2"], since=_SINCE, agent_id="a1"
    ),
    "tenant": lambda db, t: usage_events.cost_for_tenant_since(db, tenant_id=t, since=_SINCE),
    "session": lambda db, t: usage_events.cost_for_session(db, tenant_id=t, session_id="s1"),
    "users": lambda db, t: usage_events.costs_by_user_in_tenant_since(
        db, tenant_id=t, since=_SINCE
    ),
    "users_and_unrecorded": lambda db, t: (
        usage_events.costs_by_user_with_unrecorded_in_tenant_since(db, tenant_id=t, since=_SINCE)
    ),
    "person_agents": lambda db, t: usage_events.costs_by_agent_for_user_since(
        db, tenant_id=t, platform_user_id="u1", since=_SINCE
    ),
    "agents": lambda db, t: usage_events.costs_by_agent_in_tenant_since(
        db, tenant_id=t, since=_SINCE
    ),
    "channels": lambda db, t: usage_events.costs_by_channel_in_tenant_since(
        db, tenant_id=t, since=_SINCE
    ),
    "channel_days": lambda db, t: usage_events.channel_costs_by_day_agent_user(
        db, tenant_id=t, channel_ids=["c1", "c2"], since=_SINCE
    ),
    "channel_totals": lambda db, t: usage_events.channel_cost_totals(
        db, tenant_id=t, month_start=_SINCE, days_start=_SINCE + timedelta(days=2)
    ),
    "days": lambda db, t: usage_events.costs_by_day_in_tenant_since(db, tenant_id=t, since=_SINCE),
}


async def _read_all(db: AsyncSession, tenant_id: uuid.UUID) -> dict[str, dict[object, float]]:
    found: dict[str, dict[object, float]] = {}
    for name, read in _READS.items():
        value = await read(db, tenant_id)
        if isinstance(value, float):
            value = {(): value}
        found[name] = {
            (key, part) if isinstance(cost, usage_events.ChannelCostTotals) else key: amount
            for key, cost in value.items()
            for part, amount in (
                (("month", cost.month_cost), ("days", cost.days_cost))
                if isinstance(cost, usage_events.ChannelCostTotals)
                else ((None, cost),)
            )
        }
    return found


async def _rows(
    db: AsyncSession,
    tenants: tuple[TenantRow, ...],
    rng: random.Random,
    settled: str | None,
    day: int | None = None,
    **values: str | None,
) -> None:
    """One row of random counts (on a random day without `day`), written alike into each
    tenant."""
    counts = {
        "input_tokens": rng.randint(0, 300_000),
        "output_tokens": rng.randint(0, 50_000),
        "cache_read_input_tokens": rng.randint(0, 1000),
    }
    occurred_at = _SINCE + timedelta(days=rng.choice([-1, 0, 1, 3]) if day is None else day)
    for tenant in tenants:
        row = await make_usage_event(db, tenant=tenant, **counts, **values)  # type: ignore[arg-type]
        await db.execute(
            update(UsageEvent)
            .where(UsageEvent.event_id == row.event_id)
            .values(
                occurred_at=occurred_at,
                paid_web_searches=2,
                settled_usd=None if settled is None else Decimal(settled),
            )
        )


async def test_settled_rows_count_at_their_cost_and_every_other_row_as_before(
    db_session: AsyncSession,
) -> None:
    """Each read over table-priced and settled rows is the sum of its reads over each set
    alone, and the settled rows add exactly their cost: once, in their own tenant."""
    mixed, table_only, settled_only = [await make_tenant(db_session) for _ in range(3)]
    attributions = [
        {
            "platform_user_id": "u1",
            "agent_id": "a1",
            "channel_id": "c1",
            "managed_session_id": "s1",
        },
        {"platform_user_id": "u2", "agent_id": None, "channel_id": "c2"},
        {"platform_user_id": None, "agent_id": "a1", "channel_id": None},
    ]
    rng = random.Random(3)
    for model in ("claude-sonnet-5-5", "claude-opus-4-7", "gpt-6-luna", "not-a-priced-model"):
        for each in attributions:
            await _rows(db_session, (mixed, table_only), rng, None, model=model, **each)
    settled_rows = zip(("0.0123", "1.5", "0.000004"), (0, 1, 3), attributions, strict=True)
    for settled, day, each in settled_rows:
        model = "openrouter/vendor/model"
        await _rows(db_session, (mixed, settled_only), rng, settled, day, model=model, **each)
    table = await _read_all(db_session, table_only.id)
    alone = await _read_all(db_session, settled_only.id)
    both = await _read_all(db_session, mixed.id)
    assert alone["tenant"][()] == pytest.approx(0.0123 + 1.5 + 0.000004, abs=1e-12), (
        "settled rows count at their cost, never their tokens or searches"
    )
    for name in _READS:
        keys = table[name].keys() | alone[name].keys()
        expected = {key: table[name].get(key, 0.0) + alone[name].get(key, 0.0) for key in keys}
        assert both[name] == pytest.approx(expected, abs=1e-12), name
