"""Sandbox time is billed at its set rate; `billing.markup` applies to model usage only."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

from daimon.core.evals.cost import estimate_run
from daimon.core.evals.format import Arm, LiveArm
from daimon.core.evals.runner import item
from daimon.core.evals.runner.item import ItemDeps
from daimon.testing.eval_world import eval_case

_AT = datetime(2026, 1, 5, tzinfo=UTC)


def test_estimate_when_markup_is_two_then_sandbox_is_unchanged_and_agent_doubles() -> None:
    arm = Arm(id="a", label="A", kind="live", live=LiveArm(backend="native", model="unpriced"))
    by_markup = {
        markup: {
            line.category: line.expected_usd
            for line in estimate_run(
                [eval_case({})], [arm], 1, [], prior={"a": [1.0]}, simulator_model=None,
                sandbox_rate_usd_per_hour=12.0, at=_AT, markup=markup,
            ).lines
        }
        for markup in (1.0, 2.0)
    }  # fmt: skip
    assert by_markup[1.0]["sandbox"] == by_markup[2.0]["sandbox"] == 1.0, "5 minutes at 12 an hour"
    assert by_markup[2.0]["agent"] == 2 * by_markup[1.0]["agent"]


def test_sandbox_usd_when_markup_is_two_then_the_hours_cost_the_rate() -> None:
    running = SimpleNamespace(meter=SimpleNamespace(started_at=_AT, sandboxed=True))
    deps = ItemDeps(
        cast(Any, None), cast(Any, None), cast(Any, None),
        sandbox_rate_usd_per_hour=3.0, markup=Decimal("2"),
    )  # fmt: skip
    usd = item._sandbox_usd(deps, cast(Any, running), _AT + timedelta(hours=2))  # pyright: ignore[reportPrivateUsage]
    assert usd == 6.0


def test_estimate_when_a_harness_arm_is_priced_then_its_catalog_price_counts() -> None:
    from daimon.core.pricing import ProviderPrice

    arm = Arm(id="a", label="A", kind="live", live=LiveArm(backend="harness", model="gw/m"))
    price = ProviderPrice(provider="selfhosted", model="gw/m", checked_on=_AT.date(),
                          input=Decimal(1), output=Decimal(2), cache_read=Decimal(1))  # fmt: skip
    (agent,) = [
        line for line in estimate_run(
            [eval_case({})], [arm], 1, [], prior={}, simulator_model=None,
            sandbox_rate_usd_per_hour=0.0, at=_AT, harness={"gw/m": price},
        ).lines if line.category == "agent"
    ]  # fmt: skip
    assert agent.expected_usd == 0.066, "60k input and 3k output at the catalog price"
