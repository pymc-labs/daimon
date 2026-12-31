"""The host-side spend cap of a turn, for a profile with no native session spend control.

OpenAI answers `spend_control` with HTTP 400 on this project and Gemini and the
self-hosted harness have none, so the limit a row or setup carries is enforced here:
the turn's priced usage is polled while it streams and the turn is cancelled once it
passes the limit.

Usage is priced at the tariff without cache writes: the meter reports none, so such a
turn counts as writing nothing to the cache (`pricing.unreported_cache_writes`, an
estimate that never exceeds what the counts prove). Container time is not counted; the
cap bounds tokens. A self-hosted request counts as `selfhosted_usage.billable_price`
bills it, its infrastructure cost included; elsewhere a request the tariff cannot price
(a cache write with no listed rate) stays unpriced.

Past a tariff's priced input limit with no sourced long-context rate, the usage is
counted at the base rate: a lower bound, so the cap still fires.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from decimal import Decimal
from typing import TYPE_CHECKING

import structlog
from daimon.core.pricing import ProviderPrice, provider_cost_of
from mux.contracts.ids import ModelRef, Provider
from mux.contracts.receipts import StopObservation
from mux.contracts.usage import UsageObservation
from mux.profiles.openai import PERSISTENT_WORKSPACE

if TYPE_CHECKING:
    from daimon.core.turn.prepare import ProviderPreparationRequest

__all__ = [
    "HOST_SPEND_CAP_NOTICE",
    "SpendGuard",
    "SpendLimitPassed",
    "priced_cents",
    "spend_cap_notifier",
    "spend_hearer",
]

log = structlog.get_logger(__name__)

HOST_SPEND_CAP_NOTICE = (
    "Your last reply was stopped because it passed the spend limit for one reply, which "
    "whoever runs Daimon sets. No balance, budget or billing command changes it."
)
POLL_INTERVAL_S = 5.0


class SpendLimitPassed(Exception):
    """Why a stopped reply ended: its cost passed the limit for one reply."""

    def __init__(self, limit_cents: Decimal) -> None:
        super().__init__(f"the reply passed its {limit_cents} cent limit")
        self.limit_cents = limit_cents


def priced_cents(
    observations: Iterable[UsageObservation],
    price: ProviderPrice,
    provider: Provider = PERSISTENT_WORKSPACE.provider,
) -> Decimal | None:
    """The usage so far in US cents, newest revision of each observation; None if unpriceable.

    A running snapshot is a lower bound, so a partial one counts as measured: the cap only
    needs what has provably been spent. An unknown one cannot be priced. The meter
    names no model: `provider` and the price's model stand for the admitted one. Usage
    past the priced input limit with no long-context rate counts at the base rate.
    """
    total = Decimal(0)
    for each in _latest(observations).values():
        cents = _cents(each, price, provider)
        if cents is None:
            return None
        total += cents
    return total


def _latest(observations: Iterable[UsageObservation]) -> dict[str, UsageObservation]:
    """The newest revision of each observation, by id."""
    latest: dict[str, UsageObservation] = {}
    for each in observations:
        held = latest.get(each.id)
        if held is None or each.revision > held.revision:
            latest[each.id] = each
    return latest


def _cents(
    each: UsageObservation,
    price: ProviderPrice,
    provider: Provider,
    infrastructure_usd: Decimal = Decimal(0),
) -> Decimal | None:
    """One observation's cost in US cents, as `priced_cents` counts it; None if unpriceable."""
    from daimon.core.selfhosted_usage import billable_price

    if each.completeness == "unknown":
        return None
    # The meter names no model; the admitted one is the model of the turn.
    counted = each.model_copy(
        update={
            "model": ModelRef(provider=provider, id=price.model),
            **({"completeness": "measured"} if each.completeness == "partial" else {}),
        }
    )
    billable = billable_price(counted, price) if provider == "selfhosted" else price
    if billable is None:
        return None
    cost = provider_cost_of(counted, billable, infrastructure_usd=infrastructure_usd)
    tiered = price.max_priced_input_tokens is not None
    if cost is None and tiered and price.long_context_multipliers is None:
        floor = replace(billable, max_priced_input_tokens=None)
        cost = provider_cost_of(counted, floor, infrastructure_usd=infrastructure_usd)
        if cost is not None:
            log.warning("turn.spend_priced_at_base_rate", model=price.model)
    return None if cost is None else cost * 100


class SpendGuard:
    """Says when a turn's priced usage passes `limit_cents`, asking the meter at most every
    `interval_s` (`POLL_INTERVAL_S`). A meter that cannot be read keeps the last known total
    and warns; it never ends a turn on its own. A request that cannot be priced keeps its last known
    cost (none at first) and warns, while the others count on. A request started but not
    yet measured, or stopped before it was, is held at the dearest one measured so far,
    without a warning, so requests running side by side stop the turn before they all
    land. `infrastructure_usd` is counted once per request, as it is billed.

    `hear` is told each new total, in US dollars, without what is only held. With no
    `limit_cents` it stops nothing and only tells."""

    def __init__(
        self,
        *,
        limit_cents: int | None,
        price: ProviderPrice,
        notify: Callable[[], Awaitable[None]],
        provider: Provider = PERSISTENT_WORKSPACE.provider,
        infrastructure_usd: Decimal = Decimal(0),
        clock: Callable[[], float] = time.monotonic,
        interval_s: float | None = None,
        hear: Callable[[Decimal], None] | None = None,
    ) -> None:
        if limit_cents is not None and limit_cents <= 0:
            raise ValueError("a spend limit must be positive")
        self._limit = None if limit_cents is None else Decimal(limit_cents)
        self._price, self.notify, self._hear = price, notify, hear
        self._provider: Provider = provider
        self._infrastructure = infrastructure_usd
        self._clock = clock
        self._interval = POLL_INTERVAL_S if interval_s is None else interval_s
        self._next = float("-inf")
        self._spent, self._held, self._misses = Decimal(0), Decimal(0), 0
        self._counted: dict[str, Decimal] = {}

    async def exceeded(self, read: Callable[[], Awaitable[Iterable[UsageObservation]]]) -> bool:
        now = self._clock()
        if now < self._next:
            return False
        self._next = now + self._interval
        unpriced, started = 0, 0
        for key, each in _latest(await read()).items():
            if each.completeness == "unknown":
                started += key not in self._counted
                continue
            try:
                cents = _cents(each, self._price, self._provider, self._infrastructure)
            except (ValueError, ArithmeticError):
                cents = None  # e.g. a cache write the tariff does not price
            if cents is None:
                unpriced += 1
            else:
                self._counted[key] = max(self._counted.get(key, Decimal(0)), cents)
        known, self._spent = self._spent, max(self._spent, sum(self._counted.values(), Decimal(0)))
        self._held = started * max(self._counted.values(), default=Decimal(0))
        if self._hear is not None and self._spent != known:
            self._hear(self._spent / 100)
        if unpriced:
            return self._missed("unpriced")
        self._misses = 0
        return self._over()

    def _over(self) -> bool:
        return self._limit is not None and self._spent + self._held > self._limit

    async def stop(self, interrupt: Callable[..., Awaitable[StopObservation]]) -> None:
        """Cancel the reply that passed the limit and end it, saying why. One that had
        finished by then goes on: its answer is paid for."""
        from daimon.core.turn.driver import InterruptedDuringRecovery

        assert self._limit is not None, "only a limit stops a reply"
        if (await interrupt(timeout_s=30.0)).outcome == "completed":
            self._limit = None
            return
        await self.notify()
        raise InterruptedDuringRecovery(phase="replay") from SpendLimitPassed(self._limit)

    def unread(self, error: Exception) -> bool:
        """The meter could not be read: keep the last known total."""
        return self._missed(type(error).__name__)

    def _missed(self, reason: str) -> bool:
        self._misses += 1
        log.warning(
            "turn.host_spend_cap_missed",
            reason=reason,
            misses=self._misses,
            spent_cents=str(self._spent),
        )
        return self._over()


def spend_cap_notifier(request: ProviderPreparationRequest) -> Callable[[], Awaitable[None]]:
    """Queues `HOST_SPEND_CAP_NOTICE` for the agent's next turn in this thread."""

    async def notify() -> None:
        from daimon.core.stores.agent_notices import record_agent_notices

        async with request.deps.sessionmaker.begin() as db:
            await record_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=request.admission.agent.id,
                texts=(HOST_SPEND_CAP_NOTICE,),
            )

    return notify


def spend_hearer(request: ProviderPreparationRequest) -> Callable[[Decimal], None] | None:
    """Who counts this reply's cost while it runs (`TurnObservation.on_spend`), if anyone."""
    observation = request.admission.observation
    return None if observation is None else observation.on_spend
