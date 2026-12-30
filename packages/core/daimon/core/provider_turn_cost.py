"""What a finished GPT or Gemini turn debited, for the footer of every chat platform.

Prices each observation as the usage outbox settlement does (the same tariff,
infrastructure and markup rounding), so the footer's "used" matches the balance.
None while the cost is not known: usage not reported yet, partial, an unpriced
model, a profile whose infrastructure cannot settle, or searches whose free
allowance is only claimed at settlement.

A GPT turn's usage can arrive after the turn ended (`openai_late_usage`). The
recorder hands each recorded revision, priced with the turn's own tariff and
infrastructure, to `LATE_TURN_COSTS`: the footer takes its debit when it renders,
or waits for it and edits it in. A debit priced from an estimate
(`UsageObservation.estimated`) shows as one until the exact report replaces it.

The same footer follows what the turn's helpers used (`TurnObservation.side_costs`): a helper
still running when the footer rendered, or one whose provider reports its usage late, edits
the sum in when it is known.
"""

from __future__ import annotations

import asyncio
import contextvars
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal, localcontext
from typing import Protocol

import structlog
from daimon.core.infrastructure_cost import ZERO_INFRASTRUCTURE_PROFILES, known_infrastructure_usd
from daimon.core.pricing import (
    ProviderPrice,
    provider_cost_of,
    provider_prices,
    provider_usage_tokens,
)
from daimon.core.turn.openai_late_usage import DELAYS_S
from daimon.core.turn.outcomes import TurnObservation, current_outcome
from daimon.core.turn.state import UsageTotals
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.usage import UsageObservation
from mux.profiles import get_profile

log = structlog.get_logger(__name__)


class ShowDebit(Protocol):
    """Edits a debit priced after the turn ended into the footer the turn posted; True once
    it did. `estimated`: priced from an estimate the provider has not reported yet."""

    async def __call__(self, debit: float, *, estimated: bool = False) -> bool: ...


def observation_debit(
    observation: UsageObservation,
    price: ProviderPrice | None,
    *,
    infrastructure_usd: Decimal | None,
    markup: Decimal,
) -> Decimal | None:
    """One observation's debit, markup included, as settlement rounds it; None if not known."""
    if price is None:
        return None
    if observation.web_searches and (
        (price.web_search is not None and price.web_search.free_monthly)
        or provider_usage_tokens(observation, price) is None
    ):
        return None
    cost = provider_cost_of(observation, price, infrastructure_usd=infrastructure_usd)
    if cost is None:
        return None
    with localcontext() as context:
        context.prec = 80
        return (cost * markup).quantize(Decimal("0.000001"))


def _guessed_debit(observation: UsageObservation, markup: Decimal) -> Decimal | None:
    provider = observation.session.provider
    profile = next(
        (
            id_
            for id_ in sorted(ZERO_INFRASTRUCTURE_PROFILES)
            if get_profile(id_).provider == provider
        ),
        None,
    )
    if profile is None or observation.model is None:
        return None
    return observation_debit(
        observation,
        provider_prices(profile, on=observation.observed_at.date()).get(
            (provider, observation.model.id)
        ),
        infrastructure_usd=known_infrastructure_usd(profile),
        markup=markup,
    )


def provider_turn_debit(totals: UsageTotals, *, markup: Decimal) -> float | None:
    """The turn's debit in USD, markup included; None when it is not known."""
    if not isinstance(totals, ProviderUsageTotals) or not totals.selected:
        return None
    debit = Decimal(0)
    for observation in totals.selected:
        cost = _guessed_debit(observation, markup)
        if cost is None:
            return None
        debit += cost
    return float(debit)


@dataclass(eq=False)
class _Footer:
    show: ShowDebit
    context: contextvars.Context
    place: tuple[str, str, str | None] | None
    expires: float
    #: The debit and whether it is an estimate, as shown and as last settled.
    shown: tuple[Decimal, bool] | None
    latest: tuple[Decimal, bool] | None = None
    final: bool = False
    #: The turn this footer closes, with its markup, and what its helpers used as shown.
    turn: TurnObservation | None = None
    markup: Decimal = Decimal(1)
    sides: tuple[Decimal, bool, bool] | None = None
    #: The one edit in flight; it shows `latest` until that one landed.
    task: asyncio.Task[None] | None = None


def _place(outcome: TurnObservation | None) -> tuple[str, str, str | None] | None:
    return (
        None if outcome is None else (str(outcome.tenant_id), outcome.platform, outcome.thread_id)
    )


def _sides(outcome: TurnObservation | None, markup: Decimal) -> tuple[Decimal, bool, bool] | None:
    """What a footer shows of the turn's helpers: the sum, whether all is known, its mark."""
    return None if outcome is None else (*outcome.side_cost(markup), outcome.side_estimated)


@dataclass(eq=False)
class _Watch:
    """A helper's turn, whose late usage counts toward the turn that asked it."""

    turn: TurnObservation
    changed: Callable[[], None]
    place: tuple[str, str, str | None] | None
    expires: float


class LateTurnCosts:
    """Debits settled for a turn's usage, and footers waiting for them, in this process.

    Best effort: a footer keeps the cost it posted with once a later turn starts in
    its thread (`release`: that turn may edit the message), once its re-reads are
    over (`max_age_s`), or once `max_waiting` newer footers pushed it out. A debit
    another process settles never reaches this one. A refused or failed edit is
    retried after each of `retry_s`. Nothing here raises into, or waits inside, the
    settlement that calls it.
    """

    def __init__(
        self,
        *,
        max_waiting: int = 256,
        max_age_s: float = sum(DELAYS_S) + 60.0,
        retry_s: Sequence[float] = (1.0, 4.0, 16.0),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max_waiting, self._max_age_s, self._retry_s = max_waiting, max_age_s, retry_s
        self._clock = clock
        #: Each key's debit, whether it was final and whether it was an estimate.
        self._settled: OrderedDict[tuple[str, str], tuple[Decimal, bool, bool]] = OrderedDict()
        self._waiting: OrderedDict[tuple[str, str], _Footer] = OrderedDict()
        self._watches: OrderedDict[uuid.UUID, _Watch] = OrderedDict()
        self._shows: set[asyncio.Task[None]] = set()

    def turn_debit(self, totals: UsageTotals, *, markup: Decimal, show: ShowDebit) -> float | None:
        """The debit a finished turn's footer shows; `show` gets one settled after this.

        Only a turn of one observation can take a later debit: a GPT turn's own usage.
        A turn of many (a self-hosted turn's requests) shows their sum once each settled.
        `show` returns whether it edited the footer in.
        """
        guessed = provider_turn_debit(totals, markup=markup)
        if not isinstance(totals, ProviderUsageTotals):
            return guessed
        if len(totals.selected) != 1:
            settled = [self._settled.get((o.session.id, o.id)) for o in totals.selected]
            if guessed is not None or not settled or None in settled:
                return guessed
            return float(sum(debit for debit, _, _ in filter(None, settled)))
        (observation,) = totals.selected
        key = (observation.session.id, observation.id)
        debit, final, estimated = self._settled.get(
            key, (None, observation.final, observation.estimated)
        )
        if not final:
            now = self._clock()
            while self._waiting and next(iter(self._waiting.values())).expires <= now:
                self._waiting.popitem(last=False)
            # The footer renders in the turn's context (its backend line), not the re-read's.
            outcome = current_outcome.get()
            self._waiting[key] = _Footer(
                show,
                contextvars.copy_context(),
                _place(outcome),
                now + self._max_age_s,
                None if debit is None else (debit, estimated),
                turn=outcome,
                markup=markup,
                sides=_sides(outcome, markup),
            )
            self._bound(self._waiting, key)
        return guessed if debit is None else float(debit)

    def follow_sides(
        self,
        outcome: TurnObservation,
        *,
        own: float,
        estimated: bool,
        markup: Decimal,
        show: ShowDebit,
    ) -> None:
        """A turn whose own cost is final has a footer too, when helpers ran beside it: what
        they used may still change (`poke`). `show` gets the turn's own debit, as for a late one.
        A turn whose own usage is not final has this footer already."""
        if not outcome.side_costs or any(f.turn is outcome for f in self._waiting.values()):
            return
        key = ("turn", str(outcome.id))
        self._waiting[key] = _Footer(
            show,
            contextvars.copy_context(),
            _place(outcome),
            self._clock() + self._max_age_s,
            (Decimal(str(own)), estimated),
            (Decimal(str(own)), estimated),
            final=True,
            turn=outcome,
            markup=markup,
            sides=_sides(outcome, markup),
        )
        self._bound(self._waiting, key)

    def watch(
        self, helper: TurnObservation, asker: TurnObservation, changed: Callable[[], None]
    ) -> None:
        """Usage `settle` is handed for a request of `helper`'s turn is noted on it, and
        `changed` called, as long as the footer of `asker` can still take it."""
        self._watches[helper.id] = _Watch(
            helper, changed, _place(asker), self._clock() + self._max_age_s
        )
        self._bound(self._watches, helper.id)

    def poke(self, outcome: TurnObservation) -> None:
        """What the turn's helpers used changed: its footer shows the new sum."""
        for key, footer in self._waiting.items():
            if footer.turn is outcome:
                if footer.expires <= self._clock():
                    del self._waiting[key]
                else:
                    self._start(key, footer)
                return

    def estimated(self, totals: UsageTotals) -> bool:
        """Whether the debit `turn_debit` shows counts an estimate."""
        if not isinstance(totals, ProviderUsageTotals):
            return False
        settled = ((self._settled.get((o.session.id, o.id)), o) for o in totals.selected)
        return any(o.estimated if entry is None else entry[2] for entry, o in settled)

    def release(self, tenant_id: object, platform: str, thread_id: str | None) -> None:
        """A turn starts in this thread: earlier footers there take no later debit."""
        place = (str(tenant_id), platform, thread_id)
        for key in [key for key, footer in self._waiting.items() if footer.place == place]:
            del self._waiting[key]
        for helper in [id_ for id_, watch in self._watches.items() if watch.place == place]:
            del self._watches[helper]

    def _bound[K, V](self, entries: OrderedDict[K, V], key: K) -> None:
        entries.move_to_end(key)
        while len(entries) > self._max_waiting:
            entries.popitem(last=False)

    def settle(
        self,
        observation: UsageObservation,
        *,
        price: ProviderPrice | None,
        infrastructure_usd: Decimal | None,
        markup: Decimal,
    ) -> None:
        """Hand a recorded revision's debit to the footer waiting on it; never raises or waits."""
        key = (observation.session.id, observation.id)
        self._count_for_helpers(observation, price, infrastructure_usd)
        try:
            debit = observation_debit(
                observation, price, infrastructure_usd=infrastructure_usd, markup=markup
            )
        except Exception:  # the footer is cosmetic: the settlement that called this goes on
            log.warning("late_turn_cost.price_failed", key=":".join(key), exc_info=True)
            return
        footer = self._waiting.get(key)
        if footer is not None and footer.expires <= self._clock():
            del self._waiting[key]
            return
        if footer is None:
            if debit is not None:  # settled before the footer rendered: it takes this one
                self._settled[key] = (debit, observation.final, observation.estimated)
                self._bound(self._settled, key)
            return
        if debit is None:
            if observation.final:
                del self._waiting[key]
            return
        footer.latest, footer.final = (debit, observation.estimated), observation.final
        self._start(key, footer)

    def _start(self, key: tuple[str, str], footer: _Footer) -> None:
        if footer.task is not None and not footer.task.done():
            return  # one edit per footer: the one in flight shows the newest debit next
        if self._shown(footer):
            if self._over(footer):
                del self._waiting[key]
            return
        footer.task = asyncio.get_running_loop().create_task(
            self._show(key, footer), context=footer.context
        )
        self._shows.add(footer.task)
        footer.task.add_done_callback(self._shows.discard)

    def _shown(self, footer: _Footer) -> bool:
        """Whether the footer already shows the newest debit and what the helpers used."""
        sides = _sides(footer.turn, footer.markup)
        return footer.latest == footer.shown and sides == footer.sides

    def _over(self, footer: _Footer) -> bool:
        """Whether nothing can change what the footer shows: its debit is final, and no
        helper ran beside the turn."""
        return footer.final and not (footer.turn is not None and footer.turn.side_costs)

    def _count_for_helpers(
        self, observation: UsageObservation, price: ProviderPrice | None, infra: Decimal | None
    ) -> None:
        """A request a helper's turn recorded before its provider reported it: its turn
        takes the report, and what its asker shows is told."""
        ref = {"session_id": observation.session.id, "event_id": observation.id}
        for id_, watch in list(self._watches.items()):
            if watch.expires <= self._clock():
                del self._watches[id_]
            elif ref in watch.turn.usage_refs():
                try:
                    watch.turn.note_usage(
                        observation, metered=True, provider_price=price, infrastructure_usd=infra
                    )
                    watch.changed()
                except Exception:  # the footer is cosmetic: the settlement that called this goes on
                    log.warning("late_turn_cost.helper_failed", exc_info=True)

    async def wait(self) -> None:
        """Until every footer edit started so far has finished."""
        while self._shows:
            # Not gather: on finished tasks it never yields, so their removal never runs.
            await asyncio.wait(self._shows)

    async def _show(self, key: tuple[str, str], footer: _Footer) -> None:
        delays, attempt, trying = (0.0, *self._retry_s), 0, footer.latest
        while attempt < len(delays):
            await asyncio.sleep(delays[attempt])
            latest = footer.latest
            if self._waiting.get(key) is not footer or latest is None:
                return  # released or expired
            if self._shown(footer):
                if self._over(footer):
                    del self._waiting[key]
                return
            sides = _sides(footer.turn, footer.markup)
            try:
                applied = await footer.show(float(latest[0]), estimated=latest[1])
            except Exception:  # a footer edit is cosmetic: a failed one is retried, then dropped
                log.warning("late_turn_cost.show_failed", key=":".join(key), exc_info=True)
                applied = False
            if applied:
                footer.shown, footer.sides = latest, sides
            attempt = 0 if applied else attempt + 1
            if footer.latest != trying:  # settled meanwhile: the newest debit gets its own tries
                attempt, trying = 0, footer.latest


#: The process's waiting footers, shared by every chat platform's lifecycle.
LATE_TURN_COSTS = LateTurnCosts()
