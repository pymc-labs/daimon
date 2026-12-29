"""What an asking turn's copies and temporary helpers cost together, priced as they run.

They share one budget (`TURN_BUDGET_USD`). A helper's price is fixed before it starts, so
one whose cost can't be counted never runs.
"""

from __future__ import annotations

from collections.abc import Hashable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Final

from daimon.core.billing_panel import spend_over_cap
from daimon.core.pricing import (
    MODEL_PRICING,
    ModelRates,
    ProviderPrice,
    cost_of_totals,
    provider_prices,
)
from daimon.core.self_helpers import TURN_BUDGET_USD
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import priced_cents
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider
from mux.profiles.selfhosted import LOOP

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.deps import TurnDeps
    from daimon.core.turn.state import TurnState

BUDGET_SPENT: Final = "Your helpers used up their spending limit for this message. Answer now."
COST_UNKNOWN: Final = (
    "A helper's cost could not be counted, so no more helpers can run. Answer now."
)
UNPRICED: Final = "the price of its model is not known."


@dataclass(frozen=True)
class HelperPrice:
    """What a helper's model costs: Claude's rates, or another provider's tariff."""

    provider: Provider
    rates: ModelRates | ProviderPrice

    def cost(self, state: TurnState) -> Decimal | None:
        """What the turn cost so far at list price, in US dollars; None when it can't be known."""
        if isinstance(self.rates, ModelRates):
            cost = cost_of_totals(state.usage_totals, state.long_prompt_usage_totals, self.rates)
            return None if cost is None else Decimal(str(cost))
        if not isinstance(state.usage_totals, ProviderUsageTotals):
            # Nothing reported: not yet while it runs. Once it ended it cost nothing if nothing
            # came back (the provider was down), else what nobody can count.
            return None if state.termination is not None and state.content else Decimal(0)
        cents = priced_cents(state.usage_totals.selected, self.rates, self.provider)
        return None if cents is None else cents / 100


async def helper_price(
    deps: TurnDeps, admission: Admission, *, now: datetime
) -> HelperPrice | None:
    """The price of the model an admitted helper runs on; None when it isn't known."""
    from daimon.core.selfhosted_models import load_turn_setup
    from daimon.core.selfhosted_usage import SelfhostedTariff
    from daimon.core.turn.shown_model import shown_model

    shown, revision = shown_model(admission), admission.backend_revision
    if shown.provider == DEFAULT_BACKEND or revision is None:
        rates = MODEL_PRICING.get(shown.id)
    elif shown.provider != LOOP.provider:
        rates = provider_prices(revision.profile).get((shown.provider, shown.id))
    else:
        assert admission.grant is not None, "an admitted turn keeps its grant"
        try:
            async with deps.sessionmaker() as session:
                turn = await load_turn_setup(
                    session,
                    admission.grant.tenant_id,
                    shown.id,
                    agent_id=admission.agent.id,
                    settings=deps.settings,
                    now=now,
                )
        except AdmissionDenied:
            return None
        rates = SelfhostedTariff.offered(turn.model, turn.setup).price(now.date())
    return None if rates is None else HelperPrice(shown.provider, rates)


@dataclass
class HelperBudget:
    """One asking turn's helper spending: what each run cost so far, and when to stop."""

    # A run is one turn of one session: a helper asked again, or whose session was
    # replaced, is another run, so what it cost before still counts.
    costs: dict[Hashable, Decimal] = field(default_factory=dict[Hashable, Decimal])
    unknown: bool = False

    def note(self, run: Hashable, cost: Decimal | None) -> None:
        """What `run` cost so far; an uncountable cost ends the budget, never counts as free."""
        if cost is None:
            self.unknown = True
        else:
            self.costs[run] = cost

    def refusal(self) -> str | None:
        """Why no helper may start, and those running must stop; None while money is left."""
        if self.unknown:
            return COST_UNKNOWN
        spent = float(sum(self.costs.values(), Decimal(0)))
        return BUDGET_SPENT if spend_over_cap(spent, TURN_BUDGET_USD) else None
