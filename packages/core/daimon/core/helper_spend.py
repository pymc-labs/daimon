"""What the helpers an asking turn itself started cost together, priced as they run: its
copies, its temporary helpers and the agents made during it.

They share one budget (`TURN_BUDGET_USD`). A helper's price is fixed before it starts, so
one on a model with no known price never runs. Usage a provider had not reported when the
helper's turn ended counts as `UNREPORTED_USD`: never free, and never why the others stop.
"""

from __future__ import annotations

from collections.abc import Hashable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Final, cast

from anthropic import APIError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.billing_panel import spend_over_cap
from daimon.core.pricing import (
    MODEL_PRICING,
    ModelRates,
    ProviderPrice,
    cost_of_totals,
    provider_prices,
)
from daimon.core.self_helpers import TURN_BUDGET_USD
from daimon.core.session_ports_compat import (
    retrieve_session_record,
    session_budget,
    update_session_record,
)
from daimon.core.temporary_helpers import session_money
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import priced_cents
from daimon.core.turn.state import TurnState, UsageTotals
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import Provider, Revision, Scope
from mux.profiles.selfhosted import LOOP

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.deps import TurnDeps
    from daimon.core.turn.prepare import PreparedTurn

BUDGET_SPENT: Final = "Your helpers used up their spending limit for this message. Answer now."
UNPRICED: Final = "the price of its model is not known."
UNREPORTED_USD: Final = Decimal(1)


@dataclass(frozen=True)
class HelperPrice:
    """What a helper's model costs: Claude's rates, or another provider's tariff."""

    provider: Provider
    rates: ModelRates | ProviderPrice

    def cost(self, state: TurnState, *, ended: bool) -> Decimal:
        """What the turn cost so far at list price, in US dollars. Once it `ended`, whatever it
        used that was not reported, or can't be priced, adds `UNREPORTED_USD`."""
        costs = self._costs(state)
        known = sum((cost for cost in costs if cost is not None), Decimal(0))
        # Nothing reported and nothing said: the provider was down, which costs nothing.
        unreported = None in costs or (not costs and bool(state.content))
        return known + UNREPORTED_USD if ended and unreported else known

    def _costs(self, state: TurnState) -> list[Decimal | None]:
        """The cost of each reading of the turn's usage; None for one that can't be priced."""
        used = state.usage_totals
        if isinstance(self.rates, ModelRates):
            if used == UsageTotals():
                return []
            cost = cost_of_totals(used, state.long_prompt_usage_totals, self.rates)
            return [None if cost is None else Decimal(str(cost))]
        costs: list[Decimal | None] = []
        for each in used.selected if isinstance(used, ProviderUsageTotals) else ():
            try:
                cents = priced_cents([each], self.rates, self.provider)
            except (ValueError, ArithmeticError):
                cents = None  # e.g. a cache write the tariff does not price
            costs.append(None if cents is None else cents / 100)
        return costs


@dataclass(frozen=True)
class LimitedSession:
    """A helper's session on Claude under Claude's own spending limit (`session_money`). Its
    cost is read from the session, which counts the agent's copies; the turn's usage doesn't."""

    client: AsyncAnthropic
    scope: Scope
    id: str
    before: Decimal
    """What it had cost before this turn, in US dollars."""

    @classmethod
    async def of(cls, deps: TurnDeps, prepared: PreparedTurn) -> LimitedSession | None:
        """The session a helper's turn was bound to, allowed what is left now; None for one
        without a limit. A new one started with its limit; one asked again may be at its last."""
        from daimon.core.turn.prepare import admitted_session_scope

        admission, session_id = prepared.admission, prepared.ma_session_id
        money = session_money(admission)
        if money is None:
            return None
        assert admission.grant is not None, "an admitted turn keeps its grant"
        scope = admitted_session_scope(
            admission, tenant_id=admission.grant.tenant_id, session_id=session_id
        )
        if not prepared.reused:
            return cls(deps.anthropic, scope, session_id, Decimal(0))
        session = await retrieve_session_record(deps.anthropic, session_id, scope=scope)
        if getattr(session, "budget", None) is None:
            return None  # Started before its agent led copies, so it has none.
        before = _list_cost(session)
        await update_session_record(
            deps.anthropic,
            session_id,
            scope=scope,
            agent_id=session.agent.id,
            revision=Revision(local=session.agent.version),
            budget=session_budget(before + money),
        )
        return cls(deps.anthropic, scope, session_id, before)

    async def cost(self, session_id: str) -> Decimal:
        """What the turn cost, now that it ended in `session_id`: a lost session is replaced."""
        try:
            session = await retrieve_session_record(self.client, session_id, scope=self.scope)
        except APIError:
            return UNREPORTED_USD
        return _list_cost(session) - (self.before if session_id == self.id else Decimal(0))


def _list_cost(session: BetaManagedAgentsSession) -> Decimal:
    """What a session cost so far at list price, in US dollars. The SDK has no field for it yet."""
    usage = session.usage.to_dict()
    return Decimal(cast(dict[str, str], usage["list_cost"])["amount"]) / 100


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

    def note(self, run: Hashable, cost: Decimal) -> None:
        """What `run` cost so far; a later reading that knows less never lowers it."""
        self.costs[run] = max(cost, self.costs.get(run, Decimal(0)))

    def left(self) -> Decimal:
        """What the helpers may still cost, in US dollars."""
        return max(TURN_BUDGET_USD - sum(self.costs.values(), Decimal(0)), Decimal(0))

    def refusal(self) -> str | None:
        """Why no helper may start, and those running must stop; None while money is left."""
        spent = float(sum(self.costs.values(), Decimal(0)))
        return BUDGET_SPENT if spend_over_cap(spent, TURN_BUDGET_USD) else None
