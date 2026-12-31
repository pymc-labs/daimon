"""The cost a finished reply shows, with what its helpers and copies used.

Every platform prices the turn's own usage its own way. This is where the rest joins it, so
the four of them (and a reply read later) show the same sum, and the money left agrees.
"""

from __future__ import annotations

from decimal import Decimal

from daimon.core.provider_turn_cost import LATE_TURN_COSTS, ShowDebit
from daimon.core.stores.domain import HelperAskStatus
from daimon.core.turn.outcomes import SideCost, TurnObservation, current_outcome

_LIST_PRICE = Decimal(1)


def shown_cost(
    own: float | None, *, markup: Decimal, estimated: bool = False, show: ShowDebit | None = None
) -> tuple[float | None, bool]:
    """The turn's own cost plus what its helpers used, and whether part of it is an estimate.

    Nothing while the turn's own cost is not known. Read from the running turn's record.
    `show` is the footer this renders: it is edited when what the helpers used changes.
    """
    observation = current_outcome.get()
    if own is None or observation is None:
        return own, estimated
    if show is not None:
        LATE_TURN_COSTS.follow_sides(
            observation, own=own, estimated=estimated, markup=markup, show=show
        )
    extra, known = observation.side_cost(markup)
    return own + float(extra), estimated or observation.side_estimated or not known


def shown_refs(observation: TurnObservation) -> list[dict[str, str]]:
    """The billed requests of the turn and of everything that ran beside it, as a reply
    kept for the web app prices them again later. The outcome row keeps the turn's own.

    Empty while a part is unread: priced from the others alone, the reply would show too little
    and lose its estimate mark."""
    if any(cost.unread for cost in observation.side_costs.values()):
        return []
    return [
        *observation.usage_refs(),
        *(ref for cost in observation.side_costs.values() for ref in cost.refs),
    ]


def helper_turn_cost(observation: TurnObservation, *, status: HelperAskStatus) -> SideCost:
    """What one helper's turn used so far, from its own record, with its own copies.

    Not known while a request has no price, nor while the ask is open. An ask that finished
    `done` with nothing reported has used something its provider has not told yet; any other
    that never answered used nothing.
    """
    own = observation.billed_cost(_LIST_PRICE)
    refs = shown_refs(observation)
    if status in ("queued", "running"):
        return SideCost(None, tuple(refs))
    if own is None and not refs and status != "done":
        own = Decimal(0)
    copies, known = observation.side_cost(_LIST_PRICE)
    return SideCost(
        own + copies if own is not None and known else None,
        tuple(refs),
        estimated=observation.estimated or observation.side_estimated,
    )


def follow_helper(helper: TurnObservation, asker: TurnObservation, ask: str) -> None:
    """From its start, an ask's cost is on the asking turn's record, not known yet; usage its
    provider reports after the ask ended (`LATE_TURN_COSTS`) is counted there when it comes."""
    asker.side_costs[ask] = SideCost(None)
    LATE_TURN_COSTS.watch(
        helper, asker, lambda: count_helper_cost(asker, ask, helper, status="done")
    )


def count_helper_cost(
    asker: TurnObservation, ask: str, helper: TurnObservation, *, status: HelperAskStatus
) -> None:
    """Put what an ask's turn used so far on the asking turn's record; a footer already
    showing the turn takes the change."""
    cost = helper_turn_cost(helper, status=status)
    if asker.side_costs.get(ask) != cost:
        asker.side_costs[ask] = cost
        LATE_TURN_COSTS.poke(asker)
