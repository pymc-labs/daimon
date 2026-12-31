"""The cost a reply shows counts what its helpers used, and says when part is not known."""

import uuid
from decimal import Decimal

from daimon.core.turn.outcomes import SideCost, TurnObservation
from daimon.core.turn.side_costs import helper_turn_cost, shown_cost, shown_refs
from daimon.testing.usage_calls import MODEL_CALL_USD, model_call
from sqlalchemy.ext.asyncio import async_sessionmaker

TENANT = uuid.uuid4()
CALL = Decimal(MODEL_CALL_USD)


def _turn() -> TurnObservation:
    return TurnObservation(async_sessionmaker(), TENANT, "web", session_id="session")


def test_the_cost_shown_is_the_turns_own_plus_its_helpers_with_the_markup() -> None:
    turn = _turn()
    with turn.activate():
        assert shown_cost(0.25, markup=Decimal(2)) == (0.25, False), "no helper, no change"
        turn.side_costs["a"] = SideCost(Decimal("0.5"))
        turn.side_costs["b"] = SideCost(Decimal("0.25"))
        assert shown_cost(0.25, markup=Decimal(2)) == (1.75, False)
        turn.side_costs["c"] = SideCost(None)
        assert shown_cost(0.25, markup=Decimal(2)) == (1.75, True), "one is not known yet"
        assert shown_cost(0.25, markup=Decimal(2), estimated=True) == (1.75, True)
        assert shown_cost(None, markup=Decimal(2)) == (None, False), "its own cost is unknown"


def test_a_cost_is_shown_unchanged_outside_a_turn() -> None:
    assert shown_cost(0.25, markup=Decimal(2)) == (0.25, False)


def test_a_helpers_turn_cost_is_its_own_requests_and_its_copies() -> None:
    helper = _turn()
    helper.note_usage(model_call(TENANT, "a"), metered=True)
    copies = SideCost(Decimal("0.5"), ({"session_id": "copy", "event_id": "x"},))
    helper.side_costs["thread"] = copies
    cost = helper_turn_cost(helper, status="done")
    assert cost.usd == CALL + Decimal("0.5"), "what the helper used and what its copies used"
    assert cost.refs == ({"session_id": "session", "event_id": "a"}, *copies.refs)
    helper.side_costs["later"] = SideCost(None)
    assert helper_turn_cost(helper, status="done").usd is None, "a copy's cost is not known yet"


def test_an_estimate_in_what_a_helper_used_marks_every_sum_that_counts_it() -> None:
    helper, turn = _turn(), _turn()
    usage = model_call(TENANT, "a")
    helper.note_usage(usage.model_copy(update={"estimated": True}), metered=True)
    turn.side_costs["ask"] = helper_turn_cost(helper, status="done")
    with turn.activate():
        assert shown_cost(0.25, markup=Decimal(1)) == (0.25 + float(CALL), True)
    asker = _turn()
    asker.side_costs["leader"] = helper_turn_cost(turn, status="stopped")
    assert asker.side_estimated, "a helper's own copy was estimated"


def test_an_answer_with_nothing_reported_is_not_known_but_no_answer_is_free() -> None:
    helper = _turn()
    assert helper_turn_cost(helper, status="done").usd is None, "the provider has not told yet"
    assert helper_turn_cost(helper, status="stopped").usd == 0, "it stopped or failed before any"
    helper.note_usage(model_call(TENANT, "a", priced=False))
    assert helper_turn_cost(helper, status="stopped").usd is None, "a request with no price"


def test_an_ask_still_open_has_no_final_cost_but_keeps_its_requests() -> None:
    helper = _turn()
    helper.note_usage(model_call(TENANT, "a"), metered=True)
    for status in ("queued", "running"):
        cost = helper_turn_cost(helper, status=status)
        assert cost.usd is None and cost.refs == ({"session_id": "session", "event_id": "a"},)


def test_a_reply_prices_again_from_its_own_requests_and_every_helpers() -> None:
    turn = _turn()
    turn.note_usage(model_call(TENANT, "own"), metered=True)
    turn.side_costs["ask"] = SideCost(CALL, ({"session_id": "helper", "event_id": "h"},))
    assert shown_refs(turn) == [
        {"session_id": "session", "event_id": "own"},
        {"session_id": "helper", "event_id": "h"},
    ]
    assert turn.usage_refs() == [{"session_id": "session", "event_id": "own"}], (
        "the outcome row keeps the turn's own"
    )
