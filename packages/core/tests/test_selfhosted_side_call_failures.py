"""A self-hosted side call that failed after it was sent comes back with no text and the
usage it spent: each caller treats it as a failed call, and its usage is still metered."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any, cast

from daimon.core.pricing import ProviderPrice
from daimon.core.selfhosted_models import SelfhostedSideCalls
from daimon.core.thread_classifier import classify
from daimon.core.thread_naming import suggest_thread_name
from daimon.core.thread_participation import SILENCE_ON_ERROR, ClassifierMessage
from mux.contracts.completions import CompletionResult, CompletionUsage

USAGE = CompletionUsage(input_tokens=50, output_tokens=7, cost_usd=Decimal("0.001"), request_id="g")


class _Blank:
    async def complete(self, *_args: Any, **_kwargs: Any) -> CompletionResult:
        return CompletionResult(text="", usage=USAGE)


def _side_calls() -> SelfhostedSideCalls:
    price = ProviderPrice(
        "selfhosted", "m/x", date(2026, 12, 18), Decimal(1), Decimal(2), Decimal(1)
    )
    return SelfhostedSideCalls(cast(Any, _Blank()), price, infrastructure_usd=Decimal(0))


async def test_a_title_falls_back_and_its_usage_is_reported() -> None:
    suggestion = await suggest_thread_name(
        cast(Any, None),
        message_text="hey",
        max_input_chars=2000,
        provider="selfhosted",
        selfhosted=_side_calls(),
    )
    assert suggestion.name is None, "no title: the caller falls back to the message's"
    assert (suggestion.usage, suggestion.provider) == (USAGE, "selfhosted")


async def test_the_classifier_stays_silent_and_its_usage_is_reported() -> None:
    outcome = await classify(
        cast(Any, None),
        model="m/x",
        bot_display_name="Daimon",
        recent=[ClassifierMessage("Ann", "hi", False)],
        candidates=[ClassifierMessage("Ann", "anyone?", False)],
        provider="selfhosted",
        selfhosted=_side_calls(),
    )
    assert (outcome.verdict, outcome.usage) == (SILENCE_ON_ERROR, USAGE)
