"""A model choice past what a Teams card lists: an `Input.ChoiceSet` that asks the bot for
matches as the person types.

The input carries a `Data.Query` naming a dataset; Teams sends an `application/search` invoke
with the typed text, and the answer lists the first matches
(`daimon.core.model_switch.ModelPicker.limited`). A pick from it is submitted as any other
choice and is checked like any other pick.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

from microsoft_teams.api import SearchInvokeResponse, SearchInvokeResponseValue, SearchInvokeResult
from microsoft_teams.cards import ChoiceSetInput, QueryData

SEARCH_LIMIT: Final = 100
#: The dataset of a conversation's model pick; the conversation is the invoke's own.
THREAD_DATASET: Final = "daimon.models:thread"
#: The dataset of an agent's model on its details card, followed by the agent's name.
AGENT_DATASET: Final = "daimon.models:agent:"


def typeahead(choice_set: ChoiceSetInput, dataset: str) -> ChoiceSetInput:
    """`choice_set` searching `dataset` as the person types; its own choices show first."""
    choice_set.style = "filtered"
    choice_set.placeholder = "Type to narrow"
    choice_set.choices_data = QueryData(dataset=dataset)
    return choice_set


def results(found: Iterable[tuple[str, str]]) -> SearchInvokeResponse:
    """The answer to a search: `(title, value)` for each match."""
    return SearchInvokeResponse(
        value=SearchInvokeResponseValue(
            results=[SearchInvokeResult(title=title, value=value) for title, value in found]
        )
    )
