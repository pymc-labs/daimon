"""A conversation's model options: capped, searchable, the agent's own always last."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.core import thread_model_flow as flow
from daimon.core.model_switch import ModelPicker
from daimon.core.models_catalog import ModelChoice


def _picker(count: int) -> ModelPicker:
    choices = tuple(
        ModelChoice(
            id=f"m{i}", label=f"Model {i}", description=None, is_default=False, provider="openai"
        )
        for i in range(count)
    )
    return ModelPicker(choices=choices, current=choices[0].model)


@pytest.fixture
def offer(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(flow.channel_backend, "backend_selection_enabled", lambda _turn: True)
    monkeypatch.setattr(flow, "thread_model_picker", AsyncMock(return_value=_picker(60)))


async def test_a_long_offer_is_cut_to_the_limit_and_flagged_with_the_default_last(
    offer: None,
) -> None:
    """The first matches fill the limit less one; the agent's own default is never cut."""
    found = await flow.thread_options(MagicMock(), MagicMock(), limit=25)
    assert (len(found.options), found.more) == (25, True)
    assert found.options[-1].value == "default"


async def test_a_query_finds_models_past_the_cut_and_a_miss_leaves_the_default(
    offer: None,
) -> None:
    """The search reads the whole offer; no match leaves only the agent's own default."""
    found = await flow.thread_options(MagicMock(), MagicMock(), limit=25, query="model 5")
    assert [o.value for o in found.options][:-1] == [f"openai:m{i}" for i in (5, *range(50, 60))]
    none = await flow.thread_options(MagicMock(), MagicMock(), limit=25, query="zzz")
    assert [o.value for o in none.options] == ["default"]


async def test_an_offer_that_fits_is_listed_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    """At the limit nothing is cut and no search is offered."""
    monkeypatch.setattr(flow.channel_backend, "backend_selection_enabled", lambda _turn: True)
    monkeypatch.setattr(flow, "thread_model_picker", AsyncMock(return_value=_picker(24)))
    found = await flow.thread_options(MagicMock(), MagicMock(), limit=25)
    assert (len(found.options), found.more) == (25, False)
