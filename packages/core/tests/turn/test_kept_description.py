"""Which targets carry the source agent's description."""

from __future__ import annotations

from typing import Literal

import pytest
from daimon.core.turn.runtime_manifest import kept_description
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec


@pytest.mark.parametrize(("provider", "kept"), [("openai", None), ("gemini", "Answers questions")])
def test_an_openai_target_drops_the_description_it_cannot_read_back(
    provider: Literal["openai", "gemini"], kept: str | None
) -> None:
    """A copied description would never read back from OpenAI and would count as drift."""
    spec = AgentSpec(
        name="a", description="Answers questions", model=ModelRef(provider="anthropic", id="m")
    )
    assert kept_description(spec, ModelRef(provider=provider, id="m")) == kept
