"""Which targets carry the source agent's description."""

from __future__ import annotations

from typing import Literal

import pytest
from daimon.core.turn.runtime_manifest import kept_description, preview_source_drops
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec

from .source_projection_support import captured_source


@pytest.mark.parametrize(("provider", "kept"), [("openai", None), ("gemini", "Answers questions")])
def test_an_openai_target_drops_the_description_it_cannot_read_back(
    provider: Literal["openai", "gemini"], kept: str | None
) -> None:
    """The OpenAI driver refuses a description, so no OpenAI target carries one."""
    spec = AgentSpec(
        name="a", description="Answers questions", model=ModelRef(provider="anthropic", id="m")
    )
    assert kept_description(spec, ModelRef(provider=provider, id="m")) == kept


def test_an_openai_agent_with_a_description_is_prepared_without_it() -> None:
    """The OpenAI driver refuses a description, so an agent already on OpenAI drops it too."""
    source = captured_source()
    assert source.effective_spec is not None
    model = ModelRef(provider="openai", id="gpt-6-luna")
    spec = source.effective_spec.model_copy(
        update={"description": "Answers questions", "model": model, "extensions": ()}
    )
    source = source.model_copy(
        update={
            "effective_spec": spec,
            "required_capabilities": (),
            "asks_before_publishing": False,
        }
    )
    assert preview_source_drops(source, model).description is None, "no description reaches OpenAI"
