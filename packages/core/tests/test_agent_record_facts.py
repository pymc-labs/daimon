"""What a Daimon-owned record's tools say about web search, as policy reads them."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_record_facts import agent_facts
from daimon.core.features.model_input import SessionToolset, builtins_of
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.turn.web_search_sources import claude_searches
from mux.contracts.ids import ModelRef, ResourceRef, Revision
from mux.contracts.resources import Agent, AgentSpec, ToolSpec

_PLACE = FeaturePlace(uuid.UUID(int=1), "slack", agent_id="sh_agent_x", backend="selfhosted")
_BASE = ("bash", "read", "edit", "grep", "glob", "write")


def _agent(provider: str, tools: tuple[ToolSpec, ...] | None) -> Agent:
    return Agent(
        ref=ResourceRef(
            id="sh_agent_x",
            kind="agent",
            provider=provider,  # pyright: ignore[reportArgumentType]
            account_scope_id="t",
            tenant_id=str(uuid.UUID(int=1)),
        ),
        revision=Revision(local=0),
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        spec=AgentSpec(name="a", model=ModelRef(provider=provider, id="m"), tools=tools),  # pyright: ignore[reportArgumentType]
    )


def _facts(agent: Agent) -> BetaManagedAgentsAgent:
    return agent_facts(agent, tenant_id=str(uuid.UUID(int=1)))


def _searches(agent: Agent, *places: ResolvedFeature) -> bool:
    facts = _facts(agent)
    features = FeatureSnapshot(_PLACE, 1, {place.key: place for place in places})
    return claude_searches(
        [tool.model_dump(mode="json") for tool in facts.tools],
        SessionToolset.of(features, builtins_of(facts)),
    )


@pytest.mark.parametrize(
    "tools", [None, (), tuple(ToolSpec(name=n, kind="builtin") for n in _BASE)]
)
def test_a_self_hosted_agent_searches_until_a_place_turns_it_off(
    tools: tuple[ToolSpec, ...] | None,
) -> None:
    agent = _agent("selfhosted", tools)
    assert _searches(agent)
    for tier in ("deployment", "workspace", "channel", "thread"):
        assert not _searches(agent, ResolvedFeature("tool.web_search", "off", tier)), tier


def test_a_self_hosted_record_still_allows_its_own_builtins_only() -> None:
    listed = tuple(ToolSpec(name=n, kind="builtin") for n in ("bash", "read"))
    builtins = builtins_of(_facts(_agent("selfhosted", listed)))
    assert {name: on for name, on in builtins.items() if on is not False} == {
        "bash": True,
        "read": True,
        "web_search": None,
    }


def test_another_provider_record_keeps_its_own_web_search_setting() -> None:
    assert not _searches(_agent("openai", (ToolSpec(name="bash", kind="builtin"),)))
    assert _searches(_agent("openai", (ToolSpec(name="web_search", kind="builtin"),)))
