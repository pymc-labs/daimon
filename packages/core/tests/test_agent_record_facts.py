"""What a Daimon-owned record's tools say about web search, as policy reads them."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from daimon.core.agent_record_facts import agent_facts
from daimon.core.turn.web_search_sources import claude_searches
from mux.contracts.ids import ResourceRef, Revision
from mux.contracts.resources import Agent, AgentSpec, ModelRef, ToolSpec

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


def _searches(agent: Agent) -> bool:
    facts = agent_facts(agent, tenant_id=str(uuid.UUID(int=1)))
    return claude_searches([tool.model_dump(mode="json") for tool in facts.tools])


@pytest.mark.parametrize("tools", [None, tuple(ToolSpec(name=n, kind="builtin") for n in _BASE)])
def test_a_self_hosted_record_leaves_web_search_to_the_feature_tiers(
    tools: tuple[ToolSpec, ...] | None,
) -> None:
    assert _searches(_agent("selfhosted", tools))


def test_a_self_hosted_record_still_allows_its_own_builtins_only() -> None:
    listed = tuple(ToolSpec(name=n, kind="builtin") for n in ("bash", "read"))
    (toolset,) = agent_facts(_agent("selfhosted", listed), tenant_id="t").model_dump(mode="json")[
        "tools"
    ]
    assert toolset["default_config"]["enabled"] is False
    assert {c["name"] for c in toolset["configs"]} == {"bash", "read", "web_search"}


def test_another_provider_record_keeps_its_own_web_search_setting() -> None:
    assert not _searches(_agent("openai", (ToolSpec(name="bash", kind="builtin"),)))
    assert _searches(_agent("openai", (ToolSpec(name="web_search", kind="builtin"),)))
