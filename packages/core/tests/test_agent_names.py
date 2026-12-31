"""Configured names have one comparison and one catalog lookup."""

import pytest
from daimon.core.agent_names import (
    AgentNameResolutionError,
    catalog_agent_spelling,
    same_configured_agent,
)


def test_configured_name_comparison_uses_case_and_unicode_normalization() -> None:
    assert same_configured_agent("ＳＵＰＰＯＲＴ", "support")
    assert same_configured_agent("Support", "support")
    assert not same_configured_agent("support", "another")
    assert not same_configured_agent(None, None)


def test_catalog_spelling_is_unique_and_keeps_the_agents_own_case() -> None:
    assert catalog_agent_spelling("support", ["Support"]) == "Support"
    with pytest.raises(AgentNameResolutionError, match="not found"):
        catalog_agent_spelling("missing", ["Support"])
    with pytest.raises(AgentNameResolutionError, match="ambiguous"):
        catalog_agent_spelling("support", ["Support", "support"])
