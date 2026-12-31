"""One comparison key for configured agent names."""

import unicodedata
from collections.abc import Iterable


class AgentNameResolutionError(ValueError):
    """A configured name has no unique spelling in the current agent catalog."""

    def __init__(self, name: str, reason: str) -> None:
        self.reason = reason
        super().__init__(f'Agent "{name}" is {reason} in the agent catalog.')


def normalize_agent_name(name: str) -> str:
    """Use the same Unicode and case key for routing, steering, and renames."""
    return unicodedata.normalize("NFKC", name).casefold()


def same_configured_agent(first: str | None, second: str | None) -> bool:
    """Whether two present configuration names designate the same agent."""
    return (
        first is not None
        and second is not None
        and normalize_agent_name(first) == normalize_agent_name(second)
    )


def catalog_agent_spelling(configured: str, names: Iterable[str]) -> str:
    """Find the catalog's own spelling; refuse missing or ambiguous matches."""
    matches = [name for name in names if same_configured_agent(configured, name)]
    if not matches:
        raise AgentNameResolutionError(configured, "not found")
    if len(matches) != 1:
        raise AgentNameResolutionError(configured, "ambiguous")
    return matches[0]
