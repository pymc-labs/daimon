"""The built-in integrations, as one table: the names a Space attaches and their tools.

Each integration has its key (the name in a Space's `integrations:` list, in rules and in
settings), the `daimon-mcp` tools it registers, which of them change something at the
vendor, which of those wait for a person on a card, and whether a person may sign in to
the vendor as themselves. Everything else reads this table:

- `daimon.core.spaces.INTEGRATIONS`, the names a Space may attach;
- `staged_tools.builtin_integrations`, the tools the `builtin_integrations` switch offers;
- `tool_safety.CONFIRMED_DAIMON_TOOLS`, the calls that ask first;
- the session's tools: where the switch is On, an integration with no key saved in reach
  of the place offers no tools (`keyless_tools`, `daimon.core.key_home`).

Core owns it because core decides what a session offers; the integrations' vendor code is
in the MCP server's own package. Name a tool here in the change that registers it there.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final


@dataclass(frozen=True)
class Integration:
    key: str
    tools: frozenset[str] = frozenset()
    writes: frozenset[str] = frozenset()
    """Tools that change something at the vendor."""
    confirmed: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    """Writes that wait for a person's press on a card, keyed to the input field whose
    presence makes the call the write (as `tool_safety.CONFIRMED_DAIMON_TOOLS`)."""
    person_sign_in: bool = False
    """A person may sign in to the vendor as themselves, beside the workspace's key."""

    @property
    def key_target(self) -> str:
        """Where the integration's saved key lives, beside tool server URLs."""
        return f"daimon:integration/{self.key}"


REGISTRY: Final[tuple[Integration, ...]] = (
    Integration("hubspot", person_sign_in=True),
    Integration("google"),
    Integration("toggl"),
    Integration("notion"),
    Integration("mailchimp"),
    Integration("dub"),
    Integration("linkedin"),
    Integration("site_stats"),
    Integration("spend"),
)
BY_KEY: Final[Mapping[str, Integration]] = MappingProxyType({i.key: i for i in REGISTRY})
TOOLS: Final[frozenset[str]] = frozenset[str]().union(*(i.tools for i in REGISTRY))
INTEGRATION_OF: Final[Mapping[str, str]] = MappingProxyType(
    {tool: i.key for i in REGISTRY for tool in i.tools}
)
CONFIRMED: Final[Mapping[str, str]] = MappingProxyType(
    {tool: arg for i in REGISTRY for tool, arg in i.confirmed.items()}
)


def keyless_tools(saved: frozenset[str]) -> frozenset[str]:
    """The tools of the integrations with no shared key in `saved`. An integration a person
    may sign in to as themselves keeps its tools: the call asks them to sign in."""
    return frozenset[str]().union(
        *(i.tools for i in REGISTRY if i.key not in saved and not i.person_sign_in)
    )
