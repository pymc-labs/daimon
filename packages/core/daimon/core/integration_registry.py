"""The built-in integrations, as one table: the names a Space attaches and their tools.

Each integration has its key (the name in a Space's `integrations:` list, in rules and in
settings), the `daimon-mcp` tools it registers, which of them change something at the
vendor, which of those wait for a person on a card, and whether a person may sign in to
the vendor as themselves. Everything else reads this table:

- `daimon.core.spaces.INTEGRATIONS`, the names a Space may attach;
- `staged_tools.builtin_integrations`, the tools the `builtin_integrations` switch offers;
- `tool_safety.CONFIRMED_DAIMON_TOOLS`, the calls that ask first;
- `confirmation.integration_card`, what the approval card for each write says;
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
class Fact:
    """One fact a person needs to approve a write: its label and the call input it shows."""

    label: str
    field: str
    missing: str | None = None
    """What the card says when the call leaves `field` out; None leaves the line out."""


@dataclass(frozen=True)
class WriteCard:
    """The approval card for one write, in a person's words: no tool or input names."""

    action: str
    """What happens, as a short phrase: "Make a Dub short link"."""
    denied: str
    """What the card says once the person denies it: "No short link made"."""
    consequence: str
    """One line on what follows from approving."""
    facts: tuple[Fact, ...] = ()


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
    cards: Mapping[str, WriteCard] = field(default_factory=lambda: MappingProxyType({}))
    """Each write's approval card (`confirmation.integration_card`)."""

    @property
    def key_target(self) -> str:
        """Where the integration's saved key lives, beside tool server URLs."""
        return f"daimon:integration/{self.key}"


REGISTRY: Final[tuple[Integration, ...]] = (
    Integration("hubspot", person_sign_in=True),
    Integration("google"),
    Integration("toggl"),
    Integration("notion"),
    Integration(
        "mailchimp",
        tools=frozenset(
            {
                "mailchimp_audiences",
                "mailchimp_members",
                "mailchimp_search",
                "mailchimp_segments",
                "mailchimp_campaigns",
                "mailchimp_campaign",
                "mailchimp_automations",
                "mailchimp_automation_emails",
            }
        ),
    ),
    Integration(
        "dub",
        tools=frozenset({"dub_links", "dub_analytics", "dub_create"}),
        writes=frozenset({"dub_create"}),
        confirmed=MappingProxyType({"dub_create": "url"}),
        cards=MappingProxyType(
            {
                "dub_create": WriteCard(
                    "Make a Dub short link",
                    "No short link made",
                    "Anyone who has the short link is sent on to where it goes.",
                    (Fact("Goes to", "url"), Fact("Short name", "key", "Chosen by Dub")),
                )
            }
        ),
    ),
    Integration("linkedin"),
    Integration("site_stats"),
    Integration("spend", tools=frozenset({"spend_report", "spend_keys"})),
)
BY_KEY: Final[Mapping[str, Integration]] = MappingProxyType({i.key: i for i in REGISTRY})
COPY_KEYS: Final[frozenset[str]] = frozenset({"meetings"})
"""Keys the history copy holds for a whole workspace, never for a call: `meetings`, the
workspace's sign-in to the meeting recorder with its webhook signing secret. Each is kept at
an integration's address (`daimon:integration/<key>`), so every tool server's read, mirror
and renewal leaves it out, but none is an integration: no Space attaches it, no tool lists
or calls with it, and a call's key read never reaches it (`stores.space_keys` refuses the
name there). Only `key_home.copy_key` and `key_home.replace_copy_key` read and write one."""
assert not COPY_KEYS & BY_KEY.keys(), "a copy's key is never an integration"
TOOLS: Final[frozenset[str]] = frozenset[str]().union(*(i.tools for i in REGISTRY))
INTEGRATION_OF: Final[Mapping[str, str]] = MappingProxyType(
    {tool: i.key for i in REGISTRY for tool in i.tools}
)
CONFIRMED: Final[Mapping[str, str]] = MappingProxyType(
    {tool: arg for i in REGISTRY for tool, arg in i.confirmed.items()}
)
CARDS: Final[Mapping[str, WriteCard]] = MappingProxyType(
    {tool: card for i in REGISTRY for tool, card in i.cards.items()}
)


def keyless_tools(saved: frozenset[str]) -> frozenset[str]:
    """The tools of the integrations with no shared key in `saved`. An integration a person
    may sign in to as themselves keeps its tools: the call asks them to sign in."""
    return frozenset[str]().union(
        *(i.tools for i in REGISTRY if i.key not in saved and not i.person_sign_in)
    )
