"""What today's name lists say about a tool, kept beside its declaration.

These facts reproduce the lists the tool safety check reads by name. They sit on
`Today`, never on a tool's declaration, so they can go when the last family leaves
today's rule and no add-on's declaration ever sees them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal

CardGroup = Literal[
    "carded",
    "watch",
    "reach",
    "delete",
    "skill_add",
    "lead_intake",
    "provider_move",
    "provider_setting",
    "microsoft_send",
    "microsoft_write",
]
"""The group of tools a confirmed tool waits for its card with. Each group has one answer
to where the card is held (`CARD_WHERE`)."""

CardWhere = Literal[
    "always",
    "tool_safety",
    "backend_selection",
    "microsoft",
    "microsoft_and_tool_safety",
    "lead_intake",
]
"""When a group's card is held.

- `always`: on every session.
- `tool_safety`: only with tool safety on.
- `backend_selection`: only where a workspace may choose its model provider.
- `microsoft`: only where Microsoft accounts are set up.
- `microsoft_and_tool_safety`: only where both hold.
- `lead_intake`: only in a lead intake workspace.
"""

CARD_WHERE: Final[Mapping[CardGroup, tuple[CardWhere, CardWhere]]] = MappingProxyType(
    {
        "carded": ("always", "always"),
        "watch": ("always", "always"),
        "reach": ("always", "tool_safety"),
        "delete": ("always", "tool_safety"),
        "skill_add": ("tool_safety", "tool_safety"),
        "lead_intake": ("lead_intake", "always"),
        "provider_move": ("backend_selection", "always"),
        "provider_setting": ("backend_selection", "always"),
        "microsoft_send": ("microsoft", "always"),
        "microsoft_write": ("microsoft_and_tool_safety", "tool_safety"),
    }
)
"""Per group, when its card is held: in a turn a person attends, then in an unattended run."""

SkipSetting = Literal["watch_approval", "compute_approval"]
"""The approval setting that lets a confirmed tool run without its card."""


SealedExempt = Literal[
    "reads",
    "live",
    "turn",
    "scheduled",
    "workflow",
    "step",
    "tenant",
    "own",
    "new",
    "memory",
    "card",
    "own_token",
    "demo_edit",
]
"""Why the sealed-settings sweep leaves a tool out. The sweep's own test holds the sentence
for each, where the people who keep the sweep read it."""


@dataclass(frozen=True, slots=True)
class Today:
    """What today's name lists say about one tool."""

    confirming: str | None = None
    """The argument whose presence makes the call the write. Without it the call only
    previews."""
    card: CardGroup | None = None
    """The group it waits for its card with; None for a tool that waits for none."""
    skip: SkipSetting | None = None
    """The approval setting that lets it run without its card."""
    publish: bool = False
    """It puts content behind a link whoever holds it opens."""
    setter: bool = False
    """It changes a permission, so it is protected by name on every host."""
    gated_by_name: bool = False
    """A session can hold it on always-ask by its own name, though no other fact here
    says so."""
    sealed_exempt: SealedExempt | None = None
    """Why the sealed-settings sweep leaves it out; None for a tool it sweeps."""
    hub_exempt: bool = False
    """The sealed-settings sweep leaves the hub's tool of this name out: the hub forwards a
    conversation to a Daimon or reads one, and changes no setting."""
