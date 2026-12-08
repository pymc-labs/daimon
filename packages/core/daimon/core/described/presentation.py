"""The words of the owner's card: one authored presentation per tool part on the owner's rule.

A card asked under the owner's rule (a version-2 card, `daimon.core.host_calls`) is worded
only from here. There is no fallback: a part on the owner's rule with no presentation is
refused before any card is made, so no card is ever worded from a tool's name or its
argument names.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

from daimon.core.described.shape import Args


@dataclass(frozen=True, slots=True)
class Presentation:
    """How a card for one part of a tool reads, from the call's arguments."""

    title: Callable[[Args], str]
    """What is about to happen, as the card's headline."""
    lines: Callable[[Args], tuple[str, ...]]
    """The consequence first, then the facts a person needs to decide; one line each."""
    after: str | None = None
    """The wake's first words to the agent once the approved call ran; None for the
    words every approved card wakes with (`host_calls.WAKE_SEED`)."""


PRESENTATIONS: Final[Mapping[tuple[str, str | None], Presentation]] = MappingProxyType({})
"""Every authored presentation, by the tool's name and the part's name (None for a tool
with no parts). Empty while no tool is on the owner's rule."""


def presentation_for(
    tool: str,
    part: str | None,
    *,
    presentations: Mapping[tuple[str, str | None], Presentation] = PRESENTATIONS,
) -> Presentation | None:
    """The presentation of `part` of `tool`; None when none is authored.

    `presentations` is where they are looked up; only a test passes its own, beside a
    made-up table (`HostCallGate`)."""
    return presentations.get((tool, part))
