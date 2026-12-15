"""Cards for private GitHub status and request messages."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from daimon.adapters.discord.card import card_view

import discord


def github_card(
    text: str, *, controls: Sequence[discord.ui.Item[Any]] = ()
) -> discord.ui.LayoutView:
    """``text``'s first line as the title, the rest as one named block.

    The words carry the state ("Declined.", "Waiting for GitHub"); a card has
    no colour to carry it.
    """
    title, _, detail = text.partition("\n")
    fields: list[tuple[str, str]] = []
    if detail.startswith("Can: "):
        fields.append(("Can", detail.removeprefix("Can: ")))
    elif detail:
        fields.append(("Details", detail))
    return card_view(title=title, fields=fields, controls=controls)
