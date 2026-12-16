"""The card for a private or requester-bound GitHub connection."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from daimon.adapters.discord.card import card_view
from daimon.core.github_connect_cards import ConnectCard, discord_card_parts

import discord


def connect_card(
    card: ConnectCard,
    *,
    controls: Sequence[discord.ui.Item[Any]] = (),
    lead: str | None = None,
) -> discord.ui.LayoutView:
    """The shared connection card; its button (a link or a press) rides in ``controls``.

    ``lead`` is a line shown above the card's own words, such as what just happened.
    """
    parts = discord_card_parts(card, escape=discord.utils.escape_markdown)
    if lead:
        parts["text"] = f"{lead}\n{parts['text']}"
    return card_view(**parts, controls=controls)
