"""The card for a private or requester-bound GitHub connection."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from daimon.adapters.discord.card import card_view
from daimon.core.github_connect_cards import ConnectCard, discord_card_parts
from daimon.core.github_request_cards import ShownServer, server_line

import discord


def connect_card(
    card: ConnectCard,
    *,
    controls: Sequence[discord.ui.Item[Any]] = (),
    lead: str | None = None,
    server: str | ShownServer | None = None,
) -> discord.ui.LayoutView:
    """The shared connection card; its button (a link or a press) rides in ``controls``.

    ``lead`` is a line shown above the card's own words, such as what just happened.
    ``server`` names the server, for a card read in a direct message.
    """
    parts = discord_card_parts(card, escape=discord.utils.escape_markdown)
    if lead:
        parts["text"] = f"{lead}\n{parts['text']}"
    if server:
        line = server_line(server, escape=discord.utils.escape_markdown)
        parts["footer"] = "\n".join(part for part in (line, parts["footer"]) if part)
    return card_view(**parts, controls=controls)
