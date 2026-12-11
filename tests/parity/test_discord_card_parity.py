"""The bot's and the MCP server's Discord card builders build the same card.

`daimon.adapters.discord.card` and `daimon.adapters.mcp.tools.discord._card`
are copies on purpose: the two adapters may not import each other. A card the
MCP server posts is edited by the bot after a click, so a drift between the
copies would change the card's shape under the person's finger.
"""

from __future__ import annotations

from typing import Any

import discord
import pytest
from daimon.adapters.discord import card as bot_card
from daimon.adapters.mcp.tools.discord import (
    _card as mcp_card,  # pyright: ignore[reportPrivateUsage]
)

_CASES: list[dict[str, Any]] = [
    {"text": "Nothing is connected yet."},
    {"text": "Body", "title": "Connect GitHub", "footer": "Only you can see the link."},
    {"title": "GitHub request", "fields": [("Can", "read"), ("Details", "two repos")]},
    {"text": "x" * 5000, "title": "Long", "footer": "f"},
]


def _buttons() -> list[discord.ui.Item[Any]]:
    return [discord.ui.Button(label=f"B{index}", custom_id=f"b:{index}") for index in range(7)]


@pytest.mark.parametrize("kwargs", _CASES)
def test_both_copies_build_the_same_card(kwargs: dict[str, Any]) -> None:
    bot = bot_card.card_view(**kwargs, controls=bot_card.card_rows(_buttons()))
    mcp = mcp_card.card_view(**kwargs, controls=mcp_card.card_rows(_buttons()))

    assert bot.to_components() == mcp.to_components()
    assert bot_card.notice_card("n").to_components() == mcp_card.notice_card("n").to_components()
    assert set(mcp_card.card_edit(mcp)) == set(bot_card.card_edit(bot))
