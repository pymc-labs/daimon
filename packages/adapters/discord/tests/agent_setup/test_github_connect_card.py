"""Discord connection cards."""

from __future__ import annotations

from typing import Literal

import discord
import pytest
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.core.discord_card import component_text
from daimon.core.github_connect_cards import build_connect_card


@pytest.mark.parametrize("variant", ["A", "B", "B_NO_FOOTER"])
def test_connect_card_variants(variant: Literal["A", "B", "B_NO_FOOTER"]) -> None:
    card = build_connect_card(
        agent_name="ResearchBot",
        identity_enabled=True,
        avatar_url="https://mcp.test/avatars/research.png",
        public_base_url="https://mcp.test",
        variant=variant,
    )
    button = discord.ui.Button(label="Connect GitHub", url="https://mcp.test/connect")
    (container,) = connect_card(card, controls=[discord.ui.ActionRow(button)]).to_components()
    assert container.get("accent_color") is None, "a card draws no stripe"
    blocks = component_text([container])
    assert blocks[0].startswith("### Connect GitHub\n-# ResearchBot\nNothing is connected yet.")
    assert "Default access: Read and write" not in blocks[0]
    assert (blocks[-1] == "-# Only you can see the link.") == (variant == "B")
    assert container["components"][-1]["components"][0]["url"] == "https://mcp.test/connect", (
        "the link rides inside the card, as a button"
    )
    assert " · " not in str(container)


def test_connect_card_escapes_agent_name_markdown() -> None:
    name = "*Research_Bot*"
    card = build_connect_card(
        agent_name=name,
        identity_enabled=True,
        avatar_url=None,
        public_base_url="https://mcp.test",
    )
    (text,) = component_text(connect_card(card).to_components())
    assert text.endswith(
        discord.utils.escape_markdown(
            "Nothing is connected yet.\n\n"
            + f"Tap the button and tick the repos for {name}. They stay until you remove them."
        )
    )
    assert f"-# {discord.utils.escape_markdown(name)}\n" in text
