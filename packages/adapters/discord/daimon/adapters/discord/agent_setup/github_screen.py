"""The base of the private GitHub setup screens: a card like every setup screen.

Each GitHub screen builds one container (its text and its action rows) and
adds it to this view, which shows it as it is: no stripe, buttons inside. A
GitHub screen and a setup screen are both cards, so moving between them edits
the same private message (`PanelViewBase.swap_to`).
"""

from __future__ import annotations

from typing import Any, Self, cast

from daimon.adapters.discord.agent_setup.navigation import PanelViewBase
from daimon.adapters.discord.card import card_edit, card_view

import discord

GITHUB_EXPIRED_TITLE = "GitHub panel expired"
GITHUB_EXPIRED_TEXT = "Run `/github home` to continue."


class CardActionRow(discord.ui.ActionRow[discord.ui.LayoutView]):
    """An action row a GitHub screen fills with its buttons and adds to its container."""

    def __init__(self, *children: discord.ui.Item[Any]) -> None:
        super().__init__()
        for child in children:
            self.add_item(child)

    def add_item(self, item: discord.ui.Item[Any]) -> Self:
        return super().add_item(cast("discord.ui.Item[discord.ui.LayoutView]", item))


class GitHubScreen(PanelViewBase):
    """A GitHub screen of the setup panel; it expires into a pointer to `/github home`."""

    _render_message: discord.Message | None = None

    def attach_message(self, message: discord.Message) -> None:
        """Keep the panel's message when it was sent as a follow-up, for expiry."""
        self._render_message = message

    async def on_timeout(self) -> None:
        if self._is_superseded():
            return
        if self._render_panel is not None:
            self._render_panel.render_seq += 1
        expired = card_edit(card_view(GITHUB_EXPIRED_TEXT, title=GITHUB_EXPIRED_TITLE))
        try:
            if self._render_message is not None:
                await self._render_message.edit(
                    **expired, allowed_mentions=discord.AllowedMentions.none()
                )
            elif self._render_interaction is not None:
                await self._render_interaction.edit_original_response(
                    **expired, allowed_mentions=discord.AllowedMentions.none()
                )
        except discord.NotFound:
            return
