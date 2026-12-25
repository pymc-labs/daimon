"""The "Search models" button and its one-field form, shared by every Discord model select.

A select holds 25 options; a self-hosted workspace may offer hundreds. Past the limit a
select carries this button: the person types part of a name, and the select then lists the
first 25 matches (`daimon.core.model_switch.ModelPicker.limited`).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import discord

SEARCH_LABEL = "Search models"


class ModelSearchModal(discord.ui.Modal):
    """One field; an empty search brings the whole list back."""

    def __init__(
        self, query: str, on_search: Callable[[discord.Interaction[Any], str], Awaitable[None]]
    ) -> None:
        super().__init__(title=SEARCH_LABEL)
        self._on_search = on_search
        self.query: discord.ui.TextInput[ModelSearchModal] = discord.ui.TextInput(
            label="Part of a model's name",
            default=query or None,
            required=False,
            max_length=100,
        )
        self.add_item(self.query)

    async def on_submit(self, interaction: discord.Interaction[Any]) -> None:
        await self._on_search(interaction, self.query.value.strip())


def search_button(
    query: str, on_search: Callable[[discord.Interaction[Any], str], Awaitable[None]]
) -> discord.ui.Button[Any]:
    """The button that opens the form, with the last search in it."""
    button: discord.ui.Button[Any] = discord.ui.Button(
        label=SEARCH_LABEL, style=discord.ButtonStyle.secondary
    )

    async def opened(interaction: discord.Interaction[Any]) -> None:
        await interaction.response.send_modal(ModelSearchModal(query, on_search))

    button.callback = opened  # type: ignore[method-assign]  # per-instance callback
    return button
