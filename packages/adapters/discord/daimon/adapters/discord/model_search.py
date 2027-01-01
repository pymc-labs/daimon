"""The search button and its one-field form, shared by every Discord model select and the
agent picker of a direct message.

A select holds 25 options; a self-hosted workspace may offer hundreds. Past the limit a
select carries this button: the person types part of a name, and the select then lists the
first 25 matches (`daimon.core.model_switch.ModelPicker.limited` for models).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import discord

SEARCH_LABEL = "Search models"
SEARCH_FIELD = "Part of a model's name"


class SearchModal(discord.ui.Modal):
    """One field; an empty search brings the whole list back."""

    def __init__(
        self,
        query: str,
        on_search: Callable[[discord.Interaction[Any], str], Awaitable[None]],
        *,
        title: str = SEARCH_LABEL,
        field: str = SEARCH_FIELD,
        check: Callable[[discord.Interaction[Any]], Awaitable[bool]] | None = None,
        timeout: float | None = None,
    ) -> None:
        super().__init__(title=title, timeout=timeout)
        self._on_search = on_search
        self._check = check
        self.query: discord.ui.TextInput[SearchModal] = discord.ui.TextInput(
            label=field,
            default=query or None,
            required=False,
            max_length=100,
        )
        self.add_item(self.query)

    async def interaction_check(self, interaction: discord.Interaction[Any]) -> bool:
        allowed = self._check is None or await self._check(interaction)
        if not allowed:
            self.stop()
        return allowed

    async def on_submit(self, interaction: discord.Interaction[Any]) -> None:
        await self._on_search(interaction, self.query.value.strip())


def search_button(
    query: str,
    on_search: Callable[[discord.Interaction[Any], str], Awaitable[None]],
    *,
    label: str = SEARCH_LABEL,
    title: str = SEARCH_LABEL,
    field: str = SEARCH_FIELD,
    custom_id: str | None = None,
    check: Callable[[discord.Interaction[Any]], Awaitable[bool]] | None = None,
    timeout: float | None = None,
) -> discord.ui.Button[Any]:
    """The button that opens the form, with the last search in it.

    `check` is the opening screen's own, asked again when the form is sent, and `timeout`
    how long the form waits for that."""
    button: discord.ui.Button[Any] = discord.ui.Button(
        label=label, style=discord.ButtonStyle.secondary, custom_id=custom_id
    )

    async def opened(interaction: discord.Interaction[Any]) -> None:
        await interaction.response.send_modal(
            SearchModal(query, on_search, title=title, field=field, check=check, timeout=timeout)
        )

    button.callback = opened  # type: ignore[method-assign]  # per-instance callback
    return button
