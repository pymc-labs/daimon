"""The card a run's owner gets on Discord for a connection: the press on it.

Every decision is `daimon.core.connections.chat_cards`, as the person who pressed, with their
admin standing read now; this module only reads the press and shows the answer. The cards go
out by private message, so a press names its workspace through what it asks.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Self, cast

import structlog
from daimon.adapters.discord.checks import PressRefused, card_presser
from daimon.adapters.discord.names import server_name_of
from daimon.adapters.discord.posted_controls.edit import edit_posted_card
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.press import tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import chat_cards, connect
from daimon.core.connections.model import Refused
from daimon.core.connections.presser import Presser
from daimon.core.posted_controls import dm_card
from daimon.core.stores import connection_run_asks

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()

_NONE = discord.AllowedMentions.none()


async def _presser(
    interaction: discord.Interaction, runtime: DiscordRuntime, custom_id: str
) -> Presser:
    """The presser in the workspace the card belongs to."""
    parsed = chat_cards.parse_custom_id(custom_id)
    async with runtime.sessionmaker() as session:
        tenant_id = (
            None if parsed is None else await connection_run_asks.tenant_of(session, parsed[0])
        )
    if tenant_id is None:
        raise PressRefused(chat_cards.UNAVAILABLE)
    who = await card_presser(interaction, runtime, tenant_id)
    return Presser(tenant_id, "discord", who.user_id, who.server_id, who.admin)


async def retire_lapsed_sign_ins(client: discord.Client, runtime: DiscordRuntime) -> None:
    """Draw as expired the connection cards whose sign-in link ran out unused."""
    if (deps := runtime.connections) is None:
        return
    for row in await connect.lapsed(deps, "discord"):
        await edit_posted_card(client, row=row, state="expired")


async def press_card(interaction: discord.Interaction, custom_id: str) -> None:
    """A press on the card, answered on it; a refusal is a line under it (in a server, a notice
    only the presser sees)."""
    bot = cast("DaimonBot", interaction.client)
    runtime = bot.runtime
    try:
        await interaction.response.defer()
    except discord.NotFound:
        log.info(
            "connection.card_press_expired", custom_id=custom_id, rule="discord_interaction_window"
        )
        return
    try:
        if (deps := runtime.connections) is None:
            await tell_presser(interaction, chat_cards.UNAVAILABLE)
            return
        presser = await _presser(interaction, runtime, custom_id)
        pressed = await chat_cards.press(deps, runtime.settings, presser, custom_id)
    except PressRefused as refused:
        await tell_presser(interaction, str(refused))
        return
    except Exception:
        # Boundary: a failed press must answer the presser, not leave the click hanging.
        log.exception("connection.card_press_failed", custom_id=custom_id)
        await tell_presser(interaction, chat_cards.UNAVAILABLE)
        return
    try:
        if isinstance(pressed, Refused):
            await tell_presser(interaction, pressed.text)
        else:
            card = dm_card(pressed, server_name_of(bot, presser.tenant_id))
            await interaction.edit_original_response(
                view=build_card_view(card), allowed_mentions=_NONE
            )
    except discord.NotFound:
        log.info(
            "connection.card_press_expired", custom_id=custom_id, rule="discord_interaction_window"
        )


class ConnectionCardControl(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.LayoutView]],
    template=chat_cards.CUSTOM_ID_PATTERN,
):
    """A button on the card, rebuilt from its custom_id after restarts."""

    def __init__(self, button: discord.ui.Button[discord.ui.LayoutView]) -> None:
        super().__init__(button)

    @classmethod
    async def from_custom_id(
        cls,
        interaction: discord.Interaction,
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls(discord.ui.Button(label=getattr(item, "label", None), custom_id=match[0]))

    async def callback(self, interaction: discord.Interaction) -> None:
        await press_card(interaction, self.item.custom_id or "")


__all__ = ["ConnectionCardControl", "press_card", "retire_lapsed_sign_ins"]
