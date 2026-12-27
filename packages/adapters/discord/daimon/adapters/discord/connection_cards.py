"""Connection request cards on Discord: the press, and the round that sends them.

Every decision is `daimon.core.connections.chat_cards`, as the person who pressed, with their
admin standing read now; this module only reads the press and shows the answer. The cards go
out by private message, so a press names its workspace through the request.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Self, cast

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import guild_admin_of
from daimon.adapters.discord.posted_controls.edit import edit_posted_card
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import chat_cards, connect
from daimon.core.connections.model import Refused
from daimon.core.connections.presser import Presser
from daimon.core.stores import connection_run_asks
from daimon.core.stores.tenants import get_tenant

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()

_NONE = discord.AllowedMentions.none()


async def _say(interaction: discord.Interaction, text: str) -> None:
    if interaction.response.is_done():
        await interaction.followup.send(view=notice_card(text), ephemeral=True)
    else:
        await interaction.response.send_message(view=notice_card(text), ephemeral=True)


async def _presser(
    interaction: discord.Interaction, runtime: DiscordRuntime, custom_id: str
) -> Presser | None:
    """The presser in the workspace the request belongs to, who must still be in its server;
    whether they act as an admin is read now, as a workflow request press does."""
    parsed = chat_cards.parse_custom_id(custom_id)
    if parsed is None:
        return None
    async with runtime.sessionmaker() as session:
        tenant_id = await connection_run_asks.tenant_of(session, parsed[0])
        tenant = None if tenant_id is None else await get_tenant(session, tenant_id)
    if tenant is None:
        return None
    user = interaction.user.id
    admin = await guild_admin_of(interaction.client, tenant.external_id, user)
    if admin is None:
        return None
    return Presser(tenant.id, "discord", str(user), tenant.external_id, admin)


async def retire_lapsed_sign_ins(client: discord.Client, runtime: DiscordRuntime) -> None:
    """Draw as expired the connection cards whose sign-in link ran out unused."""
    if (deps := runtime.connections) is None:
        return
    for row in await connect.lapsed(deps, "discord"):
        await edit_posted_card(client, row=row, state="expired")


async def press_card(interaction: discord.Interaction, custom_id: str) -> None:
    """A press on a connection request card, answered on the card; a refusal is shown to the
    presser alone."""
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
        deps = runtime.connections
        presser = None if deps is None else await _presser(interaction, runtime, custom_id)
        if deps is None or presser is None:
            await _say(interaction, chat_cards.UNAVAILABLE)
            return
        pressed = await chat_cards.press(deps.changes, runtime.settings, presser, custom_id)
    except Exception:
        # Boundary: a failed press must answer the presser, not leave the click hanging.
        log.exception("connection.card_press_failed", custom_id=custom_id)
        await _say(interaction, chat_cards.UNAVAILABLE)
        return
    try:
        if isinstance(pressed, Refused):
            await _say(interaction, pressed.text)
        else:
            await interaction.edit_original_response(
                view=build_card_view(pressed), allowed_mentions=_NONE
            )
    except discord.NotFound:
        log.info(
            "connection.card_press_expired", custom_id=custom_id, rule="discord_interaction_window"
        )


class ConnectionCardControl(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.LayoutView]],
    template=chat_cards.CUSTOM_ID_PATTERN,
):
    """A button on a connection request card, rebuilt from its custom_id after restarts."""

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
