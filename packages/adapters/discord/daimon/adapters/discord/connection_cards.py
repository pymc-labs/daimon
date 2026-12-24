"""Connection request cards on Discord: the press, and the round that sends them.

Every decision is `daimon.core.connections.chat_cards`, as the person who pressed, with their
admin standing read now; this module only reads the press and shows the answer. The cards go
to admins by private message, so a press names its workspace through the request.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Self, cast

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import is_member_guild_admin
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.connections import chat_cards
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connection_requests as queue
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.tenants import get_tenant
from daimon.core.web_links import WebAt

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()

_NONE = discord.AllowedMentions.none()


def follower(
    runtime: DiscordRuntime,
    *,
    send: chat_cards.CardSender,
    channel_by_id: Callable[[int], Awaitable[object]],
    links: WebAt,
    workflow_round: Callable[[], Awaitable[int]],
) -> Callable[[], Awaitable[int]]:
    """One round of the workflow cards, then one of the connection requests."""

    async def under(form: CredentialRequestRow, card: PostedCard) -> object | None:
        if form.origin_thread_id is None or form.posted_message_id is None:
            return None
        channel = await channel_by_id(int(form.origin_thread_id))
        if not isinstance(channel, discord.abc.Messageable):
            return None
        return await channel.send(view=build_card_view(card), allowed_mentions=_NONE)

    async def once() -> int:
        moved = await workflow_round()
        if runtime.connections is None:
            return moved
        return moved + await chat_cards.follow_connection_requests(
            runtime.connections.changes,
            runtime.settings,
            platform="discord",
            send=send,
            under=under,
            links=links,
            now=datetime.now(UTC),
        )

    return once


async def _say(interaction: discord.Interaction, text: str) -> None:
    if interaction.response.is_done():
        await interaction.followup.send(view=notice_card(text), ephemeral=True)
    else:
        await interaction.response.send_message(view=notice_card(text), ephemeral=True)


async def _actor(
    interaction: discord.Interaction, runtime: DiscordRuntime, custom_id: str
) -> Actor | None:
    """The presser in the workspace the request belongs to, who must still be in its server;
    whether they act as an admin is read now, as a workflow request press does."""
    parsed = chat_cards.parse_custom_id(custom_id)
    if parsed is None:
        return None
    async with runtime.sessionmaker() as session:
        tenant_id = await queue.tenant_of(session, parsed[0])
        tenant = None if tenant_id is None else await get_tenant(session, tenant_id)
    guild = None if tenant is None else interaction.client.get_guild(int(tenant.external_id))
    if tenant is None or guild is None:
        return None
    member = guild.get_member(interaction.user.id)
    if member is None:
        try:
            member = await guild.fetch_member(interaction.user.id)
        except discord.HTTPException:
            return None  # Left the server, or Discord would not say.
    user = str(interaction.user.id)
    async with runtime.sessionmaker.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id=user
        )
    admin = is_member_guild_admin(member, guild_owner_id=guild.owner_id)
    person = Person(tenant.id, principal.account_id, "discord", user, tenant.external_id)
    return Actor(person, admin and principal.foreign_home_id is None)


async def press_card(interaction: discord.Interaction, custom_id: str) -> None:
    """A press on a connection request card, answered on the card; a refusal is shown to the
    presser alone."""
    bot = cast("DaimonBot", interaction.client)
    runtime = bot.runtime
    try:
        await interaction.response.defer()
    except discord.NotFound:
        log.info(
            "connection_card.press_expired", custom_id=custom_id, rule="discord_interaction_window"
        )
        return
    try:
        deps = runtime.connections
        actor = None if deps is None else await _actor(interaction, runtime, custom_id)
        if deps is None or actor is None:
            await _say(interaction, chat_cards.UNAVAILABLE)
            return
        pressed = await chat_cards.press(deps.changes, runtime.settings, actor, custom_id)
    except Exception:
        # Boundary: a failed press must answer the presser, not leave the click hanging.
        log.exception("connection_card.press_failed", custom_id=custom_id)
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
            "connection_card.press_expired", custom_id=custom_id, rule="discord_interaction_window"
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


__all__ = ["ConnectionCardControl", "follower", "press_card"]
