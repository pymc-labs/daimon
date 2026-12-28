"""The ephemeral /here status card."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, cast

from daimon.adapters.discord.card import card_edit, card_rows, card_view, notice_card
from daimon.adapters.discord.checks import (
    is_guild_admin,
    is_platform_admin,
    require_registered_guild,
    resolve_tenant_for_interaction,
)
from daimon.adapters.discord.confidential import MakeConfidentialView
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.outsiders import channel_outsiders
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_details import GitHubDeploymentFacts
from daimon.core.anthropic_guard import guard_selfhosted_channel
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.here_card import HereCard, load_here_card, render_here_card, render_here_card_text
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.identity import find_platform_principal
from daimon.core.web_links import OPEN_IN_WEB, panel_links

import discord
from discord import Interaction, app_commands
from discord.ext import commands

BotInteraction = Interaction[commands.Bot]


def build_here_card(
    card: HereCard, *, controls: Sequence[discord.ui.Item[Any]] = ()
) -> discord.ui.LayoutView:
    """Render the shared card as a Discord card; its title says the state."""
    shown = render_here_card(card)
    parts = [
        shown.subline,
        f"**Reading**\n{shown.reading}" if shown.reading is not None else None,
        f"**Publishing**\n{shown.publishing}" if shown.publishing is not None else None,
        "\n".join(shown.extras) if shown.extras else None,
    ]
    text = "\n\n".join(part for part in parts if part)
    return card_view(text or None, title=shown.title, controls=controls, timeout=300)


def _confidential_button(
    runtime: DiscordRuntime, tenant_id: uuid.UUID, channel_id: str
) -> discord.ui.Button[discord.ui.LayoutView]:
    """The "Make confidential" button inside the card; `MakeConfidentialView` does the work."""
    (item,) = MakeConfidentialView(runtime, tenant_id, channel_id).children
    shortcut = cast("discord.ui.Button[MakeConfidentialView]", item)
    button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
        label=shortcut.label, style=shortcut.style
    )
    button.callback = shortcut.callback  # type: ignore[method-assign]
    return button


@app_commands.guild_only()
class HereCog(commands.Cog):
    """Report the current agent and its reach from code, not a model answer."""

    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot = bot

    @app_commands.command(name="here", description=DESCRIPTIONS["here"])
    @require_registered_guild
    async def here(self, interaction: BotInteraction) -> None:
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            runtime = cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]
            tenant_id = await resolve_tenant_for_interaction(interaction.client, interaction)
            if tenant_id is None or interaction.guild is None or interaction.channel is None:
                raise UserFacingError("Run /here in a server channel.")
            channel = interaction.channel
            thread_id: str | None = None
            if isinstance(channel, discord.Thread):
                thread_id = str(channel.id)
                channel = channel.parent
            if not isinstance(channel, discord.abc.GuildChannel):
                raise UserFacingError("Run /here in a server channel.")
            member = interaction.user if isinstance(interaction.user, discord.Member) else None
            bot_member = interaction.guild.me
            visible_ids = {
                str(item.id)
                for item in interaction.guild.channels
                if member is not None
                and item.permissions_for(member).view_channel
                and item.permissions_for(bot_member).view_channel
            }
            bot_view: bool | None = None
            bot_history: bool | None = None
            try:
                await interaction.guild.fetch_channel(channel.id)
                bot_perms = channel.permissions_for(bot_member)
                bot_view = bot_perms.view_channel
                bot_history = bot_perms.read_message_history if bot_view else False
            except discord.Forbidden as exc:
                if exc.code == 50001:
                    bot_view = False
                    bot_history = False
                else:
                    raise
            category_visible: list[tuple[str, str]] = []
            if channel.category_id is not None:
                for sibling in interaction.guild.channels:
                    if sibling.id == channel.id or sibling.category_id != channel.category_id:
                        continue
                    if member is None or not sibling.permissions_for(member).view_channel:
                        continue
                    bot_can_view = sibling.permissions_for(bot_member).view_channel
                    category_visible.append(
                        (str(sibling.id), f"#{sibling.name}: {'yes' if bot_can_view else 'no'}")
                    )
            caller_perms = channel.permissions_for(member) if member is not None else None
            event_roles = (
                tuple(str(role.id) for role in interaction.user.roles)
                if isinstance(interaction.user, discord.Member)
                else None
            )
            async with (
                guard_selfhosted_channel(
                    runtime.sessionmaker,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=str(channel.id),
                    thread_id=thread_id,
                    caller_id=str(interaction.user.id),
                    event_role_ids=event_roles,
                    default=runtime.deployment_default,
                ),
                runtime.sessionmaker() as session,
            ):
                principal = await find_platform_principal(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    external_id=str(interaction.user.id),
                )
                policy = await load_access_policy(session, tenant_id=tenant_id)
                visibility = channel_outsiders(
                    channel,
                    policy.internal_role_ids,
                    policy.team_role_ids,
                    policy.team_room_ids,
                )
                routing_admin = await is_guild_admin(interaction, action=DelegatedAction.ROUTING)
                card = await load_here_card(
                    session,
                    runtime.anthropic,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=str(channel.id),
                    thread_id=thread_id,
                    category_id=str(channel.category_id) if channel.category_id else None,
                    default=runtime.deployment_default,
                    github=GitHubDeploymentFacts(
                        app_configured=runtime.settings.github_app.app_id is not None
                        and runtime.settings.github_app.private_key is not None,
                    ),
                    public_mcp_url=str(runtime.settings.mcp.public_url)
                    if runtime.settings.mcp.public_url is not None
                    else None,
                    is_admin=routing_admin,
                    web=panel_links(runtime.settings.web, tenant_id, admin=routing_admin),
                    settings=runtime.settings,
                    caller_account_id=principal.account_id if principal else None,
                    requester_id=str(interaction.user.id),
                    event_role_ids=event_roles,
                    visible_channel_ids=visible_ids,
                    bot_can_view=bot_view,
                    caller_can_view=caller_perms.view_channel if caller_perms else None,
                    bot_can_read_history=bot_history,
                    caller_can_read_history=caller_perms.read_message_history
                    if caller_perms
                    else None,
                    category_channels_bot_can_view=category_visible,
                    records=runtime.sessionmaker,
                )
            card = card.model_copy(
                update={
                    "outsiders_can_view": visibility.outsiders_can_view,
                    "outsider_note": visibility.note,
                }
            )
            card = card.model_copy(update={"text": render_here_card_text(card)})
            controls: list[discord.ui.Item[Any]] = []
            if (
                visibility.outsiders_can_view
                and card.effective_readers != "own"
                and (
                    is_platform_admin(interaction)
                    or await is_guild_admin(interaction, action=DelegatedAction.CHANNEL_PERMISSIONS)
                )
            ):
                controls.append(_confidential_button(runtime, tenant_id, str(channel.id)))
            if card.web_url is not None:
                controls.append(
                    discord.ui.Button(
                        label=OPEN_IN_WEB, style=discord.ButtonStyle.link, url=card.web_url
                    )
                )
            await interaction.edit_original_response(
                **card_edit(build_here_card(card, controls=card_rows(controls))),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except (DaimonError, discord.HTTPException) as exc:
            await interaction.edit_original_response(
                **card_edit(notice_card(render_error(exc, request_id=generate_request_id()))),
                allowed_mentions=discord.AllowedMentions.none(),
            )
