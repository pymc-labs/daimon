"""`/privacy` slash command — per-person data-rights panel (DM + guild).

PEP-563 deferred evaluation breaks discord.py 2.x slash-param introspection
for some signatures, so this module does NOT enable annotations futures.

No @app_commands.guild_only(); @app_commands.dm_permission(True) on the
command so /privacy is invocable from both DM and guild. No
@require_registered_guild — privacy is invoker-personal, available regardless
of guild registration state. Handler defers ephemeral before any DB read.
In a server it is about that server; in a DM about every server where the
person has an account. Opening it creates nothing. No account anywhere: the
grey deleted-state container.
"""

from typing import cast

import anthropic
import structlog
from daimon.adapters.discord import layout
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import resolve_tenant_for_interaction
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.privacy_panel.embeds import build_deleted_state_container
from daimon.adapters.discord.privacy_panel.panel import PrivacyPanelView
from daimon.adapters.discord.privacy_panel.read import (
    choose_account,
    read_dm_accounts,
    resolve_privacy_account,
)
from daimon.adapters.discord.privacy_panel.state import HeldAccount, PrivacyPanel, bot_name
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.privacy import privacy_read
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction, app_commands
from discord.ext import commands

log = structlog.get_logger()
BotInteraction = Interaction[commands.Bot]

_NOT_CHECKED = (
    "I couldn't check what is stored about you.\n\n"
    "Try again in a minute. If it keeps happening, tell an admin."
)


def _get_runtime(interaction: BotInteraction) -> DiscordRuntime:
    return cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]  # DaimonBot.runtime not on Bot type


async def _find_accounts(interaction: BotInteraction) -> tuple[HeldAccount, ...]:
    """The accounts the panel is about: this server's, or in a DM every server's."""
    sm = _get_runtime(interaction).sessionmaker
    if interaction.guild_id is None:
        async with sm() as session:
            return await read_dm_accounts(
                session,
                interaction.client,
                user_id=interaction.user.id,
                channel_id=interaction.channel_id,
            )
    tenant_id = await resolve_tenant_for_interaction(
        interaction.client, interaction, include_archived=True
    )
    if tenant_id is None:  # unprovisioned guild, so nothing is stored for it
        return ()
    async with sm() as session:
        account_id = await resolve_privacy_account(
            session, tenant_id=tenant_id, platform_user_id=str(interaction.user.id)
        )
    return () if account_id is None else (HeldAccount(account_id, tenant_id),)


async def _open_panel(interaction: BotInteraction) -> PrivacyPanel | None:
    """The panel on the first account found; None when the person has none."""
    accounts = await _find_accounts(interaction)
    if not accounts:
        return None
    panel = PrivacyPanel(
        runtime=_get_runtime(interaction),
        user_id=interaction.user.id,
        user_name=interaction.user.name,  # Discord username for typed-confirm
        guild_id=interaction.guild_id,
        chosen=accounts[0],
        accounts=accounts,
    )
    return await choose_account(panel, accounts[0])


# NOTE: NO @app_commands.guild_only() — /privacy is per-person, available in DM + guild.
class PrivacyCog(commands.Cog):
    """Per-person data-rights panel (view / export / delete-me)."""

    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot: commands.Bot = bot

    @app_commands.command(
        name="privacy",
        description=DESCRIPTIONS["privacy"],
    )
    # discord.py 2.4+ replaces dm_permission with allowed_contexts; explicitly
    # enable guilds + DMs + private channels so /privacy is invocable from both
    # DM and guild contexts.
    @app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
    async def privacy(self, interaction: BotInteraction) -> None:
        await interaction.response.defer(ephemeral=True, thinking=True)
        rid = generate_request_id()
        try:
            with privacy_read(_NOT_CHECKED):
                panel = await _open_panel(interaction)
            view = PrivacyPanelView(panel) if panel is not None else None
            await interaction.followup.send(
                view=view
                or layout.static_view(
                    build_deleted_state_container(
                        interaction.user.name,
                        bot_display_name=bot_name(_get_runtime(interaction)),
                    )
                ),
                allowed_mentions=discord.AllowedMentions.none(),
                ephemeral=True,
            )
            if view is not None:
                view.shown_by(interaction)
        except (DaimonError, anthropic.APIError, discord.HTTPException, SQLAlchemyError) as exc:
            log.warning(
                "privacy.handler.failed",
                rid=rid,
                error=str(exc),
                causes=backend_refusal_causes(exc),
            )
            await interaction.followup.send(
                view=notice_card(render_error(exc, request_id=rid)),
                ephemeral=True,
            )
