"""`/agent-setup` slash command — per-user roster panel."""

from __future__ import annotations

from typing import Any, cast

import anthropic
import structlog
from daimon.adapters.discord.agent_setup.door import refuse_at_setup_door
from daimon.adapters.discord.agent_setup.github_new_repo import (
    send_pending_notice as send_pending_new_repo_notice,
)
from daimon.adapters.discord.agent_setup.github_removal import (
    send_pending_notice as send_pending_removal_notice,
)
from daimon.adapters.discord.agent_setup.hydrate import load_roster_state
from daimon.adapters.discord.agent_setup.roster_view import RosterView
from daimon.adapters.discord.card import card_edit, notice_card
from daimon.adapters.discord.checks import (
    is_guild_admin,
    require_registered_guild,
    resolve_tenant_for_interaction,
)
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_identity import CUSTOM_PICTURES_OFF
from daimon.core.errors import DaimonError
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction, app_commands
from discord.ext import commands

log = structlog.get_logger()
BotInteraction = Interaction[commands.Bot]


def _not_ready_message(provision_status: str) -> str:
    """Pure: copy for a tenant that isn't ready for the roster panel yet.

    An unrecognized status fails closed to the same message as "pending"
    rather than falling through to the panel.
    """
    if provision_status == "failed":
        return "Setup hit a snag — check the message I posted in this server, then try again."
    return "This install is still being set up — try again in a moment."


def _has_stale_picture_options(interaction: BotInteraction) -> bool:
    """Pure: whether a client still sends the removed `agent` or `avatar` options.

    Until Discord propagates the new command shape, an invocation can carry them.
    """
    data = cast(dict[str, Any], interaction.data if isinstance(interaction.data, dict) else {})
    options = cast(list[object], data.get("options") or [])
    return any(
        isinstance(option, dict) and cast(dict[str, Any], option).get("name") in {"agent", "avatar"}
        for option in options
    )


def _get_runtime(interaction: BotInteraction) -> DiscordRuntime:
    return cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]  # DaimonBot.runtime not on Bot type


@app_commands.guild_only()
class AgentSetupCog(commands.Cog):
    """Read-only orientation for this server's agents — one ephemeral panel."""

    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot: commands.Bot = bot

    @app_commands.command(
        name="agent-setup",
        description=DESCRIPTIONS["setup"],
    )
    @require_registered_guild
    async def agent_setup(
        self,
        interaction: BotInteraction,
    ) -> None:
        if _has_stale_picture_options(interaction):
            await interaction.response.send_message(
                view=notice_card(CUSTOM_PICTURES_OFF), ephemeral=True
            )
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        rid = generate_request_id()
        try:
            runtime = _get_runtime(interaction)
            assert interaction.guild_id is not None, "require_registered_guild guarantees guild"
            is_admin = await is_guild_admin(interaction, action=DelegatedAction.AGENT_SETTINGS)
            tenant_id = await resolve_tenant_for_interaction(interaction.client, interaction)
            assert tenant_id is not None, "require_registered_guild guarantees a tenant"
            async with runtime.sessionmaker() as session:
                tenant_row = await get_tenant(session, tenant_id)
            assert tenant_row is not None, "require_registered_guild guarantees a tenant row"
            if tenant_row.provision_status != "ready":
                await interaction.edit_original_response(
                    **card_edit(notice_card(_not_ready_message(tenant_row.provision_status))),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                return
            if await refuse_at_setup_door(interaction):
                return
            state = await load_roster_state(
                runtime, interaction, tenant_id=tenant_id, is_admin=is_admin
            )
            await interaction.edit_original_response(
                view=RosterView(
                    state,
                    runtime=runtime,
                    allowed_user_id=interaction.user.id,
                ).bind_render_interaction(interaction, panel=state),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            if is_admin:
                await send_pending_new_repo_notice(runtime, interaction, tenant_id=tenant_id)
                await send_pending_removal_notice(runtime, interaction, tenant_id=tenant_id)
        except (DaimonError, anthropic.APIError, discord.HTTPException, SQLAlchemyError) as exc:
            await interaction.followup.send(
                view=notice_card(render_error(exc, request_id=rid)), ephemeral=True
            )
