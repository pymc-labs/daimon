"""Private /github connect link for one selected agent."""

import uuid
from datetime import UTC, datetime, timedelta
from typing import cast

import anthropic
from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
from daimon.adapters.discord.agent_setup.github_home import connect_controls, open_home
from daimon.adapters.discord.agent_setup.hydrate import load_roster_state, panel_location
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import (
    admin_caller,
    is_platform_admin,
    require_registered_guild,
    resolve_tenant_for_interaction,
)
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid, list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.github_connect_cards import resolve_connect_card
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.github_panel import can_manage_agent_github, connect_root
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.github_connect import (
    PinnedAgentConnectionError,
    mint_invitation,
    require_app_eligible_agent,
)
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.security_audit import append_event
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction, app_commands
from discord.ext import commands

BotInteraction = Interaction[commands.Bot]


async def _say_failed(interaction: BotInteraction, error: Exception) -> None:
    """Answer a deferred command that failed; nothing above it would."""
    await interaction.followup.send(
        view=notice_card(render_error(error, request_id=generate_request_id())), ephemeral=True
    )


@app_commands.guild_only()
class GitHubCog(commands.GroupCog, group_name="github", group_description="GitHub setup"):
    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot = bot

    @commands.Cog.listener()
    async def on_interaction(self, interaction: BotInteraction) -> None:
        from daimon.adapters.discord.agent_setup.github_new_repo import handle_dm_notice
        from daimon.adapters.discord.agent_setup.github_requests import handle_request_card

        runtime = cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]
        if not await handle_dm_notice(interaction, runtime):
            await handle_request_card(interaction, runtime)

    @app_commands.command(
        name="home", description="Your repos, GitHub account and waiting requests"
    )
    @require_registered_guild
    async def home(self, interaction: BotInteraction) -> None:
        if interaction.guild_id is None:
            await interaction.response.send_message(
                view=notice_card("GitHub only works in a server channel."), ephemeral=True
            )
            return
        runtime = cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            tenant_id = await resolve_tenant_for_interaction(interaction.client, interaction)
            if tenant_id is None:
                await interaction.followup.send(
                    view=notice_card("GitHub is unavailable here."), ephemeral=True
                )
                return
            home = await open_home(interaction, runtime=runtime, tenant_id=tenant_id)
            message = await interaction.edit_original_response(
                view=home.bind_render_interaction(interaction, panel=home.state),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            home.attach_message(message)
            if home.platform_admin:
                from daimon.adapters.discord.agent_setup.github_new_repo import (
                    send_pending_notice as send_pending_new_repo_notice,
                )
                from daimon.adapters.discord.agent_setup.github_removal import (
                    send_pending_notice as send_pending_removal_notice,
                )

                await send_pending_new_repo_notice(runtime, interaction, tenant_id=tenant_id)
                await send_pending_removal_notice(runtime, interaction, tenant_id=tenant_id)
        except (DaimonError, anthropic.APIError, discord.HTTPException, SQLAlchemyError) as exc:
            await _say_failed(interaction, exc)

    @app_commands.command(name="connect", description=DESCRIPTIONS["github"])
    @app_commands.describe(agent="Agent to connect")
    @require_registered_guild
    async def connect(self, interaction: BotInteraction, agent: str | None = None) -> None:
        await interaction.response.defer(ephemeral=True, thinking=True)
        admin = is_platform_admin(interaction)  # pyright: ignore[reportArgumentType]
        runtime = cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]
        root = connect_root(runtime.settings)
        if root is None:
            await interaction.followup.send(
                view=notice_card("GitHub setup is unavailable."), ephemeral=True
            )
            return
        try:
            tenant_id = await resolve_tenant_for_interaction(interaction.client, interaction)
            if tenant_id is None:
                await interaction.followup.send(
                    view=notice_card("This server is not set up yet."), ephemeral=True
                )
                return
            if agent is None:
                if panel_location(interaction)[0] is None:
                    raise UserFacingError("Run `/github connect` in a server channel.")
                state = await load_roster_state(
                    runtime, interaction, tenant_id=tenant_id, is_admin=admin
                )
                selected = state.selected_agent
                if selected is None:
                    await interaction.followup.send(
                        view=notice_card("Choose an agent with /github connect."),
                        ephemeral=True,
                    )
                    return
                target_name, target_ma_id = selected.name, selected.ma_agent_id
            else:
                agents = await list_agents_by_tenant(
                    runtime.anthropic, tenant_id=tenant_id, records=runtime.sessionmaker
                )
                matches = [row for row in agents if row.name.casefold() == agent.casefold()]
                if len(matches) != 1:
                    await interaction.followup.send(
                        view=notice_card("Choose one current agent."), ephemeral=True
                    )
                    return
                target_name, target_ma_id = matches[0].name, str(matches[0].id)
            if not admin and not await self._owns_target(
                runtime, interaction, tenant_id=tenant_id, ma_agent_id=target_ma_id
            ):
                await interaction.followup.send(
                    view=notice_card(
                        "Only an admin or an owner of this agent can connect repos. "
                        "Ask one to run /github."
                    ),
                    ephemeral=True,
                )
                return
            agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=target_ma_id)
            async with runtime.sessionmaker() as session:
                await require_app_eligible_agent(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    agent_name=target_name,
                )
            async with runtime.sessionmaker.begin() as session:
                principal = await get_or_create_platform_principal(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    external_id=str(interaction.user.id),
                )
                if admin:
                    await set_role(session, principal.account_id, Role.ADMIN)
                token = await mint_invitation(
                    session,
                    tenant_id=tenant_id,
                    requester_account_id=principal.account_id,
                    requester_label=str(interaction.user.id),
                    requester_platform_user_id=str(interaction.user.id),
                    agent_id=agent_id,
                    agent_name=target_name,
                    agent_ma_id=target_ma_id,
                    # An owner is never promoted: the link is for this one agent and
                    # the owner is checked again when it is saved.
                    agent_manager_verified=not admin,
                    origin_platform="discord",
                    origin_parent_channel_id=str(interaction.channel_id),
                    origin_thread_id=str(interaction.channel_id),
                    encrypted_origin_followup=encrypt_token(
                        build_multifernet(
                            tuple(key.get_secret_value() for key in runtime.settings.crypto.keys)
                        ),
                        f"{interaction.application_id}:{interaction.token}",
                    ),
                    origin_followup_expires_at=datetime.now(UTC) + timedelta(minutes=15),
                )
                await append_event(
                    session,
                    tenant_id=tenant_id,
                    account_id=principal.account_id,
                    agent_id=agent_id,
                    platform="discord",
                    platform_user_id=str(interaction.user.id),
                    tool_name="github_connect",
                    operation="github_connect",
                    outcome="allowed",
                    reason="admin link minted" if admin else "owner link minted",
                )
            card = await resolve_connect_card(
                runtime.sessionmaker,
                runtime.settings,
                tenant_id=tenant_id,
                platform="discord",
                workspace_id=str(interaction.guild_id),
                agent_name=target_name,
                agent_id=target_ma_id,
            )
            await interaction.followup.send(
                view=connect_card(
                    card, controls=connect_controls(f"{root}/oauth/github/connect/{token}")
                ),
                ephemeral=True,
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except PinnedAgentConnectionError as exc:
            await interaction.followup.send(view=notice_card(str(exc)), ephemeral=True)
        except (anthropic.APIError, discord.HTTPException, ValueError):
            await interaction.followup.send(
                view=notice_card("GitHub setup is unavailable. Try again."), ephemeral=True
            )
        except (DaimonError, SQLAlchemyError) as exc:
            await _say_failed(interaction, exc)

    @staticmethod
    async def _owns_target(
        runtime: DiscordRuntime,
        interaction: BotInteraction,
        *,
        tenant_id: uuid.UUID,
        ma_agent_id: str,
    ) -> bool:
        """Whether a caller who is not an admin owns the agent right now.

        A defaults-managed agent has no owner who counts, and an agent that can't be
        read is not one to connect.
        """
        live = await find_agent_by_derived_uuid(
            runtime.anthropic,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
            records=runtime.sessionmaker,
        )
        if live is None or live.id != ma_agent_id:
            return False
        managed = live.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
        async with runtime.sessionmaker() as session:
            return await can_manage_agent_github(
                session,
                tenant_id=tenant_id,
                platform="discord",
                caller=admin_caller(interaction.user),
                agent_names=(),
                ma_agent_id=ma_agent_id,
                is_daimon_managed=managed,
                default=runtime.deployment_default,
            )
