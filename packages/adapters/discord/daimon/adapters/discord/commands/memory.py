"""`/memory forget-mine` clears the invoking member's own notes.

PEP-563 deferred evaluation breaks discord.py slash-param introspection,
so this module does not enable annotations futures.
"""

from typing import cast

import anthropic
import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import member_role_ids, require_registered_guild
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.agent_pins import agent_pin_names
from daimon.core.channel_audience import requester_standing
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.memory_store import keeps_daimon_memory
from daimon.core.memory_view import (
    ChannelAgent,
    get_own_personal_memory_store,
    held_place,
    memory_views_gone,
    parse_memory_args,
    personal_memory_reply,
)
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.rule_views import is_memory_hidden
from daimon.core.scope import ScopeContext
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction, app_commands
from discord.ext import commands

log = structlog.get_logger()
BotInteraction = Interaction[commands.Bot]

VIEWS_GONE = memory_views_gone("/memory")


def _get_runtime(interaction: BotInteraction) -> DiscordRuntime:
    return cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]  # DaimonBot.runtime not on Bot type


async def _resolve_agent(
    runtime: DiscordRuntime, interaction: BotInteraction
) -> ChannelAgent | None:
    """The agent answering in the invoking channel, and the invoker's account.

    Returns None when the channel has no configured agent or its pin or channel
    isolation hides it from here. Raises UserFacingError when the configured
    agent doesn't exist on the MA side.
    """
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
    async with runtime.sessionmaker() as session:
        principal = await get_or_create_platform_principal(
            session,
            tenant_id=tenant_id,
            platform="discord",
            external_id=str(interaction.user.id),
        )
        scope = ScopeContext(
            account_id=principal.account_id,
            tenant_id=tenant_id,
            channel_id=str(interaction.channel_id),
        )
        config = await resolve_config(session, context=scope, default=runtime.deployment_default)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        channel = interaction.channel
        parent = channel.parent_id if isinstance(channel, discord.Thread) else None
        user = interaction.user
        standing = await requester_standing(
            session,
            tenant_id=tenant_id,
            user_id=str(user.id),
            channel_id=str(parent if parent is not None else interaction.channel_id),
            event_role_ids=member_role_ids(user) if isinstance(user, discord.Member) else None,
            resolver=runtime.turn_deps.membership_resolver,
        )
        hold = await held_place(
            session,
            tenant_id=tenant_id,
            platform="discord",
            # A thread is held with its parent channel.
            channel_id=str(parent if parent is not None else interaction.channel_id),
            foreign_home_id=principal.foreign_home_id,
            # Discord has no other-organisation members and no live shared-channel
            # signal: a member of the guild, and the recorded registry decides.
            requester_org=standing,
            channel_shared=None,
        )
    if config.agent_name is None:
        return None
    agent = await find_agent_by_daimon_tag(
        runtime.anthropic, tenant_id=tenant_id, name=config.agent_name, records=runtime.sessionmaker
    )
    if agent is None:
        log.warning("discord.memory.agent_missing", configured_name=config.agent_name)
        raise UserFacingError(
            "The configured agent could not be found. Ask an admin to check the agent setup."
        )
    if is_memory_hidden(
        policy,
        agent_names=(config.agent_name, *agent_pin_names(agent.name, agent.metadata)),
        channel_id=str(interaction.channel_id),
        parent_channel_id=str(parent) if parent is not None else None,
    ):
        return None
    return ChannelAgent(
        agent_name=config.agent_name,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
        account_id=principal.account_id,
        hold=hold,
        daimon_memory=keeps_daimon_memory(str(agent.id)),
    )


@app_commands.guild_only()
class MemoryCog(commands.Cog):
    """Erase the invoking person's own notes with this agent."""

    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot: commands.Bot = bot

    @app_commands.command(name="memory", description=DESCRIPTIONS["memory"])
    @app_commands.guild_only()
    @app_commands.describe(path="Use forget-mine to clear all your notes with this agent")
    @require_registered_guild
    async def memory(self, interaction: BotInteraction, path: str | None = None) -> None:
        await interaction.response.defer(ephemeral=True, thinking=True)
        rid = generate_request_id()
        try:
            runtime = _get_runtime(interaction)
            assert interaction.guild_id is not None, "guild_only ensures guild context"
            request = parse_memory_args(path)
            if request.kind == "invalid":
                await interaction.followup.send(view=notice_card(VIEWS_GONE), ephemeral=True)
                return
            agent = await _resolve_agent(runtime, interaction)
            if agent is None:
                await interaction.followup.send(
                    view=notice_card("No agent is available here."), ephemeral=True
                )
                return
            reply = await personal_memory_reply(
                await get_own_personal_memory_store(runtime.sessionmaker, runtime.anthropic, agent),
                agent_name=agent.agent_name,
                request=request,
                command="/memory",
                held=agent.hold is not None,
            )
            message = "\n\n".join(x for x in (reply.title, reply.hint) if x)
            await interaction.followup.send(view=notice_card(message), ephemeral=True)
        except (DaimonError, anthropic.APIError, discord.HTTPException, SQLAlchemyError) as exc:
            log.warning(
                "memory.handler.failed", rid=rid, error=str(exc), causes=backend_refusal_causes(exc)
            )
            await interaction.followup.send(
                view=notice_card(render_error(exc, request_id=rid)), ephemeral=True
            )


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(MemoryCog(bot))
