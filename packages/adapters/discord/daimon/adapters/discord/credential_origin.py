"""Validate durable credential interaction destinations after a turn has ended."""

from __future__ import annotations

import anthropic
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.discord.press import tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.agent_pins import request_pin_refusal
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.connections.connect_card import CONNECT_KINDS
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.direct_messages import is_dm_thread
from daimon.core.stores.domain import CredentialRequestRow

import discord

#: The cards pressed in a direct message: the others are posted in a server only.
_DM_KINDS = CONNECT_KINDS | {"env", "env_file"}


def is_credential_interaction_valid(
    interaction: discord.Interaction, row: CredentialRequestRow
) -> bool:
    """Require the original requester, install, platform and posted card.

    Legacy cards have no origin fields. Their authenticated original Discord
    interaction remains usable until the existing expiry/single-use gate closes.
    """
    if str(interaction.user.id) != row.requester_platform_user_id:
        return False
    if interaction.guild_id is None:
        # A private chat has no server: only a card posted there is pressed there.
        return (
            row.platform == "discord"
            and row.kind in _DM_KINDS
            and is_dm_thread("discord", row.origin_thread_id or "")
            and str(interaction.channel_id) == row.channel_id
            and _is_posted_card(interaction, row)
        )
    if (
        derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
        != row.tenant_id
    ):
        return False
    if row.platform is not None and row.platform != "discord":
        return False
    if row.origin_thread_id is not None and str(interaction.channel_id) != row.origin_thread_id:
        return False
    if row.parent_channel_id is not None:
        channel = interaction.channel
        parent_id = (
            channel.parent_id if isinstance(channel, discord.Thread) else interaction.channel_id
        )
        if str(parent_id) != row.parent_channel_id:
            return False
    return _is_posted_card(interaction, row)


def _is_posted_card(interaction: discord.Interaction, row: CredentialRequestRow) -> bool:
    # Discord may omit message on modal-submit payloads. The bot-owned modal
    # already holds the row validated at the component click; recheck its
    # requester and location above, and reject a different message if supplied.
    if row.posted_message_id is None:
        return True
    if interaction.message is None:
        return interaction.type is discord.InteractionType.modal_submit
    return str(interaction.message.id) == row.posted_message_id


async def resolve_credential_target(
    interaction: discord.Interaction, *, runtime: DiscordRuntime, row: CredentialRequestRow
) -> BetaManagedAgentsAgent | None:
    """The exact agent a private form targets, or None once the submitter is told why not.

    Also applies the pinned-agent write rule to the agent as it is now. The
    rule is decided again inside the consume transaction
    (`daimon.core.agent_pins.consume_form_unless_pinned`); this earlier check
    refuses before any confirmation is shown.
    """
    try:
        agent = await find_agent_by_derived_uuid(
            runtime.anthropic,
            tenant_id=row.tenant_id,
            agent_id=row.agent_id,
            records=runtime.sessionmaker,
        )
    except anthropic.APIError as error:
        structlog.get_logger().exception(
            "credential_target.lookup_failed",
            tenant_id=str(row.tenant_id),
            causes=backend_refusal_causes(error),
        )
        await tell_presser(
            interaction,
            "I couldn't verify this agent. Nothing was saved; please try submitting again.",
            fresh=True,
        )
        return None
    if agent is None:
        await tell_presser(
            interaction,
            "This request's agent no longer exists. Nothing was saved. "
            "Ask Daimon for a new request for the intended agent.",
            fresh=True,
        )
        return None
    if await refuse_if_pinned_elsewhere(interaction, runtime=runtime, row=row, agent=agent):
        return None
    return agent


async def refuse_if_pinned_elsewhere(
    interaction: discord.Interaction,
    *,
    runtime: DiscordRuntime,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent | None,
) -> bool:
    """Refuse a form for a pinned agent that was asked for from outside its channels."""
    async with runtime.sessionmaker() as session:
        refusal = await request_pin_refusal(
            session,
            row=row,
            agent=agent,
            location_verified=is_credential_interaction_valid(interaction, row),
        )
    if refusal is None:
        return False
    await tell_presser(interaction, refusal, fresh=True)
    return True
