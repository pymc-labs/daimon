"""Typed-username confirm modal for /privacy delete.

User types `interaction.user.name` verbatim. Mismatch -> ephemeral error, NO
purge, no state change. Match -> defer (ack within Discord's 3s window) ->
purge_account(account_id, anthropic=...) -> post-delete container (green,
controls-less static_view) via edit_original_response.
"""

from __future__ import annotations

import uuid
from typing import TypeGuard

import anthropic
import structlog
from daimon.adapters.discord import layout
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import resolve_tenant_for_interaction
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.privacy_panel.embeds import build_post_delete_container
from daimon.adapters.discord.privacy_panel.read import resolve_privacy_account
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.privacy import DELETE_PAUSED, DELETION_RESULT_UNAVAILABLE, privacy_read
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeUncertain,
    ChatConfirmation,
    ErasureRecordingFailed,
    StalePurgeConfirmation,
    purge_account,
)
from daimon.core.turn.notices import short_ref

import discord
from discord.ext import commands

log = structlog.get_logger()
BotInteraction = discord.Interaction[commands.Bot]


def _is_bot_interaction(interaction: discord.Interaction) -> TypeGuard[BotInteraction]:
    return isinstance(interaction.client, commands.Bot)


_STALE = (
    "I couldn't verify that this is still your account. "
    "Nothing was deleted by this request. Open Privacy again."
)


class DeleteConfirmModal(discord.ui.Modal, title="Confirm delete"):
    #: The bot's way-in gate lets this through in a server the allowed list refuses.
    answers_when_refused = True

    def __init__(
        self,
        *,
        runtime: DiscordRuntime,
        tenant_id: uuid.UUID,
        account_id: uuid.UUID,
        allowed_user_id: int,
        user_name: str,
    ) -> None:
        super().__init__()
        self.runtime = runtime
        self.tenant_id = tenant_id
        self.allowed_user_id = allowed_user_id
        self.account_id = account_id
        self.user_name = user_name
        # Label AND placeholder both show the expected string.
        self.name_in: discord.ui.TextInput[DeleteConfirmModal] = discord.ui.TextInput(
            label=f"Type '{user_name}' to confirm",
            placeholder=user_name,
            required=True,
            max_length=64,
        )
        self.add_item(self.name_in)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not self.runtime.settings.privacy.delete_enabled:
            await interaction.response.send_message(view=notice_card(DELETE_PAUSED), ephemeral=True)
            return
        rid = generate_request_id()
        typed = str(self.name_in.value).strip() if self.name_in.value else ""
        if typed != self.user_name:
            # Mismatch: ephemeral error, NO purge, no state change.
            await interaction.response.send_message(
                view=notice_card(
                    f"Username didn't match. Expected `{self.user_name}`, got `{typed}`.\n"
                    "Nothing was deleted — re-open the cascade preview to try again."
                ),
                ephemeral=True,
            )
            return
        if (
            interaction.user.id != self.allowed_user_id
            or interaction.guild_id is None
            or derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
            != self.tenant_id
            or not _is_bot_interaction(interaction)
        ):
            await interaction.response.send_message(view=notice_card(_STALE), ephemeral=True)
            return

        await interaction.response.defer()
        try:
            with privacy_read():
                tenant_id = await resolve_tenant_for_interaction(
                    interaction.client, interaction, include_archived=True
                )
                if tenant_id != self.tenant_id:
                    raise StalePurgeConfirmation(_STALE)
                platform_user_id = str(interaction.user.id)
                async with self.runtime.sessionmaker() as session:
                    resolved_account = await resolve_privacy_account(
                        session,
                        tenant_id=self.tenant_id,
                        platform_user_id=platform_user_id,
                    )
                if resolved_account != self.account_id:
                    raise StalePurgeConfirmation(_STALE)
            try:
                result = await purge_account(
                    sm=self.runtime.sessionmaker,
                    account_id=self.account_id,
                    doors=self.runtime.settings.mcp_identity.doors,
                    confirmation=ChatConfirmation(self.tenant_id, "discord", platform_user_id),
                    anthropic=self.runtime.anthropic,
                    legacy_anthropic=self.runtime.turn_deps.legacy_anthropic,
                    openai_project=self.runtime.turn_deps.openai_project,
                )
            except (DaimonError, anthropic.APIError):
                raise
            except Exception:
                await interaction.followup.send(
                    view=notice_card(
                        render_error(
                            UserFacingError(DELETION_RESULT_UNAVAILABLE),
                            request_id=rid,
                        )
                    ),
                    ephemeral=True,
                )
                raise
        except (
            AccountPurgeFailed,
            ErasureRecordingFailed,
            AccountPurgeUncertain,
            StalePurgeConfirmation,
        ) as exc:
            log.warning(
                "privacy.purge.refused", rid=rid, phase="purge", error_type=type(exc).__name__
            )
            await interaction.followup.send(
                view=notice_card(f"{exc}\n\n-# Ref {short_ref(rid)}"),
                ephemeral=True,
            )
            return
        except (DaimonError, anthropic.APIError) as exc:
            log.warning(
                "privacy.purge.failed", rid=rid, error=str(exc), causes=backend_refusal_causes(exc)
            )
            await interaction.followup.send(
                view=notice_card(render_error(exc, request_id=rid)),
                ephemeral=True,
            )
            return
        # Operator-side log: COUNTS ONLY — no platform_user_id, no user_name, no guild_id.
        log.info(
            "privacy.delete.completed",
            account_id=str(self.account_id),
            principals=result.db.cli_principals + result.db.platform_principals,
            routines=result.db.routines,
            links=result.db.principal_links,
            user_skills=result.db.user_skills,
            mcp_tokens=result.db.mcp_tokens,
        )
        bot_display_name = (
            self.runtime.settings.discord.bot_display_name
            if self.runtime.settings.discord is not None
            else "daimon"
        )
        await interaction.edit_original_response(
            view=layout.static_view(
                build_post_delete_container(result, bot_display_name=bot_display_name)
            ),
            allowed_mentions=discord.AllowedMentions.none(),
        )
