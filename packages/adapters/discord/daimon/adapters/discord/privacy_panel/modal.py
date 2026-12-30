"""Typed-username confirm modal for /privacy delete.

User types `interaction.user.name` verbatim. Mismatch -> the preview says so and keeps its
buttons, NO purge. Match -> defer (ack within Discord's 3s window) -> the account is resolved
again and compared with the one shown -> purge_account(account_id, anthropic=...) -> the
result replaces the preview, without controls.
"""

from __future__ import annotations

from typing import TypeGuard

import anthropic
import structlog
from daimon.adapters.discord import layout
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.checks import resolve_tenant_for_interaction
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.privacy_panel.embeds import build_post_delete_container
from daimon.adapters.discord.privacy_panel.read import resolve_privacy_account
from daimon.adapters.discord.privacy_panel.state import PrivacyPanel
from daimon.adapters.discord.privacy_panel.view import PrivacyCard
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.privacy import (
    DELETE_PAUSED,
    DELETION_RESULT_UNAVAILABLE,
    PRIVACY_READ_FAILED,
    account_tenants,
    privacy_read,
)
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeResult,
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
_CLOSED = "This form is no longer open, so it deleted nothing.\n\nRun /privacy to start again."
_DELETING = "Deleting your data. This can take a minute."
_LABEL_CHARS = 45


class DeleteConfirmModal(discord.ui.Modal, title="Confirm delete"):
    #: The bot's way-in gate lets this through in a server the allowed list refuses.
    answers_when_refused = True

    def __init__(self, panel: PrivacyPanel, *, card: PrivacyCard) -> None:
        super().__init__()
        self.panel = panel
        #: The preview this form was opened from. Every answer lands on it.
        self.card = card
        if where := panel.chosen.where(bold=True):
            self.add_item(discord.ui.TextDisplay(f"This deletes your data in {where}."))
        # Label AND placeholder both show the expected string, where Discord's limit lets it.
        label = f"Type '{panel.user_name}' to confirm"
        self.name_in: discord.ui.TextInput[DeleteConfirmModal] = discord.ui.TextInput(
            label=label if len(label) <= _LABEL_CHARS else "Type your username to confirm",
            placeholder=panel.user_name,
            required=True,
            max_length=64,
        )
        self.add_item(self.name_in)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        panel, card = self.panel, self.card
        guild_id = panel.guild_id
        if (
            interaction.user.id != panel.user_id
            or interaction.guild_id != guild_id
            or (
                guild_id is not None
                and derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
                != panel.chosen.tenant_id
            )
            or not _is_bot_interaction(interaction)
        ):
            await interaction.response.send_message(view=notice_card(_STALE), ephemeral=True)
            return
        if card.is_finished() or card.deleting:
            await interaction.response.send_message(view=notice_card(_CLOSED), ephemeral=True)
            return
        if not panel.runtime.settings.privacy.delete_enabled:
            await card.tell(interaction, DELETE_PAUSED)
            return
        if str(self.name_in.value or "").strip() != panel.user_name:
            await card.tell(
                interaction,
                "That isn't your username, so nothing was deleted.\n\n"
                f"To try again, press confirm and type `{panel.user_name}`.",
            )
            return

        card.deleting = True
        try:
            await interaction.response.defer()
            card.shown_by(interaction)
            await self._delete(interaction, rid=generate_request_id())
        finally:
            card.deleting = False

    async def _delete(self, interaction: BotInteraction, *, rid: str) -> None:
        """Check the account, purge it, and say on the preview how that went."""
        panel, card = self.panel, self.card
        purging = False
        try:
            with privacy_read():
                if not await self._is_still_theirs(interaction):
                    raise StalePurgeConfirmation(_STALE)
            await interaction.edit_original_response(
                view=notice_card(_DELETING), allowed_mentions=discord.AllowedMentions.none()
            )
            purging = True
            result = await purge_account(
                sm=panel.runtime.sessionmaker,
                account_id=panel.chosen.account_id,
                doors=panel.runtime.settings.mcp_identity.doors,
                confirmation=ChatConfirmation(
                    panel.chosen.tenant_id, "discord", str(interaction.user.id)
                ),
                anthropic=panel.runtime.anthropic,
                legacy_anthropic=panel.runtime.turn_deps.legacy_anthropic,
            )
        except (
            AccountPurgeFailed,
            ErasureRecordingFailed,
            AccountPurgeUncertain,
            StalePurgeConfirmation,
        ) as exc:
            log.warning(
                "privacy.purge.refused", rid=rid, phase="purge", error_type=type(exc).__name__
            )
            text = f"{exc}\n\n-# Ref {short_ref(rid)}"
            if isinstance(exc, (AccountPurgeFailed, ErasureRecordingFailed)):
                await card.tell(interaction, text)
            else:  # pressing again cannot help, so no buttons
                await card.turn_into(interaction, notice_card(text))
        except (DaimonError, anthropic.APIError, discord.HTTPException) as exc:
            log.warning(
                "privacy.purge.failed", rid=rid, error=str(exc), causes=backend_refusal_causes(exc)
            )
            await card.tell(interaction, render_error(exc, request_id=rid))
        except Exception:
            if purging:
                unknown = UserFacingError(DELETION_RESULT_UNAVAILABLE)
                await card.turn_into(
                    interaction, notice_card(render_error(unknown, request_id=rid))
                )
            else:
                failed = UserFacingError(PRIVACY_READ_FAILED)
                await card.tell(interaction, render_error(failed, request_id=rid))
            raise
        else:
            self._log_completed(result)
            await card.turn_into(
                interaction,
                layout.static_view(
                    build_post_delete_container(
                        result, bot_display_name=panel.bot_name, where=panel.chosen.where()
                    )
                ),
            )

    async def _is_still_theirs(self, interaction: BotInteraction) -> bool:
        """Whether the person's account in that server is the one shown, reaching what it did."""
        panel, shown = self.panel, self.panel.chosen
        if panel.guild_id is not None:
            tenant_id = await resolve_tenant_for_interaction(
                interaction.client, interaction, include_archived=True
            )
            if tenant_id != shown.tenant_id:
                return False
        async with panel.runtime.sessionmaker() as session:
            account_id = await resolve_privacy_account(
                session, tenant_id=shown.tenant_id, platform_user_id=str(interaction.user.id)
            )
            if account_id is None or account_id != shown.account_id:
                return False
            # The form named these servers, so an account that reaches another one is not it.
            return (
                panel.guild_id is not None
                or await account_tenants(session, account_id) == shown.tenant_ids
            )

    def _log_completed(self, result: AccountPurgeResult) -> None:
        # Operator-side log: COUNTS ONLY — no platform_user_id, no user_name, no guild_id.
        log.info(
            "privacy.delete.completed",
            account_id=str(self.panel.chosen.account_id),
            principals=result.db.cli_principals + result.db.platform_principals,
            routines=result.db.routines,
            links=result.db.principal_links,
            user_skills=result.db.user_skills,
            mcp_tokens=result.db.mcp_tokens,
        )
