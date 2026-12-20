"""The `privacy` command and its card actions: see, export or delete what is held about you.

Mirrors Slack's `/privacy`. Reads never create a principal. Delete takes a
confirmation where the clicker types their Teams display name; the confirm
click re-verifies the clicker and refuses unless their account is still the
one the confirmation was rendered for. The purge then runs in the background
and edits the card when done, since deleting sessions can outlast an invoke.
"""

from __future__ import annotations

import uuid

import anthropic
import structlog
from daimon.adapters.teams.card_actions import (
    FAILED,
    card_actor,
    edit_origin_card,
    guarded,
    replace_card,
    text_card,
    toast,
)
from daimon.adapters.teams.commands import CommandContext
from daimon.adapters.teams.identity import DENIED
from daimon.adapters.teams.lifecycle import bound_request_id
from daimon.adapters.teams.output_delivery import Spawn
from daimon.adapters.teams.privacy_card import (
    CONFIRM_INPUT,
    back,
    confirm_card,
    export_card,
    microsoft_disconnected_card,
    no_data_card,
    panel_card,
    post_delete_card,
)
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.monitoring import monitors_any
from daimon.core.observability import capture_exception_with_scope
from daimon.core.privacy import (
    DELETE_PAUSED,
    DELETION_RESULT_UNAVAILABLE,
    RECEIVER_PREVIEW_FAILED,
    PrivacyReadFailed,
    account_other_providers,
    collect_purge_preview,
    deletion_scope,
    legal_links,
    privacy_read,
)
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeUncertain,
    ChatConfirmation,
    ErasureRecordingFailed,
    StalePurgeConfirmation,
    purge_account,
)
from daimon.core.stores import microsoft_user_tokens as microsoft_tokens
from daimon.core.stores.identity import find_platform_principal
from daimon.core.turn.notices import short_ref
from microsoft_teams.api import AdaptiveCardInvokeActivity, AdaptiveCardInvokeResponse
from microsoft_teams.apps import ActivityContext
from microsoft_teams.cards import AdaptiveCard

log = structlog.get_logger()

NAME_MISMATCH = "That doesn't match your name."
STALE = "Could not verify your account, so nothing was deleted. Please send privacy again."
DELETING = "⏳ Deleting… this may take a moment."


def _deletion_failure(message: str, *, rid: str, phase: str, error_type: str) -> AdaptiveCard:
    """Record the reference shown on this card without logging the person or message."""
    ref = short_ref(rid)
    log.warning(
        "error.rendered",
        rid=rid,
        ref=ref,
        phase=phase,
        error_type=error_type,
    )
    return text_card(
        "🔒 Privacy",
        message,
        f"Ref {ref}",
        back=back(),
    )


class PrivacyPanel:
    """Handlers for the command and the panel buttons."""

    def __init__(self, runtime: TeamsRuntime, *, spawn: Spawn) -> None:
        self._runtime = runtime
        # Tracked, so a shutdown waits for the purge to finish.
        self._spawn = spawn

    async def command(self, context: CommandContext) -> None:
        bot = context.inbound.bot_name or "daimon"
        await context.send_card(
            await self._panel(context.tenant_id, context.inbound.user_id, bot=bot)
        )

    async def on_action(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        return await guarded(self._act(ctx), toast(FAILED), "teams.privacy.failed")

    async def _account(self, tenant_id: uuid.UUID, user_id: str) -> uuid.UUID | None:
        async with self._runtime.sessionmaker() as session:
            principal = await find_platform_principal(
                session, tenant_id=tenant_id, platform="teams", external_id=user_id
            )
        return None if principal is None else principal.account_id

    async def _panel(self, tenant_id: uuid.UUID, user_id: str, *, bot: str) -> AdaptiveCard:
        account_id = await self._account(tenant_id, user_id)
        if account_id is None:
            return no_data_card(bot)
        legal = legal_links(self._runtime.settings)
        return panel_card(
            bot=bot,
            policy_url=legal.privacy,
            terms_url=legal.terms,
            delete_enabled=self._runtime.settings.privacy.delete_enabled,
            microsoft_connected=await self._microsoft_connected(tenant_id, user_id),
            monitored=await self._monitored(tenant_id),
            providers=await account_other_providers(
                self._runtime.sessionmaker, account_id=account_id
            ),
        )

    async def _monitored(self, tenant_id: uuid.UUID) -> bool:
        async with self._runtime.sessionmaker() as session:
            return await monitors_any(
                session, self._runtime.settings, tenant_id=tenant_id, platform="teams"
            )

    async def _microsoft_connected(self, tenant_id: uuid.UUID, user_id: str) -> bool:
        # Not gated on the settings: an account saved before they were removed
        # must stay removable.
        async with self._runtime.sessionmaker() as session:
            count = await microsoft_tokens.count_microsoft_user_tokens(
                session, tenant_id=tenant_id, user_id=user_id
            )
        return count > 0

    async def _act(
        self, ctx: ActivityContext[AdaptiveCardInvokeActivity]
    ) -> AdaptiveCardInvokeResponse:
        activity = ctx.activity
        actor = await card_actor(self._runtime, activity)
        if actor is None:
            return toast(DENIED)
        data = activity.value.action.data
        op, bot = data.get("op"), activity.recipient.name or "daimon"
        if op in ("delete", "confirm_delete") and not self._runtime.settings.privacy.delete_enabled:
            return toast(DELETE_PAUSED)
        if op == "disconnect_microsoft":
            # Not gated on the settings: a disconnect must work after they are removed.
            async with self._runtime.sessionmaker.begin() as session:
                await microsoft_tokens.delete_microsoft_user_token(
                    session, tenant_id=actor.tenant_id, user_id=actor.user_id
                )
            log.info("teams.privacy.microsoft_disconnected")
            return replace_card(microsoft_disconnected_card())
        if op not in ("export", "delete", "confirm_delete"):
            return replace_card(await self._panel(actor.tenant_id, actor.user_id, bot=bot))
        account_id = await self._account(actor.tenant_id, actor.user_id)
        if account_id is None:
            return replace_card(no_data_card(bot))
        if op == "confirm_delete" and str(data.get("account")) != str(account_id):
            return replace_card(
                _deletion_failure(
                    STALE,
                    rid=bound_request_id(),
                    phase="teams.privacy.confirm",
                    error_type=StalePurgeConfirmation.__name__,
                )
            )
        if op == "export":
            preview = await collect_purge_preview(
                sm=self._runtime.sessionmaker, account_id=account_id
            )
            return replace_card(export_card(preview, bot=bot))
        name = activity.from_.name or ""
        typed = str(data.get(CONFIRM_INPUT) or "").strip()
        if op == "delete" or not name or typed != name:
            preview = await collect_purge_preview(
                sm=self._runtime.sessionmaker, account_id=account_id
            )
            providers = await account_other_providers(
                self._runtime.sessionmaker, account_id=account_id
            )
            try:
                with privacy_read(RECEIVER_PREVIEW_FAILED):
                    scope = await deletion_scope(
                        self._runtime.sessionmaker,
                        account_id=account_id,
                        doors=self._runtime.settings.mcp_identity.doors,
                        display_name=bot,
                        providers=providers,
                    )
            except PrivacyReadFailed as error:
                return replace_card(
                    _deletion_failure(
                        str(error),
                        rid=bound_request_id(),
                        phase="teams.privacy.preview",
                        error_type=type(error.__cause__).__name__,
                    )
                )
            return replace_card(
                confirm_card(
                    preview,
                    account_id=account_id,
                    name=name,
                    bot=bot,
                    error=NAME_MISMATCH if op == "confirm_delete" else None,
                    providers=providers,
                    scope=scope,
                )
            )

        confirmation = ChatConfirmation(actor.tenant_id, "teams", actor.user_id)
        self._spawn(self._purge(ctx, account_id, bot, confirmation), name="teams.privacy.purge")
        return replace_card(text_card("🔒 Privacy", DELETING))

    async def _purge(
        self,
        ctx: ActivityContext[AdaptiveCardInvokeActivity],
        account_id: uuid.UUID,
        bot: str,
        confirmation: ChatConfirmation,
    ) -> None:
        """Purge, then edit the card to the outcome. Logs carry counts, never who."""
        if not self._runtime.settings.privacy.delete_enabled:
            await edit_origin_card(ctx, text_card("🔒 Privacy", DELETE_PAUSED, back=back()))
            return
        try:
            runtime = self._runtime
            result = await purge_account(
                sm=runtime.sessionmaker,
                account_id=account_id,
                doors=runtime.settings.mcp_identity.doors,
                confirmation=confirmation,
                anthropic=runtime.anthropic,
                legacy_anthropic=runtime.turn_deps.legacy_anthropic,
                openai_project=runtime.turn_deps.openai_project,
            )
            log.info(
                "teams.privacy.deleted",
                account_id=str(account_id),
                sessions_deleted=result.sessions.deleted,
                sessions_failed=result.sessions.failed,
                **result.db.model_dump(),
            )
            card = post_delete_card(result, bot=bot)
        except StalePurgeConfirmation as exc:
            card = _deletion_failure(
                STALE,
                rid=bound_request_id(),
                phase="teams.privacy.purge",
                error_type=type(exc).__name__,
            )
        except (AccountPurgeFailed, ErasureRecordingFailed, AccountPurgeUncertain) as exc:
            card = _deletion_failure(
                str(exc),
                rid=bound_request_id(),
                phase="teams.privacy.purge",
                error_type=type(exc).__name__,
            )
        except (DaimonError, anthropic.APIError) as exc:
            rid = bound_request_id()
            log.error(
                "teams.privacy.purge_failed",
                rid=rid,
                phase="purge",
                error_type=type(exc).__name__,
                causes=backend_refusal_causes(exc),
                exc_info=exc,
            )
            capture_exception_with_scope(exc)
            card = _deletion_failure(
                DELETION_RESULT_UNAVAILABLE,
                rid=rid,
                phase="teams.privacy.purge",
                error_type=type(exc).__name__,
            )
        except Exception as exc:
            await edit_origin_card(
                ctx,
                _deletion_failure(
                    DELETION_RESULT_UNAVAILABLE,
                    rid=bound_request_id(),
                    phase="teams.privacy.purge",
                    error_type=type(exc).__name__,
                ),
            )
            raise
        await edit_origin_card(ctx, card)
