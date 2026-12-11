"""Interactive View components for Discord UI.

GuardedView gates on allowed_user_id and prevents double-click via _handled flag.
CancelView is the turn's working card, a card view with its Stop button inside
(no timeout -- lifecycle manages removal); a current server admin may also press
its Stop. Both share one guard (`_Guard`).

All Views are non-persistent: no custom_id, no bot.add_view(). CancelView uses
timeout=None -- lifecycle manages removal.

The documented exceptions: the chat-initiated credential-request button
(`daimon.adapters.discord.credential_button.CredentialRequestButton`), the
wizard's navigation button and multi-select
(`daimon.adapters.discord.wizard.WizardNavButton`,
`daimon.adapters.discord.wizard.WizardSelect`), and the private-feedback
button (`daimon.adapters.discord.feedback_button.FeedbackButton`) ARE
persistent -- each carries a custom_id and is registered as a
`discord.ui.DynamicItem` class in `setup_hook`. The credential button and the
wizard's first screen are posted by the MCP server, a different process from
the one that dispatches their click (this bot) -- there is no live in-memory
View instance to attach a non-persistent handler to. `FeedbackButton` is
persistent for a related but distinct reason: it is delivered into a direct
message and must still dispatch after this bot process restarts, so there is
again no live View instance to rely on.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import structlog
from daimon.adapters.discord.card import LiveCardView, card_rows, notice_card
from daimon.adapters.discord.checks import ADMIN_NOUN, admin_caller
from daimon.adapters.discord.turn_card_recovery import turn_card_custom_id

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.lifecycle import EditFn

log = structlog.get_logger()

STOP_NOT_ALLOWED = f"Only the person who asked, or {ADMIN_NOUN}, can stop this reply."


async def finish_control(
    interaction: discord.Interaction,
    *,
    view: discord.ui.View | discord.ui.LayoutView,
    allowed_mentions: discord.AllowedMentions | None = None,
    edit: EditFn | None = None,
) -> None:
    """A completed Stop or Resume uses the existing missing-card boundary."""
    try:
        if edit is not None:
            if interaction.message is None:
                return
            await interaction.response.defer()
            await edit(interaction.message, view=view, allowed_mentions=allowed_mentions)
        elif allowed_mentions is None:
            await interaction.response.edit_message(view=view)
        else:
            await interaction.response.edit_message(view=view, allowed_mentions=allowed_mentions)
    except discord.HTTPException as err:
        if err.code != 10008:
            raise
        log.info("turn.cancel_message_missing")


class _Guard:
    """User-gating and single-handler semantics, shared by classic and card views.

    Mixed in ahead of `discord.ui.View` or `discord.ui.LayoutView`, so its
    `interaction_check` is the one discord.py calls.
    """

    allowed_user_id: int
    _handled: bool
    message: discord.Message | None

    def _init_guard(self, allowed_user_id: int) -> None:
        self.allowed_user_id = allowed_user_id
        self._handled = False
        self.message = None

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.allowed_user_id:
            await interaction.response.send_message(
                view=notice_card("Only the command invoker can use these buttons."),
                ephemeral=True,
            )
            return False
        if self._handled:
            await interaction.response.send_message(
                view=notice_card("Already handled."),
                ephemeral=True,
            )
            return False
        return True

    def _controls(self) -> list[discord.ui.Item[Any]]:
        """Every button and select on the view, inside a card's container too."""
        view = cast(discord.ui.View | discord.ui.LayoutView, self)
        return [
            item
            for item in view.walk_children()
            if isinstance(item, discord.ui.Button | discord.ui.Select)
        ]

    def _disable(self) -> None:
        for item in self._controls():
            item.disabled = True  # pyright: ignore[reportAttributeAccessIssue]  # Button and Select have it

    def _finalize(self) -> None:
        self._handled = True
        self._disable()
        cast(discord.ui.View | discord.ui.LayoutView, self).stop()

    async def on_timeout(self) -> None:
        self._disable()
        if self.message is not None:
            await self.message.edit(view=cast(discord.ui.View | discord.ui.LayoutView, self))


class GuardedView(_Guard, discord.ui.View):
    """Base View with user-gating and single-handler semantics."""

    def __init__(self, *, allowed_user_id: int, timeout: float | None) -> None:
        super().__init__(timeout=timeout)
        self._init_guard(allowed_user_id)


class CancelView(_Guard, LiveCardView):
    """The turn's working card with its Stop inside; no timeout, the lifecycle removes it.

    The lifecycle rewrites the card's text on each progress edit (`show`) and
    sends this same view, so Stop keeps working on the edited message.
    """

    def __init__(
        self,
        *,
        allowed_user_id: int,
        cancel: asyncio.Event,
        turn_id: UUID | None = None,
    ) -> None:
        self.cancel_button: discord.ui.Button[CancelView] = discord.ui.Button(
            label="Stop", style=discord.ButtonStyle.grey
        )
        if turn_id is not None:
            self.cancel_button.custom_id = turn_card_custom_id(turn_id)
        self.cancel_button.callback = self._stop_pressed
        super().__init__(controls=card_rows([self.cancel_button]), timeout=None)
        self._init_guard(allowed_user_id)
        self._cancel = cancel
        self._turn_id = turn_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        """The asker, or whoever is a server admin at the moment they press Stop."""
        if interaction.user.id == self.allowed_user_id:
            return await super().interaction_check(interaction)
        if not admin_caller(interaction.user).is_server_admin:
            await interaction.response.send_message(
                view=notice_card(STOP_NOT_ALLOWED), ephemeral=True
            )
            return False
        if self._handled:
            await interaction.response.send_message(
                view=notice_card("Already handled."), ephemeral=True
            )
            return False
        return True

    async def _stop_pressed(self, interaction: discord.Interaction) -> None:
        log.info(
            "turn.stop_pressed",
            platform="discord",
            turn_id=str(self._turn_id) if self._turn_id is not None else None,
            requester_id=str(self.allowed_user_id),
            pressed_by=str(interaction.user.id),
            by_admin=interaction.user.id != self.allowed_user_id,
        )
        self._cancel.set()
        self._finalize()
        await finish_control(interaction, view=self)
