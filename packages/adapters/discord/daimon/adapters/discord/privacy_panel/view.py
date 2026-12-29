"""PrivacyCard: what the panel, the export and the delete preview share.

Each is one state of the same private message. It answers its person only, says a problem on
the message itself, and goes away when it is left alone.
"""

from __future__ import annotations

import time
from contextlib import suppress

from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.press import tell_presser
from daimon.adapters.discord.privacy_panel.state import PrivacyPanel

import discord

_IDLE_S = 600.0
#: Only the last press can delete a private message, for 15 minutes; a minute to spare.
_PRESS_S = 840.0
_NONE = discord.AllowedMentions.none()


class PrivacyCard(discord.ui.LayoutView):
    #: The bot's way-in gate lets this through in a server the allowed list refuses.
    answers_when_refused = True

    def __init__(self, panel: PrivacyPanel) -> None:
        super().__init__(timeout=_IDLE_S)
        self.panel = panel
        #: While the purge runs, a second confirmation must not start another.
        self.deleting = False
        self._shown: discord.Interaction | None = None
        self._press_ends = time.monotonic() + _PRESS_S

    def shown_by(self, interaction: discord.Interaction) -> None:
        """`interaction` drew this card: its idle time starts, and it can delete the message."""
        self._shown = interaction
        self._press_ends = time.monotonic() + _PRESS_S
        self.timeout = _IDLE_S

    def form_opened(self) -> None:
        """A form's press cannot delete the message, so this must end while the last one can."""
        self.timeout = min(_IDLE_S, self._press_ends - time.monotonic())

    async def tell(self, interaction: discord.Interaction, text: str) -> None:
        """Say `text` under the card, which keeps its buttons."""
        await tell_presser(interaction, text, theirs=True)
        self.shown_by(interaction)

    async def turn_into(
        self, interaction: discord.Interaction, view: discord.ui.LayoutView
    ) -> None:
        """Draw `view` in this card's place."""
        if not interaction.response.is_done():
            await interaction.response.edit_message(view=view, allowed_mentions=_NONE)
        else:
            try:
                await interaction.edit_original_response(view=view, allowed_mentions=_NONE)
            except discord.HTTPException:  # the message is gone, and a result must be told
                await interaction.followup.send(view=view, ephemeral=True, allowed_mentions=_NONE)
        if isinstance(view, PrivacyCard):
            view.shown_by(interaction)
        self.stop()  # or its idle time would delete what replaced it

    async def interaction_check(self, interaction: discord.Interaction) -> bool:  # type: ignore[override]  # base uses broader Interaction[Client] type
        if interaction.user.id != self.panel.user_id:
            await interaction.response.send_message(
                view=notice_card("Only the command invoker can use these buttons."),
                ephemeral=True,
            )
            return False
        return True

    async def on_timeout(self) -> None:
        if self._shown is not None:
            with suppress(discord.HTTPException):  # dismissed already
                await self._shown.delete_original_response()
