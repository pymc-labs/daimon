"""The chrome every setup-panel screen shares: gating, swapping, Done, paging.

The three read-only screens are one ephemeral message that changes shape, not
three messages, so every navigation is an edit of the message the panel already
owns. ``PanelViewBase`` owns that edit, the invoker gate and the Done button so
the screens differ only in what they render.

Nothing here carries a ``custom_id``: every click lands in this process, on a
live view instance, within the panel's ten-minute life.
"""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable
from typing import Any, ClassVar, Final, Self

import anthropic
import structlog
from daimon.adapters.discord.agent_setup.door import SetupStanding, ask_setup_door
from daimon.adapters.discord.agent_setup.expiry import ExpiringView
from daimon.adapters.discord.agent_setup.hydrate import load_roster_state
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.adapters.discord.card import card_edit, notice_card
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.roster import Page
from sqlalchemy.exc import SQLAlchemyError

import discord

log = structlog.get_logger()

INVOKER_ONLY_MESSAGE: Final = "Only the command invoker can use these buttons."
STALE_PANEL_MESSAGE: Final = "This panel has moved on. Use the controls currently shown."

PANEL_TIMEOUT_SECONDS: Final = 600


class PanelViewBase(ExpiringView, discord.ui.LayoutView):
    """Base for the roster, details and routing screens of one setup panel.

    Every subclass builds its own container in ``__init__`` and attaches its own
    callbacks; this class only supplies what all three do identically.
    """

    #: Every screen stands behind the set-up door, except one that `/github home` also opens.
    behind_door: ClassVar[bool] = True
    #: Which press is Done, once the screen has that button.
    _done_id: str | None = None
    #: The render number Done took when it was pressed, which ends every other screen and form.
    _done_seq: int | None = None

    def __init__(
        self,
        state: PanelState,
        *,
        runtime: DiscordRuntime,
        allowed_user_id: int,
    ) -> None:
        super().__init__(timeout=PANEL_TIMEOUT_SECONDS)
        self.state = state
        self.runtime = runtime
        self.allowed_user_id = allowed_user_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:  # type: ignore[override]  # discord.py's base is typed against the broader Interaction[Client]
        """Refuse everyone but the person who ran the command, and them if the door is shut.

        The panel is ephemeral, so nobody else should see it at all; this is the
        guard for the case where they somehow do. If their authority is no longer the
        one the panel was drawn with, the press only shows them the roster again.
        """
        if interaction.user.id != self.allowed_user_id:
            await interaction.response.send_message(
                view=notice_card(INVOKER_ONLY_MESSAGE), ephemeral=True
            )
            return False
        pressed = (interaction.data or {}).get("custom_id")
        done = self._done_id is not None and pressed == self._done_id
        if done:
            if self._is_superseded():
                await self._say_moved_on(interaction)
                return False
            # Before anything is waited for: a form opened from this panel is over with it.
            self.state.render_seq += 1
            self._done_seq = self.state.render_seq
        standing: SetupStanding | None = None
        try:
            standing = await ask_setup_door(interaction) if self.behind_door else None
        finally:
            if done and self.behind_door and standing is None:
                await self._stay_open()
        if self.behind_door and standing is None:
            return False
        # Done's own number is the newest, unless another press or the expiry came in between.
        newest = self.state.render_seq == self._done_seq if done else not self._is_superseded()
        if not newest:
            await self._say_moved_on(interaction)
            return False
        if done:
            return True
        if standing is not None and standing.is_admin != self.state.is_admin:
            await self.show_roster(interaction, is_admin=standing.is_admin)
            return False
        return True

    async def _stay_open(self) -> None:
        """Done did not close the panel: this screen goes on under Done's number, unless a newer
        one took the panel meanwhile. A form that was open asks this page, and works again."""
        if self._done_seq is None or self.state.render_seq != self._done_seq:
            return
        self._render_seq = self._done_seq
        if self.is_finished():  # its time ran out while Done was being tried
            await self.on_timeout()

    def on_screen(self) -> bool:
        """Whether this page is still what the panel shows, for a form opened from it."""
        return not self._is_superseded()

    async def _say_moved_on(self, interaction: discord.Interaction) -> None:
        if interaction.response.is_done():
            await interaction.followup.send(view=notice_card(STALE_PANEL_MESSAGE), ephemeral=True)
        else:
            await interaction.response.send_message(
                view=notice_card(STALE_PANEL_MESSAGE), ephemeral=True
            )

    async def show_roster(self, interaction: discord.Interaction, *, is_admin: bool) -> None:
        """Load the panel's first page again, for the authority this press settled."""
        from daimon.adapters.discord.agent_setup.roster_view import RosterView

        await interaction.response.defer()
        try:
            fresh = await load_roster_state(
                self.runtime,
                interaction,
                tenant_id=derive_tenant_uuid(
                    platform="discord", workspace_id=str(self.state.guild_id)
                ),
                is_admin=is_admin,
            )
        except (DaimonError, anthropic.APIError, discord.HTTPException, SQLAlchemyError) as error:
            await self.say_not_loaded(interaction, error)
            return
        if not self._is_superseded():
            self.state.take_roster(fresh)
        await self.swap_to(
            interaction,
            RosterView(self.state, runtime=self.runtime, allowed_user_id=self.allowed_user_id),
        )

    async def swap_to(self, interaction: discord.Interaction, view: PanelViewBase) -> None:
        """Replace what the panel's one message shows with ``view``.

        ``interaction.response.edit_message`` is the path for a click that has
        not been acknowledged yet; a callback that had to defer first (because
        it reads MA or the database before it knows what to render) has already
        spent the response, and ``edit_original_response`` reaches the same
        message afterwards. Every screen, the GitHub ones too, is a card, so
        the swap is always an edit of the same message (`card_edit`).
        """
        if view.state is not self.state:
            raise ValueError("A panel page must keep its panel state")
        if self._is_superseded():
            await self._say_moved_on(interaction)
            return
        edit = card_edit(view.bind_render_interaction(interaction, panel=self.state))
        if interaction.response.is_done():
            await interaction.edit_original_response(
                **edit, allowed_mentions=discord.AllowedMentions.none()
            )
            return
        await interaction.response.edit_message(
            **edit, allowed_mentions=discord.AllowedMentions.none()
        )

    async def say_not_loaded(self, interaction: discord.Interaction, error: Exception) -> None:
        """Answer a deferred click whose next page could not be read; this page stays."""
        request_id = generate_request_id()
        log.exception(
            "agent_setup.page.failed",
            page=type(self).__name__,
            request_id=request_id,
            causes=backend_refusal_causes(error),
        )
        await interaction.followup.send(
            view=notice_card(render_error(error, request_id=request_id)), ephemeral=True
        )

    async def _on_done(self, interaction: discord.Interaction) -> None:
        """Take the panel off screen and stop this view's timer."""
        try:
            await interaction.response.defer()
            with contextlib.suppress(discord.NotFound):  # the person took it away themselves
                await interaction.delete_original_response()
        except BaseException:
            await self._stay_open()
            raise
        self.stop()

    def done_button(self) -> discord.ui.Button[Self]:
        """The Done button, identical on every screen."""
        button: discord.ui.Button[Self] = discord.ui.Button(
            label="Done", style=discord.ButtonStyle.secondary
        )
        self._done_id = button.custom_id
        button.callback = self._on_done  # type: ignore[method-assign]  # per-instance callback; the class defines no button decorator
        return button

    def page_row[T](
        self,
        page: Page[T],
        *,
        on_previous: Callable[[discord.Interaction], Awaitable[None]],
        on_next: Callable[[discord.Interaction], Awaitable[None]],
    ) -> discord.ui.ActionRow[Self] | None:
        """The pager, or None when everything already fits on one page.

        Returning None rather than a row of two disabled buttons keeps three
        components out of a view that has no use for them.
        """
        if page.page_count <= 1:
            return None
        row: discord.ui.ActionRow[Self] = discord.ui.ActionRow()
        previous: discord.ui.Button[Self] = discord.ui.Button(
            label="◀ Previous",
            style=discord.ButtonStyle.secondary,
            disabled=not page.has_previous,
        )
        previous.callback = on_previous  # type: ignore[method-assign]  # per-instance callback
        following: discord.ui.Button[Self] = discord.ui.Button(
            label="Next ▶",
            style=discord.ButtonStyle.secondary,
            disabled=not page.has_next,
        )
        following.callback = on_next  # type: ignore[method-assign]  # per-instance callback
        row.add_item(previous)
        row.add_item(following)
        return row


class SetupModal(discord.ui.Modal):
    """A form of the set-up panel, opened from `page`, whose own check its submit asks: it
    writes nothing once the page would not act. It lives as long as the panel, and a refused
    one is over."""

    def __init__(self, page: PanelViewBase, *, title: str = discord.utils.MISSING) -> None:
        super().__init__(title=title, timeout=PANEL_TIMEOUT_SECONDS)
        self.page = page

    async def interaction_check(self, interaction: discord.Interaction[Any]) -> bool:
        allowed = await self.page.interaction_check(interaction)
        if not allowed:
            self.stop()
        return allowed
