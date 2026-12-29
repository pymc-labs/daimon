"""The controls of a private chat: the first server pick, and who answers from then on."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Self, cast

import structlog
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.card import CardView, card_rows, notice_card

import discord
from discord.ext import commands

SelectServer = Callable[[discord.Interaction, str], Awaitable[None]]
PAGE = 25
"""How many rows Discord fits in one dropdown."""
PANEL_SECONDS = 300
EXPIRED_TEXT = "This selector expired. Send a new message."
_CONTROL_FAILED = "Something went wrong.\n\nPress Change to try again."
_PANEL_EXPIRED = "This list expired.\n\nPress Change to open it again."


def _log_control_failure(interaction: discord.Interaction, error: Exception) -> None:
    structlog.get_logger(__name__).warning(
        "discord.dm.control_failed",
        user_id=str(interaction.user.id),
        route_key=str(interaction.channel_id),
        reason="control_unavailable",
        error_type=type(error).__name__,
    )


def _page_buttons(view: ServerSelector | AgentPanel, rows: int) -> list[discord.ui.Button[Any]]:
    """Previous and Next, when one dropdown cannot hold every row."""
    if rows <= PAGE:
        return []

    def turn(label: str, by: int, *, disabled: bool) -> discord.ui.Button[Any]:
        button = discord.ui.Button[Any](label=label, disabled=disabled)

        async def pressed(interaction: discord.Interaction) -> None:
            view.page += by
            view.render()
            await interaction.response.edit_message(view=view)

        button.callback = pressed
        return button

    return [
        turn("Previous", -1, disabled=view.page == 0),
        turn("Next", 1, disabled=(view.page + 1) * PAGE >= rows),
    ]


class ServerSelector(discord.ui.View):
    """The first pick of a private chat: a server, or an agent where one offers several."""

    def __init__(
        self,
        *,
        user_id: int,
        route_id: int,
        servers: Sequence[tuple[str, str]],
        choose: SelectServer,
        expire: Callable[[], None],
        placeholder: str = "Choose a server",
    ) -> None:
        super().__init__(timeout=300)
        self.placeholder = placeholder
        self.user_id = user_id
        self.route_id = route_id
        self.servers = list(servers)
        self.choose = choose
        self.expire = expire
        # Discord refreshes View.timeout on interaction; retained text has an
        # absolute lifetime even when someone pages through the selector.
        self._expiry = asyncio.get_running_loop().call_later(300, self._expire)
        self.message: discord.Message | None = None
        self.page = 0
        self.render()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.user_id or interaction.channel_id != self.route_id:
            await interaction.response.send_message(
                "This selector belongs to another conversation.", ephemeral=True
            )
            return False
        return True

    async def on_error(
        self,
        interaction: discord.Interaction,
        error: Exception,
        item: discord.ui.Item[discord.ui.View],
    ) -> None:
        _log_control_failure(interaction, error)

    def complete(self) -> None:
        """Retire an accepted selector immediately, before admission or model execution."""
        self._expiry.cancel()
        self.stop()

    def _expire(self) -> None:
        self.expire()
        self.stop()
        asyncio.create_task(self.on_timeout())

    async def on_timeout(self) -> None:
        self._expiry.cancel()
        self.expire()
        if self.message is not None:
            with suppress(discord.HTTPException):
                await self.message.edit(content=EXPIRED_TEXT, view=None)

    def render(self) -> None:
        self.clear_items()
        selector = discord.ui.Select[ServerSelector](
            placeholder=self.placeholder,
            options=[
                discord.SelectOption(label=name[:100], value=tenant)
                for tenant, name in self.servers[self.page * PAGE : (self.page + 1) * PAGE]
            ],
        )

        async def selected(interaction: discord.Interaction) -> None:
            await self.choose(interaction, selector.values[0])

        selector.callback = selected
        self.add_item(selector)
        for button in _page_buttons(self, len(self.servers)):
            self.add_item(button)


def identity_card(agent: str, server: str, *, source_url: str | None = None) -> CardView:
    """Who answers this private chat, with Change beside it."""
    text = (
        f"You're talking to **{discord.utils.escape_markdown(agent)}** "
        f"in **{discord.utils.escape_markdown(server)}**"
    )
    if source_url is not None:
        text += f"\n-# Continuing from {source_url}"
    return change_card(text)


def change_card(text: str) -> CardView:
    """`text`, with Change beside it."""
    change: discord.ui.Item[Any] = ChangeButton()
    view = CardView(timeout=None)
    view.add_item(
        discord.ui.Container[Any](
            discord.ui.Section[Any](discord.ui.TextDisplay[Any](text), accessory=change)
        )
    )
    return view


class ChangeButton(discord.ui.DynamicItem[discord.ui.Button[Any]], template=r"dmc:change"):
    """Persistent: it names no conversation, so it acts on the current one, however old the
    card. Registered in `setup_hook`."""

    def __init__(self) -> None:
        super().__init__(
            discord.ui.Button(
                label="Change", style=discord.ButtonStyle.secondary, custom_id="dmc:change"
            )
        )

    @classmethod
    async def from_custom_id(  # type: ignore[override]  # discord.py's ClientT is a free TypeVar; this adapter only ever runs DaimonBot
        cls,
        interaction: discord.Interaction[commands.Bot],
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls()

    async def callback(  # type: ignore[override]  # see from_custom_id
        self, interaction: discord.Interaction[commands.Bot]
    ) -> None:
        # Imported here: the cog imports this module.
        from daimon.adapters.discord.commands.direct_messages import DirectMessageCog

        try:
            await interaction.response.defer(ephemeral=True, thinking=True)
            cog = cast(DaimonBot, interaction.client).get_cog("DirectMessageCog")
            assert isinstance(cog, DirectMessageCog), "setup_hook adds the DM commands"
            await cog.open_panel(interaction)
        except Exception as error:
            _log_control_failure(interaction, error)
            with suppress(discord.HTTPException):
                await interaction.edit_original_response(view=notice_card(_CONTROL_FAILED))


@dataclass(frozen=True)
class AgentRow:
    """One agent the person may switch to."""

    tenant_id: uuid.UUID
    agent: str
    """Its config name; `label` is what the person reads."""
    label: str
    is_default: bool
    is_current: bool


class AgentPanel(CardView):
    """What Change opens, for the presser alone: every agent they may talk to, and a restart.

    `restart` says whether it took the panel's place."""

    def __init__(
        self,
        rows: Sequence[AgentRow],
        *,
        opened: discord.Interaction,
        pick: Callable[[discord.Interaction, AgentRow], Awaitable[None]],
        restart: Callable[[discord.Interaction], Awaitable[bool]],
    ) -> None:
        super().__init__(timeout=PANEL_SECONDS)
        self.rows = list(rows)
        self.page = 0
        self._opened = opened
        self._pick = pick
        self._restart = restart
        self.render()

    def render(self) -> None:
        self.clear_items()
        first = self.page * PAGE
        dropdown = discord.ui.Select[Any](
            placeholder="Choose an agent",
            options=[
                discord.SelectOption(
                    label=row.label[:100],
                    value=str(at),
                    description="Default agent" if row.is_default else None,
                    default=row.is_current,
                )
                for at, row in enumerate(self.rows[first : first + PAGE], first)
            ],
        )
        fresh = discord.ui.Button[Any](
            label="New conversation", style=discord.ButtonStyle.secondary
        )

        async def picked(interaction: discord.Interaction) -> None:
            self.stop()
            await self._pick(interaction, self.rows[int(dropdown.values[0])])

        async def restarted(interaction: discord.Interaction) -> None:
            if await self._restart(interaction):
                self.stop()

        dropdown.callback = picked
        fresh.callback = restarted
        self.add_item(
            discord.ui.Container(
                discord.ui.TextDisplay(
                    "Who do you want to talk to?\n-# Switching starts a new conversation."
                ),
                *card_rows([dropdown, *_page_buttons(self, len(self.rows))]),
                *card_rows([fresh]),
            )
        )

    async def on_timeout(self) -> None:
        with suppress(discord.HTTPException):
            await self._opened.edit_original_response(view=notice_card(_PANEL_EXPIRED))

    async def on_error(
        self, interaction: discord.Interaction, error: Exception, item: discord.ui.Item[Any]
    ) -> None:
        _log_control_failure(interaction, error)
        with suppress(discord.HTTPException):
            await interaction.edit_original_response(view=notice_card(_CONTROL_FAILED))
