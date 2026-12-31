"""Who answers a private chat: the card that says so, and the form it turns into."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Self, cast

import structlog
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.card import CardView, card_rows
from daimon.adapters.discord.model_search import search_button

import discord
from discord.ext import commands

if TYPE_CHECKING:
    from daimon.adapters.discord.commands.direct_messages import DirectMessageCog

PAGE = 25
"""How many rows Discord fits in one dropdown."""
MATCH_ROWS = 5
"""How many search matches show as rows, each with its own button."""
FORM_SECONDS = 300
_ALL_SERVERS = "all"
_CONTROL_FAILED = "Something went wrong.\n\nPress Change to try again."
_PRESS_AGAIN = "Something went wrong. Try that again."
_NONE = discord.AllowedMentions.none()


def _log_control_failure(interaction: discord.Interaction, error: Exception) -> None:
    structlog.get_logger(__name__).warning(
        "discord.dm.control_failed",
        user_id=str(interaction.user.id),
        route_key=str(interaction.channel_id),
        reason="control_unavailable",
        error_type=type(error).__name__,
    )


async def _show_failure(interaction: discord.Interaction, error: Exception) -> None:
    """Say on the pressed message that the press failed, with Change to go on from."""
    _log_control_failure(interaction, error)
    with suppress(discord.HTTPException):
        if interaction.response.is_done():
            await interaction.edit_original_response(view=change_card(_CONTROL_FAILED))
        else:
            await interaction.response.edit_message(view=change_card(_CONTROL_FAILED))


def bold(name: str) -> str:
    return f"**{discord.utils.escape_markdown(name)}**"


def named(agent: str, server: str) -> str:
    """An agent and its server, as every sentence here says them."""
    return f"{bold(agent)} in {bold(server)}"


def talking_to(agent: str, server: str) -> str:
    return f"You're talking to {named(agent, server)}"


def identity_card(agent: str, server: str, *, source_url: str | None = None) -> CardView:
    """Who answers this private chat, with Change beside it."""
    source = "" if source_url is None else f"\n-# Continuing from {source_url}"
    return change_card(talking_to(agent, server) + source)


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


def opening(message: discord.Message) -> discord.ui.LayoutView:
    """The pressed `message` while its form loads: as it was, with nothing left to press."""
    view = discord.ui.LayoutView.from_message(message, timeout=None)
    for item in view.walk_children():
        if isinstance(item, (discord.ui.Button, discord.ui.Select)):
            item.disabled = True
            if item.custom_id == "dmc:change":
                cast(discord.ui.Button[Any], item).label = "Opening…"
            elif item.custom_id == "dmp:agent":
                cast(discord.ui.Select[Any], item).placeholder = "Opening…"
    view.stop()  # sent, never listened to
    return view


async def _open_form(interaction: discord.Interaction[Any]) -> None:
    """Turn the pressed message into the agent form."""
    try:
        cog = cast(DaimonBot, interaction.client).get_cog("DirectMessageCog")
        await cast("DirectMessageCog", cog).open_form(interaction)
    except Exception as error:  # the press is answered whatever broke
        await _show_failure(interaction, error)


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
        await _open_form(interaction)


@dataclass(frozen=True)
class AgentRow:
    """One agent the person may talk to."""

    tenant_id: uuid.UUID
    agent: str
    """Its config name; `name` is what the person reads."""
    name: str
    server: str
    is_default: bool = False
    is_current: bool = False

    def matches(self, query: str) -> bool:
        text = f"{self.name} {self.server}".casefold()
        return all(word in text for word in query.casefold().split())


class AgentPicker(CardView):
    """Every agent the person may talk to, in one message, filtered by server and by name.

    `rows` come in the order they show. `leave` closes the form, and `restart` starts a new
    conversation; the first question of a chat has neither, since nobody answers yet."""

    def __init__(
        self,
        rows: Sequence[AgentRow],
        *,
        owner: tuple[int, int],
        heading: str,
        name_servers: bool,
        choose: Callable[[discord.Interaction, AgentPicker, AgentRow], Awaitable[None]],
        restart: Callable[[discord.Interaction, AgentPicker], Awaitable[None]] | None = None,
        leave: Callable[[AgentPicker], Awaitable[None]] | None = None,
    ) -> None:
        # Discord.py starts the wait over at every press.
        super().__init__(timeout=None if leave is None else FORM_SECONDS)
        self.rows = list(rows)
        self.owner = owner
        self.message: discord.PartialMessage | None = None
        self.write_lock = asyncio.Lock()
        self.settled = False
        """Set once a press decided the form; a second press that was on its way does nothing."""
        self._heading = heading
        self._name_servers = name_servers
        self._choose = choose
        self._restart = restart
        self._leave = leave
        self._server: uuid.UUID | None = None
        self._query = ""
        self.render()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.settled or (interaction.user.id, interaction.channel_id) != self.owner:
            await interaction.response.defer()
            return False
        return True

    async def on_timeout(self) -> None:
        if self._leave is not None and not self.settled:
            await self._leave(self)

    async def on_error(
        self, interaction: discord.Interaction, error: Exception, item: discord.ui.Item[Any]
    ) -> None:
        if self._leave is None and not self.settled:
            # Messages wait for the answer to a chat's first question, so it is asked again.
            _log_control_failure(interaction, error)
            self._server, self._query = None, ""
            self.render(_PRESS_AGAIN)
            with suppress(discord.HTTPException):
                await self._draw(interaction)
            return
        self.settled = True
        await _show_failure(interaction, error)

    def render(self, problem: str = "") -> None:
        self.clear_items()
        shown = [row for row in self.rows if self._server in (None, row.tenant_id)]
        listed = [row for row in shown if row.matches(self._query)]
        items: list[discord.ui.Item[Any]] = [discord.ui.TextDisplay[Any](self._heading)]
        if problem:
            items.append(discord.ui.TextDisplay[Any](problem))
        items += card_rows(self._server_dropdown())
        if self._query:
            items.append(discord.ui.TextDisplay[Any](self._result(len(listed))))
        if self._query and 0 < len(listed) <= MATCH_ROWS:
            items += [self._match(at, row) for at, row in enumerate(listed)]
        else:
            listed = listed or shown
            items += card_rows([self._agent_dropdown(listed)])
        items += card_rows(self._buttons(searchable=bool(self._query) or len(listed) > PAGE))
        self.add_item(discord.ui.Container[Any](*items))

    async def _show(self, interaction: discord.Interaction) -> None:
        self.render()
        await self._draw(interaction)

    async def _draw(self, interaction: discord.Interaction) -> None:
        """Put the form on its message: as the bot once the press can no longer change it."""
        async with self.write_lock:
            if self._leave is None and self.settled:
                await interaction.response.defer()
                return
            try:
                await interaction.response.edit_message(view=self, allowed_mentions=_NONE)
            except (discord.HTTPException, discord.InteractionResponded):
                if self.message is None:
                    raise
                await self.message.edit(view=self, allowed_mentions=_NONE)

    def _result(self, count: int) -> str:
        query = f"“{discord.utils.escape_markdown(self._query)}”"
        if not count:
            server = next((row.server for row in self.rows if row.tenant_id == self._server), None)
            where = "" if server is None else f" in {bold(server)}"
            return f"No agent{where} matches {query}."
        return f"1 agent matches {query}." if count == 1 else f"{count} agents match {query}."

    def _server_dropdown(self) -> list[discord.ui.Select[Any]]:
        """All servers, then each with its default agent; nothing when there is only one."""
        servers = dict(
            sorted(
                {row.tenant_id: row.server for row in self.rows}.items(),
                key=lambda server: server[1].casefold(),
            )
        )
        if len(servers) < 2:
            return []
        defaults = {row.tenant_id: row.name for row in self.rows if row.is_default}
        dropdown = discord.ui.Select[Any](
            custom_id="dmp:server",
            options=[
                discord.SelectOption(
                    label="All servers", value=_ALL_SERVERS, default=self._server is None
                ),
                *(
                    discord.SelectOption(
                        label=server[:100],
                        value=str(tenant_id),
                        description=f"Default agent: {defaults[tenant_id]}"[:100]
                        if tenant_id in defaults
                        else "No default agent",
                        default=self._server == tenant_id,
                    )
                    for tenant_id, server in list(servers.items())[: PAGE - 1]
                ),
            ],
        )

        async def picked(interaction: discord.Interaction) -> None:
            value = dropdown.values[0]
            self._server = None if value == _ALL_SERVERS else uuid.UUID(value)
            await self._show(interaction)

        dropdown.callback = picked
        return [dropdown]

    def _agent_dropdown(self, rows: list[AgentRow]) -> discord.ui.Select[Any]:
        count = f" ({PAGE} of {len(rows)})" if len(rows) > PAGE else ""
        dropdown = discord.ui.Select[Any](
            custom_id="dmp:agent",
            placeholder=f"Choose an agent{count}",
            options=[
                discord.SelectOption(
                    label=row.name[:100], value=str(at), description=self._about(row)[:100] or None
                )
                for at, row in enumerate(rows[:PAGE])
            ],
        )

        async def picked(interaction: discord.Interaction) -> None:
            await self._pick(interaction, rows[int(dropdown.values[0])])

        dropdown.callback = picked
        return dropdown

    def _match(self, at: int, row: AgentRow) -> discord.ui.Section[Any]:
        """One search match, with a button that chooses it at once."""
        use = discord.ui.Button[Any](
            label="Choose", style=discord.ButtonStyle.secondary, custom_id=f"dmp:use:{at}"
        )

        async def pressed(interaction: discord.Interaction) -> None:
            await self._pick(interaction, row)

        use.callback = pressed
        about = f"\n-# {discord.utils.escape_markdown(text)}" if (text := self._about(row)) else ""
        return discord.ui.Section[Any](
            discord.ui.TextDisplay[Any](f"**{discord.utils.escape_markdown(row.name)}**{about}"),
            accessory=use,
        )

    def _about(self, row: AgentRow) -> str:
        """What sets an agent apart, naming its server while those of several are listed."""
        what, joined = (
            ("Talking now", ", in")
            if row.is_current
            else ("Default agent", " in")
            if row.is_default
            else ("", "In")
        )
        several = self._name_servers and self._server is None
        return f"{what}{joined} {row.server}" if several else what

    def _buttons(self, *, searchable: bool) -> list[discord.ui.Button[Any]]:
        buttons: list[discord.ui.Button[Any]] = []

        def add(
            label: str,
            custom_id: str,
            pressed: Callable[[discord.Interaction[Any]], Awaitable[None]],
        ) -> None:
            button = discord.ui.Button[Any](
                label=label, style=discord.ButtonStyle.secondary, custom_id=custom_id
            )
            button.callback = pressed  # type: ignore[method-assign]  # per-instance callback
            buttons.append(button)

        async def search(interaction: discord.Interaction, query: str) -> None:
            if self.settled:  # the form closed while they typed
                await interaction.response.defer()
                return
            self._query = query
            await self._show(interaction)

        async def restarted(interaction: discord.Interaction) -> None:
            assert self._restart is not None, "the button shows only with a restart"
            await self._restart(interaction, self)

        async def left(interaction: discord.Interaction) -> None:
            assert self._leave is not None, "the button shows only with a way back"
            await interaction.response.defer()
            await self._leave(self)

        if searchable:
            buttons.append(
                search_button(
                    self._query,
                    search,
                    label="Search",
                    title="Search agents",
                    field="Part of a name",
                    custom_id="dmp:search",
                )
            )
        if self._query:
            add("Clear search", "dmp:clear", partial(search, query=""))
        if self._restart is not None:
            add("New conversation", "dmp:new", restarted)
        if self._leave is not None:
            add("Cancel", "dmp:cancel", left)
        return buttons

    async def _pick(self, interaction: discord.Interaction, row: AgentRow) -> None:
        self.settled = True
        await self._choose(interaction, self, row)


class LeftPicker(CardView):
    """Every control of an `AgentPicker` whose process is gone: a press opens the form afresh.

    Registered in `setup_hook`; a form that is still open answers its own presses first."""

    def __init__(self) -> None:
        super().__init__(timeout=None)
        buttons = ("search", "clear", "new", "cancel", *(f"use:{at}" for at in range(MATCH_ROWS)))
        controls: list[discord.ui.Button[Any] | discord.ui.Select[Any]] = [
            *(discord.ui.Select[Any](custom_id=f"dmp:{kind}") for kind in ("server", "agent")),
            *(discord.ui.Button[Any](custom_id=f"dmp:{kind}") for kind in buttons),
        ]
        for control in controls:
            control.callback = _open_form
        for row in card_rows(controls):
            self.add_item(row)
