"""Private coding-tool setup from current, independently authorized results."""

from __future__ import annotations

import asyncio
import unicodedata
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import Final, Literal
from urllib.parse import urlsplit

from daimon.adapters.discord.agent_setup.expiry import ExpiringView
from daimon.adapters.discord.agent_setup.mcp_access import CODING_TOOLS_REFUSAL
from daimon.adapters.discord.agent_setup.navigation import (
    INVOKER_ONLY_MESSAGE,
    PANEL_TIMEOUT_SECONDS,
    STALE_PANEL_MESSAGE,
)
from daimon.adapters.discord.card import notice_card
from daimon.core.company_data import CompanyConnection, company_instructions, company_listing
from daimon.core.door_registration import personal_root

import discord

Action = Literal["choice", "chat", "instructions", "refuse", "failed"]

_CHOICE: Final = (
    "**What do you want to do?**\n\n"
    "**Chat with the agent**\n"
    "Connect this agent to your coding tool.\n\n"
    "**Search company data**\n"
    "Search as yourself, using only the data your company lets you see."
)
_BUSY: Final = "This request is already in progress."
_PARTIAL: Final = "Some connections couldn’t be checked. Try again later."
_LIMIT: Final = 1900


@dataclass(frozen=True, slots=True)
class SearchResult:
    connections: tuple[CompanyConnection, ...] = ()
    incomplete: bool = False


SearchLookup = Callable[[int, int], Awaitable[SearchResult]]
ChatAction = Callable[[discord.Interaction], Awaitable[None]]
Current = Callable[[], bool]


def current_action(*, chat: bool, search: SearchResult) -> Action:
    available = any(item.reads for item in search.connections)
    if chat:
        return "choice" if available else "chat"
    if available:
        return "instructions"
    return "failed" if search.incomplete else "refuse"


def show_access_button(*, chat: bool, search: SearchResult) -> bool:
    return current_action(chat=chat, search=search) in ("choice", "chat", "instructions")


def _failed() -> str:
    return company_listing((), incomplete=True)


def _literal(value: str, *, address: bool = False, tool: bool = False) -> bool:
    return (
        bool(value)
        and value == value.strip()
        and value.isprintable()
        and "`" not in value
        and not any(unicodedata.category(char) == "Cf" for char in value)
        and (address or ("://" not in value and "](" not in value))
        and (not tool or "," not in value)
    )


def _display_connection(item: CompanyConnection, *, guild_id: int) -> CompanyConnection:
    if (
        item.workspace_id != str(guild_id)
        or not _literal(item.platform)
        or not _literal(item.workspace_id)
        or not _literal(item.server)
        or not all(_literal(tool, tool=True) for tool in item.reads)
    ):
        raise ValueError("invalid setup connection")

    address = item.address
    if not _literal(address, address=True) or personal_root(address) != address:
        raise ValueError("invalid setup address")

    suffix = f"/discord/mcp-identity/{item.workspace_id}/{item.server}"
    expected = "/personal" + suffix if item.entrance == "key" else suffix
    if not urlsplit(address).path.endswith(expected):
        raise ValueError("invalid setup address")

    if _literal(item.workspace_name):
        return item
    return replace(item, workspace_name="")


def _units(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def instruction_messages(result: SearchResult, *, guild_id: int) -> tuple[str, ...]:
    try:
        company_listing(result.connections, incomplete=result.incomplete)
        visible = tuple(
            _display_connection(item, guild_id=guild_id)
            for item in result.connections
            if item.reads
        )
        if not visible:
            return (company_listing((), incomplete=result.incomplete),)

        blocks = company_listing(visible, incomplete=False).split("\n\n")
        parts = company_instructions(visible).split("\n\n")
        if parts[1 : 1 + len(blocks)] != blocks:
            return (_failed(),)

        parts[1 : 1 + len(blocks)] = [f"```\n{block}\n```" for block in blocks]
        if result.incomplete:
            parts.append(_PARTIAL)

        if any(_units(part) > _LIMIT for part in parts):
            return (_failed(),)

        messages: list[str] = []
        current = ""
        for part in parts:
            candidate = f"{current}\n\n{part}" if current else part
            if _units(candidate) > _LIMIT:
                messages.append(current)
                current = part
            else:
                current = candidate
        if current:
            messages.append(current)
        return tuple(messages)
    except ValueError:
        return (_failed(),)


async def _reply(interaction: discord.Interaction, text: str) -> None:
    if interaction.response.is_done():
        await interaction.followup.send(
            content=text,
            ephemeral=True,
            allowed_mentions=discord.AllowedMentions.none(),
        )
        return
    await interaction.response.send_message(
        content=text,
        ephemeral=True,
        allowed_mentions=discord.AllowedMentions.none(),
    )


async def _notice(interaction: discord.Interaction, text: str) -> None:
    if interaction.response.is_done():
        await interaction.followup.send(
            view=notice_card(text),
            ephemeral=True,
            allowed_mentions=discord.AllowedMentions.none(),
        )
        return
    await interaction.response.send_message(
        view=notice_card(text),
        ephemeral=True,
        allowed_mentions=discord.AllowedMentions.none(),
    )


async def _check(
    interaction: discord.Interaction,
    *,
    allowed_user_id: int,
    guild_id: int,
    current: Current,
) -> bool:
    if interaction.user.id != allowed_user_id:
        await _notice(interaction, INVOKER_ONLY_MESSAGE)
        return False
    if interaction.guild_id != guild_id or not current():
        await _notice(interaction, STALE_PANEL_MESSAGE)
        return False
    if interaction.response.is_done():
        await _reply(interaction, _failed())
        return False
    return True


@dataclass(frozen=True, slots=True)
class Entry:
    allowed_user_id: int
    guild_id: int
    current: Current


class SetupEntries:
    def __init__(
        self,
        *,
        allowed_user_id: int,
        guild_id: int,
        parent_current: Current,
    ) -> None:
        self._allowed_user_id = allowed_user_id
        self._guild_id = guild_id
        self._parent_current = parent_current
        self._latest = 0

    async def begin(self, interaction: discord.Interaction) -> Entry | None:
        if not await _check(
            interaction,
            allowed_user_id=self._allowed_user_id,
            guild_id=self._guild_id,
            current=self._parent_current,
        ):
            return None

        self._latest += 1
        ticket = self._latest

        def current() -> bool:
            return ticket == self._latest and self._parent_current()

        return Entry(
            allowed_user_id=self._allowed_user_id,
            guild_id=self._guild_id,
            current=current,
        )


async def _instructions(
    interaction: discord.Interaction,
    result: SearchResult,
    *,
    guild_id: int,
    current: Current,
    deferred: bool,
) -> None:
    messages = instruction_messages(result, guild_id=guild_id)
    for index, message in enumerate(messages):
        if not current():
            await _notice(interaction, STALE_PANEL_MESSAGE)
            return
        if index == 0 and not deferred:
            await _reply(interaction, message)
        else:
            await interaction.followup.send(
                content=message,
                ephemeral=True,
                allowed_mentions=discord.AllowedMentions.none(),
            )


class CompanySetupChoice(ExpiringView, discord.ui.View):
    def __init__(
        self,
        *,
        entry: Entry,
        chat_action: ChatAction,
        search_lookup: SearchLookup,
    ) -> None:
        super().__init__(timeout=PANEL_TIMEOUT_SECONDS)
        self._entry = entry
        self._chat_action = chat_action
        self._search_lookup = search_lookup
        self._busy = False
        self._expired = False

    def _current(self) -> bool:
        return (
            not self._expired
            and not self.is_finished()
            and not self._is_superseded()
            and self._entry.current()
        )

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if not await _check(
            interaction,
            allowed_user_id=self._entry.allowed_user_id,
            guild_id=self._entry.guild_id,
            current=self._current,
        ):
            return False
        if self._busy:
            await _reply(interaction, _BUSY)
            return False
        return True

    async def _begin(self, interaction: discord.Interaction) -> bool:
        if not await self.interaction_check(interaction):
            return False
        self._busy = True
        return True

    @discord.ui.button(label="Chat with the agent", style=discord.ButtonStyle.secondary)
    async def chat(
        self,
        interaction: discord.Interaction,
        button: discord.ui.Button[CompanySetupChoice],
    ) -> None:
        if not await self._begin(interaction):
            return
        try:
            await self._chat_action(interaction)
        finally:
            self._busy = False

    @discord.ui.button(label="Search company data", style=discord.ButtonStyle.secondary)
    async def search(
        self,
        interaction: discord.Interaction,
        button: discord.ui.Button[CompanySetupChoice],
    ) -> None:
        if not await self._begin(interaction):
            return
        try:
            await interaction.response.defer(ephemeral=True, thinking=True)
            if not self._current():
                await _notice(interaction, STALE_PANEL_MESSAGE)
                return

            try:
                result = await self._search_lookup(interaction.user.id, self._entry.guild_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                result = SearchResult(incomplete=True)

            if not self._current():
                await _notice(interaction, STALE_PANEL_MESSAGE)
                return

            await _instructions(
                interaction,
                result,
                guild_id=self._entry.guild_id,
                current=self._current,
                deferred=True,
            )
        finally:
            self._busy = False

    async def on_timeout(self) -> None:
        if self._expired:
            return
        self._expired = True
        self.stop()
        await super().on_timeout()


async def present_company_setup(
    interaction: discord.Interaction,
    *,
    entry: Entry,
    chat: bool,
    search: SearchResult,
    chat_action: ChatAction,
    search_lookup: SearchLookup,
) -> None:
    if not await _check(
        interaction,
        allowed_user_id=entry.allowed_user_id,
        guild_id=entry.guild_id,
        current=entry.current,
    ):
        return

    action = current_action(chat=chat, search=search)

    if action == "chat":
        await chat_action(interaction)
        return

    if action == "choice":
        view = CompanySetupChoice(
            entry=entry,
            chat_action=chat_action,
            search_lookup=search_lookup,
        )
        await interaction.response.send_message(
            content=_CHOICE,
            view=view.bind_render_interaction(interaction, panel=None),
            ephemeral=True,
            allowed_mentions=discord.AllowedMentions.none(),
        )
        return

    if action == "instructions":
        await _instructions(
            interaction,
            search,
            guild_id=entry.guild_id,
            current=entry.current,
            deferred=False,
        )
        return

    if action == "failed":
        await _reply(interaction, _failed())
        return

    await _reply(interaction, CODING_TOOLS_REFUSAL)
