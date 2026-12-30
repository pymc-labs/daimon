"""PrivacyPanelView and ExportView: who stores what, a summary of it, and Delete.

Main panel: no accent. Two lines on who stores what; the detail is the policy's. In a direct
message its title names the server, and a dropdown changes to another one.
Clicking Delete… turns the message into the CascadePreviewView.
"""

from __future__ import annotations

from collections.abc import Callable, Coroutine, Sequence
from functools import partial
from typing import Any

from daimon.adapters.discord import layout
from daimon.adapters.discord.card import card_rows
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.privacy_panel import read
from daimon.adapters.discord.privacy_panel.state import HeldAccount, PrivacyPanel
from daimon.adapters.discord.privacy_panel.view import PrivacyCard
from daimon.core.privacy import (
    DELETE_PAUSED,
    PRIVACY_TITLE,
    RECEIVER_PREVIEW_FAILED,
    PrivacyReadFailed,
    PurgePreview,
    deletion_scope,
    held_lines,
    legal_links,
    privacy_lines,
    privacy_read,
)

import discord

_ROWS = 25
"""How many rows Discord fits in one dropdown."""
_LABEL_CHARS = 100


def build_privacy_main_container(
    *,
    bot_display_name: str = "daimon",
    providers: tuple[str, ...] = (),
    monitored: bool = False,
    where: str = "",
) -> discord.ui.Container[discord.ui.LayoutView]:
    """Main panel V2 container — no accent: the title and who stores what.

    The detail categories live in the policy behind the Policy button. Pure:
    no I/O, no ActionRows. The view shell appends hairline + ActionRow.
    """
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        layout.header(f"{PRIVACY_TITLE} in {where}" if where else PRIVACY_TITLE),
        discord.ui.TextDisplay(
            "\n\n".join(privacy_lines(bot_display_name, providers, monitored=monitored))
        ),
    )
    return container


def build_export_container(
    preview: PurgePreview, *, bot_display_name: str = "daimon", where: str = ""
) -> discord.ui.Container[discord.ui.LayoutView]:
    """The summary of what is stored, as on Slack and Teams, one kind a line."""
    held = "\n".join(f"- {line}" for line in held_lines(preview, bold="**"))
    return discord.ui.Container(
        layout.header("📤 Privacy export (summary)", subtext=f"in {where}" if where else None),
        discord.ui.TextDisplay(
            f"{bot_display_name} holds:\n{held}"
            if held
            else f"{bot_display_name} holds nothing listed here."
        ),
    )


def _button(
    label: str,
    callback: Callable[[discord.Interaction], Coroutine[Any, Any, None]],
    style: discord.ButtonStyle,
) -> discord.ui.Button[Any]:
    button = discord.ui.Button[Any](label=label, style=style)
    button.callback = callback  # type: ignore[method-assign]
    return button


def _row_label(account: HeldAccount) -> str:
    names = ", ".join(account.servers)
    if len(names) <= _LABEL_CHARS:
        return names
    return f"{account.servers[0]} and {len(account.servers) - 1} more"


def _server_pickers(
    accounts: Sequence[HeldAccount], chosen: HeldAccount
) -> list[discord.ui.Select[Any]]:
    """The dropdown of servers; past 25 the rest go in more of them."""
    if len(accounts) < 2:
        return []
    return [
        discord.ui.Select[Any](
            placeholder="More servers",
            options=[
                discord.SelectOption(
                    label=_row_label(account),
                    value=str(account.account_id),
                    default=account.account_id == chosen.account_id,
                )
                for account in accounts[start : start + _ROWS]
            ],
        )
        for start in range(0, len(accounts), _ROWS)
    ]


class PrivacyPanelView(PrivacyCard):
    def __init__(self, panel: PrivacyPanel) -> None:
        super().__init__(panel)
        settings = panel.runtime.settings
        legal = legal_links(settings)
        controls: list[discord.ui.Item[Any]] = []
        for picker in _server_pickers(panel.accounts, panel.chosen):
            picker.callback = partial(self._on_pick, picker)  # type: ignore[method-assign]
            controls.append(picker)
        controls.append(discord.ui.Button(label="📄 Policy", url=legal.privacy))
        if legal.terms is not None:
            controls.append(discord.ui.Button(label="📜 Terms", url=legal.terms))
        secondary = discord.ButtonStyle.secondary
        controls.append(_button("📤 Export", self._on_export, secondary))
        if settings.privacy.delete_enabled:
            controls.append(_button("🗑 Delete…", self._on_delete, discord.ButtonStyle.danger))
        controls.append(_button("✓ Done", self._on_done, secondary))

        container = build_privacy_main_container(
            bot_display_name=panel.bot_name,
            providers=panel.providers,
            monitored=panel.monitored,
            where=panel.chosen.where(),
        )
        container.add_item(layout.hairline())
        for row in card_rows(controls):
            container.add_item(row)
        self.add_item(container)

    async def _on_pick(
        self, picker: discord.ui.Select[Any], interaction: discord.Interaction
    ) -> None:
        await interaction.response.defer()
        picked = next(a for a in self.panel.accounts if str(a.account_id) == picker.values[0])
        try:
            with privacy_read():
                panel = await read.choose_account(self.panel, picked)
        except PrivacyReadFailed as error:
            await self._say_failed(interaction, error)
            return
        await self.turn_into(interaction, PrivacyPanelView(panel))

    async def _on_export(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer()
        try:
            with privacy_read():
                preview = await read.load_purge_preview(
                    session_factory=self.panel.runtime.sessionmaker,
                    account_id=self.panel.chosen.account_id,
                )
        except PrivacyReadFailed as error:
            await self._say_failed(interaction, error)
            return
        await self.turn_into(interaction, ExportView(self.panel, preview))

    async def _on_delete(self, interaction: discord.Interaction) -> None:
        panel = self.panel
        if not panel.runtime.settings.privacy.delete_enabled:
            await self.tell(interaction, DELETE_PAUSED)
            return
        # Lazy import to avoid circular: panel.py <-> cascade.py
        from daimon.adapters.discord.privacy_panel.cascade import CascadePreviewView

        await interaction.response.defer()
        try:
            with privacy_read():
                preview = await read.load_purge_preview(
                    session_factory=panel.runtime.sessionmaker,
                    account_id=panel.chosen.account_id,
                )
            with privacy_read(RECEIVER_PREVIEW_FAILED):
                scope = await deletion_scope(
                    panel.runtime.sessionmaker,
                    account_id=panel.chosen.account_id,
                    doors=panel.runtime.settings.mcp_identity.doors,
                    display_name=panel.bot_name,
                    providers=panel.providers,
                )
        except PrivacyReadFailed as error:
            await self._say_failed(interaction, error)
            return
        await self.turn_into(interaction, CascadePreviewView(panel, preview=preview, scope=scope))

    async def _on_done(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer()
        await interaction.delete_original_response()
        self.stop()

    async def _say_failed(self, interaction: discord.Interaction, error: PrivacyReadFailed) -> None:
        await self.tell(interaction, render_error(error, request_id=generate_request_id()))


class ExportView(PrivacyCard):
    """What is stored, in the panel's place, with a way back to it."""

    def __init__(self, panel: PrivacyPanel, preview: PurgePreview) -> None:
        super().__init__(panel)
        container = build_export_container(
            preview, bot_display_name=panel.bot_name, where=panel.chosen.where()
        )
        container.add_item(layout.hairline())
        back = _button("◀ Back", self._on_back, discord.ButtonStyle.secondary)
        container.add_item(discord.ui.ActionRow(back))
        self.add_item(container)

    async def _on_back(self, interaction: discord.Interaction) -> None:
        await self.turn_into(interaction, PrivacyPanelView(self.panel))
