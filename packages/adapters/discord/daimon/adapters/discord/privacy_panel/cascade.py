"""CascadePreviewView + build_cascade_preview_container — confirm/cancel.

Confirm → opens DeleteConfirmModal. Cancel → re-renders the main panel.
"""

from __future__ import annotations

from daimon.adapters.discord import layout
from daimon.adapters.discord.privacy_panel.modal import DeleteConfirmModal
from daimon.adapters.discord.privacy_panel.state import PrivacyPanel, PurgePreview
from daimon.adapters.discord.privacy_panel.view import PrivacyCard
from daimon.core.privacy import DELETE_PAUSED, cascade_lines, delete_scope_lines

import discord


def build_cascade_preview_container(
    preview: PurgePreview,
    *,
    bot_display_name: str = "daimon",
    providers: tuple[str, ...] = (),
    scope: tuple[str, ...] | None = None,
    servers: str = "",
) -> discord.ui.Container[discord.ui.LayoutView]:
    """V2 container for the cascade delete preview; its header says it is irreversible.

    Opens on `servers` (`servers_line`), then what Delete removes and leaves
    (`delete_scope_lines`).

    Pure: no I/O, no ActionRows. The view shell appends hairline + ActionRow.
    """
    will_happen_rows = [f"-# {line}" for line in cascade_lines(preview, "discord")]

    def amount(count: int, singular: str) -> str:
        return f"**{count}** {singular if count == 1 else singular + 's'}"

    shared_conversations = preview.retained_shared_conversations.count
    shared_rows = (
        [
            f"-# Your messages in {amount(shared_conversations, 'shared conversation')}"
            " stay for the people still using them."
        ]
        if shared_conversations > 0
        else []
    )

    body_rows: list[str] = [
        "⚡ **What will happen**",
        "",
        *(will_happen_rows if will_happen_rows else ["-# _Nothing to delete._"]),
        "",
        "📋 **What is intentionally kept elsewhere**",
        "",
        "-# Usage records are retained for service integrity and cannot be erased on request.",
        *shared_rows,
        "-# Uploaded skill files stay in Managed Agents; shared agents may keep using them.",
        "-# The GitHub-side OAuth authorization stays on your GitHub account"
        " — revoke it at github.com/settings/applications.",
        "",
        "-# you'll type your username to confirm on the next step",
    ]
    if scope is None:
        scope = delete_scope_lines(bot_display_name, providers)
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        layout.header(
            "🗑 Confirm delete",
            subtext="**irreversible** — re-onboarding starts from scratch",
        ),
        discord.ui.TextDisplay("\n\n".join(filter(None, (servers, *scope)))),
        layout.hairline(),
        discord.ui.TextDisplay("\n".join(body_rows)),
    )
    return container


def servers_line(panel: PrivacyPanel) -> str:
    """Which servers' data goes, for a panel opened in a direct message; else empty."""
    where = panel.chosen.where(bold=True)
    if not where:
        return ""
    line = f"Your data in {where} will be deleted."
    if len(panel.chosen.servers) > 1:
        line += " These servers share one account."
    if len(panel.accounts) > 1:
        line += " Your data in other servers stays."
    return line


class CascadePreviewView(PrivacyCard):
    def __init__(
        self, panel: PrivacyPanel, *, preview: PurgePreview, scope: tuple[str, ...]
    ) -> None:
        super().__init__(panel)
        # Programmatic buttons — decorator pattern does not work on LayoutView subclasses
        confirm_btn: discord.ui.Button[CascadePreviewView] = discord.ui.Button(
            label="🗑 I understand — confirm",
            style=discord.ButtonStyle.danger,
        )
        confirm_btn.callback = self._on_confirm  # type: ignore[method-assign]

        cancel_btn: discord.ui.Button[CascadePreviewView] = discord.ui.Button(
            label="◀ Cancel",
            style=discord.ButtonStyle.secondary,
        )
        cancel_btn.callback = self._on_cancel  # type: ignore[method-assign]

        action_row: discord.ui.ActionRow[CascadePreviewView] = discord.ui.ActionRow(
            confirm_btn, cancel_btn
        )
        container = build_cascade_preview_container(
            preview,
            bot_display_name=panel.bot_name,
            providers=panel.providers,
            scope=scope,
            servers=servers_line(panel),
        )
        container.add_item(layout.hairline())
        container.add_item(action_row)
        self.add_item(container)

    async def _on_confirm(self, interaction: discord.Interaction) -> None:
        if not self.panel.runtime.settings.privacy.delete_enabled:
            await self.tell(interaction, DELETE_PAUSED)
            return
        await interaction.response.send_modal(DeleteConfirmModal(self.panel, card=self))
        self.form_opened()

    async def _on_cancel(self, interaction: discord.Interaction) -> None:
        # Lazy import to avoid circular: cascade.py <-> panel.py
        from daimon.adapters.discord.privacy_panel.panel import PrivacyPanelView

        await self.turn_into(interaction, PrivacyPanelView(self.panel))
