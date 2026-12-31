"""Local factories for privacy_panel tests.

Inline construction, no shared mutable state. Mirrors billing_panel/conftest.py.
"""

# pyright: reportUnusedFunction=false
# Test factories are imported by sibling test modules; pyright can't see that
# from the conftest in isolation.

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
from anthropic import AsyncAnthropic
from daimon.adapters.discord.privacy_panel.state import (
    HeldAccount,
    PrivacyPanel,
    PurgePreview,
    PurgePreviewRow,
)
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_tenant_uuid
from discord.ext import commands
from pydantic import HttpUrl


def _make_preview(**overrides: Any) -> PurgePreview:
    """Build a PurgePreview with sensible defaults; override any field via kwargs."""
    base: dict[str, Any] = {
        "linked_principals": PurgePreviewRow(count=1, example="Discord:1234567890"),
        "principal_links": PurgePreviewRow(count=0, example=None),
        "routines": PurgePreviewRow(count=0, example=None),
        "user_configs": PurgePreviewRow(count=0, example=None),
        "account": PurgePreviewRow(count=1, example=None),
        "user_skills": PurgePreviewRow(count=0, example=None),
        "github_user_links": PurgePreviewRow(count=0, example=None),
        "mcp_tokens": PurgePreviewRow(count=0, example=None),
        "slack_user_tokens": PurgePreviewRow(count=0, example=None),
        "slack_turn_contexts": PurgePreviewRow(count=0, example=None),
        "credential_requests": PurgePreviewRow(count=0, example=None),
        "wizard_sessions": PurgePreviewRow(count=0, example=None),
        "message_feedback": PurgePreviewRow(count=0, example=None),
        "support_escalations": PurgePreviewRow(count=0, example=None),
    }
    base.update(overrides)
    return PurgePreview(**base)


GUILD_ID = 101
USER_ID = 202
TENANT_ID = derive_tenant_uuid(platform="discord", workspace_id=str(GUILD_ID))
ACCOUNT_ID = uuid.UUID(int=301)


def _make_runtime(
    *,
    privacy_policy_url: str = "https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md",
    terms_url: str | None = None,
) -> DiscordRuntime:
    """Return a MagicMock spec'd against DiscordRuntime for view construction.

    `DiscordRuntime` is a frozen dataclass with `sessionmaker` and `anthropic`
    fields; spec-MagicMock only auto-mocks methods, so both must be assigned
    explicitly for the modal's `purge_account(sm=..., anthropic=...)` call.
    The runtime no longer carries a tenant_id — the privacy modal
    resolves tenant per-interaction. `settings.privacy_policy_url` is set
    explicitly (rather than left auto-mocked) so panel.py's
    `str(runtime.settings.privacy_policy_url)` renders a real URL.
    """
    runtime = MagicMock(spec=DiscordRuntime)
    runtime.sessionmaker = MagicMock(name="sessionmaker")
    runtime.anthropic = MagicMock(spec=AsyncAnthropic, name="anthropic")
    runtime.turn_deps = MagicMock(name="turn_deps", legacy_anthropic=None, openai_project=None)
    runtime.settings = MagicMock(name="settings")
    runtime.settings.mcp_identity.doors = ()
    runtime.settings.privacy_policy_url = HttpUrl(privacy_policy_url)
    runtime.settings.terms_url = None if terms_url is None else HttpUrl(terms_url)
    return runtime


def _find_button(
    view: discord.ui.View | discord.ui.LayoutView, label: str
) -> discord.ui.Button[Any]:
    # walk_children() recurses into Container/ActionRow nesting (V2 views nest controls).
    for child in view.walk_children():
        if isinstance(child, discord.ui.Button) and child.label == label:
            return child
    raise AssertionError(f"No button labeled {label!r} found in view {type(view).__name__}")


def _make_panel(
    *, account_id: uuid.UUID = ACCOUNT_ID, tenant_id: uuid.UUID = TENANT_ID, **fields: Any
) -> PrivacyPanel:
    """An open panel in the test server; override any field via kwargs."""
    base: dict[str, Any] = {
        "runtime": _make_runtime(),
        "user_id": USER_ID,
        "user_name": "example-user",
        "guild_id": GUILD_ID,
        "chosen": HeldAccount(account_id, tenant_id),
    }
    base.update(fields)
    return PrivacyPanel(**base)


def _make_press(
    card: discord.ui.LayoutView | None = None,
    *,
    user_id: int = USER_ID,
    guild_id: int | None = GUILD_ID,
    client: Any = None,
) -> MagicMock:
    """A press on the private message showing `card`, as discord.py reads it back."""
    it = MagicMock(spec=discord.Interaction, guild_id=guild_id, channel_id=555)
    it.client = client or MagicMock(spec=commands.Bot)
    it.user = MagicMock(spec=discord.User)
    it.user.id = user_id
    it.user.name = "example-user"
    answers = {
        name: AsyncMock() for name in ("defer", "send_message", "edit_message", "send_modal")
    }
    it.response = MagicMock(**answers)
    it.response.is_done = lambda: any(answer.await_count for answer in answers.values())
    it.followup = MagicMock(send=AsyncMock())
    it.edit_original_response = AsyncMock()
    it.delete_original_response = AsyncMock()
    it.message = card and _posted(card)
    it.original_response = AsyncMock(
        side_effect=lambda: _posted(drawn[-1]) if (drawn := _draws(it)) else it.message
    )
    return it


def _posted(card: discord.ui.LayoutView) -> discord.Message:
    """The private message that shows `card`."""
    data: Any = {
        "id": "888",
        "channel_id": "555",
        "type": 0,
        "content": "",
        "flags": 1 << 15 | 1 << 6,
        "components": card.to_components(),
        "author": {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None},
        "attachments": [],
        "embeds": [],
        "mentions": [],
        "mention_roles": [],
        "mention_everyone": False,
        "pinned": False,
        "tts": False,
        "timestamp": "2026-12-29T15:00:00+00:00",
        "edited_timestamp": None,
    }
    return discord.Message(state=MagicMock(), channel=MagicMock(spec=discord.DMChannel), data=data)


def _draws(interaction: MagicMock) -> list[Any]:
    """What the press drew in its message, in order."""
    return [
        call.kwargs["view"]
        for call in interaction.mock_calls
        if call[0] in ("response.edit_message", "edit_original_response")
    ]


def _text(view: discord.ui.LayoutView) -> str:
    return "\n".join(component_text(view.to_components()))


def _buttons(view: discord.ui.LayoutView) -> list[str | None]:
    return [item.label for item in view.walk_children() if isinstance(item, discord.ui.Button)]


def _assert_said(interaction: MagicMock, card: discord.ui.LayoutView, text: str) -> None:
    """The message ends as the pressed `card`, whose buttons go on answering, with `text`
    under it; nothing was sent."""
    pressed = discord.ui.LayoutView.from_message(interaction.message)
    shown = _draws(interaction)[-1]
    assert _text(shown) == f"{_text(pressed)}\n{text}"
    assert shown is card and not card.is_finished()
    assert _buttons(shown) == _buttons(pressed)
    interaction.response.send_message.assert_not_awaited()
    interaction.followup.send.assert_not_awaited()
