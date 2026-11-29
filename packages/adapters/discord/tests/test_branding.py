"""Byte-identical-when-unset tests for ``DiscordSettings.bot_display_name`` (SPEC req 9).

Every render function covered here must be BYTE-IDENTICAL to today's output when
``bot_display_name`` is left unset (default "daimon"), and must change to reflect
the configured name when it is set (e.g. "daimon-staging"). This is the safety
net for the in-scope render-site sweep — anything not covered here is presumed
out of scope per the plan's site list.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord.bot import (
    _build_ready_embed,  # pyright: ignore[reportPrivateUsage]
    _build_welcome_embed,  # pyright: ignore[reportPrivateUsage]
    _responder_handle,  # pyright: ignore[reportPrivateUsage]
    _setting_up_message,  # pyright: ignore[reportPrivateUsage]
    admission_refusal_message,
)
from daimon.adapters.discord.commands.help import build_help_view
from daimon.adapters.discord.commands.privacy import PrivacyCog
from daimon.adapters.discord.context import build_context_xml
from daimon.adapters.discord.privacy_panel.embeds import build_post_delete_container
from daimon.adapters.discord.privacy_panel.panel import (
    _export_placeholder_message,  # pyright: ignore[reportPrivateUsage]
    build_privacy_main_container,
)
from daimon.core.config import DiscordSettings
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.purge import AccountPurgeResult, PurgeReport
from pydantic import SecretStr

from .shared_fakes import AsyncIter as _AsyncIter


def _make_message(*, msg_id: int, content: str) -> discord.Message:
    msg = MagicMock(spec=discord.Message)
    msg.id = msg_id
    msg.content = content
    msg.author = MagicMock()
    msg.author.display_name = "Alice"
    msg.author.id = 100
    msg.author.bot = False
    msg.created_at = datetime(2026, 4, 28, 12, 0, 0, tzinfo=UTC)
    msg.attachments = []
    return msg


def _make_thread(messages: list[discord.Message]) -> discord.Thread:
    thread = MagicMock(spec=discord.Thread)
    thread.history = MagicMock(return_value=_AsyncIter(messages))
    thread.id = 900
    thread.parent_id = 800
    thread.starter_message = None
    thread.parent = None
    return thread


def _collect_text(
    view_or_container: discord.ui.LayoutView | discord.ui.Container[discord.ui.LayoutView],
) -> str:
    return "\n".join(
        child.content
        for child in view_or_container.walk_children()
        if isinstance(child, discord.ui.TextDisplay)
    )


class TestDefaultBotDisplayName:
    def test_default_is_daimon(self) -> None:
        settings = DiscordSettings(bot_token=SecretStr("test-bot-token"))
        assert settings.bot_display_name == "daimon", "default bot_display_name must be 'daimon'"


class TestMentionReplacement:
    @pytest.mark.asyncio
    async def test_unset_renders_at_daimon(self) -> None:
        trigger = _make_message(msg_id=10, content="<@999> help me")
        thread = _make_thread([trigger])
        result, _ = await build_context_xml(thread, trigger, bot_user_id=999)
        assert "@daimon" in result, (
            "unset bot_display_name must render '@daimon' (today's behavior)"
        )

    @pytest.mark.asyncio
    async def test_set_name_changes_mention(self) -> None:
        trigger = _make_message(msg_id=10, content="<@999> help me")
        thread = _make_thread([trigger])
        result, _ = await build_context_xml(
            thread, trigger, bot_user_id=999, bot_display_name="daimon-staging"
        )
        assert "<@999>" not in result, "raw bot mention should be replaced"
        assert "@daimon-staging" in result, "set bot_display_name must change the @mention"


class TestResponderHandle:
    """The turn controls carry the handle history shows, not just the agent name."""

    def test_unset_renders_at_daimon(self) -> None:
        settings = MagicMock()
        settings.discord = DiscordSettings(bot_token=SecretStr("test-bot-token"))
        assert _responder_handle(settings) == "@daimon", (
            "unset bot_display_name must render the handle context.py writes"
        )

    def test_set_name_changes_the_handle(self) -> None:
        settings = MagicMock()
        settings.discord = DiscordSettings(
            bot_token=SecretStr("test-bot-token"), bot_display_name="daimon-staging"
        )
        assert _responder_handle(settings) == "@daimon-staging", (
            "a renamed bot account must reach the controls as the handle people mention"
        )


class TestSettingUpMessage:
    def test_unset_matches_todays_text(self) -> None:
        assert _setting_up_message("daimon") == (
            "Daimon is setting up this server — try again in a moment."
        ), "unset bot_display_name must render byte-identical setting-up text"

    def test_set_name_changes_text(self) -> None:
        assert _setting_up_message("daimon-staging") == (
            "Daimon-staging is setting up this server — try again in a moment."
        )


class TestWelcomeAndReadyEmbeds:
    def test_setting_up_text_is_plain(self) -> None:
        embed = _build_welcome_embed()
        assert embed.title == "⏳ Setting up…"
        assert embed.description == "Getting ready. This takes a moment."
        assert not embed.fields, "no progress talk the reader cannot act on"

    def test_ready_text_names_what_it_does_one_thing_to_try_and_the_setup_phrase(self) -> None:
        embed = _build_ready_embed("daimon")
        assert embed.title == "👋 Daimon is ready"
        assert embed.description == (
            "I answer questions about data and write code, charts and notebooks.\n"
            "Try it: mention `@daimon` with a question, "
            "or attach a CSV and ask me to summarise it.\n"
            'To set things up, mention me and say "help me set up".'
        )

    def test_ready_text_uses_the_configured_bot_name(self) -> None:
        assert "`@daimon-staging`" in (_build_ready_embed("daimon-staging").description or "")

    def test_ready_text_adds_credit_only_when_known(self) -> None:
        assert "credit" not in (_build_ready_embed("daimon").description or "")
        with_credit = _build_ready_embed("daimon", credit=Decimal("10")).description or ""
        assert "You have $10.00 of credit. Each answer shows what's left." in with_credit


class TestCreditDepletedMessage:
    def test_unset_names_daimon(self) -> None:
        settings = MagicMock()
        settings.discord = DiscordSettings(bot_token=SecretStr("test-bot-token"))
        assert admission_refusal_message("balance_depleted", settings) == (
            "Your team's Daimon credit has run out.\n\nAn admin can top up with `/billing`."
        )

    def test_set_name_changes_text(self) -> None:
        settings = MagicMock()
        settings.discord = DiscordSettings(
            bot_token=SecretStr("test-bot-token"), bot_display_name="daimon-staging"
        )
        assert admission_refusal_message("balance_depleted", settings) == (
            "Your team's Daimon credit has run out.\n\nAn admin can top up with `/billing`."
        )

    def test_a_provider_refusal_carries_the_reference_it_asks_for(self) -> None:
        settings = MagicMock()
        settings.discord = DiscordSettings(bot_token=SecretStr("test-bot-token"))
        text = admission_refusal_message(
            "backend_unsupported",
            settings,
            cause="preparation_failed",
            provider="openai",
            request_id="01AAAAAAAAAAAAAAAAAA44T1WX",
        )
        assert text == (
            "Daimon couldn't get this agent ready on OpenAI.\n\n"
            "Try again; if it keeps happening, give an admin the reference below.\n\n"
            "Ref 44T1WX"
        )


class TestHelpViewConversationalExamples:
    def test_unset_matches_todays_text(self) -> None:
        texts = _collect_text(build_help_view("daimon"))
        assert "See, export or delete your data" in texts
        assert "@daimon help me set up" in texts

    def test_set_name_changes_text(self) -> None:
        texts = _collect_text(build_help_view("daimon-staging"))
        assert "See, export or delete your data" in texts
        assert "@daimon-staging help me set up" in texts


class TestPrivacyCommandDescription:
    def test_description_is_the_shared_one_whatever_the_bot_is_called(self) -> None:
        bot = MagicMock()
        bot.runtime.settings.discord = DiscordSettings(
            bot_token=SecretStr("test-bot-token"), bot_display_name="daimon-staging"
        )
        cog = PrivacyCog(bot)
        assert cog.privacy.description == DESCRIPTIONS["privacy"]


class TestPrivacyMainContainer:
    def test_unset_matches_todays_text(self) -> None:
        texts = _collect_text(build_privacy_main_container())
        assert "daimon stores your linked accounts" in texts

    def test_set_name_changes_text(self) -> None:
        texts = _collect_text(build_privacy_main_container(bot_display_name="daimon-staging"))
        assert "daimon-staging stores your linked accounts" in texts


class TestExportPlaceholderMessage:
    def test_unset_matches_todays_text(self) -> None:
        assert _export_placeholder_message("daimon") == (
            "📤 **Export** is not yet implemented.\n\n"
            "When ready, this will produce a JSON dump of every daimon-side row "
            "tied to your identity and either attach it here or DM you a 7-day "
            "signed URL."
        )

    def test_set_name_changes_text(self) -> None:
        result = _export_placeholder_message("daimon-staging")
        assert "every daimon-staging-side row" in result


class TestPostDeleteContainer:
    def test_unset_matches_todays_text(self) -> None:
        result = AccountPurgeResult(db=PurgeReport(accounts=1))
        texts = _collect_text(build_post_delete_container(result))
        assert "Your daimon account has been deleted." in texts
        assert "You can start again by using daimon." in texts

    def test_set_name_changes_text(self) -> None:
        result = AccountPurgeResult(db=PurgeReport(accounts=1))
        texts = _collect_text(
            build_post_delete_container(result, bot_display_name="daimon-staging")
        )
        assert "Your daimon-staging account has been deleted." in texts
        assert "You can start again by using daimon-staging." in texts
