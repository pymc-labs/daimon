"""Tests for on_message turn orchestration in DaimonBot."""

from __future__ import annotations

import asyncio
import contextlib
import math
import types
import uuid
from collections.abc import AsyncIterator, Callable, Generator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import anthropic as _anthropic
import discord
import pytest
import structlog
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.views import CancelView
from daimon.core import allowance_limits
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpSettings, ThreadNamingSettings
from daimon.core.discord_card import component_text
from daimon.core.features.service import set_workspace_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.session_snapshot import (
    SessionSnapshot,
    fingerprint_identity,
    fingerprint_mutable,
    snapshot_from_created_session,
)
from daimon.core.stores import tenant_ledger
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.turn_card_intents import (
    TurnCardIntentRow,
    list_recoverable_turn_card_intents,
)
from daimon.core.turn.protection import ConfirmedProtection, ProtectionState
from daimon.core.turn_queue import TurnTicket
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import new_thread_session
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_channel_budget
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.message_processes import register_process
from daimon.testing.settings_mock import mock_settings
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma_models import DEFAULT_MODEL_ID, ma_session
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import make_tenant
from .discord_wire import wired
from .harness import make_bot
from .recorded_room import snowflake
from .shared_fakes import make_channel_message as _make_channel_message
from .shared_fakes import make_turn_deps as _make_turn_deps

# These tests pin the plain card and reactions.
pytestmark = pytest.mark.usefixtures("plain_cards")


def _snapshot_of(session: BetaManagedAgentsSession) -> SessionSnapshot:
    """The configuration a mapping row records for the session it maps to.

    A row seeded without one reads as pre-continuity and makes the bind read
    the session from MA, which these tests' bare `AsyncMock` client cannot
    answer.
    """
    return snapshot_from_created_session(
        session,
        env_sha256=None,
        env_file_id=None,
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=session.agent.skills,
    )


async def _reactions_off(factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> None:
    """The queue and card paths read the workspace, not the process env."""
    async with factory.begin() as session:
        await set_workspace_feature(
            session,
            None,
            tenant_id=tenant_id,
            platform="discord",
            key="status_reactions",
            value="off",
            account_id=None,
            surface="cli",
        )


def _make_runtime(
    tenant_id: uuid.UUID,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> DiscordRuntime:
    """Build a DiscordRuntime with a mock anthropic client.

    `runtime.anthropic.beta.agents.retrieve` / `.environments.retrieve` are
    pre-wired to return validated SDK objects so the resolver-id → re-retrieve
    pattern in `bot._orchestrate` returns realistic BetaManagedAgentsAgent /
    BetaEnvironment instances downstream.
    """
    _ = tenant_id  # runtime no longer carries tenant_id; bot.py threads it
    settings = mock_settings()
    settings.mcp = McpSettings()
    settings.billing.markup = Decimal("1.0")
    settings.billing.signup_credit = Decimal("0")
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 100  # effectively uncapped in tests
    discord_settings.thread_open_notice_after_s = 3.0
    discord_settings.protected_channel_notice_cooldown_min = 10.0
    discord_settings.bot_display_name = "daimon"
    settings.discord = discord_settings
    settings.thread_naming = ThreadNamingSettings(enabled=False)
    anthropic = AsyncMock(max_retries=8)
    anthropic.with_options = MagicMock(return_value=anthropic)
    anthropic.with_middleware = MagicMock(return_value=anthropic)
    anthropic.beta.agents.retrieve = AsyncMock(return_value=ma_agent())
    anthropic.beta.environments.retrieve = AsyncMock(return_value=ma_environment())
    # Dead-session recovery's transcript rescue (`_replay_previous_session`)
    # walks this as an async iterator, not an awaitable -- an unconfigured
    # AsyncMock attribute returns a coroutine instead and blows up with
    # "'async for' requires an object with __aiter__ method". Empty history
    # degrades it to the history-only rung, same as before that rescue path
    # existed.
    # The turn-end settle (`daimon.core.usage_sweep.settle_session`) awaits the
    # same call for its first page, as the SDK's paginator allows.
    anthropic.beta.sessions.events.list = MagicMock(side_effect=lambda *a, **k: _EmptyEventList())
    from daimon.core.ma_resolver import new_resolver_cache

    resolver_cache = new_resolver_cache()
    deployment_default = DeploymentDefault()
    return discord_runtime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        turn_deps=_make_turn_deps(
            settings,
            anthropic,
            sessionmaker,
            resolver_cache=resolver_cache,
            deployment_default=deployment_default,
        ),
    )


def _card_words(kwargs: dict[str, Any]) -> str:
    """The words of a card that a turn card was edited into (`card.card_edit`)."""
    assert kwargs["content"] is None and kwargs["embeds"] == [], "a card holds no text or embed"
    return "\n".join(component_text(kwargs["view"].to_components()))


class _EmptyEventPage:
    """An SDK cursor page with no events and nothing after it."""

    data: list[object] = []

    def has_next_page(self) -> bool:
        return False


class _EmptyEventList:
    """Stands in for the SDK's `AsyncPaginator` over an empty event log: it can
    be iterated (`async for`) or awaited for its first page, as the real one can."""

    def __aiter__(self) -> _EmptyEventList:
        return self

    async def __anext__(self) -> object:
        raise StopAsyncIteration

    def __await__(self) -> Generator[Any, None, _EmptyEventPage]:
        async def _first() -> _EmptyEventPage:
            return _EmptyEventPage()

        return _first().__await__()


def _make_thread_message(
    *,
    content: str = "<@999> hello",
    guild_id: int = 123456,
    thread_id: int = 5555,
    parent_id: int = 789,
    author_id: int = 111,
) -> discord.Message:
    """Mock a message in an existing Discord thread."""
    message = MagicMock(spec=discord.Message)
    message.content = content
    message.author = MagicMock()
    message.author.bot = False
    message.author.id = author_id
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = guild_id
    # Channel is a Thread
    thread = MagicMock(spec=discord.Thread)
    thread.id = thread_id
    thread.parent_id = parent_id
    thread.send = AsyncMock()
    message.channel = thread
    message.add_reaction = AsyncMock()
    message.attachments = []
    message.mentions = [types.SimpleNamespace(id=999)]
    return message


def _stub_resolved_config(
    agent_name: str | None = "test-agent",
    environment_name: str | None = "test-env",
) -> ResolvedConfig:
    return ResolvedConfig(
        agent_name=agent_name,
        agent_name_tier="tenant" if agent_name else None,
        environment_name=environment_name,
        environment_name_tier="tenant" if environment_name else None,
    )


async def _setup_workspace_and_config(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
    guild_id: str = "123456",
) -> None:
    """Seed trial credit so the balance gate allows turns in these tests.

    The tenant must already exist with platform="discord", external_id=guild_id
    so that derive_tenant_uuid("discord", guild_id) matches. This function only
    adds the balance entry; caller is responsible for tenant creation.
    """
    _ = guild_id  # kept for call-site compatibility; tenant already keyed on derive
    # Seed a positive balance so the balance gate allows turns.
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant_id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant_id}",
    )
    await db_session.flush()


class TestNewThreadCreation:
    """Channel mentions create threads and run turns."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_thread_create_failure_releases_admission_counters(
        self,
        mock_resolve: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        runtime = _make_runtime(tenant.id, db_session_factory)
        assert runtime.settings.discord is not None
        runtime.settings.discord.thread_open_notice_after_s = 0
        bot = make_bot(runtime)
        message = _make_channel_message()
        message.reply = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.add_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.remove_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.create_thread = AsyncMock(side_effect=RuntimeError("Discord unavailable"))  # pyright: ignore[reportAttributeAccessIssue]
        # Typing is best effort: a dropped connection must not stop the open.
        message.channel.typing = MagicMock(side_effect=ConnectionResetError("reset"))
        unreachable = AsyncMock(side_effect=aiohttp.ClientConnectionError("Discord unavailable"))

        with patch.object(bot, "fetch_channel", unreachable):
            await bot.on_message(message)

        # The failure is answered with exactly one red card reply, never a
        # channel-level "opening your chat" notice or a second error.
        message.create_thread.assert_awaited_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.reply.assert_awaited_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        reply = message.reply.await_args  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        assert reply.kwargs["mention_author"] is False  # pyright: ignore[reportUnknownMemberType]
        assert (
            "\n".join(component_text(reply.kwargs["view"].to_components()))
            == "Couldn't open a thread. @mention Daimon again."
        )  # pyright: ignore[reportUnknownMemberType]
        message.channel.send.assert_not_awaited()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert bot.turn_queue.in_flight() == 0
        assert bot.turn_queue.depth() == 0
        assert bot._processing == set()  # pyright: ignore[reportPrivateUsage]

    @pytest.mark.parametrize("during", ["admission", "the thread's naming", "a rate limit"])
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_stop_before_the_thread_opens_leaves_a_recorded_mention_waiting(
        self,
        mock_resolve: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        during: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Admission lets the turn in. Nor is a model asked to name the thread, or a creation
        that met a rate limit repeated."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        owner = await register_process(db_session, platform="discord", mode="writer")
        await db_session.commit()
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        runtime = replace(
            _make_runtime(tenant.id, db_session_factory),
            owner_key=owner,
            message_mode="writer",
            heartbeat=OwnerHeartbeat(confirmed_at=math.inf),
        )
        assert runtime.settings.discord is not None
        runtime.settings.discord.startup_replay_minutes = 15
        bot = make_bot(runtime)
        message = _make_channel_message()
        message.id = discord.utils.time_snowflake(datetime.now(UTC))
        message.reply, message.add_reaction = AsyncMock(), AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.remove_reaction, message.create_thread = AsyncMock(), AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]

        async def environment(*_: object, **__: object) -> str:
            if during == "admission":
                bot.stop_intake()
            return "env_test"

        async def names_threads(*_: object, **__: object) -> bool:
            if during == "a rate limit":
                return False
            bot.stop_intake()
            return True

        mock_find_env.side_effect = environment
        if during != "admission":
            bot._feature_on = names_threads  # type: ignore[method-assign]

        async with wired(bot, monkeypatch) as wire:
            message.create_thread.side_effect = wire.send  # pyright: ignore[reportAttributeAccessIssue]
            wire.failures, wire.then = [429], bot.stop_intake
            await bot.on_message(message)

        mock_find_env.assert_awaited()
        assert bot.draining
        cast(Any, runtime.anthropic).messages.create.assert_not_called()
        assert wire.asked == (["POST"] if during == "a rate limit" else [])
        message.reply.assert_not_awaited()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.channel.send.assert_not_awaited()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        waiting = await db_session.execute(
            text("SELECT handled, ending, owner_key FROM discord_message_admissions")
        )
        assert waiting.all() == [(False, None, owner)]
        assert bot.turn_queue.in_flight() == 0

    @pytest.mark.parametrize(
        ("lookup", "reused"),
        [
            ("own_parent", True),
            ("other_parent", False),
            ("not_found", False),
            ("lookup_error", False),
        ],
    )
    @patch("daimon.adapters.discord.bot.TurnPostRecorder.opened_thread", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_thread_another_bot_opened_on_the_message_is_reused(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        mock_opened_thread: AsyncMock,
        lookup: str,
        reused: bool,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """When creating a thread fails, the thread already on the message is answered in.

        Only a thread under this channel counts; it is not recorded as ours.
        Otherwise the asker gets the usual notice.
        """
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-foreign")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        runtime = _make_runtime(tenant.id, db_session_factory)
        assert runtime.settings.discord is not None
        runtime.settings.discord.thread_open_notice_after_s = 0
        bot = make_bot(runtime)
        message = _make_channel_message()
        message.id = 9999
        message.reply = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.add_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.remove_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.create_thread = AsyncMock(side_effect=RuntimeError("thread already exists"))  # pyright: ignore[reportAttributeAccessIssue]
        thread = MagicMock(spec=discord.Thread)
        thread.id = 9999
        thread.parent_id = 789 if lookup == "own_parent" else 555
        thread.send = AsyncMock()
        fetch = AsyncMock(return_value=thread)
        if lookup == "not_found":
            fetch = AsyncMock(side_effect=discord.NotFound(MagicMock(status=404), "unknown"))
        elif lookup == "lookup_error":
            fetch = AsyncMock(side_effect=aiohttp.ClientConnectionError("lookup failed"))

        with (
            patch.object(bot, "get_channel", MagicMock(return_value=None)),
            patch.object(bot, "fetch_channel", fetch),
        ):
            await bot.on_message(message)

        assert mock_run_turn.await_count == (1 if reused else 0), (
            f"the turn runs in the other bot's thread only when it is ours to use ({lookup})"
        )
        assert message.reply.await_count == (0 if reused else 1), (
            f"the asker is told the thread could not open only when none can be used ({lookup})"
        )
        mock_opened_thread.assert_not_awaited()
        assert bot._processing == set()  # pyright: ignore[reportPrivateUsage]

    @patch(
        "daimon.adapters.discord.bot.TurnPostRecorder.opened_thread",
        new_callable=AsyncMock,
        side_effect=RuntimeError("recording failed"),
    )
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_failure_after_the_thread_exists_is_not_called_a_failed_open(
        self,
        mock_resolve: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        _mock_opened: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        message.reply = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.add_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        message.remove_reaction = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        opened = MagicMock(spec=discord.Thread)
        opened.id = 4242
        message.create_thread = AsyncMock(return_value=opened)  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        message.create_thread.assert_awaited_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.reply.assert_not_awaited()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert bot._processing == set()  # pyright: ignore[reportPrivateUsage]

    # TODO: migrate to MARouter transport-level fake
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_mention_records_its_thread_card_and_overflow_for_tidying(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """Everything the turn posts names the turn's agent and the person who asked."""
        from daimon.core.ma_identity import derive_agent_uuid
        from daimon.core.stores.agent_posts import get_post, list_posts_in
        from daimon.core.stores.turn_card_intents import turn_card_intent_is_active

        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-tidy")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message(channel_id=789, author_id=111)
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.parent_id = 789
        mock_thread.send = AsyncMock(
            side_effect=[
                types.SimpleNamespace(id=message_id, edit=AsyncMock(), delete=AsyncMock())
                for message_id in (1000, 1001, 1002)
            ]
        )
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        from daimon.core.turn.state import TextBlock, TurnState

        async def finish_turn(*, lifecycle, **kwargs):
            # Long enough for an answer of two messages under the card.
            state = TurnState(content=[TextBlock(kind="text", text="word " * 500)])
            await lifecycle.on_terminal_success(state)
            return state

        mock_run_turn.side_effect = finish_turn
        await bot.on_message(message)

        async with db_session_factory() as session:
            thread_row = await get_post(
                session,
                tenant_id=tenant.id,
                platform="discord",
                channel_id="789",
                message_id="9999",
            )
            turn_rows = await list_posts_in(
                session,
                tenant_id=tenant.id,
                platform="discord",
                channel_id="9999",
                message_ids=["1000", "1001", "1002"],
            )
            assert thread_row is not None, "the auto-opened thread is recorded under its parent"
            by_id = {r.message_id: r for r in turn_rows}
            assert set(by_id) == {"1000", "1001", "1002"}, "the card and both answer messages"
            rows = [thread_row, *turn_rows]
            agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_test")
            assert {r.agent_id for r in rows} == {agent_uuid}, "keyed by the turn's agent"
            assert {r.requester_platform_user_id for r in rows} == {"111"}, "and who asked"
            assert (thread_row.source, thread_row.kind) == ("auto_thread", "thread")
            for message_id in ("1000", "1001", "1002"):
                row = by_id[message_id]
                assert (row.source, row.kind, row.channel_id) == ("turn", "message", "9999")
                assert row.turn_card_intent_id is not None, "each names its turn"
                assert not await turn_card_intent_is_active(session, id=row.turn_card_intent_id), (
                    "and that turn is over once the mention is handled"
                )

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_missing_config_sends_error_no_thread(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        # Seed balance so the balance gate allows this turn (the test checks config error).
        await tenant_ledger.insert_entry(
            db_session,
            tenant_id=tenant.id,
            delta_usd=Decimal("100.00"),
            reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )
        await db_session.flush()

        mock_resolve.return_value = _stub_resolved_config(agent_name=None, environment_name=None)

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()

        await bot.on_message(message)

        message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        sent_text: str = "\n".join(
            component_text(message.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        # One notice whatever is missing; CR-01: it points at /agent-setup.
        assert sent_text == (
            "Daimon isn't set up in this channel yet.\n\nAsk an admin to run `/agent-setup`."
        )

    @pytest.mark.parametrize(
        ("error", "words"),
        [
            (
                _anthropic.APIConnectionError(request=MagicMock()),
                "Daimon couldn't reach its AI service.\n\nTry again in a minute.",
            ),
            (
                ProviderError("overloaded", retryable=True),
                "Daimon's AI service is busy.\n\nTry again in a minute.",
            ),
            (
                ProviderError(
                    "rate_limited", retryable=True, native_error_code="insufficient_quota"
                ),
                "Daimon's account with its AI provider is out of credit.\n\n"
                "Ask whoever runs Daimon to top it up.",
            ),
        ],
        ids=["unreachable", "busy", "no credit"],
    )
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    @patch("daimon.adapters.discord.bot.retire_terminal_turn_card", new_callable=AsyncMock)
    async def test_session_creation_failure_turns_the_thread_card_into_the_error(
        self,
        retire: AsyncMock,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        error: Exception,
        words: str,
    ) -> None:
        """The thread + status card go up before sessions.create, so a session
        creation failure happens after the thread exists. The error replaces the
        card in the thread (no Stop button left spinning, intent retired) and
        nothing is posted in the parent channel."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.side_effect = error
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(return_value=card)
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock(return_value=card)
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        message.create_thread.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert any(
            isinstance(c.kwargs.get("view"), CancelView) for c in mock_thread.send.call_args_list
        ), "the status card should have been posted before the session create failed"
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        card.edit.assert_awaited_once()
        error_text = _card_words(card.edit.call_args.kwargs)
        assert "rid:" not in error_text, "the full trace id stays in logs"
        assert error_text.startswith(f"{words}\n\n-# Ref "), "plain words and a short ref"
        assert mock_thread.send.await_count == 1, "the error edits the card, it is not a 2nd post"
        retire.assert_awaited_once()
        assert retire.call_args.kwargs["expected_message_id"] == "4242"
        mock_run_turn.assert_not_called()

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    @patch("daimon.adapters.discord.bot.retire_terminal_turn_card", new_callable=AsyncMock)
    async def test_failure_with_an_uneditable_card_posts_the_error_in_the_thread(
        self,
        retire: AsyncMock,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """If the card cannot be edited the error still lands in the thread, not
        the parent channel, and the card's intent stays for recovery."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.side_effect = _anthropic.APIConnectionError(request=MagicMock())
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(side_effect=discord.HTTPException(MagicMock(status=500), "boom"))
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock(return_value=card)
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert mock_thread.send.await_count == 2, "card, then the error below it"
        error_text: str = "\n".join(
            component_text(mock_thread.send.call_args.kwargs["view"].to_components())
        )
        assert "couldn't reach its AI service" in error_text
        retire.assert_not_awaited()  # the card is still up: recovery owns its intent
        mock_run_turn.assert_not_called()

    @patch("daimon.adapters.discord.bot.update_watermark", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_failure_after_the_answer_keeps_the_answer_and_posts_in_the_thread(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        mock_watermark: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """A failure after the card became the answer never edits the answer away;
        the error goes under it in the thread, not into the parent channel."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-abc")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        mock_watermark.side_effect = OperationalError("update", {}, Exception("db down"))

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(return_value=card)
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock(return_value=card)
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        from daimon.core.turn.state import TextBlock, TurnState

        async def finish_turn(*, lifecycle, **kwargs):
            state = TurnState(content=[TextBlock(kind="text", text="The answer")])
            await lifecycle.on_terminal_success(state)
            return state

        mock_run_turn.side_effect = finish_turn
        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        contents = [c.kwargs.get("content") for c in mock_thread.send.call_args_list]
        assert any(c is not None and "The answer" in c for c in contents)
        db_error = "Something went wrong on our side."
        edits = [_card_words(c.kwargs) for c in card.edit.call_args_list if "view" in c.kwargs]
        assert not any(db_error in c for c in edits), "answer overwritten"
        error_text: str = "\n".join(
            component_text(mock_thread.send.call_args.kwargs["view"].to_components())
        )
        assert db_error in error_text

    @patch("daimon.adapters.discord.bot.retire_terminal_turn_card", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_failure_after_the_card_was_replaced_keeps_its_intent(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        retire: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """When an earlier edit replaced the card, the error goes on the replacement
        and the original card's intent is kept for recovery, not retired."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-abc")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        replacement = MagicMock(spec=discord.Message)
        replacement.id = 5000
        replacement.webhook_id = None
        replacement.edit = AsyncMock(return_value=replacement)
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(return_value=replacement)
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock(return_value=card)
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        async def replace_then_fail(*, lifecycle, **kwargs):
            inner = getattr(lifecycle, "inner", lifecycle)  # run.py's first-attempt wrapper
            await inner._edit_message(inner.message_ref, content="working")
            raise _anthropic.APIConnectionError(request=MagicMock())

        mock_run_turn.side_effect = replace_then_fail
        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert "couldn't reach its AI service" in _card_words(replacement.edit.call_args.kwargs)
        retire.assert_not_awaited()


class TestConcurrentTurnProtection:
    """Follow-up mentions in a thread that already has a turn in-flight get
    queued, not dropped. (Channel-level mentions run in parallel instead — see
    test_mention_queue.py.)"""

    async def test_concurrent_thread_mention_gets_hourglass_reaction_and_queues(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _reactions_off(db_session_factory, tenant.id)

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)

        # Mark the thread as currently processing a turn (without actually
        # running one). on_message should react ⌛ and append to _pending.
        thread_id = 5555
        bot._processing.add(thread_id)  # pyright: ignore[reportPrivateUsage]

        message = _make_thread_message(thread_id=thread_id)
        await bot.on_message(message)

        message.add_reaction.assert_called_once_with("⌛")
        assert bot._pending[thread_id] == [message], (  # pyright: ignore[reportPrivateUsage]
            "concurrent thread mention must be queued for drain after the current turn finishes"
        )


class TestHandleMentionErrorBoundary:
    """The mention error boundary renders plain copy."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_turn_error_message_omits_trace_ids(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """When run_turn raises APIConnectionError, the error message sent to the
        channel/thread uses plain copy, with the trace id retained in logs."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-err")
        mock_run_turn.side_effect = _anthropic.APIConnectionError(request=MagicMock())
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(return_value=card)
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock(return_value=card)
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        # The error lands on the turn's own card in its thread, not the channel.
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        error_text = _card_words(card.edit.call_args.kwargs)
        assert "rid:" not in error_text, (
            f"error boundary must not publish trace ids; got: {error_text!r}"
        )


class TestSetupHook:
    """setup_hook loads the remaining command Cogs."""

    async def test_setup_hook_loads_remaining_cogs(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)

        # Stub remaining Cogs via sys.modules to keep the test merge-order-independent.
        mock_help_cog = MagicMock()
        mock_here_cog = MagicMock()
        mock_agent_setup_cog = MagicMock()
        mock_routines_cog = MagicMock()
        mock_billing_cog = MagicMock()
        mock_privacy_cog = MagicMock()
        mock_memory_cog = MagicMock()
        mock_github_cog = MagicMock()

        help_mod = types.ModuleType("daimon.adapters.discord.commands.help")
        help_mod.HelpCog = mock_help_cog  # type: ignore[attr-defined]
        here_mod = types.ModuleType("daimon.adapters.discord.commands.here")
        here_mod.HereCog = mock_here_cog  # type: ignore[attr-defined]
        agent_setup_mod = types.ModuleType("daimon.adapters.discord.commands.agent_setup")
        agent_setup_mod.AgentSetupCog = mock_agent_setup_cog  # type: ignore[attr-defined]
        routines_mod = types.ModuleType("daimon.adapters.discord.commands.routines")
        routines_mod.RoutinesCog = mock_routines_cog  # type: ignore[attr-defined]
        billing_mod = types.ModuleType("daimon.adapters.discord.commands.billing")
        billing_mod.BillingCog = mock_billing_cog  # type: ignore[attr-defined]
        privacy_mod = types.ModuleType("daimon.adapters.discord.commands.privacy")
        privacy_mod.PrivacyCog = mock_privacy_cog  # type: ignore[attr-defined]
        memory_mod = types.ModuleType("daimon.adapters.discord.commands.memory")
        memory_mod.MemoryCog = mock_memory_cog  # type: ignore[attr-defined]
        github_mod = types.ModuleType("daimon.adapters.discord.commands.github")
        github_mod.GitHubCog = mock_github_cog  # type: ignore[attr-defined]
        mock_feedback_reaction_cog = MagicMock()
        feedback_reactions_mod = types.ModuleType("daimon.adapters.discord.feedback_reactions")
        feedback_reactions_mod.FeedbackReactionCog = mock_feedback_reaction_cog  # type: ignore[attr-defined]

        # Imported BEFORE patch.dict: it drops any module first imported inside
        # the block when it exits, so importing DirectMessageCog afterwards would
        # load a second copy whose class the bot's instance isn't an instance of.
        from daimon.adapters.discord.commands.direct_messages import DirectMessageCog

        add_cog_calls: list[object] = []

        async def tracking_add_cog(cog: object, **kwargs: object) -> None:
            add_cog_calls.append(cog)

        bot.add_cog = tracking_add_cog  # type: ignore[assignment]
        bot.start_orphan_recovery = MagicMock()  # type: ignore[method-assign]  # the boot sweep is not under test

        with patch.dict(
            "sys.modules",
            {
                "daimon.adapters.discord.commands.help": help_mod,
                "daimon.adapters.discord.commands.here": here_mod,
                "daimon.adapters.discord.commands.agent_setup": agent_setup_mod,
                "daimon.adapters.discord.commands.routines": routines_mod,
                "daimon.adapters.discord.commands.billing": billing_mod,
                "daimon.adapters.discord.commands.privacy": privacy_mod,
                "daimon.adapters.discord.commands.memory": memory_mod,
                "daimon.adapters.discord.commands.github": github_mod,
                "daimon.adapters.discord.feedback_reactions": feedback_reactions_mod,
            },
        ):
            await bot.setup_hook()

        assert len(add_cog_calls) == 18, "setup_hook should add exactly 18 Cogs"
        assert sum(type(cog).__name__ == "AwayCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "AwayReactionCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "MessageTriggerCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "WorkflowsCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "LeadsCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "SettingsCog" for cog in add_cog_calls) == 1
        assert sum(type(cog).__name__ == "ModelCog" for cog in add_cog_calls) == 1
        assert sum(isinstance(cog, DirectMessageCog) for cog in add_cog_calls) == 1
        mock_github_cog.assert_called_once_with(bot)
        mock_help_cog.assert_called_once_with(bot)
        mock_here_cog.assert_called_once_with(bot)
        mock_agent_setup_cog.assert_called_once_with(bot)
        mock_routines_cog.assert_called_once_with(bot)
        mock_billing_cog.assert_called_once_with(bot)
        mock_privacy_cog.assert_called_once_with(bot)
        mock_memory_cog.assert_called_once_with(bot)
        mock_github_cog.assert_called_once_with(bot)
        mock_feedback_reaction_cog.assert_called_once_with(bot)


class TestInvokerAccessPolicy:
    """SYS-047: the tenant's invoker allowlist refuses at admission with a notice."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_mention_from_a_user_outside_the_allowlist_is_refused_with_a_notice(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(
            db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("999",))
        )
        await db_session.commit()

        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_channel_message(author_id=111)

        await bot.on_message(message)

        mock_resolve.assert_not_called()
        mock_find_agent.assert_not_called()
        mock_create_session.assert_not_called()
        mock_run_turn.assert_not_called()
        message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        sent_text: str = "\n".join(
            component_text(message.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        assert "can't accept your request here" in sent_text, sent_text

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_mention_from_an_allowlisted_user_passes_the_policy(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(
            db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("111",))
        )
        await allowance_limits.set_default_limit(
            db_session, tenant_id=tenant.id, amount=Decimal(0), now=datetime.now(UTC)
        )
        await db_session.commit()
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_channel_message(author_id=111)

        await bot.on_message(message)

        # Past the policy: the config cascade ran, and the allowance gate is what stopped it.
        mock_resolve.assert_awaited_once()


class TestProtectedChannelAdmission:
    """SYS-048: a mention in a protected channel gets no thread, no reply, no upload."""

    @pytest.mark.parametrize(
        ("policy", "in_thread"),
        [
            (TenantAccessPolicy(protected_channel_ids=("789",)), False),
            (TenantAccessPolicy(protected_channel_ids=("789",)), True),
            (TenantAccessPolicy(protected_category_ids=("4242",)), False),
        ],
        ids=["protected-channel", "thread-under-protected", "protected-category"],
    )
    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_mention_in_a_protected_channel_is_dropped_without_posting(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy,
        in_thread: bool,
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()

        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        if in_thread:
            message = _make_thread_message(parent_id=789)
            message.channel.parent.category_id = None  # pyright: ignore[reportAttributeAccessIssue]
            posts = message.channel.send  # pyright: ignore[reportAttributeAccessIssue]
        else:
            message = _make_channel_message(channel_id=789)
            message.channel.category_id = 4242  # pyright: ignore[reportAttributeAccessIssue]
            posts = message.channel.send  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        mock_resolve.assert_not_called()
        mock_find_agent.assert_not_called()
        mock_create_session.assert_not_called()
        mock_run_turn.assert_not_called()
        posts.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        if not in_thread:
            message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]


def _refused_as_protected(logs: list[Any]) -> list[Any]:
    return [entry for entry in logs if entry["event"] == "turn.skipped.writers_none"]


class TestProtectedChannelNotice:
    """QA-NEW13: a mention in a Who-can-post-Nobody channel is not silent. The
    mention gets a 🔒 reaction and the author a direct message naming the rule
    and who can change it; nothing is posted into the channel and no turn runs.
    Once per person per channel per cooldown."""

    async def _bot_for(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy,
    ) -> DaimonBot:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()
        return make_bot(_make_runtime(tenant.id, db_session_factory))

    @staticmethod
    def _protected_message(*, in_thread: bool = False, author_id: int = 111) -> Any:
        if in_thread:
            message: Any = _make_thread_message(parent_id=789, author_id=author_id)
            message.channel.parent.category_id = None
        else:
            message = _make_channel_message(channel_id=789, author_id=author_id)
            message.channel.category_id = None
        message.author.send = AsyncMock()
        message.id = snowflake()  # a replay drops an old one
        return message

    @pytest.mark.parametrize("in_thread", [False, True], ids=["channel", "thread-under-it"])
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_mention_gets_a_reaction_and_a_dm_but_nothing_in_the_channel(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        in_thread: bool,
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message(in_thread=in_thread)

        await bot.on_message(message)

        mock_resolve.assert_not_called()
        message.channel.send.assert_not_called()
        if not in_thread:
            message.create_thread.assert_not_called()
        message.add_reaction.assert_awaited_once_with("🔒")
        message.author.send.assert_awaited_once()
        notice = "\n".join(
            component_text(message.author.send.await_args.kwargs["view"].to_components())
        )
        assert "<#789>" in notice, "the notice names the protected channel, not the thread"
        assert "**Who can post**" in notice and "**Nobody**" in notice, "names the rule"
        assert "server admin" in notice and "/agent-setup" in notice, "says who can change it"

    async def test_the_signal_is_rate_limited_per_person_and_channel(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        first, again = self._protected_message(), self._protected_message()
        other_person = self._protected_message(author_id=222)

        for message in (first, again, other_person):
            await bot.on_message(message)

        first.add_reaction.assert_awaited_once_with("🔒")
        first.author.send.assert_awaited_once()
        again.add_reaction.assert_not_called()
        again.author.send.assert_not_called()
        other_person.add_reaction.assert_awaited_once_with("🔒")
        other_person.author.send.assert_awaited_once()

    async def test_a_closed_dm_still_leaves_the_reaction(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()
        message.author.send = AsyncMock(
            side_effect=discord.Forbidden(MagicMock(status=403), "Cannot send messages")
        )

        await bot.on_message(message)

        message.add_reaction.assert_awaited_once_with("🔒")
        message.channel.send.assert_not_called()

    async def test_an_unreadable_policy_gets_no_signal(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """Unknown protection is not "not allowed here": stay fully silent."""
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()

        with patch(
            "daimon.core.turn.protection.load_access_policy",
            new=AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("pool gone"))),
        ):
            await bot.on_message(message)

        message.add_reaction.assert_not_called()
        message.author.send.assert_not_called()
        message.channel.send.assert_not_called()

    async def test_a_replayed_backlog_mention_gets_no_signal(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()

        with structlog.testing.capture_logs() as logs:
            await bot.on_message(message, startup_replay=True)

        assert [entry.get("state") for entry in _refused_as_protected(logs)] == ["protected"]
        message.add_reaction.assert_not_called()
        message.author.send.assert_not_called()

    async def test_a_message_without_a_mention_gets_nothing(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """Policy (root, 10-12) (1): plain messages and replies without an
        @mention never get the lock or the DM, wherever they arrive from."""
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        plain = self._protected_message()
        plain.mentions = []
        reply = self._protected_message()
        reply.mentions = []
        reply.reference = MagicMock(message_id=4321)

        await bot.on_message(plain)
        with patch(
            "daimon.adapters.discord.bot.confirmed_protection",
            new=AsyncMock(return_value=ConfirmedProtection(scope="channel", rule_id="789")),
        ):
            # Even if a reply reached a refusal path, the helper itself refuses.
            await bot._signal_protected_channel(reply)  # pyright: ignore[reportPrivateUsage]

        for message in (plain, reply):
            message.add_reaction.assert_not_called()
            message.author.send.assert_not_called()
            message.channel.send.assert_not_called()

    async def test_the_same_message_is_never_locked_twice(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """Policy (root, 10-12) (2): one reaction per message, even after the
        per-person cooldown has expired."""
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()

        await bot.on_message(message)
        cooldown = bot._protected_notice_cooldown  # pyright: ignore[reportPrivateUsage]
        cooldown._last[(111, "789")] -= 601  # pyright: ignore[reportPrivateUsage]
        await bot._signal_protected_channel(message)  # pyright: ignore[reportPrivateUsage]

        message.add_reaction.assert_awaited_once_with("🔒")
        message.author.send.assert_awaited_once()

    async def test_concurrent_mentions_notify_once(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        first, second = self._protected_message(), self._protected_message()

        # The policy read is stubbed: the test DB is one shared connection.
        with patch(
            "daimon.adapters.discord.bot.confirmed_protection",
            new=AsyncMock(return_value=ConfirmedProtection(scope="channel", rule_id="789")),
        ):
            await asyncio.gather(
                bot._signal_protected_channel(first),  # pyright: ignore[reportPrivateUsage]
                bot._signal_protected_channel(second),  # pyright: ignore[reportPrivateUsage]
            )

        sends = first.author.send.await_count + second.author.send.await_count
        reactions = first.add_reaction.await_count + second.add_reaction.await_count
        assert (sends, reactions) == (1, 1), "racing mentions share one notice"

    async def test_each_channel_has_its_own_cooldown_and_it_expires(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session,
            db_session_factory,
            TenantAccessPolicy(protected_channel_ids=("789", "790")),
        )
        here = self._protected_message()
        elsewhere: Any = _make_channel_message(channel_id=790)
        elsewhere.channel.category_id = None
        elsewhere.author.send = AsyncMock()
        await bot.on_message(here)
        await bot.on_message(elsewhere)
        elsewhere.author.send.assert_awaited_once()  # another channel, its own key

        cooldown = bot._protected_notice_cooldown  # pyright: ignore[reportPrivateUsage]
        cooldown._last[(111, "789")] -= 601  # pyright: ignore[reportPrivateUsage]  # 10 min pass
        later = self._protected_message()
        await bot.on_message(later)

        later.add_reaction.assert_awaited_once_with("🔒")
        later.author.send.assert_awaited_once()

    @pytest.mark.parametrize("dm_fails", [False, True], ids=["reaction-fails", "both-fail"])
    async def test_failed_sends_never_escape(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        dm_fails: bool,
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()
        message.add_reaction = AsyncMock(
            side_effect=discord.Forbidden(MagicMock(status=403), "Missing Permissions")
        )
        if dm_fails:
            message.author.send = AsyncMock(side_effect=OSError("reset"))

        await bot.on_message(message)

        message.channel.send.assert_not_called()
        message.author.send.assert_awaited_once()  # tried even though the reaction failed

    async def test_a_replayed_mention_refused_at_admission_gets_no_signal(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()

        with (
            patch(
                "daimon.adapters.discord.bot._channel_protection_state",
                new=AsyncMock(return_value=ProtectionState.UNPROTECTED),
            ) as at_entry,
            structlog.testing.capture_logs() as logs,
        ):
            await bot.on_message(message, startup_replay=True)

        at_entry.assert_awaited()
        [refusal] = _refused_as_protected(logs)
        assert "state" not in refusal, "admission refused it, not the entry check"
        message.channel.send.assert_not_called()
        assert ("🔒",) not in [c.args for c in message.add_reaction.await_args_list], (
            "no lock reaction (the entry's 👀 is the existing pre-admission acknowledgement)"
        )
        message.author.send.assert_not_called()

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_rule_set_after_the_entry_check_signals_at_admission(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """The rule can land between the entry check and admission; admission's
        writers_none refusal gives the same quiet signal and posts nothing."""
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        message = self._protected_message()

        with patch(
            "daimon.adapters.discord.bot._channel_protection_state",
            new=AsyncMock(return_value=ProtectionState.UNPROTECTED),
        ):
            await bot.on_message(message)

        mock_resolve.assert_not_called()
        message.channel.send.assert_not_called()
        message.create_thread.assert_not_called()
        message.add_reaction.assert_any_await("🔒")
        message.author.send.assert_awaited_once()


class TestProtectedChannelNoticeNeedsAMatchedRule:
    """Review of #858: PROTECTED can be a fail-closed guess (an unresolved
    category while some category is protected). The turn is still refused,
    but nobody is told "this channel's rule is Nobody" without a matched rule."""

    async def _bot_for(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy,
    ) -> DaimonBot:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()
        return make_bot(_make_runtime(tenant.id, db_session_factory))

    @staticmethod
    def _thread_with_unfetchable_parent() -> Any:
        message: Any = _make_thread_message(parent_id=789)
        message.channel.parent = None
        message.channel.guild = MagicMock()
        message.channel.guild.fetch_channel = AsyncMock(
            side_effect=discord.NotFound(MagicMock(status=404), "gone")
        )
        message.author.send = AsyncMock()
        return message

    @pytest.mark.parametrize(
        "category_ids",
        [("4242",), ("unrelated",)],
        ids=["category-policy", "unrelated-protected-category"],
    )
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_failed_category_fetch_refuses_silently_at_entry(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        category_ids: tuple[str, ...],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_category_ids=category_ids)
        )
        message = self._thread_with_unfetchable_parent()

        await bot.on_message(message)

        mock_resolve.assert_not_called()  # the fail-closed gate still refuses the turn
        message.channel.send.assert_not_called()
        message.add_reaction.assert_not_called()
        message.author.send.assert_not_called()

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_an_unresolved_category_refused_at_admission_stays_silent(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session,
            db_session_factory,
            TenantAccessPolicy(protected_category_ids=("unrelated",)),
        )
        message = self._thread_with_unfetchable_parent()

        with patch(
            "daimon.adapters.discord.bot._channel_protection_state",
            new=AsyncMock(return_value=ProtectionState.UNPROTECTED),
        ):
            await bot.on_message(message)

        mock_resolve.assert_not_called()
        message.channel.send.assert_not_called()
        assert ("🔒",) not in [c.args for c in message.add_reaction.await_args_list], (
            "no lock reaction (the entry's 👀 is the existing pre-admission acknowledgement)"
        )
        message.author.send.assert_not_called()

    async def test_a_resolved_category_rule_is_told_with_category_copy(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_category_ids=("4242",))
        )
        message: Any = _make_channel_message(channel_id=789)
        message.channel.category_id = 4242
        message.author.send = AsyncMock()

        await bot.on_message(message)

        message.channel.send.assert_not_called()
        message.add_reaction.assert_awaited_once_with("🔒")
        notice = "\n".join(
            component_text(message.author.send.await_args.kwargs["view"].to_components())
        )
        assert "<#789>" in notice and "its category is **Nobody**" in notice, (
            "a category rule is named as the category's, not the channel's"
        )
        assert "/agent-setup" not in notice, "the Permissions screen can't change a category rule"


class TestProtectedChannelSilence:
    """SYS-048: nothing at all is posted for a turn in a protected channel --
    not the invoker refusal, not the capacity notice."""

    async def _bot_for(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy,
    ) -> tuple[DaimonBot, uuid.UUID]:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()
        return make_bot(_make_runtime(tenant.id, db_session_factory)), tenant.id

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_guest_mention_in_a_protected_channel_gets_no_refusal_notice(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot, _ = await self._bot_for(
            db_session,
            db_session_factory,
            TenantAccessPolicy(invoker_user_ids=("999",), protected_channel_ids=("789",)),
        )
        message = _make_channel_message(channel_id=789, author_id=111)
        message.channel.category_id = None  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        mock_resolve.assert_not_called()
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

    async def test_the_capacity_notice_is_not_posted_into_a_protected_channel(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot, tenant_id = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        # Saturate the cap with no queue room, so the plain notice is due.
        bot.turn_queue.max_queued_per_tenant = 0
        for _ in range(100):
            bot.turn_queue.claim(tenant_id)
        message = _make_channel_message(channel_id=789)
        message.channel.category_id = None  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

    async def test_global_capacity_notice_is_not_posted_into_a_protected_channel(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot, _ = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        assert bot.runtime.settings.discord is not None
        bot.turn_queue.global_cap = 1
        bot.turn_queue.max_queued = 0
        bot.turn_queue.claim(uuid.uuid4())
        message = _make_channel_message(channel_id=789)
        message.channel.category_id = None  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert bot.turn_queue.in_flight() == 1

    async def test_global_capacity_notice_is_not_posted_into_a_protected_thread(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        bot, _ = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_channel_ids=("789",))
        )
        assert bot.runtime.settings.discord is not None
        bot.turn_queue.global_cap = 1
        bot.turn_queue.max_queued = 0
        bot.turn_queue.claim(uuid.uuid4())
        message = _make_thread_message(parent_id=789)

        await bot.on_message(message)

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        assert bot.turn_queue.in_flight() == 1

    @pytest.mark.parametrize("fetch_fails", [False, True], ids=["fetched", "fetch-failed"])
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_an_uncached_thread_parent_is_fetched_before_judging_its_category(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        fetch_fails: bool,
    ) -> None:
        """The parent's category is what's protected. An uncached parent is
        fetched; if the fetch fails, a category policy fails closed."""
        bot, _ = await self._bot_for(
            db_session, db_session_factory, TenantAccessPolicy(protected_category_ids=("4242",))
        )
        message = _make_thread_message(parent_id=789)
        thread = message.channel
        thread.parent = None  # pyright: ignore[reportAttributeAccessIssue]
        parent = MagicMock()
        parent.category_id = 4242
        thread.guild = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]
        thread.guild.fetch_channel = AsyncMock(  # pyright: ignore[reportAttributeAccessIssue]
            side_effect=discord.NotFound(MagicMock(status=404), "gone") if fetch_fails else None,
            return_value=parent,
        )

        await bot.on_message(message)

        thread.guild.fetch_channel.assert_awaited_once_with(789)  # pyright: ignore[reportAttributeAccessIssue]
        mock_resolve.assert_not_called()
        thread.send.assert_not_called()  # pyright: ignore[reportAttributeAccessIssue]


class TestProtectedChannelBeforeAnyNotice:
    """SYS-048 round 4: silence holds before readiness notices and when the
    policy can't be read; the category fetch happens only when needed."""

    @pytest.mark.parametrize(
        ("status", "archive"),
        [("pending", False), ("failed", False), ("ready", True)],
        ids=["pending", "failed", "archived"],
    )
    async def test_no_setup_notice_in_a_protected_channel_of_an_unready_tenant(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        status: str,
        archive: bool,
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await seed_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(protected_channel_ids=("789",)),
        )
        await db_session.commit()
        await set_provision_status(
            db_session_factory, tenant_id=tenant.id, status=status, archive=archive
        )
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_channel_message(channel_id=789)

        with patch.object(bot, "_ensure_provisioning", new=AsyncMock()) as ensure:
            await bot.on_message(message)

        ensure.assert_not_awaited()
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_failed_policy_read_stays_silent(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """A DB or pool failure while reading protection posts nothing -- not
        even an error -- into a channel whose safety is unknown."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await db_session.commit()
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_channel_message(channel_id=789)

        with patch(
            "daimon.core.turn.protection.load_access_policy",
            new=AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("pool gone"))),
        ):
            await bot.on_message(message)

        mock_resolve.assert_not_called()
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

    @pytest.mark.parametrize(
        ("policy", "fetches"),
        [
            (None, 0),
            (TenantAccessPolicy(protected_channel_ids=("elsewhere",)), 0),
            (TenantAccessPolicy(protected_category_ids=("other-cat",)), 1),
        ],
        ids=["no-policy", "no-category-policy", "category-policy-fetches-once"],
    )
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_an_uncached_parent_is_fetched_only_for_a_category_policy_and_once(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy | None,
        fetches: int,
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        if policy is not None:
            await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await allowance_limits.set_default_limit(
            db_session, tenant_id=tenant.id, amount=Decimal(0), now=datetime.now(UTC)
        )
        await db_session.commit()
        mock_resolve.return_value = _stub_resolved_config()
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_thread_message(parent_id=789)
        thread = message.channel
        parent = MagicMock(spec=discord.TextChannel)
        parent.category_id = 4242
        cached: dict[str, object] = {}
        thread.guild = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]
        thread.parent = None  # pyright: ignore[reportAttributeAccessIssue]
        thread.guild.fetch_channel = AsyncMock(return_value=parent)  # pyright: ignore[reportAttributeAccessIssue]

        def _cache(channel: object) -> None:
            cached["parent"] = channel
            thread.parent = channel  # pyright: ignore[reportAttributeAccessIssue]  # what guild._add_channel makes visible

        thread.guild._add_channel = MagicMock(side_effect=_cache)  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        assert thread.guild.fetch_channel.await_count == fetches, (  # pyright: ignore[reportAttributeAccessIssue]
            "fetch only when a category is protected, and never twice for one turn"
        )
        mock_resolve.assert_awaited_once()  # admitted past the protection gate


class TestProtectedChannelWhateverFails:
    """SYS-048 round 5: the may-post state is decided before anything else in
    on_message; whatever fails afterwards -- or while deciding it -- nothing
    is posted into a protected channel. A control proves the same failure
    still reaches an unprotected channel."""

    @pytest.mark.parametrize(
        "failure",
        [
            "liveness_read",
            "policy_read",
            "category_fetch_parent_protected",
            "category_fetch_category_policy",
            "provisioning",
        ],
    )
    async def test_nothing_is_posted_into_a_protected_target(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        failure: str,
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        policy = (
            TenantAccessPolicy(protected_category_ids=("4242",))
            if failure == "category_fetch_category_policy"
            else TenantAccessPolicy(
                protected_channel_ids=("789",), protected_category_ids=("4242",)
            )
        )
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()
        if failure == "provisioning":
            await set_provision_status(db_session_factory, tenant_id=tenant.id, status="pending")
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        db_error = OperationalError("SELECT", {}, Exception("pool gone"))

        if failure.startswith("category_fetch"):
            message = _make_thread_message(parent_id=789)
            posts = message.channel.send  # pyright: ignore[reportAttributeAccessIssue]
            message.channel.parent = None  # pyright: ignore[reportAttributeAccessIssue]
            message.channel.guild = MagicMock()  # pyright: ignore[reportAttributeAccessIssue]
            message.channel.guild.fetch_channel = AsyncMock(side_effect=OSError("reset"))  # pyright: ignore[reportAttributeAccessIssue]
        else:
            message = _make_channel_message(channel_id=789)
            message.channel.category_id = None  # pyright: ignore[reportAttributeAccessIssue]
            posts = message.channel.send  # pyright: ignore[reportAttributeAccessIssue]

        breakage = {
            "liveness_read": patch(
                "daimon.adapters.discord.bot.get_tenant_liveness",
                new=AsyncMock(side_effect=db_error),
            ),
            "policy_read": patch(
                "daimon.core.turn.protection.load_access_policy",
                new=AsyncMock(side_effect=db_error),
            ),
            "provisioning": patch.object(
                bot, "_ensure_provisioning", new=AsyncMock(side_effect=db_error)
            ),
        }.get(failure, contextlib.nullcontext())
        with breakage:
            await bot.on_message(message)

        posts.assert_not_called()  # pyright: ignore[reportUnknownMemberType]
        if not failure.startswith("category_fetch"):
            message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        if failure == "category_fetch_parent_protected":
            message.channel.guild.fetch_channel.assert_not_awaited()  # pyright: ignore[reportAttributeAccessIssue]

    async def test_an_unprotected_channel_still_gets_the_prologue_error(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await db_session.commit()
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_channel_message(channel_id=789)
        message.channel.category_id = None  # pyright: ignore[reportAttributeAccessIssue]

        with patch(
            "daimon.adapters.discord.bot.get_tenant_liveness",
            new=AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("pool gone"))),
        ):
            await bot.on_message(message)

        message.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]


class TestContinuationMayPost:
    """The bot hands its continuation dispatcher the access policy's may-post decision."""

    @pytest.mark.parametrize(
        ("policy", "fail_read", "expected"),
        [
            (None, False, True),
            (TenantAccessPolicy(protected_channel_ids=("789",)), False, False),
            (None, True, False),
        ],
        ids=["open", "protected-parent", "unknown"],
    )
    async def test_may_post_in_follows_the_policy(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        policy: TenantAccessPolicy | None,
        fail_read: bool,
        expected: bool,
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        if policy is not None:
            await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
        await db_session.commit()
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        thread = _make_thread_message(parent_id=789).channel

        breakage = (
            patch(
                "daimon.core.turn.protection.load_access_policy",
                new=AsyncMock(side_effect=OperationalError("SELECT", {}, Exception("gone"))),
            )
            if fail_read
            else contextlib.nullcontext()
        )
        with breakage:
            allowed = await bot._may_post_in(tenant_id=tenant.id, channel=thread)  # pyright: ignore[reportPrivateUsage]

        assert allowed is expected


class TestBillingAdmissionGate:
    """The spend gate at admission + billing posture wiring."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_over_monthly_limit_skips_turn(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """A person past their monthly limit gets no MA session and no turn."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        await allowance_limits.set_default_limit(
            db_session, tenant_id=tenant.id, amount=Decimal(0), now=datetime.now(UTC)
        )

        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()

        await bot.on_message(message)

        mock_create_session.assert_not_called()
        mock_run_turn.assert_not_called()
        message.create_thread.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        message.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        sent_text: str = "\n".join(
            component_text(message.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        assert (
            sent_text
            == "You've used your monthly limit.\n\nAsk the team running Daimon to raise it."
        )

    @patch("daimon.core.turn.admission.spend_gate", new_callable=AsyncMock)
    async def test_dm_no_gate_short_circuit(
        self,
        mock_gate: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """DM (message.guild is None) short-circuits in should_process_message
        BEFORE the gate is consulted. Regression guard: gate must not be called."""
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        message.guild = None  # DM

        await bot.on_message(message)

        mock_gate.assert_not_called()

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_billed_record_wired_with_session_model_id(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """billing passed to run_turn is Billed(record=...) with record bound to
        ma_session.id and ma_session.agent.model.id."""
        import functools as _functools

        from daimon.core.turn.posture import Billed

        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-usage")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message()
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 9999
        mock_thread.send = AsyncMock()
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        mock_run_turn.assert_called_once()
        call_kwargs = mock_run_turn.call_args.kwargs
        billing = call_kwargs["billing"]
        assert isinstance(billing, Billed), "billing should be Billed for a Discord turn"
        record = billing.record
        assert isinstance(record, _functools.partial), (
            "billing.record should be a functools.partial"
        )
        bound = record.keywords
        assert bound["tenant_id"] == tenant.id, "usage recording must bind tenant_id"
        assert bound["platform_user_id"] == "111", "platform_user_id should be bound"
        assert bound["managed_session_id"] == "sess-usage", (
            "managed_session_id should be ma_session.id"
        )
        assert bound["model_id"] == DEFAULT_MODEL_ID, "model_id should be ma_session.agent.model.id"


class TestResolverSelfHeal:
    """Real ma_resolver runs end-to-end; archived cached id self-heals to live tag-matched id."""

    @patch("daimon.core.turn.admission.reconcile_tenant_defaults", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_resolve_ids_tag_miss_wires_guild_tenant_id_and_public_url_into_self_heal(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_reconcile: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        tmp_path: Path,
    ) -> None:
        """G2 regression: when _resolve_ids fires a tag miss, the self-heal closure must
        pass (a) the MESSAGE's guild-derived tenant_id and (b) settings.mcp.public_url.

        Breaking the lambda (wrong tenant or dropped public_url) turns this test red.
        Fixes #130 secondary: alternating self-heals cannot flip the spec hash if every
        reconcile sees the same public_url that the guild-join seed used.
        """
        import re

        import httpx
        from daimon.core.ma_identity import derive_tenant_uuid
        from daimon.core.ma_resolver import new_resolver_cache
        from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response

        workspace_id = "123456"
        tenant = await make_tenant(db_session, platform="discord", workspace_id=workspace_id)
        await _setup_workspace_and_config(db_session, tenant.id)
        await db_session.commit()

        expected_tenant_id = derive_tenant_uuid(platform="discord", workspace_id=workspace_id)

        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id="sess-miss-heal")

        live_agent = ma_agent(id="ag_miss_live", tenant_id=tenant.id).model_dump(mode="json")
        live_env = ma_environment(id="env_miss_live", tenant_id=tenant.id).model_dump(mode="json")

        # Stateful list handlers: return empty (tag miss) until reconcile fires, then live.
        agent_applied: list[bool] = [False]
        env_applied: list[bool] = [False]

        def agent_list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
            if agent_applied[0]:
                return list_response([live_agent])
            return list_response([])

        def env_list_handler(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
            if env_applied[0]:
                return list_response([live_env])
            return list_response([])

        # reconcile_tenant_defaults side_effect: flip both applied flags so the
        # retry-list handlers return live payloads on the next lookup.
        async def reconcile_side_effect(*_args: object, **kwargs: object) -> None:
            agent_applied[0] = True
            env_applied[0] = True

        mock_reconcile.side_effect = reconcile_side_effect

        router = MARouter()
        router.add(
            "GET",
            r"/v1/agents/ag_miss_live",
            lambda req, _m: httpx.Response(200, json=live_agent),
        )
        router.add(
            "GET",
            r"/v1/environments/env_miss_live",
            lambda req, _m: httpx.Response(200, json=live_env),
        )
        router.add("GET", r"/v1/agents", agent_list_handler)
        router.add("GET", r"/v1/environments", env_list_handler)

        anthropic = build_fake_anthropic(router.dispatch)
        settings = mock_settings()
        # Plain string on the MagicMock: bot.py applies str(), identity on str — assertion stays literal.
        settings.mcp.public_url = "https://example.test/mcp"
        settings.defaults_root = tmp_path
        settings.billing.markup = Decimal("1.0")
        settings.billing.signup_credit = Decimal("0")
        discord_settings = MagicMock()
        discord_settings.max_concurrent_turns_per_tenant = 100
        discord_settings.thread_open_notice_after_s = 3.0
        settings.discord = discord_settings
        settings.thread_naming = ThreadNamingSettings(enabled=False)
        resolver_cache = new_resolver_cache()
        deployment_default = DeploymentDefault()
        runtime = discord_runtime(
            settings=settings,
            anthropic=anthropic,
            sessionmaker=db_session_factory,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            turn_deps=_make_turn_deps(
                settings,
                anthropic,
                db_session_factory,
                resolver_cache=resolver_cache,
                deployment_default=deployment_default,
            ),
        )

        bot = make_bot(runtime)
        message = _make_channel_message()
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 8888
        mock_thread.send = AsyncMock()
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        assert mock_reconcile.await_count >= 1, "tag miss must fire the self-heal reconcile"
        for call in mock_reconcile.await_args_list:
            call_kwargs = call.kwargs
            assert call_kwargs["tenant_id"] == expected_tenant_id, (
                "self-heal closure must reconcile the MESSAGE's guild tenant, not any other"
            )
            assert call_kwargs["public_url"] == "https://example.test/mcp", (
                "self-heal closure must thread settings.mcp.public_url — spec-hash flip-flop guard, #130"
            )


class TestSessionReuse:
    """SC-1 and SC-4: session-per-thread reuse + 404 recreate."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.adapters.discord.bot.build_delta_xml", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_queued_thread_mentions_include_every_merged_message_in_user_turn(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_build_delta: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """The drain's content override must reach a reused thread session."""
        from daimon.core.stores.identity import get_or_create_platform_principal

        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        principal = await get_or_create_platform_principal(
            db_session, tenant_id=tenant.id, platform="discord", external_id="111"
        )
        await db_session.commit()
        async with db_session_factory() as seed_session:
            snapshot = _snapshot_of(ma_session(id="sesn_queued_existing"))
            await new_thread_session(
                seed_session,
                ma_agent_id="ag_test",
                tenant_id=tenant.id,
                thread_id="5555",
                account_id=principal.account_id,
                ma_session_id="sesn_queued_existing",
                budget_channel_id="789",
                watermark_message_id="111222333",
                effective_config=snapshot,
                identity_fingerprint=fingerprint_identity(snapshot),
                mutable_fingerprint=fingerprint_mutable(snapshot),
            )
            await seed_session.commit()

        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        async def delta_with_query(*_args: object, **kwargs: object) -> tuple[str, list[object]]:
            query = kwargs.get("query_text") or "first queued question"
            return (
                f"<context><thread_delta></thread_delta></context>\n\n<user_query>{query}</user_query>",
                [],
            )

        mock_build_delta.side_effect = delta_with_query
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_thread_message(thread_id=5555)
        message.channel.send.return_value.id = 888999000

        await bot._handle_mention(
            message,
            "123456",
            tenant.id,
            content_override="first queued question\n\nsecond queued question",
        )

        mock_create_session.assert_not_called()
        mock_run_turn.assert_called_once()
        assert mock_build_delta.call_args.kwargs["query_text"] == (
            "first queued question\n\nsecond queued question"
        )
        assert "second queued question" in mock_run_turn.call_args.kwargs["user_message"]

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_first_thread_mention_creates_and_persists_mapping_and_watermark(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_build_xml: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """SC-1: first thread mention creates a session, persists the mapping row,
        and writes the watermark after a successful turn."""
        from daimon.core.stores.identity import get_or_create_platform_principal
        from daimon.core.stores.thread_sessions import get_live_thread_session

        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        # Pre-create the principal so account_id is deterministic for the verification query.
        pre_principal = await get_or_create_platform_principal(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            external_id="111",  # matches _make_thread_message default author_id
        )
        await db_session.commit()

        new_session_id = "sesn_new_first_001"
        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id=new_session_id)
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        mock_build_xml.return_value = (
            "<context><thread_history></thread_history></context>\n\n<user_query>hi</user_query>",
            [],
        )

        # Wire the lifecycle's final_message_id by mocking send to return a message with id.
        bot_reply_msg = MagicMock(spec=discord.Message)
        bot_reply_msg.id = 777888999

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_thread_message(thread_id=5556)

        # Inject the fake reply message so lifecycle.final_message_id is not None.
        # We patch the thread.send to return the mock message so the embed send captures it.
        thread_mock = message.channel
        thread_mock.send = AsyncMock(return_value=bot_reply_msg)

        await bot.on_message(message)

        mock_create_session.assert_called_once()
        mock_run_turn.assert_called_once()
        call_kwargs = mock_run_turn.call_args.kwargs
        assert call_kwargs["session_id"] == new_session_id, (
            "run_turn must receive the newly created ma_session_id"
        )

        # Verify a thread_sessions row was persisted (keyed by the caller's account_id).
        async with db_session_factory() as verify_session:
            row = await get_live_thread_session(
                verify_session,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="5556",
                account_id=pre_principal.account_id,
            )
        assert row is not None, "thread_sessions row must be created after first mention"
        assert row.ma_session_id == new_session_id, (
            "persisted row must store the created ma_session_id"
        )

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.adapters.discord.bot.build_context_xml", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_dead_session_404_recreates_and_marks_old_row_dead(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_build_xml: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """SC-4: when the first run_turn returns a 404 dead-session error, the bot
        marks the old row dead, creates a new session, inserts a new live row, and
        re-runs with full history. The second run succeeds."""
        import httpx
        from daimon.core.errors import TurnError
        from daimon.core.stores.identity import get_or_create_platform_principal
        from daimon.core.stores.thread_sessions import (
            get_live_thread_session,
        )
        from daimon.core.turn.state import TurnState

        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        # Pre-create the principal so account_id is known for both seed and verify.
        principal = await get_or_create_platform_principal(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            external_id="111",  # matches _make_thread_message default author_id
        )
        await db_session.commit()

        # Seed a live row for the thread.
        old_session_id = "sesn_old_dead_001"
        async with db_session_factory() as seed_session:
            snapshot = _snapshot_of(ma_session(id=old_session_id))
            await new_thread_session(
                seed_session,
                ma_agent_id="ag_test",
                tenant_id=tenant.id,
                thread_id="5557",
                account_id=principal.account_id,
                ma_session_id=old_session_id,
                budget_channel_id="789",
                watermark_message_id="100",
                effective_config=snapshot,
                identity_fingerprint=fingerprint_identity(snapshot),
                mutable_fingerprint=fingerprint_mutable(snapshot),
            )
            await seed_session.commit()

        new_session_id = "sesn_new_recreated_001"
        mock_resolve.return_value = _stub_resolved_config()
        mock_create_session.return_value = ma_session(id=new_session_id)
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        mock_build_xml.return_value = (
            "<context><thread_history></thread_history></context>\n\n<user_query>hi</user_query>",
            [],
        )

        # Build a real APIStatusError with status_code == 404.
        fake_request = MagicMock(spec=httpx.Request)
        fake_response = httpx.Response(404, json={"type": "not_found_error", "message": "gone"})
        fake_response.request = fake_request
        dead_cause = _anthropic.APIStatusError(
            "Session not found", response=fake_response, body={"type": "not_found_error"}
        )
        dead_state = TurnState(
            error=TurnError(kind="upstream", message="Session not found", cause=dead_cause)
        )
        success_state = TurnState()

        # First call returns dead state; second call returns success.
        mock_run_turn.side_effect = [dead_state, success_state]

        runtime = _make_runtime(tenant.id, db_session_factory)
        bot = make_bot(runtime)
        message = _make_thread_message(thread_id=5557)
        card = MagicMock(spec=discord.Message)
        card.id = 777888999
        message.channel.send = AsyncMock(return_value=card)

        await bot.on_message(message)

        assert mock_run_turn.call_count == 2, (
            "run_turn must be called twice: first attempt (dead) + recreate retry (success)"
        )
        assert all(
            "777888999" in call.kwargs["excluded_message_ids"]
            for call in mock_build_xml.await_args_list
        ), "the reseed keeps the turn's own status card out of history like the first build"
        assert mock_build_xml.await_count == 1, "the delta turn built none; only the reseed did"
        # Second run_turn must use the new session id.
        second_call_kwargs = mock_run_turn.call_args_list[1].kwargs
        assert second_call_kwargs["session_id"] == new_session_id, (
            "recreate retry must use the new session id"
        )
        # The second user_message must be full history (not delta).
        assert "<thread_history>" in second_call_kwargs["user_message"], (
            "recreate retry must re-seed with full history, not delta"
        )
        # create_session must have been called once for the recreate.
        mock_create_session.assert_called_once()

        # Old row must be dead; a new live row must exist (keyed to the caller's account).
        async with db_session_factory() as verify_session:
            live_row = await get_live_thread_session(
                verify_session,
                tenant_id=tenant.id,
                platform="discord",
                thread_id="5557",
                account_id=principal.account_id,
            )
        assert live_row is not None, "a new live row must exist after recreate"
        assert live_row.ma_session_id == new_session_id, (
            "new live row must store the recreated session id"
        )


class TestUnpromptedAdmission:
    """An unprompted (organic thread participation) turn that fails admission
    posts nothing: the notice a mention earns would otherwise be reposted on
    every quiet burst in the thread."""

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_missing_config_is_silent_when_unprompted(
        self,
        mock_resolve: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        mock_resolve.return_value = _stub_resolved_config(agent_name=None, environment_name=None)
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        message = _make_thread_message(content="what about the residuals?")

        await bot._orchestrate(message, "123456", tenant.id, unprompted=True)  # pyright: ignore[reportPrivateUsage]

        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_depleted_balance_is_silent_when_unprompted_but_not_for_a_mention(
        self,
        mock_resolve: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        # No ledger entry: the balance gate denies.
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))

        unprompted = _make_thread_message(content="and the priors?")
        await bot._orchestrate(unprompted, "123456", tenant.id, unprompted=True)  # pyright: ignore[reportPrivateUsage]
        unprompted.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

        mention = _make_thread_message()
        await bot._orchestrate(mention, "123456", tenant.id)  # pyright: ignore[reportPrivateUsage]
        mention.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        sent: str = "\n".join(
            component_text(mention.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        assert "credit" in sent.lower(), "a mention still gets the depleted-credit notice"

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_exhausted_channel_budget_is_silent_when_unprompted_but_not_for_a_mention(
        self,
        mock_resolve: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await tenant_ledger.insert_entry(
            db_session,
            tenant_id=tenant.id,
            delta_usd=Decimal("10"),
            reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )
        await make_channel_budget(db_session, tenant=tenant, channel_id="789", limit_usd=Decimal(0))
        await db_session.commit()
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))

        unprompted = _make_thread_message(content="and the priors?")
        await bot._orchestrate(unprompted, "123456", tenant.id, unprompted=True)  # pyright: ignore[reportPrivateUsage]
        unprompted.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]

        mention = _make_thread_message()
        await bot._orchestrate(mention, "123456", tenant.id)  # pyright: ignore[reportPrivateUsage]
        mention.channel.send.assert_called_once()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        sent: str = "\n".join(
            component_text(mention.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue, reportUnknownVariableType]
        assert "budget is used up" in sent, "a mention gets the channel budget notice"


class TestOverCapQueue:
    """Over a cap a mention posts the ordinary card and waits behind it."""

    async def _queued_turn(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> tuple[DaimonBot, TurnTicket, MagicMock, MagicMock, asyncio.Task[None]]:
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        bot.turn_queue.global_cap = 1
        held = bot.turn_queue.claim(uuid.uuid4())  # another guild's turn holds the only slot
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4242
        card.webhook_id = None
        card.edit = AsyncMock(return_value=card)
        thread = MagicMock(spec=discord.Thread)
        thread.id = 9999
        thread.send = AsyncMock(return_value=card)
        message.create_thread = AsyncMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
        turn = asyncio.create_task(bot.on_message(message))
        for _ in range(200):
            if thread.send.await_count:
                break
            await asyncio.sleep(0.01)
        assert thread.send.await_count, "the card is posted while the turn waits"
        assert bot.turn_queue.depth() == 1
        message.channel.send.assert_not_called()  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
        return bot, held, thread, card, turn

    @staticmethod
    def _card_texts(card: MagicMock) -> list[str]:
        return [str(c.kwargs.get("content")) for c in card.edit.await_args_list]

    @staticmethod
    def _card_words(card: MagicMock) -> list[str]:
        return [
            "\n".join(component_text(c.kwargs["view"].to_components()))
            for c in card.edit.await_args_list
            if c.kwargs.get("view")
        ]

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_queued_mention_shows_the_ordinary_card_and_starts_on_a_free_slot(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        mock_create_session.return_value = ma_session(id="sess-queued")
        bot, held, thread, _card, turn = await self._queued_turn(db_session, db_session_factory)

        card_text: str = "\n".join(
            component_text(thread.send.await_args.kwargs["view"].to_components())
        )
        assert card_text.startswith("**Working on it…**"), (
            "the same card as any turn; no queue words"
        )
        assert "slot" not in card_text.lower()
        await asyncio.sleep(0.05)
        mock_create_session.assert_not_called()

        held.release()  # the other guild's turn ends: the queued one starts
        await asyncio.wait_for(turn, 5)
        mock_create_session.assert_awaited_once()
        assert bot.turn_queue.depth() == 0
        assert bot.turn_queue.in_flight() == 0

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_stop_while_queued_ends_the_card_as_stopped_and_never_starts(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        bot, held, thread, card, turn = await self._queued_turn(db_session, db_session_factory)

        view = thread.send.await_args.kwargs["view"]
        assert isinstance(view, CancelView)
        view._cancel.set()  # pyright: ignore[reportPrivateUsage]  # the Stop click
        await asyncio.wait_for(turn, 5)

        (words,) = self._card_words(card)
        assert words == "### Stopped.\nSend a message to start again.", (
            "a stop while queued ends the card on the Stopped card, not plain text"
        )
        assert self._card_texts(card) == ["None"], "no plain content beside the card"
        assert bot.turn_queue.depth() == 0
        held.release()
        await asyncio.sleep(0.05)
        mock_create_session.assert_not_called()
        assert bot.turn_queue.in_flight() == 0

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_the_max_wait_ends_the_card_with_the_ordinary_error(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
        await _setup_workspace_and_config(db_session, tenant.id)
        bot = make_bot(_make_runtime(tenant.id, db_session_factory))
        bot.turn_queue.global_cap = 1
        bot.turn_queue.max_wait_s = 0.05
        bot.turn_queue.claim(uuid.uuid4())
        message = _make_channel_message()
        card = MagicMock(spec=discord.Message)
        card.id = 4243
        card.edit = AsyncMock(return_value=card)
        thread = MagicMock(spec=discord.Thread)
        thread.id = 9998
        thread.send = AsyncMock(return_value=card)
        message.create_thread = AsyncMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

        await asyncio.wait_for(bot.on_message(message), 5)

        (words,) = self._card_words(card)
        assert words == "Something went wrong. Mention me to try again.", (
            "the max wait ends the card with the ordinary error"
        )
        mock_create_session.assert_not_called()
        assert bot.turn_queue.depth() == 0
        assert bot.turn_queue.in_flight() == 1, "only the other guild's turn holds a slot"

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_a_restart_retires_a_queued_card_like_any_orphan(
        self,
        mock_resolve: AsyncMock,
        mock_create_session: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        mock_resolve.return_value = _stub_resolved_config()
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"
        bot, _held, _thread, card, turn = await self._queued_turn(db_session, db_session_factory)
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id="123456")

        # The process dies with the turn still queued; a new one boots.
        restarted = make_bot(_make_runtime(tenant_id, db_session_factory))
        restarted_thread = MagicMock(spec=discord.Thread)
        restarted_thread.fetch_message = AsyncMock(return_value=card)
        restarted.get_channel = MagicMock(return_value=restarted_thread)  # pyright: ignore[reportAttributeAccessIssue]
        restarted.wait_until_ready = AsyncMock()  # pyright: ignore[reportAttributeAccessIssue]
        intents: list[TurnCardIntentRow] = []
        for _ in range(100):  # the card's id commits just after its post
            async with db_session_factory() as session:
                intents = await list_recoverable_turn_card_intents(session, platform="discord")
            if intents and intents[0].message_id is not None:
                break
            await asyncio.sleep(0.01)
        (intent,) = intents
        assert intent.message_id == str(card.id), "the queued card is recorded like any other"
        # What the boot sweep runs for each recoverable intent. The card's Stop
        # button carries the intent id; a mock message has no components.
        with patch(
            "daimon.adapters.discord.turn_card_recovery.turn_card_ids_from_message",
            return_value=frozenset({intent.id}),
        ):
            await restarted._reconcile_turn_card_intent(intent)  # pyright: ignore[reportPrivateUsage]

        words = [_card_words(call.kwargs) for call in card.edit.await_args_list]
        assert any("Daimon restarted before this request finished." in text for text in words)
        turn.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await turn
        mock_create_session.assert_not_called()
        assert bot.turn_queue.depth() == 0

    @pytest.mark.parametrize("exit_kind", ["stop", "timeout", "grant"])
    async def test_a_slow_hourglass_add_never_holds_up_the_wait(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
        exit_kind: str,
    ) -> None:
        gate = asyncio.Event()
        async with _over_cap_turn(
            db_session,
            db_session_factory,
            add_gate=gate,
            max_wait_s=1.0 if exit_kind == "timeout" else 300,
        ) as ctx:
            if exit_kind == "stop":
                ctx.stop()
            elif exit_kind == "grant":
                assert ctx.held is not None
                ctx.held.release()
            await asyncio.wait_for(ctx.turn, 5)  # while the ⌛ PUT is still pending
            assert ctx.calls == [("+", "👀"), ("+", "⌛"), ("-", "👀")]
            if exit_kind == "grant":
                ctx.create_session.assert_awaited_once()
            else:
                assert ctx.card.edit.await_count, "the card ends without waiting on the reaction"
                ctx.create_session.assert_not_called()
            assert ctx.bot.turn_queue.depth() == 0
            gate.set()
            await _settle_background(ctx.bot)
            assert ctx.calls[-1] == ("-", "⌛"), "the remove waits for the add, so ⌛ never sticks"

    async def test_a_slow_hourglass_remove_never_holds_a_granted_slot(
        self,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        gate = asyncio.Event()
        async with _over_cap_turn(db_session, db_session_factory, remove_gate=gate) as ctx:
            assert ctx.held is not None
            ctx.held.release()
            await asyncio.wait_for(ctx.turn, 5)  # while the ⌛ DELETE is still pending
            ctx.create_session.assert_awaited_once()
            assert ("-", "⌛") in ctx.calls
            assert ctx.bot.turn_queue.in_flight() == 0
            gate.set()
            await _settle_background(ctx.bot)


@pytest.mark.parametrize("lost", [True, False])
async def test_the_card_of_a_turn_that_did_not_run_is_not_ended_after_a_loss(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    lost: bool,
) -> None:
    """Discord limits the edit, and the process loses its messages in that pause."""
    async with (
        _over_cap_turn(db_session, db_session_factory) as ctx,
        wired(ctx.bot, monkeypatch) as wire,
    ):
        owns = [True]
        ctx.bot.may_show_failure = lambda: owns[0]  # type: ignore[method-assign]
        ctx.card.edit.side_effect = wire.edit
        wire.failures = [429]
        if lost:
            wire.then = lambda: owns.__setitem__(0, False)
        ctx.stop()
        async with hang_limit("the stopped turn"):
            await ctx.turn
        assert wire.asked == ["PATCH"] * (1 if lost else 2)


def _give_thread(message: discord.Message, *, thread_id: int, card_id: int) -> MagicMock:
    card = MagicMock(spec=discord.Message)
    card.id = card_id
    card.webhook_id = None
    card.edit = AsyncMock(return_value=card)
    thread = MagicMock(spec=discord.Thread)
    thread.id = thread_id
    thread.send = AsyncMock(return_value=card)
    message.create_thread = AsyncMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    return thread


async def _until(check: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not check():
            await asyncio.sleep(0.01)


async def _settle_background(bot: DaimonBot) -> None:
    while tasks := tuple(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)


@dataclass
class _OverCapTurn:
    bot: DaimonBot
    held: TurnTicket | None
    thread: MagicMock
    card: MagicMock
    turn: asyncio.Task[None]
    calls: list[tuple[str, str]]
    create_session: AsyncMock

    def stop(self) -> None:
        view = self.thread.send.await_args.kwargs["view"]
        assert isinstance(view, CancelView)
        view._cancel.set()  # pyright: ignore[reportPrivateUsage]  # the Stop click


@contextlib.asynccontextmanager
async def _over_cap_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    queued: bool = True,
    max_wait_s: float = 300,
    add_gate: asyncio.Event | None = None,
    remove_gate: asyncio.Event | None = None,
    add_fails: bool = False,
) -> AsyncIterator[_OverCapTurn]:
    """A channel mention behind the only (process-wide) slot, with a scriptable reaction transport."""
    tenant = await make_tenant(db_session, platform="discord", workspace_id="123456")
    await _reactions_off(db_session_factory, tenant.id)
    await _setup_workspace_and_config(db_session, tenant.id)
    bot = make_bot(_make_runtime(tenant.id, db_session_factory))
    bot.turn_queue.global_cap = 1
    bot.turn_queue.max_wait_s = max_wait_s
    held = bot.turn_queue.claim(uuid.uuid4()) if queued else None
    message = _make_channel_message()
    thread = _give_thread(message, thread_id=8999, card_id=8242)
    calls: list[tuple[str, str]] = []

    async def add(emoji: str) -> None:
        calls.append(("+", emoji))
        if emoji == "⌛":
            if add_gate is not None:
                await add_gate.wait()
            if add_fails:
                raise RuntimeError("reaction failed")

    async def remove(emoji: str, _user: object) -> None:
        calls.append(("-", emoji))
        if emoji == "⌛" and remove_gate is not None:
            await remove_gate.wait()

    message.add_reaction = AsyncMock(side_effect=add)  # pyright: ignore[reportAttributeAccessIssue]
    message.remove_reaction = AsyncMock(side_effect=remove)  # pyright: ignore[reportAttributeAccessIssue]
    create_session = AsyncMock(return_value=ma_session(id="sess-over-cap"))
    with (
        patch(
            "daimon.core.turn.admission.resolve_config",
            AsyncMock(return_value=_stub_resolved_config()),
        ),
        patch("daimon.core.turn.admission.resolve_agent", AsyncMock(return_value="ag_test")),
        patch("daimon.core.turn.admission.resolve_environment", AsyncMock(return_value="env_test")),
        patch("daimon.core.turn.prepare.create_session", create_session),
        patch("daimon.core.turn.run.run_turn", AsyncMock(return_value=MagicMock())),
    ):
        turn = asyncio.create_task(bot.on_message(message))
        try:
            if queued:
                await _until(lambda: ("+", "⌛") in calls)
            else:
                await asyncio.wait_for(asyncio.shield(turn), 5)
            yield _OverCapTurn(
                bot,
                held,
                thread,
                cast("MagicMock", thread.send.return_value),
                turn,
                calls,
                create_session,
            )
        finally:
            for gate in (add_gate, remove_gate):
                if gate is not None:
                    gate.set()
            if not turn.done():
                turn.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(turn, 5)
            await _settle_background(bot)
            if held is not None:
                held.release()
