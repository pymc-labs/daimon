"""Drive cold platform entry points and DM delivery with existing fake builders."""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import httpx
import pytest
from aioresponses import aioresponses as AioResponsesMock
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.commands.direct_messages import DirectMessageCog
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.slack.app import SlackApp
from daimon.core.config import McpSettings, OutboundSettings, TurnQueueSettings
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.membership import Membership
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.turn import driver as turn_driver
from daimon.core.turn.ceiling import CEILING_MESSAGE
from daimon.core.turn.posture import BillingExempt
from daimon.core.turn.termination import TerminationReason
from daimon.testing.effect_recorder import FakeClock
from daimon.testing.factories import make_ledger_entry, make_tenant
from daimon.testing.settings_mock import PLAIN_CARDS, mock_settings
from daimon.testing.turn_fakes import BlockForever, FakeAnthropic, RecordingLifecycle
from daimon.testing.turn_router import build_turn_router
from http_turn import EventBytes, HttpTurnFixtures
from mux.testing.drivers.anthropic.ma import combine_handlers, make_fake_memory_store_handler
from mux.testing.drivers.anthropic.ma_models import ma_session

NOW = datetime(2026, 10, 9, tzinfo=UTC)

# The goldens record the plain card, reactions and in-place answer the chat defaults left.
pytestmark = pytest.mark.usefixtures("plain_cards")


async def test_ceiling_after_http_setup_closes_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """A virtual deadline expires only after actual SDK setup and first body read.

    The timeout provider cancels and drains the awaited coroutine exactly as
    wait_for does. The production driver owns ceiling classification/delivery.
    No race against SDK import latency or machine wall-clock scheduling exists.
    """
    if "oracle_plugin" not in sys.modules:
        HttpTurnFixtures(monkeypatch)
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [[BlockForever()]]
    lifecycle = RecordingLifecycle()
    clock = FakeClock(NOW)
    reading = asyncio.Event()
    original_iteration = EventBytes.__aiter__

    async def read_started(self: EventBytes) -> AsyncIterator[bytes]:
        reading.set()
        async for chunk in original_iteration(self):
            yield chunk

    monkeypatch.setattr(EventBytes, "__aiter__", read_started)
    original_asyncio = cast(Any, turn_driver).asyncio
    timeout_calls: list[float] = []

    class DeadlineClock:
        def __getattr__(self, name: str) -> Any:
            return getattr(original_asyncio, name)

        async def wait_for(self, coroutine: Any, *, timeout: float) -> Any:
            timeout_calls.append(timeout)
            task = asyncio.create_task(coroutine)
            ready = asyncio.create_task(reading.wait())
            try:
                done, _ = await asyncio.wait({task, ready}, return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    return task.result()
                clock.advance(timeout)
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
                raise TimeoutError
            finally:
                ready.cancel()
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await ready
                with suppress(asyncio.CancelledError):
                    await task

    monkeypatch.setattr(turn_driver, "asyncio", DeadlineClock())
    final = await asyncio.wait_for(
        turn_driver.run_turn(
            anthropic=cast(AsyncAnthropic, fake),
            session_id="sess_ceiling",
            user_message="hi",
            lifecycle=lifecycle,
            cancel=asyncio.Event(),
            billing=BillingExempt(reason="cli-operator-run"),
            now=clock.now,
            deadline=NOW + timedelta(seconds=60),
        ),
        timeout=30,
    )
    assert timeout_calls == [60]
    assert clock.current == NOW + timedelta(seconds=60)
    assert final.error is not None and final.error.kind == "ceiling"
    assert final.error.message == CEILING_MESSAGE
    assert final.termination == TerminationReason.CEILING
    assert len(lifecycle.terminal_failures) == 1
    assert lifecycle.terminal_success == []
    assert fake.beta.sessions.events.stream_calls == 1
    assert fake.beta.sessions.events.streams[0].closed
    assert len(fake.beta.sessions.events.sent_events) == 1
    assert not [
        task
        for task in asyncio.all_tasks()
        if task.get_name() in {"turn.stream_open", "turn.send_initial", "turn.stream_next"}
        and not task.done()
    ]


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_cold_thread_feedback_before_session_create(
    platform: Literal["discord", "slack"],
    db_session: Any,
    db_session_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module: Any = importlib.import_module(f"parity.drivers.{platform}_driver")
    driver: Any = getattr(module, f"{platform.title()}Driver")()
    workspace = "900001001" if platform == "discord" else "T900001001"
    user = "555000111" if platform == "discord" else "U555000111"
    channel = "100000" if platform == "discord" else "C100000"
    tenant = await make_tenant(db_session, platform=platform, workspace_id=workspace)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("100"))
    await db_session.commit()
    router = build_turn_router(str(tenant.id), session_id="sess_cold_thread")
    turn_router: Any = importlib.import_module("daimon.testing.turn_router")
    original_events = turn_router.turn_events

    def dated_events(**kwargs: Any) -> Any:
        return original_events(**kwargs, now=NOW - timedelta(seconds=90))

    monkeypatch.setattr(turn_router, "turn_events", dated_events)
    created: list[dict[str, Any]] = []

    def create(request: httpx.Request, match: Any) -> httpx.Response:
        body = json.loads(request.content)
        created.append(body)
        session = ma_session(
            id="sess_cold_thread",
            agent_id="ag_parity_test",
            environment_id="env_parity_test",
            resources=body.get("resources", []),
            metadata=body.get("metadata", {}),
        )
        router.add_session(session, with_archive=True)
        return httpx.Response(200, json=session.model_dump(mode="json"))

    router.add("POST", r"/v1/sessions", create)
    boundary = SimpleNamespace(
        dispatch=combine_handlers(make_fake_memory_store_handler(), router.dispatch)
    )
    if platform == "discord":
        runtime = driver._make_runtime(db_session_factory, boundary)
    else:
        key = Fernet.generate_key().decode()
        fernet = build_multifernet((key,))
        async with db_session_factory() as session:
            await upsert_slack_bot_token(
                session,
                team_id=workspace,
                encrypted_token=encrypt_token(fernet, "xoxb-parity-test"),
            )
            await session.commit()
        runtime = driver._make_runtime(db_session_factory, boundary, fernet_key=key)
    async with db_session_factory() as session:
        await set_feature_value(
            session,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="completion_pings",
            value="on",
            set_by=None,
            surface="cli",
        )
        await session.commit()
    if platform == "slack":
        await driver.set_no_request_channel(db_session_factory, tenant.id)
    deps = replace(
        runtime.turn_deps,
        defaults_root=Path("/nonexistent"),
        mcp=McpSettings(),
        public_url=None,
        github_fallback_pat=None,
        github_app_id=None,
        github_app_private_key=None,
        agent_github_app=None,
    )
    runtime = replace(runtime, turn_deps=deps)
    if platform == "discord":
        bot = driver._make_bot(runtime)
        bot.membership_resolver.members[user] = Membership(is_member=True)
        message = driver._make_message(
            workspace_id=workspace, channel_id=channel, user_id=user, text="cold hello"
        )
        message.id = 12345
        message.remove_reaction = AsyncMock(return_value=None)
        message.guild.me = SimpleNamespace(id=999)
        with patch(
            "daimon.adapters.discord.bot.build_context_xml",
            return_value=("<user_query>cold hello</user_query>", []),
        ):
            await bot.on_message(message)
    else:
        app: Any = SlackApp(runtime=runtime)
        with AioResponsesMock() as mock:
            module._register_slack_defaults(mock, team_id=workspace)
            await app._handle_app_mention(
                {
                    "type": "app_mention",
                    "channel": channel,
                    "event_ts": "1791504000.000000",
                    "ts": "1791504000.000000",
                    "user": user,
                    "text": "<@U_BOT> cold hello",
                },
                team_id=workspace,
            )
    assert len(created) == 1


async def test_dm_reply_delivery_and_deduplication(
    db_session: Any, db_session_factory: Any
) -> None:
    existing: Any = importlib.import_module("integration.test_direct_messages")
    tenant, deps, admission, _sent, streams, created = await existing._setup(
        db_session, db_session_factory
    )
    await existing._start(tenant, deps, admission)
    settings = mock_settings(**PLAIN_CARDS, dm_debounce_seconds="0")
    settings.outbound = OutboundSettings()
    settings.discord.max_concurrent_turns = 10
    settings.turn_queue = TurnQueueSettings()
    runtime = DiscordRuntime(
        settings=settings,
        anthropic=deps.anthropic,
        sessionmaker=db_session_factory,
        notebook_rate_limiter=MagicMock(),
        billing_config=None,
        deployment_default=deps.deployment_default,
        resolver_cache=deps.resolver_cache,
        turn_deps=deps,
    )
    bot: Any = DaimonBot(runtime=runtime, intents=discord.Intents.default())
    bot.runtime = replace(bot.runtime, turn_deps=deps)
    guild = MagicMock(spec=discord.Guild)
    guild.owner_id = 1
    member = MagicMock(spec=discord.Member)
    member.id = 42
    member.roles = []
    member.guild_permissions.administrator = False
    member.guild_permissions.manage_guild = False
    guild.fetch_member = AsyncMock(return_value=member)
    channel = MagicMock(spec=discord.DMChannel)
    channel.id = "dm-42"
    sent = MagicMock(spec=discord.Message)
    sent.id = 4200
    sent.channel = channel
    sent.edit = AsyncMock(return_value=sent)
    channel.send = AsyncMock(return_value=sent)

    @asynccontextmanager
    async def typing() -> AsyncIterator[None]:
        yield

    channel.typing = typing

    def message(message_id: int, content: str) -> Any:
        result = MagicMock(spec=discord.Message)
        result.author.bot = False
        result.author.id = 42
        result.channel = channel
        result.id = message_id
        result.content = content
        return result

    with patch.object(bot, "get_guild", return_value=guild):
        cog = DirectMessageCog(bot)
        await cog.on_message(message(1, "private first question"))
        await cog.on_message(message(2, "private follow-up"))
        await cog.on_message(message(2, "private follow-up"))
    assert len(streams) == 2
    assert len(created) == 1
    assert channel.send.await_count == 4, "each of the two turns: its card, then its answer"
    assert bot.turn_queue.in_flight() == 0
    assert bot.turn_queue.depth() == 0
