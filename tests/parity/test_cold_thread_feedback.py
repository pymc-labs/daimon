"""A cold Discord or Slack thread creates its session once, with its feedback sent first."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock, patch

import daimon.testing.turn_router as turn_router
import httpx
import pytest
from aioresponses import aioresponses as AioResponsesMock
from cryptography.fernet import Fernet
from daimon.adapters.slack.app import SlackApp
from daimon.core.config import McpSettings
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.membership import Membership
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.factories import make_ledger_entry, make_tenant
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import combine_handlers, make_fake_memory_store_handler
from mux.testing.drivers.anthropic.ma_models import ma_session

from .drivers import discord_driver, slack_driver

NOW = datetime(2026, 10, 9, tzinfo=UTC)

# The goldens record the plain card, reactions and in-place answer the chat defaults left.
pytestmark = pytest.mark.usefixtures("plain_cards")


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_cold_thread_feedback_before_session_create(
    platform: Literal["discord", "slack"],
    db_session: Any,
    db_session_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module: Any = {"discord": discord_driver, "slack": slack_driver}[platform]
    driver: Any = getattr(module, f"{platform.title()}Driver")()
    workspace = "900001001" if platform == "discord" else "T900001001"
    user = "555000111" if platform == "discord" else "U555000111"
    channel = "100000" if platform == "discord" else "C100000"
    tenant = await make_tenant(db_session, platform=platform, workspace_id=workspace)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("100"))
    await db_session.commit()
    router = build_turn_router(str(tenant.id), session_id="sess_cold_thread")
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
