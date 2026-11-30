"""Workflow cards on Discord: the confirmation reads back as shown and the follower edits."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast

import discord
import pytest
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.workflow_cards import (
    WorkflowCardControl,
    card_editor,
    card_text,
    web_at,
)
from daimon.core.config import WebSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.workflows import chat_cards
from daimon.core.workflows.chat_cards import ChatPlace
from daimon.testing.discord_surface import DiscordSurfaceHarness
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import mock_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs


async def test_a_posted_confirmation_reads_back_and_the_card_is_edited_in_place() -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    thread = harness.thread
    inputs = {"email": "jane@example.com", "n": 3}
    card = chat_cards.confirm_card(uuid.uuid4(), "Lead", 1, inputs, None)
    sent = await thread.send(view=build_card_view(card))
    assert chat_cards.confirmed_inputs(card_text(sent.components), frozenset(inputs)) == inputs

    async def fetch(channel_id: int) -> object:
        assert channel_id == thread.id, "the card's own channel"
        return thread

    place = ChatPlace("discord", str(thread.id), str(sent.id))
    await card_editor(fetch, place, chat_cards.starting_card("Lead"))
    [shown] = harness.gateway.surviving_messages()
    assert "Lead" in shown.payload_json and "Run" not in shown.component_labels


async def test_a_workflow_card_links_the_web_only_where_web_awareness_is_on(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = mock_settings()
    settings.web = WebSettings(public_url="https://app.example.com/")  # type: ignore[arg-type]
    runtime = cast(
        DiscordRuntime,
        SimpleNamespace(
            settings=settings,
            sessionmaker=db_session_factory,
            deployment_default=DeploymentDefault(),
            anthropic=None,
            resolver_cache=new_resolver_cache(),
        ),
    )

    async def no_fetch(channel_id: int) -> object:
        raise AssertionError("a press carries its channel")

    links = web_at(runtime, no_fetch)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("channel", channel_id="100"),
            key="web_awareness",
            value="off",
            set_by=None,
            surface="chat",
        )
    assert await links(tenant.id, "100", "300") is None, "Off at the channel"
    assert await links(tenant.id, "101", "301") is not None, "another channel stays linked"


class _Response:
    def __init__(self, order: list[str]) -> None:
        self.order, self.done = order, False

    def is_done(self) -> bool:
        return self.done

    async def defer(self) -> None:
        self.order.append("defer")
        self.done = True

    async def edit_message(self, **_: object) -> None:
        self.order.append("edit_message")


async def test_a_publish_press_defers_before_its_checks_and_an_expired_one_is_logged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """X01: a publish's checks can outlast Discord's three seconds, so the press defers
    first and edits the card after; an interaction gone meanwhile is logged, not raised."""
    order: list[str] = []

    async def press(*_: object, **__: object) -> chat_cards.Pressed:
        order.append("press")
        return chat_cards.Pressed(card=chat_cards.notice("Published"))

    async def edit_original_response(**_: object) -> None:
        order.append("edit_original")
        raise discord.NotFound(cast("Any", SimpleNamespace(status=404, reason="gone")), "gone")

    monkeypatch.setattr(chat_cards, "press", press)
    runtime = SimpleNamespace(sessionmaker=None, settings=None, anthropic=None)
    channel = SimpleNamespace(id=5)
    interaction = SimpleNamespace(
        client=SimpleNamespace(runtime=runtime, _channel_by_id=None),
        guild_id=1, channel=channel, channel_id=5, user=SimpleNamespace(id=7),
        message=SimpleNamespace(channel=channel, id=9, components=[]),
        response=_Response(order), edit_original_response=edit_original_response,
    )  # fmt: skip
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{uuid.uuid4()}:publish:1")
    with capture_logs() as logs:
        await WorkflowCardControl(button).callback(cast("Any", interaction))
    assert order == ["defer", "press", "edit_original"], order
    assert any(e.get("rule") == "discord_interaction_window" for e in logs), logs
