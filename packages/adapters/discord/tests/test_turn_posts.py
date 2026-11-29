"""A turn's posts are recorded with what each one is, through the recorder the bot uses, so
deleting a status card with the tidy tools never takes the answer with it."""

from __future__ import annotations

import itertools
import uuid
from typing import Any
from unittest.mock import MagicMock

import daimon.adapters.discord.lifecycle as lifecycle_module
import daimon.adapters.discord.turn_posts as turn_posts
import discord
import pytest
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.turn_posts import TurnPostRecorder
from daimon.core.monitoring import MonitoringNotice
from daimon.core.turn.state import TextBlock, TurnState
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_each_turn_post_is_recorded_with_what_it_is(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    recorded: list[dict[str, Any]] = []
    relabelled: list[dict[str, Any]] = []

    async def record(_sessionmaker: object, **kwargs: Any) -> None:
        recorded.append(kwargs)

    async def relabel(_sessionmaker: object, **kwargs: Any) -> None:
        relabelled.append(kwargs)

    monkeypatch.setattr(turn_posts, "record_turn_post", record)
    monkeypatch.setattr(lifecycle_module, "relabel_turn_post", relabel)
    thread = MagicMock(spec=discord.Thread)
    thread.id, thread.parent_id = 444, 222
    ids = itertools.count(1_400_000_000_000_000_001)

    async def send(**_kwargs: Any) -> Any:
        message = MagicMock(spec=discord.Message)
        message.id, message.channel = next(ids), thread
        return message

    async def edit(ref: Any, **_kwargs: Any) -> Any:
        return ref

    thread.send = send
    recorder = TurnPostRecorder(
        sessionmaker=db_session_factory, tenant_id=uuid.uuid4(), ma_agent_id="ag", requester_id=42
    )
    lifecycle = DiscordTurnLifecycle(
        send=recorder.sender(thread, turn_card_intent_id=uuid.uuid4()),
        edit=edit,
        requester_id=42,
        agent_name="ag",
        model_id="claude-sonnet-4-6",
        sessionmaker=db_session_factory,
        tenant_id=recorder.tenant_id,
    )

    await lifecycle.on_render(TurnState())
    await lifecycle.on_monitoring_notice(
        MonitoringNotice(line="Admins can read this.", help="Ask.")
    )
    long_answer = " ".join(["word"] * 700)
    await lifecycle.on_terminal_success(
        TurnState(content=[TextBlock(kind="text", text=long_answer)])
    )

    roles = [(row["message_id"], row["role"]) for row in recorded]
    card, notice, *rest = roles
    assert (card[1], notice[1]) == ("status", "notice"), roles
    assert rest and {role for _, role in rest} == {"answer"}, "the answer's later chunks"
    assert [(row["message_id"], row["role"]) for row in relabelled] == [(card[0], "answer")], (
        "the card the answer was written into is recorded as the answer"
    )
