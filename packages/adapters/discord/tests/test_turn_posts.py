"""A turn's posts are recorded with what each one is, through the recorder the bot uses, so
deleting a status card with the tidy tools never takes the answer with it."""

from __future__ import annotations

import asyncio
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


def _world(
    monkeypatch: pytest.MonkeyPatch, sessionmaker: async_sessionmaker[AsyncSession]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Any]:
    """What is recorded and relabelled, and a lifecycle factory sending through the recorder."""
    recorded: list[dict[str, Any]] = []
    relabelled: list[dict[str, Any]] = []

    async def record(_sessionmaker: object, **kwargs: Any) -> None:
        recorded.append(kwargs)

    async def relabel(_sessionmaker: object, **kwargs: Any) -> None:
        relabelled.append(kwargs)

    monkeypatch.setattr(turn_posts, "record_turn_post", record)
    monkeypatch.setattr(lifecycle_module, "relabel_turn_post", relabel)
    ids = itertools.count(1_400_000_000_000_000_001)
    inside: list[int] = []

    def lifecycle(send_waits: asyncio.Event | None = None) -> DiscordTurnLifecycle:
        thread = MagicMock(spec=discord.Thread)
        thread.id, thread.parent_id = 444, 222

        async def send(**_kwargs: Any) -> Any:
            if send_waits is not None:
                inside.append(1)
                await send_waits.wait()
            message = MagicMock(spec=discord.Message)
            message.id, message.channel = next(ids), thread
            return message

        async def edit(ref: Any, **_kwargs: Any) -> Any:
            return ref

        thread.send = send
        recorder = TurnPostRecorder(
            sessionmaker=sessionmaker, tenant_id=uuid.uuid4(), ma_agent_id="ag", requester_id=42
        )
        return DiscordTurnLifecycle(
            send=recorder.sender(thread, turn_card_intent_id=uuid.uuid4()),
            edit=edit,
            requester_id=42,
            agent_name="ag",
            model_id="claude-sonnet-4-6",
            sessionmaker=sessionmaker,
            tenant_id=recorder.tenant_id,
        )

    lifecycle.inside = inside  # pyright: ignore[reportFunctionMemberAccess]
    return recorded, relabelled, lifecycle


async def test_a_dropped_edit_leaves_the_card_labelled_as_a_card(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    recorded, relabelled, make = _world(monkeypatch, db_session_factory)
    lifecycle = make()
    await lifecycle.on_render(TurnState())

    async def dropped(*_args: Any, **_kwargs: Any) -> bool:
        return False  # e.g. sealed or overtaken: the card was not changed

    monkeypatch.setattr(lifecycle, "_edit_message", dropped)
    await lifecycle.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="Done.")]))

    assert [row["role"] for row in recorded] == ["status"]
    assert relabelled == [], "an unchanged card is never recorded as the answer"


async def test_sends_in_separate_tasks_each_record_their_own_role(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    recorded, _, make = _world(monkeypatch, db_session_factory)
    both_waiting = asyncio.Event()
    first, second = make(both_waiting), make(both_waiting)

    notice = asyncio.create_task(
        first.on_monitoring_notice(MonitoringNotice(line="Admins can read this.", help="Ask."))
    )
    card = asyncio.create_task(second.on_render(TurnState()))
    for _ in range(100):  # until both are inside their send, each with its role set
        if len(make.inside) == 2:
            break
        await asyncio.sleep(0)
    assert len(make.inside) == 2, "both sends are in flight at once"
    both_waiting.set()
    await asyncio.gather(notice, card)

    assert sorted(row["role"] for row in recorded) == ["notice", "status"]
    assert lifecycle_module.SENDING_ROLE.get() is None, "nothing leaks out of a send"
