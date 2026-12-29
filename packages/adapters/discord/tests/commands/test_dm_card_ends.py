"""What a direct message shows once a reply has ended without its answer.

The turn, its rows and its card are real. Only Discord and the model are fakes.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.card import DM_RESTARTED_TEXT, TURN_RESTARTED_TITLE
from daimon.adapters.discord.commands import direct_messages as module
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.direct_messages import SEALED_SINCE_MESSAGE
from daimon.core.discord_card import component_text
from daimon.core.errors import DaimonError
from daimon.core.membership import Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.testing.stopped_clock import stopped_clock
from sqlalchemy import text

from .test_cold_dm_real_path import _not_checked, _typed, active, moved_chat
from .test_cold_dm_real_path import real_dm as real_dm
from .test_dm_card_recovery import _revoke, _rows  # pyright: ignore[reportPrivateUsage]
from .test_dm_identity_card import (
    _queued_work,  # pyright: ignore[reportPrivateUsage]
    _Running,  # pyright: ignore[reportPrivateUsage]
    _talking,  # pyright: ignore[reportPrivateUsage]
    _wait_for_more,  # pyright: ignore[reportPrivateUsage]
)


class _Message:
    """A message Daimon sent, and what it shows now."""

    def __init__(self, at: int, content: str | None, kwargs: dict[str, Any]) -> None:
        self.id, self.gone, self.content = at, False, content or kwargs.get("content")
        self.view, self.attachments = kwargs.get("view"), []

    @property
    def says(self) -> str:
        if self.content:
            return self.content.split("\n-# ")[0]
        return "\n".join(component_text(self.view.to_components()))

    async def edit(self, **kwargs: Any) -> _Message:
        self.view, self.content = kwargs.get("view", self.view), kwargs.get("content", self.content)
        return self

    async def delete(self) -> None:
        self.gone = True


class _Screen:
    """One DM as the person sees it."""

    def __init__(self, channel: Any) -> None:
        self.messages: list[_Message] = []
        self.card = asyncio.Event()
        #: How much of an answer Discord takes before it fails; None for all of it.
        self.answers_left: int | None = None
        channel.send.side_effect = self._send

    async def _send(self, content: str | None = None, **kwargs: Any) -> _Message:
        if self.answers_left is not None and (content or kwargs.get("content")):
            if self.answers_left == 0:
                raise discord.HTTPException(MagicMock(status=500), "Discord is down")
            self.answers_left -= 1
        sent = _Message(1000 + len(self.messages), content, kwargs)
        self.messages.append(sent)
        self.card.set()
        return sent

    @property
    def says(self) -> list[str]:
        return [message.says for message in self.messages if not message.gone]

    @property
    def buttons(self) -> list[str]:
        return [
            item.label
            for message in self.messages
            if not message.gone and message.view is not None
            for item in (getattr(i, "item", i) for i in message.view.walk_children())
            if isinstance(item, discord.ui.Button) and item.label
        ]


async def _nothing(_real_dm: Any) -> None:
    pass


async def _ends(
    real_dm: Any,
    screen: _Screen,
    turn: Awaitable[Any],
    meanwhile: Callable[[Any], Awaitable[None]] = _nothing,
    *,
    fails: Exception | None = None,
) -> None:
    """Run `turn` to its end, with `meanwhile` happening once its card is on screen."""
    running = _Running(real_dm)
    pause = real_dm.provider.on_stream

    async def under_way() -> None:
        await pause()
        if fails is not None:
            raise fails

    real_dm.provider.on_stream = under_way
    with stopped_clock() as clock:
        reply = asyncio.ensure_future(turn)
        await clock.finish(running.started.wait())
        await clock.advance(3)  # past the first render
        await clock.finish(screen.card.wait())
        assert "Stop" in screen.buttons, screen.says
        await clock.finish(meanwhile(real_dm))
        running.finish.set()
        await clock.finish(reply)


async def _seal(real_dm: Any) -> None:
    policy = TenantAccessPolicy(channel_rules={"123": ChannelRule(readers="inside")})
    async with real_dm.factory.begin() as session:
        await set_access_policy(session, tenant_id=real_dm.tenants[0].id, policy=policy)


async def _delete(real_dm: Any) -> None:
    async with real_dm.factory.begin() as session:
        await session.execute(text("DELETE FROM direct_message_conversations"))


async def _go_dark(real_dm: Any) -> None:
    real_dm.fetch.return_value = Membership()  # Discord answers nothing about the person


def _unknown(real_dm: Any, again: str) -> str:
    return f"{_not_checked(real_dm.tenants[0])}\n\n{again} in a minute."


@pytest.mark.parametrize("ending", ["refused", "sealed", "deleted", "unknown"])
async def test_a_reply_cut_off_midway_says_so_in_place_of_its_card(
    real_dm: Any, ending: str
) -> None:
    meanwhile, said, buttons = {
        "refused": (_revoke, [module._REFUSED_NOTICE], ["Change"]),  # pyright: ignore[reportPrivateUsage]
        "sealed": (_seal, [SEALED_SINCE_MESSAGE], []),
        "deleted": (_delete, [], []),
        "unknown": (_go_dark, [_unknown(real_dm, "Send your message again")], []),
    }[ending]
    await _wait_for_more(real_dm, "0")
    await moved_chat(real_dm)
    msg = _typed("a question", 101)
    screen = _Screen(msg.channel)
    await _ends(real_dm, screen, real_dm.cog.on_message(msg), meanwhile)
    assert (screen.says, screen.buttons) == (said, buttons)
    assert {row.status for row in await _rows(real_dm)} == {"retired"}


async def test_an_answer_discord_refuses_is_reported_in_place_of_the_card(real_dm: Any) -> None:
    await _talking(real_dm)
    msg = _typed("a question", 101)
    screen = _Screen(msg.channel)
    screen.answers_left = 0
    await _ends(real_dm, screen, real_dm.cog.on_message(msg))
    assert (screen.says, screen.buttons) == ([module._REPLY_FAILED_NOTICE], [])  # pyright: ignore[reportPrivateUsage]


async def test_an_answer_that_stops_halfway_keeps_what_came_and_says_so_below(real_dm: Any) -> None:
    await _talking(real_dm)
    real_dm.provider.answer = "word " * 600
    msg = _typed("a question", 101)
    screen = _Screen(msg.channel)
    screen.answers_left = 1
    await _ends(real_dm, screen, real_dm.cog.on_message(msg))
    *_, answer, below = screen.says
    assert answer.startswith("word word") and len(answer) < len(real_dm.provider.answer)
    assert below == module._REST_UNSENT_NOTICE  # pyright: ignore[reportPrivateUsage]
    assert screen.buttons == []


async def test_a_bug_midway_leaves_no_card_at_work(real_dm: Any) -> None:
    await _talking(real_dm)
    msg = _typed("a question", 101)
    screen = _Screen(msg.channel)
    with pytest.raises(RuntimeError):
        await _ends(real_dm, screen, real_dm.cog.on_message(msg), fails=RuntimeError("a bug"))
    assert (screen.says, screen.buttons) == ([module._DROPPED_NOTICE], [])  # pyright: ignore[reportPrivateUsage]
    assert {row.status for row in await _rows(real_dm)} == {"retired"}


@pytest.mark.parametrize("ending", ["refused", "unknown", "bug"])
async def test_queued_work_cut_off_midway_leaves_no_card_at_work(real_dm: Any, ending: str) -> None:
    """Lost access is not told: the person asked nothing just now."""
    meanwhile, said = {
        "refused": (_revoke, []),
        "unknown": (_go_dark, [_unknown(real_dm, "Ask Daimon again")]),
        "bug": (_nothing, [module._WORK_FAILED_NOTICE]),  # pyright: ignore[reportPrivateUsage]
    }[ending]
    channel = (await _talking(real_dm)).channel
    real_dm.cog.bot.get_user = lambda _id: SimpleNamespace(
        id=999, create_dm=AsyncMock(return_value=channel)
    )
    chat, screen = await active(real_dm), _Screen(channel)
    turn = real_dm.cog.go_on(_queued_work(chat), chat, "go on with the report")
    bug = RuntimeError("a bug") if ending == "bug" else None
    with pytest.raises(RuntimeError if bug else DaimonError):
        await _ends(real_dm, screen, turn, meanwhile, fails=bug)
    assert (screen.says, screen.buttons) == (said, [])
    assert {row.status for row in await _rows(real_dm)} == {"retired"}


@pytest.mark.parametrize("when", ["waiting for a reply", "before its card", "with its card"])
async def test_a_restart_during_queued_work_is_told_once(real_dm: Any, when: str) -> None:
    """Its wake never runs again, and there is no message to send again."""
    channel = (await _talking(real_dm)).channel
    real_dm.cog.bot.get_user = lambda _id: SimpleNamespace(
        id=999, create_dm=AsyncMock(return_value=channel)
    )
    chat, screen = await active(real_dm), _Screen(channel)
    turns, running = real_dm.cog.bot.runtime.turn_deps.running_turns, _Running(real_dm)
    said = [f"### {TURN_RESTARTED_TITLE}\n{DM_RESTARTED_TEXT}"]

    async def until(check: Callable[[], bool]) -> None:
        while not check():
            await asyncio.sleep(0)

    with stopped_clock() as clock:
        if when == "waiting for a reply":
            asked = _typed("a question", 101)
            asked.channel = channel
            asyncio.ensure_future(real_dm.cog.on_message(asked))
            await clock.finish(running.started.wait())
            said.append(module._DROPPED_NOTICE)  # pyright: ignore[reportPrivateUsage]
        work = asyncio.ensure_future(
            real_dm.cog.go_on(_queued_work(chat), chat, "go on with the report")
        )
        if when == "waiting for a reply":
            await clock.finish(until(lambda: turns.count() == 2))
        else:
            await clock.finish(running.started.wait())
        if when == "with its card":
            await clock.advance(3)  # past the first render
            await clock.finish(screen.card.wait())
        await clock.finish(turns.cancel_for_shutdown(timeout=1))
        await clock.finish(until(lambda: "Stop" not in screen.buttons))
    assert work.cancelled()
    assert sorted(screen.says) == sorted(said)
