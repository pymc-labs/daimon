"""An approval card in a direct message names nobody, opens its details in place and ends itself."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.tool_confirmation import (
    CARD_TEXT_LIMIT,
    discord_confirmation_hook,
)
from daimon.core.confirmation import ApprovedConfirmation, ConfirmationPrompt, prompt_for_tool_call
from daimon.core.posted_controls import lifecycle
from daimon.core.posted_controls.confirmation import NOT_ANSWERED_FOOTER, NOT_ANSWERED_HEADLINE
from daimon.core.posted_controls.lifecycle import STILL_WAITING_MESSAGE
from daimon.core.tool_safety import ToolCall
from daimon.testing.hang_limit import hang_limit

from .shared_fakes import posted
from .test_tool_confirmation import _buttons, _interaction, _prompt, _texts


def _dm() -> tuple[MagicMock, SimpleNamespace]:
    channel = MagicMock(spec=discord.DMChannel)
    reminder = SimpleNamespace(delete=AsyncMock())
    message = SimpleNamespace(
        id=700, edit=AsyncMock(), reply=AsyncMock(return_value=reminder), channel=channel
    )
    channel.send = AsyncMock(return_value=message)
    return channel, message


def _press_in_dm(user_id: int, view: discord.ui.LayoutView) -> MagicMock:
    click = _interaction(user_id)
    click.guild_id = None
    click.message = posted(view=view, id=700)
    return click


async def _posted(prompt: ConfirmationPrompt, channel: MagicMock) -> tuple[Any, asyncio.Task[Any]]:
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(prompt))
    async with hang_limit("the card"):
        while not channel.send.await_count:
            await asyncio.sleep(0)
    return channel.send.await_args.kwargs["view"], waiting


async def _answer(waiting: asyncio.Task[Any]) -> Any:
    async with hang_limit("the answer"):
        return await waiting


async def test_a_card_in_a_dm_names_nobody_and_says_what_was_decided() -> None:
    channel, _ = _dm()
    prompt = _prompt().model_copy(update={"tool_rules_enabled": True})
    view, waiting = await _posted(prompt, channel)
    texts = _texts(view)
    assert not [t for t in texts if "Only" in t or "<@" in t], texts
    assert texts[-1].startswith("-# Expires <t:")

    click = _press_in_dm(111, view)
    await _buttons(view)[0].callback(click)
    assert isinstance(await _answer(waiting), ApprovedConfirmation)
    answered = click.response.edit_message.await_args.kwargs["view"]
    said = _texts(answered)
    assert said[0] == "**Approved**" and not [t for t in said if t.startswith("-#")], said
    assert not [t for t in said if "<@" in t]


async def test_a_denied_card_in_a_dm_says_denied_without_a_name() -> None:
    channel, _ = _dm()
    prompt = _prompt().model_copy(update={"tool_rules_enabled": True})
    view, waiting = await _posted(prompt, channel)
    click = _press_in_dm(111, view)
    await _buttons(view)[1].callback(click)
    assert await _answer(waiting) == "denied"
    texts = _texts(click.response.edit_message.await_args.kwargs["view"])
    assert texts[0] == "**Denied**" and not [t for t in texts if "<@" in t or "-#" in t]


async def test_the_details_open_in_the_card_with_a_way_back() -> None:
    channel, _ = _dm()
    view, waiting = await _posted(_prompt(), channel)
    details = next(b for b in _buttons(view) if b.label == "Details")
    click = _press_in_dm(111, view)
    await details.callback(click)

    click.response.send_message.assert_not_awaited()
    opened = click.response.edit_message.await_args.kwargs["view"]
    assert "Title: Bug" in "\n".join(_texts(opened)), "the details are in the card"
    assert [b.label for b in _buttons(opened)] == ["Approve", "Deny", "Back"], "and answerable"

    back = click.response.edit_message
    await next(b for b in _buttons(opened) if b.label == "Back").callback(click)
    closed = back.await_args.kwargs["view"]
    assert "Title: Bug" not in "\n".join(_texts(closed))
    assert "Details" in [b.label for b in _buttons(closed)]
    waiting.cancel()


async def test_details_too_long_for_the_card_stay_in_pages() -> None:
    channel, _ = _dm()
    long = _prompt().model_copy(
        update={"detail_lines": tuple(f"Line {n}: " + "x" * 90 for n in range(60))}
    )
    assert sum(len(line) for line in long.detail_lines) > CARD_TEXT_LIMIT
    view, waiting = await _posted(long, channel)
    click = _press_in_dm(111, view)
    await next(b for b in _buttons(view) if b.label == "Details").callback(click)
    assert click.response.send_message.await_args.kwargs["ephemeral"] is True
    click.response.edit_message.assert_not_awaited()
    assert "Back" not in [b.label for b in _buttons(view)], "the card itself is unchanged"
    waiting.cancel()


@pytest.mark.parametrize("lines", [60, 1], ids=["too long for the card", "the edit fails"])
async def test_the_posted_buttons_still_answer_after_details_could_not_open(lines: int) -> None:
    channel, _ = _dm()
    prompt = _prompt().model_copy(
        update={"detail_lines": tuple(f"Line {n}: " + "x" * 90 for n in range(lines))}
    )
    view, waiting = await _posted(prompt, channel)
    on_screen = _buttons(view)
    click = _press_in_dm(111, view)
    gone = discord.HTTPException(SimpleNamespace(status=500, reason="Server Error"), "no")
    click.response.edit_message.side_effect = gone
    with contextlib.suppress(discord.HTTPException):
        await next(b for b in on_screen if b.label == "Details").callback(click)

    # Discord sends the ids it was given, and discord.py drops a press whose button has no view.
    assert [b.view for b in on_screen] == [view] * len(on_screen)
    assert [b.custom_id for b in _buttons(view)] == [b.custom_id for b in on_screen]
    await on_screen[0].callback(_press_in_dm(111, view))
    assert isinstance(await _answer(waiting), ApprovedConfirmation)


async def test_a_dm_card_nobody_answers_says_so_when_it_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.05)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)
    channel, message = _dm()
    call = ToolCall(
        tool_use_id="tu_1", server_name="issues", tool_name="create_issue", input={"title": "Bug"}
    )
    prompt = prompt_for_tool_call(
        call,
        requester_platform_user_id="111",
        now=datetime.now(UTC),
        timeout=timedelta(seconds=0.3),
    )
    _view, waiting = await _posted(prompt, channel)
    assert await _answer(waiting) == "expired"

    reminder = message.reply.await_args.kwargs
    said = "\n".join(_texts(reminder["view"]))
    assert said == STILL_WAITING_MESSAGE, "the reminder names nobody"
    assert reminder["mention_author"] is False and reminder["allowed_mentions"].users is False
    await lifecycle.drain_card_edits(1)
    message.reply.return_value.delete.assert_awaited_once_with()

    ended = message.edit.await_args.kwargs["view"]
    texts = _texts(ended)
    assert texts[0] == f"**{NOT_ANSWERED_HEADLINE}**"
    assert texts[-1] == f"-# {NOT_ANSWERED_FOOTER}"
    assert not _buttons(ended), "an expired card has no buttons"
