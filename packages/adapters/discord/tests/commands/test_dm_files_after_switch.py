"""The files of a finished DM answer arrive after the person moved the DM on."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.discord.output_delivery import deliver_session_outputs
from daimon.core.membership import Membership
from daimon.testing.hang_limit import hang_limit

from .test_cold_direct_messages import (
    command,
    pick,
    press_change,
    sent_text,
    shown,
)
from .test_cold_dm_real_path import _typed, active
from .test_cold_dm_real_path import real_dm as real_dm
from .test_dm_identity_card import (
    SECOND,
    _Running,  # pyright: ignore[reportPrivateUsage]
    _second_server,  # pyright: ignore[reportPrivateUsage]
    _talking,  # pyright: ignore[reportPrivateUsage]
    run_dm_me,
)


class _Sent:
    """A message Daimon sent: an edit keeps the attachments it does not name."""

    def __init__(self, at, content, kwargs):
        self.id, self.content = at, content
        self.attachments = [file for file in [kwargs.get("file")] if file is not None]

    async def edit(self, **kwargs):
        self.content = kwargs.get("content", self.content)
        self.attachments = list(kwargs.get("attachments", self.attachments))
        return self

    async def delete(self):
        self.content = None


def _keep_messages(channel):
    """The messages of a DM, as Discord keeps them, by id."""
    kept = {}

    async def send(content=None, **kwargs):
        sent = _Sent(1000 + len(kept), content, kwargs)
        kept[sent.id] = sent
        return sent

    async def fetch(at):
        return kept[at]

    async def history(**_kwargs):
        for nothing in ():
            yield nothing

    channel.guild, channel.send = None, AsyncMock(side_effect=send)
    channel.fetch_message, channel.history = AsyncMock(side_effect=fetch), history
    return kept


async def _switch(real_dm, channel, how):
    cog = real_dm.cog
    if how == "new":
        await cog.new.callback(cog, command(channel))
    elif how == "dm_me":
        await run_dm_me(real_dm, channel)
    else:
        if how == "another_server":
            await _second_server(real_dm)
        label = "maya" if how == "another_agent" else f"daimon in {SECOND}"
        await pick(shown(await press_change(cog, channel)), label, channel)


async def _no_sleep(_delay):
    pass


async def _sweep(real_dm, turn=-1):
    """Deliver a turn's files as the bot's detached sweep does."""
    call = real_dm.cog.bot.schedule_dm_output_sweep.call_args_list[turn]
    card = call.kwargs["lifecycle"]
    await deliver_session_outputs(
        call.args[1],
        call.args[0],
        may_post=call.kwargs["may_post"],
        notice_thread_ids=set(),
        turn_window=card.turn_window,
        answer=card.answer_message,
        sleep=_no_sleep,
    )


def _with_file(kept):
    return [sent for sent in kept.values() if sent.attachments]


@pytest.mark.parametrize("how", [None, "another_agent", "another_server", "new", "dm_me"])
async def test_a_finished_answers_file_lands_on_it_once_after_the_dm_moved_on(real_dm, how):
    """Text first, then the switch, then the file: it belongs to the answer above it."""
    await _talking(real_dm)
    before, msg = await active(real_dm), _typed("make me a chart", 101)
    kept = _keep_messages(msg.channel)
    await real_dm.cog.on_message(msg)
    files = real_dm.provider.state
    files.write_output(real_dm.provider.streams[-1], "chart.png", b"png-bytes")
    if how is not None:
        await _switch(real_dm, msg.channel, how)
        assert (await active(real_dm)).scope_id != before.scope_id, "the DM moved on"
    await _sweep(real_dm)
    await _sweep(real_dm)
    (answer,) = _with_file(kept)
    assert answer.content.startswith("private answer"), "on the answer it was made for"
    assert [file.filename for file in answer.attachments] == ["chart.png"], "once"
    assert not files.files, "delivered, so the session no longer offers it"


async def test_a_reply_stopped_to_switch_sends_no_file(real_dm):
    """It was under way when the DM moved on, so nothing of it follows."""
    cog = real_dm.cog
    await _talking(real_dm)
    cog.bot.schedule_dm_output_sweep.reset_mock()
    msg, running = _typed("make me a chart", 101), _Running(real_dm)
    kept = _keep_messages(msg.channel)
    async with hang_limit("the DM turn"), asyncio.TaskGroup() as tasks:
        tasks.create_task(cog.on_message(msg))
        await running.started.wait()
        files = real_dm.provider.state
        files.write_output(real_dm.provider.streams[-1], "chart.png", b"png-bytes")
        await pick(shown(await press_change(cog, msg.channel)), "maya", msg.channel)
    await _sweep(real_dm, 0)
    assert not _with_file(kept) and files.files, "the file stays in the session it was made in"


async def test_files_kept_back_by_a_failed_check_are_told_once_under_the_answer(real_dm):
    await _talking(real_dm)
    msg = _typed("make me two charts", 101)
    kept = _keep_messages(msg.channel)
    await real_dm.cog.on_message(msg)
    files = real_dm.provider.state
    for name in ("one.png", "two.png"):
        files.write_output(real_dm.provider.streams[-1], name, b"png-bytes")
    await _switch(real_dm, msg.channel, "new")
    real_dm.fetch.return_value = Membership()  # Discord did not answer
    before = msg.channel.send.await_count
    await _sweep(real_dm)
    (told,) = msg.channel.send.await_args_list[before:]
    server = f"**Server {real_dm.tenants[0].external_id}**"
    assert sent_text(told) == (
        f"I couldn't check that you're still in {server}, so this answer's files weren't sent."
        "\n\nAsk for them again in a minute."
    )
    answer = kept[told.kwargs["reference"].message_id]
    assert answer.content.startswith("private answer"), "under the answer it is about"
    assert not _with_file(kept) and len(files.files) == 2, "nothing goes out unchecked"


async def test_a_file_refused_while_it_is_added_is_not_posted_instead(real_dm):
    """Access that ends between the check and the edit ends the post that would replace it."""
    await _talking(real_dm)
    msg = _typed("make me a chart", 101)
    kept = _keep_messages(msg.channel)
    await real_dm.cog.on_message(msg)
    files = real_dm.provider.state
    files.write_output(real_dm.provider.streams[-1], "chart.png", b"png-bytes")
    fetch = msg.channel.fetch_message.side_effect

    async def leave(at):
        real_dm.fetch.return_value = Membership(is_member=False)
        return await fetch(at)

    msg.channel.fetch_message.side_effect = leave
    before = msg.channel.send.await_count
    await _sweep(real_dm)
    assert not _with_file(kept) and files.files
    assert msg.channel.send.await_count == before, "someone who left is told nothing"
