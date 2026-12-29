"""Offline discord.py ViewStore retention checks for private route controls."""

import asyncio


async def test_unload_stops_pending_selectors_and_tells_the_held_text_was_not_sent(
    db_session_factory, monkeypatch
):
    from daimon.adapters.discord.commands import direct_messages as module

    from .test_cold_direct_messages import message, offered, selector, setup

    cog, _, _, reply = await setup(db_session_factory, monkeypatch, count=2)
    msg = message()
    task = await offered(cog, msg)
    view = selector(msg)
    assert cog._pending
    await cog.cog_unload()
    await asyncio.wait_for(task, 5)
    assert view.is_finished()
    assert not cog._pending
    reply.assert_not_awaited()
    assert msg.channel.screen.said() == [module._UNANSWERED_NOTICE]
    msg.channel.send.assert_awaited_once()
