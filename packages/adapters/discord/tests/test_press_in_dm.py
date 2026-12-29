"""A press in a direct message is answered on the pressed message, not beside it."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import acknowledge, tell_presser
from daimon.core.discord_card import component_text


def posted(*, content: str = "", view: discord.ui.LayoutView | discord.ui.View | None = None):
    """The message as discord.py reads it back from Discord."""
    card = isinstance(view, discord.ui.LayoutView)
    return discord.Message(
        state=MagicMock(),
        channel=MagicMock(spec=discord.DMChannel, id=555),
        data={
            "id": "888",
            "channel_id": "555",
            "type": 0,
            "content": content,
            "flags": 1 << 15 if card else 0,
            "components": [] if view is None else view.to_components(),
            "author": {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None},
            "attachments": [],
            "embeds": [],
            "mentions": [],
            "mention_roles": [],
            "mention_everyone": False,
            "pinned": False,
            "tts": False,
            "timestamp": "2026-12-29T15:00:00+00:00",
            "edited_timestamp": None,
        },
    )


def press(message, *, guild_id=None, acknowledged=False):
    it = MagicMock(spec=discord.Interaction, guild_id=guild_id, message=message)
    it.response.is_done = MagicMock(return_value=acknowledged)
    for call in ("defer", "send_message", "edit_message"):
        setattr(it.response, call, AsyncMock())
    it.edit_original_response = AsyncMock()
    it.followup.send = AsyncMock()
    return it


def approval():
    button = discord.ui.Button(label="Approve", custom_id="approve:1")
    return card_view("Delete the file?", controls=card_rows([button]))


def refused(status=400):
    return discord.HTTPException(SimpleNamespace(status=status, reason="Bad Request"), "no")


async def test_a_card_in_a_dm_takes_the_line_and_keeps_its_buttons() -> None:
    first = press(posted(view=approval()))
    await tell_presser(first, "That run already ended.")

    view = first.response.edit_message.await_args.kwargs["view"]
    assert component_text(view.to_components()) == ["Delete the file?", "That run already ended."]
    assert [i.custom_id for i in view.walk_children() if isinstance(i, discord.ui.Button)] == [
        "approve:1"
    ]
    assert view.is_finished(), "a listening copy would take the buttons from the view that answers"
    first.response.send_message.assert_not_awaited()

    second = press(posted(view=view), acknowledged=True)
    await tell_presser(second, "Still ended.")
    again = second.edit_original_response.await_args.kwargs["view"]
    assert component_text(again.to_components()) == ["Delete the file?", "Still ended."]


async def test_a_plain_message_in_a_dm_takes_the_line_and_only_the_last_one() -> None:
    first = press(posted(content="## Send the report?"))
    await tell_presser(first, "That didn't work.")
    once = first.response.edit_message.await_args.kwargs
    assert "view" not in once, "an edit that names no view leaves the buttons"

    second = press(posted(content=once["content"]))
    await tell_presser(second, "Pick a date first.")
    twice = second.response.edit_message.await_args.kwargs["content"]
    assert (
        twice.replace("\N{INVISIBLE SEPARATOR}", "") == "## Send the report?\n\nPick a date first."
    )


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_a_server_press_and_a_command_get_a_private_notice(acknowledged) -> None:
    for message, guild_id in ((posted(view=approval()), 77), (None, None)):
        it = press(message, guild_id=guild_id, acknowledged=acknowledged)
        await tell_presser(it, "Only an admin can do that.")
        said = it.followup.send if acknowledged else it.response.send_message
        assert said.await_args.kwargs["ephemeral"] is True
        it.response.edit_message.assert_not_awaited()
        it.edit_original_response.assert_not_awaited()


async def test_a_server_message_only_the_presser_sees_takes_the_line() -> None:
    it = press(posted(view=approval()), guild_id=77)
    await tell_presser(it, "Try that again.", theirs=True)
    view = it.response.edit_message.await_args.kwargs["view"]
    assert component_text(view.to_components()) == ["Delete the file?", "Try that again."]
    it.response.send_message.assert_not_awaited()


async def test_a_line_the_message_cannot_take_is_still_said() -> None:
    it = press(posted(view=approval()), acknowledged=True)
    it.edit_original_response.side_effect = refused()
    await tell_presser(it, "That run already ended.")
    assert it.followup.send.await_args.kwargs["ephemeral"] is True


async def test_only_a_server_press_opens_a_private_wait() -> None:
    dm, server = press(posted(view=approval())), press(posted(view=approval()), guild_id=77)
    await acknowledge(dm)
    await acknowledge(server)
    dm.response.defer.assert_awaited_once_with()
    server.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)


def test_a_server_is_named_only_while_the_bot_is_in_it() -> None:
    client = MagicMock(spec=discord.Client)
    guild = MagicMock(spec=discord.Guild)
    guild.name = "Acme"
    client.get_guild = lambda guild_id: guild if guild_id == 77 else None
    assert server_name(client, "77") == "Acme"
    assert server_name(client, "78") is None
    assert server_name(client, "web") is None
