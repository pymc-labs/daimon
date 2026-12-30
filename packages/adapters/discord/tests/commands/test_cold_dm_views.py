"""The agent form of a private chat, without its conversation."""

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.discord.commands.cold_dm_views import AgentPicker, AgentRow

from .test_cold_direct_messages import dm_channel, dropdown, interaction, labels, press_button

ACME, BETA = uuid.uuid4(), uuid.uuid4()


def _form(rows=None, **kwargs):
    """A form over 30 agents of Acme and 6 of Beta; `form.choose` gets what is picked."""
    rows = rows or [
        *(AgentRow(ACME, f"writer-{n:02}", f"Writer {n:02}", "Acme") for n in range(30)),
        AgentRow(BETA, "writer", "Writer", "Beta", is_default=True),
        *(AgentRow(BETA, f"{name}-oil", f"{name} Oil", "Beta") for name in "ABCDE"),
    ]
    choose = AsyncMock()
    form = AgentPicker(
        rows, owner=(999, 555), heading="Who should answer?", name_servers=True, choose=choose,
        **kwargs,
    )  # fmt: skip
    form.choose, form.message = choose, SimpleNamespace(id=888)
    return form


def _controls(form):
    return [i.custom_id for i in form.walk_children() if getattr(i, "custom_id", None)]


def _texts(form):
    return [i.content for i in form.walk_children() if hasattr(i, "content")]


async def _search(form, query):
    opened = await press_button(form, "dmp:search", dm_channel())
    modal = opened.response.send_modal.await_args.args[0]
    modal.query._value = query
    submitted = interaction(channel=dm_channel())
    await modal.on_submit(submitted)
    return submitted


async def _show_server(form, value):
    servers = dropdown(form, "dmp:server")
    servers._values = [str(value)]
    await servers.callback(interaction(channel=dm_channel()))


async def test_the_list_says_how_much_it_shows_and_a_server_filters_it():
    form = _form(restart=AsyncMock(), leave=AsyncMock())
    assert dropdown(form).placeholder == "Choose an agent (25 of 36)"
    assert len(dropdown(form).options) == 25
    assert _controls(form)[-3:] == ["dmp:search", "dmp:new", "dmp:cancel"]
    await _show_server(form, BETA)
    assert dropdown(form).placeholder == "Choose an agent"
    assert [o.label for o in dropdown(form).options][0] == "Writer"
    assert "dmp:search" not in _controls(form), "all of them fit"
    await _show_server(form, "all")
    assert dropdown(form).placeholder == "Choose an agent (25 of 36)"


async def test_a_few_matches_show_as_rows_that_choose_at_once():
    form = _form()
    await _search(form, " oil BETA ")
    assert _texts(form)[1:] == [
        "5 agents match “oil BETA”.",
        *(f"**{name} Oil**\n-# In Beta" for name in "ABCDE"),
    ]
    assert "dmp:agent" not in _controls(form)
    await press_button(form, "dmp:use:2", dm_channel())
    assert form.choose.await_args.args[2].agent == "C-oil"


@pytest.mark.parametrize(
    ("query", "result", "listed"),
    [("writer acme", "30 agents match “writer acme”.", 30), ("xyz", "No agent matches “xyz”.", 36)],
)
async def test_other_searches_say_what_they_found_above_the_list(query, result, listed):
    form = _form()
    await _search(form, query)
    assert _texts(form)[1] == result
    assert dropdown(form).placeholder == f"Choose an agent (25 of {listed})"
    await press_button(form, "dmp:clear", dm_channel())
    assert _texts(form) == ["Who should answer?"] and "dmp:clear" not in _controls(form)


async def test_a_search_stays_within_the_chosen_server():
    form = _form()
    await _search(form, "writer")
    await _show_server(form, BETA)
    assert _texts(form)[1:] == ["1 agent matches “writer”.", "**Writer**\n-# Default agent"]
    await _search(form, "xyz")
    assert _texts(form)[1:] == ["No agent in **Beta** matches “xyz”."]


async def test_a_search_sent_after_the_form_closed_changes_nothing():
    form = _form()
    opened = await press_button(form, "dmp:search", dm_channel())
    form.settled = True
    late = interaction(channel=dm_channel())
    await opened.response.send_modal.await_args.args[0].on_submit(late)
    late.response.defer.assert_awaited_once_with()
    late.response.edit_message.assert_not_awaited()


async def test_one_server_is_never_named():
    form = AgentPicker(
        [AgentRow(ACME, "maya", "Maya", "Acme", is_current=True), AgentRow(ACME, "o", "Oil", "A")],
        owner=(999, 555), heading="", name_servers=False, choose=AsyncMock(),
    )  # fmt: skip
    assert labels(form) == ["Maya", "Oil"] and "dmp:server" not in _controls(form)
    assert [o.description for o in dropdown(form).options] == ["Talking now", None]


async def test_the_largest_form_fits_one_discord_message():
    """40 components and 4,000 characters, whatever the names."""
    rows = [
        AgentRow(uuid.uuid4(), f"a{n}", "long " * 40, "server " * 30, is_default=True)
        for n in range(30)
    ]
    form = _form(rows, restart=AsyncMock(), leave=AsyncMock())
    assert len(dropdown(form, "dmp:server").options) == 25
    assert form.total_children_count <= 40 and form.content_length() <= 4000
    form = _form(rows[:5], restart=AsyncMock(), leave=AsyncMock())
    form._query = "long"
    form.render()
    assert form.total_children_count <= 40 and form.content_length() <= 4000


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
