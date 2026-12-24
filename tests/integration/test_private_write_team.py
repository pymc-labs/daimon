"""In a private chat, the team a change uses is settled before the person sees its card."""

from __future__ import annotations

import json
from functools import partial

import pytest
from daimon.core.connections.agent_use import UNKNOWN
from daimon.core.connections.calls import NOT_IN_THIS_PLACE
from daimon.core.door_approval import WRITE_CHECK_FIRST
from daimon.core.door_teams import TEAM_LEFT
from daimon.core.turn.approvals import not_approved_message
from daimon.testing.asgi import call_mcp_tool
from daimon_door import UNCONFIRMED, FileFacts
from sqlalchemy import text

from packages.core.tests.test_signed_evidence import _set_spaces

from .test_private_write import (
    _approve,
    _asks,
    _card_turn,
    _during_a_turn,
    _open,
    _rows,
    _run_private_routine,
    _send,
    _sent,
    _space,
    _start,
    relay,
)
from .test_private_write import db_committing_engine as db_committing_engine
from .test_private_write import db_committing_pool as db_committing_pool
from .test_private_write import private_chat as private_chat
from .test_private_write import wire as wire
from .test_private_write import world as world

CANCELLED = not_approved_message("tools/note", expired=False)
TEAMS = "connected_teams"
NOTE = "note"
CARD = {
    "question": "Save this note?",
    "button": "Save",
    "done": "Saved",
    "private": False,
    "fields": [["team", "Team whose connection is used"], ["name", "Name"]],
}


async def _begin(world, *reads, file_edits=()):
    """The private chat of `test_private_write`, with one change whose card has a team."""
    await _start(world, reads=reads, cards={NOTE: CARD}, file_edits=file_edits)
    await _set_spaces(world.room, {name: _space() for name in ("Marketing", "Sales")})


@pytest.fixture
async def chat(world):
    """A person in two teams, in their own chat with an agent that may ask to save a note."""
    await _begin(world, "read", TEAMS)
    return await _open(world)


def _answer(*teams, tool=NOTE, **changed):
    result = {
        "content": [{"type": "text", "text": "the teams"}],
        "structuredContent": {"tool": tool, "connection": "Notes", "teams": list(teams)},
        **changed,
    }
    return relay._json_reply(json.dumps({"jsonrpc": "2.0", "id": 9, "result": result}).encode())


async def _ask(world, *teams, asked=NOTE, **changed):
    world.wire.replies.append(_answer(*teams, **changed))
    return await _send(world, TEAMS, {"tool": asked})


async def _offers(world):
    async with world.sessions() as db:
        rows = await db.execute(text("SELECT conversation, kind, subject, facts FROM door_offers"))
        return [tuple(row) for row in rows]


async def _said(world, discord, arguments, *, suffix, first=None):
    """What the agent is told when it asks for the note; None where the person sees the card,
    which they turn down."""
    decision = await _card_turn(
        world, discord, NOTE, arguments, first=first, press="deny", suffix=suffix
    )
    assert decision["result"] == "deny"
    return None if decision["deny_message"] == CANCELLED else decision["deny_message"]


async def test_a_change_gets_a_card_only_for_a_team_the_server_named(world, chat, private_chat):
    http, *_ = discord = private_chat()
    faces, sales = [], {"team": "Sales", "name": "First"}

    async def said(arguments, first=None):
        said.suffix += 1
        return await _said(world, discord, arguments, suffix=said.suffix, first=first)

    said.suffix = 0
    first = await said(sales)
    assert first.startswith("Nothing changed yet. Call connected_teams"), "nobody asked yet"

    async def both():
        shown = await _ask(world, "Marketing", "Sales")
        assert shown["structuredContent"]["teams"] == ["Marketing", "Sales"]
        ((conversation, kind, subject, facts),) = await _offers(world)
        assert (conversation, kind, subject) == (chat.scope_id, "teams", NOTE)
        assert facts == {"tool": NOTE, "connection": "Notes", "teams": ["Marketing", "Sales"]}

    unnamed = await said({"name": "First"}, first=both)
    assert "connected for Marketing and Sales" in unnamed and "ask them" in unnamed
    for team in ("Finance", "sales", "", 5):
        assert "isn't connected for the team" in await said({"team": team, "name": "First"})
    assert not await _rows(world), "no card was made for any of these"

    async def look():
        faces.append(http.text(http.button("deny")[0]))

    asked = await _card_turn(
        world, discord, NOTE, sales, press="deny", before_press=look, suffix=said.suffix + 1
    )
    said.suffix += 1
    assert asked["deny_message"] == CANCELLED
    assert "Team whose connection is used" in faces[0] and "Sales" in faces[0]

    newest = await said(sales | {"name": "Second"}, first=partial(_ask, world, "Marketing"))
    assert "It is connected for Marketing." in newest, "the newest answer counts"
    nowhere = await said({"name": "Second"}, first=partial(_ask, world))
    assert "isn't connected for any" in nowhere


async def test_the_card_and_the_write_carry_the_named_team(world, chat, private_chat):
    arguments = {"team": "Sales", "name": "First"}

    async def ask():
        await _ask(world, "Marketing", "Sales")

    async def send():
        assert (await _send(world, NOTE, arguments)).get("isError") is not True

    await _during_a_turn(world, chat, ask)
    # The person answered "Sales" in a later message; the answer is kept across it.
    await _approve(world, private_chat(), chat, NOTE, send, suffix=2, arguments=arguments)
    (row,) = await _rows(world)
    assert row.status == "done"
    assert _sent(world)[-1].arguments == arguments


@pytest.mark.parametrize("when", ["before-the-card", "after-the-press"])
@pytest.mark.parametrize("other_team", [True, False], ids=["two-teams", "only-team"])
async def test_a_team_the_person_left_changes_nothing(world, chat, private_chat, when, other_team):
    # With no team left the connection itself is gone, and the agent hears that instead.
    told = TEAM_LEFT if other_team else UNKNOWN
    arguments = {"team": "Sales", "name": "First"}

    remaining = {"Marketing": _space()} if other_team else {}
    await _set_spaces(world.room, {**remaining, "Sales": _space()})

    async def leave():
        await _set_spaces(world.room, {**remaining, "Sales": _space("799")})

    async def ask():
        await _ask(world, *remaining, "Sales")
        if when == "before-the-card":
            await leave()

    async def leave_then_send():
        await leave()
        refused = await _send(world, NOTE, arguments)
        assert refused["isError"] and refused["content"][0]["text"] == told

    if when == "before-the-card":
        assert await _said(world, private_chat(), arguments, suffix=1, first=ask) == told
        assert not await _rows(world)
    else:
        await _during_a_turn(world, chat, ask)
        await _approve(
            world, private_chat(), chat, NOTE, leave_then_send, suffix=2, arguments=arguments
        )
    assert [call.tool for call in _sent(world)] == [TEAMS]


async def test_only_a_clear_and_recent_answer_counts(world, chat, private_chat):
    arguments = {"team": "Sales", "name": "First"}

    async def work():
        await _ask(world, "Sales", isError=True)
        await _ask(world, "Sales", tool="another")
        await _ask(world, "Sales", structuredContent={"teams": ["Sales"]})
        assert not await _offers(world)
        await _ask(world, "Sales")
        async with world.sessions.begin() as db:
            await db.execute(
                text(
                    "UPDATE door_offers SET asked_at = asked_at - interval '31 minutes', "
                    "seen_at = seen_at - interval '31 minutes'"
                )
            )

    said = await _said(world, private_chat(), arguments, suffix=1, first=work)
    assert said.startswith("Nothing changed yet. Call")


@pytest.mark.parametrize("unconfirmed", [False, True], ids=["refused", "unconfirmed"])
async def test_a_failed_change_asks_the_server_again(world, chat, private_chat, unconfirmed):
    """Refresh after a refusal and keep the answer when the change may have happened."""
    # The card of an unconfirmed change waits minutes for its outcome; this test does not.
    world.monkeypatch.setattr("daimon.adapters.discord.room_write_approval._SETTLEMENT_WATCH_S", 0)
    arguments = {"team": "Sales", "name": "First"}
    failed = {"content": [{"type": "text", "text": "Notes isn't connected"}], "isError": True}

    async def ask():
        await _ask(world, "Sales")

    async def send():
        if unconfirmed:
            failed["_meta"] = dict(UNCONFIRMED)
        body = json.dumps({"jsonrpc": "2.0", "id": 9, "result": failed}).encode()
        world.wire.replies.append(relay._json_reply(body))
        assert (await _send(world, NOTE, arguments))["isError"]
        assert len(await _offers(world)) == unconfirmed

    await _during_a_turn(world, chat, ask)
    # The agent tries again in the same message where the change may have happened.
    last = await _card_turn(
        world, private_chat(), NOTE, arguments, sent=send, suffix=2, times=1 + unconfirmed
    )
    assert last.get("deny_message") == (WRITE_CHECK_FIRST if unconfirmed else None)
    (row,) = await _rows(world)
    assert row.status == ("unconfirmed" if unconfirmed else "failed")
    assert [call.tool for call in _sent(world)] == [TEAMS, NOTE]


async def test_a_change_daimon_stops_keeps_the_answer(world, chat, private_chat):
    """The server was not asked, so what it said of the teams still counts."""
    arguments = {"team": "Sales", "name": "First"}

    async def ask():
        await _ask(world, "Sales")

    async def send_changed():
        assert (await _send(world, NOTE, arguments | {"name": "Second"}))["isError"]
        assert len(await _offers(world)) == 1

    await _during_a_turn(world, chat, ask)
    await _approve(world, private_chat(), chat, NOTE, send_changed, suffix=2, arguments=arguments)


async def test_a_file_and_a_team_answer_are_kept_side_by_side(world, private_chat):
    await _begin(world, "read", TEAMS, file_edits=("doc_edit",))
    chat = await _open(world)
    facts = FileFacts("1AbCdEf", "document", "Q4 plan", True)

    async def work():
        await _ask(world, "Sales")
        result = {"content": [{"type": "text", "text": "words"}], "_meta": facts.meta()}
        body = json.dumps({"jsonrpc": "2.0", "id": 9, "result": result}).encode()
        world.wire.replies.append(relay._json_reply(body))
        assert (await _send(world, "read", {"file": facts.id})).get("isError") is not True
        kept = {(kind, subject): place for place, kind, subject, _ in await _offers(world)}
        assert kept == {("teams", NOTE): chat.scope_id, ("file", facts.id): chat.scope_id}

    arguments = {"team": "Sales", "name": "First"}
    assert await _said(world, private_chat(), arguments, suffix=1, first=work) is None


async def test_a_routine_leaves_no_answer(world):
    await _begin(world, "read", TEAMS)

    async def during_the_fire():
        result = await _send(world, TEAMS, {"tool": NOTE})
        assert result.get("isError") is True
        assert TEAMS not in [call.tool for call in _sent(world)]
        assert not await _offers(world)

    await _run_private_routine(world, during_the_fire, _asks(world, NOTE))


async def test_a_server_that_does_not_settle_teams_keeps_its_own_rule(world, private_chat):
    """A receiver without the read asks for the change as before, with no team required."""
    await _begin(world, "read")
    await _open(world)
    assert await _said(world, private_chat(), {"name": "First"}, suffix=1) is None


async def test_a_room_is_never_offered_the_question(world):
    await world.start(management=True, reads=("read", TEAMS))
    await world.connect()
    prepared = await world.bind()
    answers = []

    async def work():
        answers.append(await _send(world, TEAMS, {"tool": NOTE}))
        listed = await call_mcp_tool(world.app, token=world.ordinary[-1], name="what_can_i_use")
        answers.append(json.dumps(listed))

    await world.ask(prepared, during=work)
    asked, listed = answers
    assert asked["content"][0]["text"] == NOT_IN_THIS_PLACE.format(name="tools")
    assert "read" in listed and TEAMS not in listed
