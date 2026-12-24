"""In a private chat, the team a change uses is settled before the person sees its card."""

from __future__ import annotations

import json

import pytest
from daimon.core.door_approval import WRITE_CHECK_FIRST
from daimon.core.door_issue import IssuedApproval
from daimon.core.door_selection import PRIVATE_DRAFT
from daimon.core.door_teams import TEAM_LEFT
from daimon.core.door_write_face import Line, PrivateApproval, Quote, Refusal
from daimon_door import UNCONFIRMED, FileFacts
from sqlalchemy import text

from packages.core.tests.test_signed_evidence import _set_spaces

from . import test_private_write as private
from .test_private_write import (
    _approve,
    _asks,
    _during_a_turn,
    _issue,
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
from .test_private_write import offered as offered
from .test_private_write import opened as opened
from .test_private_write import wire as wire
from .test_private_write import world as world

TEAMS = "connected_teams"
NOTE = "note"
CARD = {
    "question": "Save this note?",
    "button": "Save",
    "done": "Saved",
    "private": False,
    "fields": [["team", "Team whose connection is used"], ["name", "Name"]],
}


async def _begin(world, monkeypatch, *reads, file_edits=(), chat=True):
    """The private chat of `test_private_write`, with one change whose card has a team."""
    monkeypatch.setattr(private, "WRITES", (NOTE,))
    monkeypatch.setattr(private, "CARDS", {NOTE: CARD})
    start = world.start
    monkeypatch.setattr(world, "start", lambda **options: start(**{**options, "reads": reads}))
    await _start(world, file_edits=file_edits)
    world.catalogue = _catalogue(*reads, PRIVATE_DRAFT, NOTE, *file_edits)
    await _set_spaces(world.room, {name: _space() for name in ("Marketing", "Sales")})
    return await _open(world) if chat else None


@pytest.fixture
async def chat(world, opened, monkeypatch):
    """A person in two teams, in their own chat with an agent that may ask to save a note."""
    return await _begin(world, monkeypatch, "read", TEAMS)


def _catalogue(*names):
    tools = [{"name": name, "inputSchema": {"type": "object"}} for name in names]
    return json.dumps({"jsonrpc": "2.0", "id": 9, "result": {"tools": tools}}).encode()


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


async def _said(world, arguments, *, tool_use_id="ask"):
    issued = await _issue(world, NOTE, arguments, tool_use_id=tool_use_id)
    if isinstance(issued, Refusal):
        return issued.title
    assert isinstance(issued, IssuedApproval)
    return None


async def test_a_change_gets_a_card_only_for_a_team_the_server_named(world, chat):
    async def work():
        first = await _said(world, {"team": "Sales", "name": "First"})
        assert first.startswith("Nothing changed yet. Call connected_teams"), "nobody asked yet"

        shown = await _ask(world, "Marketing", "Sales")
        assert shown["structuredContent"]["teams"] == ["Marketing", "Sales"]
        ((conversation, kind, subject, facts),) = await _offers(world)
        assert (conversation, kind, subject) == (chat.scope_id, "teams", NOTE)
        assert facts == {"tool": NOTE, "connection": "Notes", "teams": ["Marketing", "Sales"]}

        unnamed = await _said(world, {"name": "First"})
        assert "connected for Marketing and Sales" in unnamed and "ask them" in unnamed
        for team in ("Finance", "sales", "", 5):
            assert "isn't connected for the team" in await _said(
                world, {"team": team, "name": "First"}
            )
        assert not await _rows(world), "no card was made for any of these"
        issued = await _issue(world, NOTE, {"team": "Sales", "name": "First"})
        assert isinstance(issued, IssuedApproval)
        assert isinstance(issued.approval, PrivateApproval)
        assert Line(Quote(("│ Team whose connection is used",)), Quote(('┃ "Sales"',))) in (
            issued.approval.card.lines
        )

        await _ask(world, "Marketing")
        assert "It is connected for Marketing." in await _said(
            world, {"team": "Sales", "name": "Second"}
        ), "the newest answer counts"
        await _ask(world)
        assert "isn't connected for any" in await _said(world, {"name": "Second"})

    await _during_a_turn(world, chat, work)


async def test_the_card_and_the_write_carry_the_named_team(world, chat):
    arguments = {"team": "Sales", "name": "First"}

    async def ask():
        await _ask(world, "Marketing", "Sales")

    async def send():
        world.wire.replies.append(relay._json_reply(relay.RESULT))
        assert (await _send(world, NOTE, arguments)).get("isError") is not True

    await _during_a_turn(world, chat, ask)
    # The person answered "Sales" in a later message; the answer is kept across it.
    await _approve(world, chat, NOTE, send, suffix=2, arguments=arguments)
    (row,) = await _rows(world)
    assert row.status == "done"
    assert _sent(world)[-1].arguments == arguments


@pytest.mark.parametrize("when", ["before-the-card", "after-the-press"])
@pytest.mark.parametrize("other_team", [True, False], ids=["two-teams", "only-team"])
async def test_a_team_the_person_left_changes_nothing(world, chat, when, other_team):
    arguments = {"team": "Sales", "name": "First"}

    remaining = {"Marketing": _space()} if other_team else {}
    await _set_spaces(world.room, {**remaining, "Sales": _space()})

    async def leave():
        await _set_spaces(world.room, {**remaining, "Sales": _space("799")})

    async def ask():
        await _ask(world, *remaining, "Sales")
        if when == "before-the-card":
            await leave()
            assert await _said(world, arguments) == TEAM_LEFT
            assert not await _rows(world)

    async def leave_then_send():
        await leave()
        refused = await _send(world, NOTE, arguments)
        assert refused["isError"] and refused["content"][0]["text"] == TEAM_LEFT

    await _during_a_turn(world, chat, ask)
    if when == "after-the-press":
        await _approve(world, chat, NOTE, leave_then_send, suffix=2, arguments=arguments)
    assert [call.tool for call in _sent(world)] == [TEAMS]


async def test_only_a_clear_and_recent_answer_counts(world, chat):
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
        assert (await _said(world, arguments)).startswith("Nothing changed yet. Call")

    await _during_a_turn(world, chat, work)


@pytest.mark.parametrize("unconfirmed", [False, True], ids=["refused", "unconfirmed"])
async def test_a_failed_change_asks_the_server_again(world, chat, unconfirmed):
    """Refresh after a refusal and keep the answer when the change may have happened."""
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
        if unconfirmed:
            assert await _said(world, arguments, tool_use_id="retry") == WRITE_CHECK_FIRST
            assert len(await _offers(world)) == 1
        else:
            assert not await _offers(world)

    await _during_a_turn(world, chat, ask)
    await _approve(world, chat, NOTE, send, suffix=2, arguments=arguments)
    (row,) = await _rows(world)
    assert row.status == ("unconfirmed" if unconfirmed else "failed")
    assert [call.tool for call in _sent(world)] == [TEAMS, NOTE]


async def test_a_change_daimon_stops_keeps_the_answer(world, chat):
    """The server was not asked, so what it said of the teams still counts."""
    arguments = {"team": "Sales", "name": "First"}

    async def ask():
        await _ask(world, "Sales")

    async def send_changed():
        assert (await _send(world, NOTE, arguments | {"name": "Second"}))["isError"]
        assert len(await _offers(world)) == 1

    await _during_a_turn(world, chat, ask)
    await _approve(world, chat, NOTE, send_changed, suffix=2, arguments=arguments)


async def test_a_file_and_a_team_answer_are_kept_side_by_side(world, opened, monkeypatch):
    chat = await _begin(world, monkeypatch, "read", TEAMS, file_edits=("doc_edit",))
    facts = FileFacts("1AbCdEf", "document", "Q4 plan", True)

    async def work():
        await _ask(world, "Sales")
        result = {"content": [{"type": "text", "text": "words"}], "_meta": facts.meta()}
        body = json.dumps({"jsonrpc": "2.0", "id": 9, "result": result}).encode()
        world.wire.replies.append(relay._json_reply(body))
        assert (await _send(world, "read", {"file": facts.id})).get("isError") is not True
        kept = {(kind, subject): place for place, kind, subject, _ in await _offers(world)}
        assert kept == {("teams", NOTE): chat.scope_id, ("file", facts.id): chat.scope_id}
        assert await _said(world, {"team": "Sales", "name": "First"}) is None

    await _during_a_turn(world, chat, work)


async def test_a_routine_leaves_no_answer(world, opened, monkeypatch):
    await _begin(world, monkeypatch, "read", TEAMS, chat=False)

    async def during_the_fire():
        reply = _answer("Sales")
        world.wire.replies.append(reply)
        result = await _send(world, TEAMS, {"tool": NOTE})
        if reply in world.wire.replies:
            world.wire.replies.remove(reply)
        assert result.get("isError") is True
        assert TEAMS not in [call.tool for call in _sent(world)]
        assert not await _offers(world)

    await _run_private_routine(world, during_the_fire, _asks(NOTE))


async def test_a_server_that_does_not_settle_teams_keeps_its_own_rule(world, opened, monkeypatch):
    """A receiver without the read asks for the change as before, with no team required."""
    chat = await _begin(world, monkeypatch, "read")

    async def work():
        assert await _said(world, {"name": "First"}) is None

    await _during_a_turn(world, chat, work)


async def test_a_room_is_never_offered_the_question(world):
    await world.start(reads=("read", TEAMS))
    world.catalogue = _catalogue("read", TEAMS)
    await world.bind()
    listed = json.loads(world.discovered[3][2])["result"]["tools"]
    assert [item["name"] for item in listed] == ["read"]
    toolset = world.creates[-1]["agent"]["tools"][-1]
    assert [item["name"] for item in toolset["configs"]] == ["read"]
