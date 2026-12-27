"""One card in a private Discord chat, and the edits of one file it lets through.

The chat entry, the turn, the relay, the signer, the store and the data server's checks are real.
Discord's HTTP, the provider and the file behind the server are stand-ins.
"""

from __future__ import annotations

import asyncio
import json
from collections import deque
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import aiohttp
import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.file_edit_card import FileEditCards
from daimon.adapters.discord.member_sync import MemberSync
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
)
from daimon.core.connections.agent_use import SPACES_UNREAD
from daimon.core.connections.calls import NOT_IN_THIS_PLACE
from daimon.core.door_approval import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.stores import file_grants as grants
from daimon.core.stores import workspace_members
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.spaces import named_space_id
from daimon.core.turn import run
from daimon.core.turn.approvals import CARD_TURN_MARGIN
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.file_edits import UNANSWERED
from daimon.testing.hang_limit import hang_limit
from daimon_door import FileFacts, FileGrantWrite, write_result
from sqlalchemy import text
from structlog.testing import capture_logs

from packages.core.tests.test_signed_evidence import ASKER, GUILD, OTHER, _set_tool
from packages.core.tests.turn.conftest import (
    make_agent_message,
    make_end_turn,
    make_mcp_tool_use,
    make_requires_action,
    make_status_idle,
)

from .test_private_write import (
    ROUTE,
    DiscordHTTP,
    _asks,
    _change,
    _decisions,
    _open,
    _run_private_routine,
    _send,
    _sent,
    _start,
)
from .test_private_write import private_chat as private_chat
from .test_signed_read import (
    World,
    _stale_discord_facts,
    _verified_dm_credential,
    relay,
    session_turn_sse,
)
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world

CANCELLED = "You chose not to allow this. Ask again if you change your mind."
STOPPED = "You stopped the edits. Ask again to continue."


def _edit(file="plan", words="Beta"):
    return {"file": file, "text": words}


def _reply(result):
    return relay._json_reply(json.dumps({"jsonrpc": "2.0", "id": 9, "result": result}).encode())


class Chat:
    """The person's private chat: what they send, see and press, and what the agent does."""

    def __init__(self, world: World, http: DiscordHTTP, bot, cog, conversation) -> None:
        self.world, self.http, self.bot, self.cog = world, http, bot, cog
        self.conversation = conversation
        self.cards: FileEditCards = bot._file_edit_cards
        self.answers, self.failed = [], []
        self.refusals, self.refused_for = deque(), 0
        send = http.client.http.request

        async def request(route, **options):
            path = route.url.split("/channels/")[-1]
            components = json.dumps(options.get("json") or str(options.get("form")))
            if self.refusals and "Open " in components and route.method == self.refusals[0][0]:
                error = self.refusals.popleft()[1]
                async with asyncio.timeout(5):
                    while self.waiting() < self.refused_for:
                        await asyncio.sleep(0.005)
                raise error if isinstance(error, Exception) else _refused(error)
            assert path.startswith(ROUTE)
            return await send(route, **options)

        http.client.http.request = request

    def waiting(self):
        """How many edits wait for an answer on a card."""
        return sum(question.callers for question in self.cards._questions.values())

    def decisions(self, sent=0):
        batches = [batch for _, batch in self.world.transport.state.sent_batches[sent:]]
        return {
            event["tool_use_id"]: event
            for batch in batches
            for event in batch
            if event["type"] == "user.tool_confirmation"
        }

    def restarted(self, process="bot-2"):
        """A new bot process over the same database and the same messages."""
        return FileEditCards(
            self.http.client,
            self.world.sessions,
            process=process,
            servers=lambda: self.world.settings.mcp_identity.doors,
            may_draw=lambda: True,
        )

    async def drawn(self):
        while self.cards._drawing:
            await asyncio.sleep(0.005)

    def shown(self):
        """The text and the live buttons of each card, oldest first."""
        found = []
        for message in self.http.messages.values():
            parts = [part for box in message["components"] for part in box.get("components", ())]
            buttons = [b for row in parts for b in row.get("components", ())]
            if not any(b.get("label", "").startswith("Open ") for b in buttons):
                continue
            words = next(part["content"] for part in parts if "content" in part)
            live = {
                b["custom_id"].rpartition(":")[2]: (message, b["custom_id"])
                for b in buttons
                if b.get("custom_id", "").startswith("file-edit:")
            }
            found.append((words, live))
        return found

    async def asked(self, count=1):
        """Wait until so many cards can be pressed."""
        async with hang_limit("the file edit approval card"):
            while True:
                open_now = [live for _, live in self.shown() if "allow" in live]
                if len(open_now) >= count:
                    return open_now
                await asyncio.sleep(0.01)

    async def press(self, button, *, cards=None, user=ASKER, **changes):
        """Press one button. Answers with the words only the presser sees, if any."""
        message, control = button
        pressed = discord.Interaction(
            data={
                "id": "730000000000000900",
                "application_id": "12",
                "type": 3,
                "token": "token",
                "version": 1,
                "attachment_size_limit": 0,
                "channel": {"id": ROUTE, "type": 1, "recipients": []},
                "channel_id": ROUTE,
                "user": self.http._user(user),
                "message": message,
                "data": {"custom_id": control, "component_type": 2},
            }
            | changes,
            state=self.http.state,
        )
        before = len(self.http.replies)
        if cards is None:
            self.bot._file_edit_cards = self.cards
            await DaimonBot.on_interaction(self.bot, pressed)
        else:
            assert await cards.handle_press(pressed)
        await self.drawn()
        (reply,) = self.http.replies[before:]
        return json.dumps(reply, ensure_ascii=False) if reply["type"] == 4 else None

    def says(self, words="Change the plan", *, at=None):
        when = at or datetime.now(UTC)
        number = discord.utils.time_snowflake(when) + len(self.http.messages)
        return self.http.says(words, number)

    async def turn(self, *batches, read=("plan",), at=None, **facts):
        """One message of the person: the agent reads files, then makes each batch at once."""
        events = []
        for number, batch in enumerate(batches):
            names = []
            for place, (tool, arguments) in enumerate(batch):
                names.append(f"ask{number}-{place}")
                events.append(
                    make_mcp_tool_use(
                        event_id=names[-1],
                        name="make_change",
                        mcp_server_name="daimon-mcp",
                        input=_change(self.world, tool, arguments),
                    )
                )
            events.append(
                make_status_idle(
                    event_id=f"pause{number}", stop_reason=make_requires_action(event_ids=names)
                )
            )
        events.append(make_agent_message(event_id="answer", text="Finished"))
        events.append(make_status_idle(event_id="end", stop_reason=make_end_turn()))
        by_name = {
            event.id: (event.input["tool"], event.input["arguments"])
            for event in events
            if hasattr(event, "input")
        }

        async def kept(work):
            try:
                await work
            except BaseException as error:
                self.failed.append(error)  # The turn handles it, so keep it for the test.
                raise

        async def reads():
            for file in read:
                await kept(self.call("read", {"file": file}, **facts))

        async def allowed():
            # The provider runs each allowed call as soon as it has the answer.
            await kept(self.call(*by_name[self.world.allowed_call], **facts))

        world = self.world
        world.while_routine_running = reads
        sent = len(world.transport.state.sent_batches)
        world.while_running, world.own_connector_call = allowed, True
        world.next_stream = session_turn_sse(*events)
        await self.cog.on_message(self.says(at=at))
        world.while_routine_running = None
        if self.failed:
            raise self.failed[0]
        return [answer.get("deny_message") or "allowed" for answer in self.decisions(sent).values()]

    async def call(
        self, tool, arguments, *, title="Q4 plan", kind="document", can_edit=True, before=None
    ):
        if before is not None and tool != "read":
            await before()
        if tool == "read":
            meta = FileFacts(arguments["file"], kind, title, can_edit).meta()
            result = {"content": [{"type": "text", "text": "revision r1"}], "_meta": meta}
        else:
            result = write_result("Edited.", effect="changed")
        self.world.wire.replies.append(_reply(result))
        answer = await _send(self.world, tool, arguments)
        if answer.get("isError"):
            self.world.wire.replies.pop()
        self.answers.append(answer["content"][0]["text"])

    def edits(self):
        return [
            call.arguments["file"]
            for call in _sent(self.world)
            if isinstance(call.document.operation, FileGrantWrite)
        ]

    async def rows(self, columns="status, end_reason"):
        async with self.world.sessions() as db:
            found = await db.execute(text(f"SELECT {columns} FROM file_grants ORDER BY created_at"))
            return [tuple(row) for row in found]

    async def change(self, statement):
        async with self.world.sessions.begin() as db:
            await db.execute(text(statement))


def _refused(status):
    class Response:
        def __init__(self):
            self.status, self.reason = status, "refused"

    kind = {404: discord.NotFound, 403: discord.Forbidden}.get(status, discord.DiscordServerError)
    return kind(Response(), {"code": 0, "message": "refused"})


@pytest.fixture
async def chat(world, private_chat):
    await _start(world, file_edits=("doc_edit",))
    conversation = await _open(world)
    built = Chat(world, *private_chat(), conversation)
    yield built
    await built.drawn()


EDIT = ("doc_edit", _edit())


async def test_one_press_allows_one_file_and_the_card_counts(chat):
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT], [EDIT], [EDIT]))
        (buttons,) = await chat.asked()
        ((words, _),) = chat.shown()
        assert words == (
            '**Allow edits to the document "Q4 plan" for 30 minutes?**\n'
            "Everyone who can open this file will see the changes."
        )
        assert not chat.edits(), "nothing is edited before the press"
        for wrong in (
            {"user": OTHER},
            {"guild_id": GUILD, "member": chat.http.member(ASKER)},
            {
                "channel_id": "730000000000000099",
                "channel": {"id": "730000000000000099", "type": 1},
            },
            {"message": buttons["allow"][0] | {"id": "730000000000000098"}},
        ):
            assert await chat.press(buttons["allow"], **wrong)
            assert await chat.rows() == [("asking", None)]
        assert await chat.press(buttons["allow"]) is None
    assert turn.result() == ["allowed"] * 3
    assert chat.edits() == ["plan"] * 3
    await chat.cards.look()
    await chat.drawn()
    ((words, buttons),) = chat.shown()
    assert words.startswith('**Daimon can edit "Q4 plan"**\nUntil <t:')
    assert words.endswith(":t>\n3 edits so far") and list(buttons) == ["stop"]

    # A later message needs no new card.
    assert await chat.turn([EDIT], read=()) == ["allowed"]
    assert chat.edits() == ["plan"] * 4
    # Discord can lose either answer after the press has been handled.
    chat.http.callback_error = _refused(404)
    assert await chat.press(buttons["stop"]) is None
    ((words, live),) = chat.shown()
    assert words == '**Stopped editing "Q4 plan"**\n4 edits confirmed.' and not live
    assert "This request has ended" in await chat.press(buttons["stop"])
    assert await chat.rows() == [("ended", "stopped")]


async def test_while_the_stored_discord_facts_are_out_of_date_the_answer_says_so(chat):
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    async with _stale_discord_facts(chat.world):
        assert await chat.turn([EDIT], read=()) == [SPACES_UNREAD]
        assert chat.edits() == ["plan"]
    assert await chat.turn([EDIT], read=()) == ["allowed"]
    assert chat.edits() == ["plan"] * 2


async def test_after_stop_or_cancel_the_same_message_asks_no_more(chat):
    async def stop_then_go_on():
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
        async with hang_limit("the first file edit to start"):
            while not chat.edits():
                await asyncio.sleep(0.01)
        ((_, buttons),) = chat.shown()
        await chat.press(buttons["stop"])

    hold = asyncio.Event()

    async def held(request):
        await hold.wait()
        return _reply(write_result("Edited.", effect="changed"))

    call = chat.call

    async def slow(tool, arguments, **facts):
        if tool != "doc_edit":
            return await call(tool, arguments, **facts)
        chat.world.wire.replies.append(held)
        await _send(chat.world, tool, arguments)

    chat.call = slow
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT], [EDIT]))
        await stop_then_go_on()
        ((words, _),) = chat.shown()
        assert words.endswith("No edits confirmed.\nOne edit is still finishing.")
        hold.set()
    chat.call = call
    assert turn.result() == ["allowed", STOPPED]
    await chat.cards.look()
    await chat.drawn()
    ((words, _),) = chat.shown()
    assert words == '**Stopped editing "Q4 plan"**\n1 edit confirmed.'

    # The next message asks again, and Cancel holds in the same way.
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT], [EDIT]))
        (buttons,) = await chat.asked()
        assert await chat.press(buttons["cancel"]) is None
    assert turn.result() == [CANCELLED, CANCELLED]
    assert chat.shown()[-1] == ('**Not editing "Q4 plan"**\nNothing was changed.', {})
    assert len(chat.shown()) == 2 and len(chat.edits()) == 1


async def test_six_files_and_two_edits_of_one_file_at_once(chat):
    files = [f"file{number}" for number in range(6)]
    batch = [("doc_edit", _edit(file)) for file in files]
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([*batch, batch[0]], read=files))
        cards = await chat.asked(5)
        assert len(cards) == 5
        for buttons in cards:
            await chat.press(buttons["allow"])
    answers = dict(zip([*files, "again"], turn.result(), strict=True))
    assert answers["again"] == answers[files[0]], "one question answers both edits of a file"
    (left_out,) = {file for file in files if answers[file] != "allowed"}
    assert answers[left_out].startswith("I already asked about 5 files for this message.")
    allowed = [file for file in [*files, files[0]] if file != left_out]
    assert sorted(chat.edits()) == sorted(allowed)
    assert len(chat.shown()) == 5


@pytest.mark.parametrize("late", ["press", "timer"])
async def test_a_question_nobody_answers_in_time(chat, late):
    if late == "timer":
        # The shortest time a card is still shown for.
        shortest = int(CARD_TURN_MARGIN.total_seconds())
        policy = chat.world.deps.tool_safety.model_copy(update={"confirmation_timeout_s": shortest})
        chat.bot.runtime.turn_deps = replace(chat.world.deps, tool_safety=policy)
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        if late == "press":
            (buttons,) = await chat.asked()
            await chat.change("UPDATE file_grants SET ask_until = now() - interval '1 second'")
            assert "This request has ended" in await chat.press(buttons["allow"])
            await chat.cards.look()
            await chat.drawn()
    assert turn.result() == [UNANSWERED] and not chat.edits()
    await chat.drawn()
    assert chat.shown() == [("**This request has ended**\nAsk again.", {})]


async def test_a_restart_while_the_card_asks(chat):
    turn = asyncio.create_task(chat.turn([EDIT]))
    (buttons,) = await chat.asked()
    after = chat.restarted()
    for answer in ("allow", "cancel"):
        assert "This request has ended" in await chat.press(buttons[answer], cards=after)
    assert await chat.rows() == [("asking", None)], "only the process that asked takes an answer"
    await after.look()
    while after._drawing:
        await asyncio.sleep(0.005)
    assert chat.shown() == [("**This request has ended**\nAsk again.", {})]
    assert await chat.rows() == [("ended", "unanswered")]
    turn.cancel()
    with suppress(asyncio.CancelledError):
        await turn
    assert not chat.edits()


@pytest.mark.parametrize("restarted", [False, True])
async def test_cancel_on_the_old_question_stops_live_edits(chat, restarted):
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        assert await chat.press(buttons["allow"]) is None
    assert turn.result() == ["allowed"]
    if restarted:
        chat.cards = chat.restarted()
    assert not chat.cards._questions
    reply = await chat.press(buttons["cancel"])
    assert await chat.rows() == [("ended", "stopped")]
    assert reply is None
    assert chat.shown() == [('**Stopped editing "Q4 plan"**\n1 edit confirmed.', {})]


async def test_cancel_stops_edits_that_began_while_it_was_read(chat, monkeypatch):
    read, before_allow = grants.read_card, []

    async def read_before_allow(db, grant_id):
        return before_allow.pop() if before_allow else await read(db, grant_id)

    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        (asking,) = chat.cards._questions
        async with chat.world.sessions() as db:
            card = await read(db, asking)
        assert await chat.press(buttons["allow"]) is None
    assert turn.result() == ["allowed"]
    monkeypatch.setattr(grants, "read_card", read_before_allow)
    before_allow.append(card)

    assert await chat.press(buttons["cancel"]) is None
    assert await chat.rows() == [("ended", "stopped")]


async def test_only_the_process_that_can_draw_may_allow(chat):
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        chat.cards._may_draw = lambda: False
        reply = await chat.press(buttons["allow"])
        after_allow = await chat.rows()
        cancelled = await chat.press(buttons["cancel"])
    assert after_allow == [("asking", None)]
    assert "This request has ended. Ask again." in reply
    assert cancelled is None
    assert turn.result() == [CANCELLED]
    assert not chat.edits()


async def test_question_cleanup_failure_is_logged_after_turn_cancellation(chat, monkeypatch):
    failure = OSError("database unavailable")

    async def fail_to_close(*args, **kwargs):
        raise failure

    turn = asyncio.create_task(chat.turn([EDIT]))
    try:
        await chat.asked()
        (question,) = chat.cards._questions.values()
        assert question.task is not None
        with monkeypatch.context() as patch, capture_logs() as logs:
            patch.setattr(grants, "close_question", fail_to_close)
            turn.cancel()
            with suppress(asyncio.CancelledError):
                await turn
            await asyncio.wait({question.task})
        assert any(
            event["event"] == "bg_task_failed"
            and event["task_name"] == "file_edit.question"
            and event["exc_info"] is failure
            for event in logs
        )
    finally:
        turn.cancel()
        with suppress(asyncio.CancelledError):
            await turn


async def test_a_restart_during_an_edit(chat):
    """The new process counts the edit, and Stop on the old card works."""
    after = chat.restarted()

    async def while_sent(request):
        chat.cards._may_draw = lambda: False  # The old process is gone.
        await after.look()
        return _reply(write_result("Edited.", effect="changed"))

    async def through(tool, arguments, **facts):
        if tool != "doc_edit":
            return await call(tool, arguments, **facts)
        chat.world.wire.replies.append(while_sent)
        await _send(chat.world, tool, arguments)

    call, chat.call = chat.call, through
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    chat.cards = after
    await after.look()
    await chat.drawn()
    ((words, buttons),) = chat.shown()
    assert words.endswith("1 edit so far")
    # A data server process that died in the middle leaves an edit nobody can confirm.
    await chat.change(
        "INSERT INTO file_grant_attempts (id, grant_id, state, started_at)"
        " SELECT gen_random_uuid(), id, 'open', now() - interval '3 minutes' FROM file_grants"
    )
    async with chat.world.sessions.begin() as db:
        await grants.sweep(db)
    await after.look()
    await chat.drawn()
    assert chat.shown()[0][0].endswith(
        "1 edit so far\n1 edit could not be confirmed. Check the file."
    )
    assert await chat.press(buttons["stop"]) is None
    assert await chat.rows() == [("ended", "stopped")]


@pytest.mark.parametrize("status", [404, 403, 500, aiohttp.ClientError("lost")])
async def test_a_card_that_cannot_be_drawn(chat, status):
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    chat.refusals.append(("PATCH", status))
    await chat.cards.look()
    await chat.drawn()
    if status in (404, 403):
        assert await chat.rows() == [("ended", "card_lost")], "no card, so no Stop, so no edits"
        async with asyncio.TaskGroup() as tasks:
            turn = tasks.create_task(chat.turn([EDIT]))
            (buttons,) = await chat.asked()  # The next edit asks with a new card.
            await chat.press(buttons["cancel"])
        assert turn.result() == [CANCELLED]
        return
    assert await chat.rows("status, refresh_failures") == [("live", 1)]
    await chat.cards.look()
    assert not chat.cards._drawing, "it waits before the next try"
    await chat.change("UPDATE file_grants SET next_refresh_at = now()")
    await chat.cards.look()
    await chat.drawn()
    assert chat.shown()[0][0].endswith("1 edit so far")


@pytest.mark.parametrize("status", [403, aiohttp.ClientError("lost")])
async def test_a_card_that_cannot_be_posted(chat, status):
    chat.refusals.append(("POST", status))
    chat.refused_for = 2  # Both edits wait on the one card before it is refused.
    assert await chat.turn([EDIT, EDIT]) == ["I couldn't show the question here. Ask again."] * 2
    assert await chat.rows() == [("ended", "not_shown")] and not chat.edits()


async def test_a_file_that_was_not_read_or_is_view_only_gets_no_card(chat):
    (unread,) = await chat.turn([EDIT], read=())
    assert unread == "Read the file first, then send the edit again."
    (view_only,) = await chat.turn([EDIT], can_edit=False)
    assert view_only.startswith("You can open this file but not change it.")
    (link,) = await chat.turn([("doc_edit", _edit("https://docs.example/d/1"))], read=())
    assert link == "Use the file id that you read."
    assert not chat.shown() and await chat.rows() == []


async def test_the_card_ends_by_itself(chat):
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    await chat.change("UPDATE file_grants SET expires_at = now()")
    await chat.cards.look()
    await chat.drawn()
    assert chat.shown() == [
        ('**Finished editing "Q4 plan"**\n1 edit confirmed.\nAsk again to continue.', {})
    ]
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT], at=datetime.now(UTC) + timedelta(seconds=1)))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    chat.cards._servers = lambda: ()
    await chat.cards.look()
    await chat.drawn()
    assert chat.shown()[-1][0] == (
        '**Stopped editing "Q4 plan"**\n1 edit confirmed.\nDaimon can\'t edit files right now.'
    )


@pytest.mark.parametrize("event", ["left", "removed"])
async def test_leaving_waits_for_a_persons_own_request_without_a_deadlock(chat, event):
    """A person's own request locks their account, then their place in the member list."""
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    assert turn.result() == ["allowed"]
    world = chat.world
    async with world.sessions.begin() as db:
        await workspace_members.replace_members(
            db,
            tenant_id=world.room.tenant_id,
            members={ASKER: False},
            workspace_name="Workspace",
            now=datetime.now(UTC),
        )
    sync = MemberSync(world.sessions)
    async with asyncio.TaskGroup() as tasks, world.sessions.begin() as db:
        await db.execute(text("SET LOCAL lock_timeout = '300ms'"))
        await db.execute(
            text(
                "SELECT id FROM accounts WHERE id = (SELECT account_id FROM file_grants) FOR UPDATE"
            )
        )
        leaving = sync.left(int(GUILD), int(ASKER)) if event == "left" else sync.removed(int(GUILD))
        tasks.create_task(leaving)
        waiting = text(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock'"
        )
        async with asyncio.timeout(5):
            while not await db.scalar(waiting):
                await asyncio.sleep(0.01)
        listed = await db.scalars(text("SELECT platform_user_id FROM workspace_members FOR SHARE"))
        assert listed.all() == [ASKER]
    assert await chat.rows() == [("ended", "access_lost")]


@pytest.mark.parametrize(
    "detected_by", ["member_event", "card_watch", "signed_edit", "bot_removed", "deny_rule"]
)
async def test_leaving_the_workspace_ends_file_permissions(chat, detected_by):
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        await chat.press(buttons["allow"])
    assert turn.result() == ["allowed"]
    world = chat.world
    if detected_by == "member_event":
        await MemberSync(world.sessions).left(int(GUILD), int(ASKER))
        assert await chat.rows() == [("ended", "access_lost")]
    elif detected_by == "bot_removed":
        async with world.sessions.begin() as db:
            await workspace_members.replace_members(
                db,
                tenant_id=world.room.tenant_id,
                members={ASKER: False},
                workspace_name="Workspace",
                now=datetime.now(UTC),
            )
        await MemberSync(world.sessions).removed(int(GUILD))
        async with world.sessions() as db:
            assert await workspace_members.list_synced(db, tenant_ids=[world.room.tenant_id]) == {}
        assert await chat.rows() == [("ended", "access_lost")]
    elif detected_by == "card_watch":
        for offset in (timedelta(days=-1), timedelta()):
            async with world.sessions.begin() as db:
                await workspace_members.replace_members(
                    db,
                    tenant_id=world.room.tenant_id,
                    members={OTHER: False},
                    workspace_name="Workspace",
                    now=datetime.now(UTC) + offset,
                )
            if offset:
                await chat.cards.look()
                assert await chat.rows() == [("live", None)]
    elif detected_by == "deny_rule":
        (registration,) = eligible_door_registrations(world.settings)

        async def change_the_rule():
            await _set_tool(
                world.room,
                "tools/doc_edit",
                "deny",
                space=named_space_id(world.room.tenant_id, "member"),
                url=registration.local_url,
            )

        assert await chat.turn([EDIT], read=(), before=change_the_rule) == ["allowed"]
        assert chat.answers[-1] == REFUSE_WRITE_NEEDS_PERSON
    else:

        async def leave():
            raw = world.room.raw
            members = tuple(m for m in raw.members if m.id != ASKER)
            world.discord.load(replace(raw, members=members))
            await mark_material_change(world.sessions, world.room.tenant_id)

        assert await chat.turn([EDIT], read=(), before=leave) == ["allowed"]
        assert chat.answers[-1] == REFUSE_NO_ELIGIBLE_SPACE
        assert await chat.rows() == [("ended", "access_lost")]
    await chat.cards.look()
    await chat.drawn()
    assert await chat.rows() == [("ended", "access_lost")]
    assert chat.edits() == ["plan"]
    assert chat.shown() == [
        (
            '**Daimon can no longer edit "Q4 plan"**\n1 edit confirmed.\n'
            "You lost access through this Discord server.",
            {},
        )
    ]


async def test_admission_denial_during_a_signed_edit_ends_permission(chat, monkeypatch):
    async with asyncio.TaskGroup() as tasks:
        turn = tasks.create_task(chat.turn([EDIT]))
        (buttons,) = await chat.asked()
        assert await chat.press(buttons["allow"]) is None
    assert turn.result() == ["allowed"]

    def deny_agent(*args):
        raise AdmissionDenied(reason="invoker_not_allowed")

    async def deny():
        # patch-ok: inject the exception at the last admission check, after live access passed.
        patch.setattr("daimon.core.door_private.require_run_agent", deny_agent)

    with monkeypatch.context() as patch:
        assert await chat.turn([EDIT], read=(), before=deny) == ["allowed"]
    assert chat.edits() == ["plan"]
    assert await chat.rows() == [("ended", "access_lost")]
    await chat.cards.look()
    await chat.drawn()
    ((words, buttons),) = chat.shown()
    assert words.startswith('**Daimon can no longer edit "Q4 plan"**') and not buttons


@pytest.mark.parametrize("allowed", [False, True], ids=["nothing-allowed", "allowed-in-the-chat"])
async def test_a_routine_neither_asks_nor_uses_what_the_chat_allowed(chat, allowed):
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(chat.turn([EDIT] if allowed else []))
        if allowed:
            await chat.press((await chat.asked())[0]["allow"])
    before = (await chat.rows("status, version"), len(chat.shown()), chat.edits())
    answers = []

    async def during_the_fire():
        credential = await _verified_dm_credential(chat.world)
        assert credential.routine_execution is not None
        # What is the person's own is closed to a routine: their files, to read or to edit.
        assert not (await _send(chat.world, "report", {})).get("isError")
        answers.append(await _send(chat.world, "read", {"file": "plan"}))
        answers.append(await _send(chat.world, *EDIT))

    sent = len(_decisions(chat.world))
    await _run_private_routine(chat.world, during_the_fire, _asks(chat.world, *EDIT))
    (decision,) = _decisions(chat.world)[sent:]
    assert decision["result"] == "deny"
    assert "nobody is here to approve it, so it did not run" in decision["deny_message"]
    # The call says no by itself too, should one get past the pause.
    for answer in answers:
        assert answer["isError"]
        assert answer["content"][0]["text"] == NOT_IN_THIS_PLACE.format(name="tools")
    assert (
        await chat.rows("status, version"),
        len(chat.shown()),
        chat.edits(),
    ) == before


@pytest.mark.parametrize(
    "caller",
    [
        {"platform": "slack"},
        {"asked_by": "another-agent"},
        {"act_for_creator": True, "human_invocation": False},
    ],
    ids=["slack", "agent-chat", "nobody-asking"],
)
async def test_only_a_person_in_a_private_discord_chat_is_asked(chat, monkeypatch, caller):
    """Everything else about the turn is right, and the cards are at hand."""
    real = run.private_receiver_listing

    def elsewhere(admission, thread_id, **options):
        return real(
            replace(admission, grant=replace(admission.grant, **caller)), thread_id, **options
        )

    monkeypatch.setattr(run, "private_receiver_listing", elsewhere)
    assert await chat.turn([EDIT]) == ["You can't use this tool here."]
    assert not chat.shown() and not await chat.rows() and not chat.edits()
