"""The setting on and off beside each other: what one process leaves, the next one finishes."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.admissions import Claim
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.boot_sweep import retire_orphaned_turns
from daimon.core.stores.turn_card_intents import list_recoverable_turn_card_intents
from daimon.core.turn.notices import FAILED_NOTICE, FORM_FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.teams_claims import start_process
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from structlog.testing import capture_logs

from .conftest import CHANNEL_ID, OTHER_AAD_OBJECT_ID, FakeSender, make_channel_activity
from .message_rows import (
    GatedSender,
    Row,
    Sessions,
    Turns,
    app,
    ask,
    change,
    end,
    idle,
    left_by,
    look,
    message,
    private,
    rounds,
    row,
    rows,
    settle,
    texts,
    until,
)
from .message_rows import scripted as scripted
from .message_rows import sessions as sessions

CARD = Row("card", False, False)
TOLD = Row("failed", True, False)
WAITING = Row(None, False, True)
LOST = OperationalError("SELECT", {}, Exception("connection lost"))


def _thread(n: int) -> str:
    return f"{CHANNEL_ID};messageid={n}"


async def test_reader_after_writer(sessions: Sessions, scripted: Turns) -> None:
    """Switched off and restarted: each channel message is told once, a personal one answered."""
    waiting, old, marked, failed = (ask(f"w{n}", thread=_thread(n)) for n in range(4))
    personal = ask("dm", kind="dm", thread="a:one")
    await left_by(sessions, waiting, old, marked, failed, personal)
    await change(sessions, "created_at = now() - interval '11 minutes'", old)
    await change(sessions, "offered_intent_id = gen_random_uuid()", marked)
    await change(sessions, "ending = 'failed', decided_at = now(), handled = true", failed)
    sender = FakeSender()
    reader = app(sessions, sender, writes=False)
    await reader._reclaim()
    await settle(reader)
    await rounds(reader, 2)

    assert sorted(said for said in texts(sender) if said in (FAILED_NOTICE, UNSURE_NOTICE)) == (
        sorted([FAILED_NOTICE] * 3 + [UNSURE_NOTICE])
    )
    assert scripted.given("w0", "w1", "w2", "w3", "dm") == [["dm"]]
    assert [await row(sessions, item) for item in (waiting, old, marked, failed)] == [
        TOLD,
        TOLD,
        Row("unknown", True, False),
        TOLD,
    ]


@pytest.mark.parametrize("on", [True, False, None])
async def test_typed_name_notice(sessions: Sessions, on: bool | None) -> None:
    asked, sender = ask("@daimon hi", by_name=True, unprompted=True), FakeSender()
    await left_by(sessions, asked)
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=on)):
        await rounds(app(sessions, sender, writes=False), 2)
    assert texts(sender) == ([FAILED_NOTICE] if on else [])
    left = await row(sessions, asked)
    expected = {True: TOLD, False: Row("refused", True, False)}
    assert left == expected[on] if on is not None else left is not None and not left.shown


@pytest.mark.parametrize("writes", [True, False])
@pytest.mark.parametrize("why", ["refused", "no-sender", "unreadable", "unknown-audience"])
async def test_no_public_fallback(sessions: Sessions, why: str, writes: bool) -> None:
    sender = FakeSender(refuse_on=set(range(99)), refuse_status=400)
    asked = ask("for me", is_targeted=True, sender_id="" if why == "no-sender" else "29:u")
    await left_by(sessions, asked)
    await change(sessions, "created_at = now() - interval '11 minutes'", asked)
    if why == "unreadable":
        await change(sessions, """message = '{"kind": "x", "is_targeted": true}'""", asked)
    if why == "unknown-audience":
        await change(sessions, """sender_only = NULL, message = '{"kind": "x"}'""", asked)
    teams = app(sessions, sender, writes=writes)
    await rounds(teams, 2)
    assert all(private(activity) for activity in sender.activities)
    left = await row(sessions, asked)
    assert left is not None and not left.shown
    await change(sessions, "pass_seen_at = now() - interval '11 minutes'", asked)
    await rounds(teams, 2)
    assert (await row(sessions, asked) or WAITING).ending == "expired"
    assert all(private(activity) for activity in sender.activities)


@pytest.mark.parametrize("by", ["pass", "reclaim", "stale", "stale reader"])
@pytest.mark.parametrize("column", ["true", "NULL"])
async def test_a_message_that_may_be_private_is_answered_to_nobody_else(
    sessions: Sessions, scripted: Turns, by: str, column: str
) -> None:
    """Its words still read, but do not say who saw it: the column does, or nothing does."""
    sender, asked = FakeSender(), ask("for me")
    await left_by(sessions, asked, mode="writer" if by == "pass" else "reader")
    await change(
        sessions,
        f"message = message - 'is_targeted', sender_only = {column}",
        asked,
    )
    if "stale" in by:
        await change(sessions, "created_at = now() - interval '11 minutes'", asked)
    teams = app(sessions, sender, writes="reader" not in by)
    if by != "pass":
        async with sessions.begin() as session:
            await start_process(session, teams.runtime.owner_key, teams._admissions.mode)
        await teams._reclaim()
        await settle(teams)
    await rounds(teams, 2)
    assert scripted.seen == [] and all(private(activity) for activity in sender.activities)
    assert len(sender.sent) == (1 if column == "true" else 0)
    if (by, column) == ("pass", "NULL"):
        # Settled as owed at once, not tried again every round until it is too old.
        assert await row(sessions, asked) == Row("failed", False, True)


_OLD_RELEASE = "kind = NULL, sender_only = NULL"


async def test_a_personal_row_of_an_old_release_survives_two_restarts(
    sessions: Sessions, scripted: Turns
) -> None:
    personal = ask("dm", kind="dm", thread="a:one", user=OTHER_AAD_OBJECT_ID)
    await left_by(sessions, personal, mode="reader")
    await change(sessions, _OLD_RELEASE, personal)
    writer = app(sessions)
    with patch.object(TeamsApp, "_replay_chat", AsyncMock()):  # it dies before the replay
        await writer._reclaim()
        await rounds(writer)
    async with sessions() as session:
        kind = await session.scalar(text("SELECT kind FROM teams_message_admissions"))
    assert kind == "personal"
    await end(writer)
    sender = FakeSender()
    reader = app(sessions, sender, writes=False)
    await rounds(reader)
    await reader._reclaim()
    await settle(reader)
    assert scripted.given("dm") == [["dm"]] and FAILED_NOTICE not in texts(sender)


@pytest.mark.parametrize("old", [True, False])
@pytest.mark.parametrize("writes", [True, False])
async def test_what_a_reader_left_waiting_is_answered_once(
    sessions: Sessions, scripted: Turns, writes: bool, old: bool
) -> None:
    asked = ask("alpha")
    await left_by(sessions, asked, mode="reader")
    if old:
        await change(sessions, _OLD_RELEASE, asked)
    teams = app(sessions, writes=writes)
    await rounds(teams)
    await teams._reclaim()
    await settle(teams)
    await rounds(teams)
    assert scripted.given("alpha") == [["alpha"]]


@pytest.mark.parametrize("targeted", [False, True])
async def test_an_old_message_of_a_reader_is_told_until_the_notice_is_out(
    sessions: Sessions, scripted: Turns, targeted: bool
) -> None:
    asked = ask("alpha", is_targeted=targeted)
    await left_by(sessions, asked, mode="reader")
    await change(sessions, "created_at = now() - interval '11 minutes'", asked)
    sender = FakeSender(refuse_on={0})
    teams = app(sessions, sender)
    await rounds(teams)
    await teams._reclaim()
    await settle(teams)
    assert sender.sent == [] and await row(sessions, asked) == Row("failed", False, True)
    await rounds(teams)
    assert len(sender.sent) == 1 and await row(sessions, asked) == Row("failed", False, True)
    await rounds(teams, 2)
    assert texts(sender) == [FAILED_NOTICE] * 2 and await row(sessions, asked) == TOLD
    assert [private(said) for said in sender.activities] == [targeted] * 2
    assert scripted.seen == []


async def test_a_refused_second_delivery_leaves_the_first_ones_answer_alone(
    sessions: Sessions, scripted: Turns
) -> None:
    """With the setting off. The process died with the message waiting. It comes again, and is
    refused by now: nothing is said, and the take-over answers it."""
    asked, sender, refused = ask("alpha"), FakeSender(), AsyncMock()
    await left_by(sessions, asked, mode="reader")
    teams = app(sessions, sender, writes=False)
    await rounds(teams)
    again = message(
        make_channel_activity(
            conversation_id=asked.conversation_id, tenant_id="00000000-0000-0000-0000-0000000000ff"
        )
        | {"id": asked.activity_id}
    )
    again.send = again.reply = refused
    with capture_logs() as logs:
        await teams.handle_message(again)
        await settle(teams)
    assert refused.await_count == 0
    assert [each for each in logs if each["log_level"] in ("warning", "error")] == []
    assert await row(sessions, asked) == WAITING
    for _ in range(2):
        await teams._reclaim()
        await settle(teams)
    assert scripted.given("alpha") == [["alpha"]] and "On it." in texts(sender)
    first = ask("beta", thread=_thread(7))
    again.activity.id = first.activity_id
    await teams.handle_message(again)
    assert refused.await_count == 1, "without a row it is refused"


async def test_void_mark(sessions: Sessions, scripted: Turns) -> None:
    """A release without marks took the message: what it was offered before counts no more."""
    asked, sender = ask("alpha"), FakeSender()
    await left_by(sessions, asked)
    await change(sessions, "offered_intent_id = gen_random_uuid()", asked)
    owner = await left_by(sessions, ask("elsewhere", thread=_thread(5)), mode="reader")
    await change(sessions, f"owner_key = {owner}", asked)
    teams = app(sessions, sender)
    await teams._reclaim()
    await rounds(teams, 2)
    assert [words for words in scripted.given("alpha") if words] == [["alpha"]]
    assert UNSURE_NOTICE not in texts(sender)


@pytest.mark.parametrize(
    "body",
    ["[1]", "{}", '{"kind": "channel"}', '{"kind": 5, "files": {"a": 1}, "is_targeted": "?"}'],
)
async def test_a_damaged_message_is_told_and_the_round_goes_on(
    sessions: Sessions, scripted: Turns, body: str
) -> None:
    damaged, behind, sender = ask("alpha"), ask("beta", 1, thread=_thread(5)), FakeSender()
    await left_by(sessions, damaged, behind)
    await change(sessions, f"message = '{body}'", damaged)
    await rounds(app(sessions, sender), 2)
    assert scripted.given("alpha", "beta") == [["beta"]]
    assert texts(sender).count(FAILED_NOTICE) == 1
    assert await row(sessions, damaged) == TOLD and await row(sessions, behind) == CARD


@pytest.mark.parametrize("body", ["by_name", "from_form"])
async def test_flags_are_read_from_words_that_do_not_decode(sessions: Sessions, body: str) -> None:
    asked, sender = ask(), FakeSender()
    await left_by(sessions, asked)
    await change(
        sessions, f"""message = '{{"kind": "x", "is_targeted": false, "{body}": true}}'""", asked
    )
    with patch.object(TeamsApp, "_typed_names_on", AsyncMock(return_value=False)):
        await rounds(app(sessions, sender), 2)
    assert texts(sender) == ([] if body == "by_name" else [FORM_FAILED_NOTICE])


@pytest.mark.parametrize("first", ["confirms", "is-adopted"])
async def test_late_confirmation(sessions: Sessions, first: str) -> None:
    """A process counted as dead is still sending. Whoever confirms first, one is shown."""
    asked, sending, go = ask(), asyncio.Event(), asyncio.Event()

    async def gate(*_: Any) -> None:
        sending.set()
        await go.wait()

    await left_by(sessions, asked)
    await change(
        sessions,
        "ending = 'failed', decided_at = now(), created_at = now() - interval '11 min'",
        asked,
    )
    slow, quick = GatedSender(gate=gate), FakeSender()
    one, two = app(sessions, slow), app(sessions, quick)
    telling = asyncio.ensure_future(look(one))
    await until(sending.is_set, "the first send")
    if first == "confirms":
        go.set()
        await telling
    await end(one)
    await rounds(two)
    go.set()
    await telling
    assert len(slow.sent) + len(quick.sent) == (1 if first == "confirms" else 2)
    assert (await row(sessions, asked) or WAITING).shown


async def test_two_writers_answer_a_message_once(sessions: Sessions, scripted: Turns) -> None:
    one, two, asked = app(sessions), app(sessions), ask("alpha")
    await asyncio.gather(one._admit(asked), two._admit(asked))
    for teams in (one, two):
        await settle(teams)
        await rounds(teams)
    assert scripted.given("alpha") == [["alpha"]]
    assert await row(sessions, asked) == CARD


async def test_debt_after_a_long_outage(sessions: Sessions) -> None:
    """Nobody could look for two days: what is owed is told, not forgotten."""
    asked, sender = ask(), FakeSender()
    await left_by(sessions, asked)
    await change(sessions, "created_at = now() - interval '48 hours'", asked)
    teams = app(sessions, sender)
    with patch.object(app_module.TeamsMessages, "may_scan", AsyncMock(side_effect=LOST)):
        await teams._run_pass()
    assert await teams._admissions.prune(now=datetime.now(UTC)) == 0
    await rounds(teams, 2)
    assert texts(sender) == [FAILED_NOTICE]
    assert await teams._admissions.prune(now=datetime.now(UTC)) == 0, "kept a day from its end"
    await change(sessions, "decided_at = now() - interval '25 hours'", asked)
    assert await teams._admissions.prune(now=datetime.now(UTC)) == 1


@pytest.mark.parametrize("writes", [True, False])
@pytest.mark.parametrize("state", ["served", "refused", "lost", "lost while it asks", "shut"])
async def test_a_round_goes_on_only_where_it_may(
    sessions: Sessions, state: str, writes: bool
) -> None:
    """Asked before each page. A process with the setting off still settles old debts."""
    teams = app(sessions, writes=writes)

    async def refused() -> bool:
        if state == "lost while it asks":
            teams.runtime.heartbeat.lost.set()
        return state == "refused"

    if state == "lost":
        teams.runtime.heartbeat.lost.set()
    if state == "shut":
        teams._messages.shut()
    with patch.object(teams._messages, "_refused_now", refused):
        assert await teams._messages.may_scan() is (state == "served")


async def test_a_withdrawn_organisations_debts_go_with_their_dead_owner(
    sessions: Sessions,
) -> None:
    dead, alive = ask(thread=_thread(1)), ask(thread=_thread(2))
    await left_by(sessions, dead)
    await left_by(sessions, alive, alive=True)
    for inbound in (dead, alive):
        await change(sessions, "created_at = now() - interval '48 hours'", inbound)
    sender = FakeSender()
    teams = app(sessions, sender)

    async def one_round() -> None:
        sleeps: list[float] = []

        async def once(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) > 1:
                raise asyncio.CancelledError

        with (
            patch.object(app_module.asyncio, "sleep", once),
            pytest.raises(asyncio.CancelledError),
        ):
            await REAL_LOOP(teams)

    with (
        patch.object(TeamsApp, "_standing", AsyncMock(return_value="unreadable")) as standing,
        patch.object(TeamsApp, "_refused_now", AsyncMock(return_value=True)),
    ):
        await teams._run_pass()
        await one_round()
        assert set(await rows(sessions)) == {dead.activity_id, alive.activity_id}
        standing.return_value = "withdrawn"
        await teams._run_pass()
        await one_round()
    assert set(await rows(sessions)) == {alive.activity_id}
    assert sender.sent == []


#: Before the suite's fixtures replace them: their own tests run the real loops.
REAL_LOOP = TeamsApp._reclaim_loop
REAL_PASSES = TeamsApp._run_passes


async def test_the_real_loops_answer_a_dead_writers_message(
    sessions: Sessions, scripted: Turns
) -> None:
    asked = ask("alpha")
    await left_by(sessions, asked)
    teams = app(sessions)
    with (
        patch.object(app_module, "RECLAIM_INTERVAL_S", 0.01),
        patch.object(app_module, "PASS_INTERVAL_S", 0.01),
    ):
        loops = [asyncio.ensure_future(each(teams)) for each in (REAL_LOOP, REAL_PASSES)]

        async def answered() -> bool:
            return await row(sessions, asked) == CARD

        await until(answered, "the answer")
        teams.draining = True
        for loop in loops:
            loop.cancel()
        await asyncio.wait(loops)
    await settle(teams)
    assert scripted.given("alpha") == [["alpha"]]
    idle(teams)


async def test_a_changed_setting_comes_with_a_new_process(sessions: Sessions) -> None:
    async def modes() -> dict[int, str]:
        async with sessions() as session:
            found = await session.execute(text("SELECT owner_key, mode FROM message_workers"))
            return {each.owner_key: each.mode for each in found}

    reader, writer = app(sessions, writes=False), app(sessions)
    first, second = ask("alpha"), ask("beta")
    for teams, inbound in ((reader, first), (writer, second)):
        assert await teams._admissions.claim(inbound, now=datetime.now(UTC)) is Claim.ROW
    assert await modes() == {
        reader.runtime.owner_key: "reader",
        writer.runtime.owner_key: "writer",
    }


async def test_an_answer_that_is_up_is_neither_given_again_nor_called_a_failure(
    sessions: Sessions, scripted: Turns
) -> None:
    """The process dies with the answer on screen and nothing of it put away."""
    asked, shown, later = ask("alpha"), FakeSender(), FakeSender()
    first = app(sessions, shown)
    with patch.object(TeamsApp, "_settle", AsyncMock()):
        await first._admit(asked)
        await settle(first)
    assert "On it." in texts(shown)
    await end(first)

    second = app(sessions, later)
    async with sessions() as session:
        left = await list_recoverable_turn_card_intents(session, platform="teams")
    assert len(left) == 1, "the next start finds the card"
    with patch("daimon.core.turn.bookkeeping.interrupt_orphaned_session", AsyncMock()):
        await retire_orphaned_turns(
            anthropic=AsyncMock(), sessionmaker=sessions, sender=later, now=datetime.now(UTC)
        )
    await second._reclaim()
    await rounds(second, 2)
    assert later.sent == [] and scripted.given("alpha") == [["alpha"]]
    assert await row(sessions, asked) == CARD
    async with sessions() as session:
        assert await list_recoverable_turn_card_intents(session, platform="teams") == []
