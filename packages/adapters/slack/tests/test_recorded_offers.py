"""Where messages are recorded: follow-ups offered to the running reply, and follow-ups that
come while a continuation runs."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any
from uuid import uuid4

import pytest
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.core.errors import DaimonError
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import VideoAttachment
from daimon.core.scope import DeploymentDefault
from daimon.core.turn import steering
from daimon.core.turn.notices import FAILED_NOTICE, UNSURE_NOTICE
from daimon.testing.hang_limit import hang_limit
from sqlalchemy.ext.asyncio import AsyncEngine

from .recorded_slack import (
    ALICE,
    BOB,
    CHANNEL,
    TEAM,
    TENANT,
    Process,
    Room,
    Row,
    mention,
    open_room,
    until,
)

#: A backend whose replies take shared files as bytes, and watch clips.
FILES_AND_CLIPS = "selfhosted.loop"

TAKEN: Row = (True, "taken", False, True)
CARD: Row = (True, "card", False, True)
TOLD: Row = (True, "failed", True, True)
WAITS: Row = (False, None, False, True)


@pytest.fixture
async def room(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Room]:
    async with open_room(db_committing_engine) as opened:
        yield opened


class Listener:
    """Makes the running reply take follow-ups, and answers each offer with `status`."""

    def __init__(self, process: Process, event: dict[str, Any], status: str = "processed") -> None:
        self.offered: list[str] = []
        key = (TEAM, event["channel"], event["ts"])
        processing = process.app._processing  # pyright: ignore[reportPrivateUsage]
        reply = processing.reply(key)
        assert reply is not None
        self.reply = reply
        reply.person, reply.session, reply.profile = ALICE, "session", "default"

        async def steer(text: str, _key: str, _media: Sequence[Any]) -> str:
            self.offered.append(text)
            return status

        async def end() -> None:
            return None

        reply.open("session", steer, end, reports_inputs=True)


def _agent_is(process: Process, name: str) -> None:
    """The agent the workspace's channels use."""
    object.__setattr__(
        process.app.runtime, "deployment_default", DeploymentDefault(agent_name=name)
    )


async def _ends(room: Room, process: Process, running: asyncio.Task[None]) -> None:
    room.agents.may_answer.set()
    async with hang_limit("the running turn"):
        await running
    await process.idle()


@pytest.mark.parametrize("agent", ["daimon", "other"])
async def test_a_follow_up_joins_only_the_reply_of_its_own_agent(room: Room, agent: str) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    listener, more = Listener(process, first), mention("more", thread=first["ts"])
    _agent_is(process, agent)
    await process.hear(more)
    joined = agent == "daimon"
    assert len(listener.offered) == (1 if joined else 0)
    assert room.slack.reactions(more) == ({"eyes"} if joined else {"hourglass_flowing_sand"})
    _agent_is(process, "daimon")
    await _ends(room, process, running)
    assert await process.row(more) == (TAKEN if joined else CARD)
    assert len(room.agents.asked) == (1 if joined else 2)
    assert room.slack.reactions(more) == set()


async def test_a_follow_up_of_somebody_else_is_not_offered(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    listener, more = Listener(process, first), mention("more", user=BOB, thread=first["ts"])
    await process.hear(more)
    assert listener.offered == []
    await _ends(room, process, running)
    assert await process.row(more) == CARD


async def test_nothing_is_offered_before_the_card_is_up(room: Room) -> None:
    process, first = await room.process(), mention()
    reached, go_on = room.slack.hold("chat.postMessage")
    running = process.hears(first)
    await reached.wait()
    listener, more = Listener(process, first), mention("more", thread=first["ts"])
    _agent_is(process, "daimon")
    process.app._processing.set_responder((TEAM, CHANNEL, first["ts"]), "daimon")  # pyright: ignore[reportPrivateUsage]
    await process.hear(more)
    assert listener.offered == []
    go_on.set()
    await _ends(room, process, running)
    assert await process.row(more) == CARD


@pytest.mark.parametrize(
    ("when", "what", "row"),
    [
        ("looking", "fails", CARD),
        ("looking", "lost", WAITS),
        ("looking", "stops", TOLD),
        ("loading", "nothing", TAKEN),
        ("loading", "fails", CARD),
        ("loading", "lost", WAITS),
        ("loading", "stops", TOLD),
    ],
)
async def test_a_follow_up_is_not_offered_once_the_process_may_not_act(
    room: Room, when: str, what: str, row: Row
) -> None:
    """It changes while the process reads which agent answers here, or the message's files."""
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    listener, more = Listener(process, first), mention("more", thread=first["ts"])
    _agent_is(process, "daimon")
    queue = process.messages.queue
    offer = queue.offer_for_answer

    def changes(now: str) -> None:
        if now != when:
            return
        if what == "fails":
            raise RuntimeError("no answer")
        if what == "lost":
            process.heartbeat.lost.set()
        elif what == "stops":
            process.app.begin_stop()

    async def offers(*given: Any, answer: Any, load: Any) -> str:
        async def looks() -> str | None:
            found = await answer()
            changes("looking")
            return found

        async def loads() -> steering.Attached:
            changes("loading")
            return steering.Attached("more")

        return await offer(*given, answer=looks, load=loads if when == "loading" else load)

    queue.offer_for_answer = offers
    await process.hear(more)
    assert len(listener.offered) == (1 if what == "nothing" else 0)
    if what in ("lost", "stops"):
        assert room.slack.reactions(more) == set(), "it would promise a turn"
    await _ends(room, process, running)
    assert await process.row(more) == row
    assert len(room.agents.asked) == (2 if row == CARD else 1)
    assert len(room.slack.notices()) == (1 if row == TOLD else 0)
    if what == "lost":
        await process.gone()
        following = await room.process()
        await following.round()
        assert room.slack.notices() == [FAILED_NOTICE]


@pytest.mark.parametrize("where", ["preparing", "reading"])
async def test_files_that_never_load_hold_up_neither_the_offer_nor_the_thread(
    room: Room, where: str
) -> None:
    """One limit for both: what was prepared is read only once the reply takes it."""
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    listener = Listener(process, first)
    listener.reply.profile = FILES_AND_CLIPS
    _agent_is(process, "daimon")
    place = "https://files.slack.com/a.txt"
    file = {"id": "F1", "name": "a.txt", "mimetype": "text/plain", "size": 3}
    file |= {"url_private": place, "url_private_download": place}
    more = mention("more", thread=first["ts"], files=[file])
    asked = asyncio.Event()

    async def never(*_: Any) -> Any:
        asked.set()
        await asyncio.Event().wait()

    async def prepared(*_: Any) -> steering.Attached:
        clips = [VideoAttachment(f"{n}.mp4", 3, never) for n in range(2)]
        return steering.Attached(
            "more", videos=clips, files=[WorkspaceFile(f"{n}.txt", 3, never) for n in range(3)]
        )

    attached = process.app._attached  # pyright: ignore[reportPrivateUsage]
    process.app._attached = never if where == "preparing" else prepared  # type: ignore[method-assign]
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(app_module, "_OFFER_LOAD_S", 0.05)
        async with hang_limit("the offer"):
            await process.hear(more)
    process.app._attached = attached  # type: ignore[method-assign]
    assert asked.is_set()
    # A file that cannot be read is left out, as on every turn; its line stays in the text.
    assert listener.offered == ([] if where == "preparing" else ["more"])
    assert room.slack.reactions(more) == (
        {"hourglass_flowing_sand"} if where == "preparing" else {"eyes"}
    )
    room.agents.may_answer.set()
    await running


async def test_an_offer_nobody_can_settle_gets_one_uncertain_notice(room: Room) -> None:
    process, first = await room.process(), mention()
    running = await process.busy_with(first)
    Listener(process, first, status="unknown")
    _agent_is(process, "daimon")
    more = mention("more", thread=first["ts"])
    await process.hear(more)
    offered = "SELECT offered_intent_id IS NOT NULL FROM slack_event_dedup WHERE event_ts = :ts"
    assert await room.sql(offered, ts=more["ts"])
    room.agents.may_answer.set()
    await running
    await until(lambda: not process.holds(more))
    assert len(room.agents.asked) == 1, "the reply may have it: it must not be answered twice"
    await room.sql(
        "UPDATE slack_event_dedup SET pass_seen_at = now() - interval '601 s' WHERE event_ts = :ts",
        ts=more["ts"],
    )
    await process.round()
    await process.round()
    assert room.slack.notices() == [UNSURE_NOTICE]
    assert await process.row(more) == (True, "unknown", True, True)


# --- Continuations ---


async def _continues(process: Process, thread: str) -> None:
    client = await resolve_web_client(process.app.runtime, team_id=TEAM)
    assert client is not None
    await process.app.dispatch_continuations_in_thread(
        web_client=client,
        tenant_id=TENANT,
        channel=CHANNEL,
        thread_id=thread,
        account_id=uuid4(),
        team_id=TEAM,
    )


@pytest.mark.parametrize("how", ["ends", "fails"])
async def test_a_follow_up_during_a_continuation_runs_after_it_or_is_told(
    room: Room, how: str
) -> None:
    process, thread = await room.process(), mention()["ts"]
    reached, go_on = asyncio.Event(), asyncio.Event()

    async def continuation(**_: Any) -> None:
        reached.set()
        await go_on.wait()
        if how == "fails":
            raise DaimonError("the dispatch is broken")

    process.app._dispatch_continuations = continuation  # type: ignore[method-assign]
    work = asyncio.create_task(_continues(process, thread))
    await reached.wait()
    more = mention("more", thread=thread)
    await process.hear(more)
    assert await process.row(more) == WAITS
    go_on.set()
    await asyncio.gather(work, return_exceptions=True)
    await process.idle()
    assert await process.row(more) == (CARD if how == "ends" else TOLD)
    assert len(room.agents.asked) == (1 if how == "ends" else 0)
    assert len(room.slack.notices(thread=thread)) == (0 if how == "ends" else 1)


async def test_no_continuation_starts_once_the_process_may_not_act(room: Room) -> None:
    process, ran = await room.process(), False

    async def continuation(**_: Any) -> None:
        nonlocal ran
        ran = True

    process.app._dispatch_continuations = continuation  # type: ignore[method-assign]
    process.heartbeat.lost.set()
    await _continues(process, mention()["ts"])
    assert not ran
