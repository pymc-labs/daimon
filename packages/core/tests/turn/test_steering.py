"""A message sent while a reply runs is answered once: taken by that reply, or by the next."""

import asyncio
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch

import pytest
from daimon.core.dm_debounce import DmAnswerIdentity, DmBurst
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.turn import hosted_io, steering
from daimon.core.turn.hosted_io import HostedTurnIO, SelfHostedTurnIO
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from mux.contracts.events import Event
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.normalize import normalize
from mux.errors import ProviderError, ScopeViolation, UnsupportedCapability
from mux.state.lease import StaleFence

ENDED = ProviderError("conflict", retryable=False, native_code="turn_not_running")
# The harness refused a steered file, as it refuses a new reply's: "Files sent with this
# message were not saved." The next reply takes the message and says so.
FILES_REFUSED = ProviderError(
    "upstream", retryable=True, native_code="503", native_error_code="workspace_setup_failed"
)
# No harness sends this one; it must not read as this process's own refusal (`NotSent`).
NAMED_LIKE_OURS = ProviderError(
    "conflict", retryable=False, native_code="409", native_error_code="offer_not_sent"
)
SESSION = ResourceRef(
    id="s",
    kind="session",
    provider="selfhosted",
    account_scope_id="t",
    tenant_id="t",
    account_id="a",
)
NOW = datetime(2026, 1, 1, tzinfo=UTC)
IMAGE = {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "aW1n"}}


@pytest.fixture(autouse=True)
def no_gap(monkeypatch):
    monkeypatch.setattr(steering, "_ASK_GAP_S", 0)


class Harness:
    """Scripted answers per key: the first post's, then each retry's; the last repeats."""

    def __init__(self, *answers: str | Exception) -> None:
        self.answers = list(answers)
        self.posts: list[tuple[str, str, Any]] = []
        self.ends = 0

    async def __call__(self, text: str, key: str, media: Any) -> str:
        self.posts.append((text, key, media))
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def end(self) -> None:
        self.ends += 1


def running(harness: Harness, person: str = "ann") -> steering.Reply:
    reply = steering.begin()
    assert steering.bind(person, "s", profile="selfhosted.loop") is reply
    reply.open("s", harness, harness.end)
    return reply


@pytest.mark.parametrize(
    ("answers", "shown", "taken"),
    [
        (("processed",), True, True),
        (("queued", "processed"), True, True),
        (("queued", ENDED), True, False),  # the turn ended without it: undelivered
        (("queued", "queued"), True, False),  # never delivered, even once the turn was ended
        ((ConnectionError(), "processed"), False, True),  # lost reply, then its known state
        ((ConnectionError(), ConnectionError()), False, False),
        ((ENDED,), False, False),
        ((UnsupportedCapability(("steer",), "selfhosted.loop"),), False, False),
        ((FILES_REFUSED,), False, False),  # nothing queued: the turn runs on
        ((NAMED_LIKE_OURS, "processed"), False, True),  # the backend's word, so unknown
    ],
)
async def test_each_offer_is_taken_or_left_for_the_next_reply(answers, shown, taken):
    harness = Harness(*answers)
    reply = running(harness)
    assert await steering.offer(reply, "ann", "also this", "m1") is shown
    await steering.settle(reply)
    assert await steering.took("m1") is taken
    assert not await steering.took("m1"), "a taken message is answered once"
    assert harness.ends == (len(answers) > 1), "a turn still holding it is ended first"


async def test_an_offer_undecided_when_settling_ends_is_decided_before_the_next_reply(
    monkeypatch,
):
    monkeypatch.setattr(steering, "SETTLE_S", 0.05)
    harness = Harness("queued", "processed")
    reply = running(harness)
    assert await steering.offer(reply, "ann", "also this", "m1")
    slow = harness.end

    async def end() -> None:
        await asyncio.sleep(0.1)  # settling hits its bound while the turn ends
        await slow()

    reply._end = end
    await steering.settle(reply)
    assert await steering.took("m1"), "the turn took it: the next reply must not answer it"
    assert not await steering.took("m1")


async def test_a_message_with_files_is_read_once_and_resent_as_first_posted():
    reads: list[str] = []

    async def load() -> steering.Attached:
        reads.append("read")
        notes = WorkspaceFile("notes.txt", 5, kept(b"hello"), "text/plain")
        return steering.Attached(
            "[attachment] notes.txt\nalso this", [cast(Any, IMAGE)], (), [notes]
        )

    harness = Harness("queued", "processed")
    reply = running(harness)
    assert await steering.offer(reply, "ann", "also this", "m1", load)
    await steering.settle(reply)
    assert await steering.took("m1")
    assert reads == ["read"], "the files are read once per offer"
    first, again = harness.posts
    assert first == again, "a resend posts what was first posted"
    text, _, (image, file) = first
    assert text.startswith("[attachment] notes.txt") and image == IMAGE
    assert (file["filename"], file["source"]["data"]) == ("notes.txt", "aGVsbG8=")
    unbound = steering.begin()
    steering.bind("ann", "s")
    unbound.open("s", harness, harness.end)
    assert not await steering.offer(unbound, "ann", "", "m2", load), "no profile: files wait"
    failing = running(Harness("processed"))

    async def unreadable() -> steering.Attached:
        raise ConnectionError

    assert not await steering.offer(failing, "ann", "also", "m3", unreadable), "the next takes it"


class PausedTurn:
    """A harness turn paused for an approval: it holds a steered message until it continues
    (delivered) or ends (undelivered)."""

    def __init__(self) -> None:
        self.inputs: dict[str, str] = {}
        self.cancels = 0

    async def steer(self, text: str, key: str, media: Any) -> str:
        state = self.inputs.setdefault(key, "queued")
        if state == "undelivered":
            raise ENDED
        return state

    def finish(self, delivered: bool) -> None:
        state = "processed" if delivered else "undelivered"
        self.inputs = {key: state for key in self.inputs}

    async def end(self) -> None:  # the IO skips it once the turn ended or its stop asked
        if "queued" in self.inputs.values():
            self.cancels += 1
            self.finish(delivered=False)


@pytest.mark.parametrize(
    ("ending", "taken", "cancels"),
    [
        ("stopped", False, 0),  # the Stop already ended the turn
        ("deadline", False, 1),  # denied and left running: the host ends it
        ("approved", True, 0),  # the continuation took it
    ],
)
async def test_a_message_steered_into_a_paused_reply_is_answered_once(ending, taken, cancels):
    turn = PausedTurn()
    reply = steering.begin()
    steering.bind("ann", "s")
    reply.open("s", turn.steer, turn.end)
    assert await steering.offer(reply, "ann", "also this", "m1")
    if ending != "deadline":
        turn.finish(delivered=ending == "approved")
    await steering.settle(reply)
    assert await steering.took("m1") is taken, "taken, or else it starts the next reply"
    assert turn.cancels == cancels


async def test_only_the_same_persons_text_reaches_an_open_running_reply():
    harness = Harness()
    unopened = steering.begin()
    steering.bind("ann", "s")
    assert not await steering.offer(unopened, "ann", "early", "m0")
    reply = running(harness)
    assert not await steering.offer(reply, "bob", "mine", "m1")
    assert not await steering.offer(reply, "ann", "  ", "m2")
    assert not await steering.offer(reply, "ann", "yes", "m3")  # answers an approval
    assert steering.bind("bob", "s") is None, "the first turn binds the reply"
    await steering.settle(reply)
    assert not await steering.offer(reply, "ann", "late", "m4")
    assert harness.posts == []


async def test_a_thread_drain_finishes_what_a_reply_took_and_runs_the_rest():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, tuple[str, str]] = ThreadQueue(held, {}, start_turn=held.start_turn)
    harness = Harness("processed")
    finished: list[list[tuple[str, str]]] = []
    ran: list[list[tuple[str, str]]] = []

    async def finish(messages: list[tuple[str, str]]) -> None:
        finished.append(messages)

    async def run(batch: list[tuple[str, str]]) -> None:
        ran.append(batch)
        reply = steering.bind(batch[0][0], "s")
        if reply is None:
            return
        reply.open("s", harness, harness.end)
        if len(ran) == 1:
            for message in (("ann", "m1"), ("bob", "m2")):
                queue.enqueue("t", message)
                await held.offer("t", message[0], "more", message[1])
        await steering.settle(reply)

    queue.claim("t")
    await queue.drain(
        "t",
        initial=[[("ann", "m0")]],
        compose=lambda queued: [[m] for m in queued],
        run=run,
        steered=(lambda m: m[1], finish),
    )
    assert finished == [[("ann", "m1")]]
    assert ran == [[("ann", "m0")], [("bob", "m2")]]


def test_a_thread_steers_only_to_the_running_agents_reply() -> None:
    held: HeldThreads[str] = HeldThreads()
    held.add("thread")
    assert not held.has_responder("thread")
    assert not held.same_responder("thread", "agent-a")
    held.set_responder("thread", "agent-a")
    assert held.has_responder("thread")
    assert held.same_responder("thread", "agent-a")
    assert not held.same_responder("thread", "agent-b")
    held.start_turn("thread")
    assert not held.has_responder("thread")
    assert not held.same_responder("thread", "agent-a")


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize(
    ("running_name", "queued_name", "steered"),
    [
        ("agent-a", "agent-b", False),
        ("old-name", "new-name", False),
        ("Support", "ＳＵＰＰＯＲＴ", True),
    ],
    ids=["different", "renamed", "same-normalized-name"],
)
async def test_running_reply_steers_only_for_the_same_normalized_name(
    platform: str, running_name: str, queued_name: str, steered: bool
) -> None:
    held: HeldThreads[str] = HeldThreads()
    held.add(platform)
    held.set_responder(platform, running_name)
    harness = Harness("processed")
    reply = held._replies[platform]  # pyright: ignore[reportPrivateUsage]
    assert steering.bind("ann", "session") is reply
    reply.open("session", harness, harness.end)

    async def answer() -> str:
        return queued_name

    assert await held.offer_for_answer(platform, "ann", "next", "m1", answer=answer) is steered
    assert bool(harness.posts) is steered


@pytest.mark.parametrize("platform", ["discord", "slack"])
@pytest.mark.parametrize(
    ("running_name", "queued_name", "steered"),
    [("agent-a", "agent-b", False), ("Support", "ＳＵＰＰＯＲＴ", True)],
)
async def test_private_reply_uses_the_same_normalized_name_rule(
    platform: str, running_name: str, queued_name: str, steered: bool
) -> None:
    burst = DmBurst("m0", str, str)
    burst.answer_identity = DmAnswerIdentity(
        uuid.UUID(int=1), platform, "dm-channel", "dm-thread", running_name
    )
    harness = Harness("processed")
    burst.reply = running(harness)

    async def answer() -> str:
        return queued_name

    assert await burst.offer_for_answer("ann", "m1", answer) is steered
    assert bool(harness.posts) is steered


async def test_private_reply_without_a_recorded_answer_waits_for_the_next_turn() -> None:
    burst = DmBurst("m0", str, str)
    harness = Harness("processed")
    burst.reply = running(harness)

    async def answer() -> str:
        return "agent-a"

    assert not await burst.offer_for_answer("ann", "m1", answer)
    assert harness.posts == []


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_a_thread_lookup_cannot_offer_to_the_next_turn(platform: str) -> None:
    held: HeldThreads[str] = HeldThreads()
    held.add(platform)
    held.set_responder(platform, "agent-a")
    first = Harness("processed")
    steering.current.set(held._replies[platform])  # pyright: ignore[reportPrivateUsage]
    first_reply = steering.bind("ann", "s")
    assert first_reply is not None
    first_reply.open("s", first, first.end)
    entered, release = asyncio.Event(), asyncio.Event()

    async def answer() -> str:
        entered.set()
        await release.wait()
        return "agent-a"

    offered = asyncio.create_task(
        held.offer_for_answer(platform, "ann", "next", "m2", answer=answer)
    )
    await entered.wait()
    held.discard(platform)
    held.add(platform)
    held.set_responder(platform, "agent-a")
    second = Harness("processed")
    steering.current.set(held._replies[platform])  # pyright: ignore[reportPrivateUsage]
    second_reply = steering.bind("ann", "s")
    assert second_reply is not None
    second_reply.open("s", second, second.end)
    release.set()
    assert not await offered
    assert first.posts == second.posts == []


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_a_dm_lookup_cannot_offer_to_the_next_turn(platform: str) -> None:
    burst = DmBurst("m0", str, str)
    burst.answer_identity = DmAnswerIdentity(
        uuid.UUID(int=1), platform, "dm-channel", "dm-thread", "agent-a"
    )
    burst.reply = running(Harness("processed"))
    entered, release = asyncio.Event(), asyncio.Event()

    async def answer() -> str:
        entered.set()
        await release.wait()
        return "agent-a"

    offered = asyncio.create_task(burst.offer_for_answer("ann", "m1", answer))
    await entered.wait()
    next_reply = Harness("processed")
    burst.reply = running(next_reply)
    release.set()
    assert not await offered
    assert next_reply.posts == []


async def test_a_dm_burst_drops_what_its_reply_took():
    burst: DmBurst[str] = DmBurst("m0", lambda m: "text " + m, lambda m: m)
    harness = Harness("queued", "processed", ENDED)
    answered: list[list[str]] = []

    async def mark(item: str, on: bool) -> None:
        pass

    async def answer(group: list[str]) -> None:
        answered.append(group)
        reply = steering.bind("ann", "s")
        assert reply is not None
        reply.open("s", harness, harness.end)
        if len(answered) == 1:
            burst.answer_identity = DmAnswerIdentity(
                uuid.UUID(int=1), "discord", "dm-channel", "dm-thread", "agent-a"
            )
            burst.add("changed")
            assert not await burst.offer("ann", "changed", answer_name="agent-b")
            for item in ("m1", "m2"):
                burst.add(item)
                assert await burst.offer("ann", item, answer_name="agent-a")
        await steering.settle(reply)

    await asyncio.wait_for(burst.answer(0.01, mark, answer), 5)
    assert answered == [["m0"], ["changed", "m1"]], "a different answer waits for the next turn"


async def test_a_stopped_dm_reply_is_asked_again_with_what_it_took_and_nothing_twice():
    burst: DmBurst[str] = DmBurst("m0", str, str)
    harness = Harness("processed", ENDED)
    asked: list[list[str]] = []

    async def mark(item: str, on: bool) -> None:
        pass

    async def answer(group: list[str]) -> None:
        asked.append(list(group))
        if len(asked) > 1:
            return
        reply = steering.bind("ann", "s")
        assert reply is not None
        reply.open("s", harness, harness.end)
        burst.answer_identity = DmAnswerIdentity(
            uuid.UUID(int=1), "discord", "dm-channel", "dm-thread", "agent-a"
        )
        for item in ("taken", "left"):
            burst.add(item)
            await burst.offer("ann", item, answer_name="agent-a")
        await steering.settle(reply)
        await burst.ask_again(group)
        assert steering.bind("ann", "s2") is burst.reply, "the next reply can be steered too"
        asked.append(list(group))

    await asyncio.wait_for(burst.answer(0.01, mark, answer), 5)
    assert asked == [["m0"], ["m0", "taken"], ["left"]]


async def test_an_interrupted_dm_burst_keeps_only_messages_still_waiting() -> None:
    burst = DmBurst("first", str, str)
    burst.add("second")
    burst.stop()
    harness = Harness("processed")

    async def mark(item: str, on: bool) -> None:
        pass

    async def answer(group: list[str]) -> None:
        assert group == ["first", "second"]
        reply = steering.bind("ann", "s")
        assert reply is not None
        reply.open("s", harness, harness.end)
        burst.answer_identity = DmAnswerIdentity(
            uuid.UUID(int=1), "discord", "dm-channel", "dm-thread", "agent-a"
        )
        burst.add("processed")
        assert await burst.offer("ann", "processed", answer_name="agent-a")
        burst.add("waiting")
        await steering.settle(reply)
        burst.discard_started(group)
        raise asyncio.CancelledError

    try:
        with pytest.raises(asyncio.CancelledError):
            await burst.answer(0.01, mark, answer)
        assert await burst.close() == ["waiting"]
        assert not steering.take_processed("processed"), "discarding consumes the receipt"
    finally:
        steering.take_processed("processed")


async def test_a_selfhosted_reply_steers_into_its_own_turn_only(monkeypatch):
    sent: list[tuple[Any, str, str | None]] = []
    cancels: list[str] = []
    recorded: list[Any] = []

    class Journal:
        async def record(self, session, event, *, source_key=None):
            recorded.append(event)

    class Events:
        async def send(self, scope, session, events, *, key, expected_turn=None):
            sent.append((events, key, expected_turn))
            return SendReceipt(
                operation_id=key, status="queued", input_ids=(key,), turn_id=expected_turn
            )

        async def cancel(self, scope, session, *, turn_id, key):
            cancels.append(turn_id)

    async def accepted(self, *args, **kwargs):
        pass

    async def stop_asked(self, **kwargs):  # the real stop marks it asked first
        self._stop_asked = True

    monkeypatch.setattr(HostedTurnIO, "send", accepted)
    monkeypatch.setattr(HostedTurnIO, "interrupt", stop_asked)
    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z")
    backend = SimpleNamespace(
        events=Events(), capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop")
    )

    def turn(session_id: str) -> SelfHostedTurnIO:
        session = ResourceRef(
            id=session_id,
            kind="session",
            provider="selfhosted",
            account_scope_id="t",
            tenant_id="t",
            account_id="a",
        )
        return SelfHostedTurnIO(
            cast(Any, backend),
            scope,
            session,
            persistence=cast(Any, Journal()),
            root_turn_id="root",
        )

    reply = steering.begin()
    steering.bind("ann", "s", profile="selfhosted.loop")
    await turn("helper").send([])  # a helper's turn started inside this reply
    assert not await steering.offer(reply, "ann", "early", "m0"), "only its own turn opens it"
    io = turn("s")
    await io.send([])
    assert await steering.offer(reply, "ann", "also this", "m1")
    ((events, key, root),) = sent
    assert (events[0].mode, key, root) == ("steer", "m1", "root"), "only into its own turn"
    # The harness reports a steered input without its text: the record keeps it.
    ((message,),) = [[e.typed_payload() for e in recorded if e.type == "user.message"]]
    assert (message.mode, message.content[0].text) == ("steer", "also this")

    async def files() -> steering.Attached:
        notes = WorkspaceFile("notes.txt", 5, kept(b"hello"), "text/plain")
        return steering.Attached("[attachment] notes.txt", [cast(Any, IMAGE)], files=[notes])

    assert await steering.offer(reply, "ann", "", "m2", files), "files ride as a new reply's"
    image, file, text = sent[-1][0][0].content
    assert (image.media_type, file.payload["filename"], text.text) == (
        "image/png",
        "notes.txt",
        "[attachment] notes.txt",
    )
    assert sent[-1][0][0].mode == "steer"
    kept_text = [e.typed_payload().content for e in recorded if e.type == "user.message"][-1]
    assert [part.text for part in kept_text] == ["[attachment] notes.txt"], "no bytes kept"
    await io._end()
    await io.interrupt(timeout_s=1)
    await io._end()
    assert cancels == ["root"], "a turn its own Stop ended is not cancelled again"


async def test_a_steer_the_loop_took_is_taken_though_its_turn_ended_first(monkeypatch):
    """Settling asks again after the turn ended and gave up its journal: the message is
    journaled once, while queued, and reads as taken, so the next reply leaves it be."""
    recorded: list[str | None] = []
    answers = ["queued", "processed"]

    class Journal:
        async def record(self, session, event, *, source_key=None):
            if recorded:
                raise RuntimeError("the turn no longer holds its journal")
            recorded.append(source_key)

    class Events:
        async def send(self, scope, session, events, *, key, expected_turn=None):
            status = answers.pop(0) if len(answers) > 1 else answers[0]
            return SendReceipt(operation_id=key, status=status, input_ids=(key,))

    async def accepted(self, *args, **kwargs):
        pass

    monkeypatch.setattr(HostedTurnIO, "send", accepted)
    session = ResourceRef(
        id="s",
        kind="session",
        provider="selfhosted",
        account_scope_id="t",
        tenant_id="t",
        account_id="a",
    )
    backend = SimpleNamespace(
        events=Events(), capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop")
    )
    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z")
    io = SelfHostedTurnIO(
        cast(Any, backend), scope, session, persistence=cast(Any, Journal()), root_turn_id="r"
    )
    reply = steering.begin()
    steering.bind("ann", "s", profile="selfhosted.loop")
    await io.send([])
    assert await steering.offer(reply, "ann", "also this", "m1")
    io._terminal = "completed"
    await steering.settle(reply)
    assert await steering.took("m1") and recorded == ["selfhosted:message:steer:m1"]


async def test_settling_cuts_a_slow_offer_without_cancelling_its_caller(monkeypatch):
    """A reply that settles while a steered message's files still load leaves that message to
    the next reply; the chat handler that offered it runs on, uncancelled."""
    monkeypatch.setattr(steering, "SETTLE_S", 0.05)
    harness = Harness("processed")
    reply = running(harness)

    async def slow() -> steering.Attached:
        await asyncio.sleep(10)
        raise AssertionError("settling cuts the load")

    offered = asyncio.create_task(steering.offer(reply, "ann", "also", "m1", slow))
    await asyncio.sleep(0)
    await steering.settle(reply)
    assert await offered is False, "the caller hears 'not taken', never a cancellation"
    assert not await steering.took("m1") and harness.posts == []


async def test_ending_a_turn_runs_in_its_context_like_the_steer_and_a_failure_is_logged():
    from contextvars import ContextVar

    from structlog.testing import capture_logs

    marker: ContextVar[str | None] = ContextVar("marker", default=None)
    seen: list[str | None] = []

    async def steer(text: str, key: str, media: Any) -> str:
        seen.append(marker.get())
        return "queued"

    async def end() -> None:
        seen.append(marker.get())
        raise ConnectionError

    async def in_turn() -> steering.Reply:
        marker.set("turn")
        reply = steering.begin()
        steering.bind("ann", "s", profile="selfhosted.loop")
        reply.open("s", steer, end)
        return reply

    reply = await asyncio.create_task(in_turn())
    with capture_logs() as logs:
        assert await steering.offer(reply, "ann", "also", "m1")
        await steering.settle(reply)
    assert seen[:2] == ["turn", "turn"], "the steer and the end both run in the turn's context"
    assert [entry["event"] for entry in logs].count("steering.end_failed") == 1


# --- a caller that keeps its own record: reserve, on_taken, keeps_record, resolve --------


class Gated(Harness):
    """A harness whose answers wait at a gate once `hold` is called."""

    def __init__(self, *answers: str | Exception) -> None:
        super().__init__(*answers)
        self.asked = asyncio.Event()
        self.again = asyncio.Event()  # a second ask arrived while one was already held
        self.gate: asyncio.Event | None = None

    def hold(self) -> None:
        self.asked.clear()
        self.gate = asyncio.Event()

    async def __call__(self, text: str, key: str, media: Any) -> str:
        if self.gate is not None:
            if self.asked.is_set():
                self.again.set()
            self.posts.append((text, key, media))
            self.asked.set()
            await self.gate.wait()
            self.posts.pop()
        return await super().__call__(text, key, media)


def recorded(harness: Harness, seen: list[str]) -> steering.Reply:
    """A running reply whose caller keeps its own record of each offer."""
    reply = running(harness)

    async def on_taken(key: str) -> None:
        seen.append(key)

    reply.keeps_record, reply.on_taken = True, on_taken
    return reply


def receipts() -> tuple[dict[str, None], dict[str, steering.Reply]]:
    return dict(steering._taken), dict(steering._unsettled)


async def test_a_reservation_is_made_before_the_files_are_read_and_the_offer_posted():
    order: list[str] = []

    class Posting(Harness):
        async def __call__(self, text: str, key: str, media: Any) -> str:
            order.append("post")
            return await super().__call__(text, key, media)

    reply = running(Posting("processed"))

    async def reserve(key: str) -> bool:
        order.append("reserve:" + key)
        return True

    async def load() -> steering.Attached:
        order.append("load")
        return steering.Attached("also this")

    reply.reserve = reserve
    assert await steering.offer(reply, "ann", "also this", "reserve-1", load)
    assert order == ["reserve:reserve-1", "load", "post"]
    await steering.settle(reply)
    assert await steering.took("reserve-1")


async def test_an_offer_its_caller_may_no_longer_make_posts_nothing():
    """Asked after the last wait: the caller may have stopped while the files were read."""
    harness = Harness("processed")
    reply = running(harness)
    may_send = True

    async def load() -> steering.Attached:
        nonlocal may_send
        may_send = False
        return steering.Attached("also this")

    assert not await steering.offer(
        reply, "ann", "also this", "m1", load, may_send=lambda: may_send
    )
    await steering.settle(reply)
    assert (harness.posts, harness.ends) == ([], 0)
    assert not await steering.took("m1"), "the next reply answers it"


async def test_what_the_backend_has_is_still_asked_about_once_its_caller_may_send_no_more():
    harness = Harness("queued", "processed")
    reply = running(harness)
    answers = iter([True, True])  # at the offer and its first post, then no more
    may_send = lambda: next(answers, False)  # noqa: E731
    assert await steering.offer(reply, "ann", "also this", "m1", may_send=may_send)
    await steering.settle(reply)
    assert await steering.took("m1"), "the reply answers it: nobody else may"


def hosted(
    send: Any, *, shows: Sequence[Event] = (), record: Any = None
) -> tuple[steering.Reply, SelfHostedTurnIO]:
    """A reply over the real self-hosted steer: its harness answers with `send` and its history
    `shows` these events; each is journaled with `record`."""

    async def cancel(scope, session, *, turn_id, key): ...

    async def history(scope, session, *, page):
        return SimpleNamespace(data=[] if page.order == "desc" else shows, has_more=False)

    async def reconcile(scope, session):
        return SimpleNamespace(session=session)

    backend = SimpleNamespace(
        events=SimpleNamespace(send=send, cancel=cancel, list=history, reconcile=reconcile),
        capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop"),
    )
    session = SESSION
    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z")
    reply = steering.begin()
    steering.bind("ann", "s", profile="selfhosted.loop")
    io = SelfHostedTurnIO(
        cast(Any, backend),
        scope,
        session,
        persistence=cast(Any, SimpleNamespace(record=record)),
        root_turn_id="r",
    )
    reply.open("s", io._steer, io._end)
    return reply, io


def harness_event(seq: int, type_: str, data: dict[str, Any]) -> Event:
    return normalize(
        wire.Event(seq=seq, session_id="s", turn_id="r", at=NOW, type=type_, data=data), SESSION
    )


@pytest.mark.parametrize("read", ["live", "in a page of history"])
async def test_a_delivery_the_harness_showed_is_recorded_though_its_journal_write_failed(read):
    """The post's answer was lost, the harness's own event shows the message, and the first
    journal write fails; then the caller may send no more. In a page, the write that fails is
    of an event before it."""
    answers: list[Any] = [ConnectionError(), "processed"]
    may_send = True

    async def send(scope, session, events, *, key, expected_turn=None):
        if isinstance(answer := answers.pop(0), Exception):
            raise answer
        return SendReceipt(operation_id=key, status=answer, input_ids=(key,))

    async def record(session, event, *, source_key=None):
        if may_send:
            raise RuntimeError("the journal is down")

    earlier = harness_event(
        1, "agent_message", {"message_id": "a", "parts": [{"type": "text", "text": "So"}]}
    )
    shown = harness_event(2, "user_input", {"input_id": "m1"})
    reply, io = hosted(send, shows=[earlier, shown], record=record)
    assert not await steering.offer(reply, "ann", "also this", "m1", may_send=lambda: may_send)
    with pytest.raises(RuntimeError, match="the journal is down"):
        await (io.accept_record(shown) if read == "live" else io.replay(timeout_s=10))
    may_send = False
    await steering.settle(reply)
    assert await steering.took("m1") and answers == []


@pytest.mark.parametrize(
    "gone", [ScopeViolation("s", "turn does not hold its lease"), StaleFence("s", 1)]
)
async def test_a_follow_up_taken_as_its_reply_ended_is_known_as_taken(gone):
    """The harness has the message, and the reply's lease is gone when it is journaled: the
    turn dropped it, or released it in the store a moment before (a stale fence)."""

    async def send(scope, session, events, *, key, expected_turn=None):
        return SendReceipt(operation_id=key, status="processed", input_ids=(key,))

    async def record(session, event, *, source_key=None):
        raise gone

    reply, _ = hosted(send, record=record)
    assert await steering.offer(reply, "ann", "also this", "m1")
    await steering.settle(reply)
    assert await steering.took("m1"), "the loop took it: nobody else may answer it"


async def test_a_transports_own_retry_asks_again_whether_it_may_send():
    """The first attempt's connection failed; what it delivered is unknown."""
    attempts: list[str] = []

    async def send(scope, session, events, *, key, expected_turn=None):
        attempts.append(key)
        raise ProviderError("upstream", retryable=True)

    reply, _ = hosted(send)
    with patch.object(hosted_io, "_RESEND_AFTER_S", (0, 0)):
        assert not await steering.offer(
            reply, "ann", "also this", "m1", may_send=lambda: not attempts
        )
        await steering.settle(reply)
        assert await reply.resolve("m1") == "undecided", "it may have landed"
    assert attempts == ["m1"]
    assert not await steering.took("m1")


async def test_an_offer_refused_while_its_input_was_built_was_never_sent():
    """Each later check comes after work of its own: only the one at the send itself counts."""
    attempts: list[str] = []

    async def send(scope, session, events, *, key, expected_turn=None):
        attempts.append(key)

    reply, _ = hosted(send)
    answers = iter([True, True])  # at the offer and before the input is built, then no more
    may_send = lambda: next(answers, False)  # noqa: E731
    assert not await steering.offer(reply, "ann", "also this", "m1", may_send=may_send)
    await steering.settle(reply)
    assert await reply.resolve("m1") == "not_taken"
    assert attempts == [] and not await steering.took("m1"), "the next reply answers it"


@pytest.mark.parametrize("refusal", [False, RuntimeError("the row is gone")])
async def test_a_refused_reservation_reads_no_file_and_posts_nothing(refusal):
    from structlog.testing import capture_logs

    harness = Harness("processed")
    reply = running(harness)
    loads = 0

    async def reserve(key: str) -> bool:
        if isinstance(refusal, Exception):
            raise refusal
        return refusal

    async def load() -> steering.Attached:
        nonlocal loads
        loads += 1
        return steering.Attached("also this")

    reply.reserve = reserve
    with capture_logs() as logs:
        assert await steering.offer(reply, "ann", "also this", "reserve-2", load) is False
    await steering.settle(reply)
    assert (harness.posts, harness.ends, loads) == ([], 0, 0)
    assert await reply.resolve("reserve-2") == "not_taken"
    assert not await steering.took("reserve-2")
    failed = [entry["event"] for entry in logs].count("steering.reserve_failed")
    assert failed == isinstance(refusal, Exception)


async def test_a_reply_that_settles_while_reserving_posts_nothing():
    harness = Harness("processed")
    reply = running(harness)
    reserving, go = asyncio.Event(), asyncio.Event()

    async def reserve(key: str) -> bool:
        reserving.set()
        await go.wait()
        return True

    reply.reserve = reserve
    offered = asyncio.create_task(steering.offer(reply, "ann", "also this", "reserve-3"))
    entered = asyncio.create_task(reserving.wait())
    async with hang_limit("the reservation to start"):
        done, _ = await asyncio.wait({offered, entered}, return_when=asyncio.FIRST_COMPLETED)
    assert done == {entered}, "the reservation runs before anything is posted"
    settling = asyncio.create_task(steering.settle(reply))
    await asyncio.sleep(0)  # settling closes the reply, then waits for the offer
    go.set()
    async with hang_limit("the offer and settling"):
        assert await offered is False
        await settling
    assert harness.posts == []
    assert await reply.resolve("reserve-3") == "not_taken"


async def test_the_hook_hears_a_taken_offer_once_and_today_s_receipt_is_unchanged():
    seen: list[str] = []
    reply = running(Harness("queued", "processed"))

    async def on_taken(key: str) -> None:
        seen.append(key)

    reply.on_taken = on_taken
    assert await steering.offer(reply, "ann", "also this", "hook-1")
    await steering.settle(reply)
    assert seen == ["hook-1"]
    await reply.confirm("hook-1")
    await reply.confirm("never offered")
    assert seen == ["hook-1"]
    assert await steering.took("hook-1") and not await steering.took("hook-1")


async def test_a_failing_hook_loses_nothing():
    from structlog.testing import capture_logs

    reply = running(Harness("processed"))

    async def on_taken(key: str) -> None:
        raise RuntimeError("the row write failed")

    reply.on_taken = on_taken
    assert await steering.offer(reply, "ann", "also this", "hook-2")
    with capture_logs() as logs:
        await steering.settle(reply)
    assert [entry["event"] for entry in logs].count("steering.on_taken_failed") == 1
    assert await reply.resolve("hook-2") == "taken"
    assert await steering.took("hook-2")


@pytest.mark.parametrize("first", ["recorded", "legacy"])
async def test_a_reply_that_keeps_its_record_shares_nothing_with_today_s_receipts(first):
    """Teams offers a channel message and a personal one under the same activity id."""
    seen: list[str] = []
    mine = recorded(Harness("queued", "processed"), seen)
    assert await steering.offer(mine, "ann", "also this", "same-id")
    theirs = Harness("queued")  # still undecided when its reply has settled
    legacy = await asyncio.create_task(_another_reply(theirs))
    assert await steering.offer(legacy, "ann", "also this", "same-id")
    for reply in (mine, legacy) if first == "recorded" else (legacy, mine):
        await steering.settle(reply)
    assert seen == ["same-id"]
    assert await mine.resolve("same-id") == "taken"
    assert steering._unsettled.get("same-id") is legacy, "the other reply's receipt survives"
    theirs.answers = ["processed"]
    assert await steering.took("same-id") and not await steering.took("same-id")
    assert await mine.resolve("same-id") == "taken", "its own knowledge is not consumed"


async def _another_reply(harness: Harness) -> steering.Reply:
    return running(harness)


async def test_a_delivery_recorded_while_the_turn_is_being_ended_costs_no_ask():
    seen: list[str] = []
    ending, ended = asyncio.Event(), asyncio.Event()

    class SlowEnd(Harness):
        async def end(self) -> None:
            ending.set()
            await ended.wait()
            await super().end()

    harness = SlowEnd("queued")
    reply = recorded(harness, seen)
    assert await steering.offer(reply, "ann", "also this", "end-1")
    settling = asyncio.create_task(steering.settle(reply))
    async with hang_limit("settling to end the turn"):
        await ending.wait()
    await reply.confirm("end-1")  # the reply's events show the input delivered
    ended.set()
    async with hang_limit("settling"):
        await settling
    assert len(harness.posts) == 1 and seen == ["end-1"]
    assert await reply.resolve("end-1") == "taken"


@pytest.mark.parametrize(
    ("answers", "status"),
    [
        (("processed",), "taken"),
        (("queued", "processed"), "taken"),
        (("queued", ENDED), "not_taken"),
        (("queued", ENDED, ConnectionError()), "not_taken"),
        (("queued", "queued"), "undecided"),
        ((ConnectionError(), "processed"), "taken"),
        ((ConnectionError(), ConnectionError()), "undecided"),
        ((ENDED,), "not_taken"),
        ((UnsupportedCapability(("steer",), "selfhosted.loop"),), "not_taken"),
        ((FILES_REFUSED,), "not_taken"),
        (("outcome_unknown", "processed"), "taken"),
        (("outcome_unknown", "outcome_unknown"), "undecided"),
    ],
)
async def test_resolve_reads_what_a_settled_reply_knows(answers, status):
    seen: list[str] = []
    harness = Harness(*answers)
    reply = recorded(harness, seen)
    before = receipts()
    await steering.offer(reply, "ann", "also this", "read-1")
    await steering.settle(reply)
    assert await reply.resolve("read-1") == status
    posts = len(harness.posts)
    assert await reply.resolve("read-1") == status, "a read: the second answer is the same"
    if status != "undecided":
        assert len(harness.posts) == posts, "a final answer is remembered, not asked again"
    assert await reply.resolve("never offered") == "not_taken"
    assert seen == (["read-1"] if status == "taken" else [])
    assert receipts() == before, "nothing is kept for today's lookup"
    assert not await steering.took("read-1")


async def test_a_refusal_first_learned_by_resolve_is_remembered():
    harness = Harness("outcome_unknown", ENDED, ConnectionError())
    reply = recorded(harness, [])
    await steering.offer(reply, "ann", "also this", "read-4")
    await steering.settle(reply)
    assert len(harness.posts) == 1, "settling treats an unread response as final, as on main"
    assert await reply.resolve("read-4") == "not_taken"
    assert await reply.resolve("read-4") == "not_taken"
    assert len(harness.posts) == 2, "asked once, then remembered"


@pytest.mark.parametrize("answers", [("queued", "processed"), ("queued", ENDED)])
async def test_resolve_leaves_today_s_receipt_alone(answers):
    reply = running(Harness(*answers))
    await steering.offer(reply, "ann", "also this", "read-2")
    await steering.settle(reply)
    before = receipts()
    await reply.resolve("read-2")
    assert receipts() == before
    assert await steering.took("read-2") == (answers[-1] == "processed")


async def test_resolve_asks_nothing_and_ends_nothing_until_the_reply_has_settled():
    harness = Gated("queued")
    reply = recorded(harness, [])
    assert await steering.offer(reply, "ann", "also this", "read-3")
    assert await reply.resolve("read-3") == "undecided"
    assert (len(harness.posts), harness.ends) == (1, 0)
    harness.hold()
    settling = asyncio.create_task(steering.settle(reply))
    async with hang_limit("settling's first ask"):
        await harness.asked.wait()
    reading = asyncio.create_task(reply.resolve("read-3"))
    second = asyncio.create_task(harness.again.wait())
    try:
        async with hang_limit("the read while settling asks"):
            done, _ = await asyncio.wait({reading, second}, return_when=asyncio.FIRST_COMPLETED)
        assert done == {reading}, "settling is asking: the read asks nothing itself"
        assert reading.result() == "undecided" and len(harness.posts) == 2
    finally:
        harness.answers = ["processed"]
        assert harness.gate is not None
        harness.gate.set()
        second.cancel()
        await asyncio.gather(reading, second, return_exceptions=True)
    async with hang_limit("settling"):
        await settling
    assert await reply.resolve("read-3") == "taken"


async def left_undecided(harness: Gated, seen: list[str], key: str) -> steering.Reply:
    """A reply whose offer the backend still holds as queued when settling gives up."""
    reply = recorded(harness, seen)
    assert await steering.offer(reply, "ann", "also this", key)
    await steering.settle(reply)
    assert await reply.resolve(key) == "undecided"
    return reply


async def test_a_cancelled_resolve_shares_its_ask_with_the_next_caller():
    seen: list[str] = []
    harness = Gated("queued")
    reply = await left_undecided(harness, seen, "share-1")
    before = len(harness.posts)
    harness.answers = ["processed"]
    harness.hold()
    first = asyncio.create_task(reply.resolve("share-1"))
    async with hang_limit("the shared ask"):
        await harness.asked.wait()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    second = asyncio.create_task(reply.resolve("share-1"))
    await asyncio.sleep(0)
    assert harness.gate is not None
    harness.gate.set()
    async with hang_limit("the second reader"):
        assert await second == "taken"
    assert len(harness.posts) == before + 1, "one ask, shared; the cancelled caller cost nothing"
    assert seen == ["share-1"] and not reply._resolving


@pytest.mark.parametrize("late", [ConnectionError(), ENDED], ids=["lost", "refused"])
async def test_a_delivery_recorded_while_resolve_asks_wins_over_a_lost_answer(late):
    seen: list[str] = []
    harness = Gated("queued")
    reply = await left_undecided(harness, seen, "race-1")
    before = len(harness.posts)
    harness.answers = [late]
    harness.hold()
    reading = asyncio.create_task(reply.resolve("race-1"))
    async with hang_limit("resolve's ask"):
        await harness.asked.wait()
    await reply.confirm("race-1")  # the reply's events show the input delivered
    assert harness.gate is not None
    harness.gate.set()
    async with hang_limit("the reader"):
        assert await reading == "taken"
    assert await reply.resolve("race-1") == "taken"
    assert seen == ["race-1"]
    assert len(harness.posts) == before + 1, "once delivered, nothing more is asked"


async def test_a_record_write_that_hangs_is_cut_at_the_bound_and_the_offer_stays_taken():
    harness = Gated("queued")
    reply = await left_undecided(harness, [], "bound-1")
    calls = 0

    async def on_taken(key: str) -> None:
        nonlocal calls
        calls += 1
        await asyncio.Event().wait()

    reply.on_taken = on_taken
    harness.answers = ["processed"]
    with stopped_clock() as clock:
        reading = asyncio.create_task(reply.resolve("bound-1"))
        await clock.advance(steering.SETTLE_S + 1)
        assert await clock.finish(reading) == "taken"
    await asyncio.sleep(0)
    assert calls == 1 and not reply._resolving
    assert await reply.resolve("bound-1") == "taken" and calls == 1


async def test_an_offer_cut_before_it_posted_resolves_as_not_taken():
    harness = Harness("processed")
    reply = recorded(harness, [])
    loading = asyncio.Event()

    async def slow() -> steering.Attached:
        loading.set()
        await asyncio.Event().wait()
        raise AssertionError("settling cuts the load")

    offered = asyncio.create_task(steering.offer(reply, "ann", "also", "cut-1", slow))
    async with hang_limit("the load to start"):
        await loading.wait()
    with stopped_clock() as clock:
        settling = asyncio.create_task(steering.settle(reply))
        await clock.advance(steering.SETTLE_S + 1)
        await clock.finish(settling)
        assert await clock.finish(offered) is False
        assert await clock.finish(reply.resolve("cut-1")) == "not_taken"
    assert harness.posts == []


async def test_an_offer_cut_after_it_posted_is_undecided_until_the_backend_answers():
    seen: list[str] = []
    harness = Gated("processed")
    reply = recorded(harness, seen)
    harness.hold()
    offered = asyncio.create_task(steering.offer(reply, "ann", "also this", "cut-2"))
    async with hang_limit("the post"):
        await harness.asked.wait()
    with stopped_clock() as clock:
        settling = asyncio.create_task(steering.settle(reply))
        await clock.advance(steering.SETTLE_S + 1)  # the answer to the post is lost
        await clock.finish(settling)
    assert await offered is False, "cut by settling: its caller is told to hold the message"
    harness.gate = None
    harness.answers = [ConnectionError()]
    assert await reply.resolve("cut-2") == "undecided"
    harness.answers = ["processed"]
    assert await reply.resolve("cut-2") == "taken"
    assert seen == ["cut-2"]
