"""A message sent while a reply runs is answered once: taken by that reply, or by the next."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.dm_debounce import DmBurst
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.turn import selfhosted_state, steering
from daimon.core.turn.hosted_io import HostedTurnIO, SelfHostedTurnIO
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue
from daimon.testing.hang_limit import hang_limit
from daimon.testing.steering_orders import offer_orders
from mux.contracts.actions import UserMessage
from mux.contracts.events import Event, TextPart, UserMessagePayload
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.errors import ProviderError, UnsupportedCapability

ENDED = ProviderError("conflict", retryable=False, native_code="turn_not_running")
# The harness refused a steered file, as it refuses a new reply's: "Files sent with this
# message were not saved." The next reply takes the message and says so.
FILES_REFUSED = ProviderError(
    "upstream", retryable=True, native_code="503", native_error_code="workspace_setup_failed"
)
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


@pytest.mark.parametrize(("route", "answer_lost", "order"), offer_orders())
@pytest.mark.parametrize("consumer", ["thread", "dm"])
async def test_generated_offer_orders_answer_once(route, answer_lost, order, consumer):
    """Events use barriers; the reply's journal proof wins at every offer exit."""
    entered, answer_gate, answered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    journal: dict[str, Event] = {}
    ended = False

    class Events:
        def steer_key(self, session: ResourceRef, input_id: str) -> str | None:
            return "m1" if input_id == "m1" else None

    class Journal:
        async def record(self, session: ResourceRef, event: Event, *, source_key=None) -> None:
            journal.setdefault(source_key, event)

    scope = Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z")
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
    io = SelfHostedTurnIO(
        cast(Any, backend), scope, session, persistence=cast(Any, Journal()), root_turn_id="root"
    )
    io._steer_messages["m1"] = UserMessage(content=(TextPart(text="also this"),), mode="steer")
    raw_event = selfhosted_state.message_event(
        session, UserMessage(content=(), mode="steer"), "m1", cursor=None
    )
    input_event = raw_event.model_copy(
        update={
            "turn_id": "root",
            "payload": UserMessagePayload(input_id="m1", content=(), mode="steer").model_dump(
                mode="json"
            ),
            "native": raw_event.native.model_copy(update={"event_type": "user_input"}),
        }
    )

    async def send(text: str, key: str, media: Any) -> str:
        entered.set()
        await answer_gate.wait()
        answered.set()
        if ended:
            raise ENDED
        if answer_lost:
            raise ConnectionError("harness answer lost")
        return "processed"

    async def end() -> None:
        nonlocal ended
        ended = True

    held = HeldThreads[str]() if consumer == "thread" else None
    if held is not None:
        held.start_turn("s")
    reply = steering.current.get() if held is not None else steering.begin()
    assert reply is not None
    assert steering.bind("ann", "s", profile="selfhosted.loop") is reply
    reply.open("s", send, end)
    queue = ThreadQueue[str, tuple[str, str]](set(), {}, start_turn=lambda _: None)
    burst = DmBurst(("first", "first"), lambda item: item[1], lambda item: item[0])
    if held is not None:
        queue.enqueue("s", ("m1", "also this"))
        offer_task = asyncio.create_task(held.offer("s", "ann", "also this", "m1"))
    else:
        burst.reply = reply
        burst.add(("m1", "also this"))
        offer_task = asyncio.create_task(burst.offer("ann", ("m1", "also this")))
    await entered.wait()
    settle_task = None
    for event in order:
        if event == "answer":
            answer_gate.set()
            if (settle_task is None or not settle_task.done()) and not offer_task.done():
                await answered.wait()
            if route == "none" or order.index("answer") < order.index("taken"):
                await offer_task
        elif event == "taken":
            if route == "stream":
                await io.accept_record(input_event)
            else:
                await io._record_event(input_event)  # replay's shared journal hook
        elif event == "complete":
            started = asyncio.Event()

            async def close(started: asyncio.Event = started) -> None:
                started.set()
                await reply.settle()

            settle_task = asyncio.create_task(close())
            await started.wait()
        else:
            assert settle_task is not None
            if not offer_task.done() and not settle_task.done():
                settle_task.cancel()
            async with hang_limit("the settle window to finish or cancel"):
                await asyncio.gather(settle_task, return_exceptions=True)
    assert settle_task is not None
    offered = await offer_task
    replies: list[tuple[str, str]] = []

    async def run(item: tuple[str, str]) -> None:
        replies.append(item)

    async def finish(items: list[tuple[str, str]]) -> None:
        pass

    if held is not None:
        await queue.drain(
            "s",
            initial=[("first", "first")],
            compose=lambda items: items,
            run=run,
            steered=(lambda item: item[0], finish),
        )
    else:

        async def answer_group(group: list[tuple[str, str]]) -> None:
            replies.extend(group)

        async def react(item: tuple[str, str], on: bool) -> None:
            pass

        await burst.answer(0, react, answer_group, finish)
    taken = len(replies) == 1
    assert not await steering.took("m1")
    messages = [
        UserMessagePayload.model_validate(value.payload)
        for value in journal.values()
        if value.type == "user.message"
    ]
    assert len(messages) == (0 if route == "none" else 1)
    if route != "none":
        assert [part.text for part in messages[0].content if isinstance(part, TextPart)] == [
            "also this"
        ]
    if route != "none":
        assert taken
        assert offered == (not answer_lost or order.index("taken") < order.index("answer"))
    elif answer_lost or order.index("answer") > order.index("window"):
        assert not offered and not taken
    else:
        assert offered and taken


async def test_settle_finishes_when_an_in_flight_offer_is_confirmed():
    entered, answer = asyncio.Event(), asyncio.Event()

    async def send(text: str, key: str, media: Any) -> str:
        entered.set()
        await answer.wait()
        return "processed"

    async def end() -> None:
        pass

    reply = steering.begin()
    assert steering.bind("ann", "s", profile="selfhosted.loop") is reply
    reply.open("s", send, end)
    offer_task = asyncio.create_task(steering.offer(reply, "ann", "also this", "m1"))
    await entered.wait()
    started = asyncio.Event()

    async def settle() -> None:
        started.set()
        await reply.settle()

    settle_task = asyncio.create_task(settle())
    await started.wait()
    async with hang_limit("confirmed offer settling without its lost answer"):
        reply.confirm("m1")
        await settle_task
    assert not offer_task.done(), "settle must leave the confirmed offer in flight"
    answer.set()
    assert await offer_task
    assert await steering.took("m1")
    assert not await steering.took("m1")


async def test_settle_stops_asking_when_a_queued_offer_is_confirmed():
    ending, release_end = asyncio.Event(), asyncio.Event()

    async def send(text: str, key: str, media: Any) -> str:
        return "queued"

    async def end() -> None:
        ending.set()
        await release_end.wait()

    reply = steering.begin()
    assert steering.bind("ann", "s", profile="selfhosted.loop") is reply
    reply.open("s", send, end)
    assert await steering.offer(reply, "ann", "also this", "m1")
    settle_task = asyncio.create_task(reply.settle())
    await ending.wait()
    async with hang_limit("queued offer settling after the harness took it"):
        reply.confirm("m1")
        await settle_task
    assert await steering.took("m1")
    assert not await steering.took("m1")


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


async def test_unsettled_key_stays_visible_until_its_receipt_is_persisted(monkeypatch):
    monkeypatch.setattr(steering, "_ASK_GAP_S", 0)
    state = "queued"
    saving, saved = asyncio.Event(), asyncio.Event()
    receipts: list[str] = []

    async def steer(_text: str, _key: str, _media: object) -> str:
        return state

    async def end() -> None:
        return None

    async def persist(key: str, _text: str) -> None:
        saving.set()
        await saved.wait()
        receipts.append(key)

    reply = steering.begin()
    assert steering.bind("ann", "session") is reply
    reply.open("session", steer, end)
    reply.persist_processed = persist
    assert await steering.offer(reply, "ann", "follow-up", "m1")
    await steering.settle(reply)
    assert steering.unsettled_keys(("m1",)) == ("m1",)
    state = "processed"
    first = asyncio.create_task(steering.resolve_unsettled("m1"))
    await saving.wait()
    second = asyncio.create_task(steering.resolve_unsettled("m1"))
    assert steering.unsettled_keys(("m1",)) == ("m1",)
    saved.set()
    await asyncio.gather(first, second)
    assert receipts == ["m1"]
    assert steering.unsettled_keys(("m1",)) == ()


async def test_settle_cancellation_registers_a_recovery_offer_before_waiting() -> None:
    entered, release, tick = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def steer(text: str, key: str, media: object) -> str:
        entered.set()
        await release.wait()
        return "queued"

    async def end() -> None:
        return None

    reply = steering.begin()
    assert steering.bind("ann", "session") is reply

    def recover() -> asyncio.Task[str | None] | None:
        return reply.offer("ann", "follow-up", "recovered")

    reply.on_open = recover
    reply.open("session", steer, end)
    await entered.wait()
    settling = asyncio.create_task(reply.settle())
    asyncio.get_running_loop().call_soon(tick.set)
    await tick.wait()  # settle has reached its recovery wait, with no elapsed timeout.
    settling.cancel()  # The bounded settle window ended while the harness was still held.
    await asyncio.gather(settling, return_exceptions=True)
    try:
        assert reply._closed
        assert steering.unsettled_keys(("recovered",)) == ("recovered",)
    finally:
        release.set()
        await reply.wait_recovery()
        if steering.unsettled_keys(("recovered",)):
            await steering.resolve_unsettled("recovered")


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


async def test_thread_drain_reads_arrivals_after_journal_reconciliation() -> None:
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    held.add("thread")
    reply = held.reply_for("thread")
    assert reply is not None
    checking, release = asyncio.Event(), asyncio.Event()
    finished: list[list[str]] = []
    answered: list[str] = []

    async def recorded(key: str) -> bool:
        if key == "A":
            checking.set()
            await release.wait()
            return True
        return False

    async def finish(messages: list[str]) -> None:
        finished.append(messages)

    async def run(message: str) -> None:
        answered.append(message)

    reply.recorded = recorded
    queue.enqueue("thread", "A")
    draining = asyncio.create_task(
        queue.drain(
            "thread",
            compose=lambda messages: messages,
            run=run,
            steered=(str, finish),
        )
    )
    await checking.wait()
    queue.enqueue("thread", "B")
    release.set()
    await draining
    assert finished == [["A"]]
    assert answered == ["B"]
    assert queue.pending == {}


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
            for item in ("m1", "m2"):
                burst.add(item)
                assert await burst.offer("ann", item)
        await steering.settle(reply)

    await asyncio.wait_for(burst.answer(0.01, mark, answer), 5)
    assert answered == [["m0"], ["m1"]], "m2 was taken, m1 left the turn"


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
        for item in ("taken", "left"):
            burst.add(item)
            await burst.offer("ann", item)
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
        burst.add("processed")
        assert await burst.offer("ann", "processed")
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
