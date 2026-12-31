"""A message sent while a reply runs is answered once: taken by that reply, or by the next."""

import asyncio
import itertools
import weakref
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.dm_debounce import DmBurst
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.turn import steering, thread_queue
from daimon.core.turn.hosted_io import HostedTurnIO, SelfHostedTurnIO
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue, group_by_author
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
        queue.handed_off("t", batch)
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
        initial=[("ann", "m0")],
        compose=lambda queued: [[m] for m in queued],
        run=run,
        steered=(lambda m: m[1], finish),
    )
    assert finished == [[("ann", "m1")]]
    assert ran == [[("ann", "m0")], [("bob", "m2")]]


@pytest.mark.parametrize("cancel", [False, True])
async def test_failed_taken_cleanup_restores_unanswered_items_ahead_of_new_arrivals(cancel):
    held: HeldThreads[str] = HeldThreads()
    pending: dict[str, list[str]] = {}
    queue: ThreadQueue[str, str] = ThreadQueue(held, pending, start_turn=held.start_turn)
    queue.claim("thread")
    for item in ("taken", "waiting-one", "waiting-two"):
        queue.enqueue("thread", item)
    reply = running(Harness("processed"))
    assert await steering.offer(reply, "ann", "taken", "taken")
    await steering.settle(reply)
    entered, release = asyncio.Event(), asyncio.Event()
    ran: list[str] = []

    async def finish(items: list[str]) -> None:
        assert items == ["taken"]
        with pytest.raises(RuntimeError, match="owned batch"):
            queue.release_pending("thread", lambda: held.discard("thread"))
        entered.set()
        await release.wait()
        raise ValueError("cleanup failed")

    async def run(item: list[str]) -> None:
        ran.extend(item)

    task = asyncio.create_task(
        queue.drain(
            "thread",
            compose=lambda items: [[item] for item in items],
            run=run,
            steered=(str, finish),
        )
    )
    await entered.wait()
    queue.enqueue("thread", "arrived-later")
    if cancel:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        release.set()
        with pytest.raises(ValueError, match="cleanup failed"):
            await task
    assert pending["thread"] == ["waiting-one", "waiting-two", "arrived-later"]
    assert ran == []
    assert not await steering.took("taken")


async def test_empty_composed_batch_drains_an_arrival_without_another_wake():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    queue.enqueue("thread", "taken")
    reply = running(Harness("processed"))
    assert await steering.offer(reply, "ann", "taken", "taken")
    await steering.settle(reply)
    ran: list[str] = []

    async def finish(items: list[str]) -> None:
        assert items == ["taken"]
        queue.enqueue("thread", "arrived-during-cleanup")

    async def run(item: list[str]) -> None:
        ran.extend(item)
        queue.handed_off("thread", item)

    await queue.drain(
        "thread",
        compose=lambda items: [[item] for item in items],
        run=run,
        steered=(str, finish),
    )
    assert ran == ["arrived-during-cleanup"]
    assert queue.pending == {}


async def test_cancelled_steering_lookup_finds_the_processed_receipt_on_the_next_owner():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    queue.enqueue("thread", "lookup")
    queue.enqueue("thread", "after-lookup")
    first_retry, lookup_started = asyncio.Event(), asyncio.Event()
    blocker = asyncio.Event()
    calls = 0

    async def steer(_text: str, _key: str, _media: Any) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            return "queued"
        (first_retry if calls == 2 else lookup_started).set()
        if calls < 4:
            await blocker.wait()
        return "processed"

    async def end() -> None:
        pass

    reply = steering.begin()
    assert steering.bind("ann", "session") is reply
    reply.open("session", steer, end)
    assert await steering.offer(reply, "ann", "also", "lookup")
    settling = asyncio.create_task(reply.settle())
    await first_retry.wait()
    settling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await settling

    async def run(_batch: list[str]) -> None:
        pytest.fail("a cancelled lookup must not start a turn")

    async def finish(_items: list[str]) -> None:
        pytest.fail("the lookup did not confirm an answer")

    draining = asyncio.create_task(
        queue.drain("thread", compose=lambda items: [items], run=run, steered=(str, finish))
    )
    await lookup_started.wait()
    queue.enqueue("thread", "arrived-later")
    draining.cancel()
    with pytest.raises(asyncio.CancelledError):
        await draining
    assert queue.pending["thread"] == ["lookup", "after-lookup", "arrived-later"]
    assert queue.release_pending(
        "thread", lambda: held.discard("thread"), retain_restored=True
    ) == ["arrived-later"]
    queue.claim("thread")
    answered: list[str] = []
    processed: list[str] = []

    async def answer(batch: list[str]) -> None:
        answered.extend(batch)
        queue.handed_off("thread", batch)

    async def finish_processed(items: list[str]) -> None:
        processed.extend(items)

    await queue.drain(
        "thread", compose=lambda items: [items], run=answer, steered=(str, finish_processed)
    )
    assert answered == ["after-lookup"]
    assert processed == ["lookup"]
    assert queue.pending == {}


async def test_a_reused_object_id_does_not_make_an_unstarted_group_look_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Message:
        def __init__(self, name: str) -> None:
            self.name = name

    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, Message] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    first = Message("first")
    freed_id = id(first)
    first_ref = weakref.ref(first)
    queue.enqueue("thread", first)
    del first

    def reusable_id(item: object) -> int:
        # Model reuse of one freed address without depending on CPython's allocator.
        if isinstance(item, Message) and item.name == "unstarted":
            assert first_ref() is None
            return freed_id
        return id(item)

    monkeypatch.setitem(vars(thread_queue), "id", reusable_id)

    async def run(group: list[Message]) -> None:
        match group[0].name:
            case "first":
                queue.enqueue("thread", Message("bridge"))
            case "bridge":
                queue.enqueue("thread", Message("failure"))
                queue.enqueue("thread", Message("unstarted"))
            case "failure":
                raise ValueError("awaited failure")
            case _:
                pytest.fail("the last group must not start")
        queue.handed_off("thread", group)

    with pytest.raises(ValueError, match="awaited failure"):
        await queue.drain("thread", compose=lambda items: [[item] for item in items], run=run)
    assert (
        queue.release_pending("thread", lambda: held.discard("thread"), retain_restored=True) == []
    )
    assert [item.name for item in queue.pending.get("thread", [])] == ["unstarted"]


async def test_escaping_turn_failure_restores_its_group_and_unrun_groups():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    for item in ("author-one", "author-two"):
        queue.enqueue("thread", item)

    async def fail(_item: list[str]) -> None:
        raise ValueError("turn failed")

    with pytest.raises(ValueError, match="turn failed"):
        await queue.drain("thread", compose=lambda items: [[item] for item in items], run=fail)
    assert queue.pending["thread"] == ["author-one", "author-two"]


async def test_completed_group_stays_handed_off_if_its_cleanup_fails():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    queue.enqueue("thread", "answered")
    queue.enqueue("thread", "still-waiting")

    async def run(group: list[str]) -> None:
        queue.handed_off("thread", group)
        raise ValueError("reaction cleanup failed")

    with pytest.raises(ValueError, match="reaction cleanup failed"):
        await queue.drain("thread", compose=lambda items: [[item] for item in items], run=run)
    assert queue.pending["thread"] == ["still-waiting"]


@pytest.mark.parametrize("cancel", [False, True])
async def test_initial_batch_remains_owned_until_explicit_handoff(cancel):
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, tuple[str, str]] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    started = asyncio.Event()
    blocker = asyncio.Event()
    initial = [("ann", "a1"), ("bob", "b1"), ("ann", "a2")]

    async def run(_group: list[tuple[str, str]]) -> None:
        started.set()
        await blocker.wait()
        if not cancel:
            raise RuntimeError("first turn failed")

    task = asyncio.create_task(
        queue.drain(
            "thread",
            initial=initial,
            compose=lambda items: group_by_author(
                items, lambda item: item[0], separate=lambda _item: False
            ),
            run=run,
        )
    )
    await started.wait()
    queue.enqueue("thread", ("bob", "later"))
    if cancel:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        blocker.set()
        with pytest.raises(RuntimeError, match="first turn failed"):
            await task
    assert queue.pending["thread"] == [*initial, ("bob", "later")]


@pytest.mark.parametrize("arrival", sorted(set(itertools.permutations(("a1", "a2", "b1")))))
@pytest.mark.parametrize("failure_at", ["run", "cleanup", "omit"])
async def test_every_author_order_restores_unfinished_items_in_arrival_order(
    arrival: tuple[str, ...], failure_at: str
):
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    for item in arrival:
        queue.enqueue("thread", item)
    if failure_at == "cleanup":
        reply = running(Harness("processed"))
        assert await steering.offer(reply, "ann", "first", arrival[0])
        await steering.settle(reply)

    async def finish(_items: list[str]) -> None:
        raise ValueError("cleanup failed")

    async def run(_group: list[str]) -> None:
        raise ValueError("turn failed")

    async def omit(_items: list[str]) -> None:
        raise ValueError("omitted cleanup failed")

    with pytest.raises(ValueError):
        await queue.drain(
            "thread",
            compose=lambda items: group_by_author(
                items,
                lambda item: None if failure_at == "omit" and item == arrival[0] else item[0],
                separate=lambda _item: False,
            ),
            run=run,
            steered=(str, finish) if failure_at == "cleanup" else None,
            omit=omit if failure_at == "omit" else None,
        )
    expected = arrival[1:] if failure_at == "cleanup" else arrival
    assert queue.pending["thread"] == list(expected)


def test_thread_release_transfers_pending_before_clearing_ownership():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    queue.enqueue("thread", "unstarted")

    def release() -> None:
        assert "thread" not in queue.pending
        held.discard("thread")

    assert queue.release_pending("thread", release) == ["unstarted"]
    assert "thread" not in held


async def test_release_keeps_restored_work_for_the_next_owner_without_notifying_it():
    held: HeldThreads[str] = HeldThreads()
    queue: ThreadQueue[str, str] = ThreadQueue(held, {}, start_turn=held.start_turn)
    queue.claim("thread")
    queue.enqueue("thread", "unfinished")

    def fail(_group: list[str]) -> list[list[str]]:
        raise RuntimeError("turn failed")

    async def run(_group: list[str]) -> None:
        pytest.fail("composition failed before the turn started")

    with pytest.raises(RuntimeError, match="turn failed"):
        await queue.drain("thread", compose=fail, run=run)
    queue.enqueue("thread", "arrived-after-failure")
    notices = queue.release_pending("thread", lambda: held.discard("thread"), retain_restored=True)
    assert notices == ["arrived-after-failure"]
    assert queue.pending["thread"] == ["unfinished"]

    queue.claim("thread")
    answered: list[str] = []

    async def answer(group: list[str]) -> None:
        answered.extend(group)
        queue.handed_off("thread", group)

    await queue.drain("thread", compose=lambda items: [items], run=answer)
    assert answered == ["unfinished"]
    assert queue.pending == {}

    queue.enqueue("thread", "started")

    async def started_then_failed(_group: list[str]) -> None:
        raise RuntimeError("turn outcome unknown")

    with pytest.raises(RuntimeError, match="outcome unknown"):
        await queue.drain("thread", compose=lambda items: [items], run=started_then_failed)
    assert queue.pending["thread"] == ["started"]
    assert (
        queue.release_pending("thread", lambda: held.discard("thread"), retain_restored=True) == []
    )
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
