"""A message sent while a reply runs is answered once: taken by that reply, or by the next."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.dm_debounce import DmBurst
from daimon.core.turn import steering
from daimon.core.turn.hosted_io import HostedTurnIO, SelfHostedTurnIO
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.errors import ProviderError, UnsupportedCapability

ENDED = ProviderError("conflict", retryable=False, native_code="turn_not_running")


@pytest.fixture(autouse=True)
def no_gap(monkeypatch):
    monkeypatch.setattr(steering, "_ASK_GAP_S", 0)


class Harness:
    """Scripted answers per key: the first post's, then each retry's; the last repeats."""

    def __init__(self, *answers: str | Exception) -> None:
        self.answers = list(answers)
        self.posts: list[tuple[str, str]] = []
        self.ends = 0

    async def __call__(self, text: str, key: str) -> str:
        self.posts.append((text, key))
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def end(self) -> None:
        self.ends += 1


def running(harness: Harness, person: str = "ann") -> steering.Reply:
    reply = steering.begin()
    assert steering.bind(person, "s") is reply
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


class PausedTurn:
    """A harness turn paused for an approval: it holds a steered message until it continues
    (delivered) or ends (undelivered)."""

    def __init__(self) -> None:
        self.inputs: dict[str, str] = {}
        self.cancels = 0

    async def steer(self, text: str, key: str) -> str:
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

    monkeypatch.setattr(HostedTurnIO, "send", accepted)
    monkeypatch.setattr(HostedTurnIO, "interrupt", accepted)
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
    steering.bind("ann", "s")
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
    await io._end()
    await io.interrupt(timeout_s=1)
    await io._end()
    assert cancels == ["root"], "a turn its own Stop ended is not cancelled again"
