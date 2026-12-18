"""A message sent while a reply runs is answered once: taken by that reply, or by the next."""

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.dm_debounce import DmBurst
from daimon.core.turn import steering
from daimon.core.turn.hosted_io import HostedTurnIO, SelfHostedTurnIO
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue
from mux.contracts.events import RequiresActionPayload
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.receipts import SendReceipt
from mux.errors import ProviderError, UnsupportedCapability

ENDED = ProviderError("conflict", retryable=False, native_code="turn_not_running")


class Harness:
    """Scripted answers per key: the first post's, then a retry's."""

    def __init__(self, *answers: str | Exception) -> None:
        self.answers = list(answers)
        self.posts: list[tuple[str, str]] = []

    async def __call__(self, text: str, key: str) -> str:
        self.posts.append((text, key))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def running(harness: Harness, person: str = "ann") -> steering.Reply:
    reply = steering.begin()
    assert steering.bind(person) is reply
    reply.open(harness)
    return reply


@pytest.mark.parametrize(
    ("answers", "shown", "taken"),
    [
        (("processed",), True, True),
        (("queued", "processed"), True, True),
        (("queued", ENDED), True, False),  # the turn ended without it: undelivered
        (("queued", "queued"), True, False),  # still held by a turn the host gave up on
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
    assert steering.took("m1") is taken
    assert not steering.took("m1"), "a taken message is answered once"
    assert len(harness.posts) == len(answers)


async def test_a_parked_reply_keeps_what_it_holds_and_takes_nothing_more():
    harness = Harness("queued", "queued")
    reply = running(harness)
    assert await steering.offer(reply, "ann", "also this", "m1")
    reply.park()
    assert not await steering.offer(reply, "ann", "and this", "m2")
    await steering.settle(reply)
    assert steering.took("m1") and not steering.took("m2")


async def test_only_the_same_persons_text_reaches_an_open_running_reply():
    harness = Harness()
    unopened = steering.begin()
    steering.bind("ann")
    assert not await steering.offer(unopened, "ann", "early", "m0")
    reply = running(harness)
    assert not await steering.offer(reply, "bob", "mine", "m1")
    assert not await steering.offer(reply, "ann", "  ", "m2")
    assert not await steering.offer(reply, "ann", "yes", "m3")  # answers an approval
    assert steering.bind("bob") is None, "the first turn binds the reply"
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
        reply = steering.bind(batch[0][0])
        if reply is None:
            return
        reply.open(harness)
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
        reply = steering.bind("ann")
        assert reply is not None
        reply.open(harness)
        if len(answered) == 1:
            for item in ("m1", "m2"):
                burst.add(item)
                assert await burst.offer("ann", item)
        await steering.settle(reply)

    await asyncio.wait_for(burst.answer(0.01, mark, answer), 5)
    assert answered == [["m0"], ["m1"]], "m2 was taken, m1 left the turn"


async def test_a_selfhosted_reply_steers_into_its_own_turn_and_parks(monkeypatch):
    sent: list[tuple[Any, str, str | None]] = []

    class Events:
        async def send(self, scope, session, events, *, key, expected_turn=None):
            sent.append((events, key, expected_turn))
            return SendReceipt(
                operation_id=key, status="queued", input_ids=(key,), turn_id=expected_turn
            )

    async def accepted(self, events):
        pass

    monkeypatch.setattr(HostedTurnIO, "send", accepted)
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
        cast(Any, backend), scope, session, persistence=cast(Any, None), root_turn_id="root"
    )
    reply = steering.begin()
    steering.bind("ann")
    await io.send([])
    assert await steering.offer(reply, "ann", "also this", "m1")
    ((events, key, turn),) = sent
    assert (events[0].mode, key, turn) == ("steer", "m1", "root"), "only into its own turn"
    io._learn_actions(RequiresActionPayload(actions=()))
    assert reply.parked and not await steering.offer(reply, "ann", "more", "m2")
