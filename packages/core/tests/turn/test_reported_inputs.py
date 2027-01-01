"""Whether a reply may take offers: only when its own request asked for open events, and the
harness answered it. The driver and the turn's IO are real; the harness is the contract
tests' stand-in."""

import asyncio
import json
from collections.abc import AsyncIterator, Coroutine
from contextlib import AsyncExitStack, suppress
from typing import Any, cast

import httpx
import pytest
from daimon.core.turn import hosted_io, steering
from daimon.core.turn.hosted_io import SelfHostedTurnIO
from daimon.testing.stopped_clock import StoppedClock, stopped_clock
from mux.contracts.events import Event
from mux.contracts.ids import ResourceRef
from mux.drivers.selfhosted import SelfHostedDriver, wire
from mux.drivers.selfhosted.normalize import normalize
from mux.errors import ProviderError

from .contract.drive import SCOPE
from .contract.openai_fake import Persistence
from .contract.script import Script
from .contract.selfhosted_fake import HarnessWire, connected, create_session


class Harness(HarnessWire):
    """A turn that only runs. `answers` are the statuses of the next turn requests; then every
    one is accepted."""

    def __init__(self) -> None:
        super().__init__(Script(pieces=0, connections=[], stuck=True))
        self.capabilities = ["steer", "open_events"]
        self.answers: list[int | str] = []
        self.bodies: list[dict[str, Any]] = []
        self.decisions: list[dict[str, Any]] = []
        self.posts: list[str] = []
        self.input_ids: list[str] = []
        #: No answer to a message for the running turn, nor to a request to end it.
        self.unreachable = False
        #: It takes that many messages for the running turn, and its answers are lost.
        self.lost_answers = 0
        #: The messages it has, and what became of them; whether it confirms a stop.
        self.accepted: set[str] = set()
        self.input_state, self.confirms_stop = "delivered", True
        self._ended = False
        #: The running turn waits for a decision on a tool.
        self.asks = False
        #: It says that it has no active turn to a decision, as it does when the turn waits for
        #: another one: that turn still takes messages.
        self.denies_turn = False
        #: A turn of an earlier reply, that still runs or was cancelled since.
        self.left_over: str | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v0/healthz":
            health = {"ok": True, "protocol": wire.PROTOCOL, "version": "test"}
            return httpx.Response(200, json={**health, "capabilities": self.capabilities})
        if request.method == "POST":
            self.posts.append(path.rsplit("/", 1)[1])
        if path == "/v0/turns":
            self.bodies.append(json.loads(request.content))
            answer = self.answers.pop(0) if self.answers else 202
            if isinstance(answer, int) and answer >= 400:
                return httpx.Response(answer, json={"error": {"code": "refused"}})
            if answer == "malformed":
                return httpx.Response(202, json={"accepted": "?"})
        if path.endswith("/input"):
            self.input_ids.append(json.loads(request.content)["input_id"])
        if self.unreachable and path.endswith(("/input", "/cancel")):
            return httpx.Response(503, json={"error": {"code": "unavailable"}})
        if path.endswith("/input"):
            return self._input(json.loads(request.content)["input_id"])
        if path.endswith("/actions") and self.denies_turn:
            return httpx.Response(404, json={"detail": "No active turn"})
        if path.endswith("/actions"):
            self.decisions.append(json.loads(request.content))
            self.asks = False
            return httpx.Response(200, json={})
        if path == "/v0/turns/left-over/cancel":
            self.left_over = "cancelled"
            return httpx.Response(200, json={"cancelled": True})
        if path.endswith("/cancel"):
            if not self.confirms_stop:
                return httpx.Response(200, json={"cancelled": False})
            self._ended = True
        return super().handle(request)

    def _input(self, input_id: str) -> httpx.Response:
        """It queues a message it has not seen, unless the turn is over, and then says what
        became of it. One that the turn never took is undelivered once that is over."""
        if input_id in self.accepted:
            lost = self._ended and self.input_state == "queued"
            state = "undelivered" if lost else self.input_state
        elif self._ended:
            return httpx.Response(409, json={"detail": "turn_not_running"})
        else:
            self.accepted.add(input_id)
            state = "queued"
        if self.lost_answers:
            self.lost_answers -= 1
            return httpx.Response(503, json={"error": {"code": "unavailable"}})
        return httpx.Response(202, json={"input_id": input_id, "state": state})

    def shows_input(self, session: ResourceRef) -> Event:
        """Its event that the running turn took the last message sent to it."""
        raw = self.stamped(99, "user_input", {"input_id": self.input_ids[-1]}, self.clock.create())
        return normalize(wire.Event.model_validate(raw), session)

    def journal(self) -> list[dict]:
        at = self.clock.create().isoformat()
        found: list[tuple[str, dict[str, object]]] = []
        if self.left_over is not None:
            found.append(("status_running", {}))
        if self.left_over == "cancelled":
            found.append(("turn_ended", {"outcome": "interrupted"}))
        earlier = [
            {
                "seq": seq,
                "session_id": self.session_id,
                "turn_id": "left-over",
                "at": at,
                "type": type_,
                "data": data,
            }
            for seq, (type_, data) in enumerate(found, start=1)
        ]
        values = [*earlier, *super().journal()]
        for seq, value in enumerate(values, start=1):
            value["seq"] = seq
        if self.asks:
            asked = {"action_id": "act", "call_id": "call", "name": "bash", "input": {}}
            values.append(
                self.stamped(len(values) + 1, "requires_action", asked, self.clock.create())
            )
        return values


class Claims(Persistence):
    """The durable claim: the same request of the same conversation keeps its key."""

    async def mutate(self, session, kind, request, deliver, receipt_type, status_of):
        return await deliver("claimed-" + kind)


class Process:
    """One process's driver, and a turn's own IO object over it, as the host builds it."""

    def __init__(self, driver: SelfHostedDriver, session: ResourceRef) -> None:
        self.driver, self.session = driver, session
        self.ios: list[SelfHostedTurnIO] = []

    def io(self, *, root: str | None = None) -> SelfHostedTurnIO:
        io = SelfHostedTurnIO(
            self.driver, SCOPE, self.session, persistence=Claims(), root_turn_id=root
        )
        self.ios.append(io)
        return io

    async def send(self, io: SelfHostedTurnIO, event: dict[str, Any]) -> steering.Reply:
        """A turn's real send; the reply it opens."""
        reply = steering.begin()
        assert steering.bind("ann", self.session.id, profile="selfhosted.loop") is reply
        await io.send([cast(Any, event)])
        return reply


HELLO = {"type": "user.message", "content": [{"type": "text", "text": "hello"}]}


def _allow(io: SelfHostedTurnIO) -> dict[str, Any]:
    shown = io.codec.tool_display_id("call")
    return {"type": "user.tool_confirmation", "tool_use_id": shown, "result": "allow"}


class Setting:
    def __init__(self, harness: Harness, stack: AsyncExitStack) -> None:
        self.harness, self._stack = harness, stack

    async def process(self) -> Process:
        """A new process on the same harness; the conversation is the same in each."""
        driver = await self._stack.enter_async_context(connected(self.harness.handle))
        session = await create_session(driver)
        self.harness.session_id = session.id
        return Process(driver, session)


@pytest.fixture
async def setting(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Setting]:
    monkeypatch.setattr(hosted_io, "_RESEND_AFTER_S", (0, 0))
    async with AsyncExitStack() as stack:
        yield Setting(Harness(), stack)


@pytest.mark.parametrize("listed", [True, False])
async def test_a_turn_it_sent_takes_offers_when_the_harness_lists_open_events(
    setting: Setting, listed: bool
) -> None:
    if not listed:
        setting.harness.capabilities = ["steer"]
    process = await setting.process()
    reply = await process.send(process.io(), HELLO)
    (body,) = setting.harness.bodies
    assert body.get("open_events", False) is listed
    assert process.driver.events.sent_open_events(process.session, "claimed-send") is listed
    assert reply.reports_inputs is listed


@pytest.mark.parametrize("same_process", [True, False])
async def test_a_turn_it_only_resumed_takes_none(setting: Setting, same_process: bool) -> None:
    """A decision on a tool goes on with a turn that another object sent, in this process or
    in one that is gone. It says nothing about what that turn was asked for."""
    first = await setting.process()
    sent = first.io()
    assert (await first.send(sent, HELLO)).reports_inputs is True
    setting.harness.asks = True
    process = first if same_process else await setting.process()
    reply = await process.send(process.io(root=setting.harness.bodies[0]["turn_id"]), _allow(sent))
    assert reply.reports_inputs is False
    assert [body["decision"] for body in setting.harness.decisions] == ["allow"]
    assert setting.harness.posts == ["turns", "actions"]


async def test_a_decision_in_the_turn_it_sent_changes_nothing(setting: Setting) -> None:
    process = await setting.process()
    io = process.io()
    await process.send(io, HELLO)
    setting.harness.asks = True
    await io.replay()  # As the turn does, which then knows its own id.
    assert (await process.send(io, _allow(io))).reports_inputs is True
    assert setting.harness.posts == ["turns", "actions"]


async def test_an_answer_from_the_drivers_cache_proves_no_request(setting: Setting) -> None:
    """The same session and key again, without a POST."""
    process = await setting.process()
    assert (await process.send(process.io(), HELLO)).reports_inputs is True
    assert (await process.send(process.io(), HELLO)).reports_inputs is False
    assert len(setting.harness.bodies) == 1


async def test_two_senders_of_one_turn_at_once_both_know_what_was_asked(setting: Setting) -> None:
    """One request goes out. Each began before it did, so each reads all of the turn's events,
    and the turn did ask for them: neither is wrong to take offers."""
    process = await setting.process()
    ios = [process.io(), process.io()]
    message = hosted_io._inputs([cast(Any, HELLO)], ios[0].codec, host_calls=False)
    async with process.driver.events._locks.setdefault(process.session, asyncio.Lock()):
        sending = [asyncio.create_task(io._deliver(message, "k", None)) for io in ios]
        await asyncio.sleep(0)  # Both have begun, and wait for the driver.
    await asyncio.gather(*sending)
    (body,) = setting.harness.bodies
    assert body["open_events"] is True
    assert [io._root_reports for io in ios] == [True, True]


async def test_a_refused_turn_was_not_sent(setting: Setting) -> None:
    setting.harness.answers = [400]
    process = await setting.process()
    io = process.io()
    with pytest.raises(ProviderError):
        await process.send(io, HELLO)
    assert process.driver.events.sent_open_events(process.session, "claimed-send") is False
    assert io._root_reports is False


async def test_a_turn_whose_first_answer_was_lost_counts_once_it_is_accepted(
    setting: Setting,
) -> None:
    setting.harness.answers = [503, "malformed"]
    process = await setting.process()
    reply = await process.send(process.io(), HELLO)
    assert len(setting.harness.bodies) == 3
    assert reply.reports_inputs is True


async def test_a_turn_sent_after_a_left_over_one_ended_counts_too(setting: Setting) -> None:
    """The first try is refused, as an earlier reply's turn still runs; it is ended first."""
    setting.harness.left_over = "running"
    process = await setting.process()
    reply = await process.send(process.io(), HELLO)
    assert setting.harness.posts == ["cancel", "turns"]
    assert reply.reports_inputs is True


async def _spend[T](clock: StoppedClock, work: Coroutine[Any, Any, T]) -> T:
    task = asyncio.create_task(work)
    while not task.done():
        await clock.advance(0.25)
    return task.result()


async def _kept(setting: Setting) -> tuple[Process, steering.Reply]:
    """The reply of a running turn, whose offers somebody keeps."""
    process = await setting.process()
    io = process.io()
    reply = await process.send(io, HELLO)
    await io.replay()
    reply.keeps_record = True
    return process, reply


async def test_a_message_the_harness_never_got_is_not_sent_by_a_later_question(
    setting: Setting,
) -> None:
    """Every try of the offer was lost, and so was the request to end the turn. A question is
    the same request again, and a turn that runs takes it as a new message. So none goes out
    until the harness confirmed the end, nor while its sender may not send."""
    harness = setting.harness
    _, reply = await _kept(setting)
    may_send = True
    with stopped_clock() as clock:
        harness.unreachable = True
        offer = reply.offer("ann", "more", "m", may_send=lambda: may_send)
        assert offer is not None and await clock.finish(offer) == "unknown"
        assert harness.posts.count("input") == 3
        await _spend(clock, steering.settle(reply))
        harness.unreachable, harness.confirms_stop = False, False
        stops = harness.posts.count("cancel")
        assert await _spend(clock, reply.resolve("m")) == "undecided"
        assert harness.posts.count("cancel") == stops + 1, "a stop delivers nothing"
        assert await _spend(clock, reply.resolve("m")) == "undecided"
        assert harness.posts.count("cancel") == stops + 2, "and is asked for again"
        assert harness.posts.count("input") == 3
        harness.confirms_stop, may_send = True, False
        assert await _spend(clock, reply.resolve("m")) == "undecided"
        assert harness.posts.count("input") == 3
        may_send = True
        assert await _spend(clock, reply.resolve("m")) == "not_taken"
        assert harness.posts.count("input") == 4


async def test_an_end_the_driver_only_concluded_is_no_proof(setting: Setting) -> None:
    """The harness has no active turn for a decision. The driver then reads the turn as lost,
    and so does its answer to a stop, but the harness never said that it ended."""
    harness = setting.harness
    process, reply = await _kept(setting)
    with stopped_clock() as clock:
        harness.unreachable = True
        offer = reply.offer("ann", "more", "m", may_send=lambda: True)
        assert offer is not None and await clock.finish(offer) == "unknown"
        harness.unreachable, harness.asks, harness.denies_turn = False, True, True
        with pytest.raises(ProviderError, match="sandbox_lost"):
            await clock.finish(process.send(process.ios[0], _allow(process.ios[0])))
        await _spend(clock, steering.settle(reply))
        assert await _spend(clock, reply.resolve("m")) == "undecided"
    assert harness.posts.count("input") == 3


async def test_a_message_the_harness_has_is_asked_about_although_its_turn_may_run(
    setting: Setting,
) -> None:
    harness = setting.harness
    _, reply = await _kept(setting)
    harness.input_state, harness.confirms_stop = "queued", False
    with stopped_clock() as clock:
        offer = reply.offer("ann", "more", "m", may_send=lambda: True)
        assert offer is not None and await clock.finish(offer) == "queued"
        harness.input_state = "delivered"
        await _spend(clock, steering.settle(reply))
    assert await reply.resolve("m") == "taken"
    assert harness.posts.count("input") == 2


@pytest.mark.parametrize(
    ("became", "at_the_end"), [("delivered", "delivered"), ("queued", "undelivered")]
)
def test_the_stand_in_answers_a_message_as_the_harness_does(became: str, at_the_end: str) -> None:
    """As `Supervisor.steer` of the harness and its route do."""
    harness = Harness()
    harness.input_state = became

    def post(action: str, input_id: str = "") -> tuple[int, Any]:
        url = f"https://harness/v0/turns/t/{action}"
        answer = harness.handle(httpx.Request("POST", url, json={"input_id": input_id}))
        return answer.status_code, answer.json()

    assert post("input", "m") == (202, {"input_id": "m", "state": "queued"})
    assert post("input", "m") == (202, {"input_id": "m", "state": became})
    assert post("cancel") == (200, {"cancelled": True})
    assert post("input", "m") == (202, {"input_id": "m", "state": at_the_end})
    assert post("input", "never seen") == (409, {"detail": "turn_not_running"})


async def test_a_message_its_turn_never_took_is_free_once_that_is_over(setting: Setting) -> None:
    harness = setting.harness
    _, reply = await _kept(setting)
    harness.input_state = "queued"
    with stopped_clock() as clock:
        offer = reply.offer("ann", "more", "m", may_send=lambda: True)
        assert offer is not None and await clock.finish(offer) == "queued"
        await _spend(clock, steering.settle(reply))
    assert await reply.resolve("m") == "not_taken"
    assert [post for post in harness.posts if post != "turns"] == ["input", "cancel", "input"]


async def test_two_who_settle_a_reply_at_once_end_its_turn_once() -> None:
    ends: list[str] = []
    state, over = "queued", False

    async def steer(*_: object) -> str:
        return state

    async def end() -> None:
        nonlocal state, over
        ends.append("asked")
        await asyncio.sleep(0)
        state, over = "processed", True

    reply = steering.begin()
    steering.bind("ann", "s")
    reply.keeps_record = True
    reply.open("s", steer, end, turn_over=lambda: over)
    offer = reply.offer("ann", "more", "m", may_send=lambda: True)
    assert offer is not None and await offer == "queued"
    with stopped_clock() as clock:

        async def both() -> None:
            await asyncio.gather(reply.settle(), reply.settle())

        await _spend(clock, both())
    assert ends == ["asked"]
    assert await reply.resolve("m") == "taken"


@pytest.mark.parametrize("kept", [True, False])
async def test_a_turn_s_end_does_not_wait_for_a_call_that_ignores_its_cancel(kept: bool) -> None:
    """Whoever settles the reply next waits for the same call. A reply whose offers nobody
    keeps is waited for to its end, as ever."""
    ends: list[str] = []
    answered = asyncio.Event()

    async def steer(*_: object) -> str:
        return "processed" if answered.is_set() else "queued"

    async def end() -> None:
        ends.append("asked")
        while not answered.is_set():
            try:
                await answered.wait()
            except asyncio.CancelledError:
                ends.append("cancelled")

    reply = steering.begin()
    steering.bind("ann", "s")
    reply.keeps_record = kept
    reply.open("s", steer, end, turn_over=answered.is_set)
    offer = reply.offer("ann", "more", "m", may_send=lambda: True)
    assert offer is not None and await offer == "queued"
    with stopped_clock() as clock:
        settling = asyncio.create_task(steering.settle(reply))
        await clock.advance(9.9)
        assert reply.closed and not settling.done()
        await clock.advance(0.1)
        assert settling.done() is kept
        if kept:
            still_settling = reply._settling
            again = asyncio.create_task(steering.settle(reply))
            await clock.advance(10)
            assert still_settling is not None and reply._settling is still_settling
            assert again.done() and not reply.settled
        answered.set()
        await clock.advance(1)
        assert settling.done() and ends == ["asked", "cancelled"]
        assert reply.settled


async def test_a_settling_with_a_time_out_of_its_own_is_cancelled_all_the_same() -> None:
    """Both are due in one step, the turn's bound first. The call's own has then asked for a
    cancel that it will take back, so that one may not count as the reply's."""

    async def steer(*_: object) -> str:
        return "processed"

    async def nothing() -> None:
        pass

    async def record(_key: str) -> None:
        with suppress(TimeoutError):
            async with asyncio.timeout(10):
                await asyncio.Event().wait()
        await asyncio.Event().wait()  # It goes on with its next question.

    reply = steering.begin()
    steering.bind("ann", "s")
    reply.keeps_record, reply.on_taken = True, record
    reply.open("s", steer, nothing)
    offer = reply.offer("ann", "more", "m", may_send=lambda: True)
    assert offer is not None and await offer == "processed"
    with stopped_clock() as clock:
        waiting = asyncio.create_task(reply.settle_within(9.9))
        await clock.advance(10)
        await clock.finish(waiting)
        await clock.settle()
    settling = reply._settling
    assert settling is not None and settling.cancelled()


async def test_a_question_refused_on_its_way_does_not_make_the_first_post_unsent() -> None:
    """The first answer was lost, so the turn may have the message: it must not run again."""
    posts: list[str] = []

    async def steer(_text: str, key: str, _media: object) -> str:
        if posts:
            raise steering.NotSent
        posts.append(key)
        raise ConnectionError

    async def end() -> None:
        pass

    reply = steering.begin()
    steering.bind("ann", "s")
    reply.keeps_record = True
    reply.open("s", steer, end, turn_over=lambda: True)
    offer = reply.offer("ann", "more", "m", may_send=lambda: True)
    assert offer is not None and await offer == "unknown"
    with stopped_clock() as clock:
        await _spend(clock, reply.settle())
        assert await _spend(clock, reply.resolve("m")) == "undecided"
    assert reply.was_posted("m")


@pytest.mark.parametrize("shown_by", ["an answer", "an event"])
async def test_what_the_harness_took_is_taken_whatever_fails_here_afterwards(
    setting: Setting, monkeypatch: pytest.MonkeyPatch, shown_by: str
) -> None:
    """Every journal write fails, for as long as the process lives: another question would meet
    the same failure, and the sender would hear that nobody knows. Whoever keeps the offers is
    told as the reply settles."""
    process, reply = await _kept(setting)
    io = cast(Any, process.ios[-1])
    told: list[str] = []

    async def on_taken(key: str) -> None:
        told.append(key)

    reply.on_taken = on_taken

    async def record(*_: object, **__: object) -> None:
        raise OSError("the database is gone")

    monkeypatch.setattr(io._persistence, "record", record)
    with stopped_clock() as clock:
        if shown_by == "an event":
            setting.harness.unreachable = True
        else:  # The first answer is always "queued"; here the next one is heard.
            setting.harness.lost_answers = 1
        offer = reply.offer("ann", "more", "m", may_send=lambda: True)
        assert offer is not None
        assert await clock.finish(offer) == "unknown"
        if shown_by == "an event":
            assert reply.known("m") is None
            with pytest.raises(OSError, match="the database is gone"):
                await clock.finish(io.accept_record(setting.harness.shows_input(process.session)))
        assert reply.known("m") == "taken" and told == []
        await _spend(clock, steering.settle(reply))
    assert await reply.resolve("m") == "taken" and told == ["m"]


async def test_a_stop_that_was_only_asked_for_is_no_proof_of_the_end(setting: Setting) -> None:
    """The reply's own stop was lost, which the turn's IO remembers as asked."""
    harness = setting.harness
    process, reply = await _kept(setting)
    with stopped_clock() as clock:
        harness.unreachable = True
        offer = reply.offer("ann", "more", "m", may_send=lambda: True)
        assert offer is not None and await clock.finish(offer) == "unknown"
        io = cast(Any, process.ios[-1])
        io._stop_asked = True
        harness.unreachable, harness.confirms_stop = False, False
        await _spend(clock, steering.settle(reply))
        assert await reply.resolve("m") == "undecided"
    assert harness.posts.count("input") == 3


async def test_a_cut_ends_the_tries_of_a_question_that_absorbs_its_cancel(
    setting: Setting, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The harness has the message, so asking is always allowed, but not once the process
    closes its clients."""
    process, reply = await _kept(setting)
    setting.harness.input_state = "queued"
    offer = reply.offer("ann", "more", "m", may_send=lambda: True)
    assert offer is not None and await offer == "queued"
    asked: list[str] = []

    async def send(*_: object, key: str, **__: object) -> Any:
        asked.append(key)
        if len(asked) == 1:
            with suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
        raise ProviderError("upstream", retryable=True)

    monkeypatch.setattr(process.driver.events, "send", send)
    settling = asyncio.create_task(steering.settle(reply))
    while not asked:
        await asyncio.sleep(0)
    reply.cut()
    settling.cancel()
    await asyncio.wait({settling})
    assert asked == ["m"]


async def test_only_the_first_opening_by_the_replys_own_turn_sets_it() -> None:
    async def nothing(*_: object) -> Any:
        return None

    reply = steering.begin()
    steering.bind("ann", "s")
    reply.open("helper", nothing, nothing, reports_inputs=True)
    assert reply.reports_inputs is False
    reply.open("s", nothing, nothing, reports_inputs=False)
    reply.open("s", nothing, nothing, reports_inputs=True)
    assert reply.reports_inputs is False
