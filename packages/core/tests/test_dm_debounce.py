"""The wait before a direct message starts a turn: setting, bursts and approvals."""

from __future__ import annotations

import asyncio
import inspect

import pytest
from daimon.core import dm_debounce
from daimon.core.dm_debounce import (
    BurstPhase,
    DmBurst,
    DmBursts,
    PickOutcome,
    debounce_seconds,
    split_approvals,
)
from daimon.core.features.registry import FEATURES
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from daimon.testing.stopped_clock import StoppedClock, stopped_clock

# The cases are generated from the classes. A new public operation needs an
# invocation here before it can silently act on an ended burst.
BURST_ARGS: dict[str, tuple[object, ...]] = {
    "add": ("next",),
    "stop": (),
    "wake": (),
    "refuse": (),
    "claim_pick": (PickOutcome.REFUSED,),
    "begin_pick": (),
    "wait_for_pick": (),
    "complete_pick": (),
    "release": (),
    "end": (),
    "hold": (),  # supplied with callbacks below
    "mark": (),
    "answer": (),
    "ask_again": (["first"],),
    "offer": ("person", "next"),
    "discard_started": (["first"],),
    "close": (),
}
REGISTRY_ARGS: dict[str, tuple[object, ...]] = {
    "join": ("key", "next"),
    "open": ("other", "next"),
    "rekey": ("key", "other"),
    "remember_card": ("card",),
    "card_burst": ("card",),
    "card_ended": ("card",),
    "claim_card": (),
    "begin_card_pick": (),
    "complete_card_pick": (),
    "forget_card": ("card",),
    "end": (),
    "wake": ("key",),
    "refuse": (),
    "refuse_card": ("card",),
    "detach": (),
    "detach_card": ("card",),
    "stop": (),
}


def _public_methods(cls: type[object]) -> set[str]:
    return {
        name
        for name, value in cls.__dict__.items()
        if not name.startswith("_") and inspect.isfunction(value)
    }


@pytest.mark.parametrize("phase", list(BurstPhase))
@pytest.mark.parametrize("target", list(BurstPhase))
def test_burst_transition_table_is_exact(phase: BurstPhase, target: BurstPhase) -> None:
    burst = DmBurst("first", str)
    if phase is BurstPhase.ANSWERING:
        assert burst._transition(phase)
    elif phase is BurstPhase.ENDED:
        assert burst.end()
    allowed = (phase, target) in {
        (BurstPhase.WAITING, BurstPhase.ANSWERING),
        (BurstPhase.WAITING, BurstPhase.ENDED),
        (BurstPhase.ANSWERING, BurstPhase.ENDED),
    }
    assert burst._transition(target) is allowed
    assert burst.phase is (target if allowed else phase)


@pytest.mark.parametrize("replaced", [False, True], ids=["current", "replaced"])
@pytest.mark.parametrize("phase_name", ["waiting", "answering", "closed", "refused"])
@pytest.mark.parametrize("method", sorted(BURST_ARGS))
async def test_every_burst_method_obeys_its_phase(
    method: str, phase_name: str, replaced: bool
) -> None:
    assert _public_methods(DmBurst) == set(BURST_ARGS)
    registry = DmBursts(str, str)
    burst = registry.open("key", "first")
    if replaced:
        registry.open("key", "newer")
    if phase_name == "answering":
        assert burst._transition(BurstPhase.ANSWERING)
    elif phase_name == "closed":
        await burst.close()
    elif phase_name == "refused":
        burst.refuse()
    marks: list[tuple[str, bool]] = []
    groups: list[list[str]] = []
    picks: list[bool] = []

    async def react(item: str, on: bool) -> None:
        marks.append((item, on))

    async def picked() -> str:
        picks.append(True)
        return "winner"

    async def answer(group: list[str]) -> None:
        groups.append(group)

    args = {
        "hold": (picked, react, 0),
        "mark": ("first", react),
        "answer": (0, react, answer),
    }.get(method, BURST_ARGS[method])
    result = getattr(burst, method)(*args)
    if inspect.isawaitable(result):
        await result
    if method == "claim_pick":
        assert result is (phase_name == "waiting")
        assert burst.pick_outcome is (PickOutcome.REFUSED if result else None)
    if phase_name in {"closed", "refused"}:
        assert burst.phase is BurstPhase.ENDED
        assert marks == [] and groups == [] and picks == []
    elif phase_name == "answering":
        assert burst.phase is (
            BurstPhase.ENDED if method in {"end", "close", "release"} else BurstPhase.ANSWERING
        )
    else:
        assert burst.phase is (
            BurstPhase.ENDED
            if method in {"answer", "close", "end", "refuse", "release"}
            else BurstPhase.WAITING
        )


@pytest.mark.parametrize("replaced", [False, True], ids=["current", "replaced"])
@pytest.mark.parametrize("phase_name", ["waiting", "answering", "closed", "refused"])
@pytest.mark.parametrize("method", sorted(REGISTRY_ARGS))
async def test_every_registry_method_obeys_the_held_phase(
    method: str, phase_name: str, replaced: bool
) -> None:
    assert _public_methods(DmBursts) == set(REGISTRY_ARGS)
    registry = DmBursts(str)
    burst = registry.open("key", "first")
    registry.remember_card("card", burst)
    newer = registry.open("key", "newer") if replaced else None
    if phase_name == "answering":
        assert burst._transition(BurstPhase.ANSWERING)
    elif phase_name == "closed":
        await burst.close()
    elif phase_name == "refused":
        burst.refuse()
    args = {
        "rekey": ("key", "other", burst),
        "claim_card": ("card", burst, PickOutcome.REFUSED),
        "begin_card_pick": ("card", burst),
        "complete_card_pick": ("card", burst),
        "remember_card": ("card", burst),
        "forget_card": ("card", burst),
        "end": (burst,),
        "refuse": (burst,),
        "refuse_card": ("card", burst),
        "detach": (burst,),
        "detach_card": ("card", burst),
    }.get(method, REGISTRY_ARGS[method])
    result = getattr(registry, method)(*args)
    if inspect.isawaitable(result):
        await result
    if method == "claim_card":
        assert result is (phase_name == "waiting")
        assert registry.card_ended("card") is result
        assert burst.pick_outcome is (PickOutcome.REFUSED if result else None)
        if newer is not None:
            assert newer.pick_outcome is None
    if phase_name in {"closed", "refused"}:
        assert burst.phase is BurstPhase.ENDED
        assert registry.card_burst("card") is None
        if method in {"end", "detach", "detach_card", "refuse", "refuse_card"}:
            assert "card" not in registry._cards
    elif phase_name == "answering":
        assert burst.phase is (
            BurstPhase.ENDED if method in {"end", "detach"} else BurstPhase.ANSWERING
        )
    else:
        settles = method in {"end", "detach", "refuse"} or (
            not replaced and method in {"detach_card", "refuse_card"}
        )
        assert burst.phase is (BurstPhase.ENDED if settles else BurstPhase.WAITING)


def test_the_setting_defaults_to_three_seconds_with_presets() -> None:
    spec = FEATURES["dm_debounce_seconds"]
    assert spec.default == "3", "bursts wait three seconds unless an admin sets otherwise"
    assert {"0", "1", "3", "5"} <= set(spec.values)
    assert spec.platforms == frozenset({"discord", "slack", "teams"}), (
        "web has no hold-and-merge path"
    )
    assert dm_debounce.MAX_WAIT_S == 10.0


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_the_wait_follows_the_workspace_setting(db_session_factory, platform) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform=platform)
    assert await debounce_seconds(db_session_factory, None, tenant.id, platform) == 3.0
    for chosen in ("0", "5"):
        async with db_session_factory.begin() as session:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="dm_debounce_seconds",
                value=chosen,
                set_by=None,
                surface="chat",
            )
        assert await debounce_seconds(db_session_factory, None, tenant.id, platform) == float(
            chosen
        )


def test_approvals_stand_alone_between_runs_of_ordinary_messages() -> None:
    texts = ["a", "b", "yes", "c", "ok", "ok", "d"]
    groups = split_approvals(texts, lambda text: text)
    assert groups == [["a", "b"], ["yes"], ["c"], ["ok"], ["ok"], ["d"]]
    assert split_approvals(["a", "b"], lambda text: text) == [["a", "b"]]
    assert split_approvals(["yes but not now"], str) == [["yes but not now"]], "not an approval"


class _Turns:
    """Records each turn's group and every mark put on or taken off."""

    def __init__(self, during=None) -> None:
        self.groups: list[list[str]] = []
        self.marks: list[tuple[str, bool]] = []
        self._during = during

    async def react(self, item: str, on: bool) -> None:
        self.marks.append((item, on))

    async def answer(self, group: list[str]) -> None:
        self.groups.append(group)
        if self._during is not None:
            await self._during(group)


def _stopped():
    """The wait is read off the module's `monotonic` and waited out on the loop."""
    return stopped_clock("daimon.core.dm_debounce.monotonic")


async def test_a_burst_is_answered_after_a_quiet_gap_in_one_turn() -> None:
    turns = _Turns()
    with _stopped() as clock:
        burst = DmBurst("one", str)
        answering = asyncio.create_task(burst.answer(0.3, turns.react, turns.answer))
        await clock.advance(0.15)
        burst.add("two")
        await burst.mark("two", turns.react)
        await clock.advance(0.2)
        assert turns.groups == [], "the gap restarts at the second message"
        await clock.advance(0.11)
        assert turns.groups == [["one", "two"]], "one turn answers both"
        await clock.finish(answering)
    assert turns.marks == [("one", True), ("two", True), ("one", False), ("two", False)], (
        "each message is marked while it waits and unmarked when its turn ends"
    )
    assert burst.closed and not burst.unanswered


async def _first_turn_at(clock: StoppedClock, burst: DmBurst[str]) -> float:
    """How long until the first turn starts, while someone keeps typing every 0.25 s."""
    started = clock.now()
    first: list[float] = []

    async def during(group: list[str]) -> None:
        # The clock starts at the machine's uptime, so a difference is not exact.
        first.append(round(clock.now() - started, 6))
        burst.stop()  # the rest is answered at once

    answering = asyncio.create_task(burst.answer(0.3, _Turns().react, _Turns(during).answer))
    for number in range(1, 60):
        if first:
            break
        burst.add(str(number))
        await clock.advance(0.25)
    await clock.finish(answering)
    return first[0]


async def test_a_steady_stream_is_cut_off_at_the_cap() -> None:
    with _stopped() as clock:
        at = await _first_turn_at(clock, DmBurst("0", str))
    assert dm_debounce.MAX_WAIT_S <= at <= dm_debounce.MAX_WAIT_S + 0.25, (
        "the cap starts the turn though the quiet gap never came"
    )


async def test_an_approval_reply_ends_the_wait_and_stands_alone() -> None:
    turns = _Turns()
    with _stopped() as clock:
        burst = DmBurst("question", str)
        answering = asyncio.create_task(burst.answer(5.0, turns.react, turns.answer))
        await clock.advance(0.05)
        burst.add("yes")
        await clock.finish(answering)  # no wait once it arrives
    assert turns.groups == [["question"], ["yes"]], "the approval gets its own turn"


async def test_end_stops_groups_already_selected_for_a_burst() -> None:
    burst = DmBurst("first", str)
    burst.add("yes")
    burst.add("third")
    groups: list[list[str]] = []

    async def answer(group: list[str]) -> None:
        groups.append(group)
        burst.end()

    await burst.answer(5.0, _Turns().react, answer)
    assert groups == [["first"]]
    assert burst.unanswered == ["yes", "third"], "the posted group is recorded before stopping"
    assert await burst.close() == ["yes", "third"]


async def test_an_approval_alone_is_answered_unmarked() -> None:
    turns = _Turns()
    await DmBurst("yes", str).answer(5.0, turns.react, turns.answer)
    assert turns.groups == [["yes"]] and turns.marks == [], "nothing waited"


async def test_zero_seconds_answers_each_message_alone_and_unmarked() -> None:
    """With the wait off, nothing merges or is marked, as before the setting existed."""
    bursts: DmBursts[str, str] = DmBursts(str)
    burst = bursts.open("k", "one")
    burst.add("two")  # joined during the lookups, before the wait was known
    turns = _Turns()
    with _stopped() as clock:
        await clock.finish(burst.answer(0, turns.react, turns.answer))  # no wait
    assert turns.groups == [["one"], ["two"]], "one turn each"
    assert bursts.join("k", "three") is None, "a turn that waits for none takes nothing more"


async def test_the_cap_counts_from_the_first_message_not_the_wait() -> None:
    """Lookups between the first message and the wait do not extend the cap."""
    with _stopped() as clock:
        burst = DmBurst("0", str)
        await clock.advance(6.0)
        at = await _first_turn_at(clock, burst)
    assert at <= dm_debounce.MAX_WAIT_S - 6.0 + 0.25, "the cap ends 10 s after it opened"


async def test_messages_sent_during_a_turn_are_answered_by_the_next() -> None:
    burst: DmBurst[str]
    marks_during: list[list[tuple[str, bool]]] = []

    async def during(group: list[str]) -> None:
        if group == ["one"]:
            burst.add("two")
            await burst.mark("two", turns.react)
        marks_during.append(list(turns.marks))

    turns = _Turns(during)
    burst = DmBurst("one", str)
    await burst.answer(0.05, turns.react, turns.answer)
    assert turns.groups == [["one"], ["two"]], "the second turn answers what the first missed"
    assert ("one", False) in marks_during[1] and ("two", False) not in marks_during[1], (
        "the first is unmarked after its turn; the second stays marked through its own"
    )
    assert turns.marks[-1] == ("two", False)


async def test_a_mark_after_its_turn_ended_is_not_added() -> None:
    burst = DmBurst("one", str)
    turns = _Turns()
    burst.add("two")
    await burst.answer(0, turns.react, turns.answer)
    await burst.mark("two", turns.react)
    assert turns.marks == [], "an ended burst cannot add a mark"


async def test_a_failure_leaves_the_rest_unanswered_and_unmarked() -> None:
    async def fail(group: list[str]) -> None:
        raise RuntimeError("down")

    bursts: DmBursts[str, str] = DmBursts(str)
    burst = bursts.open("k", "one")
    turns = _Turns()
    burst.add("two")
    await burst.mark("two", turns.react)
    with pytest.raises(RuntimeError):
        await burst.answer(0, turns.react, fail)
    assert await bursts.end(burst) == ["one", "two"], "the caller tells the person"
    assert turns.marks[-1] == ("two", False) and await bursts.end(burst) == [], "once"


async def test_stopping_ends_a_wait_now() -> None:
    turns = _Turns()
    with _stopped() as clock:
        burst = DmBurst("one", str)
        answering = asyncio.create_task(burst.answer(5.0, turns.react, turns.answer))
        await clock.advance(0.05)
        burst.stop()
        await clock.finish(answering)
    assert turns.groups == [["one"]], "answered as it is"


def test_a_message_joins_only_an_open_burst() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    assert bursts.join("k", "early") is None
    burst = bursts.open("k", "first")
    assert bursts.join("k", "second") is burst and burst.unanswered == ["first", "second"]
    burst.end()
    assert bursts.join("k", "late") is None, "a closed burst takes nothing more"
    refused = bursts.open("k", "next")
    refused.refuse()
    assert bursts.join("k", "retry") is None, "a refused burst takes nothing more"
    refused.add("direct retry")
    assert refused.unanswered == ["next"]


async def test_ending_a_stale_burst_keeps_the_newer_one() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    old = bursts.open("k", "first")
    bursts.remember_card("old card", old)
    newer = bursts.open("k", "next")
    await bursts.end(old)
    assert "old card" not in bursts._cards, "removal also clears a replaced burst's card"
    assert bursts.join("k", "still open") is newer and newer.unanswered == ["next", "still open"]


async def test_detaching_an_overwritten_answering_burst_stops_its_selected_groups() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    old = bursts.open("k", "first")
    old.add("yes")
    old.add("third")
    groups: list[list[str]] = []

    async def answer(group: list[str]) -> None:
        groups.append(group)
        newer = bursts.open("k", "new request")
        assert bursts.detach(old) is old
        assert await old.close() == ["first", "yes", "third"]
        assert bursts.join("k", "still here") is newer

    await old.answer(0, _Turns().react, answer)
    assert groups == [["first"]] and old.phase is BurstPhase.ENDED


async def test_card_cannot_refuse_an_answering_burst_or_erase_a_posted_group() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    burst = bursts.open("k", "first")
    burst.add("yes")
    burst.add("third")
    bursts.remember_card("card", burst)
    posted: list[list[str]] = []

    async def answer(group: list[str]) -> None:
        posted.append(group)
        assert not bursts.refuse_card("card", burst)

    await burst.answer(0, _Turns().react, answer)
    assert posted == [["first"], ["yes"], ["third"]]
    assert burst.unanswered == [] and not burst.refused


async def test_refused_wait_exits_without_reopening_or_dispatching() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    with _stopped() as clock:
        burst = bursts.open("k", "first")
        posted: list[list[str]] = []

        async def answer(group: list[str]) -> None:
            posted.append(group)

        answering = asyncio.create_task(burst.answer(5, _Turns().react, answer))
        await clock.advance(0.05)
        bursts.refuse(burst)
        await clock.finish(answering)
    assert posted == [] and burst.phase is BurstPhase.ENDED and burst.refused
    assert bursts.join("k", "retry") is None


async def test_ended_hold_ignores_a_winner_that_arrives_after_its_end() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    burst = bursts.open("k", "first")
    looking, release = asyncio.Event(), asyncio.Event()

    async def picked() -> str:
        looking.set()
        await release.wait()
        return "agent"

    holding = asyncio.create_task(burst.hold(picked, _Turns().react, 300))
    await looking.wait()
    await bursts.end(burst)
    release.set()
    assert await holding is None
    assert burst.phase is BurstPhase.ENDED


async def test_detach_removes_a_refused_burst_before_reaction_cleanup() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    old = bursts.open("k", "first")
    cleaning, release = asyncio.Event(), asyncio.Event()

    async def react(_item: str, on: bool) -> None:
        if not on:
            cleaning.set()
            await release.wait()

    await old.mark("first", react)
    assert bursts.detach(old) is old
    closing = asyncio.create_task(old.close())
    await cleaning.wait()
    assert old.refused
    assert bursts.join("k", "retry") is None
    fresh = bursts.open("k", "retry")
    release.set()
    assert await closing == ["first"]
    assert bursts.join("k", "later") is fresh


async def test_stopping_ends_every_wait_and_skips_later_ones() -> None:
    """A burst opened just after the stop does not wait either."""
    bursts: DmBursts[str, str] = DmBursts(str)
    turns = _Turns()
    with _stopped() as clock:
        waiting = asyncio.create_task(
            bursts.open("a", "one").answer(5.0, turns.react, turns.answer)
        )
        await clock.advance(0.05)
        bursts.stop()
        await clock.finish(waiting)
        await clock.finish(bursts.open("b", "two").answer(5.0, turns.react, turns.answer))
    assert turns.groups == [["one"], ["two"]], "both answered as they are"
    assert ("two", True) not in turns.marks, "a burst that never waits is never marked"


async def test_a_pick_answers_everything_held_at_once_marked_once() -> None:
    bursts: DmBursts[str, str] = DmBursts(str)
    turns = _Turns()
    pick: list[str] = []

    with _stopped() as clock:
        burst = bursts.open("k", "one")
        holding = asyncio.create_task(burst.hold(lambda: _found(pick), turns.react, 5.0))
        await clock.advance(0.05)
        assert bursts.join("k", "two") is burst, "sent while the pick is open: held"
        pick.append("agent")
        bursts.wake("k")
        assert await clock.finish(holding) == "agent", "woken at once"
        await clock.finish(burst.answer(5.0, turns.react, turns.answer))  # no wait after it
    assert turns.groups == [["one", "two"]], "one turn answers both"
    assert turns.marks == [("one", True), ("one", False)], "the first is marked once"


async def test_a_pick_made_elsewhere_is_found_by_the_recheck() -> None:
    pick: list[str] = []
    with _stopped() as clock:
        burst = DmBurst("one", str)
        holding = asyncio.create_task(burst.hold(lambda: _found(pick), _Turns().react, 5.0))
        await clock.advance(0.1)
        pick.append("agent")  # no wake: only the recheck can find it
        await clock.advance(dm_debounce.RECHECK_S)
        assert await clock.finish(holding) == "agent"


async def test_a_pick_not_made_in_time_or_cut_by_a_stop_holds_nothing() -> None:
    pick: list[str] = []
    with _stopped() as clock:
        burst = DmBurst("one", str)
        holding = asyncio.create_task(burst.hold(lambda: _found(pick), _Turns().react, 0.05))
        await clock.advance(0.06)
        assert await clock.finish(holding) is None
        assert burst.unanswered == ["one"] and not burst.stopped, "the caller says it expired"
        holding = asyncio.create_task(burst.hold(lambda: _found(pick), _Turns().react, 5.0))
        await clock.advance(0.05)
        burst.stop()
        assert await clock.finish(holding) is None
    assert burst.stopped


async def test_a_refused_pick_ends_the_hold_at_once() -> None:
    """The refusal speaks for the burst, so the caller posts no expiry."""
    bursts: DmBursts[str, str] = DmBursts(str)
    with _stopped() as clock:
        burst = bursts.open("k", "one")
        holding = asyncio.create_task(burst.hold(lambda: _found([]), _Turns().react, 5.0))
        await clock.advance(0.05)
        bursts.refuse(burst)
        assert await clock.finish(holding) is None
    assert burst.refused and not burst.stopped


async def _found(pick: list[str]) -> str | None:
    return pick[0] if pick else None


@pytest.mark.parametrize("holder_first", [False, True], ids=["click-first", "last-read-first"])
async def test_selected_click_wins_against_the_holder_deadline(holder_first: bool) -> None:
    expected = "scope-1"
    burst = DmBurst("held", str)
    marked, reading, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    available: str | None = None

    async def react(_item: str, on: bool) -> None:
        if on:
            marked.set()

    async def read() -> str | None:
        result = available
        if not reading.is_set():
            reading.set()
            await release.wait()
        return result

    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            if not holder_first:
                assert burst.begin_pick()
            holding = tasks.create_task(burst.hold(read, react, 10))
            await clock.finish(marked.wait())
            if holder_first:
                await clock.finish(reading.wait())
                assert burst.begin_pick()
            else:
                assert not reading.is_set()
            try:
                await clock.advance(10)
                assert not holding.done()
                available = "scope-1"
                assert burst.claim_pick(PickOutcome.SELECTED, clicked=True)
                burst.complete_pick()
            finally:
                release.set()
            assert await clock.finish(holding) == expected
