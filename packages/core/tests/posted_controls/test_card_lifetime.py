"""Approval cards: up to 24h, never past their turn, one reminder, plain endings (ROOT 2)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt, prompt_for_tool_call
from daimon.core.posted_controls import lifecycle
from daimon.core.posted_controls.confirmation import (
    ENDED_UNANSWERED_FOOTER,
    NOT_READY_MESSAGE,
    build_confirmation_card,
)
from daimon.core.posted_controls.lifecycle import (
    STILL_WAITING_MESSAGE,
    PostedConfirmations,
    wait_local_confirmation,
)
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import CARD_TURN_MARGIN, card_timeout, interactive_decider
from daimon.core.turn.ceiling import TURN_CEILING_S, current_turn_deadline
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from pydantic import ValidationError

NOW = datetime(2026, 10, 23, 13, tzinfo=UTC)
CALL = ToolCall(
    tool_use_id="tu_1", server_name="linear", tool_name="create_issue", input={"title": "Bug"}
)


def test_a_card_may_wait_up_to_a_day_and_no_longer():
    assert ToolSafetyPolicy(confirmation_timeout_s=86_400).confirmation_timeout_s == 86_400
    with pytest.raises(ValidationError):
        ToolSafetyPolicy(confirmation_timeout_s=86_401)


def test_a_card_never_promises_a_time_past_its_turn():
    day = ToolSafetyPolicy(confirmation_timeout_s=86_400)
    # Outside a turn the policy alone decides.
    assert card_timeout(day, now=NOW) == timedelta(days=1)
    deadline = NOW + timedelta(seconds=TURN_CEILING_S)
    token = current_turn_deadline.set(deadline)
    try:
        assert card_timeout(day, now=NOW) == deadline - CARD_TURN_MARGIN - NOW
        # A short policy still wins inside a long turn.
        short = ToolSafetyPolicy(confirmation_timeout_s=60)
        assert card_timeout(short, now=NOW) == timedelta(seconds=60)
        # A turn already at its end gives no time, never a negative one.
        assert card_timeout(day, now=deadline + timedelta(minutes=1)) == timedelta(0)
    finally:
        current_turn_deadline.reset(token)


async def test_the_posted_card_shows_the_turns_end_not_the_policys_day():
    seen: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        seen.append(prompt)
        return "denied"

    decide = interactive_decider(
        ToolSafetyPolicy(enabled=True, confirmation_timeout_s=86_400),
        requester_platform_user_id="U1",
        confirm=confirm,
        now=lambda: NOW,
    )
    deadline = NOW + timedelta(minutes=40)
    token = current_turn_deadline.set(deadline)
    try:
        result = await decide(CALL)
    finally:
        current_turn_deadline.reset(token)
    assert not result.allow
    (prompt,) = seen
    assert prompt.expires_at == deadline - CARD_TURN_MARGIN


def _prompt(seconds: float) -> ConfirmationPrompt:
    now = datetime.now(UTC)
    return prompt_for_tool_call(
        CALL, requester_platform_user_id="U1", now=now, timeout=timedelta(seconds=seconds)
    )


class _Card:
    def __init__(self, prompt: ConfirmationPrompt) -> None:
        self.prompt = prompt


async def test_a_card_still_open_pings_its_requester_once(monkeypatch):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.05)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)
    reminded: list[str] = []
    retired: list[str] = []

    async def remind() -> None:
        reminded.append(STILL_WAITING_MESSAGE)

    async def retire(_card: _Card, state: str) -> None:
        retired.append(state)

    controls = PostedConfirmations[_Card]()
    prompt = _prompt(0.3)
    answer = await controls.confirm(
        prompt,
        post=lambda token: asyncio.sleep(0, _Card(prompt)),
        retire=retire,
        remind=remind,
    )
    assert answer == "expired" and retired == ["expired"]
    assert reminded == ["This is still waiting for your click."]


async def _retire(_card: _Card, _state: str) -> None:
    return None


@pytest.mark.parametrize("ending", ["answered", "expired", "cancelled"])
@pytest.mark.parametrize("wait", ["token", "local"])
async def test_a_reminder_is_deleted_once_its_card_has_ended(monkeypatch, wait, ending):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.02)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.02)
    prompt = _prompt(0.3 if ending == "expired" else 30)
    reminded, deleted, tokens = asyncio.Event(), [], []

    async def remind():
        reminded.set()
        return lambda: asyncio.sleep(0, deleted.append("reminder"))

    async def post(token: str) -> _Card:
        tokens.append(token)
        return _Card(prompt)

    async def retired(_state: str) -> None:
        return None

    controls = PostedConfirmations[_Card]()
    future = asyncio.get_running_loop().create_future()
    if wait == "token":
        asking = controls.confirm(prompt, post=post, retire=_retire, remind=remind)
    else:
        asking = wait_local_confirmation(
            prompt, future, stop=lambda: None, retire=retired, remind=remind
        )
    waiting = asyncio.create_task(asking)
    async with hang_limit("the reminder and the end of its card"):
        await reminded.wait()
        assert deleted == [], "it stays while the card still waits"
        if ending == "answered" and wait == "token":
            assert controls.claim(tokens[0], "U1", "denied") is None
        elif ending == "answered":
            future.set_result("denied")
        elif ending == "cancelled":
            waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
        await lifecycle.drain_card_edits(5)
    assert deleted == ["reminder"]


async def test_a_reminder_that_cannot_be_deleted_changes_nothing(monkeypatch):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.02)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.02)

    async def remind():
        return AsyncMock(side_effect=ConnectionError("the platform refused"))

    prompt = _prompt(0.2)
    controls = PostedConfirmations[_Card]()
    answer = await controls.confirm(
        prompt, post=lambda _: asyncio.sleep(0, _Card(prompt)), retire=_retire, remind=remind
    )
    assert answer == "expired"
    assert await lifecycle.drain_card_edits(5) == 0


async def test_a_press_while_the_card_is_being_posted_waits_for_the_post_and_counts_once():
    """The platform shows a card before `post` returns; a press then is not "no longer
    waiting": it waits for the card, then answers like any press."""
    controls = PostedConfirmations[_Card]()
    prompt = _prompt(30)
    shown, release, tokens = asyncio.Event(), asyncio.Event(), []

    async def post(token: str) -> _Card:
        tokens.append(token)
        shown.set()
        await release.wait()
        return _Card(prompt)

    asking = asyncio.create_task(controls.confirm(prompt, post=post, retire=_retire))
    await asyncio.wait_for(shown.wait(), 1)
    (token,) = tokens
    press = asyncio.create_task(controls.card(token))
    await asyncio.sleep(0.02)
    assert not press.done(), "the press waits for the post"
    release.set()
    posted = await asyncio.wait_for(press, 1)
    assert posted is not None
    assert controls.claim(token, "U1", "denied") is None
    assert await asyncio.wait_for(asking, 1) == "denied"
    assert controls.claim(token, "U1", "approved") is not None, "a second press does not count"


async def test_a_press_on_a_card_whose_post_failed_is_no_longer_waiting():
    controls = PostedConfirmations[_Card]()
    shown, release, tokens = asyncio.Event(), asyncio.Event(), []

    async def post(token: str) -> _Card:
        tokens.append(token)
        shown.set()
        await release.wait()
        raise ConnectionError("the platform refused")

    asking = asyncio.create_task(controls.confirm(_prompt(30), post=post, retire=_retire))
    await asyncio.wait_for(shown.wait(), 1)
    press = asyncio.create_task(controls.card(tokens[0]))
    await asyncio.sleep(0.02)
    release.set()
    assert await asyncio.wait_for(press, 1) is None
    with pytest.raises(ConnectionError):
        await asking
    assert controls.pending._pending == {}, "no wait is left behind"  # pyright: ignore[reportPrivateUsage]


async def test_a_cancelled_post_leaves_no_wait_behind():
    controls = PostedConfirmations[_Card]()
    shown = asyncio.Event()

    async def post(_token: str) -> _Card:
        shown.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    asking = asyncio.create_task(controls.confirm(_prompt(30), post=post, retire=_retire))
    await asyncio.wait_for(shown.wait(), 1)
    asking.cancel()
    await asyncio.gather(asking, return_exceptions=True)
    assert controls.pending._pending == {}  # pyright: ignore[reportPrivateUsage]


async def test_a_press_that_outwaits_a_slow_post_is_told_to_press_again_and_the_card_stays():
    controls = PostedConfirmations[_Card](post_wait_s=0.05)
    prompt = _prompt(30)
    shown, release, tokens = asyncio.Event(), asyncio.Event(), []

    async def post(token: str) -> _Card:
        tokens.append(token)
        shown.set()
        await release.wait()
        return _Card(prompt)

    asking = asyncio.create_task(controls.confirm(prompt, post=post, retire=_retire))
    await asyncio.wait_for(shown.wait(), 1)
    (token,) = tokens
    assert await controls.card(token) is None
    assert controls.missing_message(token) == NOT_READY_MESSAGE
    release.set()
    posted = await controls.card(token)
    assert posted is not None, "the card is usable once it is posted"
    assert controls.claim(token, "U1", "approved") is None
    assert await asyncio.wait_for(asking, 1) == "approved"


async def test_a_press_whose_wait_ends_as_the_post_does_gets_the_card():
    controls = PostedConfirmations[_Card](post_wait_s=0)
    prompt, release, tokens = _prompt(30), asyncio.Event(), []

    async def post(token: str) -> _Card:
        tokens.append(token)
        await release.wait()
        return _Card(prompt)

    asking = asyncio.create_task(controls.confirm(prompt, post=post, retire=_retire))
    await asyncio.sleep(0)
    (token,) = tokens
    pressed = asyncio.create_task(controls.card(token))
    release.set()
    assert await asyncio.wait_for(pressed, 1) is not None
    assert controls.claim(token, "U1", "approved") is None
    assert await asyncio.wait_for(asking, 1) == "approved"


async def test_a_press_while_the_post_is_recorded_answers_and_a_cancel_there_retires_the_card():
    """`after_post` runs with the card registered, inside the block that retires it."""
    controls = PostedConfirmations[_Card]()
    prompt, retired = _prompt(30), []
    recording, tokens = asyncio.Event(), []

    async def post(token: str) -> _Card:
        tokens.append(token)
        return _Card(prompt)

    async def record(_card: _Card) -> None:
        recording.set()
        await asyncio.Event().wait()

    async def retire(_card: _Card, state: str) -> None:
        retired.append(state)

    asking = asyncio.create_task(
        controls.confirm(prompt, post=post, retire=retire, after_post=record)
    )
    await asyncio.wait_for(recording.wait(), 1)
    (token,) = tokens
    assert await controls.card(token) is not None, "the card can be pressed while recorded"
    asking.cancel()
    await asyncio.gather(asking, return_exceptions=True)
    assert retired == ["stopped"]
    assert controls.pending._pending == {}  # pyright: ignore[reportPrivateUsage]


async def test_a_record_that_fails_after_the_press_leaves_the_answer_standing():
    controls = PostedConfirmations[_Card]()
    prompt, retired, tokens = _prompt(30), [], []
    recording, fail = asyncio.Event(), asyncio.Event()

    async def post(token: str) -> _Card:
        tokens.append(token)
        return _Card(prompt)

    async def record(_card: _Card) -> None:
        recording.set()
        await fail.wait()
        raise RuntimeError("the record was not written")

    async def retire(_card: _Card, state: str) -> None:
        retired.append(state)

    asking = asyncio.create_task(
        controls.confirm(prompt, post=post, retire=retire, after_post=record)
    )
    await asyncio.wait_for(recording.wait(), 1)
    assert controls.claim(tokens[0], "U1", "approved") is None
    fail.set()
    assert await asyncio.wait_for(asking, 1) == "approved"
    assert retired == [], "an answered card is not stopped for its record"


async def test_a_cancel_while_waiting_to_remind_leaves_no_wait_behind(monkeypatch):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 30)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 1)
    controls = PostedConfirmations[_Card]()
    prompt = _prompt(300)

    async def post(_token: str) -> _Card:
        return _Card(prompt)

    async def remind() -> None:
        return None

    asking = asyncio.create_task(controls.confirm(prompt, post=post, retire=_retire, remind=remind))
    await asyncio.sleep(0.02)
    asking.cancel()
    await asyncio.gather(asking, return_exceptions=True)
    assert controls.pending._pending == {}  # pyright: ignore[reportPrivateUsage]


async def test_a_press_on_an_unknown_card_is_answered_at_once():
    assert await asyncio.wait_for(PostedConfirmations[_Card]().card("nope"), 0.5) is None


@pytest.mark.parametrize("case", ["answered_first", "short_card", "no_hook"])
async def test_no_reminder_when_answered_short_or_unsupported(monkeypatch, case):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.1)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)
    reminded: list[int] = []

    async def remind() -> None:
        reminded.append(1)

    async def retire(_state: str) -> None:
        return None

    future: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    if case == "answered_first":
        asyncio.get_running_loop().call_later(0.02, future.set_result, "approved")
    answer = await wait_local_confirmation(
        _prompt(0.05 if case == "short_card" else 0.4),
        future,
        stop=lambda: None,
        retire=retire,
        remind=None if case == "no_hook" else remind,
    )
    assert answer == ("approved" if case == "answered_first" else "expired")
    assert reminded == []


async def test_a_failed_reminder_never_ends_the_wait(monkeypatch):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.02)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)

    async def remind() -> None:
        raise RuntimeError("thread gone")

    async def retire(_state: str) -> None:
        return None

    future: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    asyncio.get_running_loop().call_later(0.1, future.set_result, "approved")
    answer = await wait_local_confirmation(
        _prompt(0.5), future, stop=lambda: None, retire=retire, remind=remind
    )
    assert answer == "approved"


def test_an_expired_card_says_plainly_that_nobody_clicked():
    prompt = _prompt(60)
    expired = build_confirmation_card(prompt, state="expired")
    assert expired.footer == ENDED_UNANSWERED_FOOTER
    assert expired.footer == "This request ended before anyone clicked. Ask again to redo it."
    # A stopped card (a cancelled turn, or one retired after its Approve) claims nothing.
    assert build_confirmation_card(prompt, state="stopped").footer is None


async def test_no_reminder_with_less_than_a_minute_left(monkeypatch):
    """A ping nobody can act on in time is noise: at least REMIND_MIN_LEFT_S must remain."""
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.05)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 1.0)
    reminded: list[int] = []

    async def remind() -> None:
        reminded.append(1)

    async def retire(_state: str) -> None:
        return None

    future: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    answer = await wait_local_confirmation(
        _prompt(0.3), future, stop=lambda: None, retire=retire, remind=remind
    )
    assert answer == "expired" and reminded == []


async def test_a_hung_reminder_never_holds_the_card_past_its_expiry(monkeypatch):
    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.02)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)

    reminding = asyncio.Event()

    async def remind() -> None:
        reminding.set()
        await asyncio.Event().wait()  # a platform post that never returns

    async def retire(_state: str) -> None:
        return None

    future: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    with stopped_clock() as clock:
        waiting = asyncio.create_task(
            wait_local_confirmation(
                _prompt(60), future, stop=lambda: None, retire=retire, remind=remind
            )
        )
        await clock.advance(0.03)
        assert reminding.is_set()
        await clock.advance(60)  # cuts the hung reminder off
        await clock.advance(60)  # and then the card's own wait
        assert waiting.done(), "the hung reminder held the card past its expiry"
        assert waiting.result() == "expired"


async def test_with_no_time_left_in_the_turn_the_write_is_refused_without_a_card():
    from daimon.core.turn.approvals import NO_TIME_TO_ASK_MESSAGE

    posted: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        posted.append(prompt)
        return "approved"

    decide = interactive_decider(
        ToolSafetyPolicy(enabled=True, confirmation_timeout_s=86_400),
        requester_platform_user_id="U1",
        confirm=confirm,
        now=lambda: NOW,
    )
    token = current_turn_deadline.set(NOW + timedelta(seconds=8))  # 3 s of card time
    try:
        result = await decide(CALL)
    finally:
        current_turn_deadline.reset(token)
    assert not result.allow and result.deny_message == NO_TIME_TO_ASK_MESSAGE
    assert posted == []
