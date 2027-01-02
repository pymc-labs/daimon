"""Tests for DiscordTurnLifecycle — card state machine, debounce, clean replace.

Uses plain async recorder functions. No AsyncMock, no MagicMock,
no FakeMessage for lifecycle send/edit mocks. The edit callable receives the
message reference as its first positional argument.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import re
import time
import types
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, NoReturn
from unittest.mock import AsyncMock, MagicMock, patch

import daimon.adapters.discord.lifecycle as lifecycle_module
import daimon.core.turn.run as turn_runner
import discord
import httpx
import pytest
import structlog
from anthropic import BadRequestError, RateLimitError
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_span_model_usage import (
    BetaManagedAgentsSpanModelUsage,
)
from daimon.adapters.discord.context import build_delta_xml
from daimon.adapters.discord.embed import (
    ANSWER_CHUNK_LIMIT,
    is_working_content,
    without_summary_line,
)
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.request_guard import wanted_now
from daimon.adapters.discord.views import CancelView
from daimon.core.discord_card import component_text
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.pricing import MODEL_PRICING, cost_of, format_cost
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import tenant_ledger
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.tenant_balance import debit_amount
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.admission import Admission
from daimon.core.turn.notices import render_termination_notice
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
from daimon.core.turn.reducers import apply
from daimon.core.turn.state import McpServerFailure, TextBlock, ToolUseBlock, TurnState
from daimon.core.turn.status_lines import SUMMARY_GAP as GAP
from daimon.core.turn.termination import TerminationReason
from daimon.testing.factories import make_channel_budget, make_ledger_entry, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import deps_for
from discord.http import HTTPClient, Route
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_tool_use_block = partial(ToolUseBlock, kind="tool_use", type="agent.tool_use")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_SENTINEL_REF = object()  # opaque message reference


def _shown(kwargs: dict[str, Any]) -> str:
    """What a send or edit shows: a card's text, or a plain message's."""
    view = kwargs.get("view")
    if isinstance(view, discord.ui.LayoutView):
        return "\n".join(component_text(view.to_components()))
    return kwargs.get("content") or ""


def _is_card(kwargs: dict[str, Any]) -> bool:
    """Whether a send or edit writes a card: no text, no embeds, a card view."""
    return (
        isinstance(kwargs.get("view"), discord.ui.LayoutView)
        and not kwargs.get("content")
        and not kwargs.get("embeds")
    )


def _has_stop(kwargs: dict[str, Any]) -> bool:
    """Whether a write's card carries a button (the working card's Stop)."""
    view = kwargs.get("view")
    return isinstance(view, discord.ui.LayoutView) and any(
        isinstance(item, discord.ui.Button) for item in view.walk_children()
    )


def _card_files(kwargs: dict[str, Any]) -> list[str]:
    """The attachments a card shows, by its file items' URLs."""
    view = kwargs["view"]
    return [item.media.url for item in view.walk_children() if isinstance(item, discord.ui.File)]


def _card(kwargs: dict[str, Any]) -> types.SimpleNamespace:
    """A turn card write read back as the thread shows it.

    ``title`` is the bold first line (the headline or the error's title), ``footer`` the
    small summary line's words (None without one), ``description`` what lies between,
    after the asker's mention, ``status`` a working card's time and model beside Stop
    (None otherwise). A card's text is read from its view.
    """
    content = _shown(kwargs)
    body = without_summary_line(content)
    status = None
    if working := re.search(r"\n?(-# (?:\d+s|\d+m \d+s|\d+h \d+m)\n-# [^\n]+)\Z", body):
        status, body = working[1], body[: working.start()]
    footer = content[len(body) :].removeprefix("\n").removeprefix("-# ") or None
    lines = body.split("\n") if body else []
    if lines and re.fullmatch(r"<@\d+>", lines[0]):
        lines.pop(0)
    title = None
    if lines and (bold := re.fullmatch(r"\*\*(.+?)\*\*", lines[0])):
        title = bold[1]
        lines.pop(0)
    return types.SimpleNamespace(
        title=title, description="\n".join(lines), footer=footer, status=status, content=content
    )


class _VisibleMessage:
    """A posted message as the thread shows it: its content and embeds."""

    def __init__(self, message_id: int) -> None:
        self.id = message_id
        self.content: str | None = None
        self.embeds: list[discord.Embed] = []
        self.card = False

    def apply(self, kwargs: dict[str, Any]) -> None:
        if "content" in kwargs:
            self.content = kwargs["content"]
        if "view" in kwargs and isinstance(kwargs["view"], discord.ui.LayoutView):
            self.card = True  # a card shows its view's text
            self.content = _shown(kwargs)
        if "embeds" in kwargs:
            self.embeds = list(kwargs["embeds"] or [])
        if "embed" in kwargs:
            self.embeds = [kwargs["embed"]] if kwargs["embed"] is not None else []


class _VisibleThread:
    """A thread that keeps what each send, edit and delete leaves on screen."""

    def __init__(self) -> None:
        self.messages: dict[int, _VisibleMessage] = {}
        self._next_id = 1

    async def send(self, **kwargs: Any) -> _VisibleMessage:
        message = _VisibleMessage(self._next_id)
        self._next_id += 1
        message.apply(kwargs)
        self.messages[message.id] = message
        return message

    async def edit(self, ref: _VisibleMessage, **kwargs: Any) -> None:
        self.messages[ref.id].apply(kwargs)

    async def delete(self, ref: _VisibleMessage) -> None:
        del self.messages[ref.id]

    def summary_footers(self) -> list[tuple[int, str]]:
        """Each visible finished-turn summary, by the message carrying it."""
        return [
            (message.id, footer)
            for message in self.messages.values()
            if (footer := _card({"content": message.content}).footer) and GAP in footer
        ]


@pytest.mark.parametrize("replacement_source", ["missing", "transport"])
async def test_terminal_waits_for_missing_card_replacement_across_handover(
    replacement_source: str,
) -> None:
    """A replacement send cannot appear after the recovered answer."""
    send_started, release_send = asyncio.Event(), asyncio.Event()
    cards: dict[int, dict[str, Any]] = {}
    refs: list[Any] = []

    async def send(**kwargs: Any) -> Any:
        ref = MagicMock(spec=discord.Message)
        ref.id = 1000 + len(refs)
        refs.append(ref)
        if ref.id == 1001:
            send_started.set()
            await release_send.wait()
        cards[ref.id] = dict(kwargs)
        return ref

    async def edit(ref: Any, **kwargs: Any) -> Any:
        if replacement_source == "transport" and ref.id == 1000 and ref.id not in cards:
            return await send(**kwargs)
        if ref.id not in cards:
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="gone"),
                {"code": 10008, "message": "gone"},
            )
        cards[ref.id].update(kwargs)
        return ref

    async def delete(ref: Any) -> None:
        cards.pop(ref.id, None)

    old = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        delete=delete,
        agent_name="test",
        model_id="m",
        cancel_view=_stop_view(),
    )
    await old.post_initial()
    del cards[1000]
    old._last_flush = -100
    tick = asyncio.create_task(old.on_render(_running_tool_turn()))
    await asyncio.wait_for(send_started.wait(), 1)
    tick.cancel()
    await asyncio.gather(tick, return_exceptions=True)
    pending = set(old._progress_edits)
    finish = asyncio.create_task(old.on_terminal_failure(TurnState(), RuntimeError("retry")))
    await asyncio.sleep(0.02)
    assert not finish.done(), "the failure card must wait for the replacement send"
    release_send.set()
    await asyncio.wait_for(asyncio.gather(*pending), 1)
    await asyncio.wait_for(finish, 1)
    successor = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        delete=delete,
        agent_name="test",
        model_id="m",
        adopt_message_ref=old.release_message_ref(),
        adopt_pending_progress=old,
    )
    await successor.on_terminal_success(_make_success_state("Recovered answer"))
    assert len(cards) == 1, "the answer is up and the card is gone"
    card = next(iter(cards.values()))
    assert _answer(card) == "Recovered answer"
    assert card.get("view") is None


async def test_recovery_keeps_an_unconfirmed_first_card_post_attempt() -> None:
    send = AsyncMock(side_effect=TimeoutError)
    edit = AsyncMock()
    initial = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    with pytest.raises(TimeoutError):
        await initial.post_initial()
    assert initial.first_post_attempted and initial.card_message_id is None

    replacement = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test",
        model_id="m",
        adopt_message_ref=initial.release_message_ref(),
        adopt_pending_progress=initial,
    )
    assert replacement.first_post_attempted and replacement.card_message_id is None
    assert await replacement.discard_for_retry() is None
    send.assert_awaited_once()


@pytest.mark.parametrize("extra_render", [False, True])
@pytest.mark.parametrize(
    "ending",
    [
        "answer",
        "long_answer",
        "stopped",
        "failure",
        "external",
        "recovered",
        "restart",
        "restart_timeout",
    ],
)
async def test_late_progress_edits_cannot_overwrite_terminal_delivery(
    monkeypatch: pytest.MonkeyPatch, extra_render: bool, ending: str
) -> None:
    """A held progress request cannot delay delivery; a late result is repaired."""
    restarting = ending in {"restart", "restart_timeout"}
    if not restarting:
        monkeypatch.setattr(lifecycle_module, "_PROGRESS_SETTLE_S", 0.01)
    releases = [asyncio.Event(), asyncio.Event()]
    started = [asyncio.Event(), asyncio.Event()]
    current: dict[str, Any] = {}
    restart_written = asyncio.Event()
    progress_landed = asyncio.Event()
    repair_started = asyncio.Event()
    release_repair = asyncio.Event()
    sends: list[dict[str, Any]] = []
    progress_count = 0
    clock = [0.0]

    async def send(**kwargs: Any) -> object:
        sends.append(kwargs)
        if len(sends) == 1:
            current.update(kwargs)
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        nonlocal progress_count
        title = _card(kwargs).title or ""
        if title.startswith("Working"):
            if restarting:
                assert _has_stop(kwargs)
            index = progress_count
            progress_count += 1
            started[index].set()
            await releases[index].wait()
            progress_landed.set()
        is_restart = _shown(kwargs).startswith("### Daimon restarted before this request finished.")
        if is_restart and restart_written.is_set():
            repair_started.set()
            await release_repair.wait()
        current.update(kwargs)
        if is_restart:
            restart_written.set()

    lc = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test",
        model_id="m",
        clock=lambda: clock[0],
        cancel_view=_stop_view() if restarting else None,
    )
    await lc.post_initial()
    clock[0] = 30.0
    tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
    await asyncio.wait_for(started[0].wait(), 1)
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    if extra_render:
        # A second render queues behind the first edit.
        tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
        await asyncio.sleep(0)
        assert progress_count == 1
        tick.cancel()
        with pytest.raises(asyncio.CancelledError):
            await tick
    pending = set(lc._progress_edits)
    lc.on_render_stopped()  # the driver does this before cancelling its loop
    text = "x" * 4000 if ending == "long_answer" else "Final answer"
    state = _make_success_state(text)
    if ending == "stopped":
        state = TurnState(termination=TerminationReason.INTERRUPTED)
    await lc.on_render(state)  # guarded final render must not start another edit
    assert progress_count == 1
    if ending in {"failure", "recovered"}:
        finish = asyncio.create_task(lc.on_terminal_failure(state, RuntimeError("failed")))
    elif ending == "external":
        finish = asyncio.create_task(lc.end_card("Outer turn failure"))
    elif restarting:
        from daimon.core.turn.errors import AdmissionDenied
        from daimon.core.turn.output import OutputAuthorization

        async def claim_released() -> None:
            raise AdmissionDenied(reason="invoker_not_allowed")

        lc.set_output_authorization(OutputAuthorization(claim_released))
        lc.close_after_restart()
        budget = 0.02 if ending == "restart_timeout" else 0.5
        finish = asyncio.create_task(lifecycle_module.drain_retained_card_tasks(budget))
    else:
        finish = asyncio.create_task(lc.on_terminal_success(state))
    try:
        if restarting:
            await asyncio.wait_for(restart_written.wait(), 1)
        else:
            await asyncio.wait_for(finish, 1)
        delivered = dict(current)
        assert _is_card(delivered), "the card stays a card"
        assert not _has_stop(delivered), "a finished card has no Stop"
        assert not releases[0].is_set(), "terminal delivery must precede held progress"
        if ending == "restart":
            done, _ = await asyncio.wait({finish}, timeout=0.01)
            assert not done, "the drain must keep the client open for the held progress write"
            releases[0].set()
            await asyncio.wait_for(repair_started.wait(), 1)
            assert progress_landed.is_set()
            assert _has_stop(current), "late progress restored the working card"
            done, _ = await asyncio.wait({finish}, timeout=0.01)
            assert not done, "the same drain must wait for repair"
            release_repair.set()
            assert await asyncio.wait_for(finish, 1) == 0
            assert _shown(current) == _shown(delivered)
            assert not _has_stop(current)
        elif ending == "restart_timeout":
            assert await asyncio.wait_for(finish, 1) == 1
            assert not progress_landed.is_set()
    finally:
        releases[0].set()
        release_repair.set()
        await asyncio.wait_for(asyncio.gather(*pending), 1)
        await asyncio.wait_for(finish, 1)
    if ending == "recovered":
        successor = DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test",
            model_id="m",
            adopt_message_ref=lc.release_message_ref(),
            adopt_pending_progress=lc,
        )
        assert successor.message_ref is _SENTINEL_REF
    final_content = _shown(current)
    post_count = len(sends)
    if lc._terminal_reassert_task is not None:
        await asyncio.wait_for(lc._terminal_reassert_task, 1)
    if ending == "recovered":
        assert lc._terminal_reassert_task is None or lc._terminal_reassert_task.done()
        await successor.on_terminal_success(_make_success_state("Recovered answer"))
        assert _answer(sends[-1]) == "Recovered answer", "the answer is a message of its own"
        assert len(sends) == post_count + 1
        return
    if ending == "external":
        assert component_text(current["view"].to_components()) == ["Outer turn failure"], (
            "an outer failure ends the card on the error card"
        )
    elif restarting:
        assert (
            _shown(current)
            == _shown(delivered)
            == (
                "### Daimon restarted before this request finished.\n"
                "Check what was done before you ask again."
            )
        )
    else:
        assert not _has_stop(current)
    assert _is_card(current), "the card never carries an embed or text"
    assert _shown(current) == final_content
    assert len(sends) == post_count
    assert not lc._progress_edits


@pytest.mark.parametrize("missing", [False, True])
async def test_progress_settled_before_terminal_or_missing_needs_no_repair(
    missing: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle_module, "_PROGRESS_SETTLE_S", 0.01)
    started, release = asyncio.Event(), asyncio.Event()
    edit_count = 0

    async def send(**kwargs: Any) -> object:
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        nonlocal edit_count
        edit_count += 1
        if edit_count == 1:
            started.set()
            await release.wait()
            if missing:
                raise discord.NotFound(
                    types.SimpleNamespace(status=404, reason="Not Found"),
                    {"code": 10008, "message": "Unknown Message"},
                )

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    await lc.post_initial()
    lc._last_flush = time.monotonic() - 11
    tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
    await asyncio.wait_for(started.wait(), 1)
    pending = set(lc._progress_edits)
    lc.on_render_stopped()
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    if not missing:
        # It finishes during the settle window, before any terminal edit.
        release.set()
        await asyncio.wait_for(asyncio.gather(*pending), 1)
    if missing:
        finish = asyncio.create_task(lc.on_terminal_success(_make_success_state("Answer")))
        await asyncio.wait_for(finish, 1)
        assert not release.is_set()
        release.set()
        await asyncio.wait_for(asyncio.gather(*pending), 1)
    else:
        await lc.on_terminal_success(_make_success_state("Answer"))
    assert lc._terminal_reassert_task is None
    assert edit_count == 2, "one progress edit and the finished card; the answer is a send"


@pytest.mark.parametrize("late", ["progress", "replacement"])
@pytest.mark.parametrize(
    ("ending", "is_failure"),
    [
        ("failure", True),
        ("pinged failure", True),
        ("markup", True),
        ("empty", True),
        ("done", False),
        ("stopped", False),
    ],
)
async def test_only_a_failure_asks_again_whenever_its_card_is_written_again(
    ending: str, is_failure: bool, late: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A progress write lands after the last render, which is then written again; the debit is
    written later still. Lost in between, a failure is not written; an answer or a stop is."""
    card, other, anew = (MagicMock(spec=discord.Message) for _ in range(3))
    card.id, other.id, anew.id = 1, 2, 3
    started, release = asyncio.Event(), asyncio.Event()
    may, wanted = [True], list[bool]()
    pinged = ending == "pinged failure"
    cards = iter((card, anew))

    async def send(**_: Any) -> Any:
        if started.is_set():  # the card that pings goes up anew
            wanted.append(wanted_now()())
        return next(cards)

    async def edit(_ref: Any, **_: Any) -> Any:
        if not started.is_set():
            started.set()
            await release.wait()
            return other if late == "replacement" else None
        wanted.append(wanted_now()())

    async def delete(ref: Any) -> None:
        if ref is not card:
            raise discord.ClientException("may not delete")

    lc = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        delete=delete if pinged else None,
        agent_name="test",
        model_id="m",
        requester_id=42 if pinged else None,
        in_dm=False,
        may_show_failure=lambda: may[0],
    )
    await lc.post_initial()
    lc._last_flush = time.monotonic() - 11
    tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
    async with hang_limit("the progress edit"):
        await started.wait()
    pending = set(lc._progress_edits)
    lc.on_render_stopped()
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    tool = _tool_use_block(id="tu_1", name="bash", input={}, status="complete")
    states = {
        "markup": TurnState(content=[TextBlock(kind="text", text="<tool_call>read()</tool_call>")]),
        "empty": TurnState(),
        "done": TurnState(content=[tool]),
        "stopped": TurnState(termination=TerminationReason.INTERRUPTED),
    }
    with monkeypatch.context() as patch_time:
        patch_time.setattr(lifecycle_module, "_PROGRESS_SETTLE_S", 0.01)
        if ending.endswith("failure"):
            await lc.on_terminal_failure(TurnState(), RuntimeError("boom"))
        else:
            await lc.on_terminal_success(states[ending])
    shown = len(wanted)
    assert shown and all(wanted)
    may[0] = False
    release.set()
    async with hang_limit("the late write"):
        await asyncio.gather(*pending)
    # The late progress write went to the card that was deleted; nothing is shown there again.
    rewritten = 0 if pinged and late == "progress" else 1
    assert len(wanted) == shown + rewritten, "the last render again"
    assert await lc._show_late_debit(0.5)
    assert wanted[shown:] == [not is_failure] * (rewritten + 1)


async def test_abandoned_render_does_not_leave_a_progress_task_waiting_for_terminal() -> None:
    release, started = asyncio.Event(), asyncio.Event()

    async def send(**kwargs: Any) -> object:
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        started.set()
        await release.wait()

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    await lc.post_initial()
    lc._last_flush = time.monotonic() - 11
    tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
    await asyncio.wait_for(started.wait(), 1)
    pending = set(lc._progress_edits)
    lc.on_render_stopped()
    tick.cancel()
    with pytest.raises(asyncio.CancelledError):
        await tick
    release.set()
    await asyncio.wait_for(asyncio.gather(*pending), 1)
    assert not lc._progress_edits
    assert lc._terminal_reassert_task is None


async def test_terminal_edit_has_an_application_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lifecycle_module, "_TERMINAL_EDIT_S", 0.01)
    started, release = asyncio.Event(), asyncio.Event()

    async def send(**kwargs: Any) -> object:
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        started.set()
        await release.wait()

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    await lc.post_initial()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(lc.end_card("Done"), 1)
    assert started.is_set()
    assert len(lc._card_writes.terminal_tasks) == 1
    release.set()
    await asyncio.wait_for(asyncio.gather(*lc._card_writes.terminal_tasks), 1)
    assert lc._card_writes.key(_SENTINEL_REF) in lc._card_writes.terminal_ready


@pytest.mark.parametrize("held_stage", ["edit", "replacement_send", "confirmation_lookup"])
async def test_ceiling_render_supersedes_retained_terminal_replacement(
    monkeypatch: pytest.MonkeyPatch, held_stage: str
) -> None:
    """A timed-out final edit cannot post a second card after the ceiling render."""
    monkeypatch.setattr(lifecycle_module, "_TERMINAL_EDIT_S", 0.01)
    release = asyncio.Event()
    first_edit = True
    next_id = 1000
    cards: dict[int, dict[str, Any]] = {}

    async def send(**kwargs: Any) -> Any:
        nonlocal next_id
        ref = MagicMock(spec=discord.Message)
        ref.id = next_id
        next_id += 1
        if held_stage == "replacement_send" and ref.id == 1001:
            await release.wait()
        cards[ref.id] = dict(kwargs)
        return ref

    async def edit(ref: Any, **kwargs: Any) -> Any:
        nonlocal first_edit
        if first_edit:
            first_edit = False
            if held_stage == "edit":
                await release.wait()
        if ref.id not in cards:
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="gone"),
                {"code": 10008, "message": "gone"},
            )
        cards[ref.id].update(kwargs)
        return ref

    async def delete(ref: Any) -> None:
        cards.pop(ref.id, None)

    lc = DiscordTurnLifecycle(send=send, edit=edit, delete=delete, agent_name="test", model_id="m")
    await lc.post_initial()
    del cards[1000]

    async def fake_driver(**kwargs: Any) -> TurnState:
        error = TurnError(kind="upstream", message="original failure")
        state = TurnState(error=error)
        await kwargs["lifecycle"].on_terminal_failure(state, error)
        return state

    async def unused_reseed() -> NoReturn:
        raise AssertionError("unexpected recovery")

    def unused_recovery(*args: Any) -> NoReturn:
        raise AssertionError("unexpected recovery")

    async def unused_record(event: Any) -> None:
        raise AssertionError("unexpected usage recording")

    account_id = uuid.uuid4()
    prepared = PreparedTurn(
        admission=Admission(
            account_id=account_id,
            agent=ma_agent(system=""),
            environment=ma_environment(),
            config=ResolvedConfig(agent_name="test", environment_name="test"),
        ),
        ma_session_id="fake-session",
        mapping_id=None,
        watermark=None,
        reused=False,
        session_account_id=account_id,
        continuity=ContinuityOutcome(),
        _record=unused_record,
    )
    deps = replace(
        deps_for(None, None),
        tool_safety=OPEN_TOOL_SAFETY,
        public_url="https://example.test",
        backend=None,
    )

    async def no_confirmed_tools(
        _deps: object, _tenant: uuid.UUID, _agent: str | None = None
    ) -> frozenset[str]:
        if held_stage == "confirmation_lookup":
            await release.wait()
        return frozenset()

    monkeypatch.setattr(turn_runner, "confirmed_tools_for_tenant", no_confirmed_tools)
    monkeypatch.setattr(turn_runner, "run_turn", fake_driver)
    monkeypatch.setattr(turn_runner, "chat_tool_confirmation", lambda *args, **kwargs: None)
    monkeypatch.setattr(turn_runner, "trusted_servers_for", lambda *args: ())
    monkeypatch.setattr(turn_runner, "context_prompt", lambda *args, **kwargs: "")
    monkeypatch.setattr(turn_runner, "decide_before_send", lambda *args, **kwargs: None)
    reconciled: list[str] = []

    async def fake_settle(_anthropic: Any, _sessionmaker: Any, session_id: str, **_: Any) -> None:
        reconciled.append(session_id)

    monkeypatch.setattr(turn_runner, "settle_session", fake_settle)

    class HeldLease:
        """The slot lease, held: this test is about the cards, not the persisted binding."""

        lease_acquired = True

        def activate(self) -> contextlib.AbstractContextManager[None]:
            return contextlib.nullcontext()

    async def held_lease(*args: Any, **kwargs: Any) -> HeldLease:
        return HeldLease()

    monkeypatch.setattr(turn_runner, "prepared_persistence", held_lease)
    result = await turn_runner.run_prepared_turn_impl(
        deps,
        prepared,
        tenant_id=uuid.uuid4(),
        platform="discord",
        thread_id="20",
        external_user_id="1",
        user_message="test",
        lifecycle=lc,
        cancel=asyncio.Event(),
        reseed_user_message=unused_reseed,
        recovery_lifecycle=unused_recovery,
        deadline=datetime.now(UTC) + timedelta(seconds=1),
    )
    assert result.state.error is not None and result.state.error.kind == "ceiling"
    # Before the turn holds the session's lease, its usage is another turn's to settle.
    expected = [] if held_stage == "confirmation_lookup" else ["fake-session"]
    assert reconciled == expected
    assert len(cards) == 1
    release.set()
    await asyncio.wait_for(asyncio.gather(*lc._card_writes.terminal_tasks), 1)
    assert len(cards) == 1
    assert lc.message_ref is lc._card_message_ref
    assert lc.message_ref is not None and lc.message_ref.id in cards


async def test_terminal_deadline_does_not_close_discord_global_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle_module, "_TERMINAL_EDIT_S", 0.01)
    client = HTTPClient(asyncio.get_running_loop())
    client._global_over = asyncio.Event()
    client._global_over.set()

    class Response:
        def __init__(self, status: int) -> None:
            self.status = status
            self.reason = "rate limited" if status == 429 else "OK"
            self.headers = {"content-type": "application/json", "Via": "fake-discord"}

        async def __aenter__(self) -> Response:
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def text(self, **kwargs: Any) -> str:
            return json.dumps({"global": True, "retry_after": 0.05}) if self.status == 429 else "{}"

    class Session:
        requests = 0

        def request(self, *args: Any, **kwargs: Any) -> Response:
            self.requests += 1
            return Response(429 if self.requests == 1 else 200)

    session = Session()
    client._HTTPClient__session = session

    async def send(**kwargs: Any) -> object:
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        await client.request(
            Route(
                "PATCH", "/channels/{channel_id}/messages/{message_id}", channel_id=20, message_id=1
            ),
            json={"content": "Done"},
        )

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    await lc.post_initial()
    with pytest.raises(TimeoutError):
        await lc.end_card("Done")
    assert not client._global_over.is_set()
    await asyncio.wait_for(asyncio.gather(*lc._card_writes.terminal_tasks), 1)
    assert client._global_over.is_set()
    await asyncio.wait_for(client.request(Route("GET", "/channels/{channel_id}", channel_id=99)), 1)
    assert session.requests == 3


@pytest.mark.parametrize("progress_first", [False, True])
async def test_uncertain_terminal_repairs_late_progress(
    monkeypatch: pytest.MonkeyPatch, progress_first: bool
) -> None:
    monkeypatch.setattr(lifecycle_module, "_TERMINAL_EDIT_S", 0.01)
    monkeypatch.setattr(lifecycle_module, "_PROGRESS_SETTLE_S", 0.01)
    progress_started, release_progress = asyncio.Event(), asyncio.Event()
    terminal_applied, release_terminal = asyncio.Event(), asyncio.Event()
    current: dict[str, Any] = {}
    sends = 0
    terminal_edits = 0

    async def send(**kwargs: Any) -> object:
        nonlocal sends
        sends += 1
        current.update(kwargs)
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        nonlocal terminal_edits
        if (_card(kwargs).title or "").startswith("Working"):
            progress_started.set()
            await release_progress.wait()
            current.update(kwargs)
            return
        terminal_edits += 1
        current.update(kwargs)  # HTTP 200 has applied the terminal card.
        if terminal_edits == 1:
            terminal_applied.set()
            await release_terminal.wait()  # discord.py can hold its lock after 200.

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
    await lc.post_initial()
    lc._last_flush = time.monotonic() - 11
    tick = asyncio.create_task(lc.on_render(_running_tool_turn()))
    await asyncio.wait_for(progress_started.wait(), 1)
    pending = set(lc._progress_edits)
    lc.on_render_stopped()
    tick.cancel()
    await asyncio.gather(tick, return_exceptions=True)
    with pytest.raises(TimeoutError):
        await lc.end_card("Done")
    await terminal_applied.wait()
    if progress_first:
        release_progress.set()
        await asyncio.wait_for(asyncio.gather(*pending), 1)
    release_terminal.set()
    await asyncio.wait_for(asyncio.gather(*lc._card_writes.terminal_tasks), 1)
    if not progress_first:
        release_progress.set()
        await asyncio.wait_for(asyncio.gather(*pending), 1)
    if lc._terminal_reassert_task is not None:
        await asyncio.wait_for(lc._terminal_reassert_task, 1)
    assert component_text(current["view"].to_components()) == ["Done"], (
        "the terminal card is the notice"
    )
    assert current["content"] is None and current["embeds"] == []
    assert terminal_edits == 2
    assert sends == 1


def _stop_view() -> CancelView:
    """The working card's Stop view, as the bot builds it."""
    return CancelView(allowed_user_id=123, cancel=asyncio.Event())


def _make_lifecycle(
    agent_name: str = "test-agent",
    cancel_view: CancelView | None = None,
    model_id: str = "claude-sonnet-4-6",
    notify_on_completion: bool = False,
    render_tables: bool = False,
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    tenant_id: uuid.UUID | None = None,
    budget_channel_id: str | None = None,
    in_dm: bool | None = None,
    clock: Callable[[], float] = time.monotonic,
    requester_is_admin: bool = True,
    answer_message_cap: int = 5,
) -> tuple[DiscordTurnLifecycle, list[dict[str, Any]], list[tuple[Any, dict[str, Any]]]]:
    """Create lifecycle with recorder callables.

    Returns (lifecycle, sends, edits) where:
    - sends: list of kwargs dicts passed to send
    - edits: list of (ref, kwargs) tuples passed to edit
    """
    sends: list[dict[str, Any]] = []
    edits: list[tuple[Any, dict[str, Any]]] = []

    async def fake_send(**kwargs: Any) -> object:
        sends.append(kwargs)
        return _SENTINEL_REF

    async def fake_edit(ref: Any, **kwargs: Any) -> None:
        edits.append((ref, kwargs))

    lc = DiscordTurnLifecycle(
        send=fake_send,
        notify_on_completion=notify_on_completion,
        requester_id=123,
        requester_is_admin=requester_is_admin,
        render_tables=render_tables,
        answer_message_cap=answer_message_cap,
        edit=fake_edit,
        agent_name=agent_name,
        model_id=model_id,
        cancel_view=cancel_view,
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        budget_channel_id=budget_channel_id,
        in_dm=in_dm,
        clock=clock,
    )
    return lc, sends, edits


def _thinking_event() -> Any:
    """MA session SSE event: agent.thinking."""
    return types.SimpleNamespace(type="agent.thinking")


def _running_tool_turn(name: str = "bash") -> TurnState:
    """Turn state with one tool call still waiting on its result."""
    call = ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name=name, input={})
    return TurnState(content=[call])


def _message_event(text: str = "I'll look that up") -> Any:
    """MA session SSE event: agent.message with content blocks."""
    content = [types.SimpleNamespace(text=text)]
    return types.SimpleNamespace(type="agent.message", content=content)


def _make_success_state(text: str = "Hello response") -> TurnState:
    return TurnState(content=[TextBlock(kind="text", text=text)])


def _notice(kwargs: dict[str, Any]) -> str:
    """The words of a notice card that replaced the turn card."""
    assert kwargs["content"] is None and kwargs["embeds"] == [], "a card holds no text or embed"
    return "\n".join(component_text(kwargs["view"].to_components()))


def _posted(sends: list[dict[str, Any]]) -> list[str]:
    """The text of each message sent as part of the answer: no turn card among them."""
    return [
        kwargs["content"]
        for kwargs in sends
        if kwargs.get("content")
        and not is_working_content(kwargs["content"])
        and _answer(kwargs) not in ("", "Done.")  # the finished card: summary alone, or Done.
    ]


def _answer(kwargs: dict[str, Any]) -> str:
    """An answer message's text without its summary line."""
    return without_summary_line(kwargs.get("content") or "")


def _all_cards(sends: list[Any], edits: list[Any]) -> list[types.SimpleNamespace]:
    return [_card(kwargs) for kwargs in [*sends, *[kw for _, kw in edits]]]


def _assert_stopped_card(edit_kwargs: dict[str, Any]) -> None:
    """The last card write is the Stopped card with its next step, and no reply text."""
    content = _shown(edit_kwargs)
    assert content.startswith(("**Stopped.**", "<@123>\n**Stopped.**")), "the card is it"
    card = _card(edit_kwargs)
    assert card.title == "Stopped."
    assert card.description.startswith("Send a message to start again.\n\n-# Stopped after ")
    assert _is_card(edit_kwargs), "a card, with no embed and no stripe"
    assert not _has_stop(edit_kwargs), "the Stop button is gone"


async def test_a_reply_tagging_many_people_pings_only_the_asker() -> None:
    """Deliberate difference from Slack, which caps a reply's pings at the people limit:
    a Discord reply may name anyone but its sends allow only the asker to be notified,
    so no cap is needed here."""
    lc, sends, edits = _make_lifecycle(notify_on_completion=True)
    await lc.post_initial()
    crowd = " ".join(f"<@{900 + n}>" for n in range(8))

    await lc.on_terminal_success(_make_success_state(f"Looping in {crowd}"))

    carrying = [
        kw for kw in [*sends, *[e[1] for e in edits]] if "<@900>" in str(kw.get("content", ""))
    ]
    assert carrying, "the reply with the tags was posted"
    for kwargs in carrying:
        allowed = kwargs["allowed_mentions"]
        assert not allowed.everyone and not allowed.roles, "no group pings"
        assert [u.id for u in allowed.users or []] in ([], [123]), "only the asker can be pinged"


async def test_interrupted_tool_turn_without_text_shows_cancelled() -> None:
    lc, sends, edits = _make_lifecycle(notify_on_completion=True)
    await lc.post_initial()
    content = [
        ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={})
    ]

    await lc.on_terminal_success(
        TurnState(content=content, termination=TerminationReason.INTERRUPTED)
    )

    _assert_stopped_card(edits[-1][1])
    rendered = "\n".join(str(kwargs.get("content", "")) for kwargs in sends)
    assert "<@123>" not in rendered, "cancellation must not send a completion ping"
    assert not lc.was_answered


async def test_interrupted_turn_keeps_partial_answer_and_shows_stopped_on_the_red_card() -> None:
    lc, sends, edits = _make_lifecycle(notify_on_completion=True)
    await lc.post_initial()
    partial_text = "Partial analysis before cancellation."
    content = [
        ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}),
        TextBlock(kind="text", text=partial_text),
    ]

    await lc.on_terminal_success(
        TurnState(content=content, termination=TerminationReason.INTERRUPTED)
    )

    answers = [
        str(kwargs["content"])
        for kwargs in [*sends, *[kw for _, kw in edits]]
        if kwargs.get("content")
    ]
    assert answers, "the partial answer is posted"
    reply = next(text for text in answers if text.startswith(partial_text))
    assert reply.startswith(f"{partial_text}\n\n**Stopped.**\n"), (
        "the partial text is untouched, and the stop's lines follow it"
    )
    stopped = [card for card in _all_cards(sends, edits) if card.title == "Stopped."]
    assert stopped, "the turn's card says it stopped"
    assert "Send a message to start again." in stopped[-1].description
    assert not lc.was_answered


@pytest.mark.parametrize("status", [400, 429])
async def test_spend_limit_posts_notice_and_error_log(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant_id = uuid.uuid4()
    alerts: list[str] = []
    monkeypatch.setattr(
        lifecycle_module, "alert_ops", lambda url, *, key, message: alerts.append(key)
    )
    lc, _, edits = _make_lifecycle(tenant_id=tenant_id)
    await lc.post_initial()
    body = (
        {"type": "rate_limit_error", "details": {"error_code": "enforced_spend_limit_reached"}}
        if status == 429
        else {
            "type": "invalid_request_error",
            "message": "You have reached your specified API usage limits",
        }
    )
    response = httpx.Response(
        status,
        json={"type": "error", "error": body},
        request=httpx.Request("GET", "https://api.anthropic.com/v1/models"),
    )
    error = (
        RateLimitError("limit", response=response, body=body)
        if status == 429
        else BadRequestError("limit", response=response, body=body)
    )
    turn_error = TurnError(kind="upstream", cause=error)
    with structlog.testing.capture_logs() as logs:
        await lc.on_terminal_failure(TurnState(error=turn_error), turn_error)
    assert alerts == [f"spend_limit:{'org_cap' if status == 429 else 'user_limit'}"]
    card = _card(edits[-1][1])
    assert card.title == "Daimon has reached its usage limit."
    assert card.description.startswith("Ask the team running it to check the limit.")
    assert str(tenant_id) not in card.content, "no tenant id in chat"
    assert {
        "event": "anthropic.spend_limit_reached",
        "log_level": "error",
        "tenant_id": str(tenant_id),
        "limit": "org_cap" if status == 429 else "user_limit",
    } in logs


# ---------------------------------------------------------------------------
# D-11: on_sse_event is a cheap local tap; on_render is the delivery path
# ---------------------------------------------------------------------------


class TestFirstEventSendsCard:
    async def test_on_sse_event_alone_produces_no_io(self) -> None:
        """on_sse_event is a cheap local tap (D-11): folding an SSE event into
        card state performs no network I/O by itself. The card post is
        delivered by the render tick, not the event."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())

        assert sends == [], "on_sse_event alone must not send"
        assert edits == [], "on_sse_event alone must not edit"

    async def test_on_render_posts_card_folded_by_sse_event(self) -> None:
        """on_render delivers the card state on_sse_event folded."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        assert len(sends) == 1, "render tick should post the card"
        assert _card(sends[0]).title == "Working on it…", "the card is message text"
        assert "embeds" not in sends[0] and "embed" not in sends[0], "no embed, no stripe"
        assert not sends[0]["allowed_mentions"].users, "a quoted draft pings nobody"

    async def test_render_tick_within_debounce_does_not_edit(self) -> None:
        """A render tick within the 10s debounce window after the first post
        does not trigger a repeat edit."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())  # first post
        await lc.on_render(_running_tool_turn("read"))  # same debounce window

        assert len(sends) == 1, "only one send — no additional posts"
        assert len(edits) == 0, "no edits within debounce window"


class TestPostInitial:
    async def test_post_initial_sends_thinking_card_immediately(self) -> None:
        """post_initial posts the thinking card without waiting for SSE events,
        giving instant feedback while session setup (a potentially minutes-long
        sessions.create) runs."""
        lc, sends, edits = _make_lifecycle()

        await lc.post_initial()

        assert len(sends) == 1, "post_initial should post the card immediately"
        assert _card(sends[0]).title == "Working on it…", (
            "initial card should lead with the Thinking headline"
        )
        assert len(edits) == 0, "no edits before any SSE event"

    async def test_render_after_sse_event_edits_instead_of_resending(self) -> None:
        """The initial card message is adopted as the lifecycle's message ref —
        the render tick edits it in place rather than posting a second card."""
        lc, sends, edits = _make_lifecycle()

        await lc.post_initial()
        # Simulate debounce elapsed by backdating last flush
        lc._last_flush = time.monotonic() - 11.0  # pyright: ignore[reportPrivateUsage]  # backdating debounce is the established idiom in TestDebounce
        await lc.on_render(_running_tool_turn())

        assert len(sends) == 1, "initial card should be adopted, not re-posted"
        assert len(edits) == 1, "render tick should edit the initial card in place"
        assert edits[0][0] is _SENTINEL_REF, "edit should target the initial card's message ref"
        assert edits[0][1]["embeds"] == [], "a card posted as an embed loses it"


# ---------------------------------------------------------------------------
# SPEC-R5: Debounce
# ---------------------------------------------------------------------------


class TestDebounce:
    async def test_render_after_debounce_window_triggers_edit(self) -> None:
        """A render tick after the 10s debounce window triggers an edit."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        # Simulate debounce elapsed by backdating last flush
        lc._last_flush = time.monotonic() - 11.0

        await lc.on_render(_running_tool_turn())

        assert len(edits) == 1, "edit should fire after debounce elapsed"
        assert edits[0][0] is _SENTINEL_REF, "edit should use stored message ref"

    async def test_unchanged_render_after_debounce_moves_the_elapsed_timer(self) -> None:
        """During a long tool call the driver re-renders the unchanged state;
        once the debounce has passed, that edit carries a later elapsed time."""
        now = [100.0]
        lc, sends, edits = _make_lifecycle(clock=lambda: now[0])
        running = _running_tool_turn("bash")

        await lc.on_render(running)
        now[0] += 12.0
        await lc.on_render(running)
        now[0] += 12.0
        await lc.on_render(running)

        assert len(sends) == 1
        statuses = [_card(e[1]).status or "" for e in edits]
        assert [text.split("\n")[0] for text in statuses] == ["-# 12s", "-# 24s"]

    async def test_terminal_flushes_immediately_with_no_render_tick(self) -> None:
        """Terminal success bypasses on_render and the debounce entirely --
        _flush_terminal is called directly by the terminal hook."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        # No on_render call anywhere in this test -- terminal should still flush.
        state = _make_success_state("done")
        await lc.on_terminal_success(state)

        # message_ref is unset (on_sse_event alone performs no I/O), so no card
        # is up: none is posted just to be deleted, and the answer is the one post.
        assert len(sends) == 1 and _answer(sends[0]) == "done", "the answer posts at once"
        assert edits == [], "there is no card to edit"


# ---------------------------------------------------------------------------
# SPEC-R6: Clean replace on terminal success
# ---------------------------------------------------------------------------


class TestCleanReplace:
    async def test_terminal_success_posts_the_answer_under_the_finished_card(self) -> None:
        """The card can't become plain text again: it ends as "Done.", the answer goes under it."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = _make_success_state("Hello [response](/workspace/outputs/reply.txt)")
        await lc.on_terminal_success(state)

        card_edit = edits[-1]
        assert card_edit[0] is _SENTINEL_REF, "edit should use stored message ref"
        assert _is_card(card_edit[1]) and not _has_stop(card_edit[1])
        assert _shown(card_edit[1]) == "Done.", "the card shows no summary; the answer has it"
        answer = _card(sends[-1])
        assert answer.description == "Hello response"
        assert answer.footer is not None and answer.footer.startswith("test-agent")
        assert "view" not in sends[-1] and "embeds" not in sends[-1], "a plain message"

    async def test_long_response_splits_into_overflow(self) -> None:
        """Long response: first chunk replaces the card, overflow chunks are new sends."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())  # establishes message_ref before terminal
        initial_sends = len(sends)

        # 4000 chars will split into multiple chunks (limit is 1900)
        long_text = "x" * 4000
        state = TurnState(content=[TextBlock(kind="text", text=long_text)])
        await lc.on_terminal_success(state)

        # The clean replace edit must have a content kwarg
        replace_edit = edits[-1]
        assert replace_edit[1].get("embeds") == [], "clean replace: no embed"

        # Overflow chunks posted as new sends (beyond the initial card send)
        overflow_sends = len(sends) - initial_sends
        assert overflow_sends >= 1, "overflow chunks should be posted as new sends"

    async def test_long_answer_carries_the_summary_on_its_last_message(self) -> None:
        """The summary line closes the answer: it leaves the first chunk for the last."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        initial_sends = len(sends)

        state = TurnState(content=[TextBlock(kind="text", text="x" * 4000)])
        await lc.on_terminal_success(state)

        first = sends[initial_sends]
        assert first.get("content", "").startswith("x"), "the first chunk is a new message"
        assert _card(first).footer is None, "the first chunk drops the summary"
        overflow = sends[initial_sends + 1 :]
        assert len(overflow) >= 2, "4,000 characters overflow into at least two more messages"
        assert all(_card(send).footer is None for send in overflow[:-1]), "middle chunks stay bare"
        footer = _card(overflow[-1]).footer
        assert footer is not None and footer.startswith("test-agent"), (
            "the last chunk carries the summary"
        )
        assert all(len(kw["content"]) <= 2000 for kw in [first, *overflow]), "each fits"

    async def test_long_answer_takes_the_vote_emoji_on_its_last_message(self) -> None:
        sent = iter(range(1, 10))

        async def send(**kwargs: Any) -> object:
            return types.SimpleNamespace(id=next(sent))

        async def edit(ref: Any, **kwargs: Any) -> None:
            pass

        lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test-agent", model_id="m")
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="x" * 4000)]))

        assert lc.final_message_id == "2", "the answer starts on its own message under the card"
        assert lc.feedback_message_id == "4", "the vote emoji go on the last chunk"

    async def test_long_answer_keeps_card_watermark_and_records_overflow(self) -> None:
        """Keep the consumed-input boundary and filter delivered chunks separately."""
        sent = iter(range(1, 10))

        async def send(**kwargs: Any) -> object:
            return types.SimpleNamespace(id=next(sent))

        async def edit(ref: Any, **kwargs: Any) -> None:
            pass

        lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test-agent", model_id="m")
        await lc.post_initial()
        await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="x" * 4000)]))

        assert lc.final_message_id == "2", "active-turn bookkeeping points at the answer"
        assert lc.card_message_id == "1", "the card intent retires by the card's own id"
        assert lc.watermark_message_id == "1", "unread human replies may precede the answer"
        assert lc.delivered_answer_chunk_ids == ("2", "3", "4"), "every chunk, the first too"

    async def test_single_chunk_watermark_stays_on_the_card(self) -> None:
        async def send(**kwargs: Any) -> object:
            return types.SimpleNamespace(id=1)

        async def edit(ref: Any, **kwargs: Any) -> None:
            pass

        lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test-agent", model_id="m")
        await lc.post_initial()
        await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="done")]))

        assert lc.final_message_id == lc.watermark_message_id == "1"

    async def test_human_correction_between_card_and_overflow_survives_next_delta(self) -> None:
        """Card 1, human 2, answer chunks 3/4/5, next trigger 6."""
        history: list[discord.Message] = []

        def message(msg_id: int, content: str, *, is_bot: bool) -> discord.Message:
            msg = MagicMock(spec=discord.Message)
            msg.id = msg_id
            msg.content = content
            msg.author = types.SimpleNamespace(
                display_name="bot" if is_bot else "person", id=7 if is_bot else 8, bot=is_bot
            )
            msg.created_at = datetime(2026, 10, 11, tzinfo=UTC)
            msg.attachments = []
            return msg

        async def send(**kwargs: Any) -> discord.Message:
            if len(history) == 1:
                history.append(message(2, "CRITICAL_HUMAN_CORRECTION", is_bot=False))
            msg = message(len(history) + 1, kwargs.get("content", ""), is_bot=True)
            history.append(msg)
            return msg

        async def edit(ref: discord.Message, **kwargs: Any) -> None:
            ref.content = kwargs.get("content", ref.content)

        lifecycle = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
        await lifecycle.post_initial()
        await lifecycle.on_terminal_success(
            TurnState(content=[TextBlock(kind="text", text="x" * 4000)])
        )
        assert lifecycle.watermark_message_id == "1", "the answer must not skip human message 2"
        assert lifecycle.delivered_answer_chunk_ids == ("3", "4", "5")
        trigger = message(6, "Please use the correction above", is_bot=False)
        history.append(trigger)

        async def after_history(after: discord.Object, oldest_first: bool) -> Any:
            for item in history:
                if item.id > after.id:
                    yield item

        thread = MagicMock(spec=discord.Thread)
        thread.history.side_effect = after_history
        thread.id = 9
        thread.parent_id = 10
        thread.parent = None
        thread.name = "test"
        xml, _ = await build_delta_xml(
            thread,
            trigger,
            after_message_id=int(lifecycle.watermark_message_id or "0"),
            bot_user_id=7,
            excluded_message_ids=lifecycle.delivered_answer_chunk_ids,
        )
        assert "CRITICAL_HUMAN_CORRECTION" in xml
        assert "x" * 100 not in xml

    async def test_short_answer_keeps_the_summary_on_its_one_message(self) -> None:
        lc, sends, _edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        await lc.on_terminal_success(_make_success_state())

        assert sends[-1]["content"] == f"Hello response\n{lc._summary}", (
            "the one-message answer ends with the summary"
        )

    async def test_completion_ping_answer_carries_the_summary_and_the_card_goes(self) -> None:
        deleted: list[object] = []
        card, answer = types.SimpleNamespace(id=1), types.SimpleNamespace(id=2)
        sends: list[dict[str, Any]] = []

        async def send(**kwargs: Any) -> object:
            sends.append(kwargs)
            return card if len(sends) == 1 else answer

        async def edit(ref: Any, **kwargs: Any) -> None:
            pass

        async def delete(ref: Any) -> None:
            deleted.append(ref)

        lc = DiscordTurnLifecycle(
            send=send,
            edit=edit,
            delete=delete,
            agent_name="test-agent",
            model_id="m",
            requester_id=123,
            notify_on_completion=True,
        )
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        await lc.on_terminal_success(_make_success_state())

        footer = _card(sends[-1]).footer
        assert footer is not None and footer.startswith("test-agent"), "the answer has it"
        assert deleted == [card], "the card above the answer is removed"
        assert lc.watermark_message_id == "1"
        assert lc.delivered_answer_chunk_ids == ("2",)

    @pytest.mark.parametrize("notify", [True, False], ids=["pinged", "unpinged"])
    @pytest.mark.parametrize("delete_fails", [False, True], ids=["card_deleted", "delete_fails"])
    @pytest.mark.parametrize("answer", ["short answer", "x " * 2500], ids=["one_chunk", "split"])
    async def test_completion_ping_never_shows_the_summary_twice(
        self, delete_fails: bool, answer: str, notify: bool
    ) -> None:
        """#787: the summary footer sits on one message, even when the card stays.

        Every answer is posted under the card, pinged or not. The card is
        deleted only after the answer is posted, best effort. Until then, and
        for good if the delete fails, it is on screen above the answer.
        """
        thread = _VisibleThread()
        most_footers = 0

        async def send(**kwargs: Any) -> object:
            nonlocal most_footers
            sent = await thread.send(**kwargs)
            most_footers = max(most_footers, len(thread.summary_footers()))
            return sent

        async def delete(ref: Any) -> None:
            if delete_fails:
                raise discord.ClientException("webhook lookup unavailable")
            await thread.delete(ref)

        lc = DiscordTurnLifecycle(
            send=send,
            edit=thread.edit,
            delete=delete,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            requester_id=123,
            notify_on_completion=notify,
        )
        await lc.post_initial()
        await lc.on_terminal_success(_make_success_state(answer))

        assert (1 in thread.messages) is delete_fails, "the card goes once the answer is up"
        assert len(thread.summary_footers()) == 1, thread.summary_footers()
        assert most_footers <= 1, "the card and the answer showed the summary at once"
        assert lc.feedback_message_id is not None
        assert thread.summary_footers()[0][0] == int(lc.feedback_message_id)

    @pytest.mark.parametrize("notify", [True, False], ids=["pinged", "unpinged"])
    @pytest.mark.parametrize(
        ("answer", "failing_send"),
        [("short answer", 2), ("x " * 2500, 2), ("x " * 2500, 3)],
        ids=["one_chunk_first_send", "split_first_send", "split_later_send"],
    )
    async def test_completion_ping_keeps_the_summary_when_the_answer_fails(
        self, answer: str, failing_send: int, notify: bool
    ) -> None:
        """#787: a pinged answer that fails before its summary is up leaves it on the card.

        Send 1 is the card; send 2 is the answer's first chunk. The card stays
        and is the turn's terminal render, so a repair reasserts the summary too.
        """
        thread = _VisibleThread()
        sends = 0

        async def send(**kwargs: Any) -> _VisibleMessage:
            nonlocal sends
            sends += 1
            if sends == failing_send:
                raise discord.HTTPException(
                    types.SimpleNamespace(status=503, reason="unavailable"),  # pyright: ignore[reportArgumentType]
                    "send failed",
                )
            return await thread.send(**kwargs)

        lc = DiscordTurnLifecycle(
            send=send,  # pyright: ignore[reportArgumentType]
            edit=thread.edit,  # pyright: ignore[reportArgumentType]
            delete=thread.delete,  # pyright: ignore[reportArgumentType]
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            requester_id=123,
            notify_on_completion=notify,
        )
        await lc.post_initial()
        with pytest.raises(discord.HTTPException):
            await lc.on_terminal_success(_make_success_state(answer))

        card_id = 1
        assert [message_id for message_id, _ in thread.summary_footers()] == [card_id]
        assert thread.messages[card_id].card, "the summary goes back on the card, as a card"
        assert _shown(lc._card_writes.terminal[card_id].kwargs) == lc._terminal_card
        assert lc.feedback_message_id == str(card_id)

    async def test_final_answer_with_everyone_disables_all_mention_channels(self) -> None:
        """T-22-01: a final answer containing ``@everyone`` (reachable via prompt
        injection through tool output) must not ping the guild. The clean-replace
        edit must carry an AllowedMentions with everyone/roles/users all disabled."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        state = _make_success_state("@everyone check this out")
        await lc.on_terminal_success(state)

        mentions = sends[-1].get("allowed_mentions")
        assert mentions is not None, "the answer must carry allowed_mentions"
        assert not mentions.everyone, "everyone mentions must be disabled"
        assert not mentions.roles, "role mentions must be disabled"
        assert not mentions.users, "user mentions must be disabled"

    async def test_overflow_chunk_disables_all_mention_channels(self) -> None:
        """The overflow-chunk send (posted after the first chunk) must carry the
        same none-everything AllowedMentions as the clean-replace edit."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())  # establishes message_ref before terminal
        initial_sends = len(sends)

        long_text = "@everyone " + "x" * 4000
        state = TurnState(content=[TextBlock(kind="text", text=long_text)])
        await lc.on_terminal_success(state)

        overflow = sends[initial_sends:]
        assert overflow, "overflow chunks should be posted as new sends"
        mentions = overflow[0].get("allowed_mentions")
        assert mentions is not None, "overflow send must carry allowed_mentions"
        assert not mentions.everyone, "everyone mentions must be disabled"
        assert not mentions.roles, "role mentions must be disabled"
        assert not mentions.users, "user mentions must be disabled"


# ---------------------------------------------------------------------------
# SPEC-R7: Error card on terminal failure
# ---------------------------------------------------------------------------


_NOTICE_REASONS = [
    TerminationReason.CONNECTION_LOST,
    TerminationReason.UPSTREAM,
    TerminationReason.REFUSED,
    TerminationReason.INTERRUPTED,
    TerminationReason.INTERRUPT_TIMEOUT,
    TerminationReason.REQUIRES_ACTION,
    TerminationReason.CEILING,
    TerminationReason.MCP_DEGRADED_EMPTY,
]


@pytest.mark.parametrize("reason", _NOTICE_REASONS, ids=str)
async def test_terminal_failure_card_carries_the_termination_notice(
    reason: TerminationReason,
) -> None:
    """The error card shows the same two lines as the shared notice."""
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())
    state = TurnState(
        termination=reason,
        content=[_tool_use_block(id="tu_1", name="fit_model", input={})],
    )

    await lc.on_terminal_failure(state, Exception("x" * 300))

    card = _card(edits[-1][1])
    notice = render_termination_notice(reason, state=state)
    assert notice is not None
    assert card.title == notice.title
    assert card.description.startswith(notice.next_step)
    assert "\n\n-# Ref " in card.description
    assert "fit\\_model" in card.description
    assert "xxx" not in card.content, "raw error stays in the logs"


@pytest.mark.parametrize(
    "reason", [TerminationReason.INTERRUPTED, TerminationReason.UPSTREAM], ids=str
)
async def test_terminal_notice_shows_the_ref_to_admins_only(reason: TerminationReason) -> None:
    """A stop or failure notice names the request ref for an admin, never for anyone else."""
    descriptions: dict[bool, str] = {}
    for admin in (True, False):
        lc, _, edits = _make_lifecycle(requester_is_admin=admin)
        await lc.on_render(TurnState())
        with structlog.contextvars.bound_contextvars(rid="01BOUNDRID"):
            await lc.on_terminal_failure(TurnState(termination=reason), Exception("x"))
        descriptions[admin] = _card(edits[-1][1]).description

    assert "-# Ref UNDRID" in descriptions[True]
    assert "Ref" not in descriptions[False]
    assert "01BOUNDRID" not in descriptions[False]


async def test_a_lifecycle_defaults_to_no_ref_when_admin_status_is_unknown() -> None:
    edits: list[dict[str, Any]] = []

    async def fake_send(**kwargs: Any) -> object:
        return _SENTINEL_REF

    async def fake_edit(ref: Any, **kwargs: Any) -> None:
        edits.append(kwargs)

    lc = DiscordTurnLifecycle(
        send=fake_send, edit=fake_edit, agent_name="test-agent", model_id="claude-sonnet-4-6"
    )
    await lc.on_render(TurnState())
    with structlog.contextvars.bound_contextvars(rid="01BOUNDRID"):
        await lc.on_terminal_failure(TurnState(), Exception("x"))

    assert "Ref" not in _card(edits[-1]).description


async def test_terminal_failure_notice_fits_discord_limits_with_many_long_names() -> None:
    """45 failed servers and 45 running tools, every name 100 characters: the
    card still fits one message (2,000 characters)."""
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())
    state = TurnState(
        termination=TerminationReason.MCP_DEGRADED_EMPTY,
        mcp_failures=tuple(
            McpServerFailure(
                server_name=f"{i:02d}" + "s" * 98,
                error_type="mcp_connection_failed_error",
                message="down",
                retry_status="exhausted",
            )
            for i in range(45)
        ),
        content=[
            _tool_use_block(id=f"tu_{i}", name=f"{i:02d}" + "t" * 98, input={}) for i in range(45)
        ],
    )

    await lc.on_terminal_failure(state, Exception("x"))

    card = _card(edits[-1][1])
    assert len(card.content) <= 2000
    assert card.footer is not None
    assert card.title is not None and "and 42 more" in card.title
    assert "Ref " in card.description


async def test_a_notice_that_fails_to_build_still_ends_the_card_as_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _broken(*_args: object, **_kwargs: object) -> NoReturn:
        raise RuntimeError("renderer broke")

    monkeypatch.setattr(lifecycle_module, "render_termination_notice", _broken)
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())

    await lc.on_terminal_failure(TurnState(), Exception("upstream timeout"))

    card = _card(edits[-1][1])
    assert card.title == "Something went wrong."
    assert card.description == "@mention Daimon to try again."
    assert "upstream timeout" not in card.content


async def test_the_card_reuses_the_rid_bound_for_the_turn() -> None:
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())

    from structlog.testing import capture_logs

    with capture_logs() as logs, structlog.contextvars.bound_contextvars(rid="01BOUNDRID"):
        await lc.on_terminal_failure(TurnState(), Exception("x"))

    assert "01BOUNDRID" not in _card(edits[-1][1]).content
    assert any(entry.get("request_id") == "01BOUNDRID" for entry in logs)


async def test_terminal_failure_without_a_reason_on_the_state_maps_the_error() -> None:
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())

    await lc.on_terminal_failure(TurnState(), TurnError(kind="connection_lost"))

    assert _card(edits[-1][1]).title == "Lost the connection. Daimon may still be working."


async def test_dm_terminal_notice_asks_for_a_message() -> None:
    lc, _, edits = _make_lifecycle(in_dm=True)
    await lc.on_render(TurnState())
    await lc.on_terminal_failure(
        TurnState(termination=TerminationReason.UPSTREAM), RuntimeError("private")
    )
    assert _card(edits[-1][1]).description.startswith("Send your message again.")


class TestErrorCard:
    async def test_terminal_failure_shows_error_card(self) -> None:
        """Terminal failure shows an error card that stays visible (not clean replaced)."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = TurnState()
        await lc.on_terminal_failure(state, Exception("timeout"))

        # Failure ends the card as the error card: a bold title, the notice, the summary
        last_edit = edits[-1]
        assert last_edit[0] is _SENTINEL_REF, "edit should use stored message ref"
        card = _card(last_edit[1])
        assert card.title == "Something went wrong.", "the error card stays visible"
        assert card.footer is not None and card.footer.startswith("test-agent")
        assert last_edit[1]["embeds"] == [], "no embed and no stripe"


# ---------------------------------------------------------------------------
# T-19-07-B: on_render must not swallow adapter failures -- the driver's
# per-tick render error policy (plan 19-06) is what handles them.
# ---------------------------------------------------------------------------


class TestRenderPropagatesFailures:
    async def test_raising_edit_propagates_out_of_on_render(self) -> None:
        """A rate-limited/failing Discord edit surfaces out of on_render --
        the adapter does not swallow it."""

        async def _raising_edit(ref: Any, **kwargs: Any) -> None:
            raise RuntimeError("rate limited")

        sends: list[dict[str, Any]] = []

        async def _send(**kwargs: Any) -> object:
            sends.append(kwargs)
            return _SENTINEL_REF

        lc = DiscordTurnLifecycle(
            send=_send,
            edit=_raising_edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
        )

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())  # first post -- no edit yet, succeeds
        lc._last_flush = time.monotonic() - 11.0

        with pytest.raises(RuntimeError, match="rate limited"):
            await lc.on_render(_running_tool_turn())

    async def test_on_sse_event_never_raises_for_the_same_scenario(self) -> None:
        """The cheap local tap performs no I/O, so a failing edit callable
        never reaches it -- only the render tick can hit that failure."""

        async def _raising_edit(ref: Any, **kwargs: Any) -> None:
            raise RuntimeError("rate limited")

        async def _send(**kwargs: Any) -> object:
            return _SENTINEL_REF

        lc = DiscordTurnLifecycle(
            send=_send,
            edit=_raising_edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
        )

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        lc._last_flush = time.monotonic() - 11.0
        # Does not raise even though the next render tick would hit the
        # raising edit -- on_sse_event performs no I/O at all.
        await lc.on_sse_event(_message_event("Checking the logs"))
        assert lc._state.text_preview == "Checking the logs", (  # pyright: ignore[reportPrivateUsage]
            "the tap still folded the event into the card"
        )


# ---------------------------------------------------------------------------
# Sealed-response persistence: answers composed before a trailing tool call
# (e.g. the memory-PR routine) must post permanently instead of being
# swallowed by the final-response extraction.
# ---------------------------------------------------------------------------


def _sealed_state(answer: str, *, trailing: str = "") -> TurnState:
    content: list[Any] = [
        TextBlock(kind="text", text=answer),
        ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}),
    ]
    if trailing:
        content.append(TextBlock(kind="text", text=trailing))
    return TurnState(content=content)


class TestSealedResponsePersistence:
    @pytest.mark.parametrize("cut", ["room_check", "send"])
    async def test_a_render_cut_by_the_turns_end_during_a_sealed_post(self, cut: str) -> None:
        """The turn completed and its driver cancelled the render during a sealed post.
        `room_check`: the room gate was still waiting for the room's facts, so the block did
        not count as posted yet; the facts return and the turn's end posts it, once, in
        order. `send`: the check had passed and the send was on its way; as before this
        change, the block counts as posted and the end does not send it again."""
        from daimon.adapters.discord.split import split_for_discord_safe
        from daimon.core.turn.output import OutputAuthorization

        entered, facts_back, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        delivered: list[str] = []

        async def send(**kwargs: Any) -> Any:
            content = kwargs.get("content")
            if content is None or is_working_content(content):
                return _SENTINEL_REF  # the turn card
            if cut == "send" and not entered.is_set():
                entered.set()
                await release.wait()  # cancelled here, before Discord has it
            delivered.append(content)
            return _SENTINEL_REF

        async def authorize() -> None:
            if cut == "room_check" and not facts_back.is_set():
                entered.set()
                await facts_back.wait()  # the gate waits out a republish

        lc = DiscordTurnLifecycle(send=send, edit=AsyncMock(), agent_name="test", model_id="m")
        await lc.post_initial()
        lc.set_audience_latch(OutputAuthorization(authorize))
        answer = "".join(f"A sealed answer, line {i}.\n" for i in range(200))
        state = _sealed_state(answer, trailing="The final words.")

        render = asyncio.create_task(lc.on_render(state))
        await entered.wait()
        render.cancel()  # the turn completed: its driver cancels the render
        with contextlib.suppress(asyncio.CancelledError):
            await render
        facts_back.set()
        release.set()
        await lc.on_terminal_success(state)

        *sealed, final = [without_summary_line(content) for content in delivered]
        assert final == "The final words.", "the answer posts under the card"
        if cut == "room_check":
            assert sealed == split_for_discord_safe(answer), "every chunk once, in order"
        else:
            assert sealed == [], "the cut send is not sent again, as on main"

    async def test_early_answer_labels_only_first_chunk_on_bot_fallback(self) -> None:
        lc, sends, _ = _make_lifecycle()
        lc._fallback_active = lambda: True  # pyright: ignore[reportPrivateUsage]
        await lc.on_render(_sealed_state("x" * 2100))
        chunks = _posted(sends)
        assert len(chunks) > 1
        assert chunks[0].startswith("-# test-agent\nx")
        assert all(not chunk.startswith("-# test-agent\n") for chunk in chunks[1:])
        assert all(len(chunk) <= 2000 for chunk in chunks)
        assert "".join(chunks).removeprefix("-# test-agent\n") == "x" * 2100

    async def test_on_render_posts_sealed_answer_once(self) -> None:
        """A >=500-char text block sealed by a tool use posts as a permanent
        message on the next render tick — and only once across ticks."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        initial_sends = len(sends)

        answer = "The full diagnosis is: " + "x" * 600
        state = _sealed_state(answer)
        await lc.on_render(state)
        await lc.on_render(state)

        content_sends = _posted(sends[initial_sends:])
        assert len(content_sends) == 1, "sealed answer should post exactly once across ticks"
        assert content_sends[0] == answer, "the sealed text posts verbatim"

    async def test_sealed_answer_disables_all_mention_channels(self) -> None:
        """T-22-01: the sealed pre-tool answer send (reachable via prompt
        injection through tool output) must disable everyone/role/user mentions."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        initial_sends = len(sends)

        answer = "@everyone the full diagnosis is: " + "x" * 600
        state = _sealed_state(answer)
        await lc.on_render(state)

        content_sends = [s for s in sends[initial_sends:] if s.get("content") == answer]
        assert len(content_sends) == 1
        mentions = content_sends[0].get("allowed_mentions")
        assert mentions is not None, "sealed answer send must carry allowed_mentions"
        assert not mentions.everyone, "everyone mentions must be disabled"
        assert not mentions.roles, "role mentions must be disabled"
        assert not mentions.users, "user mentions must be disabled"

    async def test_on_render_keeps_short_narration_suppressed(self) -> None:
        """Sealed text under the threshold is narration and never posts as a
        standalone message (on_render's own card flush is unrelated)."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        await lc.on_render(_sealed_state("Let me check the ArviZ summary."))

        assert _posted(sends) == [], "short pre-tool narration must not post"

    async def test_terminal_success_posts_unflushed_sealed_answer_before_final(self) -> None:
        """A sealed answer the render loop never flushed still posts at terminal,
        and the final recap posts as today."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        initial_sends = len(sends)

        answer = "Here is the verified diagnosis. " + "y" * 600
        state = _sealed_state(answer, trailing="I've delivered the full diagnosis above.")
        await lc.on_terminal_success(state)

        content_sends = [without_summary_line(c) for c in _posted(sends[initial_sends:])]
        assert content_sends == [answer, "I've delivered the full diagnosis above."], (
            "the unflushed sealed answer posts at terminal, then the final recap"
        )

    @pytest.mark.parametrize("already_flushed", [False, True])
    async def test_terminal_failure_persists_sealed_text_before_error_card(
        self, already_flushed: bool
    ) -> None:
        """Review #655: reproduce stop -> final render -> failure from the driver."""
        operations: list[tuple[str, dict[str, Any]]] = []

        async def send(**kwargs: Any) -> object:
            operations.append(("send", kwargs))
            return _SENTINEL_REF

        async def edit(ref: Any, **kwargs: Any) -> None:
            operations.append(("edit", kwargs))

        lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test", model_id="m")
        await lc.post_initial()
        answer = "y" * 600
        state = _sealed_state(answer)
        if already_flushed:
            await lc.on_render(state)
        lc.on_render_stopped()
        await lc.on_render(state)
        err = TurnError(kind="upstream", message="boom")
        state = dataclasses.replace(state, error=err)
        await lc.on_terminal_failure(state, err)
        sealed = [
            index for index, (_, kwargs) in enumerate(operations) if kwargs.get("content") == answer
        ]
        assert len(sealed) == 1, "last-window sealed answer posts once even on failure"
        assert sealed[0] < len(operations) - 1
        assert operations[-1][0] == "edit"
        assert _card(operations[-1][1]).title, "the error card: its bold title"

    @pytest.mark.parametrize("repeat", [False, True])
    async def test_terminal_success_does_not_repost_already_flushed_answer(
        self, repeat: bool
    ) -> None:
        """A sealed answer posted by on_render is not re-posted at terminal."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        initial_sends = len(sends)

        raw = "z" * 800 + " [report](/workspace/outputs/report.txt)"
        answer = "z" * 800 + " report"
        state = _sealed_state(raw, trailing=raw if repeat else "Recap.")
        await lc.on_render(state)
        await lc.on_terminal_success(state)

        content_sends = [without_summary_line(c) for c in _posted(sends[initial_sends:])]
        assert content_sends == ([answer] if repeat else [answer, "Recap."])

    async def test_terminal_success_with_sealed_answer_and_no_final_text_keeps_done_card(
        self,
    ) -> None:
        """Tool-only ending after a flushed sealed answer keeps the done card
        (no 'Turn cancelled' replace)."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        state = _sealed_state("w" * 700)
        await lc.on_terminal_success(state)

        assert edits, "the done card flush must still land"
        assert all(e[1].get("content") != "Turn cancelled." for e in edits), (
            "a turn that posted a sealed answer is not a cancellation"
        )


# ---------------------------------------------------------------------------
# Cancel view wiring
# ---------------------------------------------------------------------------


class TestCancelViewWiring:
    async def test_first_send_includes_cancel_view(self) -> None:
        """The first post is the working card itself: the Stop view, holding the card's text."""
        stop = _stop_view()
        lc, sends, edits = _make_lifecycle(cancel_view=stop)
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        assert sends[0].get("view") is stop, "first send must include cancel_view"
        assert "content" not in sends[0] and "embeds" not in sends[0], "a new card sends neither"
        assert is_working_content(_shown(sends[0])), "the card's text is the working card's"

    async def test_debounced_edit_includes_cancel_view(self) -> None:
        """A progress edit sends the same Stop view, its text rewritten, so Stop keeps working."""
        stop = _stop_view()
        lc, sends, edits = _make_lifecycle(cancel_view=stop)
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        lc._last_flush = time.monotonic() - 11.0
        await lc.on_render(_running_tool_turn())
        assert edits[0][1].get("view") is stop, "debounced edit must include cancel_view"
        assert _is_card(edits[0][1]) and _card(edits[0][1]).title == "Working on it…"
        row = next(i for i in stop.walk_children() if isinstance(i, discord.ui.Section))
        (status,) = row.children
        assert isinstance(status, discord.ui.TextDisplay)
        assert status.content.startswith("-# ") and "Sonnet 4.6" in status.content, (
            "the time and the model sit beside Stop, rewritten with each edit"
        )
        assert row.accessory is stop.cancel_button and stop.cancel_button.view is stop

    async def test_terminal_success_removes_cancel_view(self) -> None:
        """The card ends without Stop; the answer is a plain message of its own."""
        lc, sends, edits = _make_lifecycle(cancel_view=_stop_view())
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        await lc.on_terminal_success(_make_success_state("Hello"))
        assert _is_card(edits[-1][1]) and not _has_stop(edits[-1][1]), "the card loses its Stop"
        assert _answer(sends[-1]) == "Hello" and "view" not in sends[-1], "the answer is plain"

    async def test_terminal_failure_removes_cancel_view(self) -> None:
        """Terminal failure edits the card into the error card, without Stop."""
        lc, sends, edits = _make_lifecycle(cancel_view=_stop_view())
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = TurnState()
        await lc.on_terminal_failure(state, Exception("boom"))
        last_edit = edits[-1]
        assert _is_card(last_edit[1]) and not _has_stop(last_edit[1]), "error card has no Stop"

    async def test_no_cancel_view_sends_a_card_without_stop(self) -> None:
        """Without a Stop view the working card is still a card, with no button."""
        lc, sends, edits = _make_lifecycle()  # no cancel_view
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        assert isinstance(sends[0].get("view"), discord.ui.LayoutView)
        assert not _has_stop(sends[0]), "no cancel_view means no Stop"

    async def test_terminal_success_with_empty_content_sends_turn_cancelled(self) -> None:
        """Cancelled turn with no content replaces the card with the Stopped card."""
        lc, sends, edits = _make_lifecycle(cancel_view=_stop_view())
        await lc.on_sse_event(_thinking_event())
        # Empty state -- no TextBlock content (simulates cancel before any output)
        state = TurnState()
        await lc.on_terminal_success(state)
        # The last edit should be the "Turn cancelled." clean-replace
        _assert_stopped_card(edits[-1][1])


# ---------------------------------------------------------------------------
# One status card, built from the turn state on each render
# ---------------------------------------------------------------------------


class TestStatusCardFromTurnState:
    async def test_render_lists_every_tool_kind_from_turn_state(self) -> None:
        """Tool lines come from the render's TurnState, so MCP calls show too,
        not only the agent.tool_use events the SSE tap sees."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="Checking.")]))
        lc._last_flush = time.monotonic() - 11.0  # pyright: ignore[reportPrivateUsage]  # backdating debounce is the established idiom in TestDebounce
        mcp_call = _tool_use_block(
            id="tu_1",
            type="agent.mcp_tool_use",
            name="search_issues",
            input={"query": "private words"},
            mcp_server_name="tracker",
        )
        await lc.on_render(TurnState(content=[mcp_call]))

        card = _card(edits[-1][1])
        assert card.title == "Working on it…"
        assert "**Details**\n-# 🔍 Search issues \\(tracker\\)" in card.description
        assert "private words" not in card.content, "a tool line never shows its arguments"

    async def test_message_draft_shares_the_status_card(self) -> None:
        """The latest agent.message text is quoted under the headline, in the
        same card rather than a second one."""
        lc, sends, edits = _make_lifecycle()

        await lc.on_render(TurnState())
        lc._last_flush = time.monotonic() - 11.0  # pyright: ignore[reportPrivateUsage]  # backdating debounce is the established idiom in TestDebounce
        await lc.on_sse_event(_message_event("Let me check the workspace config"))
        await lc.on_render(TurnState())

        assert _card(edits[-1][1]).description.endswith("> Let me check the workspace config"), (
            "agent.message text must follow the status card's headline"
        )


# ---------------------------------------------------------------------------
# Filtered extraction (extract_final_response integration)
# ---------------------------------------------------------------------------


class TestFilteredExtraction:
    async def test_multi_tool_turn_shows_only_final_response(self) -> None:
        """Multi-tool turn: intermediate narration filtered, only final text shown."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState(
            content=[
                TextBlock(kind="text", text="I'll look that up. "),
                _tool_use_block(id="tu_1", name="bash", input={}),
                TextBlock(kind="text", text="Here is the answer."),
            ]
        )
        await lc.on_terminal_success(state)

        # The answer contains only "Here is the answer."
        assert _card(sends[-1]).description == "Here is the answer."

    async def test_no_tool_turn_shows_all_text(self) -> None:
        """No-tool turn: all text is final, shown in clean replace."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState(
            content=[
                TextBlock(kind="text", text="Hello world"),
            ]
        )
        await lc.on_terminal_success(state)

        assert _card(sends[-1]).description == "Hello world"


# ---------------------------------------------------------------------------
# Zero-message vs cancelled disambiguation
# ---------------------------------------------------------------------------


class TestZeroMessageBehavior:
    async def test_zero_message_with_tools_leaves_done_card_visible(self) -> None:
        """tools ran but no final text -> done card stays, no clean-replace."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        # Tools ran but no TextBlock after the last tool
        state = TurnState(
            content=[
                TextBlock(kind="text", text="I'll run that."),
                _tool_use_block(id="tu_1", name="bash", input={}),
            ]
        )
        await lc.on_terminal_success(state)

        # The terminal flush, then the card says "Done." over its summary.
        done = _card(edits[-1][1])
        assert done.description == "Done."
        assert done.footer is not None and done.footer.startswith("test-agent")

    async def test_truly_cancelled_turn_shows_turn_cancelled(self) -> None:
        """Empty content (no blocks at all) still shows 'Turn cancelled.'."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState()  # completely empty content
        await lc.on_terminal_success(state)

        _assert_stopped_card(edits[-1][1])


# ---------------------------------------------------------------------------
# agent.message SSE event mapping
# ---------------------------------------------------------------------------


class TestMessageEventMapping:
    async def test_message_event_produces_draft(self) -> None:
        """agent.message SSE events surface their text as the status card's draft."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_message_event(text="I'll look that up for you and check"))
        await lc.on_render(TurnState())

        assert "> I'll look that up" in _card(sends[0]).description, "message text is the draft"

    async def test_thinking_event_adds_nothing_to_the_card(self) -> None:
        """agent.thinking carries no text; the headline already says Thinking."""
        lc, sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        card = _card(sends[0])
        assert card.title == "Working on it…"
        assert card.description == "", "no tool lines and no draft for a bare thinking ping"

    async def test_message_event_truncates_long_text(self) -> None:
        """Long agent.message text is capped at 300 chars in the draft."""
        lc, sends, edits = _make_lifecycle()
        long_text = "A" * 400
        await lc.on_sse_event(_message_event(text=long_text))
        await lc.on_render(TurnState())

        description = _card(sends[0]).description
        assert len(description) < 400, "draft must be truncated, not the full text"
        assert "…" in description, "truncated text should end with ellipsis"


# ---------------------------------------------------------------------------
# Turn-summary footer: usage + priced cost (matches the billing ledger)
# ---------------------------------------------------------------------------


def _span_usage_event(
    *,
    event_id: str,
    input_tokens: int,
    cache_creation_input_tokens: int,
    cache_read_input_tokens: int,
    output_tokens: int,
) -> BetaManagedAgentsSpanModelRequestEndEvent:
    return BetaManagedAgentsSpanModelRequestEndEvent(
        id=event_id,
        type="span.model_request_end",
        model_request_start_id="start_" + event_id,
        model_usage=BetaManagedAgentsSpanModelUsage(
            input_tokens=input_tokens,
            cache_creation_input_tokens=cache_creation_input_tokens,
            cache_read_input_tokens=cache_read_input_tokens,
            output_tokens=output_tokens,
            speed="standard",
        ),
        processed_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def _terminal_footer(
    edits: list[tuple[Any, dict[str, Any]]], sends: tuple[dict[str, Any], ...] | list[Any] = ()
) -> str:
    """The summary line the terminal hook flushed: on the first card edit or answer carrying one."""
    for kwargs in [*(kwargs for _ref, kwargs in edits), *sends]:
        if is_working_content(_shown(kwargs)):
            continue  # the working card's small line is its time and model
        footer = _card(kwargs).footer
        if footer is not None and GAP in footer:
            return footer
    raise AssertionError("no terminal summary was flushed")


@pytest.mark.asyncio
async def test_terminal_footer_shows_prepaid_balance_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    async with db_session_factory() as s, s.begin():
        await tenant_ledger.insert_entry(
            s,
            tenant_id=tenant.id,
            delta_usd=Decimal("12.50"),
            reason="test",
            idempotency_key=f"test:{tenant.id}",
        )
    lc, _sends, edits = _make_lifecycle(sessionmaker=db_session_factory, tenant_id=tenant.id)
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    await lc.on_terminal_success(_make_success_state())
    assert _terminal_footer(edits, _sends).endswith(f"{GAP}$12.50 left")

    async with db_session_factory() as s, s.begin():
        await set_funding_mode(s, tenant_id=tenant.id, funding_mode="operator_funded")
    lc, _sends, edits = _make_lifecycle(sessionmaker=db_session_factory, tenant_id=tenant.id)
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    await lc.on_terminal_success(_make_success_state())
    assert "left" not in _terminal_footer(edits, _sends)


@pytest.mark.asyncio
async def test_hidden_cost_footer_leaves_the_answer_bare(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    async with db_session_factory() as s, s.begin():
        await set_feature_value(
            s,
            tenant_id=tenant.id,
            target=FeatureTarget("workspace"),
            key="cost_footer",
            value="hidden",
            set_by=None,
            surface="web",
        )
    lc, sends, edits = _make_lifecycle(sessionmaker=db_session_factory, tenant_id=tenant.id)
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    await lc.on_terminal_success(_make_success_state())

    assert all(GAP not in (_card(kw).footer or "") for _ref, kw in edits), (
        "no card the turn leaves behind may carry the footer"
    )
    assert _shown(edits[-1][1]) == "Done.", "the card says Done. rather than nothing"
    assert sends[-1]["content"] == "Hello response", "the answer goes up with no summary"


def _window_fixture(
    **lifecycle_kwargs: Any,
) -> tuple[DiscordTurnLifecycle, list[tuple[Any, dict[str, Any]]]]:
    """A lifecycle whose card is message 100 and whose sends post messages 101, 102, ..."""
    edits: list[tuple[Any, dict[str, Any]]] = []
    next_id = 100

    async def send(**kwargs: Any) -> object:
        nonlocal next_id
        message = types.SimpleNamespace(id=next_id, kwargs=kwargs)
        next_id += 1
        return message

    async def edit(ref: Any, **kwargs: Any) -> object:
        edits.append((ref, kwargs))
        return types.SimpleNamespace(id=ref.id, edited_at=datetime.now(UTC))

    lc = DiscordTurnLifecycle(
        send=send, edit=edit, agent_name="test-agent", model_id="m", **lifecycle_kwargs
    )
    return lc, edits


@pytest.mark.asyncio
async def test_the_answer_keeps_its_summary_and_takes_the_files() -> None:
    """The summary, the vote emoji and the turn's files all sit on the answer."""
    lc, edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    await lc.on_terminal_success(_make_success_state())

    answer = lc.answer_message
    assert answer is not None
    assert answer.message_id == 101, "a one-chunk answer is a new message under the card"
    assert lc.feedback_message_id == "101", "the vote emoji go on the same message"
    assert all(ref.id == 100 for ref, _ in edits), "nothing takes the summary off the answer"

    await answer.edit(types.SimpleNamespace(id=101), attachments=[])
    assert edits[-1][1] == {"attachments": []}, "the sweep edits through the turn's own edit"


@pytest.mark.asyncio
async def test_a_long_answers_files_go_on_its_last_chunk() -> None:
    lc, _edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    await lc.on_terminal_success(_make_success_state("x" * 4000))

    answer = lc.answer_message
    assert answer is not None
    assert answer.message_id > 100, "the summary moved to the last chunk at delivery"
    assert lc.feedback_message_id == str(answer.message_id)


@pytest.mark.asyncio
async def test_a_tool_only_turn_posts_its_files_apart_from_the_done_card() -> None:
    """A card shows no attachment, so the sweep posts the files on their own."""
    lc, edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    tool = _tool_use_block(id="tu_1", name="bash", input={}, status="complete")
    await lc.on_terminal_success(TurnState(content=[tool]))

    assert lc.answer_message is None, "the sweep posts the files on their own"
    assert lc.feedback_message_id == "100", "the vote emoji go on the Done. card"
    card = _card(edits[-1][1])
    assert card.description == "Done.", "the card stays as Done."
    assert card.footer is not None and card.footer.startswith("test-agent"), (
        "and keeps its summary line"
    )


@pytest.mark.asyncio
async def test_a_stopped_turn_has_no_answer_for_files() -> None:
    lc, _edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    await lc.on_terminal_success(TurnState(content=[]))

    assert lc.answer_message is None, "the sweep posts files on their own"


@pytest.mark.asyncio
async def test_files_posted_apart_reply_to_the_persons_own_message() -> None:
    """#788: a file that cannot go on the answer replies to the message that asked
    for it, so in a shared thread it reads as that person's, not the latest turn's."""
    trigger = types.SimpleNamespace(id=55, channel=types.SimpleNamespace(id=123))
    lc, _edits = _window_fixture(requester_id=7, trigger_message=trigger)
    await lc.on_sse_event(_thinking_event())
    await lc.on_terminal_success(_make_success_state())

    assert lc.requester_id == 7
    assert lc.files_reply_to(123) == 55, "the person's own message, in this thread"
    assert lc.files_reply_to(999) == 100, "a message in another channel falls back to the answer"


@pytest.mark.asyncio
async def test_without_an_answer_or_a_message_in_the_thread_files_reply_to_nothing() -> None:
    lc, _edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    await lc.on_terminal_success(TurnState(content=[]))

    assert lc.requester_id is None
    assert lc.files_reply_to(123) is None


@pytest.mark.asyncio
async def test_the_turn_window_closes_on_discords_clock() -> None:
    """The bound comes from Discord's own stamps, so a fast host clock cannot widen it."""
    lc, _edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    await lc.on_terminal_success(_make_success_state())

    window = lc.turn_window
    assert window is not None
    assert window[0] == 100, "the window opens at the card"
    host_now = discord.utils.time_snowflake(datetime.now(UTC), high=True)
    assert window[1] <= host_now + 1, "it closes at the last Discord stamp the turn saw"


@pytest.mark.asyncio
async def test_an_unstamped_terminal_falls_back_to_the_host_clock() -> None:
    """With no Discord stamp at the end (edits that return nothing), the host clock
    closes the window, so a file the agent posted mid-turn still counts as the turn's."""
    card = types.SimpleNamespace(id=100)
    sent = 0

    async def send(**kwargs: Any) -> object:
        nonlocal sent
        sent += 1
        return card if sent == 1 else object()  # the answer: a send that returns no stamp

    async def edit(ref: Any, **kwargs: Any) -> None:
        pass

    lc = DiscordTurnLifecycle(send=send, edit=edit, agent_name="test-agent", model_id="m")
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    mid_turn_post = discord.utils.time_snowflake(datetime.now(UTC))
    await lc.on_terminal_success(_make_success_state())

    window = lc.turn_window
    assert window is not None
    assert window[0] < mid_turn_post < window[1], "the stale card id must not close it"


@pytest.mark.asyncio
async def test_a_tool_only_turn_still_closes_its_window() -> None:
    """A tool-only turn posts files too; its sweep needs the window for the dedup."""
    lc, _edits = _window_fixture()
    await lc.on_sse_event(_thinking_event())
    tool = _tool_use_block(id="tu_1", name="bash", input={}, status="complete")
    await lc.on_terminal_success(TurnState(content=[tool]))

    assert lc.turn_window is not None


class TestWasAnswered:
    async def test_was_answered_is_false_when_no_terminal_hook_called(
        self,
    ) -> None:
        """A lifecycle that never reached a terminal hook has not answered."""
        lc, _sends, _edits = _make_lifecycle()

        assert lc.was_answered is False, (
            "a lifecycle with no terminal hook called must not report an answer"
        )

    async def test_was_answered_is_true_when_terminal_success_produces_final_text(self) -> None:
        """A real text answer marks the turn as answered."""
        lc, _sends, _edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState(content=[TextBlock(kind="text", text="Hello response")])
        await lc.on_terminal_success(state)

        assert lc.was_answered is True, "a turn that produced final text must report an answer"

    async def test_was_answered_is_true_when_terminal_success_has_tool_only_ending(self) -> None:
        """Tool activity with no final text still counts as answered, and must
        not be confused with a cancellation."""
        lc, _sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())

        state = TurnState(
            content=[
                TextBlock(kind="text", text="I'll run that."),
                _tool_use_block(id="tu_1", name="bash", input={}),
            ]
        )
        await lc.on_terminal_success(state)

        assert lc.was_answered is True, "visible tool activity must report an answer"
        assert edits, "the done card flush must still land"
        assert all(e[1].get("content") != "Turn cancelled." for e in edits), (
            "a turn with tool activity must not be rendered as a cancellation"
        )

    async def test_was_answered_is_false_when_terminal_success_has_empty_content(self) -> None:
        """A cancelled turn -- no text, no tool activity -- must not report an
        answer, and the rendered message must agree."""
        lc, _sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState()  # completely empty content
        await lc.on_terminal_success(state)

        assert lc.was_answered is False, "a cancelled turn must not report an answer"
        _assert_stopped_card(edits[-1][1])

    async def test_was_answered_is_false_when_terminal_failure(self) -> None:
        """A failed turn must not report an answer."""
        lc, _sends, _edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())

        state = TurnState()
        await lc.on_terminal_failure(state, Exception("boom"))

        assert lc.was_answered is False, "a failed turn must not report an answer"


class TestTurnSummaryFooter:
    async def test_priced_model_sets_cost_str(self) -> None:
        lc, _sends, edits = _make_lifecycle(model_id="claude-sonnet-4-6")
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = apply(
            TurnState(),
            _span_usage_event(
                event_id="u1",
                input_tokens=1000,
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
                output_tokens=200,
            ),
        )
        state = dataclasses.replace(state, content=[TextBlock(kind="text", text="hi")])
        await lc.on_terminal_success(state)
        assert f"{GAP}$" in _terminal_footer(edits, _sends)
        assert _terminal_footer(edits, _sends).endswith(" used")

    async def test_unpriced_model_omits_cost(self) -> None:
        lc, _sends, edits = _make_lifecycle(model_id="unknown-model")
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = apply(
            TurnState(),
            _span_usage_event(
                event_id="u1",
                input_tokens=1000,
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
                output_tokens=200,
            ),
        )
        await lc.on_terminal_failure(state, Exception("boom"))
        assert "used" not in _terminal_footer(edits, _sends)

    async def test_footer_cost_equals_billing_ledger_with_cache_reads(self) -> None:
        # The whole point: footer cost == cost_of for the same 4 cache-split ints.
        lc, _sends, edits = _make_lifecycle(model_id="claude-sonnet-4-6")
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        state = apply(
            TurnState(),
            _span_usage_event(
                event_id="u1",
                input_tokens=1000,
                cache_creation_input_tokens=500,
                cache_read_input_tokens=2000,
                output_tokens=300,
            ),
        )
        await lc.on_terminal_success(state)

        ledger_cost = cost_of(
            BetaManagedAgentsSpanModelUsage(
                input_tokens=1000,
                cache_creation_input_tokens=500,
                cache_read_input_tokens=2000,
                output_tokens=300,
                speed="standard",
            ),
            MODEL_PRICING["claude-sonnet-4-6"],
        )
        expected = format_cost(ledger_cost)
        assert expected is not None
        assert f"{GAP}{expected} used" in _terminal_footer(edits, _sends), (
            f"footer cost must equal the billing-ledger cost {expected} to the cent"
        )


@pytest.mark.asyncio
async def test_haiku_footer_adds_cost_of_each_short_request() -> None:
    lc, _sends, edits = _make_lifecycle(model_id="claude-haiku-5-5")
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    state = TurnState()
    for event_id in ("short_1", "short_2"):
        state = apply(
            state,
            _span_usage_event(
                event_id=event_id,
                input_tokens=60_000,
                cache_creation_input_tokens=0,
                cache_read_input_tokens=0,
                output_tokens=0,
            ),
        )
    await lc.on_terminal_success(state)
    assert f"{GAP}$0.012 used" in _terminal_footer(edits, _sends), (
        "two 60k-token requests must each pay the short-prompt rate"
    )


@pytest.mark.asyncio
async def test_footer_cost_is_the_debit_with_markup() -> None:
    """`used` is what the tenant is debited, markup included, so it agrees with `left`."""
    sends: list[dict[str, Any]] = []

    async def send(**kwargs: Any) -> object:
        sends.append(kwargs)
        return _SENTINEL_REF

    async def edit(ref: Any, **kwargs: Any) -> None:
        sends.append(kwargs)

    lc = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test-agent",
        model_id="claude-sonnet-4-6",
        markup=Decimal("1.1"),
    )
    await lc.on_sse_event(_thinking_event())
    await lc.on_render(TurnState())
    usage = dict(input_tokens=10000, cache_creation_input_tokens=0, cache_read_input_tokens=0)
    state = apply(TurnState(), _span_usage_event(event_id="u1", output_tokens=3000, **usage))
    await lc.on_terminal_success(state)

    raw = cost_of(
        BetaManagedAgentsSpanModelUsage(output_tokens=3000, speed="standard", **usage),
        MODEL_PRICING["claude-sonnet-4-6"],
    )
    debit = format_cost(float(debit_amount(raw, markup=Decimal("1.1"))))
    footer = [_card(kw).footer for kw in sends if _card(kw).footer][-1]
    assert footer is not None
    assert f"{GAP}{debit} used" in footer, f"footer must show the debit {debit}"
    assert format_cost(raw) != debit, "the raw cost would understate it"


@pytest.mark.asyncio
async def test_adopted_message_ref_edits_instead_of_posting_a_second_message() -> None:
    """Dead-session recovery must reuse the failed attempt's message.

    Without this the recovery lifecycle posts a SECOND message and the first
    attempt's upstream-error card is left standing in the thread — the user
    sees a red failure immediately followed by a working answer, with no way to
    tell the failure was retracted. Observed on staging after the recovery fix
    landed: the turn ran fine but the 400 card stayed above it.
    """
    sent: list[dict[str, object]] = []
    edited: list[object] = []
    deleted: list[object] = []

    async def _send(**kwargs: object) -> object:
        sent.append(kwargs)
        return "answer-message"

    async def _edit(ref: object, **kwargs: object) -> None:
        edited.append((ref, kwargs))

    async def _delete(ref: object) -> None:
        deleted.append(ref)

    lifecycle = DiscordTurnLifecycle(
        send=_send,
        edit=_edit,
        delete=_delete,
        agent_name="content-daimon",
        model_id="claude-sonnet-5",
        adopt_message_ref="failed-attempt-message",
    )

    assert lifecycle.message_ref == "failed-attempt-message"

    await lifecycle.on_terminal_success(_make_success_state())

    assert [_answer(kwargs) for kwargs in sent] == ["Hello response"], "only the answer posts"
    assert {ref for ref, _ in edited} == {"failed-attempt-message"}, (
        "every card write must target the failed attempt's message, overwriting its error card"
    )
    assert deleted == ["failed-attempt-message"], "and that card goes once the answer is up"


# ---------------------------------------------------------------------------
# Unprompted turns: silent until the agent actually speaks
# ---------------------------------------------------------------------------


def _make_unprompted_lifecycle() -> tuple[
    DiscordTurnLifecycle, list[dict[str, Any]], list[tuple[Any, dict[str, Any]]], list[Any]
]:
    """Recorder lifecycle for an organic-thread-participation turn.

    Returns (lifecycle, sends, edits, deletes).
    """
    sends: list[dict[str, Any]] = []
    edits: list[tuple[Any, dict[str, Any]]] = []
    deletes: list[Any] = []

    async def fake_send(**kwargs: Any) -> object:
        sends.append(kwargs)
        return _SENTINEL_REF

    async def fake_edit(ref: Any, **kwargs: Any) -> None:
        edits.append((ref, kwargs))

    async def fake_delete(ref: Any) -> None:
        deletes.append(ref)

    lc = DiscordTurnLifecycle(
        send=fake_send,
        edit=fake_edit,
        delete=fake_delete,
        agent_name="test-agent",
        model_id="claude-sonnet-4-6",
        unprompted=True,
    )
    return lc, sends, edits, deletes


class TestUnpromptedTurn:
    async def test_post_initial_posts_nothing(self) -> None:
        """Nobody asked, so the thinking card does not go up before the turn."""
        lc, sends, edits, _ = _make_unprompted_lifecycle()

        await lc.post_initial()

        assert sends == [] and edits == [], "an unprompted turn announces nothing up front"

    async def test_a_turn_that_ends_empty_leaves_nothing_behind(self) -> None:
        """No text and no tool activity: no card, and no 'Turn cancelled.' notice."""
        lc, sends, edits, deletes = _make_unprompted_lifecycle()

        await lc.post_initial()
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        await lc.on_terminal_success(TurnState())

        assert sends == [], "thinking alone is not something to say"
        assert edits == [], "there is no card to edit into 'Turn cancelled.'"
        assert deletes == [], "nothing was posted, so nothing needs deleting"
        assert lc.was_answered is False, "a silent turn did not answer"

    async def test_a_card_posted_before_a_silent_end_is_deleted(self) -> None:
        """Text that streams and then vanishes (a cancel) takes its card with it."""
        lc, sends, _, deletes = _make_unprompted_lifecycle()

        await lc.on_sse_event(_message_event("thinking out loud"))
        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="partial")]))
        await lc.on_terminal_success(TurnState())

        assert len(sends) == 1, "the card went up while there was content"
        assert deletes == [_SENTINEL_REF], "the card is removed once the turn says nothing"
        assert lc.final_message_id is None, "a deleted card is not a watermark"

    async def test_failed_delete_keeps_card_intent_recoverable(self) -> None:
        lc, sends, _, _ = _make_unprompted_lifecycle()

        async def fail_delete(_message: object) -> None:
            raise discord.HTTPException(
                types.SimpleNamespace(status=503, reason="Service Unavailable"),
                "delete unavailable",
            )

        lc._delete = fail_delete  # pyright: ignore[reportPrivateUsage]
        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="partial")]))
        await lc.on_terminal_success(TurnState())

        assert len(sends) == 1
        assert lc.card_discard_failed
        assert lc._card_message_ref is _SENTINEL_REF  # pyright: ignore[reportPrivateUsage]

    async def test_missing_delete_does_not_mark_card_discard_failed(self) -> None:
        lc, _, _, _ = _make_unprompted_lifecycle()

        async def missing_delete(_message: object) -> None:
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="Not Found"),
                {"code": 10008, "message": "Unknown Message"},
            )

        lc._delete = missing_delete  # pyright: ignore[reportPrivateUsage]
        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="partial")]))
        await lc.on_terminal_success(TurnState())

        assert not lc.card_discard_failed

    async def test_missing_webhook_delete_keeps_card_intent_recoverable(self) -> None:
        lc, _, _, _ = _make_unprompted_lifecycle()

        async def missing_webhook(_message: object) -> None:
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="Not Found"),
                {"code": 10015, "message": "Unknown Webhook"},
            )

        lc._delete = missing_webhook  # pyright: ignore[reportPrivateUsage]
        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="partial")]))
        await lc.on_terminal_success(TurnState())

        assert lc.card_discard_failed

    async def test_client_delete_failure_keeps_card_intent_recoverable(self) -> None:
        lc, _, _, _ = _make_unprompted_lifecycle()

        async def fail_delete(_message: object) -> None:
            raise discord.ClientException("cannot delete")

        lc._delete = fail_delete  # pyright: ignore[reportPrivateUsage]
        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="partial")]))
        await lc.on_terminal_success(TurnState())

        assert lc.card_discard_failed

    async def test_a_tool_trail_with_no_answer_is_removed_too(self) -> None:
        """Tools ran, nothing was said: a mention would keep the done card, an
        unprompted turn deletes it, since nobody watched those tools run."""
        lc, sends, edits, deletes = _make_unprompted_lifecycle()
        tool_only = TurnState(content=[_tool_use_block(id="tu_1", name="bash", input={})])

        await lc.on_render(tool_only)
        await lc.on_terminal_success(tool_only)

        assert len(sends) == 1, "the card went up when the tool ran"
        assert deletes == [_SENTINEL_REF], "no final answer means the card comes down"
        assert not any("content" in kwargs for kwargs in edits), "no 'done' state is left behind"
        assert lc.was_answered is False, "a tool trail is not an answer to an unasked question"

    async def test_the_card_appears_once_content_arrives(self) -> None:
        """The first render carrying real output is what posts the card."""
        lc, sends, _, _ = _make_unprompted_lifecycle()

        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        assert sends == [], "thinking is not content"

        await lc.on_render(TurnState(content=[_tool_use_block(id="tu_1", name="bash", input={})]))

        assert len(sends) == 1, "tool activity is visible work, so the card goes up"
        assert _card(sends[0]).title == "Working on it…", "the post carries the activity card"

    async def test_every_send_suppresses_the_notification(self) -> None:
        """`silent=True` is Discord's suppress-notification flag: no ping for a reply
        nobody asked for."""
        lc, sends, _, _ = _make_unprompted_lifecycle()

        await lc.on_render(TurnState(content=[TextBlock(kind="text", text="here it is")]))
        await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text="x" * 3000)]))

        assert sends, "the turn spoke, so it posted"
        assert all(kwargs.get("silent") is True for kwargs in sends), (
            "every message an unprompted turn sends is silent"
        )

    async def test_a_mention_turn_keeps_sending_with_no_silent_flag(self) -> None:
        """The mention path is unchanged: no silent kwarg, card up front."""
        lc, sends, _ = _make_lifecycle()

        await lc.post_initial()

        assert len(sends) == 1, "a mention still gets its thinking card immediately"
        assert "silent" not in sends[0], "mention turns notify as they always have"


class TestDegradedTurnReply:
    """A failed MCP server never adds text to the reply: the agent is told next turn."""

    @staticmethod
    def _failure() -> McpServerFailure:
        return McpServerFailure(
            server_name="notion",
            error_type="mcp_authentication_failed_error",
            message="access forbidden",
            retry_status="exhausted",
        )

    async def test_terminal_success_reply_is_exactly_the_agents_text(self) -> None:
        lc, _sends, edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        state = TurnState(
            content=[TextBlock(kind="text", text="Here is the board.")],
            mcp_failures=(self._failure(),),
        )
        await lc.on_terminal_success(state)

        assert _answer(_sends[-1]) == "Here is the board.", (
            "no system line is appended to the reply, only the summary"
        )
        assert lc.was_answered, "a degraded turn still counts as answered"

    async def test_tool_only_turn_posts_no_notice(self) -> None:
        lc, sends, _edits = _make_lifecycle()
        await lc.on_sse_event(_thinking_event())
        state = TurnState(
            content=[_tool_use_block(id="tu_1", name="bash", input={})],
            mcp_failures=(self._failure(),),
        )
        await lc.on_terminal_success(state)

        assert not [s for s in sends if "notion" in str(s.get("content", ""))], (
            "a tool-only turn posts no line about the dropped server"
        )


async def test_completion_ping_when_answer_tags_many_then_only_the_requester_pings():
    lifecycle, sends, _ = _make_lifecycle(notify_on_completion=True)
    await lifecycle.post_initial()
    tags = " ".join(f"<@{900 + i}>" for i in range(8))
    await lifecycle.on_terminal_success(_make_success_state(f"{tags} done"))
    assert sends[-1]["allowed_mentions"].to_dict()["users"] == [123], "the answer's tags stay text"


async def test_completion_ping_posts_fresh_answer_and_limits_mentions():
    lifecycle, sends, edits = _make_lifecycle(notify_on_completion=True)
    await lifecycle.post_initial()
    await lifecycle.on_terminal_success(_make_success_state("Done <@456> @everyone"))
    assert len(sends) == 2
    assert _answer(sends[-1]) == "<@123> Done <@456> @everyone"
    mentions = sends[-1]["allowed_mentions"].to_dict()
    assert mentions["users"] == [123]
    assert "everyone" not in mentions["parse"]
    assert "roles" not in mentions["parse"]
    assert not any(e.get("content") == sends[-1]["content"] for _, e in edits)


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("managed", [False, True])
async def test_reactions_replace_accepted_after_success(enabled, managed):
    calls = []

    class Trigger:
        guild = types.SimpleNamespace(me=object())

        async def add_reaction(self, emoji):
            calls.append(("add", emoji))

        async def remove_reaction(self, emoji, user):
            calls.append(("remove", emoji))

    async def send(**kwargs):
        return _SENTINEL_REF

    async def edit(ref, **kwargs):
        pass

    lifecycle = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test",
        model_id="claude-sonnet-4-6",
        trigger_message=Trigger(),
        notify_on_completion=enabled,
        acknowledgment_managed=managed,
    )
    await lifecycle.on_acknowledgment("accepted")
    await lifecycle.on_terminal_success(_make_success_state())
    await lifecycle.on_acknowledgment("done")
    expected = [("add", "✅")] if managed else [("add", "👀"), ("add", "✅"), ("remove", "👀")]
    assert calls == (expected if enabled else [])


async def test_completion_preserves_original_card_id():
    refs = iter([types.SimpleNamespace(id=1000), types.SimpleNamespace(id=1001)])

    async def send(**kwargs):
        return next(refs)

    async def edit(ref, **kwargs):
        pass

    lifecycle = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test",
        model_id="claude-sonnet-4-6",
        requester_id=123,
        notify_on_completion=True,
    )
    await lifecycle.post_initial()
    await lifecycle.on_terminal_success(_make_success_state())
    assert lifecycle.card_message_id == "1000"
    assert lifecycle.final_message_id == "1001"


@pytest.mark.parametrize("notify", [False, True])
async def test_final_table_is_attached_to_answer(notify):
    lifecycle, sends, edits = _make_lifecycle(render_tables=True, notify_on_completion=notify)
    await lifecycle.post_initial()
    await lifecycle.on_terminal_success(
        _make_success_state("| Name | Value |\n| --- | ---: |\n| Example | 42 |")
    )
    answer = sends[-1]
    assert "| ---" not in answer["content"] and "table-1.png" not in answer["content"]
    assert len(answer["files"]) == 1
    assert answer["files"][0].fp.read(8) == b"\x89PNG\r\n\x1a\n"
    assert len(sends) == 2, "the card, then the answer under it, pinged or not"


@pytest.mark.parametrize("status", [403, 413, 500])
@pytest.mark.parametrize("notify", [False, True])
async def test_rejected_table_upload_retries_original_answer_as_text(status, notify):
    from daimon.adapters.discord.split import split_for_discord_safe
    from structlog.testing import capture_logs

    delivered = []
    attempts = []
    ref = types.SimpleNamespace(id=1000)

    def reject_upload(kwargs):
        attempts.append(kwargs)
        if kwargs.get("attachments") or kwargs.get("files"):
            response = types.SimpleNamespace(status=status, reason="Rejected upload")
            error = discord.Forbidden if status == 403 else discord.HTTPException
            raise error(response, "upload rejected")

    async def send(**kwargs):
        reject_upload(kwargs)
        if "content" in kwargs:
            delivered.append(kwargs)
        return ref

    async def edit(message, **kwargs):
        reject_upload(kwargs)
        if "content" in kwargs:
            delivered.append(kwargs)

    lifecycle = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        render_tables=True,
        agent_name="test",
        model_id="claude-sonnet-4-6",
        notify_on_completion=notify,
        requester_id=123,
    )
    text = (
        "| Name | Value |\n| --- | ---: |\n| Example | [Open](https://example.com/) |\n\n"
        + "Tail. " * 500
    )
    await lifecycle.post_initial()
    with capture_logs() as logs:
        await lifecycle.on_terminal_success(_make_success_state(text))
    delivered = [part for part in delivered if part["content"] in _posted([part])]
    assert [_answer(part) for part in delivered] == split_for_discord_safe(
        ("<@123>\n" if notify else "") + text, limit=ANSWER_CHUNK_LIMIT
    )
    assert _card(delivered[-1]).footer is not None, "the last chunk carries the summary"
    assert all("attachments" not in part and "files" not in part for part in delivered)
    assert all(part["allowed_mentions"].to_dict()["parse"] == [] for part in delivered)
    assert (
        sum(bool(attempt.get("attachments") or attempt.get("files")) for attempt in attempts) == 1
    )
    assert any(
        "- [Example](<https://example.com/>)" in (part.get("content") or "") for part in attempts
    )
    assert delivered[0]["allowed_mentions"].to_dict().get("users", []) == ([123] if notify else [])
    assert any(entry["event"] == "turn.table_delivery_failed" for entry in logs)
    assert lifecycle.was_answered


@pytest.mark.asyncio
async def test_terminal_footer_shows_an_active_channel_budgets_remainder(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("12.50"))
    await make_channel_budget(
        db_session, tenant=tenant, channel_id="C1", window="total", limit_usd=Decimal("5")
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("-1.25"), channel_id="C1")
    await make_channel_budget(
        db_session,
        tenant=tenant,
        channel_id="C2",
        window="total",
        starts_at=datetime.now(UTC) + timedelta(days=1),
    )
    await db_session.commit()

    footers: dict[str | None, str] = {}
    for channel in ("C1", "C2", "C3", None):
        lc, _sends, edits = _make_lifecycle(
            sessionmaker=db_session_factory, tenant_id=tenant.id, budget_channel_id=channel
        )
        await lc.on_sse_event(_thinking_event())
        await lc.on_render(TurnState())
        await lc.on_terminal_success(_make_success_state())
        footers[channel] = _terminal_footer(edits, _sends)
    assert footers["C1"].endswith(f"{GAP}$3.75 left"), "the budget's remainder"
    for channel in ("C2", "C3", None):
        assert footers[channel].endswith(f"{GAP}$11.25 left"), (
            f"{channel}: an inactive or missing budget shows the tenant balance"
        )


@pytest.mark.asyncio
async def test_answer_keeps_the_channel_budget_footer_on_the_visible_message(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    await make_channel_budget(
        db_session, tenant=tenant, channel_id="C1", window="total", limit_usd=Decimal("25")
    )
    await db_session.commit()
    lc, _sends, edits = _make_lifecycle(
        sessionmaker=db_session_factory, tenant_id=tenant.id, budget_channel_id="C1"
    )
    await lc.post_initial()
    await lc.on_terminal_success(_make_success_state())

    assert _terminal_footer(edits, _sends).endswith(f"{GAP}$25.00 left")
    final = _card(_sends[-1])
    assert final.description == "Hello response"
    assert final.footer is not None and final.footer.endswith(f"{GAP}$25.00 left"), (
        "the answer carries the budget's summary line"
    )


@pytest.mark.parametrize("ending", ["answer", "tool_only", "failure"])
async def test_a_late_debit_edits_the_summary_where_it_sits(ending: str) -> None:
    """A plain answer stays plain text; a finished card (Done., an error) stays a card."""
    lc, _sends, edits = _make_lifecycle()
    await lc.on_render(TurnState())
    if ending == "answer":
        await lc.on_terminal_success(_make_success_state())
    elif ending == "tool_only":
        tool = _tool_use_block(id="tu_1", name="bash", input={}, status="complete")
        await lc.on_terminal_success(TurnState(content=[tool]))
    else:
        await lc.on_terminal_failure(TurnState(), RuntimeError("boom"))

    assert await lc._show_late_debit(0.5)  # pyright: ignore[reportPrivateUsage]
    _ref, debit = edits[-1]
    assert (_card(debit).footer or "").endswith(f"{GAP}$0.5 used"), "the debit shows"
    if ending == "answer":
        assert debit["content"].startswith("Hello response\n-# "), "the answer's own text"
        assert "view" not in debit, "an answer is never edited into a card"
    else:
        assert _is_card(debit) and not _has_stop(debit), "a card is edited as a card"
        opening = "Done." if ending == "tool_only" else "<@123>\n**Something went wrong.**"
        assert _shown(debit).startswith(opening), "the card keeps its words and its mention"


@pytest.mark.parametrize("missing_at", ["render", "terminal"])
@pytest.mark.parametrize("render_tables", [False, True])
async def test_missing_card_is_replaced_before_answer_delivery(missing_at, render_tables):
    """A card deleted mid-turn is replaced once; the answer then posts under the replacement."""
    from structlog.testing import capture_logs

    sent = []
    replacements = []
    refs = iter([types.SimpleNamespace(id=message_id) for message_id in (1000, 1001, 1002)])
    clock = [0.0]
    missing = [False]
    terminal_writes = [0]

    async def send(**kwargs):
        ref = next(refs)
        sent.append((ref, kwargs))
        return ref

    async def edit(ref, **kwargs):
        # The first terminal write is the card's flush; the answer is a send after it.
        terminal_writes[0] += lifecycle._terminal
        flush = terminal_writes[0] == 1
        is_target = (missing_at == "render" and not lifecycle._terminal) or (
            missing_at == "terminal" and lifecycle._terminal and flush
        )
        if is_target and not missing[0]:
            missing[0] = True
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="Not Found"),
                {"code": 10008, "message": "Unknown Message"},
            )
        ref.kwargs = kwargs

    async def record_replacement(ref):
        replacements.append(ref.id)

    lifecycle = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        agent_name="test",
        model_id="claude-sonnet-4-6",
        clock=lambda: clock[0],
        on_replacement=record_replacement,
        render_tables=render_tables,
    )
    text = (
        "| Name | Value |\n| --- | ---: |\n| Example | 42 |"
        if render_tables
        else "Complete answer."
    )
    with capture_logs() as logs:
        await lifecycle.post_initial()
        clock[0] = 11.0
        await lifecycle.on_render(_make_success_state(text))
        await lifecycle.on_terminal_success(_make_success_state(text))
    assert len(sent) == 3, "replace the missing card once, then the answer; no error"
    assert replacements == [1001], "record the replacement for reply routing"
    replacement = sent[1][1]
    assert isinstance(replacement["view"], discord.ui.LayoutView), "the replacement is a card"
    assert "content" not in replacement and "embeds" not in replacement
    assert lifecycle.final_message_id == lifecycle.feedback_message_id == "1002"
    assert lifecycle.card_message_id == "1000", "retire the original durable card intent"
    assert lifecycle.was_answered
    answer = sent[-1][1]
    if not render_tables:
        assert text in answer["content"]
    assert _card(answer).footer is not None, "the answer keeps its summary"
    assert "embeds" not in answer and "view" not in answer, "a plain new message"
    if render_tables:
        assert answer["files"][0].filename == "table-1.png"
    assert any(
        entry["event"] == "turn.message_missing" and not entry["delivered"] for entry in logs
    )


async def test_missing_message_after_answer_delivery_is_a_logged_noop():
    from structlog.testing import capture_logs

    sent = []
    missing = [False]
    ref = types.SimpleNamespace(id=1000)

    async def send(**kwargs):
        sent.append(kwargs)
        return ref

    async def edit(message, **kwargs):
        if missing[0]:
            raise discord.NotFound(
                types.SimpleNamespace(status=404, reason="Not Found"),
                {"code": 10008, "message": "Unknown Message"},
            )

    lifecycle = DiscordTurnLifecycle(
        send=send, edit=edit, agent_name="test", model_id="claude-sonnet-4-6"
    )
    await lifecycle.post_initial()
    await lifecycle.on_terminal_success(_make_success_state())
    missing[0] = True
    with capture_logs() as logs:
        await lifecycle.edit_card(content="Late edit.")
    assert len(sent) == 2, "a stale edit must not duplicate an already delivered answer"
    assert any(entry["event"] == "turn.message_missing" and entry["delivered"] for entry in logs)


@pytest.mark.parametrize("code,status", [(10015, 404), (50013, 403), (0, 500)])
async def test_other_discord_edit_errors_still_propagate(code, status):
    lc, sends, _ = _make_lifecycle()
    await lc.post_initial()

    async def edit(ref, **kwargs):
        raise discord.HTTPException(
            types.SimpleNamespace(status=status, reason="Failure"),
            {"code": code, "message": "Failure"},
        )

    lc._edit = edit
    with pytest.raises(discord.HTTPException):
        await lc.on_terminal_success(_make_success_state())
    assert len(sends) == 1


async def test_setup_notice_replaces_a_deleted_initial_card():
    sent = []
    refs = iter([types.SimpleNamespace(id=1000), types.SimpleNamespace(id=1001)])

    async def send(**kwargs):
        sent.append(kwargs)
        return next(refs)

    async def edit(message, **kwargs):
        raise discord.NotFound(
            types.SimpleNamespace(status=404, reason="Not Found"),
            {"code": 10008, "message": "Unknown Message"},
        )

    lifecycle = DiscordTurnLifecycle(
        send=send, edit=edit, agent_name="test", model_id="claude-sonnet-4-6"
    )
    await lifecycle.post_initial()
    await lifecycle.edit_card(content="Send your message again.", embed=None, view=None)
    assert sent[-1] == {"content": "Send your message again."}
    assert lifecycle.final_message_id == "1001"


@pytest.mark.parametrize(
    ("status", "title", "next_step"),
    [
        (503, "Daimon's AI service failed on this reply.", "@mention Daimon to try again."),
        (529, "Daimon's AI service is busy.", "Try again in a minute."),
    ],
)
async def test_terminal_overload_is_plain_and_allows_for_later_file_delivery(
    status: int, title: str, next_step: str
) -> None:
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())
    from anthropic import APIStatusError

    error = APIStatusError(
        message="{'type': 'error', 'request_id': 'req_private', 'message': 'Overloaded'}",
        response=httpx.Response(status, request=httpx.Request("POST", "https://api.anthropic.com")),
        body={"request_id": "req_private"},
    )
    await lc.on_terminal_failure(
        TurnState(termination=TerminationReason.UPSTREAM), TurnError(kind="upstream", cause=error)
    )
    card = _card(edits[-1][1])
    text = card.content
    assert card.title == title
    assert card.description.startswith(next_step)
    assert "req_private" not in text
    assert "Ref " in text
    assert "tool calls" not in text
    assert "error'" not in text


@pytest.mark.parametrize("wrapped", [False, True])
async def test_terminal_failure_keeps_authored_setup_guidance(wrapped: bool) -> None:
    lc, _, edits = _make_lifecycle()
    await lc.on_render(TurnState())
    copy = "This turn's setup context expired. Mention me again to continue."
    error: Exception = UserFacingError(copy)
    if wrapped:
        error = TurnError(kind="connection_lost", cause=error)
    await lc.on_terminal_failure(TurnState(), error)
    card = _card(edits[-1][1])
    assert card.description.startswith(
        "@mention Daimon to ask what it finished." if wrapped else "@mention Daimon to try again."
    )
    assert "Try again in a minute" not in card.content
    assert "request id" not in card.content


async def test_ended_only_once_the_terminal_render_reached_discord() -> None:
    """`ended` stays False when the terminal edit fails, so the card can still be ended."""
    lc, _, _ = _make_lifecycle()
    await lc.on_render(TurnState())
    assert not lc.ended

    async def failing_edit(ref: Any, **kwargs: Any) -> None:
        raise discord.HTTPException(types.SimpleNamespace(status=500, reason="x"), "edit failed")  # pyright: ignore[reportArgumentType]

    lc._edit = failing_edit  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(discord.HTTPException):
        await lc.on_terminal_failure(TurnState(), Exception("boom"))
    assert not lc.ended, "the pending card is still on screen"


async def test_ended_after_a_terminal_render() -> None:
    lc, _, _ = _make_lifecycle()
    await lc.on_render(TurnState())
    await lc.on_terminal_failure(TurnState(), Exception("boom"))
    assert lc.ended


@pytest.mark.parametrize("notify", [False, True])
async def test_r20_captured_final_markup_flood_is_one_notice(notify):
    capture = json.loads(
        (Path(__file__).parent / "fixtures/r20-tool-markup-flood.json").read_text()
    )
    text = capture["repeated_message"] * capture["repeat_count"] + capture["tail"]
    thread = _VisibleThread()
    lc = DiscordTurnLifecycle(
        send=thread.send,
        edit=thread.edit,
        delete=thread.delete,
        agent_name="test",
        model_id="claude-haiku-5-5",
        notify_on_completion=notify,
        requester_id=123,
    )
    await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text=text)]))
    cards = [_card({"content": m.content}) for m in thread.messages.values() if m.content]
    assert len(cards) == 1, "one error card is the whole notice"
    assert cards[0].title == "The model returned tool-call markup without an answer."
    assert "<invoke_fleet_check>" not in cards[0].content, "the markup is never shown"


async def test_repeated_and_markup_sealed_blocks_do_not_post():
    lc, sends, _ = _make_lifecycle()
    answer = "Useful prose. " * 50
    state = TurnState()
    for index, text in enumerate(
        [answer, answer, "<invoke_fleet_check>\n</invoke_fleet_check>" * 30]
    ):
        state.content.extend(
            [
                TextBlock(kind="text", text=text),
                _tool_use_block(id=str(index), name="bash", input={}),
            ]
        )
        await lc.on_render(state)
    await lc.on_terminal_success(state)
    assert _posted(sends) == [answer]


@pytest.mark.parametrize("sealed_count", [0, 1, 3])
async def test_different_files_with_the_same_label_are_shown(sealed_count: int) -> None:
    lc, sends, _ = _make_lifecycle()
    label = "Report " + "x" * 500
    state = TurnState()
    for index, name in enumerate(("jan.pdf", "feb.pdf", "feb.pdf")):
        state.content.append(TextBlock(kind="text", text=f"[{label}](/workspace/outputs/{name})\n"))
        if index < sealed_count:
            state.content.append(_tool_use_block(id=str(index), name="bash", input={}))
            await lc.on_render(state)
    await lc.on_terminal_success(state)
    shown = "\n".join(_posted(sends))
    assert shown.count(label) == 2
    assert "/workspace/" not in shown


@pytest.mark.parametrize("failure", [False, True])
async def test_sealed_flood_caps_actual_messages_and_attaches_all_excess(failure):
    lc, sends, edits = _make_lifecycle()
    state = TurnState()
    answers = [f"Answer {i}: " + "x" * 600 for i in range(10)]
    with structlog.testing.capture_logs() as logs:
        for index, text in enumerate(answers):
            state.content.extend(
                [
                    TextBlock(kind="text", text=text),
                    _tool_use_block(id=str(index), name="bash", input={}),
                ]
            )
            await lc.on_render(state)
        state.content.append(TextBlock(kind="text", text="Final answer."))
        if failure:
            await lc.on_terminal_failure(state, RuntimeError("failed"))
        else:
            await lc.on_terminal_success(state)
    posted = _posted(sends)
    assert posted[:4] == answers[:4]
    if failure:
        assert len(posted) == 4, "the error card carries the notice"
        final = edits[-1][1]
        shown, files = _shown(final), final["attachments"]
        assert _card_files(final) == ["attachment://answer.txt"], "a card shows a file by item"
    else:
        assert len(posted) == 5, "the notice is the answer, under the card"
        final = sends[-1]
        shown, files = final["content"], final["files"]
    assert "answer.txt" in shown
    attached = files[0].fp.read().decode()
    assert all(answer in attached for answer in answers[4:])
    if not failure:
        assert "Final answer." in attached
    assert sum(x["event"] == "turn.answer_message_limit" for x in logs) == 1

    assert await lc._show_late_debit(0.5)  # pyright: ignore[reportPrivateUsage]
    debit = edits[-1][1]
    assert (_card(debit).footer or "").endswith(f"{GAP}$0.5 used"), "the late debit shows"
    assert "answer.txt" in (_shown(debit) if failure else debit["content"]), "the notice stays"
    if failure:
        assert _card_files(debit) == ["attachment://answer.txt"], "the card still offers the file"
        assert "attachments" not in debit, "the file already up is kept, not uploaded again"


@pytest.mark.parametrize("notify", [False, True])
async def test_long_final_answer_is_attached_instead_of_flooding(notify):
    thread = _VisibleThread()
    files = []

    async def send(**kwargs):
        files.extend(kwargs.get("files", []))
        return await thread.send(**kwargs)

    async def edit(ref, **kwargs):
        files.extend(kwargs.get("attachments", []))
        await thread.edit(ref, **kwargs)

    lc = DiscordTurnLifecycle(
        send=send,
        edit=edit,
        delete=thread.delete,
        agent_name="test",
        model_id="claude-haiku-5-5",
        notify_on_completion=notify,
        requester_id=123,
    )
    text = "A long useful answer. " * 1000
    await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text=text)]))
    assert len(thread.messages) == 1
    assert files[0].filename == "answer.txt"
    assert text in files[0].fp.read().decode()


async def test_answer_message_cap_decides_inline_or_attached():
    """Seven chunks stay inline under a cap of 10 and become answer.txt under the default 5."""
    text = " ".join(["word"] * 3600)  # about 18000 characters: seven chunks
    for cap, attached in ((10, False), (5, True)):
        lc, sends, edits = _make_lifecycle(answer_message_cap=cap)
        await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text=text)]))
        posted = _posted(sends)
        with_file = [kwargs for kwargs in sends if kwargs.get("files")]
        assert bool(with_file) == attached, f"answer.txt only past the cap of {cap}"
        if attached:
            assert posted == [with_file[0]["content"]], "the whole answer moves to the file"
        else:
            assert len(posted) >= 6, f"the answer stays inline under a cap of {cap}"


async def test_sealed_posts_shrink_the_answer_message_budget():
    """Two sealed posts leave room for 3 of a cap of 5: a 4-chunk final answer is attached."""
    text = " ".join(["word"] * 1700)  # about 8500 characters: four chunks
    for sealed, attached in ((0, False), (2, True)):
        lc, sends, edits = _make_lifecycle(answer_message_cap=5)
        state = TurnState()
        for index in range(sealed):
            state.content.extend(
                [
                    TextBlock(kind="text", text=f"Step {index}: " + "x" * 600),
                    ToolUseBlock(
                        kind="tool_use",
                        id=str(index),
                        type="agent.tool_use",
                        name="bash",
                        input={},
                    ),
                ]
            )
            await lc.on_render(state)
        state.content.append(TextBlock(kind="text", text=text))
        await lc.on_terminal_success(state)
        with_file = [kwargs for kwargs in sends if kwargs.get("files")]
        assert bool(with_file) == attached, f"{sealed} sealed posts and a four-chunk answer"


async def test_huge_sealed_block_is_deferred_without_using_message_budget():
    lc, sends, edits = _make_lifecycle()
    text = "Useful prose. " * 1000
    state = _sealed_state(text, trailing="Final answer.")
    await lc.on_render(state)
    assert not _posted(sends)
    await lc.on_terminal_success(state)
    assert text in sends[-1]["files"][0].fp.read().decode()


@pytest.mark.parametrize(
    "text",
    [
        "Here is an example: <invoke_fleet_check></invoke_fleet_check>",
        "<p>Normal HTML prose</p>",
        "a < b and c > d",
    ],
)
async def test_markup_filter_preserves_prose_and_examples(text):
    lc, sends, _ = _make_lifecycle()
    await lc.on_terminal_success(TurnState(content=[TextBlock(kind="text", text=text)]))
    assert _answer(sends[-1]) == text


async def test_consecutive_final_blocks_collapse_but_distinct_answers_survive():
    lc, sends, _ = _make_lifecycle()
    await lc.on_terminal_success(
        TurnState(
            content=[
                TextBlock(kind="text", text="First.\n"),
                TextBlock(kind="text", text="First.\n"),
                TextBlock(kind="text", text="Second."),
            ]
        )
    )
    assert _answer(sends[-1]) == "First.\nSecond."


async def test_final_response_preserves_whitespace_between_distinct_blocks():
    lc, sends, _ = _make_lifecycle()
    await lc.on_terminal_success(
        TurnState(
            content=[
                TextBlock(kind="text", text="Hello"),
                TextBlock(kind="text", text=" "),
                TextBlock(kind="text", text="world."),
            ]
        )
    )
    assert _answer(sends[-1]) == "Hello world."


def _repeated_run_state() -> tuple[TurnState, str]:
    """An answer of two messages, sealed by a tool call, then said again after it."""
    first = "First part of the answer. " * 12
    second = "Second part of the answer. " * 12
    tool = ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={})
    messages = [TextBlock(kind="text", text=first + second)]
    return TurnState(content=[*messages, tool, *messages]), first.strip()


async def test_an_answer_repeated_after_a_tool_is_not_posted_twice():
    lc, sends, edits = _make_lifecycle()
    state, first = _repeated_run_state()
    await lc.on_render(state)
    await lc.on_terminal_success(state)
    posted = _posted(sends)
    posted += [e[1]["content"] for e in edits if e[1].get("content")]
    assert sum(text.count(first) for text in posted) == 1, "the repeated answer posts once"


async def test_overflow_cancel_shows_stopped_on_the_card_not_in_the_text():
    lc, sends, _ = _make_lifecycle()
    state = TurnState(
        content=[TextBlock(kind="text", text="Useful answer. " * 1000)],
        termination=TerminationReason.INTERRUPTED,
    )
    await lc.on_terminal_success(state)
    last = sends[-1]
    notice, stop = last["content"].split("\n\n**Stopped.**\n")
    assert notice == "Additional output was combined into the attached answer.txt."
    assert stop.startswith("Send a message to start again."), "the stop follows the notice"
    assert len(last["content"]) <= 2000
    assert "Stopped." not in last["files"][0].fp.read().decode()


async def test_unprompted_markup_only_output_stays_silent():
    lc, sends, edits, _ = _make_unprompted_lifecycle()
    await lc.on_terminal_success(
        TurnState(
            content=[
                TextBlock(kind="text", text="<invoke_fleet_check></invoke_fleet_check>" * 100),
            ]
        )
    )
    assert not sends and not edits
    assert not lc.was_answered


async def test_overflow_keeps_fallback_identity_on_the_visible_notice():
    lc, sends, edits = _make_lifecycle()
    lc._fallback_active = lambda: True
    await lc.on_terminal_success(
        TurnState(content=[TextBlock(kind="text", text="Answer. " * 2000)])
    )
    visible = sends[-1]["content"]
    assert visible.startswith("-# test-agent\n")
    assert "answer.txt" in visible
    assert len(visible) <= 2000
    assert _posted(sends) == [visible], "the notice is the one message"


@pytest.mark.parametrize(("rows", "sealed"), [(99, 0), (14, 4)])
async def test_rendered_table_expansion_respects_answer_budget(rows: int, sealed: int):
    from daimon.adapters.discord.split import split_for_discord_safe
    from daimon.adapters.discord.tables import render_discord_tables

    host = "a" * 52 + ".example"
    text = "| Link |\n| --- |\n" + "\n".join(
        f"| https://{host}/results/{index:02} |" for index in range(rows)
    )
    cap = 5
    remaining = cap - sealed
    assert len(split_for_discord_safe(text, limit=ANSWER_CHUNK_LIMIT)) == remaining
    rendered, files = await render_discord_tables(text, enabled=True)
    assert rendered.count(f"- [{host}](<https://") == rows
    rendered_count = len(
        split_for_discord_safe(rendered, limit=ANSWER_CHUNK_LIMIT, keep_table_links=True)
    )
    assert rendered_count > remaining
    if sealed:
        assert rendered_count <= cap
    for file in files:
        file.close()
        file.fp.close()

    lc, sends, _ = _make_lifecycle(render_tables=True, answer_message_cap=cap)
    await lc.post_initial()
    state = TurnState()
    for index in range(sealed):
        state.content.extend(
            [
                TextBlock(kind="text", text=f"Answer {index}. " + "x" * 600),
                ToolUseBlock(
                    kind="tool_use", id=str(index), type="agent.tool_use", name="bash", input={}
                ),
            ]
        )
    state.content.append(TextBlock(kind="text", text=text))
    created: list[discord.File] = []
    init_file = discord.File.__init__

    def track_file(file, *args, **kwargs):
        init_file(file, *args, **kwargs)
        created.append(file)

    with patch.object(discord.File, "__init__", autospec=True, side_effect=track_file):
        await lc.on_terminal_success(state)
    assert len(_posted(sends)) == sealed + 1
    assert "answer.txt" in sends[-1]["content"]
    [file] = sends[-1]["files"]
    assert file.filename == "answer.txt"
    assert file.fp.read().decode() == text
    [picture] = [attachment for attachment in created if attachment.filename == "table-1.png"]
    assert picture.fp.closed


async def test_table_links_stay_whole_when_one_row_spans_messages():
    length = ANSWER_CHUNK_LIMIT // 2 + 20
    first = "https://example.com/" + "a" * length
    second = "https://example.org/" + "b" * length
    text = f"| Name | Guide | Reference |\n| --- | --- | --- |\n| Atlas | {first} | {second} |"
    lc, sends, _ = _make_lifecycle(render_tables=True)
    await lc.post_initial()
    await lc.on_terminal_success(_make_success_state(text))
    first_post, second_post = _posted(sends)
    assert f"- [Atlas](<{first}>)" in first_post
    assert f"[Reference](<{second}>)" in second_post
    assert sends[1]["files"][0].filename == "table-1.png"


@pytest.mark.parametrize("extra", [0, 1])
async def test_table_link_too_long_for_a_message_uses_answer_file(extra: int):
    base = "https://example.com/"
    address = base + "a" * (ANSWER_CHUNK_LIMIT - len(f"[Atlas](<{base}>)") + extra)
    text = f"| Name | Guide |\n| --- | --- |\n| Atlas | [Open]({address}) |"
    lc, sends, _ = _make_lifecycle(render_tables=True)
    await lc.post_initial()
    await lc.on_terminal_success(_make_success_state(text))
    assert len(_posted(sends)) == 1
    [file] = sends[-1]["files"]
    assert file.filename == "answer.txt"
    assert file.fp.read().decode() == text


@pytest.mark.parametrize("ending", ["success", "failure"])
async def test_refused_watch_final_ends_card_and_stops_cancel(ending, monkeypatch):
    from unittest.mock import AsyncMock

    from daimon.core.turn.run import _DeferredFailureLifecycle

    cancel_view = _stop_view()
    inner, sends, edits = _make_lifecycle(cancel_view=cancel_view)
    await inner.post_initial()
    before = (len(sends), len(edits))
    monkeypatch.setattr("daimon.core.turn.run.asyncio.sleep", AsyncMock())
    lifecycle = _DeferredFailureLifecycle(
        inner=inner, authorize_final=AsyncMock(side_effect=OSError("connection reset"))
    )
    state = _make_success_state("Private answer")
    if ending == "success":
        await lifecycle.on_terminal_success(state)
    else:
        await lifecycle.on_terminal_failure(state, RuntimeError("model failed"))
        await lifecycle.flush_held_failure()
    assert inner._terminal
    assert inner._ended_before is not None
    assert cancel_view.is_finished()
    assert (len(sends), len(edits)) == before


@pytest.mark.parametrize("ending", ["success", "interrupted", "error", "chunks", "attachment"])
async def test_watch_output_revocation_latches_all_discord_writes(ending):
    import contextlib
    import io

    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.output import OutputAuthorization

    lifecycle, sends, edits = _make_lifecycle()
    await lifecycle.post_initial()
    allowed = True

    async def authorize():
        if not allowed:
            raise AdmissionDenied(reason="invoker_not_allowed")

    guard = OutputAuthorization(authorize)
    lifecycle.set_output_authorization(guard)
    allowed = False
    with pytest.raises(AdmissionDenied):
        await lifecycle.edit_card(content="retained answer")
    allowed = True  # A later success/re-enable cannot clear the failed check.
    before = (len(sends), len(edits))
    state = TurnState(content=[TextBlock(kind="text", text="retained answer " * 500)])
    with contextlib.suppress(AdmissionDenied):
        if ending == "error":
            await lifecycle.on_terminal_failure(state, RuntimeError("private failure"))
        elif ending == "attachment":
            await lifecycle.edit_card(
                attachments=[discord.File(io.BytesIO(b"private"), "private.txt")]
            )
        else:
            if ending == "interrupted":
                state = replace(state, termination=TerminationReason.INTERRUPTED)
            await lifecycle.on_terminal_success(state)
    assert (len(sends), len(edits)) == before
    assert guard.failed


async def test_watch_revocation_between_chunks_rechecks_each_discord_write():
    import contextlib

    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.output import OutputAuthorization

    lifecycle, sends, edits = _make_lifecycle()
    await lifecycle.post_initial()

    def count():
        return len(sends) + len(edits)

    checks = 0

    async def authorize():
        nonlocal checks
        checks += 1
        if checks > 1:
            raise AdmissionDenied(reason="invoker_not_allowed")

    guard = OutputAuthorization(authorize)
    lifecycle.set_output_authorization(guard)
    before = count()
    with contextlib.suppress(AdmissionDenied):
        await lifecycle.on_terminal_success(
            TurnState(content=[TextBlock(kind="text", text="secret " * 4000)])
        )
    assert count() - before == 1
    assert guard.failed


async def test_terminal_success_when_opt_out_lookup_fails_then_answer_lands_unpinged() -> None:
    """A never-tag lookup failure must not lose the answer; the requester just isn't pinged."""
    lc, sends, edits = _make_lifecycle(notify_on_completion=True, tenant_id=uuid.uuid4())
    await lc.post_initial()
    with patch(
        "daimon.adapters.discord.lifecycle.tag_opt_outs", AsyncMock(side_effect=OSError("db"))
    ):
        await lc.on_terminal_success(_make_success_state("Here you go"))

    rendered = "\n".join(str(kwargs.get("content", "")) for kwargs in sends)
    delivered = rendered + "\n".join(str(kwargs) for _, kwargs in edits)
    assert "Here you go" in delivered, "the answer is delivered"
    assert "<@123>" not in rendered, "an unchecked requester is not pinged"


async def test_a_card_edit_refused_by_a_contained_room_is_not_retried_every_tick() -> None:
    """The output gate refused a progress edit (the room became contained mid-turn): the card
    stops editing at once, with no retry on later render ticks, and the turn is not failed."""
    from daimon.core.audience_refusal import AUDIENCE_CONTAINED
    from daimon.core.turn.errors import AdmissionDenied

    now = [0.0]
    lc, sends, edits = _make_lifecycle(clock=lambda: now[0])
    attempts: list[object] = []

    async def refused_edit(ref: Any, **kwargs: Any) -> None:
        attempts.append(ref)
        raise AdmissionDenied(reason="invoker_not_allowed", detail=AUDIENCE_CONTAINED)

    lc._edit = refused_edit  # pyright: ignore[reportPrivateUsage]
    state = _make_success_state("working")

    await lc.on_render(state)  # the first post, before the room changed
    assert len(sends) == 1
    for _ in range(5):  # five render ticks, each past the debounce
        now[0] += 10.0
        await lc.on_render(state)

    assert len(attempts) == 1, "the refused edit is not retried"
    assert edits == []


def _gate_while_unknown(known: list[bool], calls: list[bool]) -> Callable[[], Awaitable[None]]:
    """The room gate while the room's facts stay unknown past its wait
    (`turn.output.audience_output_check`): a progress update is skipped, any other write
    carries the answer and is refused for the turn. Each call records whether it was a
    progress update; `known[0]` brings the facts back."""
    from daimon.core.audience_refusal import AUDIENCE_UNCONFIRMED
    from daimon.core.turn import output as output_mod
    from daimon.core.turn.errors import AdmissionDenied, AudienceUnconfirmed

    async def authorize() -> None:
        replaceable = output_mod._REPLACEABLE.get()  # pyright: ignore[reportPrivateUsage]
        calls.append(replaceable)
        if known[0]:
            return
        if replaceable:
            raise AudienceUnconfirmed()
        raise AdmissionDenied(reason="invoker_not_allowed", detail=AUDIENCE_UNCONFIRMED)

    return authorize


async def test_a_progress_update_in_the_gap_is_skipped_and_the_next_one_posts() -> None:
    """The room's facts were being republished and did not come back within the progress
    update's short wait: that update is skipped without a warning or a kept refusal, the
    render ticks inside the debounce ask nothing, and the next update goes out."""
    from daimon.core.turn.output import OutputAuthorization
    from structlog.testing import capture_logs

    now = [0.0]
    lc, sends, edits = _make_lifecycle(clock=lambda: now[0])
    known, calls = [False], []
    latch = OutputAuthorization(_gate_while_unknown(known, calls))
    state = _make_success_state("working")
    await lc.on_render(state)  # the card, posted before the turn's gate is installed
    lc.set_audience_latch(latch)
    with capture_logs() as logs:
        now[0] += 10.0
        await lc.on_render(state)
        for _ in range(3):
            now[0] += 1.0
            await lc.on_render(state)
    assert len(sends) == 1 and edits == []
    assert calls == [True], "asked once, as a progress update (the short wait)"
    assert [e["event"] for e in logs if e["log_level"] == "warning"] == []
    assert "turn.progress_deferred" in [e["event"] for e in logs]
    assert not latch.failed
    known[0] = True
    now[0] += 10.0
    await lc.on_render(state)
    assert len(edits) == 1, "the next update goes out"


async def test_the_terminal_write_waits_for_the_room_outside_its_edit_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The room gate may wait out a republish for longer than the terminal edit's bound:
    the check comes first, with the full budget, so a finished answer is not lost to it."""
    from daimon.adapters.discord import lifecycle as lifecycle_mod
    from daimon.core.turn import output as output_mod
    from daimon.core.turn.output import OutputAuthorization

    monkeypatch.setattr(lifecycle_mod, "_TERMINAL_EDIT_S", 0.01)
    lc, sends, edits = _make_lifecycle()
    await lc.post_initial()
    calls: list[bool] = []

    async def authorize() -> None:
        calls.append(output_mod._REPLACEABLE.get())  # pyright: ignore[reportPrivateUsage]
        if len(calls) == 1:
            await asyncio.sleep(0.05)  # the facts come back after the edit's bound

    lc.set_audience_latch(OutputAuthorization(authorize))
    await lc.on_terminal_success(_make_success_state("the answer"))
    delivered = str(sends) + str(edits)
    assert "the answer" in delivered
    assert calls[0] is False, "an answer's write: the full budget"


async def test_an_answer_whose_room_stays_unconfirmed_ends_the_turn_and_posts_nothing_more() -> (
    None
):
    """The room's facts stayed unknown past the full wait as a sealed answer went out:
    nothing of that answer is posted, nothing after it either, even once the facts are
    back, and the turn's card ends saying so (not the outsiders text, no Private answer)."""
    from daimon.adapters.discord.errors import AUDIENCE_UNCONFIRMED_LINES, render_error
    from daimon.core.audience_refusal import AUDIENCE_UNCONFIRMED
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.output import OutputAuthorization

    lc, sends, edits = _make_lifecycle()
    await lc.post_initial()
    known, calls = [False], []
    latch = OutputAuthorization(_gate_while_unknown(known, calls))
    lc.set_audience_latch(latch)
    answer = "".join(f"A sealed answer, line {i}.\n" for i in range(200))  # several messages
    state = _sealed_state(answer, trailing="The final words.")
    with pytest.raises(AdmissionDenied) as refused:
        await lc.on_render(state)
    assert refused.value.detail == AUDIENCE_UNCONFIRMED and latch.failed
    known[0] = True  # the facts come back: the refusal stands for this turn
    await lc.on_render(state)
    with pytest.raises(AdmissionDenied):
        await lc.on_terminal_success(state)
    await lc.end_card(render_error(refused.value, request_id="01TESTRID"))
    assert [s for s in sends[1:] if "content" in s] == [], "no chunk of the answer, nothing after"
    assert lc.ended
    description = _notice(edits[-1][1])
    assert description.startswith("\n\n".join(AUDIENCE_UNCONFIRMED_LINES))
    assert "outside the team" not in description


@pytest.mark.parametrize("room", ["unconfirmed", "contained", "space_changed"])
async def test_the_ceiling_ends_a_refused_turns_card_with_the_refusals_own_text(
    room: str,
) -> None:
    """The turn's ceiling ends it while the room's facts are unknown, or in a room that
    outsiders can read. Its error card is refused at the first answer write (and the run
    swallows that at the ceiling); then the card ends with the refusal's own text through
    the end card's exemption, at once, nothing posted, the gate not asked again."""
    from daimon.adapters.discord.bot import end_card_refused_by_the_room
    from daimon.adapters.discord.errors import AUDIENCE_UNCONFIRMED_LINES
    from daimon.core.audience_refusal import (
        AUDIENCE_CONTAINED,
        AUDIENCE_STOPPED,
        ROOM_ACCESS_CHANGED,
        ROOM_ACCESS_STOPPED,
    )
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.output import OutputAuthorization

    lc, sends, edits = _make_lifecycle()
    await lc.post_initial()
    calls: list[bool] = []
    if room == "unconfirmed":
        authorize = _gate_while_unknown([False], calls)
    else:

        async def authorize() -> None:
            calls.append(False)
            detail = ROOM_ACCESS_CHANGED if room == "space_changed" else AUDIENCE_CONTAINED
            raise AdmissionDenied(reason="invoker_not_allowed", detail=detail)

    lc.set_audience_latch(OutputAuthorization(authorize))
    answer = "".join(f"A sealed answer, line {i}.\n" for i in range(200))
    state = replace(_sealed_state(answer), termination=TerminationReason.CEILING)
    with contextlib.suppress(AdmissionDenied):  # the run swallows it at the ceiling
        await asyncio.wait_for(
            lc.on_terminal_failure(state, TurnError(kind="ceiling", message="ceiling")), 1
        )
    assert not lc.ended and len(calls) == 1
    await asyncio.wait_for(end_card_refused_by_the_room(lc, lc.end_card), 1)
    assert lc.ended and len(calls) == 1, "ended through the exemption: no check, no wait"
    description = _notice(edits[-1][1])
    if room == "unconfirmed":
        assert description.startswith("\n\n".join(AUDIENCE_UNCONFIRMED_LINES))
    elif room == "space_changed":
        assert description == ROOM_ACCESS_STOPPED
    else:
        assert description == AUDIENCE_STOPPED
    assert [s for s in sends[1:] if "content" in s] == [], "only the working card was sent"
    assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("discord.")]


@pytest.mark.parametrize("detail", ["audience_contained", "room_access_changed"])
async def test_a_turn_whose_answer_the_room_refused_still_ends_its_card_with_the_reason(
    detail: str,
) -> None:
    """The room's audience or data access changed, so the gate kept the refusal.
    The end card is Daimon's own fixed text, which the gate exempts: the card shows why and
    the turn's card record can close, so boot recovery never calls it a restart."""
    from daimon.adapters.discord.errors import render_error
    from daimon.core.audience_refusal import AUDIENCE_STOPPED, ROOM_ACCESS_STOPPED
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.turn.output import OutputAuthorization

    lc, sends, edits = _make_lifecycle()
    await lc.post_initial()

    async def authorize() -> None:
        raise AdmissionDenied(reason="invoker_not_allowed", detail=detail)

    latch = OutputAuthorization(authorize)
    lc.set_audience_latch(latch)
    with pytest.raises(AdmissionDenied) as refused:
        await lc.on_terminal_success(_make_success_state("the private answer"))
    assert refused.value.detail == detail and latch.failed
    assert not lc.ended and edits == []
    await lc.end_card(render_error(refused.value, request_id="01TESTRID"))
    assert lc.ended, "the card ended, so its record is retired, not left for recovery"
    [(_, card)] = edits
    expected = AUDIENCE_STOPPED if detail == "audience_contained" else ROOM_ACCESS_STOPPED
    assert _notice(card) == expected, "the card is the reason, as a notice card"
    assert "private answer" not in str(sends) + str(edits)


async def test_a_stop_card_that_pings_the_asker_is_a_new_message() -> None:
    """Discord never notifies an edit, so the pinged card replaces the old one."""
    lc, sends, _edits = _make_lifecycle(notify_on_completion=True)
    lc._delete = AsyncMock()  # pyright: ignore[reportPrivateUsage]
    await lc.post_initial()
    await lc.on_terminal_success(
        TurnState(content=_running_tool_turn().content, termination=TerminationReason.INTERRUPTED)
    )
    lc._delete.assert_awaited_once()  # pyright: ignore[reportPrivateUsage]
    assert _shown(sends[-1]).startswith("<@123>\n"), "the asker's mention leads the card"
    assert sends[-1]["allowed_mentions"].users[0].id == 123, "and pings them"
    _assert_stopped_card(sends[-1])


async def test_with_pre_tool_messages_off_the_text_before_a_tool_joins_the_answer() -> None:
    lc, sends, edits = _make_lifecycle()
    lc._post_pre_tool_text = False  # pyright: ignore[reportPrivateUsage]
    await lc.post_initial()
    early = "Findings so far. " * 40
    call = ToolUseBlock(kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={})
    state = TurnState(
        content=[TextBlock(kind="text", text=early), call, TextBlock(kind="text", text="Done.")]
    )
    await lc.on_terminal_success(state)
    posted = "\n".join(str(kw.get("content", "")) for kw in [*sends, *[e[1] for e in edits]])
    assert early.strip() in posted and "Done." in posted
    assert posted.index(early.strip()) < posted.rindex("Done.")


async def test_a_failed_model_mark_read_still_starts_the_turn() -> None:
    message = MagicMock(add_reaction=AsyncMock())
    lc = DiscordTurnLifecycle(
        send=AsyncMock(return_value=_SENTINEL_REF),
        edit=AsyncMock(),
        agent_name="test",
        model_id="m",
        trigger_message=message,
        model_marks_for=AsyncMock(side_effect=RuntimeError("down")),
    )
    await lc.post_initial()
    assert not lc.model_marked and lc.model_marks == ()
    message.add_reaction.assert_not_awaited()


async def test_an_answer_never_pings_a_bot_that_asked() -> None:
    """A ping only sets a bot off; two agents pinging each other would never stop."""
    lc, _sends, _edits = _make_lifecycle(notify_on_completion=True)
    lc._trigger_message = types.SimpleNamespace(author=types.SimpleNamespace(bot=True))  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    assert await lc._requester_opted_out() is True  # pyright: ignore[reportPrivateUsage]
    lc._trigger_message = types.SimpleNamespace(author=types.SimpleNamespace(bot=False))  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    assert await lc._requester_opted_out() is False, "a person is pinged"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("close_fails", [False, True])
async def test_a_card_closed_for_a_restart_runs_its_hook_only_once_it_is_closed(
    close_fails: bool,
) -> None:
    """The hook retires the turn's record; a card that could not be closed must keep it."""
    order: list[str] = []

    async def edit(*_args: Any, **kwargs: Any) -> None:
        if _shown(kwargs).startswith("### Daimon restarted"):
            if close_fails:
                raise discord.HTTPException(MagicMock(status=500), "down")
            order.append("closed")

    async def after() -> None:
        order.append("after")

    lc = DiscordTurnLifecycle(
        send=AsyncMock(return_value=_SENTINEL_REF),
        edit=edit,
        agent_name="test",
        model_id="m",
        cancel_view=_stop_view(),
    )
    await lc.post_initial()
    lc.close_after_restart(after=after)
    assert await lifecycle_module.drain_retained_card_tasks(0.5) == 0
    assert order == ([] if close_fails else ["closed", "after"])
