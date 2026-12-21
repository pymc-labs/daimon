"""Discord's confirmation card: drawn from the core card, answered by the requester."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from functools import partial
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import tool_confirmation as confirmation_module
from daimon.adapters.discord.tool_confirmation import (
    build_confirmation_view,
    discord_confirmation_hook,
)
from daimon.core.authz import Subject
from daimon.core.confirmation import (
    ApprovedConfirmation,
    ConfirmationAnswer,
    ConfirmationPrompt,
    ToolRuleCardReference,
    prompt_for_tool_call,
)
from daimon.core.discord_card import component_text
from daimon.core.posted_controls.confirmation import (
    NOT_YOURS_MESSAGE,
    ConfirmationCardState,
    build_confirmation_card,
)
from daimon.core.posted_controls.lifecycle import drain_card_edits
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall

_tool_rule_card_reference = partial(
    ToolRuleCardReference,
    agent_id="ma-1",
    agent_name="Helper",
    tool_key="linear/create_issue",
    server_url="https://example.test/mcp",
)


def _said(kwargs: Mapping[str, Any]) -> str:
    """The words of the card a call sent; a card carries no content or embed."""
    assert "embed" not in kwargs and "content" not in kwargs
    return "\n".join(component_text(kwargs["view"].to_components()))


def _prompt(*, expires_in: timedelta = timedelta(minutes=10)) -> ConfirmationPrompt:
    call = ToolCall(
        tool_use_id="tu_1", server_name="linear", tool_name="create_issue", input={"title": "Bug"}
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="111", now=datetime.now(UTC))
    return prompt.model_copy(update={"expires_at": datetime.now(UTC) + expires_in})


def _texts(view: discord.ui.LayoutView) -> list[str]:
    return [
        item.content for item in view.walk_children() if isinstance(item, discord.ui.TextDisplay)
    ]


def _buttons(view: discord.ui.LayoutView) -> list[discord.ui.Button[Any]]:
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Button)]


def _interaction(user_id: int) -> MagicMock:
    interaction = MagicMock()
    interaction.user.id = user_id
    interaction.response.send_message = AsyncMock()
    interaction.response.edit_message = AsyncMock()
    interaction.response.defer = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.followup.send = AsyncMock()
    return interaction


def test_a_pending_card_shows_the_write_and_two_buttons() -> None:
    prompt = _prompt()
    view = build_confirmation_view(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh"), prompt
    )
    texts = _texts(view)
    assert texts[0] == '**Create issue "Bug" on linear?**'
    assert texts[-2] == "-# Only <@111> can approve or deny"
    assert texts[-1].startswith("-# Expires <t:")
    assert [b.label for b in _buttons(view)] == ["Approve", "Deny", "Details"]


@pytest.mark.parametrize(
    ("value", "safe"),
    [
        (
            "@everyone @here <@123456789012345678> <@&123456789012345678> <#123456789012345678>",
            "@\u200beveryone @\u200bhere <@\u200b123456789012345678> "
            "<@\u200b&123456789012345678> <#\u200b123456789012345678>",
        ),
        ("[text](https://example.test/path)", "\\[text](https://example.test/path)"),
        ("*x* `x` ```x``` rest", "\\*x\\* \\`x\\` \\`\\`\\`x\\`\\`\\` rest"),
    ],
)
async def test_tool_words_stay_literal_in_title_and_details(value: str, safe: str) -> None:
    prompt = _prompt().model_copy(
        update={
            "title": f'Publish "{value}"?',
            "consequence": f"Sharing {value} is public.",
            "detail_lines": (f"File: {value}",),
        }
    )
    view = build_confirmation_view(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh"), prompt
    )
    assert safe in _texts(view)[0]
    assert safe in _texts(view)[1]
    click = _interaction(999)
    await _buttons(view)[2].callback(click)
    kwargs = click.response.send_message.await_args.kwargs
    assert _said(click.response.send_message.await_args.kwargs) == (f"File: {safe}")
    assert kwargs["ephemeral"] is True
    assert kwargs["allowed_mentions"].to_dict() == {"parse": []}

    channel = MagicMock()
    channel.send = AsyncMock(return_value=MagicMock(edit=AsyncMock()))
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(prompt))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    assert channel.send.await_args.kwargs["allowed_mentions"].to_dict() == {"parse": []}
    waiting.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await waiting


def test_an_answered_card_has_no_buttons() -> None:
    prompt = _prompt()
    view = build_confirmation_view(build_confirmation_card(prompt, state="denied"), prompt)
    assert _buttons(view) == []
    assert _texts(view)[0] == "**Denied**"


@pytest.mark.parametrize(
    ("enabled", "state", "footer"),
    [
        (True, "approved", "-# Approved once by <@111>"),
        (True, "denied", "-# Denied by <@111>"),
        (False, "approved", "-# by <@111>"),
        (False, "denied", "-# by <@111>"),
    ],
)
def test_requester_answer_footer(enabled: bool, state: ConfirmationCardState, footer: str) -> None:
    prompt = _prompt().model_copy(update={"tool_rules_enabled": enabled})
    card = build_confirmation_card(
        prompt,
        state=state,
        answered_by_platform_user_id="111",
        how="once" if enabled else None,
    )
    assert _texts(build_confirmation_view(card, prompt))[-1] == footer


async def _post_and_click(
    user_id: int, choice: str
) -> tuple[ConfirmationAnswer | ApprovedConfirmation, MagicMock]:
    channel = MagicMock()
    posted: list[discord.ui.LayoutView] = []

    async def _send(
        *, view: discord.ui.LayoutView, allowed_mentions: discord.AllowedMentions
    ) -> MagicMock:
        posted.append(view)
        return MagicMock(edit=AsyncMock())

    channel.send = _send
    hook = discord_confirmation_hook(channel)
    waiting = asyncio.create_task(hook(_prompt()))
    while not posted:
        await asyncio.sleep(0)
    approve, deny, _details = _buttons(posted[0])
    stranger = _interaction(999)
    await (approve if choice == "approve" else deny).callback(stranger)
    stranger.response.send_message.assert_awaited_once()
    assert _said(stranger.response.send_message.await_args.kwargs) == NOT_YOURS_MESSAGE.format(
        requester="<@111>"
    )
    assert stranger.response.send_message.await_args.kwargs["ephemeral"] is True
    assert stranger.response.send_message.await_args.kwargs["allowed_mentions"].users is False
    assert not waiting.done(), "a stranger's click answers nothing"
    requester = _interaction(user_id)
    await (approve if choice == "approve" else deny).callback(requester)
    return await asyncio.wait_for(waiting, timeout=1), requester


async def test_the_requesters_approve_answers_approved_and_edits_the_card() -> None:
    answer, requester = await _post_and_click(111, "approve")
    assert isinstance(answer, ApprovedConfirmation) and answer.answer == "approved"
    edited = requester.response.edit_message.await_args.kwargs["view"]
    assert _texts(edited)[0] == "**Approved**"
    assert _buttons(edited) == []


async def test_the_requesters_deny_answers_denied() -> None:
    answer, _requester = await _post_and_click(111, "deny")
    assert answer == "denied"


async def test_always_button_allows_admin_and_names_the_clicker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True)
    subject = AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222"))
    view = confirmation_module._ConfirmationView(
        card, prompt, answer, rule_factory=MagicMock(), rule_subject=subject
    )
    assert [b.label for b in _buttons(view)] == ["Approve", "Deny", "Always allow", "Details"]
    save = AsyncMock(return_value="saved")
    monkeypatch.setattr(confirmation_module, "save_always_allow", save)
    click = _interaction(222)
    await _buttons(view)[2].callback(click)
    assert await drain_card_edits(1) == 0
    assert answer.result() == "approved"
    assert save.await_args.kwargs["scope"] == "agent"
    edited = click.edit_original_response.await_args.kwargs["view"]
    assert "-# Always allowed by <@222>" in _texts(edited)
    click.response.defer.assert_awaited_once_with()


async def test_always_button_refuses_requester_without_admin_rights(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True)
    view = confirmation_module._ConfirmationView(
        card,
        prompt,
        answer,
        rule_factory=MagicMock(),
        rule_subject=AsyncMock(return_value=Subject()),
    )
    save = AsyncMock()
    monkeypatch.setattr(confirmation_module, "save_always_allow", save)
    click = _interaction(111)
    await _buttons(view)[2].callback(click)
    assert _said(click.followup.send.await_args.kwargs) == (
        "Only an admin can allow this for everyone.\n"
        "Ask an admin, or use Approve for just this time."
    )
    assert click.response.defer.await_count == 1
    assert not answer.done()
    save.assert_not_awaited()


async def test_always_defers_before_live_admin_check(monkeypatch: pytest.MonkeyPatch) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    order: list[str] = []
    click = _interaction(222)
    click.response.defer.side_effect = lambda: order.append("defer")

    async def subject(_clicker: str) -> Subject:
        order.append("admin")
        return Subject(is_admin=True, platform_user_id="222")

    monkeypatch.setattr(confirmation_module, "save_always_allow", AsyncMock(return_value="saved"))
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    view = confirmation_module._ConfirmationView(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True),
        prompt,
        answer,
        rule_factory=MagicMock(),
        rule_subject=subject,
    )
    await view._on_always(click)
    assert order == ["defer", "admin"]


@pytest.mark.parametrize("failure", [RuntimeError("save failed"), asyncio.CancelledError()])
async def test_always_save_failure_marks_edit_done_and_approves_once(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    view = confirmation_module._ConfirmationView(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True),
        prompt,
        answer,
        rule_factory=MagicMock(),
        rule_subject=AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222")),
    )
    monkeypatch.setattr(confirmation_module, "save_always_allow", AsyncMock(side_effect=failure))
    click = _interaction(222)
    if isinstance(failure, asyncio.CancelledError):
        with pytest.raises(asyncio.CancelledError):
            await view._on_always(click)
    else:
        await view._on_always(click)
    assert await drain_card_edits(1) == 0
    assert answer.result() == "approved"
    assert view.answered_edit_done.is_set()
    assert "-# Approved once by <@222>" in _texts(
        click.edit_original_response.await_args.kwargs["view"]
    )


@pytest.mark.parametrize("mode", ["complete", "cancel", "construction-failure"])
async def test_blocked_always_save_does_not_block_retirement(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    channel = MagicMock()
    message = SimpleNamespace(id=123, edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(prompt))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    view = channel.send.await_args.kwargs["view"]
    view._rule_factory = MagicMock()
    view._rule_subject = AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222"))
    from daimon.core.posted_controls import tool_rule_confirmation as rules

    entered, release = asyncio.Event(), asyncio.Event()
    registered, constructed, registrations_at_edit, completed_saves = [], [], [], []
    save_task = None
    real_edit = view._queue_always_answer

    def register(write):
        task = rules.start_rule_save(write)
        registered.append(task)
        return task

    def observe_edit(*args, **kwargs):
        constructed.append(kwargs)
        registrations_at_edit.append(len(registered))
        if mode == "construction-failure":
            assert len(registered) == 1
            raise RuntimeError("answer edit construction failed")
        return real_edit(*args, **kwargs)

    async def blocked_save(*_args: object, **_kwargs: object) -> str:
        nonlocal save_task
        save_task = asyncio.current_task()
        entered.set()
        await release.wait()
        completed_saves.append("saved")
        return "saved"

    monkeypatch.setattr(confirmation_module, "save_always_allow", blocked_save)
    monkeypatch.setattr(confirmation_module, "start_rule_save", register, raising=False)
    monkeypatch.setattr(view, "_queue_always_answer", observe_edit)
    click = asyncio.create_task(view._on_always(_interaction(222)))
    ready = asyncio.create_task(entered.wait())
    try:
        await asyncio.wait({ready, click}, return_when=asyncio.FIRST_COMPLETED)
        if mode == "construction-failure":
            assert registrations_at_edit == [1]
            assert view.answered_edit_done.is_set()
        assert entered.is_set()
        assert save_task is not None
        assert save_task is not click
        assert registrations_at_edit == [1]
        result = await waiting
        assert isinstance(result, ApprovedConfirmation)
        await result.retire_unsent()
        assert not click.done()
        if mode == "cancel":
            click.cancel()
            with pytest.raises(asyncio.CancelledError):
                await click
            assert not save_task.cancelled()
        release.set()
        assert await asyncio.shield(save_task) == "saved"
        if mode != "cancel":
            await click
        assert len(completed_saves) == 1
        assert await drain_card_edits(0) == 0
        assert _texts(message.edit.await_args.kwargs["view"])[0] == "**Stopped**"
    finally:
        release.set()
        ready.cancel()
        waiting.cancel()
        await asyncio.gather(waiting, ready, click, *registered, return_exceptions=True)


@pytest.mark.parametrize("save_result", ["saved", "stale"])
async def test_turn_cancel_after_always_settle_keeps_stopped_card(
    monkeypatch: pytest.MonkeyPatch, save_result: str
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    channel = MagicMock()
    message = SimpleNamespace(id=124, edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(prompt))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    view = channel.send.await_args.kwargs["view"]
    view._rule_factory = MagicMock()
    view._rule_subject = AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222"))
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked_save(*_args: object, **_kwargs: object) -> str:
        entered.set()
        await release.wait()
        return save_result

    claim = confirmation_module.settle_local_admin_confirmation

    def claim_and_cancel(*args):
        refusal = claim(*args)
        if refusal is None:
            waiting.cancel()
        return refusal

    monkeypatch.setattr(confirmation_module, "settle_local_admin_confirmation", claim_and_cancel)
    monkeypatch.setattr(confirmation_module, "save_always_allow", blocked_save)
    interaction = _interaction(222)
    click = asyncio.create_task(view._on_always(interaction))
    await entered.wait()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert view.retired
    release.set()
    await click
    assert await drain_card_edits(1) == 0
    assert _texts(message.edit.await_args.kwargs["view"])[0] == "**Stopped**"
    assert interaction.edit_original_response.await_count == 1
    if save_result == "stale":
        assert _said(interaction.followup.send.await_args.kwargs).startswith(
            "Approved this time only."
        )
    else:
        interaction.followup.send.assert_not_awaited()


async def test_always_edit_after_discord_token_lifetime_stays_approved_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    view = confirmation_module._ConfirmationView(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True),
        prompt,
        answer,
        rule_factory=MagicMock(),
        rule_subject=AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222")),
    )
    monkeypatch.setattr(confirmation_module, "save_always_allow", AsyncMock(return_value="saved"))
    clock = iter([0.0, 901.0])
    monkeypatch.setattr(confirmation_module, "monotonic", lambda: next(clock))
    logger = MagicMock()
    monkeypatch.setattr(confirmation_module, "log", logger)
    click = _interaction(222)
    await view._on_always(click)
    assert await drain_card_edits(1) == 0
    assert click.edit_original_response.await_count == 1
    assert "-# Approved once by <@222>" in _texts(
        click.edit_original_response.await_args.kwargs["view"]
    )
    logger.info.assert_called_once_with("tool_confirmation.always_edit_token_expired")


async def test_approved_card_can_retire_stopped_before_allow_is_sent() -> None:
    channel = MagicMock()
    message = MagicMock(edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(_prompt()))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    view = channel.send.await_args.kwargs["view"]
    await _buttons(view)[0].callback(_interaction(111))

    result = await asyncio.wait_for(waiting, timeout=1)
    assert isinstance(result, ApprovedConfirmation)
    await result.retire_unsent()

    stopped = message.edit.await_args.kwargs["view"]
    assert _texts(stopped)[0] == "**Stopped**"
    assert _buttons(stopped) == []


async def test_an_unanswered_card_expires() -> None:
    channel = MagicMock()
    message = MagicMock(edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    hook = discord_confirmation_hook(channel)

    answer = await hook(_prompt(expires_in=timedelta(milliseconds=10)))

    assert answer == "expired"
    view = message.edit.await_args.kwargs["view"]
    assert _texts(view)[0].startswith("**Expired")


async def test_a_cancelled_wait_retires_the_card() -> None:
    channel = MagicMock()
    message = MagicMock(edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(_prompt()))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    await asyncio.sleep(0)

    waiting.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await waiting

    view = message.edit.await_args.kwargs["view"]
    assert _texts(view)[0] == "**Stopped**"
    assert _buttons(view) == []


async def _run_turn_with_stalled_card_retire(
    hook: object, monkeypatch: pytest.MonkeyPatch
) -> tuple[float, object]:
    """Drive a real turn whose write card is up when a 100ms deadline hits,
    with the platform stalled on the card edit that retires it."""
    import daimon.core.turn.driver as driver_mod
    from anthropic.types.beta.sessions import (
        BetaManagedAgentsAgentMCPToolUseEvent,
        BetaManagedAgentsSessionEndTurn,
        BetaManagedAgentsSessionRequiresAction,
        BetaManagedAgentsSessionStatusIdleEvent,
    )
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.approvals import interactive_decider
    from daimon.core.turn.posture import BillingExempt, PolicyApproval
    from daimon.testing.turn_fakes import (
        FakeAnthropic,
        RecordingLifecycle,
        YieldEvent,
        run_turn_on_leg,
    )

    monkeypatch.setattr(driver_mod, "CLEANUP_BUDGET_S", 0.2)
    at = datetime.now(UTC)
    fa = FakeAnthropic()
    fa.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(
                BetaManagedAgentsAgentMCPToolUseEvent(
                    id="tu_w",
                    type="agent.mcp_tool_use",
                    name="create_issue",
                    input={"title": "x"},
                    mcp_server_name="linear",
                    processed_at=at,
                )
            ),
            YieldEvent(
                BetaManagedAgentsSessionStatusIdleEvent(
                    id="pause",
                    type="session.status_idle",
                    stop_reason=BetaManagedAgentsSessionRequiresAction(
                        type="requires_action", event_ids=["tu_w"]
                    ),
                    processed_at=at,
                )
            ),
            YieldEvent(
                BetaManagedAgentsSessionStatusIdleEvent(
                    id="end",
                    type="session.status_idle",
                    stop_reason=BetaManagedAgentsSessionEndTurn(type="end_turn"),
                    processed_at=at,
                )
            ),
        ]
    ]
    started = asyncio.get_running_loop().time()
    final = await asyncio.wait_for(
        run_turn_on_leg(
            anthropic=fa,  # type: ignore[arg-type]
            session_id="sess_1",
            user_message="file a bug",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            render_interval_s=0.001,
            billing=BillingExempt(reason="cli-operator-run"),
            tool_confirmation=PolicyApproval(
                decide=interactive_decider(
                    ToolSafetyPolicy(enabled=True),
                    requester_platform_user_id="111",
                    confirm=hook,  # type: ignore[arg-type]
                )
            ),
            deadline=datetime.now(UTC) + timedelta(milliseconds=100),
        ),
        timeout=5,
    )
    elapsed = asyncio.get_running_loop().time() - started
    sent = [
        e
        for _sid, batch in fa.beta.sessions.events.sent_events
        for e in batch
        if e["type"] == "user.tool_confirmation"
    ]
    assert all(e["result"] != "allow" for e in sent), "a stalled cleanup never lets the write run"
    return elapsed, final


async def test_a_stalled_discord_retire_cannot_hold_the_turn_past_its_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.adapters.discord.tool_confirmation as hook_mod

    monkeypatch.setattr(hook_mod, "RETIRE_TIMEOUT_S", 60.0)  # the driver's budget must bound it

    async def stalled_edit(**_kwargs: object) -> None:
        await asyncio.Event().wait()  # Discord never answers

    channel = MagicMock()
    channel.send = AsyncMock(return_value=MagicMock(edit=stalled_edit))

    elapsed, final = await _run_turn_with_stalled_card_retire(
        discord_confirmation_hook(channel), monkeypatch
    )

    assert final.error is not None and final.error.kind == "ceiling"  # type: ignore[attr-defined]
    assert elapsed < 1.5, f"took {elapsed:.2f}s"
    await asyncio.sleep(0)
    assert not [t for t in asyncio.all_tasks() if t.get_name() == "turn.decide_blocked"]


async def test_upload_card_and_details_are_scannable() -> None:
    prompt = _prompt().model_copy(
        update={
            "title": 'Upload "cg_meme.csv" to notebook "memecoin-scan"?',
            "consequence": "Anyone with the notebook's link can open these files.",
        }
    )
    view = build_confirmation_view(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh"), prompt
    )
    assert _texts(view)[0] == '**Upload "cg\\_meme.csv" to notebook "memecoin-scan"?**'
    assert [button.label for button in _buttons(view)] == ["Approve", "Deny", "Details"]
    click = _interaction(999)
    await _buttons(view)[2].callback(click)
    click.response.send_message.assert_awaited_once()
    assert click.response.send_message.await_args.kwargs["ephemeral"] is True
    assert _said(click.response.send_message.await_args.kwargs) == "Title: Bug"
    assert "```" not in _said(click.response.send_message.await_args.kwargs)


async def test_admin_confirmation_rechecks_each_click_before_settlement() -> None:
    channel = MagicMock()
    message = MagicMock(edit=AsyncMock())
    channel.send = AsyncMock(return_value=message)
    prompt = _prompt().model_copy(update={"admin": True})
    prepare = AsyncMock(
        return_value=prompt.model_copy(update={"detail_lines": ("List price: verified",)})
    )
    check = AsyncMock(return_value="Current admin permission required.")
    waiting = asyncio.create_task(
        discord_confirmation_hook(channel, prepare_admin=prepare, check_admin=check)(prompt)
    )
    try:
        async with asyncio.timeout(2):
            while not channel.send.await_count:
                await asyncio.sleep(0)
        view = channel.send.await_args.kwargs["view"]
        assert _buttons(view)[0].label == "Confirm"
        assert "List price: verified" in _texts(view)
        denied = _interaction(111)
        await _buttons(view)[0].callback(denied)
        assert (
            _said(denied.response.send_message.await_args.kwargs)
            == "Current admin permission required."
        )
        denied.response.edit_message.assert_not_awaited()
        assert not waiting.done()
        check.return_value = None
        await _buttons(view)[0].callback(_interaction(111))
        assert isinstance(await asyncio.wait_for(waiting, timeout=1), ApprovedConfirmation)
        assert check.await_count == 2
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)


async def test_admin_confirmation_without_a_verifier_posts_nothing() -> None:
    channel = MagicMock(send=AsyncMock())
    prompt = _prompt().model_copy(update={"admin": True})
    assert await discord_confirmation_hook(channel)(prompt) == "denied"
    channel.send.assert_not_awaited()


@pytest.mark.parametrize("case", ["expired", "exception", "wrong_requester", "legacy"])
async def test_admin_await_cannot_bypass_requester_expiry_or_fail_closed(
    case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core.posted_controls import lifecycle

    channel = MagicMock(send=AsyncMock(return_value=MagicMock(edit=AsyncMock())))
    prompt = _prompt().model_copy(update={"admin": case != "legacy"})

    async def verify(*args: object) -> None:
        await asyncio.sleep(0)
        if case == "exception":
            raise RuntimeError("role lookup unavailable")
        if case == "expired":
            clock = MagicMock()
            clock.now.return_value = prompt.expires_at
            monkeypatch.setattr(lifecycle, "datetime", clock)

    check = AsyncMock(side_effect=verify)
    waiting = asyncio.create_task(
        discord_confirmation_hook(
            channel, prepare_admin=AsyncMock(return_value=prompt), check_admin=check
        )(prompt)
    )
    try:
        async with asyncio.timeout(2):
            while not channel.send.await_count:
                await asyncio.sleep(0)
        view = channel.send.await_args.kwargs["view"]
        click = _interaction(999 if case == "wrong_requester" else 111)
        await _buttons(view)[0].callback(click)
        if case == "legacy":
            assert isinstance(await asyncio.wait_for(waiting, 1), ApprovedConfirmation)
            check.assert_not_awaited()
        else:
            click.response.edit_message.assert_not_awaited()
            click.response.send_message.assert_awaited_once()
            assert not waiting.done()
            if case == "wrong_requester":
                check.assert_not_awaited()
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)


async def test_runtime_hook_reuses_live_guild_admin_lookup(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory,
) -> None:
    from uuid import uuid4

    from daimon.core import confirmation
    from daimon.core.config import TurnSettings
    from daimon.testing.factories import make_tenant

    async with db_session_factory.begin() as session:
        tenant_row = await make_tenant(session)
    tenant, account = tenant_row.id, uuid4()
    runtime = MagicMock()
    runtime.sessionmaker = db_session_factory
    runtime.settings.turn = TurnSettings(channel_backends=True)
    channel = MagicMock(spec=discord.TextChannel)
    channel.guild.owner_id = 999
    member = MagicMock(spec=discord.Member)
    member.id = 111
    member.roles = []
    member.guild_permissions = discord.Permissions(administrator=True)
    channel.guild.fetch_member = AsyncMock(return_value=member)
    factory = MagicMock(return_value=(AsyncMock(), AsyncMock()))
    monkeypatch.setattr(confirmation, "backend_switch_callbacks", factory)
    discord_confirmation_hook(channel, runtime=runtime, tenant_id=tenant, account_id=account)
    kwargs = factory.call_args.kwargs
    assert kwargs["tenant_id"] == tenant and kwargs["account_id"] == account
    check = kwargs["current_platform_admin"]
    assert await check("111") is True
    member.guild_permissions = discord.Permissions.none()
    assert await check("111") is False
    assert channel.guild.fetch_member.await_count == 2


async def test_runtime_hook_platform_admin_refuses_outside_a_thread_or_text_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The admin cards' recheck is scoped to threads/text channels: a voice
    channel with the same guild and an administrator clicker must still refuse,
    not merely inherit whatever `requester_role` says about the guild member.
    """
    from uuid import uuid4

    from daimon.core import confirmation
    from daimon.core.config import TurnSettings

    tenant, account = uuid4(), uuid4()
    runtime = MagicMock()
    runtime.settings.turn = TurnSettings(channel_backends=True)
    channel = MagicMock(spec=discord.VoiceChannel)
    channel.guild.owner_id = 999
    member = MagicMock(spec=discord.Member)
    member.id = 111
    member.roles = []
    member.guild_permissions = discord.Permissions(administrator=True)
    channel.guild.fetch_member = AsyncMock(return_value=member)
    factory = MagicMock(return_value=(AsyncMock(), AsyncMock()))
    monkeypatch.setattr(confirmation, "backend_switch_callbacks", factory)
    discord_confirmation_hook(channel, runtime=runtime, tenant_id=tenant, account_id=account)
    check = factory.call_args.kwargs["current_platform_admin"]
    assert await check("111") is False
    channel.guild.fetch_member.assert_not_awaited()


@pytest.mark.parametrize("state", ["pending", "approved", "denied", "expired", "stopped"])
async def test_complete_backend_loss_list_survives_native_card_rendering(state):
    losses = "Won't be available on openai: files, mcp, memory, model_controls, repository, sandbox, skills, tools"
    prompt = _prompt().model_copy(
        update={
            "admin": True,
            "action": "Switch Research. " + losses,
            "denied_action": "Model unchanged",
            "consequence": losses,
            "detail_lines": ("Optional skill: " + "x" * 1000,),
        }
    )
    card = build_confirmation_card(
        prompt, state=state, token="abcdefgh" if state == "pending" else None
    )
    rendered = "\n".join(_texts(build_confirmation_view(card, prompt)))
    assert (losses in rendered.replace(r"\_", "_")) == (state in {"pending", "approved"})


_INTAKE = str(uuid.UUID(int=7))
_IDS = {
    "company_id": "1" * 20,
    "contact_id": "2" * 20,
    "deal_id": "3" * 20,
    "discord_message_id": "4" * 20,
}


def _lead_prompt(evidence: str, **resolution: object) -> ConfirmationPrompt:
    call = ToolCall(
        tool_use_id="resolve",
        server_name=DAIMON_SERVER_NAME,
        tool_name="lead_intake_resolve",
        input={
            "intake_id": _INTAKE,
            "resolution": {**_IDS, "separate_opportunity_confirmed": True, **resolution}
            | {"evidence": evidence},
        },
    )
    return prompt_for_tool_call(call, requester_platform_user_id="111", now=datetime.now(UTC))


def _lead_view(
    prompt: ConfirmationPrompt, state: ConfirmationCardState = "pending", *, allowed: bool = True
) -> discord.ui.LayoutView:
    async def lead_details(_prompt: ConfirmationPrompt, _clicker: str) -> tuple[str, ...]:
        return ("Live record evidence: " + "*_~`|>\\@everyone " * 200,) if allowed else ()

    card = build_confirmation_card(
        prompt,
        state=state,
        token="tok_abcdefgh" if state == "pending" else None,
        answered_by_platform_user_id=None if state == "pending" else "111",
    )
    return confirmation_module._ConfirmationView(  # pyright: ignore[reportPrivateUsage]
        card, prompt, None, lead_details=lead_details
    )


@pytest.mark.parametrize("state", ["pending", "approved", "denied"])
def test_a_lead_card_keeps_every_selection_visible_in_every_state(
    state: ConfirmationCardState,
) -> None:
    prompt = _lead_prompt("Verified with the sales lead on the call.")
    shown = "\n".join(_texts(_lead_view(prompt, state)))
    for value in (_INTAKE, *_IDS.values()):
        assert value in shown, (state, value)
    assert "Separate opportunity: yes" in shown and "Starter post absent: no" in shown
    assert "Verified with the sales lead" not in shown, "evidence stays behind Details"


async def test_lead_details_send_max_escape_heavy_evidence_in_bounded_pages() -> None:
    evidence = ("*_~`|>\\@everyone " * 200)[:2000]
    prompt = _lead_prompt(evidence)
    click = _interaction(222)
    await _buttons(_lead_view(prompt))[-1].callback(click)
    click.response.defer.assert_awaited_once()
    pages = [_said(sent.kwargs) for sent in click.followup.send.await_args_list]
    assert 1 < len(pages) <= confirmation_module.DETAILS_MAX_PAGES
    assert all(len(page) <= confirmation_module.DETAILS_PAGE_LIMIT for page in pages)
    assert all(not page.endswith("\\") or page.endswith("\\\\") for page in pages)
    assert prompt.detail_lines == ()
    assert "Live record evidence:" in pages[0]
    for sent in click.followup.send.await_args_list:
        assert sent.kwargs["ephemeral"] is True
        assert sent.kwargs["allowed_mentions"].to_dict() == {"parse": []}


def test_details_past_the_page_cap_are_unavailable_rather_than_cut() -> None:
    assert confirmation_module.details_pages(("x" * 2000,) * 4) is not None
    assert confirmation_module.details_pages(("x" * 2000,) * 5) is None
    assert confirmation_module.details_pages(("\\" * 3000,)) is not None


async def test_lead_details_are_refused_to_a_clicker_who_cannot_read_the_lead() -> None:
    prompt = _lead_prompt("Private enquirer evidence that must stay hidden.")
    click = _interaction(333)
    await _buttons(_lead_view(prompt, allowed=False))[-1].callback(click)
    sent = [_said(call.kwargs) for call in click.followup.send.await_args_list]
    assert sent == [confirmation_module.LEAD_DETAILS_REFUSED_MESSAGE]
    click.response.send_message.assert_not_awaited()


async def test_lead_details_without_a_reader_check_are_refused() -> None:
    prompt = _lead_prompt("Private enquirer evidence that must stay hidden.")
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    click = _interaction(333)
    await _buttons(build_confirmation_view(card, prompt))[-1].callback(click)
    sent = [_said(call.kwargs) for call in click.followup.send.await_args_list]
    assert sent == [confirmation_module.LEAD_DETAILS_REFUSED_MESSAGE]


@pytest.mark.parametrize(
    "resolution", [{"company_id": "9" * 200}, {"deal_id": "1\n2"}, {"contact_id": "x" * 121}]
)
def test_a_lead_card_that_cannot_show_its_selections_is_refused(
    resolution: dict[str, object],
) -> None:
    with pytest.raises(ValueError, match="visible_lines"):
        _lead_prompt("Verified with the sales lead on the call.", **resolution)


async def test_lead_details_reload_on_every_click_and_ignore_cached_prompt_lines() -> None:
    prompt = _lead_prompt("Evidence supplied in the proposed resolution.")
    assert prompt.detail_lines == ()
    # Even an old serialized prompt cannot supply the details being returned.
    prompt = prompt.model_copy(update={"detail_lines": ("stale private evidence",)})
    load = AsyncMock(side_effect=[("live evidence v1",), ("live evidence v2",)])
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    view = confirmation_module._ConfirmationView(  # pyright: ignore[reportPrivateUsage]
        card, prompt, None, lead_details=load
    )
    for version in (1, 2):
        click = _interaction(222)
        await _buttons(view)[-1].callback(click)
        assert _said(click.followup.send.await_args.kwargs) == (f"live evidence v{version}")
    assert load.await_count == 2


def test_an_approval_card_shows_the_call_exactly() -> None:
    """The card must show what will run, not a reworded copy of the call."""
    call = ToolCall(
        tool_use_id="tu_1",
        server_name="linear",
        tool_name="create_issue",
        input={"title": "Move the Slack bot to Teams", "description": "Not Discord"},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id="111", now=datetime.now(UTC))
    card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
    view = build_confirmation_view(card, prompt)

    assert 'Create issue "Move the Slack bot to Teams" on linear?' in _texts(view)[0]
    assert card.detail_lines == (
        "Title: Move the Slack bot to Teams",
        "Description: Not Discord",
    )


async def test_runtime_hook_binds_pin_cards_to_the_admitted_origin_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace
    from uuid import uuid4

    from daimon.core import confirmation
    from daimon.core.config import TurnSettings
    from mux.contracts.ids import ChannelRef

    tenant, account = uuid4(), uuid4()
    runtime = MagicMock()
    runtime.settings.turn = TurnSettings(channel_backends=True)
    channel = MagicMock(spec=discord.TextChannel)
    factory = MagicMock(return_value=(AsyncMock(), AsyncMock()))
    monkeypatch.setattr(confirmation, "backend_switch_callbacks", factory)
    admission = SimpleNamespace(origin_channel_id="1561246827452571728")
    discord_confirmation_hook(
        channel,
        runtime=runtime,
        admission=admission,  # pyright: ignore[reportArgumentType]
        tenant_id=tenant,
        account_id=account,
    )
    assert factory.call_args.kwargs["pin_channel"] == ChannelRef(
        tenant_id=str(tenant), platform="discord", channel_id="1561246827452571728"
    )
    discord_confirmation_hook(channel, runtime=runtime, tenant_id=tenant, account_id=account)
    assert factory.call_args.kwargs["pin_channel"] is None, "no admitted channel, no pin card"


async def test_the_admin_cards_capture_no_agent_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The allowlist and pin cards change no agent, so no source is read in a thread or channel."""
    from types import SimpleNamespace
    from uuid import uuid4

    from daimon.core import channel_backend, confirmation
    from daimon.core.config import TurnSettings

    runtime = MagicMock()
    runtime.settings.turn = TurnSettings(channel_backends=True)
    monkeypatch.setattr(confirmation, "backend_switch_callbacks", lambda *_a, **_k: (None, None))
    made = MagicMock()
    monkeypatch.setattr(channel_backend, "make_backend_service", made)
    thread = MagicMock(spec=discord.Thread)
    thread.id, thread.parent_id = 222, 111
    discord_confirmation_hook(
        thread,
        runtime=runtime,
        admission=SimpleNamespace(origin_channel_id="111"),  # pyright: ignore[reportArgumentType]
        tenant_id=uuid4(),
        account_id=uuid4(),
    )
    assert made.call_args.kwargs["capture_source"] is channel_backend.NO_CAPTURE, "in a thread"
    made.reset_mock()
    discord_confirmation_hook(
        MagicMock(spec=discord.TextChannel),
        runtime=runtime,
        admission=SimpleNamespace(origin_channel_id="111"),  # pyright: ignore[reportArgumentType]
        tenant_id=uuid4(),
        account_id=uuid4(),
    )
    assert made.call_args.kwargs["capture_source"] is channel_backend.NO_CAPTURE, "in a channel"


async def test_a_card_still_open_replies_once_mentioning_only_its_requester(monkeypatch) -> None:
    """ROOT 2: a long card pings its requester once in the card's thread."""
    from daimon.core.posted_controls import lifecycle

    monkeypatch.setattr(lifecycle, "REMIND_AFTER_S", 0.02)
    monkeypatch.setattr(lifecycle, "REMIND_MIN_LEFT_S", 0.05)
    prompt = _prompt(expires_in=timedelta(seconds=0.3))
    message = SimpleNamespace(id=7, edit=AsyncMock(), reply=AsyncMock())
    channel = MagicMock()
    channel.send = AsyncMock(return_value=message)
    answer = await discord_confirmation_hook(channel)(prompt)
    assert answer == "expired"
    (call,) = message.reply.await_args_list
    assert call.args == (), "a card carries no content: the mention rides in its text"
    assert _said(call.kwargs) == (
        f"<@{prompt.requester_platform_user_id}> This is still waiting for your click."
    )
    mentions = call.kwargs["allowed_mentions"].to_dict()
    assert mentions.get("parse") == ["users"] and call.kwargs["mention_author"] is False


def _dm_runtime_hook(
    monkeypatch: pytest.MonkeyPatch, *, client: object, guild: object
) -> tuple[MagicMock, AsyncMock]:
    """A runtime hook on a DM channel; returns the backend factory and the tenant lookup."""
    from uuid import uuid4

    from daimon.core import confirmation
    from daimon.core.config import TurnSettings

    runtime = MagicMock()
    runtime.settings.turn = TurnSettings(channel_backends=True)
    factory = MagicMock(return_value=(AsyncMock(), AsyncMock()))
    monkeypatch.setattr(confirmation, "backend_switch_callbacks", factory)
    lookup = AsyncMock(return_value=guild)
    monkeypatch.setattr(confirmation_module, "tenant_guild", lookup)
    discord_confirmation_hook(
        MagicMock(spec=discord.DMChannel),
        runtime=runtime,
        tenant_id=uuid4(),
        account_id=uuid4(),
        client=client,  # pyright: ignore[reportArgumentType]
    )
    return factory, lookup


async def test_dm_admin_card_checks_the_tenants_server_live(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DM has no guild, so the admin re-check reads the turn's tenant server live."""
    guild = MagicMock(spec=discord.Guild)
    guild.owner_id = 999
    member = MagicMock(spec=discord.Member)
    member.id = 111
    member.roles = []
    member.guild_permissions = discord.Permissions(manage_guild=True)
    guild.fetch_member = AsyncMock(return_value=member)
    factory, lookup = _dm_runtime_hook(monkeypatch, client=MagicMock(), guild=guild)
    check = factory.call_args.kwargs["current_platform_admin"]
    assert await check("111") is True
    member.guild_permissions = discord.Permissions.none()
    assert await check("111") is False
    assert guild.fetch_member.await_count == 2
    assert lookup.await_count == 2


async def test_dm_admin_card_without_a_client_or_server_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory, lookup = _dm_runtime_hook(monkeypatch, client=None, guild=MagicMock())
    assert await factory.call_args.kwargs["current_platform_admin"]("111") is False
    lookup.assert_not_awaited()
    factory, lookup = _dm_runtime_hook(monkeypatch, client=MagicMock(), guild=None)
    assert await factory.call_args.kwargs["current_platform_admin"]("111") is False
    lookup.assert_awaited_once()


class _OneSession:
    def __call__(self) -> _OneSession:
        return self

    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(self, *_exc: object) -> None:
        return None


@pytest.mark.parametrize(
    ("platform", "external_id", "cached", "fetched", "expected"),
    [
        ("discord", "42", "cached", None, "cached"),
        ("discord", "42", None, "fetched", "fetched"),
        ("discord", "42", None, discord.NotFound, None),
        ("cli", "42", "cached", None, None),
        ("discord", "not-a-guild", "cached", None, None),
        (None, "42", "cached", None, None),
    ],
)
async def test_tenant_guild_resolves_only_a_discord_tenants_server(
    monkeypatch: pytest.MonkeyPatch,
    platform: str | None,
    external_id: str,
    cached: str | None,
    fetched: object,
    expected: str | None,
) -> None:
    from types import SimpleNamespace
    from uuid import uuid4

    from daimon.core.stores import tenants

    tenant = (
        None if platform is None else SimpleNamespace(platform=platform, external_id=external_id)
    )
    monkeypatch.setattr(tenants, "get_tenant", AsyncMock(return_value=tenant))
    client = MagicMock()
    client.get_guild = MagicMock(return_value=cached)
    if fetched is discord.NotFound:
        client.fetch_guild = AsyncMock(
            side_effect=discord.NotFound(MagicMock(status=404, reason="nf"), "Unknown Guild")
        )
    else:
        client.fetch_guild = AsyncMock(return_value=fetched)
    got = await confirmation_module.tenant_guild(client, _OneSession(), uuid4())  # pyright: ignore[reportArgumentType]
    assert got == expected
    if expected is not None:
        client.get_guild.assert_called_once_with(42)


def test_an_admin_card_shows_its_details_once_without_a_details_button() -> None:
    """Friction #55: the details are inline on an admin card, so no button repeats them."""
    prompt = _prompt().model_copy(update={"admin": True, "detail_lines": ("Model: gpt-6-luna",)})
    view = build_confirmation_view(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh"), prompt
    )
    assert [b.label for b in _buttons(view)] == ["Confirm", "Deny"]
    assert _texts(view).count("Model: gpt-6-luna") == 1


@pytest.mark.parametrize(("channel", "inside"), [(777, True), (888, False)])
async def test_always_click_carries_the_clicks_own_channel_as_its_origin(
    monkeypatch: pytest.MonkeyPatch, channel: int, inside: bool
) -> None:
    """A sealed channel's agent takes the rule from a click inside it, not from elsewhere."""
    from types import SimpleNamespace

    from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
    from daimon.core.authz import Action, AgentRef, Place, authorize

    prompt = _prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": ToolRuleCardReference(
                tenant_id=uuid.uuid4(),
                agent_id="ma-1",
                agent_name="Helper",
                tool_key="linear/create_issue",
                server_url="https://example.test/mcp",
            ),
        }
    )
    answer: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
    view = confirmation_module._ConfirmationView(
        build_confirmation_card(prompt, state="pending", token="tok_abcdefgh", allow_always=True),
        prompt,
        answer,
        rule_factory=MagicMock(),
        rule_subject=AsyncMock(return_value=Subject(is_admin=True, platform_user_id="222")),
    )
    save = AsyncMock(return_value="saved")
    monkeypatch.setattr(confirmation_module, "save_always_allow", save)
    click = _interaction(222)
    click.channel_id = channel
    click.channel = SimpleNamespace(parent_id=None)
    await view._on_always(click)
    subject = save.call_args.kwargs["subject"]
    sealed = TenantAccessPolicy(
        channel_rules={"777": ChannelRule(readers="own", writers="own")},
        agent_rules={"Helper": AgentRule(runs_in=("777",))},
    )
    decision = authorize(
        sealed,
        subject=subject,
        action=Action.SET_AGENT_TOOL_RULE,
        agent=AgentRef.of("Helper"),
        place=Place(),
    )
    assert bool(decision) is inside, decision.reason


# ── The room audience (`audience_hold`): a card carries what the agent wrote ──


class _RoomWorld:
    """The audience of the card's room, changeable between the card and the click."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, mode: str = "on") -> None:
        from daimon.core import channel_audience
        from daimon.core.channel_audience import ChannelAudience

        self.contained = False
        self.mode = mode

        async def fact(
            session: object, *, tenant_id: object, platform: str, channel_id: str, **_: object
        ) -> Any:
            return ChannelAudience(
                contained=self.contained, known=True, narrow=False, source="live"
            )

        # The raw read every deciding path makes through `settled_audience`.
        monkeypatch.setattr(channel_audience, "channel_has_outsiders", fact)

    def hook_channel(self) -> tuple[Any, Any]:
        from daimon.adapters.discord.tool_confirmation import (
            _card_audience_check,  # pyright: ignore[reportPrivateUsage]
        )

        class _Sessions:
            def __call__(self) -> Any:
                return MagicMock(
                    __aenter__=AsyncMock(return_value=MagicMock()),
                    __aexit__=AsyncMock(return_value=False),
                )

        channel = MagicMock(spec=discord.Thread)
        channel.id = 900
        channel.parent_id = 800
        channel.send = AsyncMock(return_value=SimpleNamespace(id=5, edit=AsyncMock()))
        admission = SimpleNamespace(
            hold=None, agent=SimpleNamespace(name="helper"), audience_mode=self.mode
        )
        check = _card_audience_check(
            channel,
            SimpleNamespace(sessionmaker=_Sessions()),  # type: ignore[arg-type]
            uuid.uuid4(),
            admission,  # type: ignore[arg-type]
        )
        return channel, check


def _agent_written_prompt() -> ConfirmationPrompt:
    return _prompt().model_copy(
        update={
            "title": 'Send "Q3 numbers for ACME" to ceo@example.test?',
            "visible_lines": ("Body preview: the churn figures are ...",),
        }
    )


async def test_a_card_with_agent_written_text_is_not_posted_into_a_contained_room(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied

    world = _RoomWorld(monkeypatch)
    channel, check = world.hook_channel()
    world.contained = True
    monkeypatch.setattr(confirmation_module, "_card_audience_check", lambda *a, **k: check)
    with pytest.raises(AdmissionDenied):
        await discord_confirmation_hook(channel)(_agent_written_prompt())
    channel.send.assert_not_awaited()

    world.contained = False  # the same card posts where nobody outside can read
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(_agent_written_prompt()))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    assert "ceo@example.test" in _texts(channel.send.await_args.kwargs["view"])[0]
    waiting.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await waiting


async def test_a_card_in_mode_off_or_shadow_posts_in_a_contained_room(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for mode in ("off", "shadow"):
        world = _RoomWorld(monkeypatch, mode=mode)
        channel, check = world.hook_channel()
        world.contained = True
        monkeypatch.setattr(
            confirmation_module, "_card_audience_check", lambda *a, _c=check, **k: _c
        )
        hook = discord_confirmation_hook(channel)
        waiting = asyncio.create_task(hook(_agent_written_prompt()))
        while not channel.send.await_count:
            await asyncio.sleep(0)
        waiting.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await waiting


async def test_the_answer_and_the_retire_edits_of_a_card_are_gated_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = _RoomWorld(monkeypatch)
    channel, check = world.hook_channel()
    monkeypatch.setattr(confirmation_module, "_card_audience_check", lambda *a, **k: check)
    message = channel.send.return_value
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(_agent_written_prompt()))
    while not channel.send.await_count:
        await asyncio.sleep(0)
    view = channel.send.await_args.kwargs["view"]
    world.contained = True  # an outsider joined while the card waited
    click = _interaction(111)
    await _buttons(view)[0].callback(click)
    click.response.edit_message.assert_not_awaited()
    click.response.defer.assert_awaited_once_with()
    click.edit_original_response.assert_not_awaited()
    notice = click.followup.send.await_args.kwargs
    assert notice["ephemeral"] is True
    result = await asyncio.wait_for(waiting, timeout=1)
    assert isinstance(result, ApprovedConfirmation), "the person's answer still counts"
    await result.retire_unsent()
    message.edit.assert_not_awaited()


@pytest.mark.parametrize("blocked", ["defer", "audience", None])
async def test_a_deferred_approval_press_keeps_the_card_retired(monkeypatch, blocked):
    channel = MagicMock()
    message = SimpleNamespace(id=123, edit=AsyncMock())
    posted, entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    checks = 0

    async def send(**kwargs):
        posted.set()
        return message

    async def check():
        nonlocal checks
        checks += 1
        if blocked == "audience" and checks == 2:
            entered.set()
            await release.wait()

    async def defer():
        if blocked == "defer":
            entered.set()
            await release.wait()

    channel.send = AsyncMock(side_effect=send)
    monkeypatch.setattr(confirmation_module, "_card_audience_check", lambda *a, **k: check)
    waiting = asyncio.create_task(discord_confirmation_hook(channel)(_agent_written_prompt()))
    await posted.wait()
    view = channel.send.await_args.kwargs["view"]
    interaction = _interaction(111)
    interaction.response.defer.side_effect = defer
    click = asyncio.create_task(_buttons(view)[0].callback(interaction))
    retirement = None
    try:
        result = await waiting
        assert isinstance(result, ApprovedConfirmation)
        if blocked is not None:
            interaction.response.defer.assert_awaited_once_with()
            await entered.wait()
            retirement = asyncio.create_task(result.retire_unsent())
            await retirement
            message.edit.assert_awaited_once()
            assert _texts(message.edit.await_args.kwargs["view"])[0] == "**Stopped**"
        release.set()
        await click
        interaction.response.defer.assert_awaited_once_with()
        interaction.response.edit_message.assert_not_awaited()
        interaction.followup.send.assert_not_awaited()
        if blocked is None:
            interaction.edit_original_response.assert_awaited_once()
        else:
            interaction.edit_original_response.assert_not_awaited()
            assert view.answered_edit_done.is_set()
    finally:
        release.set()
        await asyncio.gather(waiting, click, return_exceptions=True)
        if retirement is not None:
            await asyncio.gather(retirement, return_exceptions=True)


async def test_runtime_drains_rule_saves_before_disposal(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from daimon.adapters.discord import runtime
    from daimon.core.scope import DeploymentDefault
    from daimon.core.turn import lifecycle
    from daimon.testing.turn_fakes import deps_for

    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def shutdown(budget):
        calls.append(("drain", budget))
        entered.set()
        await release.wait()

    async def dispose():
        calls.append(("dispose",))

    settings = MagicMock()
    settings.crypto.keys = ()
    settings.notebook.publish_rate_per_hour = 10
    settings.anthropic.skills_requests_per_minute = 10
    monkeypatch.setattr(runtime, "hold_worker_owner", lambda *_args, **_kwargs: nullcontext())
    monkeypatch.setattr(
        runtime, "build_engine", lambda *_args, **_kw: SimpleNamespace(dispose=dispose)
    )
    monkeypatch.setattr(runtime, "build_session_factory", lambda *_args, **_kw: None)
    monkeypatch.setattr(runtime, "build_turn_deps", lambda *_args, **_kw: deps_for())
    monkeypatch.setattr(runtime, "parse_deployment_default", lambda _root: DeploymentDefault())
    monkeypatch.setattr(runtime, "load_billing_config", lambda: None)
    monkeypatch.setattr(runtime, "AsyncAnthropic", lambda **_kw: nullcontext())
    monkeypatch.setattr(runtime, "open_legacy_client", lambda _settings: nullcontext())
    monkeypatch.setattr(runtime, "shutdown_rule_saves", shutdown, raising=False)

    context = runtime.build_runtime(settings)
    await context.__aenter__()
    exiting = asyncio.create_task(context.__aexit__(None, None, None))
    barrier = asyncio.create_task(entered.wait())
    try:
        done, _ = await asyncio.wait({exiting, barrier}, return_when=asyncio.FIRST_COMPLETED)
        if exiting in done:
            await exiting
        assert barrier in done
        assert calls == [("drain", lifecycle.CLEANUP_BUDGET_S)]
        release.set()
        await exiting
        assert calls == [("drain", lifecycle.CLEANUP_BUDGET_S)] + [("dispose",)] * 2
    finally:
        release.set()
        barrier.cancel()
        await asyncio.gather(barrier, exiting, return_exceptions=True)
