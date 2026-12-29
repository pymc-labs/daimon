"""Approval-card edits and rule saves around a successful upstream turn."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMCPToolUseEvent,
    BetaManagedAgentsSessionEndTurn,
    BetaManagedAgentsSessionRequiresAction,
    BetaManagedAgentsSessionStatusIdleEvent,
)
from daimon.adapters.discord import tool_confirmation as cards
from daimon.core.authz import Subject
from daimon.core.confirmation import ApprovedConfirmation
from daimon.core.posted_controls import tool_rule_confirmation as rules
from daimon.core.posted_controls.lifecycle import drain_card_edits, queue_card_edit
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.approvals import interactive_decider
from daimon.core.turn.posture import PolicyApproval
from daimon.testing.turn_fakes import FakeAnthropic, YieldEvent, run_turn_on_leg

from .test_tool_confirmation import (
    _agent_written_prompt,
    _buttons,
    _interaction,
    _texts,
    _tool_rule_card_reference,
)


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("answer", ["approved", "denied"])
async def test_gated_press_defers_before_the_audience_read(
    monkeypatch: pytest.MonkeyPatch, answer: str, queued: bool
) -> None:
    channel = MagicMock()
    message = SimpleNamespace(id=501, edit=AsyncMock(), channel=MagicMock())
    posted = asyncio.Event()
    editing, release = asyncio.Event(), asyncio.Event()
    outside = False
    handler: asyncio.Task[None] | None = None
    order: list[str] = []

    async def send(**kwargs: object) -> SimpleNamespace:
        posted.set()
        return message

    async def blocker() -> None:
        editing.set()
        await release.wait()

    async def audience() -> None:
        order.append("audience")
        if outside:
            raise PermissionError("room is no longer private")

    channel.send = AsyncMock(side_effect=send)
    monkeypatch.setattr(cards, "_card_audience_check", lambda *a, **k: audience)
    hook = cards.discord_confirmation_hook(channel)
    waiting = asyncio.create_task(hook(_agent_written_prompt()))
    try:
        async with asyncio.timeout(2):
            await posted.wait()
            assert order == ["audience"]
            order.clear()
            view = channel.send.await_args.kwargs["view"]
            click = _interaction(111)

            def deferred() -> None:
                order.append("defer")
                click.response.is_done.return_value = True

            click.response.defer.side_effect = deferred
            button = _buttons(view)[0 if answer == "approved" else 1]
            if queued:
                queue_card_edit(
                    blocker(),
                    card_key=view.card_key,
                    failure_errors=(RuntimeError,),
                    failed_event="test.blocker_failed",
                )
                await editing.wait()
                handler = asyncio.create_task(button.callback(click))
                await asyncio.sleep(0)
                assert order[0] == "defer"
                outside = True
                release.set()
                await handler
            else:
                await button.callback(click)
            result = await waiting
            assert await drain_card_edits(1) == 0
            assert order == ["defer", "audience"]
            click.response.defer.assert_awaited_once_with()
            click.response.edit_message.assert_not_awaited()
            if queued:
                click.edit_original_response.assert_not_awaited()
                notice = click.followup.send.await_args.kwargs
                assert notice["ephemeral"] is True
                assert cards.AUDIENCE_CARD_NOTE in _texts(notice["view"])
            else:
                click.edit_original_response.assert_awaited_once()
            if answer == "approved":
                assert isinstance(result, ApprovedConfirmation)
                assert result.answer == answer
            else:
                assert result == answer
    finally:
        release.set()
        waiting.cancel()
        if handler is not None:
            await asyncio.gather(handler, return_exceptions=True)
        await asyncio.gather(waiting, return_exceptions=True)
        await drain_card_edits(1)


@pytest.mark.parametrize("visibility", ["hidden", "changed", "retired", "queued", "retire-queued"])
async def test_always_rechecks_the_room_before_each_public_edit(
    monkeypatch: pytest.MonkeyPatch, visibility: str
) -> None:
    channel = MagicMock()
    message = SimpleNamespace(id=502, edit=AsyncMock(), channel=MagicMock())
    posted = asyncio.Event()
    checking = asyncio.Event()
    editing = asyncio.Event()
    release = asyncio.Event()
    outside = False
    checks: list[int] = []
    retirement_checks: list[bool] = []

    async def send(**kwargs: object) -> SimpleNamespace:
        posted.set()
        return message

    async def slow_edit(**kwargs: object) -> None:
        editing.set()
        await release.wait()

    async def retirement_check() -> None:
        retirement_checks.append(outside)
        if outside:
            raise PermissionError("room is no longer private")

    async def audience() -> None:
        checks.append(len(checks) + 1)
        if outside or visibility == "hidden" or (visibility == "changed" and len(checks) == 2):
            raise PermissionError("room is no longer private")
        if visibility == "retired" and len(checks) == 2:
            checking.set()
            await release.wait()

    channel.send = AsyncMock(side_effect=send)
    prompt = _agent_written_prompt().model_copy(
        update={
            "tool_rules_enabled": True,
            "tool_rule": _tool_rule_card_reference(tenant_id=uuid.uuid4()),
        }
    )
    save = AsyncMock(return_value="saved")
    monkeypatch.setattr(cards, "save_always_allow", save)
    if visibility == "retire-queued":
        monkeypatch.setattr(cards, "_card_audience_check", lambda *a, **k: retirement_check)
    waiting = asyncio.create_task(cards.discord_confirmation_hook(channel)(prompt))
    click = _interaction(222)
    if visibility in {"queued", "retire-queued"}:
        click.edit_original_response.side_effect = slow_edit
    handler: asyncio.Task[None] | None = None
    retirement: asyncio.Task[None] | None = None
    try:
        async with asyncio.timeout(2):
            await posted.wait()
            view = channel.send.await_args.kwargs["view"]
            view._rule_factory = MagicMock()
            view._rule_subject = AsyncMock(
                return_value=Subject(is_admin=True, platform_user_id="222")
            )
            view.audience_check = audience
            handler = asyncio.create_task(view._on_always(click))
            result = await waiting
            assert isinstance(result, ApprovedConfirmation)
            if visibility == "retired":
                await checking.wait()
                retirement = asyncio.create_task(result.retire_unsent())
                await asyncio.sleep(0)
                assert view.retired
                release.set()
                await retirement
            elif visibility in {"queued", "retire-queued"}:
                await editing.wait()
                await handler
                assert click.edit_original_response.await_count == 1
                if visibility == "retire-queued":
                    retirement = asyncio.create_task(result.retire_unsent())
                    await asyncio.sleep(0)
                    assert view.retired
                outside = True
                release.set()
                if retirement is not None:
                    await retirement
            await handler
            assert await rules.drain_rule_saves(1) == 0
            assert await drain_card_edits(1) == 0
            save.assert_awaited_once()
            if visibility != "retire-queued":
                assert checks == [1, 2]
            else:
                assert retirement_checks == [False, True]
            assert click.edit_original_response.await_count == int(visibility != "hidden")
            if visibility != "hidden":
                edited = click.edit_original_response.await_args.kwargs["view"]
                assert "-# Approved once by <@222>" in _texts(edited)
            if visibility == "retired":
                message.edit.assert_awaited_once()
                assert _texts(message.edit.await_args.kwargs["view"])[0] == "**Stopped**"
            else:
                message.edit.assert_not_awaited()
    finally:
        release.set()
        waiting.cancel()
        if handler is not None:
            handler.cancel()
            await asyncio.gather(handler, return_exceptions=True)
        if retirement is not None:
            await asyncio.gather(retirement, return_exceptions=True)
        await asyncio.gather(waiting, return_exceptions=True)
        await rules.drain_rule_saves(1)
        await drain_card_edits(1)


@pytest.mark.parametrize("finish", ["saved", "cancel", "drain"])
async def test_accepted_turn_keeps_its_card_during_a_delayed_rule_save(
    monkeypatch: pytest.MonkeyPatch, finish: str
) -> None:
    fake = FakeAnthropic()
    at = datetime.now(UTC)
    fake.beta.sessions.events.stream_scripts = [
        [
            YieldEvent(
                BetaManagedAgentsAgentMCPToolUseEvent(
                    id="tu_write",
                    type="agent.mcp_tool_use",
                    name="create_issue",
                    input={"title": "Bug"},
                    mcp_server_name="issues",
                    processed_at=at,
                )
            ),
            YieldEvent(
                BetaManagedAgentsSessionStatusIdleEvent(
                    id="pause",
                    type="session.status_idle",
                    stop_reason=BetaManagedAgentsSessionRequiresAction(
                        type="requires_action", event_ids=["tu_write"]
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
    channel = MagicMock()
    message = SimpleNamespace(id=503, edit=AsyncMock(), channel=MagicMock())
    posted = asyncio.Event()
    entered = asyncio.Event()
    release = asyncio.Event()
    completed: list[str] = []

    async def send(**kwargs: object) -> SimpleNamespace:
        posted.set()
        return message

    async def save(*args: object, **kwargs: object) -> rules.SaveResult:
        entered.set()
        await release.wait()
        completed.append("saved")
        return "saved"

    channel.send = AsyncMock(side_effect=send)
    monkeypatch.setattr(cards, "save_always_allow", save)
    reference = _tool_rule_card_reference(tenant_id=uuid.uuid4())
    decide = interactive_decider(
        ToolSafetyPolicy(enabled=True, agent_rules=True),
        requester_platform_user_id="111",
        confirm=cards.discord_confirmation_hook(channel),
        rule_card_for=lambda call: reference,
    )
    turn = asyncio.create_task(
        run_turn_on_leg(
            fake, user_message="file a bug", tool_confirmation=PolicyApproval(decide=decide)
        )
    )
    click = _interaction(222)
    handler: asyncio.Task[None] | None = None
    try:
        async with asyncio.timeout(2):
            await posted.wait()
            view = channel.send.await_args.kwargs["view"]
            view._rule_factory = MagicMock()
            view._rule_subject = AsyncMock(
                return_value=Subject(is_admin=True, platform_user_id="222")
            )
            handler = asyncio.create_task(view._on_always(click))
            await entered.wait()
            final = await turn
            assert final.error is None
            expected = [
                {"type": "user.tool_confirmation", "tool_use_id": "tu_write", "result": "allow"}
            ]

            def confirmations() -> list[dict[str, object]]:
                return [
                    event
                    for _, batch in fake.beta.sessions.events.sent_events
                    for event in batch
                    if event["type"] == "user.tool_confirmation"
                ]

            assert confirmations() == expected
            assert not handler.done()
            assert await rules.drain_rule_saves(0) == 1
            assert await drain_card_edits(1) == 0
            message.edit.assert_not_awaited()
            assert not view.retired
            if finish == "cancel":
                handler.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await handler
            elif finish == "drain":
                await rules.shutdown_rule_saves(0)
                assert await rules.drain_rule_saves(0) == 1
            release.set()
            if finish != "cancel":
                await handler
            assert await rules.drain_rule_saves(1) == 0
            assert await drain_card_edits(1) == 0
            assert completed == ["saved"]
            assert confirmations() == expected
            assert not view.retired
            message.edit.assert_not_awaited()
            edited = click.edit_original_response.await_args.kwargs["view"]
            assert _texts(edited)[0] == "**Approved**"
            assert click.edit_original_response.await_count == 2
            assert "-# Always allowed by <@222>" in _texts(edited)
    finally:
        release.set()
        turn.cancel()
        if handler is not None:
            handler.cancel()
            await asyncio.gather(handler, return_exceptions=True)
        await asyncio.gather(turn, return_exceptions=True)
        await rules.drain_rule_saves(1)
