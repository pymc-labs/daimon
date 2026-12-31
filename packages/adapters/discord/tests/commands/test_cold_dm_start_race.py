"""A first private message survives another start during agent discovery."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord.commands import direct_messages as module
from daimon.adapters.discord.commands.cold_dm_views import AgentPicker
from daimon.core.direct_messages import start_dm
from daimon.core.discord_card import component_text
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.testing.builders import admit_chat
from daimon.testing.dm_lost_assertions import assert_lost_barrier
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from structlog.testing import capture_logs

from .test_cold_direct_messages import answer_question, interaction, selector, sent_text
from .test_cold_dm_real_path import (
    _typed,
    active,
    answers,
    model_prompts,
    moved_chat,
    real_dm,
)

__all__ = ["real_dm"]  # Re-export the real-path fixture for these cases.


async def _move_from_other_workspace(real_dm, *, disable: bool = True):
    tenant = real_dm.tenants[1]
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    deps = real_dm.cog.bot.runtime.turn_deps
    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="999",
        channel_id="123",
        now=datetime.now(UTC),
        role=Role.USER,
        verified_membership=True,
        is_dm=True,
        dm_source_channel_id="123",
    )
    moved = await start_dm(
        deps,
        admission,
        tenant_id=tenant.id,
        platform="discord",
        workspace_id=tenant.external_id,
        route_key="555",
        channel_id="555",
        external_user_id="999",
        source_url="https://discord.com/source",
        source_channel_id="123",
        source_thread_id=None,
        context=(),
    )
    if disable:
        async with real_dm.factory.begin() as session:
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    return moved


@pytest.mark.parametrize(
    "winner_elsewhere", [False, True], ids=["same-workspace", "other-workspace"]
)
async def test_first_burst_survives_a_start_during_discovery(
    real_dm, monkeypatch, winner_elsewhere
):
    entered, release, joined = asyncio.Event(), asyncio.Event(), asyncio.Event()
    transport = real_dm.provider.client._client._transport
    original = transport.handle_async_request

    async def pause_listing(request):
        if request.method == "GET" and request.url.path == "/v1/agents" and not entered.is_set():
            entered.set()
            await release.wait()
        return await original(request)

    monkeypatch.setattr(transport, "handle_async_request", pause_listing)
    first, second = _typed("first question", 101), _typed("joined question", 102)
    second.add_reaction.side_effect = lambda _: joined.set()

    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            opening = tasks.create_task(real_dm.cog.on_message(first))
            await clock.finish(entered.wait())
            await clock.finish(real_dm.cog.on_message(second))
            await clock.finish(joined.wait())
            winner = (
                await _move_from_other_workspace(real_dm)
                if winner_elsewhere
                else await moved_chat(real_dm)
            )
            release.set()
            await clock.finish(opening)

    row = await active(real_dm)
    assert row.scope_id == winner.scope_id
    if winner_elsewhere:
        assert not real_dm.provider.submissions
        assert answers(first) == answers(second) == []
        assert [sent_text(call) for call in first.channel.send.await_args_list] == [
            module._DROPPED_NOTICE
        ]
        second.channel.send.assert_not_awaited()
        return
    assert len(real_dm.provider.submissions) == 2
    assert len(set(real_dm.provider.streams)) == 1
    assert answers(first) == ["private answer"]
    assert answers(second) == ["private answer"]
    assert [entry["text"] for entry in row.history if entry["role"] == "user"] == [
        "first question",
        "joined question",
    ]
    assert set(row.recent_message_ids) == {"101", "102"}
    prompts = model_prompts(real_dm.provider)
    assert sum(prompt.endswith("first question") for prompt in prompts) == 1
    assert sum(prompt.endswith("joined question") for prompt in prompts) == 1


@pytest.mark.parametrize("before_click", [False, True], ids=["during-click", "before-click"])
async def test_picker_burst_answers_in_the_winning_conversation(real_dm, monkeypatch, before_click):
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
    first, second = _typed("first question", 101), _typed("joined question", 102)
    shown, entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    sent = first.channel.send.return_value

    async def post(*_, **kwargs):
        if isinstance(kwargs.get("view"), AgentPicker):
            shown.set()
        return sent

    first.channel.send.side_effect = post
    transport = real_dm.provider.client._client._transport
    original = transport.handle_async_request

    async def pause_listing(request):
        if request.method == "GET" and request.url.path == "/v1/agents" and not entered.is_set():
            entered.set()
            await release.wait()
        return await original(request)

    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            waiting = tasks.create_task(real_dm.cog.on_message(first))
            await clock.finish(shown.wait())
            await clock.finish(real_dm.cog.on_message(second))
            view = selector(first)
            if before_click:
                winner = await moved_chat(real_dm)
            else:
                monkeypatch.setattr(transport, "handle_async_request", pause_listing)
            click = interaction()
            picked = tasks.create_task(
                answer_question(view, real_dm.tenants[0], agent="maya", click=click)
            )
            if not before_click:
                await clock.finish(entered.wait())
                winner = await moved_chat(real_dm)
                release.set()
            await clock.finish(picked)
            await clock.finish(waiting)

    row = await active(real_dm)
    assert row.scope_id == winner.scope_id
    assert len(real_dm.provider.submissions) == 1
    assert model_prompts(real_dm.provider)[-1].endswith("first question\n\njoined question")
    assert answers(first) == ["private answer"]
    assert answers(second) == []
    assert first.channel.screen.said()[-1].endswith("**daimon** in **Server 700000101**")


@pytest.mark.parametrize("requested", [False, True], ids=["unrequested", "person-picked"])
async def test_held_workspace_changes_only_for_a_requested_switch(real_dm, requested):
    original = await moved_chat(real_dm)
    first, approval, third = (
        _typed("first question", 201),
        _typed("yes", 202),
        _typed("third question", 203),
    )
    burst = real_dm.cog._bursts.open((999, 555), first)
    burst.add(approval)
    burst.add(third)
    first_done, continue_groups = asyncio.Event(), asyncio.Event()
    scope_id, tenant_id = original.scope_id, original.tenant_id

    async def answer(group):
        nonlocal scope_id, tenant_id
        scope_id, tenant_id = await real_dm.cog._answer(
            group, scope_id, tenant_id, burst=burst, follow=True
        )
        if group[0] is first:
            first_done.set()
            await continue_groups.wait()

    with capture_logs() as logs:
        async with hang_limit("Discord held workspace remains bound"):
            draining = asyncio.create_task(burst.answer(5.0, real_dm.cog._react, answer))
            await first_done.wait()
            if requested:
                target = real_dm.tenants[1]
                async with real_dm.factory.begin() as session:
                    await set_dm_enabled(session, tenant_id=target.id, enabled=True)
                admission = await admit_chat(
                    real_dm.cog.bot.runtime.turn_deps,
                    target,
                    external_user_id="999",
                    channel_id="123",
                    now=datetime.now(UTC),
                    role=Role.USER,
                    verified_membership=True,
                    is_dm=True,
                    dm_source_channel_id="123",
                )
                real_dm.cog._moves[(999, 555)] = module._Move(
                    tenant=target,
                    admission=admission,
                    remember=False,
                    row=SimpleNamespace(name="daimon", server="Server 700000102"),
                    messages=(first.channel.get_partial_message(888),),
                )
            else:
                foreign = await _move_from_other_workspace(real_dm, disable=False)
                assert foreign.tenant_id != original.tenant_id
            continue_groups.set()
            await draining
    assert answers(first) == ["private answer"]
    losses = sum(
        row.get("event") == "discord.dm.dropped" and row.get("reason") == "conversation_moved"
        for row in logs
    )
    if requested:
        assert answers(approval) == answers(third) == ["private answer"]
        assert len(real_dm.provider.submissions) == 3
        assert (await active(real_dm)).tenant_id == target.id
        assert losses == 0
    else:
        assert burst.closed, "the owner ended this answering burst"
        assert answers(approval) == answers(third) == []
        assert [sent_text(call) for call in approval.channel.send.await_args_list] == [
            module._DROPPED_NOTICE
        ]
        assert third.channel.send.await_count == 0
        assert len(real_dm.provider.submissions) == 1
        assert losses == 1


async def test_picker_burst_scope_replacement_tells_once_and_stops_later_groups(real_dm):
    original = await moved_chat(real_dm)
    first, approval, third = (
        _typed("first question", 301),
        _typed("yes", 302),
        _typed("third question", 303),
    )
    burst = real_dm.cog._bursts.open((999, 555), first)
    burst.add(approval)
    burst.add(third)
    first_done, continue_groups = asyncio.Event(), asyncio.Event()
    scope_id, tenant_id = original.scope_id, original.tenant_id

    async def answer(group):
        nonlocal scope_id, tenant_id
        scope_id, tenant_id = await real_dm.cog._answer(
            group, scope_id, tenant_id, burst=burst, follow=False
        )
        if group[0] is first:
            first_done.set()
            await continue_groups.wait()

    with capture_logs() as logs:
        async with hang_limit("Discord replaced picker scope"):
            draining = asyncio.create_task(burst.answer(5.0, real_dm.cog._react, answer))
            await first_done.wait()
            replacement = await moved_chat(real_dm)
            assert replacement.scope_id != original.scope_id
            continue_groups.set()
            await draining
    losses = [
        row
        for row in logs
        if row.get("event") == "discord.dm.dropped" and row.get("reason") == "conversation_moved"
    ]
    assert len(losses) == 1
    assert answers(first) == ["private answer"]
    assert answers(approval) == answers(third) == []
    assert [sent_text(call) for call in approval.channel.send.await_args_list] == [
        module._DROPPED_NOTICE
    ]
    assert third.channel.send.await_count == 0


async def test_first_burst_releases_before_lost_notice(real_dm):
    entered, release, notice_entered, release_notice = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    first, joined, retry = (
        _typed("first question", 101),
        _typed("joined question", 102),
        _typed("retry question", 103),
    )
    sent = first.channel.send.return_value
    notice_attempts: list[str] = []

    async def hold_listing():
        if not entered.is_set():
            entered.set()
            await release.wait()

    async def post(*args, **kwargs):
        if sent_text(SimpleNamespace(args=args, kwargs=kwargs)) == module._DROPPED_NOTICE:
            notice_attempts.append(module._DROPPED_NOTICE)
            notice_entered.set()
            await release_notice.wait()
        return sent

    first.channel.send.side_effect = post
    real_dm.provider.on_listing = hold_listing
    with capture_logs() as logs:
        async with hang_limit("Discord lost first private burst"):
            opening = asyncio.create_task(real_dm.cog.on_message(first))
            await entered.wait()
            await real_dm.cog.on_message(joined)
            key = (999, 555)
            old_burst = real_dm.cog._bursts._open[key]
            winner = await _move_from_other_workspace(real_dm)
            release.set()
            await notice_entered.wait()
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="start_lost",
            )
            await real_dm.cog.on_message(retry)
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="start_lost",
                retry_outcomes=[sent_text(call) for call in retry.channel.send.await_args_list],
                expected_retry=module._REFUSED_NOTICE,
            )
            release_notice.set()
            await opening
    assert (await active(real_dm)).scope_id == winner.scope_id
    assert answers(first) == answers(joined) == answers(retry) == []
    assert [sent_text(call) for call in first.channel.send.await_args_list] == [
        module._DROPPED_NOTICE
    ]


async def test_picker_releases_before_lost_card_edit(real_dm, monkeypatch):
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
    first, joined, retry = (
        _typed("first question", 101),
        _typed("joined question", 102),
        _typed("retry question", 103),
    )
    shown, entered, release, notice_entered, release_notice = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    sent = first.channel.send.return_value
    notice_attempts: list[str] = []
    cleaning, release_cleanup = asyncio.Event(), asyncio.Event()

    async def remove_mark(*_args, **_kwargs):
        cleaning.set()
        await release_cleanup.wait()

    first.remove_reaction.side_effect = remove_mark

    async def post(*args, **kwargs):
        if isinstance(kwargs.get("view"), AgentPicker):
            shown.set()
        if sent_text(SimpleNamespace(args=args, kwargs=kwargs)) == module._DROPPED_NOTICE:
            notice_attempts.append(module._DROPPED_NOTICE)
        return sent

    first.channel.send.side_effect = post
    original_put = first.channel.screen.put

    async def pause_edit(message_id, view):
        if module._DROPPED_NOTICE in "\n".join(component_text(view.to_components())):
            notice_attempts.append(module._DROPPED_NOTICE)
            notice_entered.set()
            await release_notice.wait()
        return await original_put(message_id, view)

    first.channel.screen.put = pause_edit

    async def hold_listing():
        if not entered.is_set():
            entered.set()
            await release.wait()

    with capture_logs() as logs:
        async with hang_limit("Discord lost private picker"):
            waiting = asyncio.create_task(real_dm.cog.on_message(first))
            await shown.wait()
            await real_dm.cog.on_message(joined)
            key = (999, 555)
            pending = real_dm.cog._pending[key]
            old_burst = real_dm.cog._bursts._open[pending]
            view = selector(first)
            real_dm.provider.on_listing = hold_listing
            click = interaction()
            picked = asyncio.create_task(
                answer_question(view, real_dm.tenants[0], agent="maya", click=click)
            )
            await entered.wait()
            winner = await _move_from_other_workspace(real_dm)
            release.set()
            await cleaning.wait()
            assert real_dm.cog._pending.get(key) is not pending
            assert real_dm.cog._bursts._open.get(pending) is not old_burst
            during_cleanup = _typed("resend during cleanup", 104)
            await real_dm.cog.on_message(during_cleanup)
            assert [sent_text(call) for call in during_cleanup.channel.send.await_args_list] == [
                module._REFUSED_NOTICE
            ]
            release_cleanup.set()
            await notice_entered.wait()
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=pending,
                pending=pending,
                pending_index=real_dm.cog._pending,
                pending_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="pick_failed",
            )
            await real_dm.cog.on_message(retry)
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=pending,
                pending=pending,
                pending_index=real_dm.cog._pending,
                pending_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="pick_failed",
                retry_outcomes=[sent_text(call) for call in retry.channel.send.await_args_list],
                expected_retry=module._REFUSED_NOTICE,
            )
            release_notice.set()
            await picked
            await waiting
    assert (await active(real_dm)).scope_id == winner.scope_id
    assert answers(first) == answers(joined) == answers(retry) == []


@pytest.mark.parametrize("dropped", [False, True])
async def test_lost_switch_releases_burst_before_its_card_edit(real_dm, dropped):
    first = _typed("start", 101)
    await real_dm.cog.on_message(first)
    old_scope = (await active(real_dm)).scope_id
    tenant = real_dm.tenants[0]
    deps = real_dm.cog.bot.runtime.turn_deps
    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="999",
        channel_id="123",
        now=datetime.now(UTC),
        role=Role.USER,
        verified_membership=True,
        is_dm=True,
        dm_source_channel_id="123",
    )
    held, retry = _typed("held question", 202), _typed("retry question", 203)
    key = (999, 555)
    old_burst = real_dm.cog._bursts.open(key, held)
    await old_burst.mark(held, real_dm.cog._react)
    move = module._Move(
        tenant=tenant,
        admission=admission,
        remember=False,
        row=SimpleNamespace(name="daimon", server="Server 700000101"),
        messages=(held.channel.get_partial_message(888),),
    )
    entered, release_start, notice_entered, release_notice = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    notice_attempts: list[str] = []
    original_put = held.channel.screen.put
    original_send = held.channel.send.return_value

    async def post(*args, **kwargs):
        if module._DROPPED_NOTICE in sent_text(SimpleNamespace(args=args, kwargs=kwargs)):
            notice_attempts.append(module._DROPPED_NOTICE)
        return original_send

    held.channel.send.side_effect = post

    async def pause_edit(message_id, view):
        if module._DROPPED_NOTICE in "\n".join(component_text(view.to_components())):
            notice_attempts.append(module._DROPPED_NOTICE)
            notice_entered.set()
            await release_notice.wait()
        return await original_put(message_id, view)

    held.channel.screen.put = pause_edit
    factory = real_dm.factory

    class PausedSessions:
        target: asyncio.Task | None = None
        paused = False
        kw = factory.kw

        def __call__(self):
            return factory()

        def begin(self):
            if asyncio.current_task() is not self.target or self.paused:
                return factory.begin()
            self.paused = True

            @asynccontextmanager
            async def at_start():
                entered.set()
                await release_start.wait()
                async with factory.begin() as session:
                    yield session

            return at_start()

    paused = PausedSessions()
    real_dm.cog.bot.runtime.sessionmaker = paused
    real_dm.cog.bot.runtime.turn_deps = replace(deps, sessionmaker=paused)
    with capture_logs() as logs:
        async with hang_limit("Discord lost switch card"):
            moving = asyncio.create_task(
                real_dm.cog._make_move(held, move, dropped=dropped, burst=old_burst)
            )
            paused.target = moving
            await entered.wait()
            winner = await moved_chat(real_dm)
            assert winner.scope_id != old_scope
            release_start.set()
            await notice_entered.wait()
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="switch_failed",
            )
            await real_dm.cog.on_message(retry)
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=real_dm.cog._bursts._open,
                old_key=key,
                notice_attempts=notice_attempts,
                expected_notice=module._DROPPED_NOTICE,
                logs=logs,
                loss_event="discord.dm.dropped",
                loss_reason="switch_failed",
                retry_outcomes=answers(retry),
                expected_retry="private answer",
            )
            release_notice.set()
            assert await moving is None
    assert (await active(real_dm)).scope_id == winner.scope_id
    assert answers(held) == []


@pytest.mark.parametrize("fallback_fails", [False, True], ids=["fallback-posts", "post-also-fails"])
async def test_lost_picker_edit_failure_uses_one_fallback_notice(real_dm, fallback_fails):
    first = _typed("first question", 101)
    key = (999, 555)
    burst = real_dm.cog._bursts.open(key, first)
    pending = module._PendingSelection(first, 9999999999, burst=burst)
    real_dm.cog._bursts.rekey(key, pending, burst)
    pending.picker = SimpleNamespace(
        message=first.channel.get_partial_message(888), stop=lambda: None
    )
    real_dm.cog._pending[key] = pending
    refused = discord.HTTPException(SimpleNamespace(status=404, reason="Not Found"), "gone")
    first.channel.screen.refuse = refused
    if fallback_fails:
        first.channel.send.side_effect = refused
    with capture_logs() as logs:
        await real_dm.cog._settle(pending, SimpleNamespace(name="daimon", server="Server"))
    assert pending not in real_dm.cog._bursts._open
    assert key not in real_dm.cog._pending
    assert burst.closed and burst.refused
    assert first.channel.send.await_count == 1  # attempted fallback, without escaping
    if not fallback_fails:
        assert sent_text(first.channel.send.await_args) == module._DROPPED_NOTICE
    assert (
        sum(
            row.get("event") == "discord.dm.dropped" and row.get("reason") == "pick_failed"
            for row in logs
        )
        == 1
    )


async def test_lost_switch_card_edit_failure_posts_one_fallback_notice(real_dm):
    first = _typed("held question", 101)
    burst = real_dm.cog._bursts.open((999, 555), first)
    move = SimpleNamespace(messages=(first.channel.get_partial_message(888),), told=False)
    first.channel.screen.refuse = discord.HTTPException(
        SimpleNamespace(status=404, reason="Not Found"), "gone"
    )
    with capture_logs() as logs:
        await real_dm.cog._settle_lost_start(
            first,
            reason="switch_failed",
            tenant_id=real_dm.tenants[0].id,
            burst=burst,
            move=move,
            notice=module._DROPPED_NOTICE,
        )
    assert burst.closed and burst.refused
    assert [sent_text(call) for call in first.channel.send.await_args_list] == [
        module._DROPPED_NOTICE
    ]
    assert len([row for row in logs if row.get("event") == "discord.dm.dropped"]) == 1


@pytest.mark.parametrize(
    ("ending", "start", "edit_fails", "expected"),
    [
        (
            "expiry",
            None,
            True,
            "No agent chosen, so your message wasn't answered. Send it again to choose.",
        ),
        ("expiry", "success", False, "Your message wasn't answered. Send it again."),
        ("expiry", "loss", True, "Your message wasn't answered. Send it again."),
        ("drain", "success", False, "Your message wasn't answered. Send it again."),
    ],
)
async def test_picker_has_one_visible_ending(
    real_dm: SimpleNamespace, ending: str, start: str | None, edit_fails: bool, expected: str
) -> None:
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
    first, second = _typed("first", 101), _typed("second", 102)
    held, entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    first.add_reaction.side_effect = lambda _: held.set()

    async def hold_listing():
        entered.set()
        await release.wait()

    with stopped_clock(
        "daimon.core.dm_debounce.monotonic", f"{module.__name__}.monotonic"
    ) as clock:
        async with asyncio.TaskGroup() as tasks:
            waiting = tasks.create_task(real_dm.cog.on_message(first))
            await clock.finish(held.wait())
            await real_dm.cog.on_message(second)
            pending = real_dm.cog._pending[(999, 555)]
            burst = pending.burst
            assert burst.unanswered == [first, second]
            if edit_fails:
                first.channel.screen.refuse = discord.NotFound(
                    MagicMock(status=404, reason="Not Found"), "gone"
                )
            picked = None
            if start is not None:
                await clock.advance(module.SELECTION_SECONDS - 1)
                real_dm.provider.on_listing = hold_listing
                picked = tasks.create_task(
                    answer_question(selector(first), real_dm.tenants[0], agent="maya")
                )
                await clock.finish(entered.wait())
                assert pending.consumed
            if ending == "drain":
                await real_dm.cog.on_drain()
                assert burst.stopped
            else:
                await clock.advance(1 if start else module.SELECTION_SECONDS)
                assert clock.now() >= pending.expires_at
            await clock.finish(waiting)
            assert burst.closed and not burst.unanswered
            if picked is not None:
                winner = await _move_from_other_workspace(real_dm) if start == "loss" else None
                release.set()
                await clock.finish(picked)
                conversation = await active(real_dm)
                assert conversation is not None
                if winner is None:
                    assert conversation.scope_id == pending.started_scope_id
                    assert conversation.claimed_at is None and not conversation.recent_message_ids
                else:
                    assert conversation.scope_id == winner.scope_id
                    assert pending.started_scope_id is None

    assert not real_dm.provider.submissions
    assert first.channel.screen.said() + [
        sent_text(call) for call in first.channel.send.await_args_list[1:]
    ] == [expected]
    second.channel.send.assert_not_awaited()
