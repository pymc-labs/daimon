"""A first private message survives another start during agent discovery."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from daimon.adapters.discord.commands import direct_messages as module
from daimon.adapters.discord.commands.cold_dm_views import AgentPicker
from daimon.core.direct_messages import start_dm
from daimon.core.discord_card import component_text
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.testing.builders import admit_chat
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


async def _move_from_other_workspace(real_dm):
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


async def test_picker_burst_answers_in_the_winning_conversation(real_dm, monkeypatch):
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
            monkeypatch.setattr(transport, "handle_async_request", pause_listing)
            click = interaction()
            picked = tasks.create_task(
                answer_question(view, real_dm.tenants[0], agent="maya", click=click)
            )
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

    async def hold_listing():
        if not entered.is_set():
            entered.set()
            await release.wait()

    async def post(*args, **kwargs):
        if sent_text(SimpleNamespace(args=args, kwargs=kwargs)) == module._DROPPED_NOTICE:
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
            winner = await _move_from_other_workspace(real_dm)
            release.set()
            await notice_entered.wait()
            assert (
                len(
                    [
                        row
                        for row in logs
                        if row.get("event") == "discord.dm.dropped"
                        and row.get("reason") == "start_lost"
                    ]
                )
                == 1
            )
            assert real_dm.cog._bursts.join((999, 555), retry) is None
            await real_dm.cog.on_message(retry)
            release_notice.set()
            await opening
    assert (await active(real_dm)).scope_id == winner.scope_id
    assert answers(first) == answers(joined) == answers(retry) == []
    assert [sent_text(call) for call in first.channel.send.await_args_list] == [
        module._DROPPED_NOTICE
    ]
    assert retry.channel.send.await_count >= 1  # the resend has its own outcome
    assert (
        len(
            [
                row
                for row in logs
                if row.get("event") == "discord.dm.dropped" and row.get("reason") == "start_lost"
            ]
        )
        >= 1
    )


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

    async def post(*_, **kwargs):
        if isinstance(kwargs.get("view"), AgentPicker):
            shown.set()
        return sent

    first.channel.send.side_effect = post
    original_put = first.channel.screen.put

    async def pause_edit(message_id, view):
        if module._DROPPED_NOTICE in "\n".join(component_text(view.to_components())):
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
            view = selector(first)
            real_dm.provider.on_listing = hold_listing
            click = interaction()
            picked = asyncio.create_task(
                answer_question(view, real_dm.tenants[0], agent="maya", click=click)
            )
            await entered.wait()
            winner = await _move_from_other_workspace(real_dm)
            release.set()
            await notice_entered.wait()
            assert real_dm.cog._bursts.join((999, 555), retry) is None
            await real_dm.cog.on_message(retry)
            release_notice.set()
            await picked
            await waiting
    assert (await active(real_dm)).scope_id == winner.scope_id
    assert answers(first) == answers(joined) == answers(retry) == []
    assert retry.channel.send.await_count >= 1
    assert (
        sum(
            row.get("event") == "discord.dm.dropped" and row.get("reason") == "pick_failed"
            for row in logs
        )
        == 1
    )
