"""Private transport regressions through real admission, claims, sessions and provider I/O."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from daimon.adapters.discord.commands import direct_messages as module
from daimon.adapters.discord.commands.cold_dm_views import ChangeButton
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.config import AllowedWorkspacesSettings, TurnSettings
from daimon.core.direct_messages import SEALED_SINCE_MESSAGE
from daimon.core.dm_debounce import RECHECK_S
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import get_conversation, set_dm_agent_name, set_dm_enabled
from daimon.core.turn_queue import TurnQueue
from daimon.testing.builders import admit_chat
from daimon.testing.factories import make_ledger_entry, make_tenant, make_tenant_config
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma import MARouter
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.stopped_clock import stopped_clock
from daimon.testing.turn_fakes import deps_for
from daimon.testing.turn_router import turn_events
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    combine_handlers,
    list_response,
    make_fake_memory_store_handler,
    not_found_response,
    sse_response,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs

from .test_cold_direct_messages import (
    answer_question,
    interaction,
    message,
    offered,
    selector,
    sent_text,
)


class _Provider:
    def __init__(self, agents, environments):
        self.agents = {agent.id: agent for agent in agents}
        self.unavailable = None
        self.submissions = []
        self.streams = []
        self.on_stream = None
        self.answer = "private answer"
        self.submission_ready = asyncio.Condition()
        self.state = FakeSessionsState(FakeMAState())
        self.state.ma.agents.update({agent.id: agent.model_dump(mode="json") for agent in agents})
        self.listings = 0
        self.on_listing = None
        roster = MARouter()
        roster.add_environment_list(*environments)
        for env in environments:
            roster.add_environment(env)
        sessions = make_fake_sessions_handler(self.state)
        memory = make_fake_memory_store_handler()

        async def dispatch(request):
            path = request.url.path
            if (request.method, path) == ("GET", "/v1/agents"):
                self.listings += 1
                if self.on_listing is not None:
                    await self.on_listing()
                return list_response([a.model_dump(mode="json") for a in self.agents.values()])
            if request.method == "GET" and path.startswith("/v1/agents/"):
                agent_id = path.rsplit("/", 1)[-1]
                if self.unavailable == "deleted":
                    return not_found_response("deleted")
                agent = self.agents[agent_id]
                if self.unavailable == "archived":
                    agent = agent.model_copy(update={"archived_at": datetime.now(UTC)})
                elif self.unavailable == "foreign":
                    agent = agent.model_copy(
                        update={
                            "metadata": {
                                **agent.metadata,
                                "daimon_tenant": agents[-1].metadata["daimon_tenant"],
                            }
                        }
                    )
                return httpx.Response(200, json=agent.model_dump(mode="json"))
            if request.method == "POST" and path.endswith("/events"):
                async with self.submission_ready:
                    self.submissions.append(json.loads(request.content))
                    self.submission_ready.notify_all()
            if request.method == "GET" and path.endswith("/events/stream"):
                sid = path.split("/")[-3]
                self.streams.append(sid)
                turn_number = len(self.streams)
                provider = self

                class AnswerStream(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        # The driver opens SSE before posting the user event.
                        # Revoke only after a real model submission was accepted.
                        async with provider.submission_ready:
                            await asyncio.wait_for(
                                provider.submission_ready.wait_for(
                                    lambda: len(provider.submissions) >= turn_number
                                ),
                                timeout=10,
                            )
                        if provider.on_stream is not None:
                            await provider.on_stream()
                        events = turn_events(
                            agent_text=provider.answer, event_id_suffix=f"_{turn_number}"
                        )
                        provider.state.events.setdefault(sid, []).extend(events)
                        yield sse_response(events).content

                return httpx.Response(
                    200, headers={"content-type": "text/event-stream"}, stream=AnswerStream()
                )
            return combine_handlers(sessions, memory, roster.dispatch)(request)

        self.client = build_fake_anthropic(dispatch)

    def add(self, agent):
        self.agents[agent.id] = agent
        self.state.ma.agents[agent.id] = agent.model_dump(mode="json")


@pytest.fixture
async def real_dm(db_engine, db_clean):
    factory = async_sessionmaker(db_engine, expire_on_commit=False)
    tenants, agents, environments = [], [], []
    async with factory.begin() as session:
        for index in range(2):
            tenant = await make_tenant(session, workspace_id=str(700000101 + index))
            await make_tenant_config(
                session, tenant=tenant, agent_name="daimon", environment_name="default"
            )
            await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("100"))
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
            await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="daimon")
            tenants.append(tenant)
            agents.append(ma_agent(id=f"ag_private_{index}", name="daimon", tenant_id=tenant.id))
            if index == 0:
                # Not the default, so only a rule, a pick or a switch reaches it.
                agents.append(ma_agent(id="ag_maya", name="maya", tenant_id=tenant.id))
            environments.append(
                ma_environment(id=f"env_private_{index}", name="default", tenant_id=tenant.id)
            )
    provider = _Provider(agents, environments)
    fetch = AsyncMock(return_value=Membership(is_member=True, role_ids=("123",)))
    bot = MagicMock()
    bot.working_mark = AsyncMock(return_value="👀")
    bot.turn_model_marks = AsyncMock(return_value=())
    bot.draining = False
    bot.runtime.sessionmaker = factory
    bot.runtime.settings = SimpleNamespace(
        discord=None,
        direct_message_policies={},
        features={},
        ops=SimpleNamespace(alert_webhook_url=None),
        turn=TurnSettings(),
        table_rendering={},
        allowed_workspaces=AllowedWorkspacesSettings(),
    )
    bot.runtime.turn_deps = replace(
        deps_for(provider.client, factory),
        membership_resolver=CachedMembershipResolver(fetch),
    )
    bot.get_guild.side_effect = lambda guild_id: SimpleNamespace(name=f"Server {guild_id}")
    bot.turn_queue = TurnQueue(
        platform="discord", global_cap=2, max_queued_per_tenant=2, max_queued=10, max_wait_s=1
    )
    cog = module.DirectMessageCog(bot)
    # Enable the second server only in tests that need a chooser.
    async with factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenants[1].id, enabled=False)
    harness = SimpleNamespace(
        cog=cog, provider=provider, factory=factory, tenants=tenants, fetch=fetch
    )
    try:
        yield harness
    finally:
        await cog.cog_unload()
        await provider.client.close()


async def active(harness):
    async with harness.factory() as session:
        return await get_conversation(
            session, platform="discord", route_key="555", external_user_id="999"
        )


def _not_checked(tenant):
    return f"I couldn't check that you're still in **Server {tenant.external_id}**."


def _closed(tenant):
    """The notice of a DM that closed: which channel to go back to, and in which server."""
    where = f"Channel: <#123>\nServer: Server {tenant.external_id}"
    return f"{SEALED_SINCE_MESSAGE}\n\n{where}"


def answers(msg):
    """Answers the person saw: a plain text send, under the turn's card when there is one."""
    return [
        "private answer"
        for call in msg.channel.send.await_args_list
        # The answer is plain text; its cost footer rides on a `-# ` line below it.
        if (call.args[0] if call.args else call.kwargs.get("content") or "").split("\n-# ")[0]
        == "private answer"
    ]


def model_prompts(provider):
    return [
        block["text"]
        for batch in provider.submissions
        for event in batch["events"]
        if event["type"] == "user.message"
        for block in event["content"]
        if block["type"] == "text"
    ]


async def test_different_simultaneous_first_messages_each_answer_once_in_one_scope(real_dm):
    """The first ordinary message is in discovery when the second joins its open burst."""
    first, second = message(101), message(102)
    first.content, second.content = "first message", "second message"
    assert first.reference is None and second.reference is None
    listing, release, joined = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def hold_listing():
        listing.set()
        await release.wait()

    real_dm.provider.on_listing = hold_listing
    second.add_reaction.side_effect = lambda _: joined.set()
    async with (
        hang_limit("both first direct messages to join and finish"),
        asyncio.TaskGroup() as tasks,
    ):
        tasks.create_task(real_dm.cog.on_message(first))
        await listing.wait()
        tasks.create_task(real_dm.cog.on_message(second))
        await joined.wait()
        release.set()
    row = await active(real_dm)
    assert len(real_dm.provider.submissions) == 2
    prompts = model_prompts(real_dm.provider)
    assert sum(prompt.endswith("\n\nfirst message") for prompt in prompts) == 1
    assert sum(prompt.endswith("\nsecond message") for prompt in prompts) == 1
    assert len(set(real_dm.provider.streams)) == 1, "both turns use the one new private session"
    assert answers(first) == ["private answer"] and answers(second) == ["private answer"]
    assert [entry["text"] for entry in row.history if entry["role"] == "user"] == [
        "first message",
        "second message",
    ]
    assert set(row.recent_message_ids) == {"101", "102"}
    async with real_dm.factory() as session:
        scopes = (
            (await session.execute(text("SELECT scope_id FROM direct_message_conversations")))
            .scalars()
            .all()
        )
    assert scopes == [row.scope_id]


@pytest.mark.parametrize("held_index", [0, 1])
async def test_two_first_replies_each_answer_once_regardless_of_ask_lookup_order(
    real_dm, held_index
):
    """Pause either reply's ask lookup so the other opens the conversation first."""
    first, second = message(101), message(102)
    first.content, second.content = "first reply", "second reply"
    for msg in (first, second):
        msg.reference = discord.MessageReference(
            message_id=200 + msg.id,
            channel_id=msg.channel.id,
            type=discord.MessageReferenceType.reply,
        )

    lookup_entered, release_lookup = asyncio.Event(), asyncio.Event()
    listing_entered, release_listing = asyncio.Event(), asyncio.Event()
    joined = asyncio.Event()
    factory = real_dm.factory
    held_task = None
    paused = False

    class PausedSessions:
        def __call__(self):
            nonlocal paused
            if asyncio.current_task() is not held_task or paused:
                return factory()
            paused = True

            @asynccontextmanager
            async def after_lookup_barrier():
                lookup_entered.set()
                await release_lookup.wait()
                async with factory() as session:
                    yield session

            return after_lookup_barrier()

        def begin(self):
            return factory.begin()

    real_dm.cog.bot.runtime.sessionmaker = PausedSessions()

    async def hold_listing():
        listing_entered.set()
        await release_listing.wait()

    real_dm.provider.on_listing = hold_listing
    held, other = (first, second) if held_index == 0 else (second, first)
    held.add_reaction.side_effect = lambda _: joined.set()
    with capture_logs() as logs:
        async with (
            hang_limit("both first replies to pass ask lookup and finish"),
            asyncio.TaskGroup() as tasks,
        ):
            held_task = tasks.create_task(real_dm.cog.on_message(held))
            await lookup_entered.wait()
            tasks.create_task(real_dm.cog.on_message(other))
            await listing_entered.wait()
            release_lookup.set()
            await joined.wait()
            release_listing.set()

    row = await active(real_dm)
    prompts = model_prompts(real_dm.provider)
    assert row is not None
    assert len(prompts) == len(real_dm.provider.submissions) == 2
    assert prompts[0].endswith(other.content)
    for msg in (first, second):
        assert sum(prompt.endswith(msg.content) for prompt in prompts) == 1
        assert answers(msg) == ["private answer"]
    assert len(set(real_dm.provider.streams)) == 1
    assert sorted(entry["text"] for entry in row.history if entry["role"] == "user") == [
        "first reply",
        "second reply",
    ]
    assert set(row.recent_message_ids) == {"101", "102"}
    assert all(
        entry.get("reason") == "dm_policy"
        for entry in logs
        if entry.get("event") == "discord.dm.suppressed"
    ), "only the disabled workspace may be skipped"
    async with real_dm.factory() as session:
        scopes = (
            (await session.execute(text("SELECT scope_id FROM direct_message_conversations")))
            .scalars()
            .all()
        )
    assert scopes == [row.scope_id]


async def test_duplicate_gateway_delivery_submits_and_answers_once(real_dm):
    first, duplicate = message(101), message(101)
    await asyncio.gather(real_dm.cog.on_message(first), real_dm.cog.on_message(duplicate))
    row = await active(real_dm)
    assert len(real_dm.provider.submissions) == 1
    assert len(answers(first)) + len(answers(duplicate)) == 1
    assert len(row.history) == 2 and row.recent_message_ids == ["101"]


async def test_concurrent_selector_clicks_submit_original_once(real_dm):
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
    msg = message()
    task = await offered(real_dm.cog, msg)
    view = selector(msg)
    await asyncio.gather(
        answer_question(view, real_dm.tenants[0]),
        answer_question(view, real_dm.tenants[1]),
    )
    await asyncio.wait_for(task, 10)
    row = await active(real_dm)
    assert len(real_dm.provider.submissions) == 1
    assert answers(msg) == ["private answer"]
    assert row.tenant_id == real_dm.tenants[0].id and len(row.history) == 2
    assert row.history[0]["text"] == msg.content


@pytest.mark.parametrize("admin", [False, True])
@pytest.mark.parametrize("restriction", ["pin", "isolation"])
async def test_policy_changed_during_real_turn_suppresses_transport(real_dm, admin, restriction):
    real_dm.fetch.return_value = Membership(is_member=True, is_admin=admin)

    async def revoke():
        policy = TenantAccessPolicy(
            agent_rules={"daimon": AgentRule(runs_in=("123",))},
            channel_rules={"123": ChannelRule(readers="own", writers="own")}
            if restriction == "isolation"
            else {},
        )
        async with real_dm.factory.begin() as session:
            await set_access_policy(session, tenant_id=real_dm.tenants[0].id, policy=policy)

    real_dm.provider.on_stream = revoke
    msg = message()
    with capture_logs() as logs:
        await real_dm.cog.on_message(msg)
    reason = "delivery_own_agents_only" if restriction == "isolation" else "delivery_runs_elsewhere"
    assert any(
        entry.get("event") == "discord.dm.suppressed" and entry.get("reason") == reason
        for entry in logs
    )
    assert len(real_dm.provider.submissions) == 1
    assert not answers(msg)
    # The one message says that nobody answered, not what the answer was.
    msg.channel.send.assert_awaited_once()
    assert sent_text(msg.channel.send.await_args) == module._REFUSED_NOTICE


@pytest.mark.parametrize("unavailable", ["archived", "deleted", "foreign", "policy_unreadable"])
async def test_active_route_unavailable_authority_says_so_with_no_model_and_no_rediscovery(
    real_dm, unavailable
):
    await real_dm.cog.on_message(message())
    before = await active(real_dm)
    assert len(real_dm.provider.submissions) == 1
    # Another eligible tenant must never be discovered as a fallback.
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
        if unavailable == "policy_unreadable":
            await session.execute(
                text(
                    "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:id, CAST(:policy AS jsonb))"
                ),
                {"id": before.tenant_id, "policy": '{"unrecognized": true}'},
            )
    real_dm.provider.unavailable = unavailable
    msg = message(102)
    with capture_logs() as logs:
        await real_dm.cog.on_message(msg)
    reason = "policy_unreadable" if unavailable == "policy_unreadable" else "agent_unavailable"
    assert any(
        entry.get("event") == "discord.dm.suppressed" and entry.get("reason") == reason
        for entry in logs
    )
    msg.channel.send.assert_awaited_once()
    assert sent_text(msg.channel.send.await_args) == module._REFUSED_NOTICE
    view = msg.channel.send.await_args.kwargs["view"]
    assert any(isinstance(i, ChangeButton) for i in view.walk_children())
    assert len(real_dm.provider.submissions) == 1
    assert (await active(real_dm)).scope_id == before.scope_id
    assert len(real_dm.provider.state.sessions) == 1


@pytest.mark.parametrize(
    "outcome",
    ["selected", "unconfirmed", "refused", "interrupted", "expired", "stopped", "cancelled"],
)
async def test_waiting_messages_follow_only_the_selected_scope(real_dm, monkeypatch, outcome):
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=0))
    target = real_dm.tenants[1]
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=target.id, enabled=True)
    one, two = _typed("first for the new server", 102), _typed("second for the new server", 103)
    waiting = asyncio.Event()
    release_mark = asyncio.Event()

    async def mark(_emoji):
        waiting.set()
        if outcome in ("stopped", "cancelled"):
            await release_mark.wait()

    one.add_reaction.side_effect = mark

    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(real_dm.cog.on_message(one))
            await clock.finish(waiting.wait())
            await clock.finish(real_dm.cog.on_message(two))
            view = selector(one)
            click = interaction()
            if outcome == "expired":
                await clock.advance(module.SELECTION_SECONDS - 1)
                servers = next(
                    i for i in view.walk_children() if getattr(i, "custom_id", None) == "dmp:server"
                )
                servers._values = ["all"]
                await servers.callback(click)  # looking around buys no more time
                await clock.advance(1)
            else:
                if outcome in ("unconfirmed", "stopped", "cancelled"):
                    real_dm.fetch.return_value = Membership()
                elif outcome == "refused":
                    real_dm.fetch.return_value = Membership(is_member=False)
                elif outcome == "interrupted":
                    click.response.edit_message.side_effect = RuntimeError("interrupted pick")
                await answer_question(view, target, click=click)
            if outcome == "stopped":
                await real_dm.cog.on_drain()
                release_mark.set()
            if outcome == "cancelled":
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await clock.finish(first)
            else:
                await clock.finish(first)

    after = await active(real_dm)
    if outcome == "selected":
        assert after.tenant_id == target.id
        assert model_prompts(real_dm.provider)[-1].endswith(f"{one.content}\n\n{two.content}")
        assert len(real_dm.provider.submissions) == 1
    else:
        assert after is None
        assert not real_dm.provider.submissions
        one.channel.send.assert_awaited_once()  # the question, which says how it ended
        said = one.channel.screen.said()[-1]
        if outcome == "expired":
            assert said == module._UNANSWERED_NOTICE
        elif outcome in ("cancelled", "unconfirmed", "stopped"):
            assert said.startswith(_not_checked(target))
            assert said.endswith(module._DROPPED_NOTICE)
        else:
            assert said == module._DROPPED_NOTICE
    two.channel.send.assert_not_awaited()


async def test_a_picker_opened_during_workflow_lookup_takes_both_first_messages(
    real_dm, monkeypatch
):
    cog = real_dm.cog
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)
    first, second = _typed("first message", 101), _typed("second message", 102)
    checking, release, held = asyncio.Event(), asyncio.Event(), asyncio.Event()
    first.add_reaction.side_effect = lambda _: held.set()
    claim = module.claim_message

    async def claim_after_picker(runtime, msg, tenants, client):
        if msg is second:
            checking.set()
            await release.wait()
        return await claim(runtime, msg, tenants, client)

    monkeypatch.setattr(module, "claim_message", claim_after_picker)
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            following = tasks.create_task(cog.on_message(second))
            await clock.finish(checking.wait())
            waiting = tasks.create_task(cog.on_message(first))
            await clock.finish(held.wait())
            release.set()
            await clock.finish(following)
            await answer_question(selector(first), real_dm.tenants[1])
            await clock.finish(waiting)

    (prompt,) = model_prompts(real_dm.provider)
    assert prompt.endswith("first message\n\nsecond message")


async def test_second_picker_owns_messages_while_the_expired_burst_is_still_open(
    real_dm, monkeypatch
):
    cog = real_dm.cog
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=0))
    target = real_dm.tenants[1]
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=target.id, enabled=True)
    earlier, later = _typed("for the expired picker", 102), _typed("for the second picker", 103)
    earlier_held, later_held = asyncio.Event(), asyncio.Event()
    earlier.add_reaction.side_effect = lambda _: earlier_held.set()
    later.add_reaction.side_effect = lambda _: later_held.set()
    read_conversation = cog._conversation

    async def read_under_route_lock(msg):
        if msg is later:
            assert cog._lock((999, 555)).locked()
        return await read_conversation(msg)

    monkeypatch.setattr(cog, "_conversation", read_under_route_lock)
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(cog.on_message(earlier))
            await clock.finish(earlier_held.wait())
            cog._pending[(999, 555)].expires_at = 0
            second = tasks.create_task(cog.on_message(later))
            await clock.finish(later_held.wait())
            await answer_question(selector(later), target)
            await clock.advance(RECHECK_S)
            await clock.finish(first)
            await clock.finish(second)

    assert (await active(real_dm)).tenant_id == target.id
    (answer,) = model_prompts(real_dm.provider)
    assert answer.endswith(later.content)
    assert earlier.content not in answer


@pytest.mark.parametrize("cancelled", [False, True], ids=["refused", "cancelled"])
async def test_message_arriving_during_a_failed_pick_is_not_sent(real_dm, monkeypatch, cancelled):
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=0))
    target = real_dm.tenants[1]
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=target.id, enabled=True)
    opened = _typed("first question", 101)
    waiting = await offered(real_dm.cog, opened)
    view = selector(opened)
    picking, release, arrived = asyncio.Event(), asyncio.Event(), asyncio.Event()
    queued = _typed("question for the new server", 102)
    marked = asyncio.Event()
    queued.add_reaction.side_effect = lambda _: marked.set()
    opened.channel.send.reset_mock()
    real_dm.fetch.reset_mock()

    async def close_question(**_kwargs):
        picking.set()
        await release.wait()

    claim = module.claim_message

    async def seen(*args):
        result = await claim(*args)
        arrived.set()
        return result

    monkeypatch.setattr(module, "claim_message", seen)
    click = interaction()
    click.response.edit_message.side_effect = close_question
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            picked = tasks.create_task(answer_question(view, target, click=click))
            await clock.finish(picking.wait())
            await clock.finish(real_dm.cog.on_message(queued))
            await clock.finish(arrived.wait())
            await clock.finish(marked.wait())
            if cancelled:
                waiting.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await clock.finish(waiting)
                real_dm.fetch.return_value = Membership()
            else:
                real_dm.fetch.side_effect = lambda _tenant, workspace, _user: (
                    Membership(is_member=False)
                    if workspace == target.external_id
                    else Membership(is_member=True, role_ids=("123",))
                )
            release.set()
            await clock.finish(picked)
            if not cancelled:
                await clock.finish(waiting)

    assert await active(real_dm) is None
    assert not real_dm.provider.submissions
    queued.channel.send.assert_not_awaited()  # one notice for the burst, where it began
    said = [sent_text(call) for call in opened.channel.send.await_args_list]
    (question,) = opened.channel.screen.said()
    assert question.endswith(module._DROPPED_NOTICE)
    assert real_dm.fetch.await_args.args[1] == target.external_id
    assert not said
    if cancelled:
        # The cancellation settled the picker before the click learned why access failed.
        assert question == "Your message wasn't answered. Send it again."


async def moved_chat(real_dm, *context):
    """The conversation that `/dm-me` opens from channel 123 of the first server."""
    from daimon.core.direct_messages import start_dm
    from daimon.core.stores.domain import Role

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
    return await start_dm(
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
        context=context,
    )


async def test_expired_first_selector_cannot_send_into_a_moved_chat(real_dm):
    async with real_dm.factory.begin() as session:
        await set_dm_enabled(session, tenant_id=real_dm.tenants[1].id, enabled=True)

    msg = _typed("question for a server I haven't picked", 101)
    waiting = asyncio.Event()
    msg.add_reaction.side_effect = lambda _: waiting.set()
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            held = tasks.create_task(real_dm.cog.on_message(msg))
            await clock.finish(waiting.wait())
            moved = await moved_chat(real_dm)
            await clock.advance(module.SELECTION_SECONDS)
            await clock.finish(held)

    assert (await active(real_dm)).scope_id == moved.scope_id
    assert not real_dm.provider.submissions
    msg.channel.send.assert_awaited_once()
    assert msg.channel.screen.said() == [module._UNANSWERED_NOTICE]


@pytest.mark.parametrize("seal_during_turn", [False, True], ids=["turn-start", "delivery"])
async def test_moved_source_sealed_is_quarantined_with_one_notice(real_dm, seal_during_turn):
    from daimon.core.handoff_context import TranscriptTurn

    tenant = real_dm.tenants[0]
    await moved_chat(real_dm, TranscriptTurn(role="user", text="source detail"))

    async def seal_source():
        async with real_dm.factory.begin() as session:
            await set_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(channel_rules={"123": ChannelRule(readers="inside")}),
            )

    if seal_during_turn:
        real_dm.provider.on_stream = seal_source
    else:
        await seal_source()
    msg = message()
    await real_dm.cog.on_message(msg)
    assert [sent_text(call) for call in msg.channel.send.await_args_list] == [_closed(tenant)]
    assert len(real_dm.provider.submissions) == int(seal_during_turn)
    assert await active(real_dm) is None
    assert all(
        session.archived_at is not None for session in real_dm.provider.state.sessions.values()
    )


async def _known_conversation(real_dm, monkeypatch, seconds):
    """A person with a conversation already open, and a debounce of `seconds`."""
    await real_dm.cog.on_message(message(100))
    assert len(real_dm.provider.submissions) == 1
    monkeypatch.setattr(module, "debounce_seconds", AsyncMock(return_value=seconds))


def _typed(text, message_id):
    msg = message(message_id)
    msg.content = text
    return msg


async def test_a_burst_waits_for_quiet_then_answers_once(real_dm, monkeypatch):
    await _known_conversation(real_dm, monkeypatch, 0.4)
    one, two, three = _typed("one", 201), _typed("two", 202), _typed("three", 203)
    first = asyncio.create_task(real_dm.cog.on_message(one))
    await asyncio.sleep(0.1)
    await real_dm.cog.on_message(two)
    await asyncio.sleep(0.05)
    one.add_reaction.assert_awaited_once_with("👀")
    two.add_reaction.assert_awaited_once_with("👀")
    assert len(real_dm.provider.submissions) == 1, "no turn starts while the window is open"
    await asyncio.sleep(0.2)
    await real_dm.cog.on_message(three)
    await first
    prompts = model_prompts(real_dm.provider)
    assert len(prompts) == 2, "three messages, one more turn"
    assert prompts[-1].endswith("one\n\ntwo\n\nthree")
    for msg in (one, two, three):
        msg.remove_reaction.assert_awaited_with("👀", real_dm.cog.bot.user)
    assert len(answers(one)) + len(answers(two)) + len(answers(three)) == 1, "one reply"
    row = await active(real_dm)
    assert {"201", "202", "203"} <= set(row.recent_message_ids)


async def test_an_approval_reply_goes_straight_through(real_dm, monkeypatch):
    await _known_conversation(real_dm, monkeypatch, 5.0)
    question, approval = _typed("check this", 301), _typed("yes", 302)
    marked = asyncio.Event()

    async def mark(_emoji):
        marked.set()

    question.add_reaction.side_effect = mark
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(real_dm.cog.on_message(question))
            await clock.finish(marked.wait())
            await clock.finish(real_dm.cog.on_message(approval))
            await clock.finish(first)  # The approval closes the window at once.
    prompts = model_prompts(real_dm.provider)
    assert len(prompts) == 3, "the approval is its own turn"
    assert prompts[1].endswith("check this") and prompts[2].endswith("yes")


async def test_a_lone_approval_reply_is_never_held(real_dm, monkeypatch):
    await _known_conversation(real_dm, monkeypatch, 5.0)
    approval = _typed("yes", 401)
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        await clock.finish(real_dm.cog.on_message(approval))
    approval.add_reaction.assert_not_awaited()
    assert model_prompts(real_dm.provider)[-1].endswith("yes")


async def test_a_debounce_of_zero_answers_each_message_at_once(real_dm, monkeypatch):
    await _known_conversation(real_dm, monkeypatch, 0)
    msg = _typed("hello", 501)
    await real_dm.cog.on_message(msg)
    msg.add_reaction.assert_not_awaited()
    assert len(real_dm.provider.submissions) == 2 and answers(msg) == ["private answer"]
