"""Cold private starts settle every held message when another start wins."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime
from decimal import Decimal
from itertools import product
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import httpx
import pytest
from aioresponses import CallbackResult
from daimon.adapters.slack import direct_messages as dm_module
from daimon.adapters.slack.runtime import new_dm_bursts
from daimon.core import output_delivery
from daimon.core.config import TurnSettings
from daimon.core.direct_messages import (
    COLD_DM_START_LOST,
    DM_AGENT_REFUSED,
    admit_cold_dm,
    cold_dm_text,
    start_cold_dm,
)
from daimon.core.dm_debounce import BurstPhase, PickOutcome
from daimon.core.native_admins import GroupMembersCache
from daimon.core.stores.direct_messages import get_conversation, set_dm_agent_name, set_dm_enabled
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import Role
from daimon.testing.dm_lost_assertions import assert_lost_barrier
from daimon.testing.factories import (
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.settings_mock import mock_settings
from daimon.testing.stopped_clock import stopped_clock
from daimon.testing.turn_fakes import deps_for
from daimon.testing.turn_router import turn_events
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    make_fake_memory_store_handler,
    sse_response,
)
from sqlalchemy import event as sqla_event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs
from yarl import URL

from . import conftest as slack_stand_in
from .conftest import CHAT_OK_PAYLOAD, FakeSlackWebClient, shown_text

TEAM, CHANNEL, USER = "T_ROUTE", "D_COLD", "U1"
KEY = (TEAM, CHANNEL, USER)


def event(text: str, ts: str) -> dict[str, str]:
    return {"type": "message", "channel_type": "im", "channel": CHANNEL,
            "user": USER, "ts": ts, "text": text}  # fmt: skip


def pick(until: str) -> dict[str, object]:
    return {
        "team": {"id": TEAM},
        "user": {"id": USER},
        "channel": {"id": CHANNEL},
        "container": {"message_ts": CHAT_OK_PAYLOAD["ts"]},
        "actions": [{"block_id": until, "selected_option": {"value": "daimon"}}],
    }


class AgentService:
    def __init__(self, agents, environments):
        self.listing_entered = asyncio.Event()
        self.release_listing = asyncio.Event()
        self.pause_next_listing = False
        self.submissions: list[dict] = []
        self.state = FakeSessionsState(FakeMAState())
        self.state.ma.agents.update({a.id: a.model_dump(mode="json") for a in agents})
        roster = MARouter()
        roster.add_agent_list(*agents)
        roster.add_environment_list(*environments)
        for agent in agents:
            roster.add_agent(agent)
        for environment in environments:
            roster.add_environment(environment)
        sessions = make_fake_sessions_handler(self.state)
        memory = make_fake_memory_store_handler()
        submitted = asyncio.Condition()

        async def dispatch(request):
            path = request.url.path
            if request.method == "GET" and path == "/v1/agents" and self.pause_next_listing:
                self.pause_next_listing = False
                self.listing_entered.set()
                await self.release_listing.wait()
            if request.method == "POST" and path.endswith("/events"):
                async with submitted:
                    self.submissions.append(json.loads(request.content))
                    submitted.notify_all()
            if request.method == "GET" and path.endswith("/events/stream"):
                sid = path.split("/")[-3]
                turn_number = len(self.state.events.get(sid, [])) + 1
                service = self

                class AnswerStream(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        async with submitted:
                            await submitted.wait_for(
                                lambda: len(service.submissions) >= turn_number
                            )
                        events = turn_events(
                            agent_text="private answer", event_id_suffix=f"_{turn_number}"
                        )
                        service.state.events.setdefault(sid, []).extend(events)
                        yield sse_response(events).content

                return httpx.Response(
                    200, headers={"content-type": "text/event-stream"}, stream=AnswerStream()
                )
            return combine_handlers(sessions, memory, roster.dispatch)(request)

        self.client = build_fake_anthropic(dispatch)


def sent(fake: FakeSlackWebClient, method: str) -> list[dict]:
    url = URL(f"https://slack.com/api/{method}")
    return [
        request.kwargs["json"]
        for (_, at), requests in fake.mock.requests.items()
        if at == url
        for request in requests
    ]


def respond_with(fake: FakeSlackWebClient, method: str | re.Pattern[str], callback) -> None:
    """Use the shared transport stand-in with a barrier on one API method."""
    url = URL(f"https://slack.com/api/{method}") if isinstance(method, str) else method
    for key, match in list(fake.mock._matches.items()):
        if getattr(match, "url_or_pattern", None) == url:
            del fake.mock._matches[key]
    fake.mock.post(url, callback=callback, repeat=True)


@pytest.fixture
async def real_slack_dm(db_engine, db_clean, monkeypatch, fake_slack_web_client):
    dm_module._COLD_DM_NOTICES.forget(f"{TEAM}:{USER}")
    factory = async_sessionmaker(db_engine, expire_on_commit=False)
    tenants, agents, environments = [], [], []
    async with factory.begin() as session:
        for team in (TEAM, "T_OTHER"):
            tenant = await make_tenant(session, platform="slack", workspace_id=team)
            await make_tenant_config(
                session, tenant=tenant, agent_name="daimon", environment_name="default"
            )
            await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("100"))
            await make_platform_principal(
                session, platform="slack", external_id=USER, tenant=tenant
            )
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
            await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="daimon")
            tenants.append(tenant)
            agents.append(ma_agent(id=f"ag_{team}", name="daimon", tenant_id=tenant.id))
            environments.append(
                ma_environment(id=f"env_{team}", name="default", tenant_id=tenant.id)
            )
        agents.append(ma_agent(id="ag_maya", name="maya", tenant_id=tenants[0].id))
    provider = AgentService(agents, environments)
    settings = mock_settings()
    settings.direct_message_policies = {}
    settings.agent_identity.enabled = False
    settings.turn = TurnSettings()
    deps = deps_for(provider.client, factory)
    client = fake_slack_web_client.client
    monkeypatch.setattr(slack_stand_in, "_current_host_team_id", TEAM)
    # patch-ok: inject the vendor client at the one transport boundary; start, admission and reply run.
    monkeypatch.setattr(dm_module, "resolve_web_client", AsyncMock(return_value=client))
    runtime = MagicMock()
    runtime.sessionmaker = factory
    runtime.dm_bursts = new_dm_bursts()
    runtime.turn_deps = deps
    runtime.anthropic = provider.client
    runtime.settings = settings
    runtime.group_members = GroupMembersCache()
    runtime.http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, json={"ok": True}))
    )
    world = SimpleNamespace(
        factory=factory,
        tenants=tenants,
        provider=provider,
        client=client,
        fake=fake_slack_web_client,
        runtime=runtime,
    )
    try:
        yield world
    finally:
        await provider.client.close()
        await runtime.http_client.aclose()


async def active(world):
    async with world.factory() as session:
        return await get_conversation(
            session, platform="slack", route_key=f"{TEAM}:{CHANNEL}", external_user_id=USER
        )


async def competing_start(
    world, *, other_workspace: bool, agent: str = "daimon", disable_other: bool = True
):
    tenant = world.tenants[int(other_workspace)]
    deps = world.runtime.turn_deps
    admission = await admit_cold_dm(
        deps,
        tenant_id=tenant.id,
        external_user_id=USER,
        channel_id=CHANNEL,
        role=Role.USER,
        role_ids=(),
        verified_membership=None,
        agent_name=agent,
        platform="slack",
    )
    winner = await start_cold_dm(
        deps,
        admission,
        tenant_id=tenant.id,
        workspace_id=tenant.external_id,
        route_key=f"{TEAM}:{CHANNEL}",
        external_user_id=USER,
        platform="slack",
        channel_id=CHANNEL,
    )
    assert winner is not None
    if other_workspace and disable_other:
        async with world.factory.begin() as session:
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    return winner


def answers(world):
    return [
        call.get("text")
        for call in sent(world.fake, "chat.postMessage")
        if call.get("text") == "private answer"
    ]


def visible(world, text: str) -> list[str]:
    return [
        shown_text(call)
        for call in sent(world.fake, "chat.postMessage")
        if shown_text(call) == text
    ]


async def allow_picker(world) -> None:
    async with world.factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=world.tenants[0].id, agent_name=None)
        for name in ("daimon", "maya"):
            await set_grant(
                session,
                tenant_id=world.tenants[0].id,
                agent_name=name,
                who="listed",
                user_ids=[USER],
                group_ids=[],
                set_by=None,
                now=datetime.now(UTC),
            )


async def test_failed_refusal_edit_posts_the_same_refusal_once(real_slack_dm):
    world = real_slack_dm
    await allow_picker(world)
    offered = asyncio.Event()
    delivered: list[str] = []
    failed_refusals: list[str] = []
    failure = aiohttp.ClientConnectionError("edit failed")

    async def post(_url, **kwargs):
        payload = kwargs["json"]
        if "blocks" in payload:
            offered.set()
        else:
            delivered.append(shown_text(payload))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def update(_url, **kwargs):
        failed_refusals.append(shown_text(kwargs["json"]))
        raise failure

    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, "chat.update", update)
    async with hang_limit("Slack refused pick fallback"):
        holding = asyncio.create_task(
            dm_module.handle_direct_message(world.runtime, event("first", "1.1"), team_id=TEAM)
        )
        await offered.wait()
        old = world.runtime.dm_bursts._open[KEY]
        async with world.factory.begin() as session:
            await set_grant(
                session,
                tenant_id=world.tenants[0].id,
                agent_name="daimon",
                who="listed",
                user_ids=[],
                group_ids=[],
                set_by=None,
                now=datetime.now(UTC),
            )
        await dm_module.handle_dm_agent_pick(world.runtime, pick("9999999999"))
        await holding
    assert old.closed and old.refused
    assert failed_refusals == [DM_AGENT_REFUSED]
    assert delivered == [DM_AGENT_REFUSED]
    assert answers(world) == []


async def test_lost_picker_edit_failure_posts_one_fallback_notice(real_slack_dm):
    world = real_slack_dm
    card = (*KEY, "5.5")
    burst = world.runtime.dm_bursts.open(KEY, event("first", "1.1"))
    world.runtime.dm_bursts.remember_card(card, burst)
    delivered: list[str] = []
    attempted: list[str] = []

    async def update(_url, **kwargs):
        attempted.append(shown_text(kwargs["json"]))
        raise aiohttp.ClientConnectionError("edit failed")

    async def post(_url, **kwargs):
        delivered.append(shown_text(kwargs["json"]))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    respond_with(world.fake, "chat.update", update)
    respond_with(world.fake, "chat.postMessage", post)
    with capture_logs() as logs:
        await dm_module._finish_picker(
            world.runtime, world.client, card, burst, PickOutcome.LOST, COLD_DM_START_LOST
        )  # pyright: ignore[reportPrivateUsage]
    assert burst.closed and burst.refused
    assert world.runtime.dm_bursts.join(KEY, event("retry", "1.2")) is None
    assert attempted == [COLD_DM_START_LOST]
    assert delivered == [COLD_DM_START_LOST]
    assert len([row for row in logs if row.get("event") == "slack.dm.start_lost"]) == 1


async def test_expired_picker_edit_failure_posts_one_fallback_notice(real_slack_dm, monkeypatch):
    world = real_slack_dm
    burst = world.runtime.dm_bursts.open(KEY, event("first", "1.1"))
    delivered: list[str] = []
    attempted: list[str] = []

    async def post(_url, **kwargs):
        payload = kwargs["json"]
        if "blocks" not in payload:
            delivered.append(shown_text(payload))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def update(_url, **kwargs):
        attempted.append(shown_text(kwargs["json"]))
        raise aiohttp.ClientConnectionError("edit failed")

    async def react(_item, _on):
        return None

    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, "chat.update", update)
    with monkeypatch.context() as scoped:
        scoped.setattr(dm_module, "PICK_SECONDS", 0)
        await dm_module._pick(world.runtime, world.client, burst, KEY, ("daimon", "maya"), react)  # pyright: ignore[reportPrivateUsage]
    assert burst.closed and not burst.refused
    assert attempted == [dm_module.PICK_EXPIRED]
    assert delivered == [dm_module.PICK_EXPIRED]


@pytest.mark.parametrize("other_workspace", [False, True], ids=["winner", "no-winner"])
async def test_first_burst_lost_start_settles_before_its_notice(real_slack_dm, other_workspace):
    world = real_slack_dm
    provider, runtime = world.provider, world.runtime
    provider.pause_next_listing = True
    notice_entered, release_notice = asyncio.Event(), asyncio.Event()
    notice_attempts: list[str] = []

    async def post(_url, **kwargs):
        if shown_text(kwargs["json"]) == COLD_DM_START_LOST:
            notice_attempts.append(COLD_DM_START_LOST)
            notice_entered.set()
            await release_notice.wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    respond_with(world.fake, "chat.postMessage", post)
    with capture_logs() as logs:
        async with hang_limit("first Slack private burst"):
            first = asyncio.create_task(
                dm_module.handle_direct_message(runtime, event("first", "1.1"), team_id=TEAM)
            )
            await provider.listing_entered.wait()
            await dm_module.handle_direct_message(runtime, event("joined", "1.2"), team_id=TEAM)
            old_burst = runtime.dm_bursts._open[KEY]
            winner = await competing_start(world, other_workspace=other_workspace)
            provider.release_listing.set()
            if other_workspace:
                await notice_entered.wait()
                assert_lost_barrier(
                    old_burst=old_burst,
                    open_bursts=runtime.dm_bursts._open,
                    old_key=KEY,
                    notice_attempts=notice_attempts,
                    expected_notice=COLD_DM_START_LOST,
                    logs=logs,
                    loss_event="slack.dm.start_lost",
                )
                async with world.factory.begin() as session:
                    await set_dm_enabled(session, tenant_id=world.tenants[0].id, enabled=False)
                await dm_module.handle_direct_message(runtime, event("retry", "1.3"), team_id=TEAM)
                assert_lost_barrier(
                    old_burst=old_burst,
                    open_bursts=runtime.dm_bursts._open,
                    old_key=KEY,
                    notice_attempts=notice_attempts,
                    expected_notice=COLD_DM_START_LOST,
                    logs=logs,
                    loss_event="slack.dm.start_lost",
                    retry_outcomes=visible(world, cold_dm_text("slack", dms_on=False)),
                    expected_retry=cold_dm_text("slack", dms_on=False),
                )
                release_notice.set()
            await first
    assert (await active(world)).scope_id == winner.scope_id
    if other_workspace:
        assert answers(world) == []
        assert visible(world, COLD_DM_START_LOST) == [COLD_DM_START_LOST]
    else:
        assert answers(world) == ["private answer"]
        assert len(provider.submissions) == 1
        assert "first" in json.dumps(provider.submissions[0])
        assert "joined" in json.dumps(provider.submissions[0])
        assert set((await active(world)).recent_message_ids) == {"1.1", "1.2"}


@pytest.mark.parametrize("other_workspace", [False, True], ids=["winner", "no-winner"])
async def test_picker_lost_start_settles_without_waiting_for_expiry(real_slack_dm, other_workspace):
    world = real_slack_dm
    provider, runtime = world.provider, world.runtime
    await allow_picker(world)
    offer_entered, notice_entered, release_notice = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    notice_attempts: list[str] = []

    async def post(_url, **kwargs):
        if shown_text(kwargs["json"]) == COLD_DM_START_LOST:
            notice_attempts.append(COLD_DM_START_LOST)
        if "blocks" in kwargs["json"]:
            offer_entered.set()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def update(_url, **kwargs):
        if shown_text(kwargs["json"]) == COLD_DM_START_LOST:
            notice_attempts.append(COLD_DM_START_LOST)
            notice_entered.set()
            await release_notice.wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, "chat.update", update)
    with capture_logs() as logs:
        async with hang_limit("Slack private picker"):
            held = asyncio.create_task(
                dm_module.handle_direct_message(runtime, event("first", "1.1"), team_id=TEAM)
            )
            await offer_entered.wait()
            await dm_module.handle_direct_message(runtime, event("joined", "1.2"), team_id=TEAM)
            old_burst = runtime.dm_bursts._open[KEY]
            provider.pause_next_listing = True
            action = asyncio.create_task(
                dm_module.handle_dm_agent_pick(runtime, pick("9999999999"))
            )
            await provider.listing_entered.wait()
            winner = await competing_start(
                world,
                other_workspace=other_workspace,
                agent="maya" if not other_workspace else "daimon",
            )
            provider.release_listing.set()
            if other_workspace:
                await notice_entered.wait()
                assert_lost_barrier(
                    old_burst=old_burst,
                    open_bursts=runtime.dm_bursts._open,
                    old_key=KEY,
                    notice_attempts=notice_attempts,
                    expected_notice=COLD_DM_START_LOST,
                    logs=logs,
                    loss_event="slack.dm.start_lost",
                )
                async with world.factory.begin() as session:
                    await set_dm_enabled(session, tenant_id=world.tenants[0].id, enabled=False)
                await dm_module.handle_direct_message(runtime, event("retry", "1.3"), team_id=TEAM)
                assert_lost_barrier(
                    old_burst=old_burst,
                    open_bursts=runtime.dm_bursts._open,
                    old_key=KEY,
                    notice_attempts=notice_attempts,
                    expected_notice=COLD_DM_START_LOST,
                    logs=logs,
                    loss_event="slack.dm.start_lost",
                    retry_outcomes=visible(world, cold_dm_text("slack", dms_on=False)),
                    expected_retry=cold_dm_text("slack", dms_on=False),
                )
                release_notice.set()
            await action
            await held
    assert (await active(world)).scope_id == winner.scope_id
    if other_workspace:
        assert answers(world) == []
        assert shown_text(sent(world.fake, "chat.update")[-1]) == COLD_DM_START_LOST
        assert visible(world, cold_dm_text("slack", dms_on=False)) == [
            cold_dm_text("slack", dms_on=False)
        ]
    else:
        assert answers(world) == ["private answer"]
        assert len(provider.submissions) == 1
        assert set((await active(world)).recent_message_ids) == {"1.1", "1.2"}


async def test_foreign_winner_during_picker_is_never_answered(real_slack_dm):
    world = real_slack_dm
    await allow_picker(world)
    provider, runtime = world.provider, world.runtime
    offered, release_offer = asyncio.Event(), asyncio.Event()
    lookup_seen, notice_entered, release_notice = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    notice_attempts: list[str] = []

    async def post(_url, **kwargs):
        if shown_text(kwargs["json"]) == COLD_DM_START_LOST:
            notice_attempts.append(COLD_DM_START_LOST)
        if "blocks" in kwargs["json"]:
            offered.set()
            await release_offer.wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def update(_url, **kwargs):
        if shown_text(kwargs["json"]) == COLD_DM_START_LOST:
            notice_attempts.append(COLD_DM_START_LOST)
            notice_entered.set()
            await release_notice.wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    def saw_route_read(_conn, _cursor, statement, _params, _context, _many):
        if "direct_message_conversations" in statement:
            lookup_seen.set()

    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, "chat.update", update)
    with capture_logs() as logs:
        async with hang_limit("foreign Slack picker winner"):
            held = asyncio.create_task(
                dm_module.handle_direct_message(runtime, event("first", "1.1"), team_id=TEAM)
            )
            await offered.wait()
            await dm_module.handle_direct_message(runtime, event("joined", "1.2"), team_id=TEAM)
            old_burst = runtime.dm_bursts._open[KEY]
            winner = await competing_start(world, other_workspace=True, disable_other=False)
            engine = world.factory.kw["bind"]
            sqla_event.listen(engine.sync_engine, "after_cursor_execute", saw_route_read)
            try:
                release_offer.set()
                await lookup_seen.wait()  # the held picker has read the foreign row
            finally:
                sqla_event.remove(engine.sync_engine, "after_cursor_execute", saw_route_read)
            action = asyncio.create_task(
                dm_module.handle_dm_agent_pick(runtime, pick("9999999999"))
            )
            await notice_entered.wait()
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=runtime.dm_bursts._open,
                old_key=KEY,
                notice_attempts=notice_attempts,
                expected_notice=COLD_DM_START_LOST,
                logs=logs,
                loss_event="slack.dm.start_lost",
            )
            async with world.factory.begin() as session:
                await set_dm_enabled(session, tenant_id=world.tenants[0].id, enabled=False)
            await dm_module.handle_direct_message(runtime, event("retry", "1.3"), team_id=TEAM)
            assert_lost_barrier(
                old_burst=old_burst,
                open_bursts=runtime.dm_bursts._open,
                old_key=KEY,
                notice_attempts=notice_attempts,
                expected_notice=COLD_DM_START_LOST,
                logs=logs,
                loss_event="slack.dm.start_lost",
                retry_outcomes=visible(world, cold_dm_text("slack", dms_on=False)),
                expected_retry=cold_dm_text("slack", dms_on=False),
            )
            release_notice.set()
            await action
            await held
    assert (await active(world)).scope_id == winner.scope_id
    assert answers(world) == []
    assert provider.submissions == []


async def test_late_pick_cannot_settle_a_newer_burst(real_slack_dm):
    world = real_slack_dm
    await allow_picker(world)
    offered = asyncio.Event()

    async def post(_url, **kwargs):
        if "blocks" in kwargs["json"]:
            offered.set()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    respond_with(world.fake, "chat.postMessage", post)
    async with hang_limit("late Slack pick keeps newer burst"):
        waiting = asyncio.create_task(
            dm_module.handle_direct_message(world.runtime, event("first", "1.1"), team_id=TEAM)
        )
        await offered.wait()
        old = world.runtime.dm_bursts._open[KEY]
        world.provider.pause_next_listing = True
        picking = asyncio.create_task(
            dm_module.handle_dm_agent_pick(world.runtime, pick("9999999999"))
        )
        await world.provider.listing_entered.wait()
        await competing_start(world, other_workspace=True)
        old.refuse()
        await world.runtime.dm_bursts.end(old)
        retry = event("new question", "1.2")
        newer = world.runtime.dm_bursts.open(KEY, retry)
        world.provider.release_listing.set()
        await picking
        await waiting
    assert newer.unanswered == [retry]
    assert not newer.closed and not newer.refused
    assert world.runtime.dm_bursts._open.get(KEY) is newer
    assert answers(world) == []


async def test_losing_card_click_cannot_end_an_answer_being_posted(real_slack_dm):
    world = real_slack_dm
    await allow_picker(world)
    burst = world.runtime.dm_bursts.open(KEY, event("first", "1.1"))
    card = (*KEY, CHAT_OK_PAYLOAD["ts"])
    world.runtime.dm_bursts.remember_card(card, burst)
    posting, release_post = asyncio.Event(), asyncio.Event()

    async def react(_item, _on):
        pass

    async def answer(_group):
        posting.set()
        await release_post.wait()

    with capture_logs() as logs:
        async with hang_limit("Slack card cannot stop posted answer"):
            draining = asyncio.create_task(burst.answer(0, react, answer))
            await posting.wait()
            winner = await competing_start(world, other_workspace=True)
            await dm_module.handle_dm_agent_pick(world.runtime, pick("9999999999"))
            assert (await active(world)).scope_id == winner.scope_id
            assert burst.phase is BurstPhase.ANSWERING and not burst.refused
            release_post.set()
            await draining
    assert burst.unanswered == []
    assert not [row for row in logs if row.get("event") == "slack.dm.start_lost"]


@pytest.mark.parametrize(
    ("ending", "edit_fails", "expected"),
    [
        ("expiry", False, "You chose daimon."),
        ("expiry", True, "You chose daimon."),
        ("drain", False, "You chose daimon."),
        ("drain", True, "You chose daimon."),
    ],
)
async def test_picker_ending_stays_when_start_finishes(
    real_slack_dm, monkeypatch, ending, edit_fails, expected
):
    world = real_slack_dm
    await allow_picker(world)
    marked = asyncio.Event()
    delivered: list[str] = []
    attempted: list[str] = []

    async def mark(_url: URL, **_kwargs: Any):
        marked.set()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def post(_url: URL, **kwargs: Any):
        if not kwargs["json"].get("blocks") and shown_text(kwargs["json"]) != "private answer":
            delivered.append(shown_text(kwargs["json"]))
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def update(_url: URL, **kwargs: Any):
        text = shown_text(kwargs["json"])
        attempted.append(text)
        if edit_fails:
            raise aiohttp.ClientConnectionError("edit failed")
        delivered.append(text)
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    respond_with(world.fake, slack_stand_in._REACTIONS_ADD_PATTERN, mark)
    respond_with(world.fake, re.compile(r"https://slack\.com/api/reactions\.remove.*"), mark)
    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, "chat.update", update)
    with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
        async with asyncio.TaskGroup() as tasks:
            holding = tasks.create_task(
                dm_module.handle_direct_message(world.runtime, event("first", "1.1"), team_id=TEAM)
            )
            await clock.finish(marked.wait())
            await dm_module.handle_direct_message(
                world.runtime, event("second", "1.2"), team_id=TEAM
            )
            burst = world.runtime.dm_bursts._open[KEY]
            assert len(burst.unanswered) == 2
            world.provider.pause_next_listing = True
            action = tasks.create_task(
                dm_module.handle_dm_agent_pick(world.runtime, pick("9999999999"))
            )
            await clock.finish(world.provider.listing_entered.wait())
            if ending == "drain":
                world.runtime.dm_bursts.stop()
                assert burst.stopped
            else:
                await clock.advance(dm_module.PICK_SECONDS)
            assert not holding.done() and burst.picking
            with monkeypatch.context() as sweep:
                sweep.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))
                world.provider.release_listing.set()
                await clock.finish(action)
                await clock.finish(holding)
            conversation = await active(world)
            assert conversation is not None
            assert set(conversation.recent_message_ids) == {"1.1", "1.2"}
            if ending == "expiry":
                await dm_module.handle_dm_agent_pick(world.runtime, pick("0"))
    assert len(world.provider.submissions) == 1
    assert attempted == [expected]
    assert delivered == [expected]


async def test_every_picker_ending_wins_once_against_every_other_ending(
    real_slack_dm: SimpleNamespace,
) -> None:
    world = real_slack_dm
    outcomes = {
        PickOutcome.SELECTED: "You chose daimon.",
        PickOutcome.EXPIRED: "This choice expired.\n\nSend a new message to choose again.",
        PickOutcome.REFUSED: "You can't have a private conversation with this agent here.\n\nAsk an admin if you think you should have access.",
        PickOutcome.LOST: "Your message wasn't answered. Send it again.",
        PickOutcome.INTERRUPTED: "Your message wasn't sent. Please send it again.",
    }

    async def check_pair(
        first: PickOutcome, second: PickOutcome, edit_fails: bool, message_ts: str
    ) -> None:
        card = (*KEY, message_ts)
        burst = world.runtime.dm_bursts.open(KEY, event("held", "1.1"))
        world.runtime.dm_bursts.remember_card(card, burst)
        entered, release = asyncio.Event(), asyncio.Event()
        edits: list[str] = []
        visible: list[str] = []

        async def edit(_url: URL, **kwargs: Any):
            assert kwargs["json"]["ts"] == message_ts
            assert kwargs["json"]["blocks"] == []
            edited = shown_text(kwargs["json"])
            edits.append(edited)
            entered.set()
            await release.wait()
            if edit_fails:
                raise aiohttp.ClientConnectionError("edit failed")
            visible.append(edited)
            return CallbackResult(payload=CHAT_OK_PAYLOAD)

        async def post(_url: URL, **kwargs: Any):
            visible.append(shown_text(kwargs["json"]))
            return CallbackResult(payload=CHAT_OK_PAYLOAD)

        respond_with(world.fake, "chat.update", edit)
        respond_with(world.fake, "chat.postMessage", post)
        async with asyncio.TaskGroup() as tasks:
            first_delivery = tasks.create_task(
                dm_module._finish_picker(  # pyright: ignore[reportPrivateUsage]
                    world.runtime, world.client, card, burst, first, outcomes[first]
                )
            )
            try:
                await entered.wait()
                assert burst.pick_outcome is first
                assert burst.closed is (first is not PickOutcome.SELECTED)
                assert burst.refused is (
                    first in {PickOutcome.REFUSED, PickOutcome.LOST, PickOutcome.INTERRUPTED}
                )
                await dm_module._finish_picker(  # pyright: ignore[reportPrivateUsage]
                    world.runtime, world.client, card, burst, second, outcomes[second]
                )
                assert edits == [outcomes[first]]
            finally:
                release.set()
            await first_delivery
        assert visible == [outcomes[first]]
        await world.runtime.dm_bursts.end(burst)

    async with hang_limit("each private-message picker ending"):
        for index, (first, second, edit_fails) in enumerate(
            product(outcomes, outcomes, (False, True))
        ):
            await check_pair(first, second, edit_fails, f"20.{index}")


async def test_slack_picker_notice_survives_cancelled_reaction_cleanup(real_slack_dm):
    expected = "Your message wasn't answered. Send it again."
    world = real_slack_dm
    burst = world.runtime.dm_bursts.open(KEY, event("held", "1.1"))
    card = (*KEY, CHAT_OK_PAYLOAD["ts"])
    world.runtime.dm_bursts.remember_card(card, burst)
    cleaning, release, completed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def react(_item, on):
        if not on:
            cleaning.set()
            await release.wait()
            completed.set()

    await burst.mark(burst.unanswered[0], react)
    async with hang_limit("Slack picker cleanup survives its caller"):
        caller = asyncio.create_task(
            dm_module._finish_picker(
                world.runtime, world.client, card, burst, PickOutcome.LOST, expected
            )
        )
        await cleaning.wait()
        try:
            caller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await caller
            assert [shown_text(call) for call in sent(world.fake, "chat.update")] == [expected]
            assert not burst.unanswered
        finally:
            release.set()
        await completed.wait()


@pytest.mark.parametrize("lookup_first", [False, True], ids=["click-first", "stale-read-first"])
async def test_slack_picker_accepts_the_claim_despite_a_stale_route_read(
    real_slack_dm,
    monkeypatch,
    lookup_first,
):
    expected_confirmation = "You chose daimon."
    expected_answer = ["private answer"]
    world = real_slack_dm
    await allow_picker(world)
    offered, marked, read, release = (asyncio.Event() for _ in range(4))
    paused = False
    pause_next_exit = False
    holder = None
    engine = world.factory.kw["bind"]

    async def post(_url, **kwargs):
        if kwargs["json"].get("blocks"):
            offered.set()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    async def react(_url, **_kwargs):
        marked.set()
        if not lookup_first:
            await release.wait()
        return CallbackResult(payload=CHAT_OK_PAYLOAD)

    def after_read(_conn, _cursor, statement, _params, _context, _many):
        nonlocal pause_next_exit
        if (
            lookup_first
            and not paused
            and offered.is_set()
            and asyncio.current_task() is holder
            and "direct_message_conversations" in statement
        ):
            pause_next_exit = True

    class HoldAfterRouteRead(AsyncSession):
        async def __aexit__(self, *exc):
            nonlocal paused, pause_next_exit
            await super().__aexit__(*exc)
            if pause_next_exit and asyncio.current_task() is holder:
                pause_next_exit = False
                paused = True
                read.set()
                await release.wait()

    world.runtime.sessionmaker = async_sessionmaker(
        engine, class_=HoldAfterRouteRead, expire_on_commit=False
    )
    respond_with(world.fake, "chat.postMessage", post)
    respond_with(world.fake, slack_stand_in._REACTIONS_ADD_PATTERN, react)
    respond_with(world.fake, re.compile(r"https://slack\.com/api/reactions\.remove.*"), react)
    sqla_event.listen(engine.sync_engine, "after_cursor_execute", after_read)
    try:
        with stopped_clock("daimon.core.dm_debounce.monotonic") as clock:
            async with asyncio.TaskGroup() as tasks:
                holder = tasks.create_task(
                    dm_module.handle_direct_message(
                        world.runtime, event("held", "1.1"), team_id=TEAM
                    )
                )
                try:
                    await clock.finish((read if lookup_first else marked).wait())
                    assert await active(world) is None
                    await clock.finish(
                        dm_module.handle_dm_agent_pick(world.runtime, pick("9999999999"))
                    )
                    assert [shown_text(call) for call in sent(world.fake, "chat.update")] == [
                        expected_confirmation
                    ]
                    assert not holder.done()
                    assert not world.provider.submissions
                    if lookup_first:
                        await clock.advance(dm_module.PICK_SECONDS)
                finally:
                    release.set()
                with monkeypatch.context() as sweep:
                    sweep.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))
                    await clock.finish(holder)
    finally:
        sqla_event.remove(engine.sync_engine, "after_cursor_execute", after_read)
    assert answers(world) == expected_answer
    assert len(world.provider.submissions) == 1
    assert visible(world, "Your message wasn't sent. Please send it again.") == []
