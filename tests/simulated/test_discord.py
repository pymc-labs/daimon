"""Discord turns on every provider, from a fresh install, through the real bot."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from secrets import randbits
from types import SimpleNamespace
from typing import Any

import discord
import httpx
import pytest
from daimon.adapters.discord import bot as discord_bot
from daimon.adapters.discord import tool_confirmation
from daimon.adapters.discord.button_message import ButtonMessage
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.schedules import ScheduleList, _schedules_impl
from daimon.core import session_fence_retry
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import McpSettings, TurnSettings
from daimon.core.continuity.timers import schedule_timer
from daimon.core.evals import eval_tenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_preparation_gate import PreparationGate, pool_headroom
from daimon.core.stores import (
    access_policy,
    audience_facts,
    github_grant_proposals,
    pending_skill_adds,
    thread_sessions,
    usage_events,
)
from daimon.core.stores.discord_message_admissions import claim_message
from daimon.core.stores.domain import FeatureTarget, Role, ThreadSessionRow, TurnOriginRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.routines import create_routine
from daimon.core.stores.tenants import set_turn_cap
from daimon.core.stores.turn_origins import get_live_origin, read_stamp_in
from daimon.core.turn import finalizers
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.prepare import PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.slots import SlotResult
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_queue import TurnTicket
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.discord_surface import OfflineDiscordGateway
from daimon.testing.sim.script import Tool, Turn
from daimon.testing.turn_fakes import read_running_origin
from fastmcp.exceptions import ToolError
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef, Provider, ThreadRef
from mux.state.lease import Lease, LeaseBusy, Slot
from mux.testing.drivers.anthropic.ma import sse_response
from pydantic import HttpUrl, SecretStr
from sqlalchemy import Delete, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .discord import (
    BOT,
    CHANNEL,
    GUILD,
    PERSON,
    Discord,
    _channel,  # pyright: ignore[reportPrivateUsage]  # reuse simulator gateway payloads
    _guild,  # pyright: ignore[reportPrivateUsage]  # reuse simulator gateway payloads
    _user,  # pyright: ignore[reportPrivateUsage]  # reuse simulator gateway payloads
    answer_of,
)
from .world import World, set_agent_backend, world

SEARCH = Tool("discord_search_messages", {"query": "launch notes"}, server="daimon-mcp")


@pytest.mark.parametrize(
    "entrance_group",
    [
        "ingress",
        "capacity-tenant",
        "capacity-global",
        "capacity-granted-before-wait",
        "room-facts-wait",
        "late-facts-refresh",
        "late-facts-tightened",
        "tenant-row-contention",
        "native-rebind",
        "edited-during-preparation",
        "no-edited-to-yes",
        "yes-edited-to-no",
        "evicted-raw-edit",
        "raw-edit-during-prune",
        "cached-edit-during-prune",
        "raw-edit-before-handler",
        "raw-edit-during-lease-wait",
        "unchanged-through-prune",
        "author-changes-before-prune",
        "edit-registration-bound",
        "edit-registration-exit",
        "stop-pending-confirmation",
    ],
)
async def test_gateway_records_evidence_for_a_direct_mention_only(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    entrance_group: str,
) -> None:
    """Share one installation across the database-backed gateway turns."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    mcp = McpSettings(
        public_url=HttpUrl("https://daimon.example.com/mcp"),
        jwt_secret=None if entrance_group == "native-rebind" else SecretStr("test" * 8),
    )
    async with world(sessions, turn=TurnSettings(channel_backends=True), mcp=mcp) as w:
        preparation_gate = PreparationGate(1)
        w.deps = replace(w.deps, preparation_gate=preparation_gate)
        d = Discord(w)
        await d.install()
        if entrance_group == "native-rebind":
            await _on(w, d, "openai")
        observed: list[tuple[TurnOriginRow, Lease | None]] = []
        authors: dict[uuid.UUID, str | None] = {}
        released: list[uuid.UUID] = []
        bound_origins: dict[str, TurnOriginRow] = {}
        queries: list[str] = []
        confirmations: list[tuple[bool, bool]] = []
        preparation_edit = entrance_group in {
            "edited-during-preparation",
            "no-edited-to-yes",
            "yes-edited-to-no",
            "evicted-raw-edit",
            "edit-registration-bound",
        }
        prune_edit = entrance_group in {
            "raw-edit-during-prune",
            "cached-edit-during-prune",
            "unchanged-through-prune",
            "author-changes-before-prune",
        }
        raw_before_handler = entrance_group == "raw-edit-before-handler"
        raw_during_lease = entrance_group == "raw-edit-during-lease-wait"
        registration_exit = entrance_group == "edit-registration-exit"
        mention_case = (
            preparation_edit
            or prune_edit
            or raw_before_handler
            or raw_during_lease
            or registration_exit
        )
        confirmation = entrance_group in ("no-edited-to-yes", "yes-edited-to-no")
        proposal_agent = uuid.uuid4()
        leases: dict[str, Lease] = {}
        acquire = PostgresStateStore.acquire_lease
        lease_busy, retry_lease = asyncio.Event(), asyncio.Event()
        blocking_lease: Lease | None = None
        holder_store: PostgresStateStore | None = None
        block_next_acquisition = False
        mapped_grants: list[str | None] = []

        async def acquire_lease(
            store: PostgresStateStore,
            slot: Slot,
            *,
            holder: str,
            turn_id: str,
            now: datetime,
            ttl: timedelta,
        ) -> Lease:
            nonlocal holder_store, block_next_acquisition, blocking_lease
            if block_next_acquisition:
                block_next_acquisition = False
                holder_store = store
                blocking_lease = await acquire(
                    store, slot, holder="another-worker", turn_id="ahead", now=now, ttl=ttl
                )
            try:
                lease = await acquire(store, slot, holder=holder, turn_id=turn_id, now=now, ttl=ttl)
            except LeaseBusy:
                lease_busy.set()
                raise
            leases[slot.thread.thread_id] = lease
            return lease

        async def original_evidence(db: AsyncSession, origin_id: uuid.UUID):
            return (
                await db.execute(
                    text(
                        "SELECT direct_mention_user_id, door_release_evidence FROM turn_origins WHERE id = :id"
                    ),
                    {"id": origin_id},
                )
            ).one()

        release_acquisition = PostgresStateStore.release_lease

        async def observe_release(store: PostgresStateStore, lease: Lease) -> None:
            origin = bound_origins.pop(lease.turn_id, None)
            if origin is not None:
                async with sessions() as db:
                    assert await original_evidence(db, origin.id) == (str(PERSON), None)
                    current = await get_live_origin(
                        db,
                        origin_id=origin.id,
                        tenant_id=origin.tenant_id,
                        platform="discord",
                        now=datetime.now(UTC),
                    )
                assert current is not None
                assert (current.chat_session_id, current.lease_holder, current.lease_fence) == (
                    None,
                    None,
                    None,
                )
                assert current.platform_message_id == origin.platform_message_id
                released.append(origin.id)
            await release_acquisition(store, lease)

        monkeypatch.setattr(PostgresStateStore, "acquire_lease", acquire_lease)
        monkeypatch.setattr(PostgresStateStore, "release_lease", observe_release)
        provider = w.openai.handle if entrance_group == "native-rebind" else w.api.handle
        sending, release_send, capacity_wait = asyncio.Event(), asyncio.Event(), asyncio.Event()
        stopping = entrance_group == "stop-pending-confirmation"
        clicking_stop = False
        posted_events: list[str] = []
        interrupt_subscribed, release_interrupt = asyncio.Event(), asyncio.Event()

        def assert_evidence(*expected: tuple[str, str | None]) -> None:
            assert [row.platform_message_id for row, _ in observed] == [
                message_id for message_id, _ in expected
            ], "these messages reached the provider"
            for (row, lease), (message_id, mention) in zip(observed, expected, strict=True):
                assert authors[row.id] == (str(PERSON) if mention is not None else None)
                fields = (
                    row.direct_mention_message_id,
                    row.lease_holder,
                    row.lease_fence,
                    row.door_release_revision,
                )
                if mention is None:
                    assert fields == (None, None, None, None), (
                        f"no evidence for message {message_id}"
                    )
                else:
                    assert lease is not None, "the stamped turn holds a lease"
                    assert fields == (mention, lease.holder, lease.fence, None)

        async def observe_send(request: httpx.Request) -> httpx.Response:
            if clicking_stop and request.url.path.endswith("/events/stream"):
                interrupt_subscribed.set()
                await release_interrupt.wait()
                return sse_response(
                    [w.api._event("session.status_idle", stop_reason={"type": "end_turn"})]
                )
            if request.method == "POST" and request.url.path.endswith("/events"):
                events = json.loads(request.content)["events"]
                if stopping:
                    posted_events.extend(event["type"] for event in events)
                input_types = {"user.message", "agent.session.input.message"}
                event = next((event for event in events if event["type"] in input_types), None)
                if event is None:
                    return await provider(request)
                row = await read_running_origin(sessions, d.tenant_id, "discord")
                lease = leases.get(row.thread_id)
                observed.append((row, lease))
                async with sessions() as db:
                    author, release = await original_evidence(db, row.id)
                    authors[row.id] = author
                    assert release is None
                    if row.lease_holder is not None:
                        assert lease is not None and row.chat_session_id is not None
                        expected_principal = await db.scalar(
                            text(
                                "SELECT id FROM platform_principals WHERE tenant_id = :tenant "
                                "AND platform = 'discord' AND external_id = :author"
                            ),
                            {"tenant": row.tenant_id, "author": str(PERSON)},
                        )
                        stamp = await read_stamp_in(
                            db, origin_id=row.id, grant=row.chat_session_id, lease=lease
                        )
                        assert stamp is not None
                        assert stamp.principal_id == expected_principal
                        assert (
                            stamp.author_id == str(PERSON)
                            and stamp.message_id == row.platform_message_id
                        )
                        bound_origins[lease.turn_id] = row
                    elif raw_during_lease and row.platform_message_id == "5056":
                        assert row.chat_session_id is not None and lease is not None
                        assert (
                            await read_stamp_in(
                                db,
                                origin_id=row.id,
                                grant=row.chat_session_id,
                                lease=lease,
                            )
                            is None
                        )
                if row.lease_holder is not None or (
                    row.platform_message_id == "5056" and raw_during_lease
                ):
                    async with sessions() as db:
                        mapping = await thread_sessions.get_live_thread_session(
                            db,
                            tenant_id=row.tenant_id,
                            platform="discord",
                            thread_id=row.thread_id,
                            account_id=row.account_id,
                        )
                    assert mapping is not None and mapping.effective_config is not None
                    mapped_grants.append(mapping.effective_config.chat_session_id)
                    assert row.chat_session_id == mapping.effective_config.chat_session_id
                    assert lease is not None and lease.slot == Slot(
                        thread=ThreadRef(
                            channel=ChannelRef(
                                tenant_id=str(row.tenant_id),
                                platform="discord",
                                channel_id=mapping.channel_id or "",
                            ),
                            thread_id=row.thread_id,
                        ),
                        account_id=str(row.account_id),
                    )
                if row.platform_message_id == "5056":
                    content = event["content"][0]["text"]
                    query = re.search(r"<user_query\b[^>]*>(.*?)</user_query>", content, re.S)
                    assert query is not None, content
                    queries.append(query[1])
                    if confirmation:
                        async with sessions.begin() as db:
                            skill = await pending_skill_adds.consume_pending_skill_add(
                                db,
                                origin=row,
                                ma_agent_id=row.responder_ma_agent_id,
                                content_hash="preview",
                                now=datetime.now(UTC),
                            )
                            grant = await github_grant_proposals.consume(
                                db,
                                tenant_id=row.tenant_id,
                                account_id=row.account_id,
                                platform_user_id=str(PERSON),
                                platform="discord",
                                thread_id=row.thread_id,
                                agent_id=proposal_agent,
                                repo_name="example/repo",
                                ability="read",
                                origin_id=row.id,
                                origin_created_at=row.created_at,
                            )
                        confirmations.append((skill, grant))
                if row.platform_message_id in ("5018", "5044"):
                    sending.set()
                    await release_send.wait()
            return await provider(request)

        if entrance_group == "native-rebind":
            monkeypatch.setattr(w.openai, "handle", observe_send)
        else:
            monkeypatch.setattr(w.api, "handle", observe_send)
        w.script.add(Turn("Here is the first answer."))

        async def drain_callbacks() -> None:
            await asyncio.gather(*d.bot.tasks)

        with monkeypatch.context() as opening:
            if mention_case or stopping:
                opening.setattr(d, "settle", drain_callbacks)
            first = await d.say("Open a thread.")
        answer = answer_of(first)
        assert "Here is the first answer." in answer
        thread = d.thread_of_last_reply()
        gateway = d.http.connection_state
        message = d.http.history[CHANNEL][0]
        assert_evidence(("5001", None))
        native_grant = observed[0][0].chat_session_id
        first_origin = observed[0][0]
        observed.clear()

        if stopping:
            card_posted = asyncio.Event()
            wait_confirmation = tool_confirmation.wait_local_confirmation
            create_task = asyncio.create_task
            revoke_started = asyncio.Event()
            revoke_tasks: list[asyncio.Task[Any]] = []

            def track_task(coro, *, name=None, **options):
                task = create_task(coro, name=name, **options)
                if name == "turn.read_binding_stop":
                    revoke_tasks.append(task)
                    revoke_started.set()
                return task

            async def observe_card(*args, **kwargs):
                card_posted.set()
                return await wait_confirmation(*args, **kwargs)

            async def drain_click() -> None:
                await asyncio.gather(
                    *d.bot.tasks,
                    *(
                        task
                        for task in asyncio.all_tasks()
                        if task.get_name().startswith("discord-ui-view-dispatch-")
                    ),
                )
                await asyncio.gather(*d.bot._output_sweeps.values(), *finalizers.PENDING_FINALIZERS)

            monkeypatch.setattr(tool_confirmation, "wait_local_confirmation", observe_card)
            watch = Tool(
                "create_watch", {"source": "https://feeds.example.com/news"}, server="daimon-mcp"
            )
            w.script.add(Turn("Watching the feed now.", watch))
            posted_events.clear()
            async with asyncio.timeout(3):
                monkeypatch.setattr(d, "settle", card_posted.wait)
                asked = await d.say("Watch the news feed.", thread=thread)
                assert asked[-1].endswith("Approve\nDeny\nDetails"), asked
                assert_evidence(("5002", "5002"))
                ((origin, _),) = observed
                assert origin.chat_session_id is not None, "the stamped reply has a grant"
                assert origin.lease_holder is not None, "the stamped reply has a holder"
                assert origin.lease_fence is not None and origin.lease_fence > 0
                due = datetime.now(UTC) + timedelta(days=1)
                async with sessions.begin() as db:
                    routine = await create_routine(
                        db,
                        tenant_id=origin.tenant_id,
                        created_by_user_id=str(PERSON),
                        agent_id=origin.responder_ma_agent_id,
                        agent_name=origin.responder_name,
                        cron_expr="0 9 * * *",
                        timezone_="UTC",
                        trigger_message="Post the digest.",
                        next_fire_at=due,
                    )
                timer_id = await schedule_timer(
                    sessions,
                    tenant_id=origin.tenant_id,
                    platform="discord",
                    parent_channel_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    requester_account_id=origin.account_id,
                    requester_external_user_id=str(PERSON),
                    target_ma_agent_id=origin.responder_ma_agent_id,
                    target_name=origin.responder_name,
                    note="Check the digest.",
                    fire_at=due,
                )
                runtime = McpRuntime(w.sessions, w.anthropic, w.settings, w.deps.deployment_default)
                auth = AuthIdentity(
                    tenant_id=origin.tenant_id,
                    account_id=origin.account_id,
                    role=Role.USER,
                    platform="discord",
                    external_id=str(GUILD),
                    platform_user_id=str(PERSON),
                    chat_session_id=origin.chat_session_id,
                    chat_agent_id=derive_agent_uuid(
                        tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
                    ),
                    is_chat_execution=True,
                )
                listed = await _schedules_impl(runtime, auth, action="list")
                assert isinstance(listed, ScheduleList)
                assert {(item.kind, item.id) for item in listed.items} == {
                    ("reminder", str(timer_id)),
                    ("routine", str(routine.id)),
                }
                listed = await _schedules_impl(runtime, auth, action="list", kind="routine")
                assert isinstance(listed, ScheduleList)
                assert [(item.kind, item.id) for item in listed.items] == [
                    ("routine", str(routine.id))
                ]
                async with sessions.begin() as db:
                    await set_feature_value(
                        db,
                        tenant_id=origin.tenant_id,
                        target=FeatureTarget("channel", channel_id=origin.parent_channel_id),
                        key="routines",
                        value="off",
                        set_by=None,
                        surface="chat",
                    )

                async def channel_schedules() -> tuple[ScheduleList, str]:
                    listed = await _schedules_impl(runtime, auth, action="list")
                    assert isinstance(listed, ScheduleList)
                    assert [(item.kind, item.id) for item in listed.items] == [
                        ("reminder", str(timer_id))
                    ], "only the reminder is visible with channel routines turned off"
                    assert any("turned off" in note for note in listed.notes)
                    with pytest.raises(ToolError, match="turned off") as refusal:
                        await _schedules_impl(runtime, auth, action="list", kind="routine")

                    return listed, str(refusal.value)

                schedules_before_stop = await channel_schedules()
                clicking_stop = True
                monkeypatch.setattr(asyncio, "create_task", track_task)
                monkeypatch.setattr(d, "settle", drain_click)
                click = asyncio.create_task(d.press("Stop"))
                try:
                    await interrupt_subscribed.wait()
                    await revoke_started.wait()
                    (revoke,) = revoke_tasks
                    await revoke
                    assert posted_events == ["user.message"]
                    assert await channel_schedules() == schedules_before_stop
                    async with sessions() as db:
                        revoked = await get_live_origin(
                            db,
                            origin_id=origin.id,
                            tenant_id=origin.tenant_id,
                            platform="discord",
                            now=datetime.now(UTC),
                        )
                        assert await original_evidence(db, origin.id) == (str(PERSON), None)
                        lease = leases[origin.thread_id]
                        assert (
                            await read_stamp_in(
                                db,
                                origin_id=origin.id,
                                grant=origin.chat_session_id,
                                lease=lease,
                            )
                            is None
                        )
                    assert revoked is not None, "the running origin survives the early revoke"
                    assert revoked.chat_session_id == origin.chat_session_id
                    assert revoked.lease_holder == origin.lease_holder
                    assert revoked.lease_fence == origin.lease_fence
                    assert revoked.memory_read_only == origin.memory_read_only
                    assert revoked.platform_message_id == "5002"
                    assert revoked.direct_mention_message_id is None
                finally:
                    release_interrupt.set()
                    await click
            assert posted_events == ["user.message", "user.interrupt"]
            assert released == [origin.id]
            shown = d.http.surface(thread).surviving_messages()
            assert not any(
                {"Approve", "Stop"}.intersection(post.component_labels) for post in shown
            )
            assert any("Stopped." in text for text in d.texts()), d.texts()
            assert all("Watching the feed now." not in text for text in d.texts())
            assert not d.bot.errors
            w.network.assert_clean()
            return

        if mention_case:
            initial, edited = {
                "no-edited-to-yes": ("no", "yes"),
                "yes-edited-to-no": ("yes", "no"),
            }.get(entrance_group, ("Original request.", "Edited request."))
            if confirmation:
                # The next ordinary reply settles both proposals for this person and thread.
                prior = first_origin.model_copy(update={"thread_id": str(thread)})
                async with sessions.begin() as db:
                    await pending_skill_adds.record_pending_skill_add(
                        db,
                        origin=prior,
                        ma_agent_id=prior.responder_ma_agent_id,
                        content_hash="preview",
                        now=datetime.now(UTC),
                    )
                    await github_grant_proposals.propose(
                        db,
                        tenant_id=prior.tenant_id,
                        account_id=prior.account_id,
                        platform_user_id=str(PERSON),
                        platform="discord",
                        thread_id=prior.thread_id,
                        agent_id=proposal_agent,
                        repo_name="example/repo",
                        ability="read",
                        origin_id=prior.id,
                    )

            payload = {
                **message,
                "id": "5056",
                "channel_id": str(thread),
                "content": initial if confirmation else f"<@{BOT}> {initial}",
            }
            if confirmation:
                payload["type"] = 19
                payload["message_reference"] = {
                    "message_id": message["id"],
                    "channel_id": str(CHANNEL),
                    "guild_id": message["guild_id"],
                }
            update = deepcopy(payload)
            update["content"] = edited if confirmation else f"<@{BOT}> {edited}"
            update["edited_timestamp"] = "2026-11-19T12:01:00+00:00"

            registrations = d.bot._unedited
            assert not registrations, "the opening message's callback finished"

            def partial_raw_edit(original: discord.Message) -> None:
                d.bot.dispatch(
                    "raw_message_edit",
                    SimpleNamespace(
                        message_id=5056,
                        guild_id=int(payload["guild_id"]),
                        channel_id=thread,
                        cached_message=original,
                        data={
                            "id": payload["id"],
                            "guild_id": payload["guild_id"],
                            "channel_id": payload["channel_id"],
                        },
                    ),
                )
                assert 5056 not in registrations, "dispatch invalidates before the callback runs"

            claim = discord_bot.workflow_asks.claim_message
            release_fillers = asyncio.Event()
            if registration_exit:
                held = asyncio.Event()

                async def exit_after_claim(runtime, message, tenant_ids):
                    if message.id == 10000:
                        return True
                    if message.id == 10001:
                        raise RuntimeError("routing failure")
                    held.set()
                    await release_fillers.wait()
                    return True

                monkeypatch.setattr(discord_bot.workflow_asks, "claim_message", exit_after_claim)
                first_callback = len(d.bot.tasks)
                try:
                    for message_id in range(10000, 10004):
                        held.clear()
                        gateway.parse_message_create({**deepcopy(payload), "id": str(message_id)})
                        assert message_id in registrations
                        task = d.bot.tasks[-1]
                        if message_id == 10002:
                            await held.wait()
                            task.cancel()
                        elif message_id == 10003:
                            await held.wait()
                            d.bot.dispatch("disconnect")
                            assert not registrations and not task.done()
                            release_fillers.set()
                        await task
                        assert message_id not in registrations
                finally:
                    release_fillers.set()
                    await asyncio.gather(*d.bot.tasks[first_callback:], return_exceptions=True)
                assert not registrations and not observed
                assert d.bot.errors == ["on_message"], (
                    "only the injected routing failure is reported"
                )
                return

            awaiting_preparation = asyncio.Event()
            hold = preparation_gate.hold

            @asynccontextmanager
            async def watch_edit_preparation() -> AsyncIterator[None]:
                awaiting_preparation.set()
                async with hold():
                    yield

            pruned, continue_creation = asyncio.Event(), asyncio.Event()
            execute = AsyncSession.execute
            turn: asyncio.Task[None] | None = None

            async def hold_prune(db, statement, *args, **kwargs):
                result = await execute(db, statement, *args, **kwargs)
                if (
                    asyncio.current_task() is turn
                    and isinstance(statement, Delete)
                    and statement.table.name == "turn_origins"
                    and not pruned.is_set()
                ):
                    pruned.set()
                    await continue_creation.wait()
                return result

            async def wait_on_holder(_delay: float, _cancel: asyncio.Event | None) -> None:
                await retry_lease.wait()

            async def wait_for_barrier(barrier: asyncio.Event) -> None:
                assert turn is not None
                waiting = asyncio.create_task(barrier.wait())
                try:
                    await asyncio.wait({waiting, turn}, return_when=asyncio.FIRST_COMPLETED)
                    assert barrier.is_set(), (
                        f"the message finished before its barrier: {d.bot.errors}"
                    )
                finally:
                    waiting.cancel()
                    await asyncio.gather(waiting, return_exceptions=True)

            raw_payloads: list[discord.RawMessageUpdateEvent] = []
            raw_handler = d.bot.on_raw_message_edit

            async def observe_raw(payload: discord.RawMessageUpdateEvent) -> None:
                raw_payloads.append(payload)
                await raw_handler(payload)

            filler_start = len(d.bot.tasks)
            release_older = asyncio.Event()
            all_fillers_entered = asyncio.Event()
            filler_entries: list[discord.Message] = []
            older: discord.Message | None = None

            async def hold_filler(runtime, message, tenant_ids):
                if message.id not in range(10000, 11024):
                    return await claim(runtime, message, tenant_ids)
                filler_entries.append(message)
                if len(filler_entries) == 1025:
                    all_fillers_entered.set()
                await (release_older if message is older else release_fillers).wait()
                return True

            d.http.history[thread].append(payload)
            first_post = len(d.http.posts)
            w.script.add(Turn("Here is the answer to the original request."))
            try:
                async with AsyncExitStack() as barriers:
                    if preparation_edit:
                        await barriers.enter_async_context(hold())
                        monkeypatch.setattr(preparation_gate, "hold", watch_edit_preparation)
                    if prune_edit:
                        monkeypatch.setattr(AsyncSession, "execute", hold_prune)
                    if entrance_group == "author-changes-before-prune":
                        admit_mention = discord_bot.is_direct_mention_admission

                        def change_message_author(*args, **kwargs):
                            admitted = admit_mention(*args, **kwargs)
                            if admitted:
                                original.author = SimpleNamespace(id=102, bot=False)
                            return admitted

                        monkeypatch.setattr(
                            discord_bot, "is_direct_mention_admission", change_message_author
                        )
                    if raw_during_lease:
                        block_next_acquisition = True
                        monkeypatch.setattr(
                            TurnPersistence, "_sleep_or_cancel", staticmethod(wait_on_holder)
                        )
                    gateway.parse_message_create(deepcopy(payload))
                    turn = d.bot.tasks[-1]
                    original = registrations[5056]
                    original_author = original.author

                    if raw_before_handler:
                        partial_raw_edit(original)
                        assert not turn.done()
                    if preparation_edit:
                        await wait_for_barrier(awaiting_preparation)
                        if entrance_group == "evicted-raw-edit":
                            assert any(item is original for item in d.bot.cached_messages)
                            gateway._messages.remove(original)
                            assert all(item.id != 5056 for item in d.bot.cached_messages)
                            assert registrations[5056] is original
                            monkeypatch.setattr(d.bot, "on_raw_message_edit", observe_raw)
                            update["content"] = "Edited request."
                            update["mentions"] = []
                            gateway.parse_message_update(update)
                            assert 5056 not in registrations
                            await d.bot.tasks[-1]
                            (raw,) = raw_payloads
                            assert raw.cached_message is None
                            assert (
                                original.content == payload["content"]
                                and original.edited_at is None
                            )
                        elif entrance_group == "edit-registration-bound":
                            monkeypatch.setattr(
                                discord_bot.workflow_asks, "claim_message", hold_filler
                            )
                            for message_id in range(10000, 11023):
                                gateway.parse_message_create(
                                    {**deepcopy(payload), "id": str(message_id)}
                                )
                            older = registrations[11022]
                            older_task = d.bot.tasks[-1]
                            keys = set(registrations)
                            assert len(keys) == 1024 and registrations[5056] is original
                            gateway.parse_message_create({**deepcopy(payload), "id": "11022"})
                            replacement = registrations[11022]
                            assert replacement is not older
                            assert set(registrations) == keys and registrations[5056] is original
                            gateway.parse_message_create({**deepcopy(payload), "id": "11023"})
                            assert len(registrations) == 1024 and set(registrations) == set(
                                range(10000, 11024)
                            )
                            await all_fillers_entered.wait()
                            release_older.set()
                            await older_task
                            assert registrations[11022] is replacement
                        else:
                            d.http.history[thread][-1] = update
                            gateway.parse_message_update(update)
                            assert original.content == update["content"]
                    if prune_edit:
                        await wait_for_barrier(pruned)
                        if entrance_group == "author-changes-before-prune":
                            assert original.author.id == 102
                            original.author = original_author
                        elif entrance_group == "cached-edit-during-prune":
                            gateway.parse_message_update(update)
                            assert original.content == update["content"]
                        elif entrance_group == "raw-edit-during-prune":
                            mentions = tuple(original.mentions)
                            assert any(item is original for item in d.bot.cached_messages)
                            partial_raw_edit(original)
                            assert (
                                original.content,
                                tuple(original.mentions),
                                original.edited_at,
                            ) == (payload["content"], mentions, None)
                        continue_creation.set()
                    if raw_during_lease:
                        await wait_for_barrier(lease_busy)
                        assert holder_store is not None and blocking_lease is not None
                        partial_raw_edit(original)
                        await holder_store.release_lease(blocking_lease)
                        blocking_lease = None
                        retry_lease.set()
                await turn

                if confirmation:
                    approved = initial == "yes"
                    assert confirmations == [(approved, approved)], (
                        "the original reply settles both proposals"
                    )
                expected_query = {
                    "edited-during-preparation": "@daimon Edited request.",
                    "no-edited-to-yes": "yes",
                    "yes-edited-to-no": "no",
                }.get(entrance_group, "@daimon Original request.")
                assert queries == [expected_query]
                if raw_during_lease:
                    [(row, lease)] = observed
                    [grant] = mapped_grants
                    assert authors[row.id] == str(PERSON)
                    assert grant is not None and lease is not None
                    assert row.platform_message_id == row.direct_mention_message_id == "5056"
                    assert (
                        row.chat_session_id,
                        row.lease_holder,
                        row.lease_fence,
                        row.door_release_revision,
                    ) == (grant, None, None, None)
                else:
                    mention = (
                        "5056"
                        if entrance_group
                        in {"unchanged-through-prune", "author-changes-before-prune"}
                        else None
                    )
                    assert_evidence(("5056", mention))
                    if mention:
                        assert mapped_grants[0] is not None
                        assert released == [observed[0][0].id]
                assert "Here is the answer to the original request." in answer_of(
                    d.texts(first_post)
                )
            finally:
                continue_creation.set()
                release_older.set()
                release_fillers.set()
                if blocking_lease is not None and holder_store is not None:
                    await holder_store.release_lease(blocking_lease)
                retry_lease.set()
                await asyncio.gather(*d.bot.tasks[filler_start:], return_exceptions=True)
            await d.settle()  # the thread's room-facts refresh ends inside this world
            assert not registrations and not d.bot.errors
            return

        if entrance_group == "native-rebind":
            w.script.add(Turn("Here is a native answer."))
            direct = {**message, "id": "5010", "channel_id": str(thread)}
            d.http.history[thread].append(direct)
            gateway.parse_message_create(direct)
            await d.settle()
            assert_evidence(("5010", None))
            assert any("Here is a native answer." in reply for reply in d.texts())
            assert native_grant is not None and observed[0][0].chat_session_id == native_grant, (
                "the follow-up binds the ordinary native grant"
            )
            return

        react = d.http.add_reaction
        wait_for_slot = discord_bot.wait_for_slot

        async def check_capacity(capacity: str) -> None:
            observed.clear()
            sending.clear()
            release_send.clear()
            capacity_wait.clear()
            at_wait, allow_wait = asyncio.Event(), asyncio.Event()
            reactions: list[str] = []
            blocking_id, queued_id = "5044", "5045"
            global_cap = capacity == "capacity-global"
            async with sessions.begin() as session:
                await set_turn_cap(session, tenant_id=d.tenant_id, cap=None if global_cap else 1)
            tickets: list[TurnTicket] = []
            admit = d.bot.turn_queue.admit

            def admit_ticket(*args: Any, **kwargs: Any) -> TurnTicket | None:
                ticket = admit(*args, **kwargs)
                if ticket is not None and ticket.queued:
                    tickets.append(ticket)
                return ticket

            async def mark_capacity_wait(
                channel_id: int, message_id: int, emoji: str, **kwargs: object
            ) -> None:
                await react(channel_id, message_id, emoji, **kwargs)
                if str(message_id) == queued_id and emoji == "⌛":
                    reactions.append(emoji)
                    capacity_wait.set()

            async def pause_before_wait(cancel: asyncio.Event, **kwargs: Any) -> SlotResult:
                if tickets:
                    assert tickets[0].queued, "the original ticket entered the queue"
                    at_wait.set()
                    await allow_wait.wait()
                return await wait_for_slot(cancel, **kwargs)

            first_post = len(d.http.posts)
            with monkeypatch.context() as case:
                case.setattr(d.bot.turn_queue, "global_cap", 1 if global_cap else None)
                case.setattr(d.bot.turn_queue, "admit", admit_ticket)
                case.setattr(d.http, "add_reaction", mark_capacity_wait)
                if capacity == "capacity-granted-before-wait":
                    case.setattr(discord_bot, "wait_for_slot", pause_before_wait)
                w.script.add(Turn("An answer in another thread."))
                w.script.add(Turn("The queued mention gets an answer."))
                try:
                    blocking = {**message, "id": blocking_id}
                    d.http.history[CHANNEL].append(blocking)
                    gateway.parse_message_create(blocking)
                    holder_task = d.bot.tasks[-1]
                    await asyncio.wait_for(sending.wait(), 5)
                    queued = {**message, "id": queued_id, "channel_id": str(thread)}
                    d.http.history[thread].append(queued)
                    gateway.parse_message_create(queued)
                    if capacity == "capacity-granted-before-wait":
                        await asyncio.wait_for(at_wait.wait(), 5)
                        release_send.set()
                        await asyncio.wait_for(holder_task, 5)
                        assert tickets[0].state == "running" and tickets[0].waited
                    else:
                        await asyncio.wait_for(capacity_wait.wait(), 5)
                    assert_evidence((blocking_id, None))
                finally:
                    release_send.set()
                    allow_wait.set()
                await d.settle()
            assert reactions == ([] if capacity == "capacity-granted-before-wait" else ["⌛"])
            assert any("The queued mention gets an answer." in text for text in d.texts(first_post))
            assert_evidence((blocking_id, None), (queued_id, None))

        if entrance_group.startswith("capacity-"):
            w.script.add(Turn("A direct mention gets an answer."))
            direct = {**message, "id": "5010", "channel_id": str(thread)}
            d.http.history[thread].append(direct)
            gateway.parse_message_create(direct)
            await d.settle()
            assert_evidence(("5010", "5010"))
            await check_capacity(entrance_group)
            return
        previous = {
            **message,
            "id": next(
                post.message.message_id for post in d.http.posts if post.message.content == answer
            ),
            "channel_id": str(thread),
            "author": message["mentions"][0],
            "content": answer,
            "mentions": [],
        }
        del previous["member"]
        async with sessions.begin() as session:
            for key in ("plain_text_mentions", "answer_bots"):
                await set_feature_value(
                    session,
                    tenant_id=d.tenant_id,
                    target=FeatureTarget("workspace"),
                    key=key,
                    value="on",
                    set_by=None,
                    surface="chat",
                )
            assert await claim_message(
                session,
                tenant_id=d.tenant_id,
                channel_id=str(thread),
                message_id="5023",
                owner_key=randbits(63),
            ), "a dead worker left an unhandled receipt"
        created = d.http.creations[0]
        forum = {
            "guild_id": "4100",
            "id": "5043",
            "name": "forum",
            "type": 15,
            "position": 1,
        }
        gateway.parse_channel_create(forum)
        for thread_id, thread_type in ((5021, 12), (5026, 11), (5042, 11), (5051, 11)):
            channel = {
                **json.loads(created.response_json),
                "id": str(thread_id),
                "type": thread_type,
            }
            if thread_id == 5026:
                channel["parent_id"] = "5043"
            d.http.creations.append(
                created.model_copy(
                    update={"thread_id": str(thread_id), "response_json": json.dumps(channel)}
                )
            )
            d.http.surfaces[thread_id] = OfflineDiscordGateway(
                evidence_id=f"sim:{thread_id}", channel_id=thread_id, clock=d.http.clock
            )
            gateway.parse_thread_create(channel)
        fetch = d.http.get_message

        async def fetch_without_starter(channel_id: int, message_id: int):
            if (channel_id, message_id) in (
                (CHANNEL, 5021),
                (5043, 5026),
                (CHANNEL, 5042),
                (CHANNEL, 5051),
            ):
                raise discord.NotFound(
                    SimpleNamespace(status=404, reason="Not Found"),
                    {"code": 10008, "message": "Unknown Message"},
                )
            return await fetch(channel_id, message_id)

        monkeypatch.setattr(d.http, "get_message", fetch_without_starter)
        if entrance_group == "tenant-row-contention":
            transaction = asyncio.Event()
            blocked_pid: int | None = None
            lock_policy = thread_sessions.lock_access_policy
            async with sessions() as holder, sessions() as observer:
                holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))

                async def observe_creation_lock(db: AsyncSession, *, tenant_id: uuid.UUID) -> None:
                    nonlocal blocked_pid
                    if blocked_pid is None:
                        await holder.execute(
                            text("SELECT id FROM tenants WHERE id = :id FOR UPDATE"),
                            {"id": tenant_id},
                        )
                        blocked_pid = await db.scalar(text("SELECT pg_backend_pid()"))
                        transaction.set()
                    await lock_policy(db, tenant_id=tenant_id)

                monkeypatch.setattr(thread_sessions, "lock_access_policy", observe_creation_lock)
                payload = {**message, "id": "5055", "channel_id": "5051"}
                d.http.history.setdefault(5051, []).append(payload)
                w.script.add(Turn("The waiting mention gets an answer."))
                gateway.parse_message_create(payload)
                try:
                    async with asyncio.timeout(5):
                        await transaction.wait()
                        assert blocked_pid is not None and holder_pid != blocked_pid
                        while holder_pid not in await observer.scalar(
                            text("SELECT pg_blocking_pids(:pid)"), {"pid": blocked_pid}
                        ):
                            pass
                    assert not observed, "the creation transaction has not reached provider input"
                finally:
                    await holder.rollback()
            await d.settle()
            assert_evidence(("5055", "5055"))
            assert any("The waiting mention gets an answer." in reply for reply in d.texts())
            return

        if entrance_group in ("room-facts-wait", "late-facts-refresh", "late-facts-tightened"):
            waiting_for_facts, republished = asyncio.Event(), asyncio.Event()
            refreshed: list[TurnOriginRow] = []
            cleaned: list[TurnOriginRow] = []
            release_lease = PostgresStateStore.release_lease
            tighten = entrance_group == "late-facts-tightened"
            refused: list[tuple[str, ...]] = []
            run = discord_bot.run_prepared_turn

            async def observe_refusal(
                deps: TurnDeps, prepared: PreparedTurn, **kwargs: Any
            ) -> RunOutcome:
                try:
                    return await run(deps, prepared, **kwargs)
                except SessionBusyError as error:
                    refused.append(error.pending_reasons)
                    raise

            monkeypatch.setattr(discord_bot, "run_prepared_turn", observe_refusal)

            async def publish_facts(*, contained: bool = False) -> None:
                async with sessions.begin() as db:
                    now = datetime.now(UTC)
                    await audience_facts.publish_facts(
                        db,
                        tenant_id=d.tenant_id,
                        rooms={
                            str(CHANNEL): audience_facts.StoredRoom(
                                RoomFacts(contained=contained, narrow=False)
                            )
                        },
                        now=now,
                        fresh_until=now + timedelta(hours=1),
                    )

            async def retire_facts() -> None:
                async with sessions.begin() as db:
                    await audience_facts.retire_facts(
                        db, tenant_id=d.tenant_id, now=datetime.now(UTC)
                    )

            async def wait_on_facts(_seconds: float) -> None:
                waiting_for_facts.set()
                await republished.wait()

            async def refresh_during_stream(request: httpx.Request) -> httpx.Response:
                if request.url.path.endswith("/events/stream") and not refreshed:
                    refreshed.append(await read_running_origin(sessions, d.tenant_id, "discord"))
                    if entrance_group != "room-facts-wait":
                        await retire_facts()
                return await observe_send(request)

            async def observe_cleared(store: PostgresStateStore, lease: Lease) -> None:
                cleaned.append(await read_running_origin(sessions, d.tenant_id, "discord"))
                await release_lease(store, lease)

            gateway.parse_guild_role_create(
                {
                    "guild_id": "4100",
                    "role": {
                        "id": "4110",
                        "name": "team",
                        "permissions": "0",
                        "position": 1,
                        "color": 0,
                        "hoist": False,
                        "managed": False,
                        "mentionable": False,
                    },
                }
            )
            async with sessions.begin() as db:
                policy = await access_policy.load_access_policy(db, tenant_id=d.tenant_id)
                await seed_access_policy(
                    db,
                    tenant_id=d.tenant_id,
                    policy=policy.model_copy(update={"internal_role_ids": ("4110",)}),
                )
                await set_feature_value(
                    db,
                    tenant_id=d.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="audience_hold",
                    value="on",
                    set_by=None,
                    surface="chat",
                )
            await publish_facts()
            monkeypatch.setattr(d.bot, "_start_audience_renewal", lambda: None)
            monkeypatch.setattr(audience_facts, "_pause", wait_on_facts)
            monkeypatch.setattr(w.api, "handle", refresh_during_stream)
            monkeypatch.setattr(PostgresStateStore, "release_lease", observe_cleared)
            if entrance_group == "room-facts-wait":
                await retire_facts()
            payload = {
                **message,
                "id": "5050",
                "channel_id": str(thread),
                "member": {**message["member"], "roles": ["4110"]},
            }
            d.http.history[thread].append(payload)
            if not tighten:
                w.script.add(Turn("The mention with refreshed room facts gets an answer."))
            gateway.parse_message_create(payload)
            try:
                await asyncio.wait_for(waiting_for_facts.wait(), 5)
                assert not observed, "no input reaches the provider while the facts are retired"
                await publish_facts(contained=tighten)
            finally:
                republished.set()
            await d.settle()
            if tighten:
                assert_evidence()
                assert refused == [("seal",)], "tightened access uses the ordinary send refusal"
            else:
                assert_evidence(("5050", "5050"))
                assert refused == []
                assert any(
                    "The mention with refreshed room facts gets an answer." in reply
                    for reply in d.texts()
                )
            assert len(refreshed) == len(cleaned) == 1
            assert refreshed[0].direct_mention_message_id == "5050"
            assert refreshed[0].lease_fence is not None
            assert (
                cleaned[0].direct_mention_message_id,
                cleaned[0].chat_session_id,
                cleaned[0].lease_holder,
                cleaned[0].lease_fence,
            ) == ("5050", None, None, None)
            return

        monkeypatch.setattr(d.bot, "_start_audience_renewal", lambda: None)
        bind = discord_bot.bind_session
        run = discord_bot.run_prepared_turn
        original_prepared: PreparedTurn | None = None

        async def run_with_original_admission(
            deps: TurnDeps, prepared: PreparedTurn, **kwargs: Any
        ) -> RunOutcome:
            # Synthetic restrictions exercise the adapter's decision independently
            # of the separate policy and binding rules for those admissions.
            return await run(deps, original_prepared or prepared, **kwargs)

        monkeypatch.setattr(discord_bot, "run_prepared_turn", run_with_original_admission)

        async def prepare_with_restriction(
            deps: TurnDeps, admission: Admission, **kwargs: Any
        ) -> PreparedTurn:
            nonlocal original_prepared
            prepared = await bind(deps, admission, **kwargs)
            original_prepared = None
            final = prepared.admission
            match entrance:
                case "shared-owner":
                    assert admission.shared_owner is None and final.shared_owner is not None, (
                        "session preparation resolves the shared owner"
                    )
                case "shared-channel":
                    final = replace(final, shared_channel=True)
                case "foreign-requester":
                    final = replace(final, hold=TurnHold("discord", str(CHANNEL), client=True))
                case "setup" | "handoff":
                    final = replace(
                        final,
                        config=final.config.model_copy(update={"thread_binding_kind": entrance}),
                    )
                case "helper" | "unattended" | "no-grant":
                    assert final.grant is not None, "the baseline is a granted human invocation"
                    grant = (
                        replace(final.grant, asked_by=final.agent.id)
                        if entrance == "helper"
                        else (
                            replace(final.grant, human_invocation=False)
                            if entrance == "unattended"
                            else None
                        )
                    )
                    final = replace(final, grant=grant)
            if final is prepared.admission:
                return prepared
            original_prepared = prepared
            return replace(prepared, admission=final)

        monkeypatch.setattr(discord_bot, "bind_session", prepare_with_restriction)
        waiting, finish_sweep = asyncio.Event(), asyncio.Event()
        list_orphans = discord_bot.list_orphaned_turns

        async def read_orphans(session: AsyncSession, *, platform: str) -> list[ThreadSessionRow]:
            waiting.set()
            await finish_sweep.wait()
            return await list_orphans(session, platform=platform)

        lock_policy = access_policy.lock_policy_writes_shared
        missed_policy_lock = asyncio.Event()

        async def contend_once(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
            if not missed_policy_lock.is_set():
                missed_policy_lock.set()
                raise session_fence_retry.FenceUnavailable(asyncio.get_running_loop().time() + 1)
            await lock_policy(session, tenant_id=tenant_id)

        def zero_backoff(_minimum: float, _maximum: float) -> float:
            return 0.0

        hold_preparation = preparation_gate.hold
        preparation_requested = asyncio.Event()

        @asynccontextmanager
        async def watch_preparation() -> AsyncIterator[None]:
            preparation_requested.set()
            async with hold_preparation():
                yield

        pool_requested = asyncio.Event()

        @asynccontextmanager
        async def watch_pool(
            factory: async_sessionmaker[AsyncSession], *, preparation: bool = False
        ) -> AsyncIterator[None]:
            assert factory.kw["bind"] is sessions.kw["bind"], "preparation uses the contended pool"
            pool_requested.set()
            async with pool_headroom(factory, preparation=preparation):
                yield

        replayed = str(discord.utils.time_snowflake(discord.utils.utcnow()))
        cases: list[tuple[str, str, dict[str, object], list[tuple[str, str | None]]]] = [
            ("reclaimed-delivery", "5023", {}, [("5023", None)]),
            ("direct", "5010", {}, [("5010", "5010")]),
            ("boot-recovery-wait", "5049", {}, [("5049", "5049")]),
            ("policy-wait", "5052", {"channel_id": "5051"}, [("5052", "5052")]),
            ("preparation-wait", "5053", {}, [("5053", "5053")]),
            ("pool-wait", "5054", {}, [("5054", "5054")]),
            (
                "reply-ping",
                "5011",
                {"content": "Please continue.", "type": 19},
                [("5011", None)],
            ),
            (
                "plain-reply",
                "5012",
                {"content": "Please continue.", "type": 19, "mentions": []},
                [("5012", None)],
            ),
            (
                "typed-name",
                "5024",
                {"content": "@Daimon continue.", "mentions": []},
                [("5024", None)],
            ),
            (
                "edited",
                "5013",
                {"edited_timestamp": "2026-11-19T12:01:00+00:00"},
                [("5013", None)],
            ),
            # Only a recent message is replayed, and its id says when it was sent.
            ("startup-replay", replayed, {}, [(replayed, None)]),
            ("resumed-admission", "5015", {}, [("5015", None)]),
            ("resume-replay-first", "5027", {}, [("5027", None)]),
            ("resume-replay-last", "5046", {}, [("5046", None)]),
            ("after-resume", "5047", {}, [("5047", "5047")]),
            ("after-ready", "5048", {}, [("5048", "5048")]),
            ("forum-starter", "5026", {"channel_id": "5026"}, [("5026", None)]),
            ("private-thread", "5022", {"channel_id": "5021"}, [("5022", None)]),
            ("shared-owner", "5028", {"channel_id": "5042"}, [("5028", None)]),
            ("shared-channel", "5029", {}, [("5029", None)]),
            ("foreign-requester", "5030", {}, [("5030", None)]),
            ("setup", "5031", {}, [("5031", None)]),
            # A typed mention in a switched public thread can release a signed read.
            ("handoff", "5032", {}, [("5032", "5032")]),
            ("helper", "5033", {}, [("5033", None)]),
            ("unattended", "5034", {}, [("5034", None)]),
            ("no-grant", "5035", {}, [("5035", None)]),
            ("evaluation", "5036", {}, [("5036", None)]),
            (
                "code-only-reply-ping",
                "5037",
                {"content": f"`<@{BOT}>` Please continue.", "type": 19},
                [("5037", None)],
            ),
            (
                "fenced-code-reply-ping",
                "5038",
                {"content": f"```text\n<@{BOT}>\n``` Please continue.", "type": 19},
                [("5038", None)],
            ),
            (
                "escaped-reply-ping",
                "5039",
                {"content": f"\\<@{BOT}> Please continue.", "type": 19},
                [("5039", None)],
            ),
            (
                "mention-outside-code",
                "5040",
                {"content": f"`<@{BOT}>` <@!{BOT}> Please continue."},
                [("5040", "5040")],
            ),
            (
                "mention-looking-text-without-ping",
                "5041",
                {"content": f"<@{BOT}> Please continue.", "type": 19, "mentions": []},
                [("5041", None)],
            ),
            ("own-bot", "5016", {"author": message["mentions"][0]}, []),
            (
                "other-bot",
                "5025",
                {"author": {**message["author"], "id": "4105", "bot": True}},
                [("5025", None)],
            ),
            ("webhook", "5017", {"webhook_id": "4109"}, []),
        ]
        for entrance, message_id, changes, expected in cases:
            observed.clear()
            first_post = len(d.http.posts)
            payload = {**message, "id": message_id, "channel_id": str(thread), **changes}
            if payload["type"] == 19:
                payload["message_reference"] = {
                    "message_id": previous["id"],
                    "channel_id": str(thread),
                    "guild_id": "4100",
                }
                payload["referenced_message"] = previous
            channel_id = payload["channel_id"]
            assert isinstance(channel_id, str), "a gateway channel ID is a string"
            d.http.history.setdefault(int(channel_id), []).append(payload)
            if expected:
                w.script.add(Turn("Here is the next answer."))
            if entrance == "shared-owner":
                async with sessions.begin() as session:
                    await set_channel_backend(
                        session,
                        channel_ref(d.tenant_id, "discord", str(CHANNEL)),
                        BackendConfig(thread_mode="shared"),
                    )
            if entrance in ("startup-replay", "resumed-admission"):
                fetched = discord.Message(
                    state=gateway,
                    channel=d.bot.get_channel(thread),
                    data=json.loads(json.dumps(payload)),
                )
                # Queue re-entry can inherit gateway context. Even a fresh receipt
                # at re-entry must remain ineligible.
                live_gateway = d.bot._live_gateway_message
                token = live_gateway.set(fetched)
                try:
                    await d.bot.on_message(
                        fetched,
                        startup_replay=entrance == "startup-replay",
                        resume_admitted=entrance == "resumed-admission",
                    )
                finally:
                    live_gateway.reset(token)
                await d.settle()
            else:
                with monkeypatch.context() as case:
                    if entrance == "evaluation":
                        case.setattr(eval_tenant, "EVAL_TENANT_ID", d.tenant_id)
                    if entrance == "boot-recovery-wait":
                        case.setattr(discord_bot, "list_orphaned_turns", read_orphans)
                        case.setattr(d.bot, "_orphan_recovery_armed", True)
                        case.setattr(d.bot, "_start_turn_card_recovery", lambda: None)
                    if entrance == "policy-wait":
                        case.setattr(access_policy, "lock_policy_writes_shared", contend_once)
                        case.setattr(session_fence_retry.random, "uniform", zero_backoff)
                    if entrance in ("resume-replay-first", "after-ready"):
                        d.bot.dispatch("disconnect")
                    if entrance == "after-ready":
                        # Isolate READY's dispatch from the later startup reconciliation.
                        async def skip_reconcile() -> None:
                            pass

                        case.setattr(d.bot, "on_ready", skip_reconcile)
                        case.setattr(gateway, "guild_ready_timeout", 0)
                        gateway.parse_ready({"user": _user(BOT, bot=True), "guilds": []})
                        gateway.parse_guild_create(
                            {
                                **_guild(),
                                "channels": [_channel(), forum],
                                "threads": [
                                    json.loads(made.response_json) for made in d.http.creations
                                ],
                                "unavailable": False,
                            }
                        )
                    async with AsyncExitStack() as permits:
                        if entrance == "preparation-wait":
                            await permits.enter_async_context(hold_preparation())
                            case.setattr(preparation_gate, "hold", watch_preparation)
                        if entrance == "pool-wait":
                            from daimon.core import session_preparation

                            # The committing test engine has a pool of five connections.
                            for _ in range(2):
                                await permits.enter_async_context(
                                    pool_headroom(sessions, preparation=True)
                                )
                            case.setattr(session_preparation, "pool_headroom", watch_pool)
                        gateway.parse_message_create(json.loads(json.dumps(payload)))
                        if entrance == "pool-wait":
                            await asyncio.wait_for(pool_requested.wait(), 5)
                            assert not observed, "preparation still waits for pool headroom"
                        if entrance == "preparation-wait":
                            await asyncio.wait_for(preparation_requested.wait(), 5)
                            assert not observed, "preparation still waits for the permit"
                    if entrance == "boot-recovery-wait":
                        try:
                            await asyncio.wait_for(waiting.wait(), 5)
                            assert not observed, "the boot sweep holds admission"
                        finally:
                            finish_sweep.set()
                    if entrance == "resume-replay-last":
                        gateway.parse_resumed({})
                    await d.settle()
                    if entrance == "policy-wait":
                        assert missed_policy_lock.is_set(), "admission retried the policy fence"
            if expected:
                assert any("Here is the next answer." in text for text in d.texts(first_post)), (
                    entrance
                )
            assert_evidence(*expected)
            if entrance == "shared-owner":
                async with sessions.begin() as session:
                    await set_channel_backend(
                        session, channel_ref(d.tenant_id, "discord", str(CHANNEL)), BackendConfig()
                    )

        observed.clear()
        w.script.add(Turn("First in the thread."))
        w.script.add(Turn("Next in the thread."))
        for message_id in ("5018", "5019"):
            payload = {**message, "id": message_id, "channel_id": str(thread)}
            d.http.history[thread].append(payload)
            gateway.parse_message_create(json.loads(json.dumps(payload)))
            if message_id == "5018":
                await asyncio.wait_for(sending.wait(), 5)
        try:
            await asyncio.wait_for(d.bot.tasks[-1], 5)
        finally:
            release_send.set()
        await d.settle()
        assert_evidence(("5018", "5018"), ("5019", None))

        observed.clear()
        now = datetime.now(UTC)
        edited_id = str(discord.utils.time_snowflake(now))
        edited = {
            **message,
            "id": edited_id,
            "channel_id": str(thread),
            "timestamp": now.isoformat(),
            "edited_timestamp": now.isoformat(),
        }
        d.http.history[thread].append({**edited, "edited_timestamp": None})
        w.script.add(Turn("I saw the edit."))
        gateway.parse_message_update(json.loads(json.dumps(edited)))
        await d.settle()
        assert_evidence((edited_id, None))

        channel = d.bot.get_channel(thread)
        assert isinstance(channel, discord.Thread), "the button belongs to the existing thread"
        notice = discord.Message(state=gateway, channel=channel, data=previous)
        observed.clear()
        w.script.add(Turn("I can take over."))
        requester = discord.Message(
            state=gateway, channel=channel, data=json.loads(json.dumps(message))
        )
        await d.bot.on_message(
            ButtonMessage(notice, author=requester.author, click_id=5020, text="Please continue.")
        )
        await d.settle()
        assert_evidence(("5020", None))


async def _on(w: World, d: Discord, provider: Provider) -> None:
    if provider != "anthropic":
        await set_agent_backend(
            w, d.tenant_id, platform="discord", user_id=str(PERSON), backend=provider
        )


async def _metering(
    w: World, d: Discord, provider: Provider
) -> tuple[list[tuple[int | None, int | None]], list[tuple[int, int]]]:
    """The usage rows Daimon wrote, and the calls the providers billed."""
    async with w.sessions() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=d.tenant_id)
    fake = {"anthropic": w.api, "openai": w.openai, "gemini": w.gemini}[provider]
    # Thread titles are Daimon's own Claude call, whichever provider answers.
    billed = w.api.reported + ([] if fake is w.api else fake.reported)
    return sorted((r.input_tokens, r.output_tokens) for r in rows), sorted(billed)


@pytest.mark.parametrize(
    ("provider", "late_usage"),
    [
        ("anthropic", False),
        ("openai", False),
        # Only the terminal event has the usage; the turn resource fills it in later (#1769).
        pytest.param("openai", True, id="openai-late-usage"),
        ("gemini", False),
    ],
)
async def test_a_turn_streams_calls_a_tool_and_survives_a_restart(
    provider: Provider, late_usage: bool, db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions) as w:
        w.openai.late_usage = late_usage
        d = Discord(w)
        await d.install()
        await _on(w, d, provider)
        filename, body = "launch-notes.txt", b"Launch notes\n"
        makes_file = provider == "openai" and not late_usage
        w.script.add(
            Turn(
                "Found the launch notes.",
                SEARCH,
                input_tokens=1500,
                output_tokens=90,
                output_files=((filename, body),) if makes_file else (),
            )
        )
        w.script.add(Turn("Still here after the restart.", input_tokens=1700, output_tokens=40))

        start = len(d.http.posts)
        first = await d.say("find the launch notes")
        assert first[0].startswith("**Thinking…**"), f"the turn shows progress first: {first}"
        # Uploading onto the answer edits the same Discord message once more.
        reply_posts = [
            text
            for text, post in zip(first, d.http.posts[start:], strict=True)
            if filename not in post.message.attachment_names
        ]
        assert "Found the launch notes." in answer_of(reply_posts), f"the reply is posted: {first}"
        thread = d.thread_of_last_reply()
        if makes_file:
            (posted,) = [
                message
                for message in d.http.surface(thread).surviving_messages()
                if filename in message.attachment_names
            ]
            (attachment,) = json.loads(posted.payload_json)["attachments"]
            assert await d.http.surface(thread).get_from_cdn(attachment["url"]) == body
            assert not any(session.artifacts for session in w.openai.sessions.values())
        metered, billed = await _metering(w, d, provider)
        assert metered == billed, f"a turn is metered as it ends: {metered} != {billed}"

        await d.restart()
        second = await d.say("are you still there?", thread=thread)
        assert "Still here after the restart." in answer_of(second), (
            f"the restarted bot replies: {second}"
        )
        if makes_file:
            uploads = {
                attachment["id"]
                for post in d.http.posts
                for attachment in json.loads(post.message.payload_json)["attachments"]
                if attachment["filename"] == filename
            }
            assert len(uploads) == 1, "only the first turn uploaded the file"

        metered, billed = await _metering(w, d, provider)
        assert metered == billed, f"one usage row per model call: {metered} != {billed}"
        assert not d.bot.errors, f"the bot raised: {d.bot.errors}"
        w.network.assert_clean()


async def test_a_confirmed_tool_waits_for_approve(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions) as w:
        d = Discord(w)
        await d.install()
        watch = Tool(
            "create_watch", {"source": "https://feeds.example.com/news"}, server="daimon-mcp"
        )
        w.script.add(Turn("Watching the feed now.", watch))

        asked = await d.say("watch the news feed")
        assert asked[-1].endswith("Approve\nDeny\nDetails"), f"a confirmation card: {asked}"
        assert w.api.sessions.events, "the model is paused on the tool call"

        done = await d.press("Approve")
        assert "Watching the feed now." in answer_of(done), f"the reply after Approve: {done}"
        assert not d.bot.errors, f"the bot raised: {d.bot.errors}"
        w.network.assert_clean()
