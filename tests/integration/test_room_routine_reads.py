"""Discord room routines mount and call the receiver through their scheduler fire."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import discord
import httpx
import pytest
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.adapters.discord.routine_delivery import make_discord_routine_poster
from daimon.adapters.discord.routines_panel.embeds import build_panel_container
from daimon.adapters.discord.routines_panel.state import RoutineEntry, RoutinesPanelState
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import session_credential
from daimon.adapters.scheduler.main import _build_fire, _fire_deps
from daimon.core import sessions as session_builder
from daimon.core.audience_refusal import ROOM_ACCESS_STOPPED
from daimon.core.authz import Subject
from daimon.core.call_place import of_routine
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
)
from daimon.core.config import DirectMessagePolicy
from daimon.core.discord_card import component_text
from daimon.core.door_decision import ReadRefused, decide_read
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.fire.run import fire_turn
from daimon.core.fire.subject import routine_subject
from daimon.core.headless_runner import StepTurn, run_turn
from daimon.core.lead_intake_execution import WorkflowExecution, current_intake_execution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_auth import SessionCredential
from daimon.core.provider_routine import ProviderRoutineRun
from daimon.core.routine_approval import revision_now
from daimon.core.routine_delivery import poll_deliveries_once
from daimon.core.routine_service import RoutineCaller, RoutineEnv, run_now
from daimon.core.routine_service import get_routine as owners_view
from daimon.core.routines import derive_glyph
from daimon.core.scheduler import RoutineDispatcher, RoutineFireStore, run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.sessions import create_session
from daimon.core.stores import tenant_ledger, usage_events
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.discord_raw_facts import replace_raw_facts
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import create_routine, get_routine, update_routine
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended_capabilities import StepTools
from daimon.testing.builders import new_routine_execution
from daimon.testing.db import statements
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma_models import ma_agent
from daimon.testing.ma_sessions import session_turn_sse
from daimon_door import UnattendedCaller, read_document
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from pydantic import SecretStr

from packages.core.tests.test_door_decision import skewed_declaration
from packages.core.tests.test_door_room import MEMBER, NONVIEWER, VR, Overwrite, _channel

from .test_signed_read import (
    AGENT,
    ASKER,
    GENERAL,
    GUILD,
    SMALL,
    TEAM,
    THREAD,
    World,
    _register,
    _set_spaces,
    make_agent_message,
    make_end_turn,
    make_mcp_tool_use,
    make_requires_action,
    make_status_idle,
    relay,
)
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world

_PERSONAL = "google_mail_find"
_TEAMS = "connected_teams"
_ROOM_SPACE = {
    "member": {
        "member_roles": [TEAM],
        "rooms": [GENERAL],
        "mcp_servers": {"tools": {"integrations": ["toggl"]}},
    },
}


async def _start(world: World, *, declared: bool = True, writes: tuple[str, ...] = ()) -> None:
    world.monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)
    await world.start(
        management=True,
        dm=True,
        declared=declared,
        reads=("read", _PERSONAL, _TEAMS),
        writes=writes,
    )
    world.deps.settings.anthropic.api_key = SecretStr("sk-test")
    world.catalogue = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "result": {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in ("read", _PERSONAL, _TEAMS, *writes)
                ]
            },
        }
    ).encode()
    await _set_spaces(world.room, _ROOM_SPACE)


async def _routine(
    world: World,
    *,
    kind: str | None = "channel",
    run_by_admin: bool = False,
    held: bool = False,
    saved_name: str = "reader",
    configure: bool = True,
) -> RoutineRow:
    tenant_id = world.room.tenant_id
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        assert tenant is not None
        if configure:
            await make_tenant_config(
                db, tenant=tenant, agent_name="reader", environment_name="default"
            )
            await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("100"))
            await insert_memory_store(
                db,
                tenant_id=tenant_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
                memory_store_id="memstore_shared",
            )
        if held:
            await mark_channel_shared(
                db, tenant_id=tenant_id, platform="discord", channel_id=GENERAL, source="client"
            )
        routine = await create_routine(
            db,
            tenant_id=tenant_id,
            created_by_user_id=ASKER,
            agent_id=AGENT,
            agent_name=saved_name,
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="How many are there?",
            destination_kind=kind,
            destination_id={"channel": GENERAL, "thread": THREAD}.get(kind),
            channel_id=GENERAL if kind else None,
            source_provenance_known=True,
            next_fire_at=None if run_by_admin else datetime.now(UTC),
        )
    if run_by_admin:
        await run_now(
            RoutineEnv(world.sessions, world.deps.anthropic),
            RoutineCaller(
                tenant_id,
                Subject(platform_user_id="730000000000000099", is_admin=True),
                "discord",
                is_admin=True,
            ),
            routine.id,
        )
    return routine


async def _tick(world: World, *, hosted_run=None) -> None:
    """One scheduler tick. `hosted_run` answers for a hosted provider's turn."""
    runtime = {
        "client": world.deps.anthropic,
        "sm": world.sessions,
        "settings": world.deps.settings,
        "deployment_default": DeploymentDefault(),
        "resolver_cache": new_resolver_cache(),
        "membership_resolver": world.deps.membership_resolver,
        "dm_turn_deps": world.deps,
    }
    fire = await _build_fire(**runtime)
    if hosted_run is not None:
        deps = replace(
            _fire_deps(**runtime)(),
            admit_provider_routine=AsyncMock(
                return_value=replace(world.admission, memory_read_only=True)
            ),
            run_provider_routine=hosted_run,
        )

        async def fire(row: RoutineRow) -> None:
            await fire_turn(routine_subject(row), RoutineFireStore(world.sessions, row, None), deps)

    await run_one_tick(
        now=datetime.now(UTC),
        sm=world.sessions,
        fire=fire,
        max_age=timedelta(minutes=5),
        max_concurrent_fires=1,
        dispatch_timeout_s=30,
        dispatcher=RoutineDispatcher(1),
        wait_for_completion=True,
    )


async def _finished(world: World, routine: RoutineRow) -> RoutineRow:
    async with world.sessions() as db:
        finished = await get_routine(db, routine.id, tenant_id=routine.tenant_id)
    assert finished is not None and finished.last_error is None
    return finished


async def _credential(world: World) -> SessionCredential:
    assert world.shared_auth is not None
    verified = await DaimonJWTVerifier(
        secret=relay.DISCOVERY_SECRET.encode(), sessionmaker=world.sessions
    ).verify_token(world.shared_auth["token"])
    assert verified is not None
    credential = session_credential(verified.claims)
    assert credential is not None and credential.session_kind == "room"
    assert credential.routine_execution is not None
    return credential


def _script_read(
    world: World, *, refresh_after_create: bool = False, wait_for_read: bool = False
) -> None:
    """The provider requests confirmation before it sends its tool call."""

    answer_ready = asyncio.Event()
    world.answer_ready = answer_ready

    class AfterRead(httpx.AsyncByteStream):
        async def __aiter__(self):
            await answer_ready.wait()
            yield session_turn_sse(
                make_agent_message(event_id="answer", text="There are 28."),
                make_status_idle(event_id="end", stop_reason=make_end_turn()),
            ).content

    async def script(*args, **kwargs):
        session = await create_session(*args, **kwargs)
        if refresh_after_create:
            changed = skewed_declaration(world.deps.settings, "add-agent")
            world.monkeypatch.setattr(world.deps.settings, "mcp_identity", changed.mcp_identity)
        world.transport.state.stream_scripts[session.id] = [
            session_turn_sse(
                make_mcp_tool_use(
                    event_id="read_call",
                    name="read",
                    mcp_server_name="tools",
                    input=relay.CALL["params"]["arguments"],
                ),
                make_status_idle(
                    event_id="pause", stop_reason=make_requires_action(event_ids=["read_call"])
                ),
            ),
            (
                httpx.Response(
                    200, headers={"content-type": "text/event-stream"}, stream=AfterRead()
                )
                if wait_for_read
                else session_turn_sse(
                    make_agent_message(event_id="answer", text="There are 28."),
                    make_status_idle(event_id="end", stop_reason=make_end_turn()),
                )
            ),
        ]
        return session

    world.monkeypatch.setattr("daimon.core.headless_runner.create_session", script)


async def _assert_refused(
    world: World, credential: SessionCredential, message: str, *, tool: str = "read"
) -> None:
    (registration,) = eligible_door_registrations(world.settings)
    before = len(world.wire.calls)
    with pytest.raises(ReadRefused) as refused:
        await decide_read(
            world.sessions,
            settings=world.settings,
            discord=world.discord.reader,
            client=world.deps.anthropic,
            token=credential,
            registration=registration,
            tool_name=tool,
            arguments={},
        )
    assert refused.value.message == message
    assert len(world.wire.calls) == before


@pytest.mark.parametrize(
    "scenario",
    [
        "channel",
        "archived thread",
        "locked thread",
        "unlisted thread",
        "admin run now",
        "renamed agent",
        "new declaration",
        "unpinned viewers change",
        "fitting space changes",
    ],
)
async def test_room_routine_reads_and_queues_its_answer(world: World, scenario: str) -> None:
    await _start(world)
    thread_case = scenario in ("archived thread", "locked thread", "unlisted thread")
    unlisted = scenario in ("archived thread", "unlisted thread")
    spaces_change = scenario in ("unpinned viewers change", "fitting space changes")
    if spaces_change:
        first = {**_ROOM_SPACE["member"], "rooms": []}
        spaces = {"member": first}
        if scenario == "fitting space changes":
            spaces["other"] = {**first, "member_roles": ["91"], "mcp_servers": ["tools"]}
        await _set_spaces(world.room, spaces, internal_role_ids=(TEAM, "91"))
    routine = await _routine(
        world,
        kind="thread" if thread_case else "channel",
        run_by_admin=scenario == "admin run now",
        saved_name="old-reader" if scenario == "renamed agent" else "reader",
    )
    if unlisted:
        (thread,) = [t for t in world.discord.server.threads if t["id"] == THREAD]
        world.discord.server.threads.remove(thread)
        # The stored facts no longer list the thread either.
        now, raw = datetime.now(UTC), world.room.raw
        async with world.sessions.begin() as db:
            generation = await publish_facts(
                db,
                tenant_id=world.room.tenant_id,
                rooms={room: row for room, row in world.room.rows.items() if room != THREAD},
                now=now,
                fresh_until=now + timedelta(minutes=3),
            )
            await replace_raw_facts(
                db,
                tenant_id=world.room.tenant_id,
                facts=replace(raw, channels=tuple(c for c in raw.channels if c.id != THREAD)),
                generation=generation,
                now=now,
            )

        async def fetch_archived(request):
            if request.url.path == f"/api/v10/channels/{THREAD}":
                return httpx.Response(
                    200,
                    json={
                        **thread,
                        "guild_id": GUILD,
                        "thread_metadata": {"archived": scenario == "archived thread"},
                    },
                )
            return None

        world.discord.before = fetch_archived
    elif scenario == "locked thread":
        (thread,) = [t for t in world.discord.server.threads if t["id"] == THREAD]
        thread["thread_metadata"] = {**thread.get("thread_metadata", {}), "locked": True}

    if scenario == "new declaration":
        world.deps = replace(world.deps, settings=world.settings.model_copy())
    _script_read(world, refresh_after_create=scenario == "new declaration", wait_for_read=True)

    team_results = []

    async def read_after_confirmation() -> None:
        credential = await _credential(world)
        assert credential.account_id == world.admission.account_id
        assert credential.routine_execution[0] == routine.id
        # The list and the call both rule out personal tools.
        listed = json.loads(world.discovered[3][2])["result"]["tools"]
        assert [item["name"] for item in listed] == ["read"]
        if not unlisted:
            await _assert_refused(
                world, credential, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=_PERSONAL
            )
        if scenario == "channel":
            reply = relay._json_reply(relay.RESULT)
            world.wire.replies.append(reply)
            status, body = await world.at_relay(
                relay.CALL | {"params": {"name": _TEAMS, "arguments": {"tool": "note"}}},
                token=world.shared_auth["token"],
            )
            if reply in world.wire.replies:
                world.wire.replies.remove(reply)
            team_results.append((status, json.loads(body)["result"].get("isError")))
        before = len(world.discord.thread_reads)
        await world._read()
        fetched = world.discord.thread_reads[before:]
        if unlisted:
            assert fetched == [THREAD] * 2, "once before the read and once before its release"
        else:
            assert fetched == []
        if scenario == "unpinned viewers change":
            general = next(c for c in world.room.raw.channels if c.id == GENERAL)
            world.discord.load(
                _channel(
                    world.room.raw,
                    GENERAL,
                    overwrites=(*general.overwrites, Overwrite(MEMBER, NONVIEWER, VR, 0)),
                )
            )
            await mark_material_change(world.sessions, world.room.tenant_id)
            await _assert_refused(world, credential, REFUSE_NO_ELIGIBLE_SPACE)
            world.discord.load(world.room.raw)
            await mark_material_change(world.sessions, world.room.tenant_id)
            await world._read()
        if scenario == "fitting space changes":
            general = next(c for c in world.room.raw.channels if c.id == GENERAL)
            raw = _channel(
                world.room.raw,
                GENERAL,
                overwrites=tuple(
                    replace(o, target_id="91") if o.target_id == TEAM else o
                    for o in general.overwrites
                ),
            )
            world.discord.load(
                replace(
                    raw,
                    roles={**raw.roles, "91": raw.roles[TEAM]},
                    members=tuple(
                        replace(
                            member, role_ids=(*member.role_ids, "91") if member.is_bot else ("91",)
                        )
                        if TEAM in member.role_ids
                        else member
                        for member in raw.members
                    ),
                )
            )
            await mark_material_change(world.sessions, world.room.tenant_id)
            await world._read()

    world.own_connector_call = True
    read_task: asyncio.Task[None] | None = None

    async def start_read_after_confirmation() -> None:
        # The provider records the confirmation before the relay call completes.
        # Its answer stream waits on `answer_ready` above for that call's result.
        nonlocal read_task

        async def finish_read() -> None:
            try:
                await read_after_confirmation()
            finally:
                world.answer_ready.set()

        read_task = asyncio.create_task(finish_read())

    world.while_running = start_read_after_confirmation
    with statements(world.sessions.kw["bind"]) as sql:
        await _tick(world)
    assert read_task is not None
    await read_task

    if scenario == "channel":
        assert team_results == [(200, True)]
    finished = await _finished(world, routine)
    assert finished.delivery_payload is not None
    assert "There are 28." in str(finished.delivery_payload)
    assert finished.destination_id == (THREAD if thread_case else GENERAL)
    # The unpinned Spaces have no current stored facts at the start or at the end.
    space = {} if spaces_change else {"space_binding": "member"}
    assert finished.delivery_hold == {"held": False} | space
    assert not any(
        f"insert into {table}" in stmt.lower()
        for table in ("thread_sessions", "turn_origins", "thread_lease")
        for stmt in sql
    )
    (body,) = world.creates
    assert {
        item["memory_store_id"]: item["access"]
        for item in body["resources"]
        if item["type"] == "memory_store"
    } == {"memstore_shared": "read_only"}

    member = [("member", {"integrations": ["toggl"]})]
    expected_spaces = {
        "unpinned viewers change": [member, member],
        "fitting space changes": [member, [("other", {})]],
    }.get(scenario, [member])
    assert world.reads == [(200, relay.PROJECTED)] * len(expected_spaces)
    assert [
        [
            (sp.name, sp.settings)
            for sp in read_document(envelope["params"]["_meta"]["daimon/audience"]).place.spaces
        ]
        for envelope, _, _ in world.wire.calls
        if envelope["method"] == "tools/call"
    ] == expected_spaces
    envelope, _, call = world.wire.calls[-1]
    assert call is not None
    document = read_document(envelope["params"]["_meta"]["daimon/audience"])
    assert document.caller == UnattendedCaller("routine", None)
    assert document.place.kind == "space"
    assert (document.place.room, document.place.thread) == (
        GENERAL,
        THREAD if thread_case else None,
    )
    assert document.place.all_readers_internal

    if scenario == "channel":
        await _assert_refused(
            world, await _credential(world), REFUSE_UNVERIFIED_ROUTINE_DESTINATION
        )


@pytest.mark.parametrize("scenario", ["held", "undeclared", "old address", "no destination"])
async def test_room_routine_finishes_without_receiver(world: World, scenario: str) -> None:
    await _start(world, declared=scenario != "undeclared")
    if scenario == "old address":
        agent = ma_agent(
            id=AGENT,
            name="reader",
            tenant_id=world.room.tenant_id,
            mcp_servers=[
                {"type": "url", "name": "old", "url": "https://app.example/mcp-identity/old"}
            ],
        )
        _register(world.transport.state, agent)
    routine = await _routine(
        world, kind=None if scenario == "no destination" else "channel", held=scenario == "held"
    )
    create = AsyncMock(wraps=create_session)
    world.monkeypatch.setattr("daimon.core.headless_runner.create_session", create)
    await _tick(world)
    finished = await _finished(world, routine)
    assert finished.last_fired_at is not None
    if scenario == "held":
        assert finished.delivery_hold["held"] is True
    (fallback,) = world.creates
    assert world.shared_auth is None
    assert "door_request" not in create.await_args.kwargs
    assert "session_kind" not in create.await_args.kwargs
    effective = fallback["agent"]
    if isinstance(effective, dict):
        assert "tools" not in {s["name"] for s in effective.get("mcp_servers", ())}
    assert not world.wire.calls


async def test_second_room_read_obeys_current_agent_pin(world: World) -> None:
    await _start(world)
    routine = await _routine(world)
    _script_read(world)

    async def read_then_pin() -> None:
        await world._read()
        assert world.reads[-1] == (200, relay.PROJECTED)
        await _set_spaces(world.room, _ROOM_SPACE, agent_channel_pins={"reader": [SMALL]})
        await world._read(expect_dispatch=False)

    world.own_connector_call = True
    world.while_running = read_then_pin
    await _tick(world)
    assert (await _finished(world, routine)).delivery_payload == "There are 28."
    first, (status, second) = world.reads
    assert first == (200, relay.PROJECTED)
    assert status == 200 and json.loads(second)["result"]["isError"]
    assert sum(envelope["method"] == "tools/call" for envelope, _, _ in world.wire.calls) == 1


@pytest.mark.parametrize("failure", ["rejected", "mount mismatch", "missing toolset"])
async def test_room_receiver_fallback_runs_and_bills_once(world: World, failure: str) -> None:
    await _start(world)
    routine = await _routine(world)
    world.refuse_receivers = failure == "rejected"

    if failure == "mount mismatch":
        verify = session_builder.verify_session_mount

        def verify_wrong_mount(session, **kwargs):
            return verify(session.model_copy(update={"vault_ids": []}), **kwargs)

        world.monkeypatch.setattr(session_builder, "verify_session_mount", verify_wrong_mount)
    elif failure == "missing toolset":
        world.monkeypatch.setattr(session_builder, "has_daimon_toolset", lambda *_: False)

    async def create_billable_session(*args, **kwargs):
        created = await create_session(*args, **kwargs)
        world.transport.state.stream_scripts[created.id] = [
            session_turn_sse(
                BetaManagedAgentsSpanModelRequestEndEvent(
                    id="model_end",
                    type="span.model_request_end",
                    processed_at=datetime.now(UTC),
                    model_request_start_id="model_start",
                    model_usage=ma_model_usage(input_tokens=100, output_tokens=50),
                ),
                make_agent_message(event_id="answer", text="Fallback answer."),
                make_status_idle(event_id="end", stop_reason=make_end_turn()),
            )
        ]
        return created

    create = AsyncMock(side_effect=create_billable_session)
    world.monkeypatch.setattr("daimon.core.headless_runner.create_session", create)
    await _tick(world)
    assert (await _finished(world, routine)).delivery_payload == "Fallback answer."
    assert create.await_count == 2
    assert create.await_args_list[0].kwargs["session_kind"] == "room"
    assert "door_request" not in create.await_args_list[1].kwargs
    fallback = world.creates[-1]
    assert "tools" not in {s["name"] for s in fallback["agent"].get("mcp_servers", ())}

    provider_sessions = list(world.transport.state.sessions.values())
    archived = [session for session in provider_sessions if session.archived_at is not None]
    (accepted,) = [session for session in provider_sessions if session.archived_at is None]
    assert len(archived) == (1 if failure == "mount mismatch" else 0)
    ((session_id, prompt),) = [
        (session_id, event)
        for session_id, batch in world.transport.state.sent_batches
        for event in batch
        if event["type"] == "user.message"
    ]
    assert session_id == accepted.id and routine.trigger_message in str(prompt["content"])
    async with world.sessions() as db:
        usage = await usage_events.list_for_tenant(db, tenant_id=routine.tenant_id)
        assert [row.managed_session_id for row in usage] == [accepted.id]
        entries = await tenant_ledger.list_for_tenant(db, tenant_id=routine.tenant_id)
        (debit,) = [entry.delta_usd for entry in entries if entry.reason == "turn_debit"]
        assert debit < 0
    assert all(envelope["method"] != "tools/call" for envelope, _, _ in world.wire.calls)


@pytest.mark.parametrize("scenario", ["guest", "paused", "edited", "moved"])
async def test_room_routine_refuses_when_access_changes(world: World, scenario: str) -> None:
    await _start(world)
    routine = await _routine(world)
    if scenario == "guest":
        general = next(channel for channel in world.room.raw.channels if channel.id == GENERAL)
        world.discord.load(
            _channel(
                world.room.raw,
                GENERAL,
                overwrites=(*general.overwrites, Overwrite(MEMBER, NONVIEWER, VR, 0)),
            )
        )

    async def check() -> None:
        credential = await _credential(world)
        if scenario == "guest":
            await _assert_refused(world, credential, REFUSE_NO_ELIGIBLE_SPACE)
            return
        if scenario == "paused":
            # Other live fires cannot stand in for this one, even for the same owner.
            async with world.sessions.begin() as db:
                other = await create_routine(
                    db,
                    tenant_id=routine.tenant_id,
                    created_by_user_id=ASKER,
                    agent_id=AGENT,
                    agent_name="reader",
                    cron_expr="0 9 * * *",
                    timezone_="UTC",
                    trigger_message="Another routine",
                    destination_kind="channel",
                    destination_id=GENERAL,
                    channel_id=GENERAL,
                    source_provenance_known=True,
                )
                execution = await new_routine_execution(
                    db,
                    tenant_id=routine.tenant_id,
                    routine_id=other.id,
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                    revision=await revision_now(db, other),
                )
            await _assert_refused(
                world,
                replace(credential, routine_execution=(routine.id, execution)),
                REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
            )
            await _assert_refused(
                world,
                replace(credential, session_kind="private"),
                REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
            )
        changes = {
            "paused": {"enabled": False},
            "edited": {"trigger_message": "New question"},
            "moved": {"destination_kind": "channel", "destination_id": SMALL, "channel_id": SMALL},
        }[scenario]
        async with world.sessions.begin() as db:
            assert await update_routine(
                db, routine.id, tenant_id=routine.tenant_id, edited_by=ASKER, **changes
            )
        await _assert_refused(world, credential, REFUSE_UNVERIFIED_ROUTINE_DESTINATION)

    if scenario == "moved":
        _script_read(world)
        world.own_connector_call = True
        world.while_running = check
    else:
        world.while_routine_running = check
    await _tick(world)
    finished = await _finished(world, routine)
    assert world.shared_auth is not None
    assert all(envelope["method"] != "tools/call" for envelope, _, _ in world.wire.calls)
    if scenario == "moved":
        assert finished.destination_id == SMALL and finished.delivery_payload is None
    elif scenario == "guest":
        assert finished.delivery_payload is not None


@pytest.mark.parametrize(
    ("backend", "profile", "model"),
    [
        ("openai", "openai.conversation_only", "gpt-6-luna"),
        ("gemini", "gemini.inline_reuse", "gemini-3.8-flash"),
    ],
)
async def test_native_room_routine_keeps_its_provider_path(
    world: World, backend: str, profile: str, model: str
) -> None:
    from daimon.core.channel_backend import channel_ref, set_channel_backend
    from mux.contracts.config import BackendConfig

    await _start(world)
    routine = await _routine(world)
    async with world.sessions.begin() as db:
        await set_channel_backend(
            db,
            channel_ref(routine.tenant_id, "discord", GENERAL),
            BackendConfig(backend=backend, profile=profile, model=model),
        )
    admit = AsyncMock(return_value=SimpleNamespace(agent=world.admission.agent))
    run = AsyncMock(return_value=ProviderRoutineRun("Native result", TurnState(content=[])))
    world.monkeypatch.setattr("daimon.adapters.scheduler.main.admit_provider_routine", admit)
    world.monkeypatch.setattr("daimon.adapters.scheduler.main.run_provider_routine", run)
    await _tick(world)
    admit.assert_awaited_once()
    run.assert_awaited_once()
    assert (await _finished(world, routine)).delivery_payload == "Native result"
    assert not world.creates and not world.wire.calls


async def _room_is(world: World, state: str) -> None:
    """Put the room in a Space with current facts, or let its facts lapse (`unknown`)."""
    known = state != "unknown"
    if known:
        space = {"member_roles": [TEAM], "rooms": [GENERAL]}
        await _set_spaces(world.room, {state: space})
    now = datetime.now(UTC) - timedelta(hours=0 if known else 1)
    async with world.sessions.begin() as db:
        generation = await publish_facts(
            db,
            tenant_id=world.room.tenant_id,
            rooms=world.room.rows,
            now=now,
            fresh_until=now + timedelta(minutes=3),
        )
        await replace_raw_facts(
            db,
            tenant_id=world.room.tenant_id,
            facts=world.room.raw,
            generation=generation,
            now=now,
        )


@pytest.mark.parametrize("backend", ["claude", "openai"])
@pytest.mark.parametrize(
    ("start", "end", "delivery", "label", "posts"),
    [
        ("unknown", "member", "member", "member", True),
        ("member", "unknown", "member", "member", True),
        ("member", "other", "other", "member", False),
        ("unknown", "member", "other", "member", False),
        ("unknown", "unknown", "member", None, False),
        ("unknown", "unknown", "unknown", None, True),
    ],
)
async def test_a_result_keeps_its_space_when_the_rooms_facts_lapse_for_a_moment(
    world: World,
    backend: str,
    start: str,
    end: str,
    delivery: str,
    label: str | None,
    posts: bool,
) -> None:
    from daimon.core.channel_backend import channel_ref, set_channel_backend
    from mux.contracts.config import BackendConfig

    await _start(world, declared=False)
    routine = await _routine(world)
    await _room_is(world, "member")
    await _room_is(world, start)

    async def hosted_run(*_args: object, **_kwargs: object) -> ProviderRoutineRun:
        await _room_is(world, end)
        return ProviderRoutineRun("The digest.", TurnState(content=[]))

    if backend == "claude":
        world.next_stream = session_turn_sse(
            make_agent_message(event_id="answer", text="The digest."),
            make_status_idle(event_id="end", stop_reason=make_end_turn()),
        )
        world.while_routine_running = lambda: _room_is(world, end)
        await _tick(world)
    else:
        async with world.sessions.begin() as db:
            await set_channel_backend(
                db,
                channel_ref(routine.tenant_id, "discord", GENERAL),
                BackendConfig(
                    backend="openai", profile="openai.conversation_only", model="gpt-6-luna"
                ),
            )
        await _tick(world, hosted_run=hosted_run)

    finished = await _finished(world, routine)
    assert finished.delivery_payload == "The digest."
    assert finished.delivery_hold == {"held": False} | (
        {} if label is None else {"space_binding": label}
    )

    await _room_is(world, delivery)
    allowed = SimpleNamespace(
        view_channel=True, send_messages=True, send_messages_in_threads=True, manage_threads=False
    )
    owner = SimpleNamespace(guild_permissions=SimpleNamespace(administrator=False))
    channel = MagicMock(spec=discord.TextChannel)
    channel.id, channel.category_id = int(GENERAL), None
    channel.guild = SimpleNamespace(
        id=int(GUILD), get_member=lambda _user: owner, filesize_limit=1024
    )
    channel.permissions_for.return_value = allowed
    channel.send = AsyncMock(return_value=SimpleNamespace(id=1))
    poster = make_discord_routine_poster(
        world.sessions,
        fetch_channel=AsyncMock(return_value=channel),
        open_dm=AsyncMock(side_effect=AssertionError("the result has a room")),
        dm_policy=lambda _row: DirectMessagePolicy(mode="members"),
        membership_resolver=world.deps.membership_resolver,
    )
    await poll_deliveries_once(
        world.sessions, platform="discord", post=poster, now=datetime.now(UTC)
    )

    assert channel.send.await_count == int(posts)
    seen = await owners_view(
        RoutineEnv(world.sessions, world.deps.anthropic),
        RoutineCaller(
            routine.tenant_id,
            Subject(platform_user_id=ASKER, is_admin=False),
            "discord",
            is_admin=False,
        ),
        routine.id,
    )
    assert seen.last_result_tail == "The digest."
    assert (seen.delivery_status, seen.delivery_note) == (
        ("delivered", None) if posts else ("skipped", ROOM_ACCESS_STOPPED)
    )
    entry = RoutineEntry(routine=seen, agent_name="reader", glyph=derive_glyph(seen), label="Daily")
    panel = build_panel_container(
        RoutinesPanelState.initial(rows=[entry], over_cap_count=0, agent_name_map={}),
        now=datetime.now(UTC),
    )
    shown = "\n".join(component_text([panel.to_component_dict()]))
    assert (ROOM_ACCESS_STOPPED in shown) is not posts


async def test_workflow_step_does_not_mount_room_receiver(world: World) -> None:
    await _start(world)
    routine = await _routine(world)
    step = StepTurn(
        tools=StepTools(),
        decide=lambda posture: posture,
        workflow_run_id=uuid4(),
        workflow_step_id=uuid4(),
        on_session=AsyncMock(),
    )
    fire = current_intake_execution.set(WorkflowExecution(step.workflow_run_id, uuid4()))
    try:
        await run_turn(
            anthropic=world.deps.anthropic,
            agent_id=AGENT,
            environment_id="env_private",
            trigger_message="Workflow step",
            origin="routine",
            mcp_settings=world.settings.mcp,
            account_id=world.admission.account_id,
            tenant_id=routine.tenant_id,
            agent_uuid=derive_agent_uuid(tenant_id=routine.tenant_id, ma_agent_id=AGENT),
            session_factory=world.sessions,
            feature_settings=world.settings,
            tool_safety=world.deps.tool_safety,
            platform="discord",
            routine_id=routine.id,
            unattended_room=of_routine(routine, platform="discord", owner=None),
            step=step,
        )
    finally:
        current_intake_execution.reset(fire)
    step.on_session.assert_awaited_once()
    assert len(world.creates) == 1 and world.shared_auth is None
    assert not world.wire.calls
