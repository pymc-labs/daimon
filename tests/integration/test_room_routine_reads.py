"""Discord room routines read company data through the connection, in their scheduler fire."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import discord
import httpx
import pytest
from daimon.adapters.discord.routine_delivery import make_discord_routine_poster
from daimon.adapters.discord.routines_panel.embeds import build_panel_container
from daimon.adapters.discord.routines_panel.state import RoutineEntry, RoutinesPanelState
from daimon.adapters.scheduler.main import _build_fire, _fire_deps
from daimon.core.audience_refusal import ROOM_ACCESS_STOPPED
from daimon.core.authz import Subject
from daimon.core.call_place import of_routine
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
)
from daimon.core.config import DirectMessagePolicy
from daimon.core.connections import declared, standing
from daimon.core.connections.agent_use import OUTSIDERS, TRY_AGAIN
from daimon.core.connections.calls import NOT_IN_THIS_PLACE
from daimon.core.discord_card import component_text
from daimon.core.discord_rest import rooms_from_snapshot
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
from daimon.core.stores import audience_facts, discord_raw_facts
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.discord_raw_facts import RawFacts
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import create_routine, get_routine, update_routine
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended_capabilities import StepTools
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.builders import new_routine_execution
from daimon.testing.db import statements
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma_models import ma_agent
from daimon.testing.ma_sessions import session_turn_sse
from daimon_door import UnattendedCaller, read_document
from pydantic import SecretStr

from packages.core.tests.test_door_decision import skewed_declaration
from packages.core.tests.test_door_room import MEMBER, NONVIEWER, VR, Overwrite, _channel
from packages.core.tests.test_signed_evidence import _live_guild

from .test_signed_read import (
    AGENT,
    ASKER,
    GENERAL,
    GUILD,
    SMALL,
    TEAM,
    THREAD,
    World,
    _credential,
    _done_once,
    _register,
    _reported,
    _set_spaces,
    make_agent_message,
    make_end_turn,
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


async def _start(world: World, *, declares: bool = True) -> None:
    world.monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)
    await world.start(
        management=True, dm=True, declared=declares, reads=("read", _PERSONAL, _TEAMS)
    )
    world.deps.settings.anthropic.api_key = SecretStr("sk-test")
    await _set_spaces(world.room, _ROOM_SPACE)
    if declares:
        await world.connect()


async def _routine(
    world: World,
    *,
    kind: str | None = "channel",
    run_by_admin: bool = False,
    held: bool = False,
    saved_name: str = "reader",
) -> RoutineRow:
    tenant_id = world.room.tenant_id
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        assert tenant is not None
        await make_tenant_config(db, tenant=tenant, agent_name="reader", environment_name="default")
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
        if world.connected is not None:
            await standing.allow(
                db, tenant_id=tenant_id, account_id=world.admission.account_id, agent_id=AGENT,
                kind="routine", place_id=str(routine.id), connection_ids=[world.connected.id],
            )  # fmt: skip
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


async def _sync(world: World, raw: RawFacts) -> None:
    """The bot stores `raw`, as it does after a change in Discord or of the team's roles."""
    rooms = rooms_from_snapshot(
        _live_guild(raw).snapshot, internal_role_ids=(TEAM, "91"), team_role_ids=(TEAM,)
    )
    now = datetime.now(UTC)
    async with world.sessions.begin() as db:
        generation = await audience_facts.publish_facts(
            db,
            tenant_id=world.room.tenant_id,
            rooms=rooms,
            now=now,
            fresh_until=now + timedelta(minutes=3),
        )
        await discord_raw_facts.replace_raw_facts(
            db, tenant_id=world.room.tenant_id, facts=raw, generation=generation, now=now
        )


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
                return_value=SimpleNamespace(agent=world.admission.agent)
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


def _during_the_fire(world: World, work: Callable[[], Awaitable[None]]) -> list[object]:
    """The agent does `work` as the prompt reaches it, then answers. How `work` ended."""
    world.next_stream = session_turn_sse(
        make_agent_message(event_id="answer", text="There are 28."),
        make_status_idle(event_id="end", stop_reason=make_end_turn()),
    )
    world.while_routine_running, ended = _reported(work)
    return ended


async def _assert_refused(
    world: World,
    credential: SessionCredential,
    message: str,
    *,
    tool: str = "read",
    own: bool = True,
) -> None:
    """The decision about the call says why; nothing reaches the server."""
    (registration,) = eligible_door_registrations(world.settings)
    before = world.asked()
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
    if own:
        answer = await world.through_connection("use_tool", tool, {})
        assert answer["isError"] is True
    assert world.asked() == before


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
        await _sync(world, world.room.raw)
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
            generation = await audience_facts.publish_facts(
                db,
                tenant_id=world.room.tenant_id,
                rooms={room: row for room, row in world.room.rows.items() if room != THREAD},
                now=now,
                fresh_until=now + timedelta(minutes=3),
            )
            await discord_raw_facts.replace_raw_facts(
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

    async def read_during_the_fire() -> None:
        credential = await _credential(world, "room")
        assert credential.account_id == world.admission.account_id
        assert credential.routine_execution[0] == routine.id
        if scenario == "new declaration":
            changed = skewed_declaration(world.settings, "add-agent")
            await declared.refresh(world.sessions, changed.mcp_identity)
            world.app = world.new_app(changed)
        if not unlisted:
            await _assert_refused(
                world, credential, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=_PERSONAL
            )
        if scenario == "channel":
            # The list and the call both rule out what only a private chat may use.
            listed = json.dumps(
                await call_mcp_tool(world.app, token=world.ordinary[-1], name="what_can_i_use")
            )
            assert "read" in listed and _PERSONAL not in listed and _TEAMS not in listed
            for tool in (_PERSONAL, _TEAMS):
                await world.read(tool=tool, refused=NOT_IN_THIS_PLACE.format(name="tools"))
        before = len(world.discord.thread_reads)
        await world.read()
        fetched = world.discord.thread_reads[before:]
        if unlisted:
            assert fetched == [THREAD] * 2, "once before the read and once before its release"
        else:
            assert fetched == []
        if scenario == "unpinned viewers change":
            general = next(c for c in world.room.raw.channels if c.id == GENERAL)
            opened = _channel(
                world.room.raw,
                GENERAL,
                overwrites=(*general.overwrites, Overwrite(MEMBER, NONVIEWER, VR, 0)),
            )
            world.discord.load(opened)
            await mark_material_change(world.sessions, world.room.tenant_id)
            # Also before the next sync stores what changed, and after it.
            await _assert_refused(world, credential, REFUSE_NO_ELIGIBLE_SPACE)
            await _sync(world, opened)
            await _assert_refused(world, credential, REFUSE_NO_ELIGIBLE_SPACE)
            world.discord.load(world.room.raw)
            await mark_material_change(world.sessions, world.room.tenant_id)
            await _sync(world, world.room.raw)
            await world.read()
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
            moved = replace(
                raw,
                roles={**raw.roles, "91": raw.roles[TEAM]},
                members=tuple(
                    replace(member, role_ids=(*member.role_ids, "91") if member.is_bot else ("91",))
                    if TEAM in member.role_ids
                    else member
                    for member in raw.members
                ),
            )
            world.discord.load(moved)
            await mark_material_change(world.sessions, world.room.tenant_id)
            await _sync(world, moved)
            await world.read()

    ended = _during_the_fire(world, read_during_the_fire)
    with statements(world.sessions.kw["bind"]) as sql:
        await _tick(world)

    _done_once(ended)
    finished = await _finished(world, routine)
    assert finished.delivery_payload is not None
    assert "There are 28." in str(finished.delivery_payload)
    assert finished.destination_id == (THREAD if thread_case else GENERAL)
    # The Space the run started in, also where the room fits another by the end.
    assert finished.delivery_hold == {"held": False, "space_binding": "member"}
    assert not any(
        f"insert into {table}" in stmt.lower()
        for table in ("thread_sessions", "turn_origins", "thread_lease")
        for stmt in sql
    )
    (body,) = world.creates
    assert "tools" not in {server["name"] for server in body["agent"]["mcp_servers"]}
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
            world, await _credential(world, "room"), REFUSE_UNVERIFIED_ROUTINE_DESTINATION
        )


async def test_a_fire_whose_revision_read_ran_out_of_time_is_told_to_try_again(
    world: World,
) -> None:
    """A fire that could not read its routine's revision in time is placed nowhere, so the room
    it reads for cannot be judged and its tool call is told so: the answer a loaded database
    gave in CI, here with the bound at nothing."""
    world.monkeypatch.setattr("daimon.core.scheduler.REVISION_READ_S", 0.0)
    await _start(world)
    routine = await _routine(world)

    async def read_during_the_fire() -> None:
        await world.read(tool=_PERSONAL, refused=TRY_AGAIN)

    ended = _during_the_fire(world, read_during_the_fire)
    await _tick(world)
    await _finished(world, routine)
    _done_once(ended)


@pytest.mark.parametrize("scenario", ["held", "undeclared", "old address", "no destination"])
async def test_room_routine_finishes_without_company_data(world: World, scenario: str) -> None:
    await _start(world, declares=scenario != "undeclared")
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
    answers = []

    async def read() -> None:
        if world.connected is not None and world.ordinary:
            arguments = relay.CALL["params"]["arguments"]
            answers.append(await world.through_connection("use_tool", "read", arguments))

    ended = _during_the_fire(world, read)
    await _tick(world)
    finished = await _finished(world, routine)
    _done_once(ended)
    assert finished.last_fired_at is not None
    if scenario == "held":
        assert finished.delivery_hold["held"] is True
    told = {"held": OUTSIDERS, "no destination": TRY_AGAIN}.get(scenario)
    assert [answer["content"][0]["text"] for answer in answers] == ([told] if told else [])
    (session,) = world.creates
    effective = session["agent"]
    if isinstance(effective, dict):
        assert "tools" not in {s["name"] for s in effective.get("mcp_servers", ())}
    assert not world.wire.calls


@pytest.mark.parametrize("kind", ["channel", "dm"])
async def test_a_routine_reads_through_the_connection_with_nothing_attached(
    world: World, kind: str
) -> None:
    async def open_dm(_token: object, _owner: str) -> str:
        return "730000000000000090"

    world.monkeypatch.setattr("daimon.adapters.scheduler.main.open_discord_dm", open_dm)
    await _start(world)
    routine = await _routine(world, kind=kind)
    async with world.sessions.begin() as db:
        await set_dm_enabled(db, tenant_id=routine.tenant_id, enabled=True)

    ended = _during_the_fire(world, world.read)
    await _tick(world)
    await _finished(world, routine)
    (session,) = world.creates
    assert "tools" not in {server["name"] for server in session["agent"]["mcp_servers"]}
    _done_once(ended)
    assert world.shared_auth is None
    (call,) = [call for _, _, call in world.wire.calls if call is not None]
    assert isinstance(call.document.caller, UnattendedCaller)
    assert call.document.place.kind == ("space" if kind == "channel" else "private")


async def test_second_room_read_obeys_current_agent_pin(world: World) -> None:
    await _start(world)
    routine = await _routine(world)

    async def read_then_pin() -> None:
        await world.read()
        await _set_spaces(world.room, _ROOM_SPACE, agent_channel_pins={"reader": [SMALL]})
        answer = await world.through_connection("use_tool", "read", {})
        assert answer["isError"] is True

    ended = _during_the_fire(world, read_then_pin)
    await _tick(world)
    _done_once(ended)
    assert (await _finished(world, routine)).delivery_payload == "There are 28."
    assert world.asked() == 1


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
        credential = await _credential(world, "room")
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
                own=False,
            )
            await _assert_refused(
                world,
                replace(credential, session_kind="private"),
                REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
                own=False,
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

    ended = _during_the_fire(world, check)
    await _tick(world)
    finished = await _finished(world, routine)
    _done_once(ended)
    assert world.asked() == 0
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
        generation = await audience_facts.publish_facts(
            db,
            tenant_id=world.room.tenant_id,
            rooms=world.room.rows,
            now=now,
            fresh_until=now + timedelta(minutes=3),
        )
        await discord_raw_facts.replace_raw_facts(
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

    await _start(world, declares=False)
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


async def test_workflow_step_does_not_get_the_data_server(world: World) -> None:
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
            room_routine=of_routine(routine, platform="discord", owner=None),
            step=step,
        )
    finally:
        current_intake_execution.reset(fire)
    step.on_session.assert_awaited_once()
    assert len(world.creates) == 1 and world.shared_auth is None
    assert not world.wire.calls
