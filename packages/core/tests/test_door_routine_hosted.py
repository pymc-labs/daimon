"""Hosted owner-DM fires pass the same private read rule as Claude fires."""

# pyright: reportPrivateUsage=false, reportUnknownParameterType=false, reportMissingParameterType=false, reportUnknownVariableType=false, reportUnknownMemberType=false, reportUnknownArgumentType=false

from __future__ import annotations

import inspect
from dataclasses import replace
from datetime import UTC, datetime
from typing import Literal, overload
from uuid import uuid4

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import relay_turn, run_credential
from daimon.adapters.mcp.provider_signing import SignedRefused
from daimon.core import door_decision, door_routine
from daimon.core._models import LeadIntakeExecution, Routine
from daimon.core.caller import dm_routine_run
from daimon.core.caller_proof import (
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_WRITE_NEEDS_PERSON,
)
from daimon.core.config import DoorSettings
from daimon.core.connections.agent_use import AgentTurn, AgentUse
from daimon.core.door_private_execution import (
    CLAUDE_PRIVATE_EXECUTION,
    HOSTED_PRIVATE_EXECUTION,
    _hosted_agent_reads,  # pyright: ignore[reportPrivateUsage]
    private_execution_port,
)
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import tool_fit
from daimon.core.mcp_auth import (
    OPENAI_TEMPLATE_MCP_LABEL,
    SessionCredential,
    bind_execution_session,
    mint_agent_mcp_token,
)
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.private_job import tools_digest
from daimon.core.session_snapshot import private_chat_shared_memory_read_only
from daimon.core.stores import mux_state
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import (
    pause_routine,
    resume_routine,
    update_routine,
    update_routine_agent_id,
)
from daimon.core.stores.turn_origins import bind_origin_session, read_execution_origin
from daimon.core.turn_origin import execution_origin
from mux.contracts.ids import Scope
from mux.contracts.resources import ProviderBinding
from mux.profiles.openai import PERSISTENT_WORKSPACE
from sqlalchemy import update

from . import test_signed_evidence
from .connections.test_agent_use import DM, World
from .connections.test_agent_use import world as world
from .test_door_decision import ReadSetup
from .test_door_decision import read_setup as read_setup
from .test_door_routine import _with_own_google, start_fire
from .test_door_routine import certified_room as certified_room
from .test_door_routine import sessions as sessions
from .test_signed_evidence import ASKER


def test_hosted_saved_agent_rule_is_shared_by_both_door_ports() -> None:
    assert "_hosted_agent_reads(" in inspect.getsource(HOSTED_PRIVATE_EXECUTION.records)
    assert "hosted_saved_agent_allowed(" in inspect.getsource(_hosted_agent_reads)
    assert "hosted_saved_agent_allowed(" in inspect.getsource(door_routine._decide_unattended_room)


@pytest.fixture(autouse=True)
def _live_door_clock(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    monkeypatch.setattr(test_signed_evidence, "_NOW", datetime.now(UTC))


@overload
async def _hosted_fire(
    setup: ReadSetup,
    credential: SessionCredential | None = None,
    routine: RoutineRow | None = None,
    *,
    seal_ids: frozenset[str] = frozenset(),
    private_kind: Literal[True] = True,
    provider: Literal["gemini", "openai"] = "gemini",
) -> tuple[RoutineRow, SessionCredential]: ...


@overload
async def _hosted_fire(
    setup: ReadSetup,
    credential: SessionCredential | None = None,
    routine: RoutineRow | None = None,
    *,
    seal_ids: frozenset[str] = frozenset(),
    private_kind: Literal[False],
    provider: Literal["gemini", "openai"] = "gemini",
) -> tuple[RoutineRow, SignedRefused]: ...


async def _hosted_fire(
    setup: ReadSetup,
    credential: SessionCredential | None = None,
    routine: RoutineRow | None = None,
    *,
    seal_ids: frozenset[str] = frozenset(),
    private_kind: bool = True,
    provider: Literal["gemini", "openai"] = "gemini",
) -> tuple[RoutineRow, SessionCredential | SignedRefused]:
    settings = setup.request["settings"]
    settings.features["provider_dm_signing"] = "on"
    if credential is None:
        routine, credential = await start_fire(setup, digest=tools_digest(settings), private=False)
    assert (
        credential is not None and routine is not None and credential.routine_execution is not None
    )
    grant = str(setup.origin.id)
    issued = datetime.now(UTC)
    async with setup.sessions.begin() as db:
        slot = setup.lease.slot
        await mux_state.put_binding(
            db,
            ProviderBinding(
                id="binding-example",
                thread=slot.thread,
                provider=provider,
                profile=(
                    "gemini.inline_reuse"
                    if provider == "gemini"
                    else PERSISTENT_WORKSPACE.profile_id
                ),
                native_refs={
                    "session": "hosted-dm-session",
                    "agent": setup.origin.responder_ma_agent_id,
                },
                generation=2,
                config_revision=2,
                legacy_account_id=slot.account_id,
            ),
            expected_generation=1,
        )
        await bind_origin_session(
            db,
            origin_id=setup.origin.id,
            chat_session_id=grant,
            attended=False,
            human_invocation=False,
            lease=setup.lease,
            private_owner_id=credential.asker_user_id,
        )
        token = await mint_agent_mcp_token(
            db,
            account_id=credential.account_id,
            tenant_id=credential.tenant_id,
            agent_id=credential.agent_id,
            label="gemini-agent-turn" if provider == "gemini" else OPENAI_TEMPLATE_MCP_LABEL,
            secret=b"offline test signing secret long enough",
            now=issued,
            ttl_days=6 / (24 * 60),  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            template_turn=True,
            seal_ids=seal_ids,
            routine_fire=credential.routine_execution,
            settings=settings,
            dm_routine_relay=DmRoutineRelay(
                routine.id,
                ASKER,
                credential.routine_execution[1],
                routine.updated_at.isoformat(),
                setup.origin.parent_channel_id,
            ),
            dm_owner=ASKER,
            private_kind=private_kind,
        )
    with execution_origin(setup.origin.id):
        token = await bind_execution_session(
            setup.sessions,
            token=token,
            secret=b"offline test signing secret long enough",
            scope=Scope(
                tenant_id=str(credential.tenant_id),
                account_id=str(credential.account_id),
                principal_id="owner",
                authorization_id="fire",
            ),
            agent_id=credential.agent_id,
            now=issued,
        )
    access = await DaimonJWTVerifier(
        secret=b"offline test signing secret long enough",
        sessionmaker=setup.sessions,
        settings=settings,
    ).verify_token(token)
    assert access is not None
    found = run_credential(
        access.claims,
        relay_turn(access.claims),
        setup.origin.thread_id,
        dm_facts=True,
    )
    if not private_kind:
        assert isinstance(found, SignedRefused) and found.reason == "caller_not_proven"
        return routine, found
    assert isinstance(found, SessionCredential)
    assert (found.grant, found.routine_execution, found.session_kind) == (
        grant,
        credential.routine_execution,
        "private",
    )
    return routine, replace(found, connection=True)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_run_credential_refuses_minted_dm_facts_without_private_kind(read_setup) -> None:
    _, refusal = await _hosted_fire(read_setup, private_kind=False)
    assert isinstance(refusal, SignedRefused)
    assert refusal.reason == "caller_not_proven"


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("provider", ["gemini", "openai"])
async def test_hosted_and_claude_dm_routine_documents_are_byte_equal(
    read_setup, monkeypatch, provider: Literal["gemini", "openai"]
) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    settings = setup.request["settings"]
    routine, claude = await start_fire(setup, digest=tools_digest(settings), private=False)
    setup.queue()
    original = await setup.read(door_decision, token=claude)
    assert original.document_bytes
    _, hosted = await _hosted_fire(setup, claude, routine, provider=provider)
    assert hosted.provider == provider
    saved = BetaManagedAgentsAgent.model_validate(setup.saved)
    candidate = await setup.read(door_decision, token=hosted, saved_agent=saved)
    assert candidate.document_bytes == original.document_bytes


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_off_with_previously_minted_credentials(read_setup, monkeypatch) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    _, hosted = await _hosted_fire(setup)
    assert private_execution_port(hosted, setup.request["settings"]) is HOSTED_PRIVATE_EXECUTION
    setup.request["settings"].features["provider_dm_signing"] = "off"
    assert private_execution_port(hosted, setup.request["settings"]) is CLAUDE_PRIVATE_EXECUTION
    with pytest.raises(door_decision.ReadRefused):
        await setup.read(door_decision, token=hosted)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("change", "opens"),
    [
        ("schedule", True),
        ("pause", False),
        ("pause_resume", True),
        ("prompt", False),
        ("prompt_revert", True),
        ("agent_replaced", False),
        ("fire_ended", False),
    ],
)
async def test_each_row_of_the_next_call_table_at_the_door(
    read_setup, monkeypatch, change: str, opens: bool
) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    routine, credential = await _hosted_fire(setup)
    assert routine is not None
    saved = BetaManagedAgentsAgent.model_validate(setup.saved)
    original = await setup.read(door_decision, token=credential, saved_agent=saved)
    assert original.document_bytes
    async with setup.sessions.begin() as db:
        if change == "schedule":
            assert await update_routine(
                db, routine.id, tenant_id=routine.tenant_id, cron_expr="0 * * * *"
            )
        elif change in ("pause", "pause_resume"):
            assert await pause_routine(db, routine.id, tenant_id=routine.tenant_id)
            if change == "pause_resume":
                assert await resume_routine(
                    db, routine.id, tenant_id=routine.tenant_id, now=setup.clock.now()
                )
        elif change in ("prompt", "prompt_revert"):
            assert await update_routine(
                db,
                routine.id,
                tenant_id=routine.tenant_id,
                trigger_message="another prompt",
                edited_by=ASKER,
            )
            if change == "prompt_revert":
                assert await update_routine(
                    db,
                    routine.id,
                    tenant_id=routine.tenant_id,
                    trigger_message="run",
                    edited_by=ASKER,
                )
        elif change == "agent_replaced":
            assert await update_routine_agent_id(db, routine.id, "another-agent")
        elif change == "fire_ended":
            assert credential.routine_execution is not None
            await db.execute(
                update(LeadIntakeExecution)
                .where(LeadIntakeExecution.id == credential.routine_execution[1])
                .values(expires_at=setup.clock.now())
            )
    if opens:
        next_read = await setup.read(door_decision, token=credential, saved_agent=saved)
        assert next_read.document_bytes == original.document_bytes
    else:
        with pytest.raises(door_decision.ReadRefused):
            await setup.read(door_decision, token=credential, saved_agent=saved)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_hosted_dm_routine_personal_google_is_unsupported(read_setup, monkeypatch) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    _, credential = await _hosted_fire(setup)
    settings = _with_own_google(setup.request["settings"])
    (registration,) = eligible_door_registrations(settings)
    with pytest.raises(door_decision.ReadRefused) as refused:
        await setup.read(
            door_decision,
            token=credential,
            settings=settings,
            registration=registration,
            tool_name="google_mail_find",
            saved_agent=BetaManagedAgentsAgent.model_validate(setup.saved),
        )
    assert (refused.value.reason, refused.value.message) == (
        "access",
        REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_hosted_dm_routine_writes_nothing(read_setup, monkeypatch) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    _, credential = await _hosted_fire(setup)
    with pytest.raises(door_decision.ReadRefused) as refused:
        await setup.read(
            door_decision,
            token=credential,
            tool_name="revise",
            saved_agent=BetaManagedAgentsAgent.model_validate(setup.saved),
        )
    assert (refused.value.reason, refused.value.message) == ("access", REFUSE_WRITE_NEEDS_PERSON)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_schedule_edit_mid_fire_keeps_the_connection_and_stops_the_signer(
    read_setup, monkeypatch
) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    routine, credential = await _hosted_fire(setup)
    assert routine is not None and credential.routine_execution is not None
    binding = DmRoutineRelay(
        routine.id,
        ASKER,
        credential.routine_execution[1],
        routine.updated_at.isoformat(),
        setup.origin.parent_channel_id,
    ).binding("reader", session_key=setup.mapping.id, grant=credential.grant)
    async with setup.sessions() as db:
        origin = await read_execution_origin(
            db,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            grant=credential.grant,
            lock="none",
        )
    assert not isinstance(origin, str)
    assert await dm_routine_run(
        setup.sessions,
        binding,
        origin,
        tenant_id=credential.tenant_id,
        agent_id=credential.agent_id,
        person=ASKER,
        now=setup.clock.now(),
    )
    async with setup.sessions.begin() as db:
        assert await update_routine(
            db, routine.id, tenant_id=routine.tenant_id, cron_expr="0 * * * *"
        )
    assert (
        await dm_routine_run(
            setup.sessions,
            binding,
            origin,
            tenant_id=credential.tenant_id,
            agent_id=credential.agent_id,
            person=ASKER,
            now=setup.clock.now(),
        )
        is None
    )
    decision = await setup.read(
        door_decision,
        token=credential,
        saved_agent=BetaManagedAgentsAgent.model_validate(setup.saved),
    )
    assert decision.document_bytes


async def test_discovery_lists_what_claude_lists(world: World) -> None:
    await world.allow()
    place = replace(DM, routine_id=uuid4())
    claude = world.run(place)
    hosted = replace(claude, dm_fire=True)
    unproven = replace(claude, dm_fire=False)
    listed = await world.ready(claude)
    hosted_listed = await world.ready(hosted)
    unproven_listed = await world.ready(unproven)
    assert claude.where == hosted.where == "run"
    assert unproven.where == "nowhere"
    assert isinstance(listed, AgentUse) and isinstance(hosted_listed, AgentUse)
    assert tuple(reach.handle for reach in listed.usable) == tuple(
        reach.handle for reach in hosted_listed.usable
    )
    assert tuple(reach.handle for reach in listed.usable) == tuple(
        reach.handle for reach in unproven_listed.usable
    )
    door = DoorSettings.model_validate({"tools": [["read", "read"]]})
    assert tool_fit(door, "read", claude.where) == tool_fit(door, "read", hosted.where)
    assert tool_fit(door, "read", unproven.where) != tool_fit(door, "read", hosted.where)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("agent", ["agent_example", "dm_agent_probe"])
@pytest.mark.parametrize(
    "shape", ["owner_fire", "channel_routine", "no_reach", "attended", "helper"]
)
async def test_where_is_run_only_for_a_proven_hosted_dm_fire(
    read_setup, monkeypatch, agent: str, shape: str
) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    routine, credential = await _hosted_fire(setup)
    assert routine is not None and credential.routine_execution is not None
    if shape == "channel_routine":
        async with setup.sessions.begin() as db:
            await db.execute(
                update(Routine)
                .where(Routine.id == routine.id)
                .values(destination_kind="channel", destination_id=setup.origin.parent_channel_id)
            )
    elif shape == "no_reach":
        await setup.change_origin(own_dm_reach=False)
    elif shape == "attended":
        await setup.change_origin(attended=True)
    elif shape == "helper":
        await setup.change_origin(helper_of=uuid4())
    async with setup.sessions() as db:
        origin = await read_execution_origin(
            db,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            grant=credential.grant,
            lock="none",
        )
        assert not isinstance(origin, str)
        try:
            current = await door_routine.dm_routine(db, credential, credential.routine_execution)
            await door_routine.prove_dm_routine(
                db,
                settings=setup.request["settings"],
                credential=credential,
                claim=credential.routine_execution,
                routine=current,
                origin=origin,
                tool_name="read",
                now=setup.clock.now(),
            )
        except door_decision.ReadRefused:
            proven = False
        else:
            proven = True
    assert proven is (shape == "owner_fire")
    place = replace(DM, entry="routine", attended=False, routine_id=routine.id)
    assert AgentTurn(place, agent, dm_fire=proven).where == (
        "run" if shape == "owner_fire" else "nowhere"
    )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_hosted_dm_routine_cannot_write_shared_memory(read_setup) -> None:
    setup = read_setup
    _, credential = await _hosted_fire(setup)
    async with setup.sessions() as db:
        origin = await read_execution_origin(
            db,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            grant=credential.grant,
            lock="none",
        )
    assert not isinstance(origin, str)
    assert origin.memory_read_only is True
    assert private_chat_shared_memory_read_only(
        channel_id=origin.parent_channel_id, is_dm=origin.thread_id.startswith("dm:")
    )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_real_dm_fire_is_offered_nothing_with_the_feature_off(read_setup) -> None:
    setup = read_setup
    routine, credential = await _hosted_fire(setup)
    assert routine is not None
    setup.request["settings"].features["provider_dm_signing"] = "off"
    place = replace(DM, entry="routine", attended=False, routine_id=routine.id)
    assert AgentTurn(place, "dm_agent_hosted", dm_fire=None).where == "nowhere"
    assert private_execution_port(credential, setup.request["settings"]) is CLAUDE_PRIVATE_EXECUTION


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    "refusal",
    [
        "provider_binding",
        "missing_connection",
        "lost_lease",
        "saved_agent_id",
        "saved_agent_name",
        "sealed_memory",
    ],
)
async def test_hosted_port_refuses_each_missing_execution_or_agent_fact(
    read_setup, monkeypatch, refusal: str
) -> None:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    _, credential = await _hosted_fire(
        setup, seal_ids=frozenset({"sealed"}) if refusal == "sealed_memory" else frozenset()
    )
    saved = BetaManagedAgentsAgent.model_validate(setup.saved)
    if refusal == "provider_binding":
        async with setup.sessions.begin() as db:
            slot = setup.lease.slot
            await mux_state.put_binding(
                db,
                ProviderBinding(
                    id="binding-example",
                    thread=slot.thread,
                    provider="openai",
                    profile="openai.persistent_workspace",
                    native_refs={
                        "session": "other-session",
                        "agent": setup.origin.responder_ma_agent_id,
                    },
                    generation=3,
                    config_revision=3,
                    legacy_account_id=slot.account_id,
                ),
                expected_generation=2,
            )
    elif refusal == "missing_connection":
        credential = replace(credential, connection=False)
    elif refusal == "lost_lease":
        await setup.change_origin(lease_holder=None, lease_fence=None)
    elif refusal == "saved_agent_id":
        saved = saved.model_copy(update={"id": "another-agent"})
    elif refusal == "saved_agent_name":
        saved = saved.model_copy(update={"name": "another name"})
    elif refusal == "sealed_memory":
        await setup.change_origin(memory_read_only=False)
    with pytest.raises(door_decision.ReadRefused):
        await setup.read(door_decision, token=credential, saved_agent=saved)
