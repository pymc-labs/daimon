"""Decide signed reads in a routine's verified destination."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import datetime
from uuid import UUID

from anthropic import AnthropicError, APIStatusError, AsyncAnthropic
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.authz import Action, Place, Surface, authorize, build_agent_ref
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    CallerProof,
    CallerRefused,
    RoutineEvidence,
    classify_caller,
)
from daimon.core.config import Settings
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_comparison import (
    installed_read_present,
    ordinary_connections_clear,
    private_memory_access_permitted,
    private_session_matches,
    recorded_door_registration,
)
from daimon.core.door_decision import ReadRefused
from daimon.core.door_execution import (
    LEASE_MARGIN,
    ExecutionRefused,
    Sessions,
    identify_private_read,
    lock_private_read,
    read_private_stamp,
)
from daimon.core.door_private import private_read_document, private_read_scope
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_room import room_read_document, room_read_scope, routine_thread_parent
from daimon.core.door_selection import (
    declared_door_choice,
    door_connections,
    door_declaration,
    operator_permits_door_read,
    saved_agent_matches,
)
from daimon.core.fire.admit import routine_agent_decision
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    SessionCredential,
    confirm_door_token_in,
    live_session_token_row,
    session_door_facts,
)
from daimon.core.membership_subject import live_member_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.place_decision import Operation
from daimon.core.routine_approval import revision_now
from daimon.core.rule_views import routine_destination_channel
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.signed_evidence import certified_platform_admin
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy_and_revision,
    lock_policy_writes_shared_once,
    spaces_on,
)
from daimon.core.stores.domain import RoutineRow, TurnOriginRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.lead_intake import RoutineExecutionRead, read_routine_execution
from daimon.core.stores.mcp_tokens import read_locked_door_token
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.routines import get_routine
from daimon.core.turn.admission import AdmissionGrant, require_run_agent
from daimon_door import Document, JsonValue, document_text
from mux.errors import ProviderError, ScopeViolation
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class RoutineReadDecision:
    tool: str
    arguments_json: bytes
    document: Document
    document_bytes: bytes
    deadline: float


async def gather_routine_evidence(
    session: AsyncSession,
    *,
    credential: SessionCredential,
    routine_execution: tuple[UUID, UUID],
    routine: RoutineRow,
    platform: str,
    origin: TurnOriginRow | None,
    thread_parent: str | None,
    execution: RoutineExecutionRead | None,
    now: datetime,
) -> RoutineEvidence:
    """Gather the rows for the classifier using the execution claim from the verified token."""
    tenant_id, account_id = credential.tenant_id, credential.account_id
    owner = (
        await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=routine.created_by_user_id
        )
        if routine.created_by_user_id
        else None
    )
    active = execution is not None and execution.expires_at > now
    return RoutineEvidence(
        routine=routine,
        execution=routine_execution,
        platform=platform,
        owner=owner.account_id if owner and owner.foreign_home_id is None else None,
        run_account=account_id,
        origin=origin,
        execution_active=active,
        unedited=routine.enabled
        and active
        and execution is not None
        and execution.revision is not None
        and execution.revision == await revision_now(session, routine),
        thread_parent=thread_parent,
        held=credential.hold.channel_id if credential.hold else None,
    )


async def _dm_routine(
    db: AsyncSession, credential: SessionCredential, claim: tuple[UUID, UUID]
) -> RoutineRow:
    routine = await get_routine(db, claim[0], tenant_id=credential.tenant_id)
    if routine is None or routine.destination_kind != "dm" or credential.hold is not None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    return routine


async def _private_proof(
    db: AsyncSession,
    *,
    credential: SessionCredential,
    claim: tuple[UUID, UUID],
    routine: RoutineRow,
    origin: TurnOriginRow,
    tool_name: str,
    now: datetime,
) -> tuple[CallerProof, datetime]:
    execution = await read_routine_execution(db, credential.tenant_id, *claim)
    evidence = await gather_routine_evidence(
        db,
        credential=credential,
        routine_execution=claim,
        routine=routine,
        platform=origin.platform,
        origin=origin,
        thread_parent=None,
        execution=execution,
        now=now,
    )
    proof = classify_caller(evidence, tool_name=tool_name, now=now)
    if isinstance(proof, CallerRefused):
        raise ReadRefused("access", proof.message)
    assert execution is not None
    return proof, execution.expires_at


async def decide_routine_read(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    credential: SessionCredential,
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    arguments_json: bytes,
    ready_by: float,
) -> RoutineReadDecision:
    """Check one routine read and recheck its pin and scope at dispatch."""
    tenant_id = credential.tenant_id
    claim = credential.routine_execution
    if claim is None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    if credential.session_kind == "room":
        return await _decide_room_routine_read(
            sessions,
            settings=settings,
            discord=discord,
            client=client,
            credential=credential,
            claim=claim,
            registration=registration,
            tool_name=tool_name,
            arguments=arguments,
            arguments_json=arguments_json,
            ready_by=ready_by,
        )
    declaration = door_declaration(settings, registration)
    if declaration is None or declaration.channel_scoped is not False:
        raise ReadRefused("access")

    async with read_only_snapshot(sessions) as db:
        routine = await _dm_routine(db, credential, claim)
        try:
            pin, origin, mapping = await identify_private_read(db, credential=credential)
        except ExecutionRefused as refusal:
            if refusal.reason in ("changed", "expired", "invocation"):
                raise ReadRefused(refusal.reason, REFUSE_UNVERIFIED_ROUTINE_DESTINATION) from None
            raise
        proof, _ = await _private_proof(
            db,
            credential=credential,
            claim=claim,
            routine=routine,
            origin=origin,
            tool_name=tool_name,
            now=await database_clock(db),
        )
        snapshot = mapping.effective_config
        agent_id = mapping.ma_agent_id
        if (
            snapshot is None
            or not agent_id
            or snapshot.agent_name != origin.responder_name
            or agent_id != origin.responder_ma_agent_id
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id) != credential.agent_id
            or mapping.seal_ids is None
            or not snapshot.uses_receiver_session_credentials
            or (installed := recorded_door_registration(settings, snapshot, registration)) is None
        ):
            raise ReadRefused("access")
        facts = await session_door_facts(
            db,
            settings=settings,
            registration=registration,
            credential=credential,
            agent_name=origin.responder_name,
            session_key=mapping.id,
            seal_ids=frozenset(mapping.seal_ids),
        )
        if facts is None:
            raise ReadRefused("access")
        connections = await door_connections(
            db,
            tenant_id=tenant_id,
            agent_id=credential.agent_id,
            account_id=credential.account_id,
        )

    try:
        require_anthropic(client)
        provider = client.with_options(max_retries=0)
        provider_scope = resource_scope(
            tenant_id=str(tenant_id),
            account_id=str(credential.account_id),
            authorization_id="admitted-turn",
        )
        # The provider's agent record and connector conflicts are checked at the start only.
        saved = await retrieve_agent(provider, agent_id, scope=provider_scope, records=None)
        if not saved_agent_matches(
            saved, tenant_id=tenant_id, ma_agent_id=agent_id, agent_name=origin.responder_name
        ):
            raise ReadRefused("changed")
        provider_session = await retrieve_session_record(
            provider, mapping.ma_session_id, scope=provider_scope
        )
    except ScopeViolation:
        raise ReadRefused("access") from None
    except APIStatusError as failure:
        raise ReadRefused(
            "changed" if failure.status_code in (400, 404) else "unavailable"
        ) from None
    except (AnthropicDisabled, AnthropicError, ProviderError, TimeoutError):
        raise ReadRefused("unavailable") from None
    except ValueError:
        raise ReadRefused("invalid") from None
    if not private_session_matches(provider_session, pin, mapping) or not installed_read_present(
        provider_session,
        declaration,
        installed,
        tool_name,
    ):
        raise ReadRefused("access")
    choice = replace(declared_door_choice(registration, declaration), registration=installed)
    if not ordinary_connections_clear(provider_session, saved, choice, tool_name, connections):
        raise ReadRefused("access")

    assert declaration.workspaces is not None
    (workspace,) = declaration.workspaces
    platform, _, guild_id = workspace.partition(":")
    if platform != "discord":
        raise ReadRefused("access")
    scope = await private_read_scope(
        sessions,
        discord=discord,
        proof=proof,
        guild_id=guild_id,
        server=registration.name,
        ready_by=ready_by,
    )
    if isinstance(scope, CallerRefused):
        raise ReadRefused("access", scope.message)

    async with sessions.begin() as db:
        lease = await lock_private_read(db, pin=pin, mapping=mapping)
        token_deadline = await confirm_door_token_in(db, settings=settings, facts=facts)
        if token_deadline is None:
            raise ReadRefused("access")
        deadline = min(ready_by, scope.live.ready_by, token_deadline)
        try:
            await lock_policy_writes_shared_once(db, tenant_id=tenant_id)
            policy, base = await load_access_policy_and_revision(db, tenant_id=tenant_id)
        except (FenceUnavailable, AccessPolicyUnreadable):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE) from None
        if (
            not await spaces_on(db, tenant_id)
            or base.rev != scope.policy_rev
            or not await scope.live.confirm_in(db, tenant_id, deadline=deadline)
            or asyncio.get_running_loop().time() >= deadline
        ):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
        # Read the mutable fire facts after all lock acquisition and observation. No
        # routine or execution row lock is needed because nothing below takes another lock.
        loop = asyncio.get_running_loop()
        sampled_at = loop.time()
        now = await database_clock(db)
        current = await read_private_stamp(db, pin=pin, locked_lease=lease)
        current_routine = await _dm_routine(db, credential, claim)
        current_proof, expires_at = await _private_proof(
            db,
            credential=credential,
            claim=claim,
            routine=current_routine,
            origin=current,
            tool_name=tool_name,
            now=now,
        )
        if proof != current_proof:
            raise ReadRefused("changed", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        deadline = min(
            deadline,
            sampled_at
            + (
                min(current.expires_at, lease.expires_at - LEASE_MARGIN, expires_at) - now
            ).total_seconds(),
        )
        if loop.time() >= deadline:
            raise ReadRefused("expired", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        subject = live_member_subject(
            scope.live.snapshot.members, current_routine.created_by_user_id
        )
        if subject is None:
            raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        require_run_agent(
            policy,
            AdmissionGrant(
                tenant_id=tenant_id,
                subject=subject,
                surface=Surface.DM,
                turn_place=Place(),
                agent=build_agent_ref(saved.name, saved.metadata, current_routine.agent_name),
                run_place=Place(),
                channel_id=current.parent_channel_id,
                thread_id=current.thread_id,
                is_dm=True,
                cold_dm=True,
                act_for_creator=True,
                platform="discord",
            ),
        )
        if not private_memory_access_permitted(provider_session, pin, mapping, current):
            raise ReadRefused("access", REFUSE_NO_ELIGIBLE_SPACE)
        if not operator_permits_door_read(
            settings.tool_safety,
            server=registration.name,
            tool=tool_name,
            arguments=arguments,
        ):
            raise ReadRefused("access")
        document = private_read_document(scope)
        return RoutineReadDecision(
            tool_name,
            arguments_json,
            document,
            document_text(document).encode("utf-8"),
            deadline,
        )


async def _room_routine(
    db: AsyncSession, credential: SessionCredential, claim: tuple[UUID, UUID]
) -> RoutineRow:
    routine = await get_routine(db, claim[0], tenant_id=credential.tenant_id)
    if (
        routine is None
        or routine.destination_kind not in ("channel", "thread")
        or derive_agent_uuid(tenant_id=routine.tenant_id, ma_agent_id=routine.agent_id)
        != credential.agent_id
    ):
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    return routine


async def _decide_room_routine_read(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    credential: SessionCredential,
    claim: tuple[UUID, UUID],
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    arguments_json: bytes,
    ready_by: float,
) -> RoutineReadDecision:
    if credential.hold is not None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    tenant_id = credential.tenant_id
    async with read_only_snapshot(sessions) as db:
        routine = await _room_routine(db, credential, claim)
    declaration = door_declaration(settings, registration)
    if (
        declaration is None
        or declaration.channel_scoped is not False
        or not declaration.workspaces
        or len(declaration.workspaces) != 1
        or (tool_name, "read") not in declaration.door.tools
    ):
        raise ReadRefused("access")
    (workspace,) = declaration.workspaces
    platform, _, guild_id = workspace.partition(":")
    if platform != "discord" or not guild_id:
        raise ReadRefused("access")
    try:
        require_anthropic(client)
        agent = await retrieve_agent(
            client.with_options(max_retries=0),
            routine.agent_id,
            scope=resource_scope(
                tenant_id=str(tenant_id),
                account_id=str(credential.account_id),
                authorization_id="room-routine-read",
            ),
        )
    except ScopeViolation:
        raise ReadRefused("access") from None
    except APIStatusError as failure:
        raise ReadRefused(
            "changed" if failure.status_code in (400, 404) else "unavailable"
        ) from None
    except (AnthropicDisabled, AnthropicError, ProviderError, TimeoutError):
        raise ReadRefused("unavailable") from None
    except ValueError:
        raise ReadRefused("invalid") from None
    if agent.name not in declaration.agents or not saved_agent_matches(
        agent, tenant_id=tenant_id, ma_agent_id=routine.agent_id, agent_name=agent.name
    ):
        raise ReadRefused("access")
    room_id = routine_destination_channel(routine)
    thread_id = routine.destination_id if routine.destination_kind == "thread" else None
    if room_id is None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    live = await discord.read_for_room(
        tenant_id=tenant_id,
        guild_id=guild_id,
        parent_id=room_id,
        thread_id=thread_id,
        ready_by=ready_by,
    )
    if isinstance(live, str):
        raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
    operation = Operation(
        routine.agent_id, registration.name, registration.local_url, tool=tool_name
    )

    async def room_proof(
        db: AsyncSession, now: datetime
    ) -> tuple[CallerProof, datetime, RoutineRow]:
        current = await _room_routine(db, credential, claim)
        execution = await read_routine_execution(db, tenant_id, *claim)
        evidence = await gather_routine_evidence(
            db,
            credential=credential,
            routine_execution=claim,
            routine=current,
            platform=platform,
            origin=None,
            thread_parent=routine_thread_parent(current, live),
            execution=execution,
            now=now,
        )
        proof = classify_caller(evidence, tool_name=tool_name, now=now)
        if isinstance(proof, CallerRefused):
            raise ReadRefused("access", proof.message)
        if current.agent_name != routine.agent_name:
            raise ReadRefused("changed", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        assert execution is not None
        return proof, execution.expires_at, current

    async with read_only_snapshot(sessions) as db:
        proof, _, _ = await room_proof(db, await database_clock(db))
        scope = await room_read_scope(
            db, proof=proof, room_id=room_id, thread_id=thread_id, operation=operation, live=live
        )
    if isinstance(scope, CallerRefused):
        reason = "unavailable" if scope.message == REFUSE_DISCORD_ACCESS_UNAVAILABLE else "access"
        raise ReadRefused(reason, scope.message)

    deadline = min(ready_by, scope.deadline, live.ready_by)
    loop = asyncio.get_running_loop()
    async with sessions.begin() as db:
        token = await read_locked_door_token(db, jti=credential.jti)
        if token is None or not live_session_token_row(
            token, authority=credential, jti=credential.jti, expires_at=credential.expires_at
        ):
            raise ReadRefused("access")
        try:
            await lock_policy_writes_shared_once(db, tenant_id=tenant_id)
            policy, base = await load_access_policy_and_revision(db, tenant_id=tenant_id)
        except (FenceUnavailable, AccessPolicyUnreadable):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE) from None
        if (
            base.rev != scope.policy_rev
            or not await spaces_on(db, tenant_id)
            or not await live.confirm_in(db, tenant_id, deadline=deadline)
            or loop.time() >= deadline
        ):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)

        # As in a private routine, sample the running fire after all locks and observation checks.
        sampled_at = loop.time()
        now = await database_clock(db)
        current_proof, expires_at, current = await room_proof(db, now)
        if proof != current_proof:
            raise ReadRefused("changed", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        member = next(
            (m for m in live.raw.members if m.id == current.created_by_user_id and not m.is_bot),
            None,
        )
        if member is None:
            raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        owner = build_subject(
            is_admin=certified_platform_admin(member, raw=live.raw),
            platform_user_id=member.id,
            role_ids=tuple(member.role_ids),
            verified_membership=True,
            membership_fresh=True,
        )
        if not authorize(
            policy, subject=owner, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
        ) or not routine_agent_decision(
            policy,
            owner=owner,
            agent=build_agent_ref(agent.name, agent.metadata, current.agent_name),
            routine=current,
            channel_id=thread_id or room_id,
        ):
            raise ReadRefused("access")
        if not operator_permits_door_read(
            settings.tool_safety, server=registration.name, tool=tool_name, arguments=arguments
        ):
            raise ReadRefused("access")
        deadline = min(
            deadline,
            sampled_at + (min(expires_at, credential.expires_at) - now).total_seconds(),
        )
        if loop.time() >= deadline:
            raise ReadRefused("expired", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
        document = room_read_document(scope)
        return RoutineReadDecision(
            tool_name, arguments_json, document, document_text(document).encode("utf-8"), deadline
        )
