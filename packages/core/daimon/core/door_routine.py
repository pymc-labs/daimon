"""Decide signed calls in a verified private Discord chat, or a room where nobody is there."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, cast
from uuid import UUID

from anthropic import AnthropicError, APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.authz import Action, Surface, authorize, build_agent_ref
from daimon.core.caller import SessionTurn
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_STEP_ARGUMENTS,
    REFUSE_STEP_AUTHOR,
    REFUSE_STEP_GUESTS,
    REFUSE_STEP_TOOL,
    REFUSE_STEP_WRITE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_UNVERIFIED_PRIVATE_CHAT,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    REFUSE_UNVERIFIED_STEP_PLACE,
    REFUSE_WRITE_NEEDS_PERSON,
    CallerProof,
    CallerRefused,
    RoutineEvidence,
    classify_caller,
    shared_dm_read_hint,
)
from daimon.core.config import Settings
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_arguments import edit_words, prepare_arguments, prepare_edit_arguments
from daimon.core.door_decision import ReadRefused, read_readiness
from daimon.core.door_execution import (
    LEASE_MARGIN,
    ExecutionRefused,
    Sessions,
)
from daimon.core.door_operation import private_read_operation
from daimon.core.door_private import (
    PrivateReadScope,
    confirm_private_scope,
    has_verified_company_email,
    live_private_conversation,
    live_turn_evidence,
    private_document_person,
    private_read_document,
    private_read_scope,
    private_scope_in,
    require_live_private_reader,
    require_private_reader,
)
from daimon.core.door_private_execution import PrivateExecutionPort, private_execution_port
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_room import (
    RoomReadScope,
    current_read_policy,
    room_read_document,
    room_read_scope,
    routine_thread_parent,
)
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_READS,
    PRIVATE_DRAFT,
    door_declaration,
    hosted_saved_agent_allowed,
    operator_permits_door_read,
    private_write_permitted,
    record_provider,
    relays_allow_receivers,
    run_may_read,
    saved_agent_matches,
    tool_fit,
    unsupported_hosted_run_personal_google,
)
from daimon.core.door_selection import personal_google as is_personal_google
from daimon.core.door_teams import CONNECTED_TEAMS
from daimon.core.features.snapshot import deployment_on
from daimon.core.fire.admit import routine_agent_decision
from daimon.core.fire.subject import RoutineFacts, routine_subject
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    SessionCredential,
    live_session_token_row,
)
from daimon.core.membership_subject import live_member_subject
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.place_decision import Operation
from daimon.core.private_job_words import SHARED_JOB_HINT
from daimon.core.provider_routine import routine_scope_thread
from daimon.core.provider_switch_rules import shared_job_hint
from daimon.core.routine_approval import proven_private_run, revision_now
from daimon.core.routine_hold import routine_hold
from daimon.core.routine_provider import live_turn_ends
from daimon.core.rule_views import routine_destination_channel
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.signed_evidence import certified_platform_admin
from daimon.core.stores.direct_messages import DirectMessageRow
from daimon.core.stores.domain import RoutineRow, TurnOriginRow
from daimon.core.stores.execution_grants import RoutineExecutionRead, read_routine_execution
from daimon.core.stores.file_grants import (
    Attempt,
    Conversation,
    begin_attempt,
    end_conversation,
    end_for_member,
)
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.mcp_tokens import read_locked_door_token
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import read_execution_origin
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.workflows.connected import data_server_name
from daimon.core.workflows.runs import StepChange
from daimon.core.workflows.step_data import (
    RunningStep,
    at_live_place,
    running_step,
    step_may_write,
)
from daimon_door import (
    Document,
    FileGrantWrite,
    GateOff,
    JsonValue,
    Read,
    document_text,
    may_run_under_sitting,
)
from mux.errors import ProviderError, ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    # This file is in strict Pyright's source set. Keep the alternate port's
    # client and saved-agent call valid without relying on excluded test files.
    class _OtherClient: ...

    class _OtherSavedAgent:
        name: str
        metadata: dict[str, str]

    async def typecheck_other_private_port_call(
        sessions: Sessions,
        settings: Settings,
        discord: DiscordAdmission,
        credential: SessionCredential,
        registration: DoorRegistration,
        port: PrivateExecutionPort,
        client: _OtherClient,
        saved: _OtherSavedAgent,
    ) -> PrivateReadDecision:
        return await decide_private_read(
            sessions,
            settings=settings,
            discord=discord,
            client=client,
            credential=credential,
            registration=registration,
            tool_name="read",
            arguments={},
            arguments_json=b"{}",
            ready_by=0.0,
            utc_now=lambda: datetime.now(UTC),
            saved=saved,
            port=port,
        )


EDIT_REFUSED: Final = {
    "none": "Nothing changed. You haven't allowed me to edit this file here yet.",
    "over": "Nothing changed. My permission to edit this file is over. Ask me again to go on.",
    "changed": "Nothing changed. This agent was changed, so please allow the file again.",
    "off": "Nothing changed. Changes from your own app are switched off. Ask in a Daimon chat.",
}


def signed_until(until: datetime, *, now: datetime | None = None) -> int:
    """When the permission ends, as this process may sign it. The database set that time by its
    own clock, which may run ahead, and the signer refuses more than 30 minutes from now."""
    return min(int(until.timestamp()), int((now or datetime.now(UTC)).timestamp()) + 1800)


@dataclass(frozen=True, slots=True)
class PrivateReadDecision:
    tool: str
    arguments_json: bytes
    document: Document
    document_bytes: bytes
    deadline: float
    confirm_release: Callable[[float], Awaitable[float]] | None = field(default=None, repr=False)
    signed_arguments: str | None = field(default=None, repr=False)
    edit: Attempt | None = field(default=None, repr=False)
    asked: tuple[Conversation, datetime] | None = field(default=None, repr=False)
    """Where and when a person asked about a file or their teams, to keep the answer by."""
    signing_at: datetime | None = None
    change: StepChange | None = None
    """A workflow step's change, which the relay saves before it sends it."""


def _room_routine_release_by(
    *,
    sampled_at: float,
    checked_at: datetime,
    expires_at: datetime,
    by: float,
    current: float,
    refusal: str = REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
) -> float:
    """Keep the authority's original expiry while awaited release checks run."""
    release_by = min(by, sampled_at + (expires_at - checked_at).total_seconds())
    if current >= release_by:
        raise ReadRefused("expired", refusal)
    return release_by


async def gather_routine_evidence(
    session: AsyncSession,
    *,
    settings: Settings,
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
    unedited: bool | None = False
    if routine.enabled and active and execution is not None:
        revision = execution.revision
        unedited = None if revision is None else revision == await revision_now(session, routine)
    return RoutineEvidence(
        routine=routine,
        execution=routine_execution,
        platform=platform,
        owner=owner.account_id if owner and owner.foreign_home_id is None else None,
        run_account=account_id,
        origin=origin,
        execution_active=active,
        unedited=unedited,
        thread_parent=thread_parent,
        held=credential.hold.channel_id if credential.hold else None,
        private_run=await proven_private_run(session, settings, credential),
    )


async def dm_routine(
    db: AsyncSession, credential: SessionCredential, claim: tuple[UUID, UUID]
) -> RoutineRow:
    routine = await get_routine(db, claim[0], tenant_id=credential.tenant_id)
    if routine is None or routine.destination_kind != "dm" or credential.hold is not None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    return routine


async def prove_dm_routine(
    db: AsyncSession,
    *,
    settings: Settings,
    credential: SessionCredential,
    claim: tuple[UUID, UUID],
    routine: RoutineRow,
    origin: TurnOriginRow,
    tool_name: str,
    now: datetime,
) -> tuple[CallerProof, datetime]:
    if (
        credential.provider != MANAGED_AGENTS.provider
        and derive_agent_uuid(tenant_id=credential.tenant_id, ma_agent_id=routine.agent_id)
        != credential.agent_id
    ):
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    execution = await read_routine_execution(db, credential.tenant_id, *claim)
    evidence = await gather_routine_evidence(
        db,
        settings=settings,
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


async def live_private_proof(
    db: AsyncSession,
    *,
    credential: SessionCredential,
    origin: TurnOriginRow,
    guild_id: str,
    tool_name: str,
    now: datetime,
    personal_file: bool,
) -> tuple[CallerProof, DirectMessageRow]:
    conversation = await live_private_conversation(
        db, origin=origin, guild_id=guild_id, asker=credential.asker_user_id
    )
    if conversation is None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_PRIVATE_CHAT)
    evidence = await live_turn_evidence(
        db, credential=credential, turn=SessionTurn(origin, granted=True)
    )
    proof = classify_caller(evidence, tool_name=tool_name, now=now, personal_file=personal_file)
    if isinstance(proof, CallerRefused):
        raise ReadRefused("access", proof.message)
    if proof.caller_kind != "live" or proof.place != "private" or not proof.own:
        raise ReadRefused("access", REFUSE_UNVERIFIED_PRIVATE_CHAT)
    return proof, conversation


async def decide_private_read(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: object,
    credential: SessionCredential,
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    arguments_json: bytes,
    ready_by: float,
    utc_now: Callable[[], datetime],
    saved: object | None = None,
    port: PrivateExecutionPort | None = None,
) -> PrivateReadDecision:
    """Check a live or routine read with the private session's committed execution."""
    tenant_id = credential.tenant_id
    claim = credential.routine_execution
    declaration = door_declaration(settings, registration)
    if declaration is None or declaration.channel_scoped is not False:
        raise ReadRefused("access")
    kind = dict(declaration.door.tools).get(tool_name)
    draft = tool_name == PRIVATE_DRAFT
    edits = may_run_under_sitting(kind)
    file_tool = edits or declaration.door.from_apps.get(tool_name) in ("file", "facts")
    personal_google = edits or is_personal_google(declaration.door, tool_name)
    if unsupported_hosted_run_personal_google(
        declaration.door,
        tool_name,
        hosted_dm_run=(
            credential.provider != MANAGED_AGENTS.provider
            and claim is not None
            and credential.session_kind == "private"
            and deployment_on(settings, "provider_dm_signing", "discord")
        ),
    ):
        raise ReadRefused("access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)
    unverified = (
        REFUSE_UNVERIFIED_PRIVATE_CHAT if claim is None else REFUSE_UNVERIFIED_ROUTINE_DESTINATION
    )
    if (
        credential.unattended
        and personal_google
        and not (
            claim is not None
            and credential.session_kind == "private"
            and run_may_read(declaration.door, tool_name)
        )
    ):
        raise ReadRefused("access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)
    if credential.workflow_execution is not None or (
        credential.unattended and credential.session_kind == "room"
    ):
        return await _decide_unattended_room(
            sessions,
            settings=settings,
            discord=discord,
            client=client,
            credential=credential,
            registration=registration,
            tool_name=tool_name,
            arguments=arguments,
            arguments_json=arguments_json,
            ready_by=ready_by,
            saved=saved,
        )
    if kind is None or declaration.door.from_apps.get(tool_name) == "facts":
        raise ReadRefused("access")
    if (draft and kind != "write") or (not draft and not edits and kind != "read"):
        raise ReadRefused("access", REFUSE_WRITE_NEEDS_PERSON)
    if (draft or edits) and not private_write_permitted(
        settings.tool_safety, server=registration.name, tool=tool_name
    ):
        raise ReadRefused("access", REFUSE_WRITE_NEEDS_PERSON)
    assert declaration.workspaces is not None
    (workspace,) = declaration.workspaces
    platform, _, guild_id = workspace.partition(":")
    if platform != "discord":
        raise ReadRefused("access")
    execution_port = port if port is not None else private_execution_port(credential, settings)

    async with read_only_snapshot(sessions) as db:
        if (
            claim is not None
            and personal_google
            and not await proven_private_run(db, settings, credential)
        ):
            if (
                tool_name in PERSONAL_GOOGLE_READS
                and credential.hold is None
                and shared_job_hint(credential.provider, settings, rooms=False) is not None
            ):
                shared = await get_routine(db, claim[0], tenant_id=credential.tenant_id)
                if shared is not None and shared_dm_read_hint(shared, tool_name, held=False):
                    try:
                        shared_origin = (
                            await execution_port.identify(db, credential=credential)
                        ).origin
                        await prove_dm_routine(
                            db,
                            settings=settings,
                            credential=credential,
                            claim=claim,
                            routine=shared,
                            origin=shared_origin,
                            tool_name=tool_name,
                            now=await database_clock(db),
                        )
                    except ReadRefused as refused:
                        if refused.message == SHARED_JOB_HINT:
                            raise
                    except ExecutionRefused:
                        pass
            raise ReadRefused("access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)
        routine = await dm_routine(db, credential, claim) if claim is not None else None
        try:
            identified = await execution_port.identify(db, credential=credential)
        except ExecutionRefused as refusal:
            if refusal.reason not in ("changed", "expired", "invocation"):
                raise
            if claim is None and personal_google:
                bound = await read_execution_origin(
                    db,
                    tenant_id=tenant_id,
                    account_id=credential.account_id,
                    grant=credential.grant,
                    lock="none",
                )
                if not isinstance(bound, str) and (
                    bound.helper_of is not None or bound.human_invocation is not True
                ):
                    raise ReadRefused("access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE) from None
            raise ReadRefused(refusal.reason, unverified) from None
        now = await database_clock(db)
        origin = identified.origin
        if claim is None:
            proof, _ = await live_private_proof(
                db,
                credential=credential,
                origin=origin,
                guild_id=guild_id,
                tool_name=tool_name,
                now=now,
                personal_file=file_tool,
            )
        else:
            assert routine is not None
            proof, _ = await prove_dm_routine(
                db,
                settings=settings,
                credential=credential,
                claim=claim,
                routine=routine,
                origin=origin,
                tool_name=tool_name,
                now=now,
            )
        execution = await execution_port.prepare(
            db,
            identified=identified,
            settings=settings,
            credential=credential,
            registration=registration,
            edits=edits,
        )

    records = await execution_port.records(
        client,
        saved=saved,
        settings=settings,
        credential=credential,
        registration=registration,
        declaration=declaration,
        tool_name=tool_name,
        draft=draft,
        edits=edits,
        private=claim is None,
        own_run=proof.call_place.private_run,
        execution=execution,
    )

    write_operation = (
        Operation(execution.agent_id, registration.name, registration.local_url, tool_name)
        if draft or edits
        else None
    )
    here = Conversation(
        tenant_id,
        credential.account_id,
        credential.asker_user_id or "",
        origin.thread_id,
        credential.agent_id,
        registration.name,
        "chat",
    )

    async def end_edit_access(*, left_workspace: bool = False) -> None:
        async with sessions.begin() as db:
            if left_workspace:
                await end_for_member(
                    db, tenant_id=tenant_id, platform_user_id=here.platform_user_id
                )
            else:
                await end_conversation(db, here, "access_lost")

    scope = await private_read_scope(
        sessions,
        discord=discord,
        proof=proof,
        guild_id=guild_id,
        server=registration.name,
        ready_by=ready_by,
        check_draft_rules=draft or edits,
    )
    if isinstance(scope, CallerRefused):
        if edits and scope.code in ("no_eligible_space", "not_a_member"):
            await end_edit_access(left_workspace=scope.code == "not_a_member")
        raise ReadRefused("access", scope.message)

    if personal_google and not has_verified_company_email(scope.person):
        if edits:
            await end_edit_access()
        raise ReadRefused("access", REFUSE_UNVERIFIED_COMPANY_EMAIL)

    try:
        exact = prepare_arguments(registration.name, tool_name, arguments_json) if draft else None
        edit = (
            prepare_edit_arguments(registration.name, tool_name, arguments_json) if edits else None
        )
    except ValueError as wrong:
        raise ReadRefused("invalid", edit_words(wrong) if edits else None) from None

    recorded: list[Attempt] = []
    asked: list[datetime] = []

    async def confirm(by: float) -> float:
        async with sessions.begin() as db:
            decision = await confirm_in(db, by)
        if isinstance(decision, ReadRefused):
            await end_edit_access()
            raise decision
        return decision

    async def confirm_in(db: AsyncSession, by: float) -> float | ReadRefused:
        try:
            lease = await execution_port.lock(db, execution=execution)
        except ExecutionRefused as refusal:
            if claim is None and refusal.reason in ("changed", "expired", "invocation"):
                raise ReadRefused(refusal.reason, unverified) from None
            raise
        token_deadline = await execution_port.token_deadline(
            db, settings=settings, execution=execution
        )
        if token_deadline is None:
            raise ReadRefused("access")
        deadline = min(by, scope.live.ready_by, token_deadline)
        policy = await confirm_private_scope(db, scope=scope, deadline=deadline)
        if policy is None:
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
        # Read changing execution facts after taking locks and confirming the observation.
        loop = asyncio.get_running_loop()
        sampled_at = loop.time()
        now = await database_clock(db)
        try:
            current = await execution_port.stamp(db, execution=execution, locked_lease=lease)
        except ExecutionRefused as refusal:
            if claim is None and refusal.reason in ("changed", "expired", "invocation"):
                raise ReadRefused(refusal.reason, unverified) from None
            raise
        expires_at = min(current.expires_at, lease.expires_at - LEASE_MARGIN)
        if claim is None:
            current_proof, conversation = await live_private_proof(
                db,
                credential=credential,
                origin=current,
                guild_id=guild_id,
                tool_name=tool_name,
                now=now,
                personal_file=file_tool,
            )
            person = await private_document_person(
                db,
                tenant_id=tenant_id,
                account_id=credential.account_id,
                asker_user_id=conversation.external_user_id,
                guild_id=guild_id,
            )
            if person != scope.person:
                message = REFUSE_UNVERIFIED_COMPANY_EMAIL if personal_google else unverified
                raise ReadRefused("changed", message)
            agent_name = current.responder_name
        else:
            conversation = None
            current_routine = await dm_routine(db, credential, claim)
            current_proof, routine_expires_at = await prove_dm_routine(
                db,
                settings=settings,
                credential=credential,
                claim=claim,
                routine=current_routine,
                origin=current,
                tool_name=tool_name,
                now=now,
            )
            expires_at = min(expires_at, routine_expires_at)
            if current_proof.call_place.private_run:
                owner = await private_document_person(
                    db,
                    tenant_id=tenant_id,
                    account_id=credential.account_id,
                    asker_user_id=current_routine.created_by_user_id or "",
                    guild_id=guild_id,
                )
                if owner != scope.person:
                    message = REFUSE_UNVERIFIED_COMPANY_EMAIL if personal_google else unverified
                    raise ReadRefused("changed", message)
            agent_name = current_routine.agent_name
        if proof != current_proof or (
            claim is None
            and (current.responder_name, current.responder_ma_agent_id)
            != (origin.responder_name, origin.responder_ma_agent_id)
        ):
            raise ReadRefused("changed", unverified)
        deadline = min(deadline, sampled_at + (expires_at - now).total_seconds())
        if loop.time() >= deadline:
            raise ReadRefused("expired", unverified)
        agent = build_agent_ref(records.agent.name, records.agent.metadata, agent_name)
        try:
            if conversation is not None:
                await require_live_private_reader(
                    db,
                    settings,
                    policy,
                    scope=scope,
                    origin=current,
                    agent=agent,
                    conversation=conversation,
                )
            else:
                require_private_reader(
                    policy, scope=scope, origin=current, agent=agent, cold_dm=True
                )
        except AdmissionDenied:
            if edit is not None:
                return ReadRefused("access")
            raise
        except ReadRefused as refusal:
            if edit is not None:
                return refusal
            raise
        if not execution_port.memory_permitted(
            execution=execution, records=records, current=current
        ):
            raise ReadRefused("access", REFUSE_NO_ELIGIBLE_SPACE)
        if write_operation is not None:
            assert scope.calculation is not None
            restrictions = await scope.calculation.restrictions_in(db, write_operation)
            if not private_write_permitted(
                settings.tool_safety,
                server=registration.name,
                tool=tool_name,
                restrictions=restrictions,
            ):
                refusal = ReadRefused("access", REFUSE_WRITE_NEEDS_PERSON)
                if edit is not None:
                    return refusal
                raise refusal
        elif not operator_permits_door_read(
            settings.tool_safety,
            server=registration.name,
            tool=tool_name,
            arguments=arguments,
        ):
            raise ReadRefused("access")
        if edit is not None:
            begun = await begin_attempt(db, here, tool=tool_name, file=edit.file)
            if isinstance(begun, str):
                raise ReadRefused("access", EDIT_REFUSED[begun])
            recorded.append(begun)
        # Kept for what the person asks for next. Nobody goes on from a run.
        keep_answer = claim is None and (tool_name == CONNECTED_TEAMS or file_tool)
        if keep_answer and not asked:
            asked.append(now)
        return deadline

    deadline = await confirm(ready_by)

    async def confirm_release(by: float) -> float:
        release_by = min(deadline, by)
        async with read_readiness(release_by):
            return await confirm(release_by)

    attempt = recorded[0] if recorded else None
    signing_at = None
    if attempt is not None and edit is not None:
        signing_at = utc_now()
        operation = FileGrantWrite(
            str(attempt.grant_id), edit.op, edit.file, signed_until(attempt.until, now=signing_at)
        )
    else:
        operation = (
            GateOff("rule", exact.op)
            if exact
            else private_read_operation(proof, tool_name, routine_claim=claim is not None)
        )
    document = private_read_document(scope, operation)
    checked_again = (claim is None and not draft and not edits) or proof.call_place.private_run
    return PrivateReadDecision(
        tool_name,
        arguments_json,
        document,
        document_text(document).encode("utf-8"),
        deadline,
        confirm_release=confirm_release if checked_again else None,
        signed_arguments=edit.ordered if edit else exact.ordered if exact else None,
        edit=attempt,
        asked=(here, asked[0]) if asked else None,
        signing_at=signing_at,
    )


async def _room_routine(
    db: AsyncSession, credential: SessionCredential, claim: tuple[UUID, UUID]
) -> tuple[RoutineRow, datetime]:
    """The routine, and when the fire's own turn on another provider ends. On Claude only the
    fire's grant ends it."""
    routine = await get_routine(db, claim[0], tenant_id=credential.tenant_id)
    if (
        routine is None
        or routine.destination_kind not in ("channel", "thread")
        or derive_agent_uuid(tenant_id=routine.tenant_id, ma_agent_id=routine.agent_id)
        != credential.agent_id
    ):
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    if credential.provider == MANAGED_AGENTS.provider:
        return routine, datetime.max.replace(tzinfo=UTC)
    ends_at = await live_turn_ends(
        db, credential, routine_subject(routine), scope_id=routine_scope_thread(routine.id)
    )
    if ends_at is None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_ROUTINE_DESTINATION)
    return routine, ends_at


async def _room_step(
    db: AsyncSession, settings: Settings, credential: SessionCredential
) -> RunningStep:
    step = await running_step(db, settings, credential)
    if step is None:
        raise ReadRefused("access", REFUSE_UNVERIFIED_STEP_PLACE)
    return step


async def _decide_unattended_room(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: object,
    credential: SessionCredential,
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    arguments_json: bytes,
    ready_by: float,
    saved: object | None,
) -> PrivateReadDecision:
    """A routine's read in the room it reports to, or a workflow step's read or approved write
    in the room it works in, or in the private place of the person it runs as if it works
    nowhere: one set of checks for all, and only an agent step may write. A step's call
    comes only through the server's connection, as does a routine's off Claude. The relay read
    the agent's record, `saved`, for a turn off Claude and for an Action, which has no session
    to read it from."""
    claim = credential.routine_execution
    unverified = (
        REFUSE_UNVERIFIED_STEP_PLACE if claim is None else REFUSE_UNVERIFIED_ROUTINE_DESTINATION
    )
    hosted = credential.provider != MANAGED_AGENTS.provider
    if credential.hold is not None or ((claim is None or hosted) and not credential.connection):
        raise ReadRefused("access", unverified)
    tenant_id = credential.tenant_id
    routine: RoutineRow | None = None
    step: RunningStep | None = None
    async with read_only_snapshot(sessions) as db:
        if claim is not None:
            routine, _ = await _room_routine(db, credential, claim)
        else:
            step = await _room_step(db, settings, credential)
    declaration = door_declaration(settings, registration)
    if (
        declaration is None
        or declaration.channel_scoped is not False
        or not declaration.workspaces
        or len(declaration.workspaces) != 1
    ):
        raise ReadRefused("access")
    # A test run's change is refused below, in its own words.
    where = "run" if step is None or credential.action_step else "step"
    if tool_fit(declaration.door, tool_name, where) != "runs":
        raise ReadRefused("access", None if step is None else REFUSE_STEP_TOOL)
    write = dict(declaration.door.tools).get(tool_name) != "read"
    (workspace,) = declaration.workspaces
    platform, _, guild_id = workspace.partition(":")
    if platform != "discord" or not guild_id:
        raise ReadRefused("access")
    try:
        exact = prepare_arguments(registration.name, tool_name, arguments_json) if write else None
    except ValueError:
        raise ReadRefused("invalid", REFUSE_STEP_ARGUMENTS) from None
    scope_of = resource_scope(
        tenant_id=str(tenant_id),
        account_id=str(credential.account_id),
        authorization_id="unattended-room",
    )
    recorded = hosted or credential.action_step
    if recorded and saved is None:
        raise ReadRefused("access", unverified)
    try:
        if recorded:
            assert saved is not None
            agent = cast(BetaManagedAgentsAgent, saved)
            agent_id = agent.id
        else:
            managed_client = cast(AsyncAnthropic, client)
            require_anthropic(managed_client)
            provider = managed_client.with_options(max_retries=0)
            if routine is not None:
                agent_id = routine.agent_id
            else:
                assert step is not None and step.session_id is not None
                session = await retrieve_session_record(provider, step.session_id, scope=scope_of)
                agent_id = session.agent.id
            agent = await retrieve_agent(provider, agent_id, scope=scope_of, records=None)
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
    # An Action has no turn: the record says who runs its agent. A self-hosted one is refused.
    provider_name = record_provider(agent) if credential.action_step else credential.provider
    allowed = (
        hosted_saved_agent_allowed(
            settings,
            agent,
            tenant_id=tenant_id,
            credential_agent_id=credential.agent_id,
            record_agent_id=agent_id,
            record_agent_name=agent.name,
            provider=provider_name,
        )
        if provider_name != MANAGED_AGENTS.provider
        else derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id) == credential.agent_id
        and saved_agent_matches(
            agent,
            tenant_id=tenant_id,
            ma_agent_id=agent_id,
            agent_name=agent.name,
        )
        and relays_allow_receivers(settings, (server.url for server in agent.mcp_servers))
    )
    if not allowed:
        raise ReadRefused("access")
    # The step names the server as its agent does.
    server = registration.name
    if step is not None:
        named = await data_server_name(sessions, step.work.run, agent_id, server)
        if named is None or not step.lists(named, tool_name, arguments):
            raise ReadRefused("access", REFUSE_STEP_TOOL)
        server = named

    private = step is not None and step.subject.destination_id is None

    async def observe(facts: RoutineFacts) -> tuple[LiveGuild, str | None, str | None]:
        if private:
            found = await discord.read(tenant_id=tenant_id, guild_id=guild_id, ready_by=ready_by)
            if isinstance(found, str):
                raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
            return found, None, None
        room_id = routine_destination_channel(facts)
        thread_id = facts.destination_id if facts.destination_kind == "thread" else None
        if room_id is None:
            raise ReadRefused("access", unverified)
        live = await discord.read_for_room(
            tenant_id=tenant_id,
            guild_id=guild_id,
            parent_id=room_id,
            thread_id=thread_id,
            ready_by=ready_by,
        )
        if isinstance(live, str):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
        return live, room_id, thread_id

    if step is None:
        assert routine is not None
        live, room_id, thread_id = await observe(routine)
    else:
        live, room_id, thread_id = await observe(step.subject)
        placed = at_live_place(step.subject, live)
        if placed != step.subject:
            live, room_id, thread_id = await observe(placed)
        if credential.action_step:
            # An agent step's credential carries its place's hold and stops above. An Action's
            # carries none, so its hold is read here.
            async with sessions() as db:
                hold = await routine_hold(
                    db, placed, platform=platform, owner_user_id=placed.created_by_user_id
                )
            if hold is not None:
                raise ReadRefused("access", unverified)
    operation = Operation(agent_id, registration.name, registration.local_url, tool=tool_name)

    def require_owner(
        policy: TenantAccessPolicy, current: RoutineFacts, observed: LiveGuild
    ) -> None:
        owner = live_member_subject(observed.snapshot.members, current.created_by_user_id)
        member = next((m for m in observed.raw.members if m.id == current.created_by_user_id), None)
        if owner is None or member is None:
            raise ReadRefused("access", unverified)
        owner = replace(owner, is_admin=certified_platform_admin(member, raw=observed.raw))
        if not authorize(
            policy, subject=owner, action=Action.ACT_FOR_CREATOR, surface=Surface.ROUTINE
        ) or not routine_agent_decision(
            policy,
            owner=owner,
            agent=build_agent_ref(agent.name, agent.metadata, current.agent_name or agent.name),
            routine=current,
            # A step with no place runs at its workflow's home, as its fire was admitted.
            channel_id=thread_id or room_id or (step and step.subject.home_channel_id),
        ):
            raise ReadRefused("access")

    async def room_proof(
        db: AsyncSession, now: datetime, observed: LiveGuild
    ) -> tuple[CallerProof, datetime, RoutineFacts]:
        if claim is not None:
            assert routine is not None
            current, ends_at = await _room_routine(db, credential, claim)
            if current.agent_name != routine.agent_name:
                raise ReadRefused("changed", unverified)
            execution = await read_routine_execution(db, tenant_id, *claim)
            evidence = await gather_routine_evidence(
                db,
                settings=settings,
                credential=credential,
                routine_execution=claim,
                routine=current,
                platform=platform,
                origin=None,
                thread_parent=routine_thread_parent(current, observed),
                execution=execution,
                now=now,
            )
            facts = current
            expires_at = min(execution.expires_at, ends_at) if execution is not None else now
        else:
            assert step is not None and credential.workflow_execution is not None
            running = await _room_step(db, settings, credential)
            if running.identity != step.identity:
                raise ReadRefused("changed", unverified)
            facts, expires_at = at_live_place(running.subject, observed), running.expires_at
            owner = await find_platform_principal(
                db,
                tenant_id=tenant_id,
                platform=platform,
                external_id=facts.created_by_user_id or "",
            )
            evidence = RoutineEvidence(
                routine=facts,
                execution=credential.workflow_execution,
                platform=platform,
                owner=owner.account_id if owner and owner.foreign_home_id is None else None,
                run_account=credential.account_id,
                origin=None,
                execution_active=expires_at > now,
                # The run's version is still the published one (`bound_step`).
                unedited=True,
                thread_parent=routine_thread_parent(facts, observed),
                held=None,
                run_id=credential.workflow_execution.run_id,
            )
        proof = classify_caller(evidence, tool_name=tool_name, now=now)
        if isinstance(proof, CallerRefused):
            raise ReadRefused("access", proof.message)
        return proof, expires_at, facts

    test_run = step is not None and step.test

    async def scope_for(
        db: AsyncSession, proof: CallerProof, observed: LiveGuild
    ) -> RoomReadScope | PrivateReadScope:
        if room_id is None:
            scope = await private_scope_in(db, live=observed, proof=proof, server=registration.name)
        else:
            scope = await room_read_scope(
                db,
                proof=proof,
                room_id=room_id,
                thread_id=thread_id,
                operation=operation,
                live=observed,
                test_run=test_run,
            )
        if isinstance(scope, CallerRefused):
            lost = scope.message == REFUSE_DISCORD_ACCESS_UNAVAILABLE
            raise ReadRefused("unavailable" if lost else "access", scope.message)
        return scope

    async def proved_scope(
        db: AsyncSession, now: datetime, observed: LiveGuild
    ) -> tuple[CallerProof, RoomReadScope | PrivateReadScope]:
        proof, _, _ = await room_proof(db, now, observed)
        scope = await scope_for(db, proof, observed)
        if step is not None and step.author != credential.account_id:
            if isinstance(scope, PrivateReadScope):
                raise ReadRefused("access", REFUSE_STEP_AUTHOR)
            # A step's author reads its output, so they must be allowed what it reads.
            place = replace(proof.call_place, asker_user_id=step.author_id)
            try:
                theirs = await scope_for(db, replace(proof, call_place=place), observed)
            except ReadRefused as refusal:
                if refusal.reason == "unavailable":
                    raise
                raise ReadRefused("access", REFUSE_STEP_AUTHOR) from None
            if isinstance(theirs, PrivateReadScope) or theirs.space != scope.space:
                raise ReadRefused("access", REFUSE_STEP_AUTHOR)
        return proof, scope

    async with read_only_snapshot(sessions) as db:
        now = await database_clock(db)
        proof, scope = await proved_scope(db, now, live)
    if exact is not None:
        assert step is not None
        if isinstance(scope, RoomReadScope) and not scope.all_readers_internal:
            raise ReadRefused("access", REFUSE_STEP_GUESTS)
        if not await step_may_write(
            sessions,
            settings,
            step,
            server=server,
            tool=tool_name,
            arguments=exact.ordered,
            now=now,
        ):
            raise ReadRefused("access", REFUSE_STEP_WRITE)

    def scope_deadline(found: RoomReadScope | PrivateReadScope) -> float:
        return found.deadline if isinstance(found, RoomReadScope) else found.live.ready_by

    gate = GateOff("routine", exact.op) if exact is not None else Read()

    def described(found: RoomReadScope | PrivateReadScope) -> Document:
        if isinstance(found, RoomReadScope):
            return room_read_document(found, gate)
        return private_read_document(found, gate, test_run=test_run)

    deadline = min(ready_by, scope_deadline(scope), live.ready_by)
    loop = asyncio.get_running_loop()
    async with sessions.begin() as db:
        token = await read_locked_door_token(db, jti=credential.jti)
        if token is None or not live_session_token_row(
            token, authority=credential, jti=credential.jti, expires_at=credential.expires_at
        ):
            raise ReadRefused("access")
        policy = await current_read_policy(db, tenant_id=tenant_id, revision=scope.policy_rev)
        if (
            policy is None
            or not await live.confirm_in(db, tenant_id, deadline=deadline)
            or loop.time() >= deadline
        ):
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)

        # As in a private routine, sample the running fire after all locks and observation checks.
        sampled_at = loop.time()
        now = await database_clock(db)
        current_proof, expires_at, current = await room_proof(db, now, live)
        if proof != current_proof:
            raise ReadRefused("changed", unverified)
        require_owner(policy, current, live)
        if exact is None and not operator_permits_door_read(
            settings.tool_safety, server=registration.name, tool=tool_name, arguments=arguments
        ):
            raise ReadRefused("access")
        deadline = min(
            deadline,
            sampled_at + (min(expires_at, credential.expires_at) - now).total_seconds(),
        )
        if loop.time() >= deadline:
            raise ReadRefused("expired", unverified)
        document = described(scope)

        async def confirm_release(by: float) -> float:
            release_by = by
            fresh_live = (
                await discord.read(tenant_id=tenant_id, guild_id=guild_id, ready_by=release_by)
                if room_id is None
                else await discord.read_for_room(
                    tenant_id=tenant_id,
                    guild_id=guild_id,
                    parent_id=room_id,
                    thread_id=thread_id,
                    ready_by=release_by,
                )
            )
            if isinstance(fresh_live, str):
                raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
            # Room evidence requires a read-only snapshot. The locked transaction below
            # repeats its proof and confirms that this observation is still current.
            async with read_only_snapshot(sessions) as scope_db:
                scoped_proof, current_scope = await proved_scope(
                    scope_db, await database_clock(scope_db), fresh_live
                )
            if proof != scoped_proof:
                raise ReadRefused("changed", unverified)
            if described(current_scope) != document:
                raise ReadRefused("changed", unverified)
            async with sessions.begin() as release_db:
                token = await read_locked_door_token(release_db, jti=credential.jti)
                if token is None or not live_session_token_row(
                    token,
                    authority=credential,
                    jti=credential.jti,
                    expires_at=credential.expires_at,
                ):
                    raise ReadRefused("access")
                sampled_at = loop.time()
                now = await database_clock(release_db)
                current_proof, expires_at, current = await room_proof(release_db, now, fresh_live)
                if proof != current_proof:
                    raise ReadRefused("changed", unverified)
                policy = await current_read_policy(
                    release_db, tenant_id=tenant_id, revision=scope.policy_rev
                )
                if policy is None or not await fresh_live.confirm_in(
                    release_db, tenant_id, deadline=release_by
                ):
                    raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
                require_owner(policy, current, fresh_live)
                release_by = _room_routine_release_by(
                    sampled_at=sampled_at,
                    checked_at=now,
                    expires_at=min(expires_at, credential.expires_at),
                    by=min(release_by, scope_deadline(current_scope)),
                    current=loop.time(),
                    refusal=unverified,
                )
                return release_by

        return PrivateReadDecision(
            tool_name,
            arguments_json,
            document,
            document_text(document).encode("utf-8"),
            deadline,
            confirm_release=confirm_release,
            signed_arguments=exact.ordered if exact is not None else None,
            change=step.change(f"{registration.name}/{tool_name}", exact.match_hash)
            if step is not None and exact is not None
            else None,
        )
