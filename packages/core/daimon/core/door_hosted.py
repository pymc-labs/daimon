"""Signed company reads for a live OpenAI or Gemini turn."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar
from uuid import UUID

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.authz import AgentRef, build_agent_ref
from daimon.core.caller import SessionTurn
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_UNVERIFIED_PRIVATE_CHAT,
    CallerProof,
    CallerRefused,
    classify_caller,
)
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_comparison import require_room_reader, room_is_narrow
from daimon.core.door_decision import (
    ReadRefused,
    freeze_read_arguments,
    read_decision_io,
    read_readiness,
)
from daimon.core.door_execution import (
    HostedReadPin,
    Sessions,
    identify_hosted_read,
    lock_hosted_read,
)
from daimon.core.door_private import (
    PrivateReadScope,
    confirm_private_scope,
    has_verified_company_email,
    live_private_conversation,
    live_turn_evidence,
    private_document_person,
    private_read_document,
    private_read_scope,
    require_live_private_reader,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_room import (
    RoomReadScope,
    current_read_policy,
    room_read_document,
    room_read_scope,
)
from daimon.core.door_routine import PrivateReadDecision
from daimon.core.door_selection import (
    declared_door_choice,
    door_conflicts,
    door_connections,
    eligible_agent_doors,
    operator_permits_door_read,
    personal_google,
    saved_agent_matches,
)
from daimon.core.permissions import limiting_ids_at
from daimon.core.place_decision import Operation
from daimon.core.signed_evidence import EvidenceRefused, confirm_signed_evidence
from daimon.core.stores import mux_state
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon_door import document_text
from mux.drivers.gemini import native_server_name
from mux.profiles.gemini import INLINE_REUSE
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class HostedCredential:
    """Verified provider-turn identity with a bound origin and no shared, held or sealed grant."""

    tenant_id: UUID
    account_id: UUID
    agent_id: UUID
    grant: str
    jti: UUID
    expires_at: datetime
    asker_user_id: str
    hold: ClassVar[None] = None
    connection: bool = False
    """As `SessionCredential.connection`."""


async def _classify(
    db: AsyncSession,
    pin: HostedReadPin,
    credential: HostedCredential,
    tool: str,
    *,
    personal_file: bool = False,
) -> CallerProof:
    evidence = await live_turn_evidence(
        db,
        turn=SessionTurn(pin.origin, granted=True),
        credential=credential,
    )
    proof = classify_caller(
        evidence,
        tool_name=tool,
        now=await mux_state.database_clock(db),
        personal_file=personal_file,
    )
    if isinstance(proof, CallerRefused):
        raise ReadRefused("access", proof.message)
    return proof


async def _offered_reads(
    db: AsyncSession,
    settings: Settings,
    declaration: DoorServer,
    registration: DoorRegistration,
    pin: HostedReadPin,
    saved: BetaManagedAgentsAgent,
    credential: HostedCredential,
) -> tuple[tuple[str, ...], str | None]:
    origin = pin.origin
    if settings.mcp.public_url is None:
        return (), "public_url_missing"
    if not saved_agent_matches(
        saved,
        tenant_id=origin.tenant_id,
        ma_agent_id=origin.responder_ma_agent_id,
        agent_name=origin.responder_name,
        provider=pin.binding.provider,
    ):
        return (), "saved_agent_mismatch"
    if (registration, declaration) not in eligible_agent_doors(
        settings, saved, provider=pin.binding.provider, any_agent=credential.connection
    ):
        return (), "receiver_not_offered"
    connections = await door_connections(
        db, tenant_id=origin.tenant_id, agent_id=credential.agent_id, account_id=origin.account_id
    )
    if door_conflicts(
        registration,
        saved=saved,
        servers=(),
        tools=(),
        connections=connections,
        other_receiver_urls=(registration.for_session(str(settings.mcp.public_url)).local_url,),
        normalize_name=native_server_name if pin.binding.provider == INLINE_REUSE.provider else str,
    ):
        return (), "receiver_conflict"
    reads = declared_door_choice(registration, declaration, private=True, hosted=True).reads
    return reads, None if reads else "no_declared_reads"


async def listed_hosted_reads(
    sessions: Sessions,
    *,
    settings: Settings,
    declaration: DoorServer,
    registration: DoorRegistration,
    credential: HostedCredential,
    saved: BetaManagedAgentsAgent,
) -> tuple[tuple[str, ...], str | None]:
    async with read_only_snapshot(sessions) as db:
        pin = await identify_hosted_read(db, credential=credential)
        await _classify(db, pin, credential, "")
        reads, refusal = await _offered_reads(
            db, settings, declaration, registration, pin, saved, credential
        )
    if refusal is not None:
        return (), refusal
    private = pin.lease.slot.thread.thread_id.startswith("dm:")
    eligible = tuple(
        name for name in reads if private or not personal_google(declaration.door, name)
    )
    if not eligible:
        return (), "private_reads_only"
    permitted = tuple(
        name
        for name in eligible
        if operator_permits_door_read(
            settings.tool_safety, server=declaration.name, tool=name, arguments=None
        )
    )
    return permitted, None if permitted else "read_policy_denied"


async def decide_hosted_read(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    credential: HostedCredential,
    registration: DoorRegistration,
    declaration: DoorServer,
    saved: BetaManagedAgentsAgent,
    ready_by: float | None = None,
    tool_name: str,
    arguments: dict[str, JsonValue],
) -> PrivateReadDecision:
    """Resolve the live audience, then confirm it before dispatch and after buffering."""
    loop = asyncio.get_running_loop()
    ready_by = min(ready_by or float("inf"), loop.time() + FACTS_WAIT_S)
    async with read_readiness(ready_by):
        if not declaration.workspaces or len(declaration.workspaces) != 1:
            raise ReadRefused("access")
        (workspace,) = declaration.workspaces
        platform, _, guild_id = workspace.partition(":")
        if platform != "discord":
            raise ReadRefused("access")
        arguments_json, frozen = freeze_read_arguments(arguments)
        if not operator_permits_door_read(
            settings.tool_safety, server=registration.name, tool=tool_name, arguments=frozen
        ):
            raise ReadRefused("access")

        personal_file = declaration.door.from_apps.get(tool_name) == "file"
        async with read_decision_io(), read_only_snapshot(sessions) as db:
            pin = await identify_hosted_read(db, credential=credential)
            offered, _ = await _offered_reads(
                db, settings, declaration, registration, pin, saved, credential
            )
            if tool_name not in offered:
                raise ReadRefused("access")
            proof = await _classify(db, pin, credential, tool_name, personal_file=personal_file)

        origin = pin.origin
        personal = personal_google(declaration.door, tool_name)
        agent = build_agent_ref(saved.name, saved.metadata, origin.responder_name)
        async with read_decision_io():
            scope: PrivateReadScope | RoomReadScope | CallerRefused
            if proof.place == "private":
                scope = await private_read_scope(
                    sessions,
                    discord=discord,
                    proof=proof,
                    guild_id=guild_id,
                    server=registration.name,
                    ready_by=ready_by,
                )
            else:
                live = await discord.read_for_room(
                    tenant_id=credential.tenant_id,
                    guild_id=guild_id,
                    parent_id=origin.parent_channel_id,
                    thread_id=origin.thread_id,
                    ready_by=ready_by,
                )
                if isinstance(live, str):
                    if live == "unavailable":
                        raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
                    raise ReadRefused("access")
                async with read_only_snapshot(sessions) as db:
                    scope = await room_read_scope(
                        db,
                        proof=proof,
                        room_id=origin.parent_channel_id,
                        thread_id=origin.thread_id,
                        operation=Operation(
                            agent=origin.responder_ma_agent_id,
                            server=registration.name,
                            server_url=registration.local_url,
                            tool=tool_name,
                        ),
                        live=live,
                    )

        if isinstance(scope, CallerRefused):
            raise ReadRefused(
                "unavailable" if scope.message == REFUSE_DISCORD_ACCESS_UNAVAILABLE else "access",
                scope.message,
            )
        if isinstance(scope, PrivateReadScope):
            document = private_read_document(scope)
            if personal and not has_verified_company_email(scope.person):
                raise ReadRefused("access", REFUSE_UNVERIFIED_COMPANY_EMAIL)
        else:
            document = room_read_document(scope)

        async def confirm(by: float) -> float:
            async with read_decision_io(), sessions.begin() as db:
                credential_by = await lock_hosted_read(db, pin=pin, credential=credential)
                deadline = min(by, credential_by, scope.live.ready_by)
                if isinstance(scope, PrivateReadScope):
                    policy = await confirm_private_scope(db, scope=scope, deadline=deadline)
                    conversation = await live_private_conversation(
                        db, origin=origin, guild_id=guild_id, asker=credential.asker_user_id
                    )
                    if policy is None:
                        raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
                    if conversation is None:
                        raise ReadRefused("access", REFUSE_UNVERIFIED_PRIVATE_CHAT)
                    person = await private_document_person(
                        db,
                        tenant_id=credential.tenant_id,
                        account_id=credential.account_id,
                        asker_user_id=conversation.external_user_id,
                        guild_id=guild_id,
                    )
                    if person != scope.person:
                        raise ReadRefused("changed")
                    await require_live_private_reader(
                        db,
                        settings,
                        policy,
                        scope=scope,
                        origin=origin,
                        agent=agent,
                        conversation=conversation,
                    )
                else:
                    await _confirm_room(db, pin, scope, agent)
                if (
                    await _classify(db, pin, credential, tool_name, personal_file=personal_file)
                    != proof
                ):
                    raise ReadRefused("changed")
                if loop.time() >= deadline:
                    raise ReadRefused("expired")
                return deadline

        deadline = await confirm(ready_by)
        return PrivateReadDecision(
            tool=tool_name,
            arguments_json=arguments_json,
            document=document,
            document_bytes=document_text(document).encode("utf-8"),
            deadline=deadline,
            confirm_release=confirm,
        )


async def _confirm_room(
    db: AsyncSession, pin: HostedReadPin, scope: RoomReadScope, agent: AgentRef
) -> None:
    if scope.candidate is None:
        raise ReadRefused("access")
    policy = await current_read_policy(
        db, tenant_id=pin.origin.tenant_id, revision=scope.policy_rev
    )
    if policy is None:
        raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
    evidence = await confirm_signed_evidence(db, candidate=scope.candidate)
    if isinstance(evidence, EvidenceRefused):
        if evidence.reason == "unavailable":
            raise ReadRefused("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
        raise ReadRefused("access")
    if limiting_ids_at(
        evidence.policy, channel_id=evidence.parent_id, thread_id=evidence.thread_id
    ):
        raise ReadRefused("access")
    if room_is_narrow(evidence) and pin.origin.memory_read_only is not True:
        raise ReadRefused("access")
    require_room_reader(pin.origin, evidence, agent)
