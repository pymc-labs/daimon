"""Issue a pending approval from a paused write in a Claude Discord room session."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

import structlog
from anthropic import AsyncAnthropic
from daimon.core.authz import build_agent_ref
from daimon.core.call_place import of_turn
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_approval import Decision, run_id
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.door_comparison import (
    memory_access_permitted,
    ordinary_connections_clear,
    recorded_door_registration,
    relay_scope_clear,
    require_current_permission,
    same_installation,
    seals_match,
    unheld_installation,
)
from daimon.core.door_decision import ReadRefused, fetch_provider_records
from daimon.core.door_execution import (
    ExecutionFacts,
    ExecutionRefused,
    ReadPin,
    Sessions,
    identify_read,
    run_proof_transaction,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_selection import declared_door_choice, door_connections, door_declaration
from daimon.core.door_write_face import (
    Facts,
    Refusal,
    Requester,
    ThreadApproval,
    render_stored_approval,
)
from daimon.core.mcp_auth import SessionCredential, confirm_door_token_in, session_door_facts
from daimon.core.place_decision import Operation
from daimon.core.session_snapshot import canonical_json
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceReason,
    EvidenceRefused,
    confirm_signed_evidence,
    signed_write_evidence_in,
)
from daimon.core.stores import UnflushedReadState, mux_state, write_proofs
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.domain import (
    INDISTINGUISHABLE_DESTINATION,
    ProofAttachment,
    ProofAuthority,
    ProofDeclaration,
    ProofEvidence,
    ProofExecution,
    ProofSource,
    WriteProofRow,
)
from daimon.core.stores.platform_names import KnownName, get_user_names
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.core.turn.errors import AdmissionDenied
from daimon_door import JsonValue, digest
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = ["IssuedApproval", "issue_approval"]

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True, repr=False)
class IssuedApproval:
    row: WriteProofRow
    approval: ThreadApproval | None


class _RoomRefused(Exception):
    def __init__(self, reason: EvidenceReason) -> None:
        self.reason = reason
        super().__init__(reason)


def _refuse(reason: str) -> Refusal:
    log.info("door.approval_refused", reason=reason)
    return Refusal(REFUSE_WRITE_NEEDS_PERSON, "")


def _session_write_execution(
    current: ExecutionFacts, credential: SessionCredential
) -> ProofExecution:
    # The execution boundary has already matched the provider binding, lease,
    # mapping and committed mention. Writes also require an attending human.
    p, origin, mapping = current.pin, current.origin, current.mapping
    place = mapping.place
    snapshot = mapping.effective_config
    if (
        place is None
        or snapshot is None
        or mapping.seal_ids is None
        or place.platform != "discord"
        or place.channel_id != p.parent_id
        or (
            place.thread_id is not None
            and (place.thread_id != p.thread_id or not place.public_thread)
        )
        or snapshot.agent_name != p.agent_name
        or not (origin.attended and origin.human_invocation and origin.public_thread)
        or origin.helper_of is not None
        or origin.own_dm_reach
        or credential.hold is not None
        or credential.session_kind == "private"
        or (credential.tenant_id, credential.account_id, credential.agent_id, credential.grant)
        != (p.tenant_id, p.account_id, p.agent_id, p.grant)
    ):
        raise ExecutionRefused("changed")
    if min(origin.expires_at, credential.expires_at) <= current.checked_at:
        raise ExecutionRefused("expired")

    channel = p.slot.thread.channel
    identity: list[JsonValue] = [
        "write-attempt",
        1,
        str(p.tenant_id),
        str(p.account_id),
        str(p.agent_id),
        p.agent_name,
        str(p.origin_id),
        p.message_id,
        p.parent_id,
        p.thread_id,
        str(p.mapping_id),
        p.ma_session_id,
        p.ma_agent_id,
        p.grant,
        MANAGED_AGENTS.provider,
        MANAGED_AGENTS.profile_id,
        p.binding_id,
        p.generation,
        [
            channel.tenant_id,
            channel.platform,
            channel.channel_id,
            p.slot.thread.thread_id,
            p.slot.account_id,
        ],
        p.holder,
        p.fence,
        p.turn_id,
        p.acquired_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        str(credential.jti),
    ]
    return ProofExecution(
        origin_id=str(p.origin_id),
        mapping_id=str(p.mapping_id),
        token_id=str(credential.jti),
        recovery_deadline=origin.expires_at,
        attempt_digest=digest(canonical_json(identity)),
    )


def _subject(
    pin: ReadPin,
    execution: ProofExecution,
    registration: DoorRegistration,
    server: DoorServer,
    guild_id: str,
    tool: str,
    arguments: ExactArguments,
) -> write_proofs.Subject:
    p, stamp = pin.execution, pin.stamp
    kind = dict(server.door.tools).get(tool)
    if kind is None or kind == "read":
        raise ExecutionRefused("invalid")
    evidence = ProofEvidence(
        source=ProofSource(
            guild_id=guild_id,
            parent_channel_id=p.parent_id,
            thread_id=p.thread_id,
            message_id=p.message_id,
            provider_session_id=p.ma_session_id,
            principal_id=str(stamp.principal_id),
        ),
        execution=execution,
        attachment=ProofAttachment(
            upstream_url=registration.upstream_url,
            relay_url=registration.local_url,
            registration_digest=registration.digest,
        ),
        declaration=ProofDeclaration(kind=kind, cannot_undo=tool in server.door.cannot_undo),
        authority=ProofAuthority(
            destination_key=INDISTINGUISHABLE_DESTINATION,
            authority_digest=digest(canonical_json(["signed-write", 1, arguments.match_hash])),
        ),
    )
    return write_proofs.Subject(
        p.account_id, stamp.author_id, p.agent_id, server.name, tool, evidence
    )


async def issue_approval(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    policy: ToolSafetyPolicy,
    owner: Lease,
    credential: SessionCredential,
    origin_id: UUID,
    registration: DoorRegistration,
    call: ToolCall,
    turn_deadline: datetime,
) -> IssuedApproval | Refusal:
    """Return a first card only after the pending row's commit is acknowledged.

    Pass the base receiver registration, as for a signed read. The proof
    records the shared relay address from the session's installed binding.
    """
    try:
        async with asyncio.timeout(FACTS_WAIT_S) as readiness:
            deadline = readiness.when()
            assert deadline is not None
            return await _issue(
                sessions,
                settings=settings,
                discord=discord,
                client=client,
                policy=policy,
                owner=owner,
                credential=credential,
                origin_id=origin_id,
                registration=registration,
                call=call,
                turn_deadline=turn_deadline,
                deadline=deadline,
            )
    except (ExecutionRefused, ReadRefused, AdmissionDenied, _RoomRefused) as refused:
        return _refuse(refused.reason)
    except TimeoutError:
        return _refuse("unavailable")
    except (UnflushedReadState, MultipleResultsFound, ValueError):
        return _refuse("invalid")
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        return _refuse("unavailable")


async def _issue(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    policy: ToolSafetyPolicy,
    owner: Lease,
    credential: SessionCredential,
    origin_id: UUID,
    registration: DoorRegistration,
    call: ToolCall,
    turn_deadline: datetime,
    deadline: float,
) -> IssuedApproval | Refusal:
    tool = call.tool_name
    if call.server_name != registration.name or call.permission not in (None, "ask"):
        return _refuse("policy_denied")
    server = door_declaration(settings, registration)
    if (
        server is None
        or server.channel_scoped is not False
        or tool not in declared_door_choice(registration, server).writes
        or server.workspaces is None
        or len(server.workspaces) != 1
        or not (workspace := next(iter(server.workspaces))).startswith("discord:")
    ):
        return _refuse("policy_denied")
    guild_id = workspace.removeprefix("discord:")
    arguments = prepare_arguments(registration.name, tool, call.input)
    if turn_deadline.utcoffset() != timedelta(0):
        return _refuse("invalid")

    async with read_only_snapshot(sessions) as db:
        pin, original = await identify_read(db, facts=credential)
        p = pin.execution
        if p.origin_id != origin_id or p.agent_name not in server.agents:
            raise ExecutionRefused("changed")
        execution = _session_write_execution(original, credential)
        snapshot = original.mapping.effective_config
        seals = original.mapping.seal_ids
        if snapshot is None or seals is None or not snapshot.declared_receivers:
            raise ExecutionRefused("changed")
        installed = recorded_door_registration(settings, snapshot, registration)
        if installed is None:
            raise ExecutionRefused("changed")
        facts = await session_door_facts(
            db,
            settings=settings,
            registration=registration,
            credential=credential,
            agent_name=p.agent_name,
            session_key=p.mapping_id,
            seal_ids=frozenset(seals),
        )
        if facts is None or not unheld_installation(facts.authority, original.origin, snapshot):
            raise ExecutionRefused("changed")
        names = await get_user_names(
            db, tenant_id=p.tenant_id, platform="discord", user_ids=(pin.stamp.author_id,)
        )

    subject = _subject(pin, execution, installed, server, guild_id, tool, arguments)
    choice = declared_door_choice(installed, server)
    saved, provider_session = await fetch_provider_records(
        client, pin, server, installed, tool, original, write=True
    )
    live = await discord.read_for_room(
        tenant_id=p.tenant_id,
        guild_id=guild_id,
        parent_id=p.parent_id,
        thread_id=p.thread_id,
        ready_by=deadline,
    )
    if isinstance(live, str):
        return _refuse(live)

    # The shorter turn deadline only limits the life of this approval. A later
    # claim reconstructs the subject using the committed origin's expiry.
    async with read_only_snapshot(sessions) as db:
        now = await mux_state.database_clock(db)
    timeout = min(
        timedelta(seconds=policy.confirmation_timeout_s),
        turn_deadline - now,
        execution.recovery_deadline - now,
    )
    if timeout <= timedelta(0):
        return _refuse("expired")

    operation = Operation(p.ma_agent_id, registration.name, registration.local_url, tool)

    async def observe(db: AsyncSession, current: ExecutionFacts) -> EvidenceCandidate:
        if (
            not same_installation(original.mapping, current.mapping)
            or original.origin.role != current.origin.role
            or original.origin.memory_read_only != current.origin.memory_read_only
        ):
            raise ExecutionRefused("changed")
        candidate = await signed_write_evidence_in(
            db,
            caller=of_turn(
                current.origin, person=p.account_id, asker_user_id=pin.stamp.author_id, held=None
            ),
            operation=operation,
            settings=settings,
            registration=registration,
            agent_name=p.agent_name,
            policy=policy,
            live=live,
        )
        if isinstance(candidate, EvidenceRefused):
            raise _RoomRefused(candidate.reason)
        connections = await door_connections(
            db, tenant_id=p.tenant_id, agent_id=p.agent_id, account_id=p.account_id
        )
        if not ordinary_connections_clear(provider_session, saved, choice, tool, connections):
            raise ExecutionRefused("changed")
        return candidate

    async def confirm(
        db: AsyncSession,
        current: ExecutionFacts,
        candidate: EvidenceCandidate,
        _reference: write_proofs.Subject,
        records: Mapping[UUID, write_proofs.Subject],
    ) -> tuple[write_proofs.LockedAuthority, float]:
        credential_deadline = await confirm_door_token_in(db, settings=settings, facts=facts)
        if credential_deadline is None:
            raise ExecutionRefused("expired")
        evidence = await confirm_signed_evidence(db, candidate=candidate)
        if isinstance(evidence, EvidenceRefused):
            raise _RoomRefused(evidence.reason)
        if _session_write_execution(current, credential) != execution:
            raise ExecutionRefused("changed")
        require_current_permission(current.origin, evidence, saved)
        agent = build_agent_ref(saved.name, saved.metadata, p.agent_name)
        if not relay_scope_clear(settings, snapshot, saved, provider_session):
            raise ExecutionRefused("changed")
        if not seals_match(
            facts.authority,
            current.mapping,
            provider_session.metadata,
            evidence.policy,
            p.parent_id,
            p.thread_id,
        ) or not memory_access_permitted(
            current.origin, snapshot, provider_session, evidence, agent, facts.authority.seal_ids
        ):
            raise ExecutionRefused("changed")
        authority = write_proofs.Live(current.origin.expires_at, current.lease.expires_at)
        matching = {key: authority for key, stored in records.items() if stored == subject}
        return write_proofs.LockedAuthority(authority, matching), min(
            credential_deadline, evidence.deadline
        )

    result = await run_proof_transaction(
        sessions,
        pin=pin,
        owner=owner,
        run=run_id(p.tenant_id, guild_id, p.parent_id, p.thread_id, p.message_id),
        deadline=deadline,
        build=lambda compare: write_proofs.Issue(
            subject,
            call.tool_use_id,
            Decision.ASK,
            timeout,
            arguments.ordered.encode(),
            compare=compare,
        ),
        observe=observe,
        confirm=confirm,
    )
    row = result.row
    if row is not None and result.outcome is write_proofs.Outcome.REPLAYED:
        return IssuedApproval(row, None)
    if row is None or result.outcome is not write_proofs.Outcome.ISSUED:
        return _refuse("store_refused")

    # A timeout or render failure after commit can leave a pending row without
    # a visible card. It fails closed and counts against this request until expiry.
    requester = names.get(pin.stamp.author_id, KnownName())
    for name in (requester.display_name, requester.handle):
        if name:
            approval = render_stored_approval(
                row,
                server=server,
                facts=Facts(
                    Requester(pin.stamp.author_id, name),
                    row.status,
                    int(row.expires_at.timestamp()),
                ),
            )
            if isinstance(approval, ThreadApproval):
                return IssuedApproval(row, approval)
    return _refuse("card_unshowable")
