"""Issue a pending approval from a paused write in a Claude Discord room session."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from math import isfinite
from typing import Any, Final
from uuid import UUID

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import build_agent_ref
from daimon.core.call_place import of_turn
from daimon.core.caller_proof import (
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_WRITE_NEEDS_PERSON,
    CallerProof,
    CallerRefused,
)
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.dm_access import source_is_sealed
from daimon.core.door_approval import (
    NO_COMPANY_EMAIL,
    REFUSE_WRITE_RETRY,
    WRITE_CHECK_FIRST,
    Decision,
    run_id,
)
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.door_comparison import (
    installed_door_registration,
    memory_access_permitted,
    ordinary_connections_clear,
    private_memory_access_permitted,
    private_pin,
    private_session_matches,
    read_document_for,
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
    ProofComparison,
    ReadPin,
    Sessions,
    identify_read,
    run_proof_transaction,
)
from daimon.core.door_private import (
    PrivateReadScope,
    confirm_private_scope,
    has_verified_company_email,
    live_private_access_refusal,
    private_document_person,
    private_read_document,
    private_reader_grant,
    private_scope_in,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_routine import live_private_proof
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_TOOLS,
    PRIVATE_DRAFT,
    declared_door_choice,
    door_connections,
    door_declaration,
    personal_google,
    write_may_be_asked,
)
from daimon.core.door_teams import (
    TEAM_LEFT,
    asks_for_team,
    named_team,
    read_teams,
    team_refusal,
    teams_key,
)
from daimon.core.door_write_face import (
    Facts,
    PrivateApproval,
    Refusal,
    Requester,
    ThreadApproval,
    render_stored_approval,
    render_write_face,
)
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    confirm_door_token_in,
    session_door_facts,
)
from daimon.core.permissions import facts_missing
from daimon.core.place_decision import Operation
from daimon.core.session_snapshot import SessionSnapshot, canonical_json
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    confirm_signed_evidence,
    signed_write_evidence_in,
)
from daimon.core.stores import UnflushedReadState, door_offers, mux_state, write_proofs
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.direct_messages import DirectMessageRow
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
from daimon_door import CardWrite, Document, JsonValue, digest
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = ["IssuedApproval", "issue_approval", "session_write_execution", "write_subject"]

log = structlog.get_logger(__name__)


type CardEvent = (
    write_proofs.BeforePost
    | write_proofs.Post
    | write_proofs.EnableAck
    | write_proofs.Press
    | write_proofs.CheckApproved
)
type ApplyCardEvent = Callable[
    [Callable[[write_proofs.CompareAuthority], CardEvent]], Awaitable[write_proofs.Result]
]


@dataclass(frozen=True, slots=True, repr=False)
class IssuedApproval:
    row: WriteProofRow
    approval: ThreadApproval | PrivateApproval | None
    apply_live: ApplyCardEvent | None = None
    hold_until: datetime | None = None


#: Build the audience document of the confirmed evidence around the approved card.
type WriteDocument = Callable[[CardWrite], Document]


_SAID: Final = {
    "unavailable": REFUSE_WRITE_RETRY,
    NO_COMPANY_EMAIL: REFUSE_UNVERIFIED_COMPANY_EMAIL,
    "team_left": TEAM_LEFT,
}
"""What the person reads for a reason with words of its own."""


class WriteAuthorityRefused(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


WRITE_EXECUTION_REFUSALS = (ExecutionRefused, WriteAuthorityRefused)


def _refuse(reason: str, message: str | None = None) -> Refusal:
    log.info("door.approval_refused", reason=reason)
    if message is None:
        message = _SAID.get(reason, REFUSE_WRITE_NEEDS_PERSON)
    return Refusal(message, "")


def session_write_execution(
    current: ExecutionFacts, credential: SessionCredential
) -> ProofExecution:
    # The execution boundary has already matched the provider binding, lease,
    # mapping and committed mention. Writes also require an attending human.
    p, origin, mapping = current.pin, current.origin, current.mapping
    place = mapping.place
    snapshot = mapping.effective_config
    in_place = place is not None and (
        # A sourced chat records the channel it came from as the session's room.
        (place.thread_id == p.thread_id and not place.public_thread)
        and (origin.own_dm_reach and not origin.public_thread)
        and credential.session_kind == "private"
        if p.private
        else place.channel_id == p.parent_id
        and (place.thread_id is None or (place.thread_id == p.thread_id and place.public_thread))
        and (origin.public_thread and not origin.own_dm_reach)
        and credential.session_kind == "room"
    )
    if (
        place is None
        or snapshot is None
        or mapping.seal_ids is None
        or place.platform != "discord"
        or not in_place
        or snapshot.agent_name != p.agent_name
        or not (origin.attended and origin.human_invocation)
        or origin.helper_of is not None
        or credential.hold is not None
        or credential.routine_execution is not None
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


def write_subject(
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
    if kind != "write" and kind != "needs_a_person":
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


def _showable_facts(
    name: KnownName,
    *,
    author_id: str,
    server: DoorServer,
    tool: str,
    arguments: ExactArguments,
    expires_at: int,
    private: bool,
) -> Facts | None:
    labels = ("",) if private else (name.display_name, name.handle)
    for label in labels:
        if label is not None and (private or label):
            facts = Facts(Requester(author_id, label), "pending", expires_at)
            face = render_write_face(
                server=server,
                tool=tool,
                arguments=arguments.ordered,
                facts=facts,
                private=private,
            )
            if not isinstance(face, Refusal):
                return facts
    return None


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
    turn_ends_at: float,
    requester: KnownName | None = None,
) -> IssuedApproval | Refusal:
    """Return a first card only after the pending row's commit is acknowledged.

    Pass the base receiver registration, as for a signed read. The proof
    records the shared relay address from the session's installed binding.
    Pass the turn's end on the event loop clock and the asker's current name.
    """
    loop = asyncio.get_running_loop()
    if not isfinite(turn_ends_at):
        return _refuse("invalid")
    now = loop.time()
    if turn_ends_at <= now:
        return _refuse("expired")
    deadline = min(now + FACTS_WAIT_S, turn_ends_at)
    try:
        async with asyncio.timeout_at(deadline):
            result = await _issue(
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
                turn_ends_at=turn_ends_at,
                requester=requester,
                deadline=deadline,
            )
            if isinstance(result, IssuedApproval) and turn_ends_at <= loop.time():
                raise ExecutionRefused("expired")
            return result
    except (*WRITE_EXECUTION_REFUSALS, ReadRefused, AdmissionDenied) as refused:
        return _refuse("expired" if turn_ends_at <= loop.time() else refused.reason)
    except TimeoutError:
        return _refuse("expired" if turn_ends_at <= loop.time() else "unavailable")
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
    turn_ends_at: float,
    requester: KnownName | None,
    deadline: float,
) -> IssuedApproval | Refusal:
    tool = call.tool_name
    if call.server_name != registration.name or call.permission not in (None, "ask"):
        return _refuse("policy_denied")
    arguments = prepare_arguments(registration.name, tool, call.input)
    loop = asyncio.get_running_loop()
    async with read_only_snapshot(sessions) as db:
        target = await identify_write(
            db,
            settings=settings,
            registration=registration,
            credential=credential,
            tool=tool,
            arguments=arguments,
            origin_id=origin_id,
        )
        pin, server = target.pin, target.server
        p = pin.execution
        if p.private and asks_for_team(server, tool):
            offer = await door_offers.fresh(
                db,
                teams_key(
                    tenant_id=p.tenant_id,
                    account_id=p.account_id,
                    conversation=p.thread_id,
                    agent_id=p.agent_id,
                    server=server.name,
                    tool=tool,
                ),
            )
            unsettled = team_refusal(
                None if offer is None else read_teams(offer.facts, tool=tool),
                tool=tool,
                team=named_team(arguments.ordered),
            )
            if unsettled is not None:
                return _refuse("team", unsettled)
        execution = target.subject.evidence.execution
        author_id = pin.stamp.author_id
        expires_at = int(execution.recovery_deadline.timestamp())
        display = _showable_facts(
            requester or KnownName(),
            author_id=author_id,
            server=server,
            tool=tool,
            arguments=arguments,
            expires_at=expires_at,
            private=p.private,
        )
        if display is None:
            names = await get_user_names(
                db, tenant_id=p.tenant_id, platform="discord", user_ids=(author_id,)
            )
            display = _showable_facts(
                names.get(author_id, KnownName()),
                author_id=author_id,
                server=server,
                tool=tool,
                arguments=arguments,
                expires_at=expires_at,
                private=p.private,
            )
    if display is None:
        return _refuse("card_unshowable")

    observe, confirm = await write_comparison(
        target,
        settings=settings,
        discord=discord,
        client=client,
        policy=policy,
        deadline=deadline,
        turn_ends_at=turn_ends_at,
    )

    async with read_only_snapshot(sessions) as db:
        sampled_at = loop.time()
        now = await mux_state.database_clock(db)

    def build(compare: write_proofs.CompareAuthority) -> write_proofs.Issue:
        # Retries can extend row expiry past turn end. Only the running turn can take a press.
        timeout = min(
            timedelta(seconds=min(policy.confirmation_timeout_s, turn_ends_at - loop.time())),
            execution.recovery_deadline - now,
            credential.expires_at - now,
        )
        if timeout <= timedelta(0):
            raise ExecutionRefused("expired")
        return write_proofs.Issue(
            target.subject,
            call.tool_use_id,
            Decision.ASK,
            timeout,
            arguments.ordered.encode(),
            compare=compare,
        )

    result = await run_proof_transaction(
        sessions,
        pin=pin,
        owner=owner,
        run=target.run,
        deadline=deadline,
        build=build,
        observe=observe,
        confirm=confirm,
    )
    row = result.row
    if result.outcome is write_proofs.Outcome.UNCONFIRMED:
        return _refuse("unconfirmed", WRITE_CHECK_FIRST)
    if row is not None and result.outcome in (
        write_proofs.Outcome.REPLAYED,
        write_proofs.Outcome.ALREADY_DONE,
    ):
        return IssuedApproval(row, None)
    if row is None or result.outcome is not write_proofs.Outcome.ISSUED:
        return _refuse("store_refused")

    # A lost commit acknowledgement can leave a pending row counting against the request
    # until it expires.
    approval = render_stored_approval(row, server=server, facts=display)
    if isinstance(approval, Refusal):
        return _refuse("card_unshowable")

    async def apply_live(
        event: Callable[[write_proofs.CompareAuthority], CardEvent],
    ) -> write_proofs.Result:
        # A person may press well after posting. Take fresh evidence for the
        # same subject and lease before the event's locked comparison.
        ready_by = min(loop.time() + FACTS_WAIT_S, turn_ends_at)
        try:
            async with asyncio.timeout_at(ready_by):
                observe, confirm = await write_comparison(
                    target,
                    settings=settings,
                    discord=discord,
                    client=client,
                    policy=policy,
                    deadline=ready_by,
                    turn_ends_at=turn_ends_at,
                )
            return await run_proof_transaction(
                sessions,
                pin=pin,
                owner=owner,
                run=target.run,
                deadline=ready_by,
                build=event,
                observe=observe,
                confirm=confirm,
            )
        except (ReadRefused, AdmissionDenied) as refused:
            raise WriteAuthorityRefused(refused.reason) from refused

    hold_until = min(credential.expires_at, now + timedelta(seconds=turn_ends_at - sampled_at))
    return IssuedApproval(row, approval, apply_live, hold_until)


# The two callbacks share one candidate type, a room's evidence or a private scope.
type WriteComparison = tuple[
    Callable[[AsyncSession, ExecutionFacts], Awaitable[Any]], ProofComparison[Any]
]


@dataclass(frozen=True, repr=False)
class WriteIdentity:
    pin: ReadPin
    original: ExecutionFacts
    credential: SessionCredential
    server: DoorServer
    registration: DoorRegistration
    installed: DoorRegistration
    snapshot: SessionSnapshot
    facts: DoorTokenFacts
    subject: write_proofs.Subject
    #: The team a private change names, when its receiver settles teams first.
    team: str | None = None

    @property
    def run(self) -> UUID:
        p = self.pin.execution
        guild_id = self.subject.evidence.source.guild_id
        return run_id(p.tenant_id, guild_id, p.parent_id, p.thread_id, p.message_id)


async def identify_write(
    db: AsyncSession,
    *,
    settings: Settings,
    registration: DoorRegistration,
    credential: SessionCredential,
    tool: str,
    arguments: ExactArguments,
    origin_id: UUID | None = None,
) -> WriteIdentity:
    server = door_declaration(settings, registration)
    if (
        server is None
        or server.channel_scoped is not False
        or tool == PRIVATE_DRAFT
        or server.workspaces is None
        or len(server.workspaces) != 1
        or not (workspace := next(iter(server.workspaces))).startswith("discord:")
    ):
        raise WriteAuthorityRefused("policy_denied")
    guild_id = workspace.removeprefix("discord:")
    pin, original = await identify_read(db, facts=credential)
    p = pin.execution
    if tool not in declared_door_choice(registration, server, private=p.private).writes:
        raise WriteAuthorityRefused("policy_denied")
    if p.agent_name not in server.agents:
        raise WriteAuthorityRefused("access")
    if origin_id is not None and p.origin_id != origin_id:
        raise ExecutionRefused("changed")
    execution = session_write_execution(original, credential)
    snapshot = original.mapping.effective_config
    seals = original.mapping.seal_ids
    if snapshot is None or seals is None or not snapshot.declared_receivers:
        raise ExecutionRefused("changed")
    installed = installed_door_registration(settings, snapshot, registration)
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
    if (
        facts is None
        or not same_installation(original.mapping, original.mapping)
        or not unheld_installation(facts.authority, original.origin, snapshot)
    ):
        raise ExecutionRefused("changed")

    subject = write_subject(pin, execution, installed, server, guild_id, tool, arguments)
    team = named_team(arguments.ordered) if p.private and asks_for_team(server, tool) else None
    return WriteIdentity(
        pin,
        original,
        credential,
        server,
        registration,
        installed,
        snapshot,
        facts,
        subject,
        team if isinstance(team, str) else None,
    )


async def write_comparison(
    target: WriteIdentity,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    policy: ToolSafetyPolicy,
    deadline: float,
    turn_ends_at: float,
    on_confirm: Callable[[WriteDocument, float, ExecutionFacts], None] | None = None,
) -> WriteComparison:
    """Collect live inputs once and compare them again inside Issue or Claim."""
    pin, original, credential = target.pin, target.original, target.credential
    server, registration, installed = target.server, target.registration, target.installed
    snapshot, facts, subject = target.snapshot, target.facts, target.subject
    execution = subject.evidence.execution
    guild_id = subject.evidence.source.guild_id
    tool, p = subject.tool, pin.execution
    loop = asyncio.get_running_loop()
    choice = declared_door_choice(installed, server, private=p.private)
    saved, provider_session = await fetch_provider_records(
        client, pin, server, installed, tool, original, write=True
    )
    if turn_ends_at <= loop.time():
        raise ExecutionRefused("expired")
    if p.private:
        return await _private_write_comparison(
            target,
            settings=settings,
            discord=discord,
            policy=policy,
            deadline=deadline,
            turn_ends_at=turn_ends_at,
            saved=saved,
            provider_session=provider_session,
            on_confirm=on_confirm,
        )
    live = await discord.read_for_room(
        tenant_id=p.tenant_id,
        guild_id=guild_id,
        parent_id=p.parent_id,
        thread_id=p.thread_id,
        ready_by=deadline,
    )
    if isinstance(live, str):
        raise WriteAuthorityRefused(live)
    if turn_ends_at <= loop.time():
        raise ExecutionRefused("expired")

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
            raise WriteAuthorityRefused(candidate.reason)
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
        if credential_deadline is None or turn_ends_at <= loop.time():
            raise ExecutionRefused("expired")
        evidence = await confirm_signed_evidence(db, candidate=candidate)
        if isinstance(evidence, EvidenceRefused):
            raise WriteAuthorityRefused(evidence.reason)
        if session_write_execution(current, credential) != execution:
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
        cutoff = min(credential_deadline, evidence.deadline, turn_ends_at)
        if on_confirm is not None:
            on_confirm(
                lambda card: replace(read_document_for(evidence), operation=card), cutoff, current
            )
        return write_proofs.LockedAuthority(authority, matching), cutoff

    return observe, confirm


async def _private_write_comparison(
    target: WriteIdentity,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    policy: ToolSafetyPolicy,
    deadline: float,
    turn_ends_at: float,
    saved: BetaManagedAgentsAgent,
    provider_session: BetaManagedAgentsSession,
    on_confirm: Callable[[WriteDocument, float, ExecutionFacts], None] | None,
) -> WriteComparison:
    """The private read's own evidence, compared inside Issue, a press or Claim.

    A private chat has no room to read, no room seals and no room readers. What takes their
    place is the live conversation, the person's member Spaces and the session's own stamp.
    """
    pin, original, credential = target.pin, target.original, target.credential
    server, registration, installed = target.server, target.registration, target.installed
    snapshot, facts, subject = target.snapshot, target.facts, target.subject
    execution = subject.evidence.execution
    guild_id = subject.evidence.source.guild_id
    tool, p = subject.tool, pin.execution
    loop = asyncio.get_running_loop()
    choice = declared_door_choice(installed, server, private=True)
    operation = Operation(p.ma_agent_id, registration.name, registration.local_url, tool)

    async def prove(
        db: AsyncSession, current: ExecutionFacts
    ) -> tuple[CallerProof, DirectMessageRow]:
        return await live_private_proof(
            db,
            credential=credential,
            origin=current.origin,
            guild_id=guild_id,
            tool_name=tool,
            now=await mux_state.database_clock(db),
            personal_file=personal_google(server.door, tool),
        )

    live = await discord.read(tenant_id=p.tenant_id, guild_id=guild_id, ready_by=deadline)
    if isinstance(live, str):
        raise WriteAuthorityRefused(live)
    if turn_ends_at <= loop.time():
        raise ExecutionRefused("expired")

    async def observe(db: AsyncSession, current: ExecutionFacts) -> PrivateReadScope:
        if (
            not same_installation(original.mapping, current.mapping)
            or original.origin.role != current.origin.role
            or original.origin.memory_read_only != current.origin.memory_read_only
        ):
            raise ExecutionRefused("changed")
        proof, _ = await prove(db, current)
        scope = await private_scope_in(
            db, live=live, proof=proof, server=registration.name, keep_rules=True
        )
        if isinstance(scope, CallerRefused):
            if scope.code == "no_eligible_space" and target.team is not None:
                raise WriteAuthorityRefused("team_left")
            passing = scope.code == "discord_access_unavailable"
            raise WriteAuthorityRefused("unavailable" if passing else scope.code)
        if target.team is not None and target.team not in {space.name for space in scope.spaces}:
            raise WriteAuthorityRefused("team_left")
        if tool in PERSONAL_GOOGLE_TOOLS and not has_verified_company_email(scope.person):
            raise WriteAuthorityRefused(NO_COMPANY_EMAIL)
        connections = await door_connections(
            db, tenant_id=p.tenant_id, agent_id=p.agent_id, account_id=p.account_id
        )
        if not ordinary_connections_clear(provider_session, saved, choice, tool, connections):
            raise ExecutionRefused("changed")
        return scope

    async def confirm(
        db: AsyncSession,
        current: ExecutionFacts,
        candidate: PrivateReadScope,
        _reference: write_proofs.Subject,
        records: Mapping[UUID, write_proofs.Subject],
    ) -> tuple[write_proofs.LockedAuthority, float]:
        scope = candidate
        credential_deadline = await confirm_door_token_in(db, settings=settings, facts=facts)
        if credential_deadline is None or turn_ends_at <= loop.time():
            raise ExecutionRefused("expired")
        cutoff = min(credential_deadline, scope.live.ready_by, turn_ends_at)
        if await confirm_private_scope(db, scope=scope, deadline=cutoff) is None:
            raise WriteAuthorityRefused("unavailable")
        if session_write_execution(current, credential) != execution:
            raise ExecutionRefused("changed")
        proof, conversation = await prove(db, current)
        person = await private_document_person(
            db,
            tenant_id=p.tenant_id,
            account_id=p.account_id,
            asker_user_id=conversation.external_user_id,
            guild_id=guild_id,
        )
        if proof != scope.proof or person != scope.person:
            raise ExecutionRefused("changed")
        # The audience calculation omits the private thread. The write check
        # also needs the dm: stamp from the confirmed execution.
        assert scope.calculation is not None
        if not write_may_be_asked(
            server,
            caller=replace(proof.call_place, thread_id=current.pin.thread_id),
            tool=tool,
            policy=policy,
            restrictions=await scope.calculation.restrictions_in(db, operation),
        ):
            raise WriteAuthorityRefused("policy_denied")
        grant = private_reader_grant(
            scope=scope,
            origin=current.origin,
            agent=build_agent_ref(saved.name, saved.metadata, p.agent_name),
            cold_dm=conversation.is_cold,
        )
        try:
            access = await load_access_policy(db, tenant_id=p.tenant_id, report_shadow=False)
        except AccessPolicyUnreadable as error:
            raise WriteAuthorityRefused("unavailable") from error
        reason = await live_private_access_refusal(
            db, settings, access, conversation=conversation, grant=grant, ma_agent_id=p.ma_agent_id
        )
        if reason == "source_sealed" and facts_missing(access):
            # Missing Discord facts close the source for now. Only a written
            # rule can establish that it is sealed while those facts are absent.
            authored = TenantAccessPolicy.model_validate(access.model_dump())
            if not source_is_sealed(authored, conversation):
                raise WriteAuthorityRefused("stale")
        if reason is not None:
            raise WriteAuthorityRefused(reason)
        read_pin = private_pin(current)
        if (
            not relay_scope_clear(settings, snapshot, saved, provider_session)
            or not private_session_matches(provider_session, read_pin, current.mapping)
            or not private_memory_access_permitted(
                provider_session, read_pin, current.mapping, current.origin
            )
        ):
            raise ExecutionRefused("changed")
        authority = write_proofs.Live(current.origin.expires_at, current.lease.expires_at)
        matching = {key: authority for key, stored in records.items() if stored == subject}
        if on_confirm is not None:
            on_confirm(lambda card: private_read_document(scope, card), cutoff, current)
        return write_proofs.LockedAuthority(authority, matching), cutoff

    return observe, confirm
