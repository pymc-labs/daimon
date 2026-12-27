"""Ordered transactions for signed write approvals."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import assert_never
from uuid import UUID, uuid4

import structlog
from daimon.core._models import WriteProof
from daimon.core.db_transient import database_failure_passes
from daimon.core.door_approval import Decision, decision_id, proof_id, run_id
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.session_fence_retry import retry_fences
from daimon.core.stores.access_policy import (
    PolicyBusyError,
    lock_access_policy,
    lock_policy_writes_shared,
)
from daimon.core.stores.domain import (
    INDISTINGUISHABLE_DESTINATION,
    PlatformPrincipalRow,
    ProofCard,
    ProofEvidence,
    ProofExecution,
    ProofIdentifier,
    ProofReceipt,
    ProofSource,
    WriteProofRow,
    WriteProofStatus,
)
from daimon.core.stores.host_call_cards import MAX_OPEN_PER_ORIGIN
from daimon.core.stores.identity import lock_platform_principal
from daimon.core.stores.mux_erasure import fence_writers
from daimon.core.stores.mux_state import Clock, current_lease, database_clock, held_lease_channel
from daimon.core.stores.turn_origins import get_active_origin
from daimon_door import strict_json
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.errors import ScopeViolation
from mux.state.lease import Slot
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import ColumnElement, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

_log = structlog.get_logger(__name__)

_UNUSED = ("pending", "approved")
CLAIM_ABANDON_AFTER = timedelta(seconds=30)
_BATCH_SIZE = 100
_RECENT_CARD_AGE = timedelta(hours=1)
_RECENT_CARD_LIMIT = 1000
_CARD_PEER_LIMIT = 100
_UUID: TypeAdapter[UUID] = TypeAdapter(UUID)
_IDENTIFIER: TypeAdapter[str] = TypeAdapter(ProofIdentifier)
_PRINCIPAL = WriteProof.evidence.op("#>>", return_type=WriteProof.platform_user_id.type)(
    text("'{source,principal_id}'")
)
_ORIGIN = WriteProof.evidence.op("#>>", return_type=WriteProof.platform_user_id.type)(
    text("'{execution,origin_id}'")
)


@dataclass(frozen=True)
class Subject:
    account_id: UUID
    platform_user_id: str
    agent_id: UUID
    server: str
    tool: str
    evidence: ProofEvidence


@dataclass(frozen=True)
class Live:
    origin_expires_at: datetime
    lease_expires_at: datetime


class Unavailable(StrEnum):
    INVALIDATED = "invalidated"
    UNKNOWN = "unknown"


type Authority = Live | Unavailable


@dataclass(frozen=True)
class LockedAuthority:
    execution: Authority
    proofs: Mapping[UUID, Authority]


# The owner compares previously collected facts to local authority in this transaction.
# It locks binding, lease, origin, mapping and the dedicated credential in that order.
type CompareAuthority = Callable[
    [AsyncSession, UUID, Subject, Mapping[UUID, Subject]], Awaitable[LockedAuthority]
]


@dataclass(frozen=True, kw_only=True)
class _LiveEvent:
    compare: CompareAuthority


@dataclass(frozen=True)
class Issue(_LiveEvent):
    subject: Subject
    tool_use: str
    policy: Decision
    timeout: timedelta
    arguments: object


@dataclass(frozen=True)
class Claim(_LiveEvent):
    subject: Subject
    arguments: object
    by_rule: bool = False
    """An admin gave the tool full access: with no press on record, the claim writes its proof."""


@dataclass(frozen=True)
class _ForProof:
    proof_id: UUID


@dataclass(frozen=True)
class BeforePost(_ForProof, _LiveEvent):
    position: int


@dataclass(frozen=True)
class Post(_ForProof, _LiveEvent):
    position: int
    message_id: str
    complete: bool


@dataclass(frozen=True)
class PostFailed(_ForProof):
    """Posting ended before its outcome was established."""


@dataclass(frozen=True)
class EnableAck(_ForProof, _LiveEvent):
    """The edit acknowledging active controls returned."""


@dataclass(frozen=True)
class EnableFailed(_ForProof):
    """The controls could not be reliably enabled."""


class Answer(StrEnum):
    APPROVE = "approve"
    DENY = "deny"


@dataclass(frozen=True)
class Press(_ForProof, _LiveEvent):
    """What the interaction itself carried. A private chat has no server, so `guild` is None."""

    requester: str
    guild: str | None
    thread: str
    message: str
    enabled_control: bool
    answer: Answer
    hold_until: datetime | None = None


@dataclass(frozen=True)
class CheckApproved(_ForProof, _LiveEvent):
    """Recheck a held approval against the running turn before sending its allow."""


@dataclass(frozen=True)
class _RecoverApproved(_ForProof, _LiveEvent):
    """End a posted approval whose execution can no longer claim it."""


@dataclass(frozen=True)
class ConfirmFailed(_ForProof):
    """The native decision definitely could not be sent."""


@dataclass(frozen=True)
class Stop:
    execution: ProofExecution


@dataclass(frozen=True)
class Expire(_ForProof):
    """Recheck the approval's fixed deadline."""


@dataclass(frozen=True)
class Success:
    receipt_text: str | None


class WriteResolution(StrEnum):
    SUPPRESSED = "not_sent"
    REFUSED = "receiver_refused"
    LOST = "answer_lost"
    ABANDONED = "abandoned"


@dataclass(frozen=True)
class Settlement(_ForProof):
    claimed_at: datetime
    attempt_digest: str
    resolution: Success | WriteResolution


@dataclass(frozen=True)
class _Sweep(_ForProof):
    """Reconsider a candidate found without locks."""


type AuthorityEvent = (
    Issue | Claim | BeforePost | Post | EnableAck | Press | CheckApproved | _RecoverApproved
)
type Event = (
    AuthorityEvent | PostFailed | EnableFailed | ConfirmFailed | Stop | Expire | Settlement | _Sweep
)


class Outcome(StrEnum):
    REFUSED = "refused"
    ISSUED = "issued"
    REPLAYED = "replayed"
    FRAGMENT_RECORDED = "fragment_recorded"
    LATE_FRAGMENT = "late_fragment"
    POST_READY = "post_ready"
    POSTED = "posted"
    ENABLED = "enabled"
    DISABLE = "disable"
    ANSWERED = "answered"
    UNCHANGED = "unchanged"
    PROOF_UNVERIFIED = "proof_unverified"
    CLAIMED = "claimed"
    WAIT = "wait"
    UNCONFIRMED = "unconfirmed"
    ALREADY_DONE = "already_done"
    EXPIRED = "expired"
    RETIRED = "retired"
    SETTLED = "settled"


@dataclass(frozen=True)
class Result:
    """Transaction-local record. Publication requires commit and a separate disclosure check."""

    outcome: Outcome
    row: WriteProofRow | None = None


class MissingTenant(NoResultFound):
    """The tenant disappeared before a live proof acquired its policy row."""


class Rediscover(RuntimeError):
    """The proof set changed while acquiring fences. Roll back before rediscovering."""


@dataclass(frozen=True)
class FenceInput:
    proof_id: UUID | None
    account_id: UUID
    principal_id: UUID


def _subject(row: WriteProofRow) -> Subject:
    return Subject(
        row.account_id, row.platform_user_id, row.agent_id, row.server, row.tool, row.evidence
    )


def _identity(subject: Subject, proof: UUID | None) -> FenceInput:
    return FenceInput(proof, subject.account_id, UUID(subject.evidence.source.principal_id))


async def _discover(
    session: AsyncSession, tenant: UUID, scope: ColumnElement[bool]
) -> tuple[FenceInput, ...]:
    return tuple(
        FenceInput(proof, account, UUID(principal))
        for proof, account, principal in (
            await session.execute(
                select(WriteProof.id, WriteProof.account_id, _PRINCIPAL)
                .where(WriteProof.tenant_id == tenant, scope)
                .order_by(WriteProof.id)
            )
        )
    )


async def _fence(session: AsyncSession, inputs: Sequence[FenceInput]) -> None:
    await fence_writers(
        session,
        *(str(entry.account_id) for entry in inputs),
        principal_ids=(str(entry.principal_id) for entry in inputs),
    )


async def _lock_principals(
    session: AsyncSession, inputs: Sequence[FenceInput]
) -> dict[UUID, PlatformPrincipalRow | None]:
    return {
        principal: await lock_platform_principal(session, principal_id=principal)
        for principal in sorted({entry.principal_id for entry in inputs})
    }


def _linked(subject: Subject, principal: PlatformPrincipalRow, tenant: UUID) -> bool:
    return (
        principal.tenant_id,
        principal.platform,
        principal.external_id,
        principal.account_id,
    ) == (tenant, "discord", subject.platform_user_id, subject.account_id)


async def lock_dispatch_proof(
    session: AsyncSession, *, tenant: UUID, run: UUID, proof: UUID
) -> WriteProofRow | None:
    """Hold only the selected proof for a first transport attempt."""
    row = await session.scalar(
        select(WriteProof)
        .where(
            WriteProof.tenant_id == tenant,
            WriteProof.run_id == run,
            WriteProof.id == proof,
        )
        .with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    return None if row is None else WriteProofRow.model_validate(row)


async def _lock_rows(
    session: AsyncSession,
    tenant: UUID,
    scope: ColumnElement[bool],
    discovered: tuple[FenceInput, ...],
) -> list[WriteProofRow]:
    rows = [
        WriteProofRow.model_validate(row)
        for row in await session.scalars(
            select(WriteProof)
            .where(WriteProof.tenant_id == tenant, scope)
            .order_by(WriteProof.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ]
    if tuple(_identity(_subject(row), row.id) for row in rows) != discovered:
        raise Rediscover
    return rows


@dataclass(frozen=True)
class _Facts:
    tenant: UUID
    run: UUID
    now: datetime
    rows: list[WriteProofRow]
    row: WriteProofRow | None
    authority: LockedAuthority

    def target_authority(self, row: WriteProofRow) -> Authority:
        individual = _authority_at(
            self.authority.proofs.get(row.id, Unavailable.UNKNOWN), row.evidence, self.now
        )
        execution = _authority_at(self.authority.execution, row.evidence, self.now)
        if Unavailable.INVALIDATED in (individual, execution):
            return Unavailable.INVALIDATED
        if isinstance(execution, Live):
            return individual
        return Unavailable.UNKNOWN


def _authority_at(authority: Authority, evidence: ProofEvidence, now: datetime) -> Authority:
    if now >= evidence.execution.recovery_deadline:
        return Unavailable.INVALIDATED
    if isinstance(authority, Live) and now >= min(
        authority.origin_expires_at, authority.lease_expires_at
    ):
        return Unavailable.INVALIDATED
    return authority


async def _compare(
    session: AsyncSession,
    tenant: UUID,
    event: AuthorityEvent,
    incoming: Subject | None,
    discovery: tuple[FenceInput, ...],
    principals: Mapping[UUID, PlatformPrincipalRow | None],
) -> LockedAuthority:
    # Only immutable authority inputs are read before the proof locks.
    subjects = {
        row.id: Subject(
            row.account_id,
            row.platform_user_id,
            row.agent_id,
            row.server,
            row.tool,
            ProofEvidence.model_validate(row.evidence),
        )
        for row in await session.execute(
            select(
                WriteProof.id,
                WriteProof.account_id,
                WriteProof.platform_user_id,
                WriteProof.agent_id,
                WriteProof.server,
                WriteProof.tool,
                WriteProof.evidence,
            ).where(WriteProof.id.in_(entry.proof_id for entry in discovery))
        )
    }
    reference = incoming if isinstance(event, Issue | Claim) else subjects.get(event.proof_id)
    if reference is None:
        return LockedAuthority(Unavailable.UNKNOWN, {})

    invalidated = {
        proof: Unavailable.INVALIDATED
        for proof, subject in subjects.items()
        if (principal := principals[UUID(subject.evidence.source.principal_id)]) is not None
        and not _linked(subject, principal, tenant)
    }
    principal = principals[UUID(reference.evidence.source.principal_id)]
    if principal is None or not _linked(reference, principal, tenant):
        return LockedAuthority(Unavailable.INVALIDATED, invalidated)

    allowed_to_compare = {
        proof: subject for proof, subject in subjects.items() if proof not in invalidated
    }
    compared = await event.compare(session, tenant, reference, allowed_to_compare)
    return LockedAuthority(compared.execution, dict(compared.proofs) | invalidated)


async def apply(
    session: AsyncSession, *, tenant: UUID, run: UUID, event: Event, clock: Clock = database_clock
) -> Result:
    """Apply one event in a caller-owned READ COMMITTED transaction.

    Retry acquisition with a fresh transaction. A claimed result describes a row
    update and conveys no permit, including if commit acknowledgement is lost.
    """
    if isinstance(event, Issue) and event.policy == Decision.READ:
        return Result(Outcome.REFUSED)
    incoming = event.subject if isinstance(event, Issue | Claim) else None
    incoming_identity: FenceInput | None = None
    if incoming is not None:
        source = incoming.evidence.source
        try:
            _UUID.validate_python(incoming.account_id, strict=True)
            _UUID.validate_python(incoming.agent_id, strict=True)
            incoming_identity = _identity(incoming, None)
        except ValueError:
            return Result(Outcome.REFUSED)
        if not _valid_identifier(incoming.platform_user_id) or run != run_id(
            tenant,
            source.guild_id,
            source.parent_channel_id,
            source.thread_id,
            source.message_id,
        ):
            return Result(Outcome.REFUSED)
    scope = WriteProof.run_id == run
    discovered = await _discover(session, tenant, scope)
    inputs = (*discovered, incoming_identity) if incoming_identity is not None else discovered
    # Erased identity or evidence excludes every mutation and disclosure.
    try:
        await _fence(session, inputs)
    except ScopeViolation:
        if await _discover(session, tenant, scope) != discovered:
            raise Rediscover from None
        return Result(Outcome.REFUSED)

    await lock_policy_writes_shared(session, tenant_id=tenant)
    try:
        await lock_access_policy(session, tenant_id=tenant)
    except NoResultFound as error:
        if not isinstance(event, _LiveEvent):
            raise
        raise MissingTenant from error
    principals = await _lock_principals(session, inputs)
    if await _discover(session, tenant, scope) != discovered:
        raise Rediscover
    if any(principal is None for principal in principals.values()):
        return Result(Outcome.REFUSED)

    authority = (
        await _compare(session, tenant, event, incoming, discovered, principals)
        if isinstance(event, _LiveEvent)
        else LockedAuthority(Unavailable.UNKNOWN, {})
    )
    rows = await _lock_rows(session, tenant, scope, discovered)
    row = (
        next((row for row in rows if row.id == event.proof_id), None)
        if isinstance(event, _ForProof)
        else None
    )
    now = await clock(session)
    return await _transition(session, event, _Facts(tenant, run, now, rows, row, authority))


async def _transition(session: AsyncSession, event: Event, facts: _Facts) -> Result:
    row = facts.row
    match event:
        case Issue():
            return await _issue(session, event, facts)
        case Claim():
            return await _claim(session, event, facts)
        case Stop():
            return await _stop(session, event, facts)
        case _:
            pass

    # A missing or foreign proof cannot be mutated or disclosed.
    if row is None:
        return Result(Outcome.REFUSED)
    match event:
        case Press() if not _authentic_press(event, row):
            # Foreign actor, route, message or invalid control.
            return Result(Outcome.REFUSED)
        case BeforePost():
            return await _before_post(session, event, facts, row)
        case Post():
            return await _record_post(session, event, facts, row)
        case PostFailed():
            # Incomplete, failed or uncertain posting retires still-pending work.
            return await _retire_pending(session, facts, row)
        case EnableAck():
            return await _enable_ack(session, facts, row)
        case EnableFailed():
            # Failed or uncertain enable, or restart without established completion.
            return await _retire_pending(session, facts, row)
        case Press():
            return await _answer(session, event, facts, row)
        case CheckApproved():
            authority = facts.target_authority(row)
            row, ended = await _refresh_unused(session, facts, row, authority)
            if ended is not None:
                return Result(ended, row)
            if row.status == "approved" and isinstance(authority, Live):
                group = _repeat_group(facts.rows, _subject(row), _stored_arguments(row))
                if any(peer.status == "done" for peer in group):
                    return Result(
                        Outcome.RETIRED, await _finish(session, row, "retired", facts.now)
                    )
                return Result(Outcome.UNCHANGED, row)
            return Result(Outcome.REFUSED)
        case _RecoverApproved():
            if row.status == "approved":
                row, ended = await _refresh_unused(session, facts, row, facts.target_authority(row))
                return Result(ended or Outcome.UNCHANGED, row)
            return Result(Outcome.UNCHANGED, row)
        case ConfirmFailed():
            return await _confirm_failed(session, facts, row)
        case Expire():
            return await _expire(session, facts, row)
        case Settlement():
            return await _settle(session, event, facts, row)
        case _Sweep():
            return await _sweep_one(session, facts, row)
        case _:
            assert_never(event)


async def _change(session: AsyncSession, row: WriteProofRow, **values: object) -> WriteProofRow:
    statement = (
        update(WriteProof)
        .where(WriteProof.id == row.id, WriteProof.status == row.status)
        .values(**values)
        .returning(WriteProof)
    )
    return WriteProofRow.model_validate((await session.scalars(statement)).one())


def _transition_time(now: datetime, row: WriteProofRow) -> datetime:
    return max(now, row.finished_at or row.claimed_at or row.answered_at or row.created_at)


def _timely(now: datetime, row: WriteProofRow) -> bool:
    return now < row.expires_at and _transition_time(now, row) < row.expires_at


async def _finish(
    session: AsyncSession,
    row: WriteProofRow,
    status: WriteProofStatus,
    now: datetime,
    **values: object,
) -> WriteProofRow:
    return await _change(
        session, row, status=status, finished_at=_transition_time(now, row), **values
    )


async def _refresh_unused(
    session: AsyncSession,
    facts: _Facts,
    row: WriteProofRow,
    authority: Authority,
    **values: object,
) -> tuple[WriteProofRow, Outcome | None]:
    if row.status in _UNUSED:
        if not _timely(facts.now, row):
            return await _finish(session, row, "expired", facts.now, **values), Outcome.EXPIRED
        if authority == Unavailable.INVALIDATED:
            return await _finish(session, row, "retired", facts.now, **values), Outcome.RETIRED
    return row, None


async def _retire_unused(
    session: AsyncSession, rows: Sequence[WriteProofRow], now: datetime
) -> None:
    for row in rows:
        if row.status in _UNUSED:
            await _finish(session, row, "retired", now)


def _valid_identifier(value: str) -> bool:
    try:
        _IDENTIFIER.validate_python(value, strict=True)
    except ValidationError:
        return False
    return True


def _repeat_group(
    rows: Sequence[WriteProofRow], subject: Subject, arguments: ExactArguments
) -> list[WriteProofRow]:
    return [
        row
        for row in rows
        if (row.server, row.tool) == (subject.server, subject.tool)
        and _matches_repeat(
            subject, arguments, row.evidence.authority.destination_key, row.arguments
        )
    ]


def _matches_repeat(subject: Subject, arguments: ExactArguments, target: str, stored: str) -> bool:
    destination = subject.evidence.authority.destination_key
    return (
        destination == target or INDISTINGUISHABLE_DESTINATION in (destination, target)
    ) and arguments.matches(prepare_arguments(subject.server, subject.tool, strict_json(stored)))


def _stored_arguments(row: WriteProofRow) -> ExactArguments:
    return prepare_arguments(row.server, row.tool, strict_json(row.arguments))


async def _issue(session: AsyncSession, event: Issue, facts: _Facts) -> Result:
    subject = event.subject
    if not _valid_identifier(event.tool_use):
        return Result(Outcome.REFUSED)
    native = decision_id(subject.evidence.source.provider_session_id, event.tool_use)
    original = next((row for row in facts.rows if row.decision_id == native), None)
    try:
        arguments = prepare_arguments(subject.server, subject.tool, event.arguments)
    except ValueError:
        return Result(Outcome.REFUSED)

    # Original decision with different immutable data.
    if original is not None and (
        _subject(original) != subject or original.arguments != arguments.ordered
    ):
        return Result(Outcome.REFUSED)
    # Exact replay, including after uncertainty or the loss of live execution.
    if original is not None:
        original, _ = await _refresh_unused(
            session, facts, original, facts.target_authority(original)
        )
        return Result(Outcome.REPLAYED, original)

    # Ordinary reads use their independent entrance without write evidence or preparation.
    origin = subject.evidence.execution.origin_id
    authority = _authority_at(facts.authority.execution, subject.evidence, facts.now)
    # Establish the original origin and a verified arrival before touching a repeat group.
    if not isinstance(authority, Live) or any(
        row.evidence.execution.origin_id != origin for row in facts.rows
    ):
        return Result(Outcome.REFUSED)
    group = _repeat_group(facts.rows, subject, arguments)
    # Blocked repeat retires all matching unused work before refusing.
    if any(row.unconfirmed_at is not None for row in group):
        await _retire_unused(session, group, facts.now)
        return Result(Outcome.UNCONFIRMED)
    # Prior denial prevents a fresh ask, while existing siblings keep their answers.
    if any(row.status == "denied" for row in group):
        return Result(Outcome.REFUSED)
    # Automatic grants, incomplete paths, disallowed policy and unsupported approval kinds.
    if event.policy != Decision.ASK:
        return Result(Outcome.REFUSED)

    # A provider retry after a completed send needs no second card.
    if (done := next((row for row in group if row.status == "done"), None)) is not None:
        return Result(Outcome.ALREADY_DONE, done)

    for row in facts.rows:
        await _refresh_unused(session, facts, row, Unavailable.UNKNOWN)
    expires = min(
        facts.now + event.timeout,
        subject.evidence.execution.recovery_deadline - timedelta(seconds=5),
        authority.origin_expires_at,
    )
    # Fresh human issue with no positive interval or exhausted capacity.
    if (
        facts.now >= expires
        or await _count_asks(session, facts.tenant, facts.run, origin) >= MAX_OPEN_PER_ORIGIN
    ):
        return Result(Outcome.REFUSED)
    # Fresh eligible human issue.
    row = WriteProof(
        id=proof_id(facts.tenant, facts.run, native),
        tenant_id=facts.tenant,
        run_id=facts.run,
        decision_id=native,
        account_id=subject.account_id,
        platform_user_id=subject.platform_user_id,
        agent_id=subject.agent_id,
        server=subject.server,
        tool=subject.tool,
        arguments=arguments.ordered,
        evidence=subject.evidence.model_dump(mode="json"),
        card={"message_ids": [], "posted": False},
        status="pending",
        created_at=facts.now,
        expires_at=expires,
    )
    session.add(row)
    await session.flush()
    return Result(Outcome.ISSUED, WriteProofRow.model_validate(row))


async def _count_asks(session: AsyncSession, tenant: UUID, run: UUID, origin: str) -> int:
    return (
        await session.execute(
            select(func.count())
            .select_from(WriteProof)
            .where(
                WriteProof.tenant_id == tenant,
                WriteProof.run_id == run,
                _ORIGIN == origin,  # noqa: SIM300 -- SQL expression, not string equality
                WriteProof.status.in_(("pending", "denied")),
            )
        )
    ).scalar_one()


async def _before_post(
    session: AsyncSession, event: BeforePost, facts: _Facts, row: WriteProofRow
) -> Result:
    authority = facts.target_authority(row)
    row, ended = await _refresh_unused(session, facts, row, authority)
    if ended is not None:
        return Result(ended, row)
    if (
        row.status == "pending"
        and not row.card.posted
        and event.position == len(row.card.message_ids)
        and isinstance(authority, Live)
    ):
        return Result(Outcome.POST_READY, row)
    return Result(Outcome.DISABLE, row)


async def _record_post(
    session: AsyncSession, event: Post, facts: _Facts, row: WriteProofRow
) -> Result:
    ids = row.card.message_ids
    authority = facts.target_authority(row)
    if 0 <= event.position < len(ids) and ids[event.position] == event.message_id:
        row, ended = await _refresh_unused(session, facts, row, authority)
        if ended is not None:
            return Result(ended, row)
        if row.status in _UNUSED and not isinstance(authority, Live):
            return Result(Outcome.DISABLE, row)
        return Result(Outcome.UNCHANGED, row)
    # Conflicting acknowledgement is a posting failure. Completed locators are immutable.
    if (
        row.card.posted
        or event.position != len(ids)
        or event.message_id in ids
        or not _valid_identifier(event.message_id)
    ):
        return await _retire_pending(session, facts, row, authority=authority)

    card = ProofCard(message_ids=(*ids, event.message_id), posted=False)
    card_data = card.model_dump(mode="json")
    row, ended = await _refresh_unused(session, facts, row, authority, card=card_data)
    if ended is not None:
        return Result(ended, row)
    # Only live pending work can complete posting.
    if row.status != "pending":
        return Result(Outcome.LATE_FRAGMENT, await _change(session, row, card=card_data))
    if not isinstance(authority, Live):
        return Result(Outcome.DISABLE, await _change(session, row, card=card_data))
    if not event.complete:
        return Result(Outcome.FRAGMENT_RECORDED, await _change(session, row, card=card_data))
    complete = ProofCard(message_ids=card.message_ids, posted=True)
    return Result(
        Outcome.POSTED, await _change(session, row, card=complete.model_dump(mode="json"))
    )


async def _retire_pending(
    session: AsyncSession,
    facts: _Facts,
    row: WriteProofRow,
    *,
    authority: Authority = Unavailable.UNKNOWN,
) -> Result:
    if row.status == "pending":
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    row, _ = await _refresh_unused(session, facts, row, authority)
    return Result(Outcome.DISABLE, row)


async def _enable_ack(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    authority = facts.target_authority(row)
    row, _ = await _refresh_unused(session, facts, row, authority)
    if row.status == "pending" and row.card.posted and isinstance(authority, Live):
        return Result(Outcome.ENABLED, row)
    return Result(Outcome.DISABLE, row)


def press_route(source: ProofSource) -> tuple[str | None, str]:
    """The server id and channel id that a genuine press on this row's card carries.

    A private row names the workspace that authorized it, but its press comes from the
    private channel and carries no server. Never fill in a server for it.
    """
    if source.private:
        return None, source.parent_channel_id
    return source.guild_id, source.thread_id


def _authentic_press(event: Press, row: WriteProofRow) -> bool:
    return (
        event.enabled_control
        and event.requester == row.platform_user_id
        and (event.guild, event.thread) == press_route(row.evidence.source)
        and row.card.message_ids[-1:] == (event.message,)
    )


async def _answer(session: AsyncSession, event: Press, facts: _Facts, row: WriteProofRow) -> Result:
    authority = facts.target_authority(row)
    row, ended = await _refresh_unused(session, facts, row, authority)
    if ended is not None:
        return Result(ended, row)
    if row.status == "approved" and not isinstance(authority, Live):
        return Result(Outcome.UNCHANGED)
    if row.status != "pending":
        return Result(Outcome.UNCHANGED, row)
    group = _repeat_group(facts.rows, _subject(row), _stored_arguments(row))
    # Pending press against a blocked repeat key.
    if any(peer.unconfirmed_at is not None for peer in group):
        retired = await _finish(session, row, "retired", facts.now)
        await _retire_unused(session, [peer for peer in group if peer.id != row.id], facts.now)
        return Result(Outcome.RETIRED, retired)
    if event.answer == Answer.APPROVE and any(peer.status == "done" for peer in group):
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    # Press before complete posting, or without established live authority.
    if not row.card.posted or not isinstance(authority, Live):
        return Result(Outcome.UNCHANGED)
    when = _transition_time(facts.now, row)
    # Live requester approves or denies a complete pending card.
    match event.answer:
        case Answer.APPROVE:
            expires = row.expires_at
            if event.hold_until is not None:
                expires = max(
                    expires,
                    min(
                        event.hold_until,
                        row.evidence.execution.recovery_deadline - timedelta(seconds=5),
                        authority.origin_expires_at,
                    ),
                )
            answered = await _change(
                session, row, status="approved", answered_at=when, expires_at=expires
            )
        case Answer.DENY:
            answered = await _finish(session, row, "denied", facts.now, answered_at=when)
        case _:
            assert_never(event.answer)
    return Result(Outcome.ANSWERED, answered)


async def _stop(session: AsyncSession, event: Stop, facts: _Facts) -> Result:
    # Execution ends. Its owner revokes authority; claimed work retains settlement.
    affected = [
        row
        for row in facts.rows
        if row.evidence.execution == event.execution and row.status in _UNUSED
    ]
    if not affected:
        return Result(Outcome.UNCHANGED)
    await _retire_unused(session, affected, facts.now)
    return Result(Outcome.RETIRED)


async def _expire(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    row, ended = await _refresh_unused(session, facts, row, Unavailable.UNKNOWN)
    return Result(ended, row) if ended is not None else Result(Outcome.UNCHANGED)


async def _confirm_failed(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    # Definitive pre-send confirmation failure with no retry remaining.
    if row.status in _UNUSED:
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    return Result(Outcome.UNCHANGED)


async def prior_send_approval(
    session: AsyncSession,
    *,
    tenant: UUID,
    account: UUID,
    agent: UUID,
    origin: UUID,
    token: UUID,
    server: str,
    tool: str,
    arguments: ExactArguments,
) -> WriteProofStatus | None:
    """Recover wording context for a failed send. This never grants authority."""
    states: tuple[WriteProofStatus, ...] = (
        "unconfirmed",
        "claimed",
        "done",
        "approved",
        "expired",
        "retired",
        "failed",
    )
    rows = await session.scalars(
        select(WriteProof).where(
            WriteProof.tenant_id == tenant,
            WriteProof.account_id == account,
            WriteProof.agent_id == agent,
            WriteProof.server == server,
            WriteProof.tool == tool,
            WriteProof.evidence["execution"]["origin_id"].astext == str(origin),
            WriteProof.evidence["execution"]["token_id"].astext == str(token),
            WriteProof.answered_at.is_not(None),
            WriteProof.status.in_(states),
        )
    )
    matches = {
        row.status
        for stored in rows
        if arguments.matches(_stored_arguments(row := WriteProofRow.model_validate(stored)))
    }
    return next((state for state in states if state in matches), None)


async def _claim(session: AsyncSession, event: Claim, facts: _Facts) -> Result:
    subject = event.subject
    # Invalid execution, authentication, destination or request consumes nothing.
    try:
        arguments = prepare_arguments(subject.server, subject.tool, event.arguments)
    except ValueError:
        return Result(Outcome.REFUSED)
    group = _repeat_group(facts.rows, subject, arguments)
    authority = _authority_at(facts.authority.execution, subject.evidence, facts.now)
    # Refresh exact candidates before using the repeat group's ordered state.
    eligible: list[WriteProofRow] = []
    proof_unverified = False
    for index, row in enumerate(group):
        if row.status not in _UNUSED or _subject(row) != subject:
            continue
        combined = facts.target_authority(row)
        row, ended = await _refresh_unused(session, facts, row, combined)
        group[index] = row
        if ended is None and row.status == "approved" and row.card.posted:
            if isinstance(combined, Live):
                eligible.append(row)
            elif combined == Unavailable.UNKNOWN:
                proof_unverified = True

    if not isinstance(authority, Live):
        return Result(Outcome.REFUSED)
    # Claim against a blocked key, including pending and different-attempt siblings.
    done = any(row.status == "done" and _subject(row) == subject for row in group)
    uncertain = [row for row in group if row.unconfirmed_at is not None]
    if uncertain:
        await _retire_unused(session, group, facts.now)
        if any(row.status == "unconfirmed" or _subject(row) != subject for row in uncertain):
            return Result(Outcome.UNCONFIRMED)
        return Result(Outcome.ALREADY_DONE if done else Outcome.REFUSED)
    # Identical claim outstanding. The caller waits outside locks within its budget.
    if any(row.status == "claimed" for row in group):
        return Result(Outcome.WAIT)
    # Oldest surviving exact candidate. A committed claim is distinct from a permit.
    if eligible:
        chosen = min(eligible, key=lambda row: (row.created_at, row.id))
        return Result(
            Outcome.CLAIMED,
            await _change(
                session, chosen, status="claimed", claimed_at=_transition_time(facts.now, chosen)
            ),
        )
    if done:
        return Result(Outcome.ALREADY_DONE)
    if event.by_rule and not proof_unverified:
        return await _allow_by_rule(session, subject, arguments, authority, facts, group)
    return Result(Outcome.PROOF_UNVERIFIED if proof_unverified else Outcome.UNCHANGED)


async def _allow_by_rule(
    session: AsyncSession,
    subject: Subject,
    arguments: ExactArguments,
    authority: Live,
    facts: _Facts,
    group: Sequence[WriteProofRow],
) -> Result:
    """A proof written, allowed and claimed at once, with no card. The person's own "no" to the
    same change, or its result, still stands."""
    if any(row.status == "denied" for row in group):
        return Result(Outcome.REFUSED)
    if any(row.status == "done" for row in group):
        return Result(Outcome.ALREADY_DONE)
    expires = min(
        subject.evidence.execution.recovery_deadline - timedelta(seconds=5),
        authority.origin_expires_at,
    )
    if facts.now >= expires:
        return Result(Outcome.REFUSED)
    # No tool call stands behind it on record, so it cannot be taken for a card's decision.
    decision = f"rule:{uuid4()}"
    row = WriteProof(
        id=proof_id(facts.tenant, facts.run, decision),
        tenant_id=facts.tenant,
        run_id=facts.run,
        decision_id=decision,
        account_id=subject.account_id,
        platform_user_id=subject.platform_user_id,
        agent_id=subject.agent_id,
        server=subject.server,
        tool=subject.tool,
        arguments=arguments.ordered,
        evidence=subject.evidence.model_dump(mode="json"),
        card={"message_ids": [], "posted": False},
        allowed_by="rule",
        status="claimed",
        created_at=facts.now,
        answered_at=facts.now,
        claimed_at=facts.now,
        expires_at=expires,
    )
    session.add(row)
    await session.flush()
    return Result(Outcome.CLAIMED, WriteProofRow.model_validate(row))


async def _settle(
    session: AsyncSession, event: Settlement, facts: _Facts, row: WriteProofRow
) -> Result:
    # Foreign correlation and repeated terminal settlement change nothing.
    if (event.claimed_at, event.attempt_digest) != (
        row.claimed_at,
        row.evidence.execution.attempt_digest,
    ):
        return Result(Outcome.UNCHANGED)
    resolution = event.resolution
    # Read-card loss and other read-card settlements belong to the later read path.
    if row.status == "claimed":
        match resolution:
            case WriteResolution.SUPPRESSED:
                # Definitive evidence transport never started.
                return await _definitive(
                    session, facts, row, "failed", ProofReceipt(reason=resolution.value)
                )
            case Success():
                # Definitive correlated success.
                return await _definitive(session, facts, row, "done", _success_receipt(resolution))
            case WriteResolution.REFUSED:
                # Definitive correlated refusal.
                return await _definitive(
                    session, facts, row, "failed", ProofReceipt(reason=resolution.value)
                )
            case WriteResolution.LOST | WriteResolution.ABANDONED:
                # Lost write answer or abandonment, with atomic repeat prohibition.
                if (
                    resolution == WriteResolution.ABANDONED
                    and facts.now < event.claimed_at + CLAIM_ABANDON_AFTER
                ):
                    return Result(Outcome.UNCHANGED)
                finish = _transition_time(facts.now, row)
                uncertain = await _change(
                    session,
                    row,
                    status="unconfirmed",
                    finished_at=finish,
                    unconfirmed_at=finish,
                    receipt=ProofReceipt(reason=resolution.value).model_dump(),
                )
                group = _repeat_group(facts.rows, _subject(row), _stored_arguments(row))
                await _retire_unused(session, group, finish)
                return Result(Outcome.SETTLED, uncertain)
            case _:
                assert_never(resolution)
    if row.status == "unconfirmed":
        match resolution:
            case Success():
                # Late success preserves the original uncertainty.
                return await _definitive(session, facts, row, "done", _success_receipt(resolution))
            case WriteResolution.REFUSED:
                # Late refusal preserves the original uncertainty.
                return await _definitive(
                    session, facts, row, "failed", ProofReceipt(reason=resolution.value)
                )
            case WriteResolution.SUPPRESSED | WriteResolution.LOST | WriteResolution.ABANDONED:
                pass
            case _:
                assert_never(resolution)
    # Other settlements change nothing.
    return Result(Outcome.UNCHANGED)


def _success_receipt(success: Success) -> ProofReceipt:
    return (
        ProofReceipt() if success.receipt_text is None else ProofReceipt(text=success.receipt_text)
    )


async def _definitive(
    session: AsyncSession,
    facts: _Facts,
    row: WriteProofRow,
    status: WriteProofStatus,
    receipt: ProofReceipt,
) -> Result:
    return Result(
        Outcome.SETTLED,
        await _finish(session, row, status, facts.now, receipt=receipt.model_dump()),
    )


async def _sweep_one(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    if row.status == "claimed" and row.claimed_at is not None:
        return await _settle(
            session,
            Settlement(
                row.id,
                row.claimed_at,
                row.evidence.execution.attempt_digest,
                WriteResolution.ABANDONED,
            ),
            facts,
            row,
        )
    return await _expire(session, facts, row)


async def _approval_execution_ended(
    session: AsyncSession,
    tenant: UUID,
    subject: Subject,
    *,
    lock: bool,
    clock: Clock,
) -> bool:
    origin = await get_active_origin(
        session,
        origin_id=UUID(subject.evidence.execution.origin_id),
        tenant_id=tenant,
        account_id=subject.account_id,
        platform="discord",
        now=await clock(session),
    )
    if origin is None:
        return True
    channel = await held_lease_channel(session, origin=origin)
    if channel is None:
        return True
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(tenant), platform="discord", channel_id=channel),
            thread_id=origin.thread_id,
        ),
        account_id=str(origin.account_id),
    )
    lease = await current_lease(session, slot, lock=lock, clock=clock)
    if lease == "invalid":
        return False
    if isinstance(lease, str):
        return True
    active, now = lease
    return origin.expires_at <= now or (active.holder, active.fence) != (
        origin.lease_holder,
        origin.lease_fence,
    )


async def startup_approval_needs_recovery(
    session: AsyncSession, row: WriteProofRow, *, now: datetime, clock: Clock
) -> bool:
    """Check whether to re-read the approval and its execution under the store's locks."""
    return row.status == "approved" and (
        now >= row.expires_at
        or await _approval_execution_ended(
            session, row.tenant_id, _subject(row), lock=False, clock=clock
        )
    )


async def recover_approved(session: AsyncSession, row: WriteProofRow, *, clock: Clock) -> Result:
    async def compare(
        db: AsyncSession, tenant: UUID, subject: Subject, _records: Mapping[UUID, Subject]
    ) -> LockedAuthority:
        ended = await _approval_execution_ended(db, tenant, subject, lock=True, clock=clock)
        authority = Unavailable.INVALIDATED if ended else Unavailable.UNKNOWN
        return LockedAuthority(authority, {})

    return await apply(
        session,
        tenant=row.tenant_id,
        run=row.run_id,
        event=_RecoverApproved(row.id, compare=compare),
        clock=clock,
    )


def unsent_card(row: WriteProofRow) -> bool:
    return (
        row.status == "expired"
        or (row.status == "retired" and row.claimed_at is None)
        or (
            row.status == "failed"
            and row.receipt is not None
            and row.receipt.reason == WriteResolution.SUPPRESSED
        )
    )


@dataclass(frozen=True)
class CardObservation:
    row: WriteProofRow
    now: datetime
    check_before_retry: bool = False
    already_handled: bool = False
    twin_watch_at: datetime | None = None


async def observe_card_proof(
    session: AsyncSession,
    *,
    tenant: UUID,
    run: UUID,
    proof: UUID,
    clock: Clock = database_clock,
    include_pending: bool = True,
) -> CardObservation | None:
    """Read the card and the outcomes of possible repeats in one database snapshot."""
    peer = aliased(WriteProof)
    states = ("approved", "claimed", "unconfirmed", "done")
    unsent_states = ("expired", "retired") if include_pending else ("expired", "retired", "pending")
    candidates = (
        select(
            peer.arguments,
            peer.evidence["authority"]["destination_key"].astext.label("destination"),
            peer.status,
            func.coalesce(peer.claimed_at, peer.expires_at).label("watch_at"),
        )
        .where(
            or_(
                WriteProof.status.in_(unsent_states),
                (WriteProof.status == "failed")
                & (WriteProof.receipt["reason"].astext == WriteResolution.SUPPRESSED.value),
            ),
            peer.tenant_id == WriteProof.tenant_id,
            peer.run_id == WriteProof.run_id,
            peer.server == WriteProof.server,
            peer.tool == WriteProof.tool,
            peer.status.in_((*states, "pending") if include_pending else states),
        )
        .correlate(WriteProof)
        .limit(_CARD_PEER_LIMIT + 1)
        .subquery()
    )
    peers = select(
        func.jsonb_agg(func.jsonb_build_array(*candidates.c), type_=JSONB)
    ).scalar_subquery()
    observed = (
        await session.execute(
            select(WriteProof, func.statement_timestamp(), peers).where(
                WriteProof.tenant_id == tenant, WriteProof.run_id == run, WriteProof.id == proof
            )
        )
    ).one_or_none()
    if observed is None:
        return None
    record, now, siblings = observed
    row = WriteProofRow.model_validate(record)
    if clock is not database_clock:
        now = await clock(session)
    if not siblings or not (unsent_card(row) or (not include_pending and row.status == "pending")):
        return CardObservation(row, now)
    if len(siblings) > _CARD_PEER_LIMIT:
        return CardObservation(row, now, check_before_retry=True)
    warn = handled = False
    anchors: list[datetime] = []
    try:
        subject, arguments = _subject(row), _stored_arguments(row)
        for stored, target, status, timestamp in siblings:
            if not _matches_repeat(subject, arguments, _IDENTIFIER.validate_python(target), stored):
                continue
            warn |= status in ("claimed", "unconfirmed") or (
                row.status == "pending" and status == "approved"
            )
            handled |= status == "done"
            watch_at = datetime.fromisoformat(timestamp)
            # An approved twin can be claimed before expiry and commit just after it.
            if status != "done" and (status != "pending" or watch_at > now):
                anchors.append(watch_at)
    except ValueError:
        warn = True
    return CardObservation(row, now, warn, handled, max(anchors, default=None))


async def recent_posted_cards(
    session: AsyncSession,
    *,
    guild_ids: Sequence[str] | None = None,
    clock: Clock = database_clock,
) -> list[WriteProofRow]:
    """Read up to 1000 recent approval locators for the gateway's workspaces."""
    if guild_ids is not None and not guild_ids:
        return []
    now = func.statement_timestamp() if clock is database_clock else await clock(session)
    query = (
        select(WriteProof)
        .where(
            WriteProof.created_at.between(now - _RECENT_CARD_AGE, now),
            WriteProof.card["message_ids"][0].astext.is_not(None),
        )
        .order_by(WriteProof.created_at.desc(), WriteProof.id)
        .limit(_RECENT_CARD_LIMIT)
    )
    if guild_ids is not None:
        query = query.where(WriteProof.evidence["source"]["guild_id"].astext.in_(guild_ids))
    rows = (await session.scalars(query)).all()
    if len(rows) == _RECENT_CARD_LIMIT:
        _log.warning("door.approval_startup_card_limit", count=len(rows))
    return [WriteProofRow.model_validate(row) for row in rows]


async def sweep(factory: async_sessionmaker[AsyncSession], *, clock: Clock = database_clock) -> int:
    """Expire unused approvals and settle abandoned claims. Return skips."""
    from daimon.core.turn.errors import SessionBusyError

    skipped = 0
    after: UUID | None = None
    while True:
        # Retry discovery at the same cursor. A second failure leaves the page for the next sweep.
        for _ in range(2):
            try:
                async with factory() as session:
                    now = await clock(session)
                    statement = (
                        select(WriteProof.tenant_id, WriteProof.run_id, WriteProof.id)
                        .where(
                            or_(
                                WriteProof.status.in_(_UNUSED) & (WriteProof.expires_at <= now),
                                (WriteProof.status == "claimed")
                                & (WriteProof.claimed_at <= now - CLAIM_ABANDON_AFTER),
                            )
                        )
                        .order_by(WriteProof.id)
                        .limit(_BATCH_SIZE)
                    )
                    if after is not None:
                        statement = statement.where(WriteProof.id > after)
                    candidates = (await session.execute(statement)).all()
                break
            except Exception as error:
                if not database_failure_passes(error, during_database_io=True):
                    raise
                skipped += 1
                _log.warning("write_proofs.sweep_discovery_skipped", exc_info=True)
        else:
            return skipped
        if not candidates:
            return skipped
        for tenant, run, proof in candidates:
            try:
                await _sweep_candidate(factory, tenant, run, proof, clock)
            except Exception as error:
                if not isinstance(
                    error, (PolicyBusyError, SessionBusyError)
                ) and not database_failure_passes(error, during_database_io=True):
                    raise
                skipped += 1
                _log.warning(
                    "write_proofs.sweep_candidate_skipped",
                    tenant_id=str(tenant),
                    proof_id=str(proof),
                    exc_info=True,
                )
        after = candidates[-1].id


async def _sweep_candidate(
    factory: async_sessionmaker[AsyncSession], tenant: UUID, run: UUID, proof: UUID, clock: Clock
) -> None:
    async def attempt() -> None:
        while True:
            try:
                async with factory.begin() as session:
                    await apply(session, tenant=tenant, run=run, event=_Sweep(proof), clock=clock)
                return
            except Rediscover:
                continue

    await retry_fences(attempt, label="write_proof_sweep")
