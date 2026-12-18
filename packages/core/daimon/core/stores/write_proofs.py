"""Ordered transactions for signed write approvals."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import assert_never
from uuid import UUID

from daimon.core._models import WriteProof
from daimon.core.door_approval import Decision, decision_id, proof_id, run_id
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.session_fence_retry import retry_fences
from daimon.core.stores.access_policy import lock_access_policy, lock_policy_writes_shared
from daimon.core.stores.domain import (
    INDISTINGUISHABLE_DESTINATION,
    PlatformPrincipalRow,
    ProofCard,
    ProofEvidence,
    ProofExecution,
    ProofIdentifier,
    ProofReceipt,
    WriteProofRow,
    WriteProofStatus,
)
from daimon.core.stores.identity import lock_platform_principal
from daimon.core.stores.mux_erasure import fence_writers
from daimon.core.stores.mux_state import Clock, database_clock
from daimon_door import strict_json
from mux.errors import ScopeViolation
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import ColumnElement, delete, func, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_UNUSED = ("pending", "approved")
_ABANDON_AFTER = timedelta(seconds=30)
_KEEP_FOR = timedelta(days=30)
_BATCH_SIZE = 100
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


@dataclass(frozen=True)
class _ForProof:
    proof_id: UUID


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
    requester: str
    guild: str
    thread: str
    message: str
    enabled_control: bool
    answer: Answer


@dataclass(frozen=True)
class ConfirmFailed(_ForProof):
    """The native decision definitely could not be sent."""


@dataclass(frozen=True)
class ConfirmUnknown(_ForProof, _LiveEvent):
    """The native decision may have reached its destination."""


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
class PruneClosedRun:
    """The execution owner has established under its locks that the run cannot resume."""

    run_id: UUID


@dataclass(frozen=True)
class _Sweep(_ForProof):
    """Reconsider a candidate found without locks."""


type Event = (
    Issue
    | Claim
    | Post
    | PostFailed
    | EnableAck
    | EnableFailed
    | Press
    | ConfirmFailed
    | ConfirmUnknown
    | Stop
    | Expire
    | Settlement
    | PruneClosedRun
    | _Sweep
)


class Outcome(StrEnum):
    REFUSED = "refused"
    ISSUED = "issued"
    REPLAYED = "replayed"
    FRAGMENT_RECORDED = "fragment_recorded"
    LATE_FRAGMENT = "late_fragment"
    POSTED = "posted"
    ENABLED = "enabled"
    DISABLE = "disable"
    ANSWERED = "answered"
    UNCHANGED = "unchanged"
    CLAIMED = "claimed"
    WAIT = "wait"
    EXPIRED = "expired"
    RETIRED = "retired"
    SETTLED = "settled"
    PRUNED = "pruned"


@dataclass(frozen=True)
class Result:
    """Transaction-local record. Publication requires commit and a separate disclosure check."""

    outcome: Outcome
    row: WriteProofRow | None = None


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

    def proof_authority(self, row: WriteProofRow) -> Authority:
        return _authority_at(
            self.authority.proofs.get(row.id, Unavailable.UNKNOWN), row.evidence, self.now
        )

    def target_authority(self, row: WriteProofRow) -> Authority:
        individual = self.proof_authority(row)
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
    event: Issue | Claim | Post | EnableAck | Press | ConfirmUnknown,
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
    await lock_access_policy(session, tenant_id=tenant)
    principals = await _lock_principals(session, inputs)
    if await _discover(session, tenant, scope) != discovered:
        raise Rediscover
    if any(principal is None for principal in principals.values()):
        return Result(Outcome.REFUSED)

    authority = (
        await _compare(session, tenant, event, incoming, discovered, principals)
        if isinstance(event, Issue | Claim | Post | EnableAck | Press | ConfirmUnknown)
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
        case PruneClosedRun():
            return await _prune(session, event, facts)
        case _:
            pass

    # A missing or foreign proof cannot be mutated or disclosed.
    if row is None:
        return Result(Outcome.REFUSED)
    match event:
        case Press() if not _authentic_press(event, row):
            # Foreign actor, route, message or invalid control.
            return Result(Outcome.REFUSED)
        case Post():
            return await _record_post(session, event, facts, row)
        case PostFailed():
            # Incomplete, failed or uncertain posting retires still-pending work.
            return await _retire_pending(session, facts, row)
        case EnableAck():
            return _enable_ack(facts, row)
        case EnableFailed():
            # Failed or uncertain enable, or restart without established completion.
            return await _retire_pending(session, facts, row)
        case Press():
            return await _answer(session, event, facts, row)
        case ConfirmFailed():
            return await _confirm_failed(session, facts, row)
        case ConfirmUnknown():
            return await _confirm_unknown(session, facts, row)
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
    destination = subject.evidence.authority.destination_key
    group: list[WriteProofRow] = []
    for row in rows:
        if (row.server, row.tool) != (subject.server, subject.tool):
            continue
        target = row.evidence.authority.destination_key
        if destination != target and INDISTINGUISHABLE_DESTINATION not in (destination, target):
            continue
        if arguments.matches(_stored_arguments(row)):
            group.append(row)
    return group


def _stored_arguments(row: WriteProofRow) -> ExactArguments:
    # The matcher already proved that the receiver reads these bytes with the same comparison value.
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
        if original.status in _UNUSED and not _timely(facts.now, original):
            original = await _finish(session, original, "expired", facts.now)
        elif (
            original.status in _UNUSED
            and facts.target_authority(original) == Unavailable.INVALIDATED
        ):
            original = await _finish(session, original, "retired", facts.now)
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
        return Result(Outcome.REFUSED)
    # Prior denial prevents a fresh ask, while existing siblings keep their answers.
    if any(row.status == "denied" for row in group):
        return Result(Outcome.REFUSED)
    # Automatic grants, incomplete paths, disallowed policy and unsupported approval kinds.
    if event.policy != Decision.ASK:
        return Result(Outcome.REFUSED)

    for row in facts.rows:
        if row.status in _UNUSED and not _timely(facts.now, row):
            await _finish(session, row, "expired", facts.now)
    expires = min(
        facts.now + event.timeout,
        subject.evidence.execution.recovery_deadline - timedelta(seconds=5),
        authority.origin_expires_at,
    )
    # Fresh human issue with no positive interval or exhausted capacity.
    if facts.now >= expires or await _count_asks(session, facts.tenant, facts.run, origin) >= 5:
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


async def _record_post(
    session: AsyncSession, event: Post, facts: _Facts, row: WriteProofRow
) -> Result:
    ids = row.card.message_ids
    # Previously recorded fragment acknowledgement.
    if 0 <= event.position < len(ids) and ids[event.position] == event.message_id:
        return Result(Outcome.UNCHANGED, row)
    # Conflicting acknowledgement is a posting failure. Completed locators are immutable.
    if (
        row.card.posted
        or event.position != len(ids)
        or event.message_id in ids
        or not _valid_identifier(event.message_id)
    ):
        return await _retire_pending(session, facts, row)

    card = ProofCard(message_ids=(*ids, event.message_id), posted=False)
    # A new confirmed locator returns after Stop, expiry or retirement.
    if row.status != "pending":
        return Result(
            Outcome.LATE_FRAGMENT, await _change(session, row, card=card.model_dump(mode="json"))
        )
    # Posting returns after the pending row's deadline or authority ended.
    if not _timely(facts.now, row):
        return Result(
            Outcome.EXPIRED,
            await _finish(session, row, "expired", facts.now, card=card.model_dump(mode="json")),
        )
    authority = facts.proof_authority(row)
    if authority == Unavailable.INVALIDATED:
        return Result(
            Outcome.RETIRED,
            await _finish(session, row, "retired", facts.now, card=card.model_dump(mode="json")),
        )
    if not isinstance(authority, Live):
        return Result(
            Outcome.DISABLE, await _change(session, row, card=card.model_dump(mode="json"))
        )
    # Proper intermediate fragment.
    if not event.complete:
        return Result(
            Outcome.FRAGMENT_RECORDED,
            await _change(session, row, card=card.model_dump(mode="json")),
        )
    # Complete ordered face commits before enabling controls.
    complete = ProofCard(message_ids=card.message_ids, posted=True)
    return Result(
        Outcome.POSTED, await _change(session, row, card=complete.model_dump(mode="json"))
    )


async def _retire_pending(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    if row.status == "pending":
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    return Result(Outcome.DISABLE, row)


def _enable_ack(facts: _Facts, row: WriteProofRow) -> Result:
    # Success or late acknowledgement preserves the record and projects current state.
    if (
        row.status == "pending"
        and row.card.posted
        and _timely(facts.now, row)
        and isinstance(facts.target_authority(row), Live)
    ):
        return Result(Outcome.ENABLED, row)
    return Result(Outcome.DISABLE, row)


def _authentic_press(event: Press, row: WriteProofRow) -> bool:
    source = row.evidence.source
    return (
        event.enabled_control
        and (event.requester, event.guild, event.thread)
        == (row.platform_user_id, source.guild_id, source.thread_id)
        and row.card.message_ids[-1:] == (event.message,)
    )


async def _answer(session: AsyncSession, event: Press, facts: _Facts, row: WriteProofRow) -> Result:
    # Repeated press returns the original state without another answer.
    if row.status != "pending":
        return Result(Outcome.UNCHANGED, row)
    # Pending press after expiry.
    if not _timely(facts.now, row):
        return Result(Outcome.EXPIRED, await _finish(session, row, "expired", facts.now))
    # Disqualifying authority change.
    authority = facts.target_authority(row)
    if authority == Unavailable.INVALIDATED:
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    group = _repeat_group(facts.rows, _subject(row), _stored_arguments(row))
    # Pending press against a blocked repeat key.
    if any(peer.unconfirmed_at is not None for peer in group):
        retired = await _finish(session, row, "retired", facts.now)
        await _retire_unused(session, [peer for peer in group if peer.id != row.id], facts.now)
        return Result(Outcome.RETIRED, retired)
    # Press before complete posting, or without established live authority.
    if not row.card.posted or not isinstance(authority, Live):
        return Result(Outcome.UNCHANGED)
    when = _transition_time(facts.now, row)
    # Live requester approves or denies a complete pending card.
    match event.answer:
        case Answer.APPROVE:
            answered = await _change(session, row, status="approved", answered_at=when)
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
    # Unused work reaches its fixed expiry.
    if row.status in _UNUSED and not _timely(facts.now, row):
        return Result(Outcome.EXPIRED, await _finish(session, row, "expired", facts.now))
    return Result(Outcome.UNCHANGED)


async def _confirm_failed(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    # Definitive pre-send confirmation failure with no retry remaining.
    if row.status in _UNUSED:
        return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    return Result(Outcome.UNCHANGED)


async def _confirm_unknown(session: AsyncSession, facts: _Facts, row: WriteProofRow) -> Result:
    # Unknown acknowledgement preserves only the original usable authority until expiry or R.
    if row.status in _UNUSED:
        if not _timely(facts.now, row):
            return Result(Outcome.EXPIRED, await _finish(session, row, "expired", facts.now))
        if facts.target_authority(row) == Unavailable.INVALIDATED:
            return Result(Outcome.RETIRED, await _finish(session, row, "retired", facts.now))
    return Result(Outcome.UNCHANGED)


async def _claim(session: AsyncSession, event: Claim, facts: _Facts) -> Result:
    subject = event.subject
    # Invalid execution, authentication, destination or request consumes nothing.
    try:
        arguments = prepare_arguments(subject.server, subject.tool, event.arguments)
    except ValueError:
        return Result(Outcome.REFUSED)
    group = _repeat_group(facts.rows, subject, arguments)
    authority = _authority_at(facts.authority.execution, subject.evidence, facts.now)
    if not isinstance(authority, Live):
        await _retire_unused(
            session,
            [
                row
                for row in group
                if _subject(row) == subject
                and facts.proof_authority(row) == Unavailable.INVALIDATED
            ],
            facts.now,
        )
        return Result(Outcome.REFUSED)

    # Construct exact candidates and update the group before evaluating its ordered rows.
    eligible: list[WriteProofRow] = []
    for index, row in enumerate(group):
        if row.status not in _UNUSED or _subject(row) != subject:
            continue
        if not _timely(facts.now, row):
            group[index] = await _finish(session, row, "expired", facts.now)
            continue
        individual = facts.proof_authority(row)
        if individual == Unavailable.INVALIDATED:
            group[index] = await _finish(session, row, "retired", facts.now)
            continue
        if isinstance(individual, Live) and row.status == "approved" and row.card.posted:
            eligible.append(row)

    # Claim against a blocked key, including pending and different-attempt siblings.
    if any(row.unconfirmed_at is not None for row in group):
        await _retire_unused(session, group, facts.now)
        return Result(Outcome.REFUSED)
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
    # No eligible exact candidate.
    return Result(Outcome.UNCHANGED)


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
                    and facts.now < event.claimed_at + _ABANDON_AFTER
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


async def _prune(session: AsyncSession, event: PruneClosedRun, facts: _Facts) -> Result:
    if event.run_id != facts.run:
        return Result(Outcome.REFUSED)
    pruned = False
    for row in facts.rows:
        if (
            row.finished_at is not None
            and facts.now >= max(row.finished_at, row.expires_at) + _KEEP_FOR
        ):
            (
                await session.scalars(
                    delete(WriteProof)
                    .where(WriteProof.id == row.id, WriteProof.status == row.status)
                    .returning(WriteProof.id)
                )
            ).one()
            pruned = True
    return Result(Outcome.PRUNED if pruned else Outcome.UNCHANGED)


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


async def sweep(
    factory: async_sessionmaker[AsyncSession], *, clock: Clock = database_clock
) -> None:
    """Expire unused approvals and record abandoned claims without a live execution."""
    after: UUID | None = None
    while True:
        async with factory() as session:
            now = await clock(session)
            statement = (
                select(WriteProof.tenant_id, WriteProof.run_id, WriteProof.id)
                .where(
                    or_(
                        (WriteProof.status.in_(_UNUSED)) & (WriteProof.expires_at <= now),
                        (WriteProof.status == "claimed")
                        & (WriteProof.claimed_at <= now - _ABANDON_AFTER),
                    )
                )
                .order_by(WriteProof.id)
                .limit(_BATCH_SIZE)
            )
            if after is not None:
                statement = statement.where(WriteProof.id > after)
            candidates = (await session.execute(statement)).all()
        if not candidates:
            return
        for tenant, run, proof in candidates:
            await _sweep_candidate(factory, tenant, run, proof, clock)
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


async def fence_agent(
    session: AsyncSession, *, tenant: UUID, agent: UUID
) -> tuple[FenceInput, ...]:
    discovered = await _discover(
        session, tenant, (WriteProof.agent_id == agent) & WriteProof.status.in_(_UNUSED)
    )
    try:
        await _fence(session, discovered)
    except ScopeViolation:
        scope = (WriteProof.agent_id == agent) & WriteProof.status.in_(_UNUSED)
        if await _discover(session, tenant, scope) != discovered:
            raise Rediscover from None
        raise
    return discovered


async def retire_agent(
    session: AsyncSession, *, tenant: UUID, agent: UUID, discovered: tuple[FenceInput, ...]
) -> None:
    """Retire unused proofs after acquiring the erasure and policy fences."""
    await lock_access_policy(session, tenant_id=tenant)
    principals = await _lock_principals(session, discovered)
    rows = await _lock_rows(
        session, tenant, (WriteProof.agent_id == agent) & WriteProof.status.in_(_UNUSED), discovered
    )
    if any(principal is None for principal in principals.values()):
        return
    await _retire_unused(session, rows, await database_clock(session))
