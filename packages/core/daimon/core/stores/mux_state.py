"""The Postgres `mux.state.store.StateStore`.

Every decision comes from the pure rules in `mux.state`; this module only
reads rows, calls them and writes the result, one transaction per method.
Races are settled by the database: `ON CONFLICT` for first writers, `FOR
UPDATE` on the row being changed, `FOR SHARE` on the lease a fenced write
depends on (so a takeover waits for the write to commit) and a transaction
advisory lock per usage observation.

Lease expiry is judged against the database's wall clock
(`clock_timestamp()`), read after every lock the decision depends on is
held, so neither a caller with a stale clock nor a write that queued on a
lock until the lease expired can use an expired lease.
`trust_caller_clock=True` is for tests that need to move time.

The module functions take an `AsyncSession` so the host can run one inside
its own transaction: `mark_outbox_applied` belongs in the same transaction
as the `usage_events` and `tenant_ledger` rows it accounts for. The host uses
this store for ordinary native sessions.
"""

from __future__ import annotations

import uuid
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Annotated, Any, Literal, cast

from daimon.core._models import (
    AccountingBindingContext,
    AccountingOutbox,
    ChannelConfigRevision,
    Journal,
    JournalSession,
    MuxOperation,
    ProviderBinding,
    ProviderBindingSlot,
    ThreadLease,
    ThreadSession,
    UsageEvent,
    UsageObservation,
)
from daimon.core.stores import (
    agent_backends,
    check_persisted_read,
    mux_erasure,
    read_persisted_columns,
    thread_models,
)
from daimon.core.stores.domain import AgentBackendRevision, TurnOriginRow
from mux.contracts.config import ConfigRevision, ResolvedBackend
from mux.contracts.events import Event
from mux.contracts.ids import ChannelRef, Provider, ResourceRef, Scope, ThreadRef
from mux.contracts.receipts import OperationStatus
from mux.contracts.resources import ProjectionSnapshot
from mux.contracts.resources import ProviderBinding as BindingContract
from mux.contracts.usage import UsageObservation as ObservationContract
from mux.errors import BindingConflict, ScopeViolation
from mux.state import journal, operations, usage_ledger
from mux.state import lease as leases
from mux.state.journal import JournalAppend, JournalEntry
from mux.state.lease import Lease, LeaseState, Slot
from mux.state.operations import Begun, OperationRecord
from mux.state.store import (
    SESSION_REF,
    ConfigRevisionConflict,
    adopt_released,
    binding_slot,
    check_binding_successor,
    is_released,
)
from mux.state.usage_ledger import AppliedUsage, OutboxRow
from pydantic import BaseModel, Field, JsonValue, TypeAdapter, ValidationError
from sqlalchemy import (
    ColumnElement,
    Integer,
    String,
    and_,
    func,
    literal,
    or_,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased


def _tenant(tenant_id: str) -> uuid.UUID:
    try:
        return uuid.UUID(tenant_id)
    except ValueError:
        raise ScopeViolation(tenant_id, "not a Daimon tenant id") from None


def _slot_values(slot: Slot) -> dict[str, Any]:
    channel = slot.thread.channel
    return {
        "tenant_id": _tenant(channel.tenant_id),
        "platform": channel.platform,
        "channel_id": channel.channel_id,
        "thread_id": slot.thread.thread_id,
        "account_id": slot.account_id,
    }


def _where_slot(
    table: type[ProviderBindingSlot] | type[ThreadLease], slot: Slot
) -> list[ColumnElement[bool]]:
    values = _slot_values(slot)
    return [
        table.tenant_id == values["tenant_id"],
        table.platform == values["platform"],
        table.channel_id == values["channel_id"],
        table.thread_id == values["thread_id"],
        table.account_id.is_not_distinct_from(values["account_id"]),
    ]


def _json(model: BaseModel) -> dict[str, Any]:
    return model.model_dump(mode="json")


type Clock = Callable[[AsyncSession], Awaitable[datetime]]
"""Reads the time a lease decision is made at. Call it after taking the locks."""


async def database_clock(session: AsyncSession) -> datetime:
    """The database's wall clock at this moment, not at transaction start."""
    db_now = await session.scalar(select(func.clock_timestamp()))
    assert db_now is not None
    return db_now


async def transaction_clock(session: AsyncSession) -> datetime:
    """The transaction's snapshot time for a repeatable lease inventory."""
    db_now = await session.scalar(select(func.transaction_timestamp()))
    assert db_now is not None
    return db_now


def fixed_clock(now: datetime) -> Clock:
    """A clock stuck at `now`, for tests that move time by hand."""

    async def read(session: AsyncSession) -> datetime:
        return now

    return read


# Config revisions


def _agent_backend_reference(
    channel: ChannelRef,
    origin: str,
    revision: AgentBackendRevision | None,
    thread_id: str | None = None,
) -> list[JsonValue] | None:
    """`[agent, local]` for an agent's revision; a conversation's model choice
    (origin `thread`) adds its conversation and its revision's digest."""
    if revision is None:
        return None
    if revision.tenant_id != _tenant(channel.tenant_id) or origin not in ("agent", "thread"):
        raise ScopeViolation(channel.channel_id, "foreign agent backend association")
    if (origin == "thread") != (thread_id is not None):
        raise ScopeViolation(channel.channel_id, "thread backend association needs its thread")
    if thread_id is not None:
        return [str(revision.agent_id), revision.local, thread_id, revision.digest]
    return [str(revision.agent_id), revision.local]


async def put_config_revision(
    session: AsyncSession,
    revision: ConfigRevision,
    *,
    origin: str = "channel",
    agent_revision: AgentBackendRevision | None = None,
    thread_id: str | None = None,
) -> ConfigRevision:
    channel = revision.channel
    key = {
        "tenant_id": _tenant(channel.tenant_id),
        "platform": channel.platform,
        "channel_id": channel.channel_id,
        "local": revision.local,
    }
    reference = _agent_backend_reference(channel, origin, agent_revision, thread_id)
    inserted = await session.scalar(
        insert(ChannelConfigRevision)
        .values(
            **key,
            digest=revision.digest,
            revision=_json(revision),
            origin=origin,
            agent_backend_ref=reference,
        )
        .on_conflict_do_nothing()
        .returning(ChannelConfigRevision.local)
    )
    if inserted is None:
        existing = await get_config_revision(session, channel, revision.local)
        retained = await session.scalar(
            select(ChannelConfigRevision.agent_backend_ref).where(
                *_channel_where(channel), ChannelConfigRevision.local == revision.local
            )
        )
        if existing != revision or retained != reference:
            raise ConfigRevisionConflict(channel.channel_id, revision.local)
    return ConfigRevision.model_validate(_json(revision))


def _channel_where(channel: ChannelRef) -> list[ColumnElement[bool]]:
    return [
        ChannelConfigRevision.tenant_id == _tenant(channel.tenant_id),
        ChannelConfigRevision.platform == channel.platform,
        ChannelConfigRevision.channel_id == channel.channel_id,
    ]


async def get_config_revision(
    session: AsyncSession, channel: ChannelRef, local: int
) -> ConfigRevision | None:
    body = await session.scalar(
        select(ChannelConfigRevision.revision).where(
            *_channel_where(channel), ChannelConfigRevision.local == local
        )
    )
    return ConfigRevision.model_validate(body) if body is not None else None


async def latest_config_revision(
    session: AsyncSession, channel: ChannelRef, *, overrides_only: bool = False
) -> ConfigRevision | None:
    selection = _channel_where(channel)
    if overrides_only:
        selection.extend(
            (
                ChannelConfigRevision.origin.in_(("channel", "channel_clear")),
                ChannelConfigRevision.local > 0,
            )
        )
    body = await session.scalar(
        select(ChannelConfigRevision.revision)
        .where(*selection)
        .order_by(ChannelConfigRevision.local.desc())
        .limit(1)
    )
    return ConfigRevision.model_validate(body) if body is not None else None


async def latest_config_revision_and_sharing(
    session: AsyncSession, channel: ChannelRef, *, overrides_only: bool = False
) -> tuple[ConfigRevision | None, bool]:
    """The channel's newest revision, and whether any of its revisions was shared.

    One statement, so reading the sharing history costs admission nothing more
    than the revision it already reads.
    """
    ever_shared = (
        select(ChannelConfigRevision.local)
        .where(
            *_channel_where(channel),
            ChannelConfigRevision.revision["thread_mode"].astext == "shared",
        )
        .exists()
    )
    selection = _channel_where(channel)
    if overrides_only:
        selection.extend(
            (
                ChannelConfigRevision.origin.in_(("channel", "channel_clear")),
                ChannelConfigRevision.local > 0,
            )
        )
    latest = (
        select(ChannelConfigRevision.revision)
        .where(*selection)
        .order_by(ChannelConfigRevision.local.desc())
        .limit(1)
        .scalar_subquery()
    )
    # One row even with no override: agent-origin revisions may have shared threads.
    revision, shared = (await session.execute(select(latest, ever_shared))).one()
    if revision is None:
        return None, bool(shared)
    return ConfigRevision.model_validate(revision), bool(shared)


async def thread_has_caller_sessions(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    except_account: uuid.UUID,
) -> bool:
    """Whether anyone but `except_account` has a session row in the thread, of any status."""
    found = await session.scalar(
        select(ThreadSession.id)
        .where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.platform == platform,
            ThreadSession.thread_id == thread_id,
            ThreadSession.account_id.is_distinct_from(except_account),
        )
        .limit(1)
    )
    return found is not None


# Bindings


async def _binding(
    session: AsyncSession, binding_id: str, generation: int, *, read_persisted: bool = False
) -> BindingContract:
    statement = select(ProviderBinding.binding).where(
        ProviderBinding.binding_id == binding_id, ProviderBinding.generation == generation
    )
    body = (
        (await read_persisted_columns(session, statement)).scalar_one_or_none()
        if read_persisted
        else await session.scalar(statement)
    )
    assert body is not None, f"binding {binding_id} lost generation {generation}"
    return BindingContract.model_validate(body)


async def get_binding(
    session: AsyncSession,
    slot: Slot,
    *,
    read_persisted: bool = False,
    include_released: bool = False,
) -> BindingContract | None:
    """The slot's binding; None for a released slot (`is_released`) unless asked."""
    statement = select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation).where(
        *_where_slot(ProviderBindingSlot, slot)
    )
    row = (
        await read_persisted_columns(session, statement)
        if read_persisted
        else await session.execute(statement)
    ).one_or_none()
    if row is None:
        return None
    binding = await _binding(session, row.binding_id, row.generation, read_persisted=read_persisted)
    return None if is_released(binding) and not include_released else binding


async def read_execution_binding(
    session: AsyncSession, slot: Slot, *, lock: bool
) -> BindingContract | Literal["missing", "invalid"]:
    statement = select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation).where(
        *_where_slot(ProviderBindingSlot, slot)
    )
    if lock:
        statement = statement.with_for_update(read=True)
    try:
        row = (await read_persisted_columns(session, statement, reject_new=True)).one_or_none()
        if row is None:
            return "missing"
        binding_id, generation = row
        if not binding_id.strip() or generation <= 0:
            return "invalid"
        check_persisted_read(session, select(ProviderBinding.binding), reject_new=True)
        try:
            binding = await _binding(session, binding_id, generation, read_persisted=True)
        except AssertionError:
            # _binding requires the generation referenced by the slot to exist.
            return "invalid"
    except (MultipleResultsFound, ValidationError):
        return "invalid"
    if (binding.id, binding.generation, binding_slot(binding)) != (binding_id, generation, slot):
        return "invalid"
    return "missing" if is_released(binding) else binding


async def put_binding(
    session: AsyncSession, binding: BindingContract, *, expected_generation: int
) -> BindingContract:
    slot = binding_slot(binding)
    await mux_erasure.fence_writers(session, slot.account_id)
    values = _slot_values(slot)
    current_slot = (
        await session.execute(
            select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation)
            .where(*_where_slot(ProviderBindingSlot, slot))
            .with_for_update()
        )
    ).one_or_none()
    current = (
        await _binding(session, current_slot.binding_id, current_slot.generation)
        if current_slot
        else None
    )
    binding, expected_generation = adopt_released(
        current, binding, expected_generation=expected_generation
    )
    check_binding_successor(current, binding, expected_generation=expected_generation)
    if current_slot is None:
        created = await session.scalar(
            insert(ProviderBindingSlot)
            .values(binding_id=binding.id, generation=binding.generation, **values)
            .on_conflict_do_nothing()
            .returning(ProviderBindingSlot.binding_id)
        )
        if created is None:
            winner = await get_binding(session, slot)
            if winner is not None:
                raise BindingConflict(expected_generation, winner.generation)
            raise ValueError(f"binding id {binding.id} already names another slot")
    else:
        await session.execute(
            update(ProviderBindingSlot)
            .where(ProviderBindingSlot.binding_id == binding.id)
            .values(generation=binding.generation)
        )
    await session.execute(
        insert(ProviderBinding).values(
            binding_id=binding.id,
            generation=binding.generation,
            tenant_id=values["tenant_id"],
            provider=binding.provider,
            profile=binding.profile,
            binding=_json(binding),
        )
    )
    session_id = binding.native_refs.get(SESSION_REF)
    if session_id is not None:
        await session.execute(
            insert(JournalSession)
            .values(session_id=session_id, tenant_id=values["tenant_id"], binding_id=binding.id)
            .on_conflict_do_nothing()
        )
        owner = await session.scalar(
            select(JournalSession.binding_id).where(JournalSession.session_id == session_id)
        )
        if owner != binding.id:
            raise ValueError(f"session {session_id} already belongs to another slot")
    return BindingContract.model_validate(_json(binding))


# Leases


async def _lease_state(
    session: AsyncSession, slot: Slot, *, lock: Literal["none", "share", "update"]
) -> LeaseState | None:
    if lock not in ("none", "share", "update"):
        raise ValueError("invalid lease lock mode")
    query = select(ThreadLease.last_fence, ThreadLease.active).where(
        *_where_slot(ThreadLease, slot)
    )
    if lock != "none":
        query = query.with_for_update(read=lock == "share")
    row = (await session.execute(query)).one_or_none()
    if row is None:
        return None
    active = Lease.model_validate(row.active) if row.active is not None else None
    return LeaseState(slot=slot, last_fence=row.last_fence, active=active)


async def held_lease_channel(session: AsyncSession, *, origin: TurnOriginRow) -> str | None:
    """The channel of the Discord slot whose lease this turn's stamp names."""
    return (
        await session.scalars(
            select(ThreadLease.channel_id).where(
                ThreadLease.tenant_id == origin.tenant_id,
                ThreadLease.platform == "discord",
                ThreadLease.thread_id == origin.thread_id,
                ThreadLease.account_id == str(origin.account_id),
                ThreadLease.active["holder"].as_string() == origin.lease_holder,
                ThreadLease.last_fence == origin.lease_fence,
            )
        )
    ).one_or_none()


async def source_binding_for_origin(
    session: AsyncSession, *, origin: TurnOriginRow
) -> BindingContract | None:
    """The hosted binding that ran this origin, for its hand-off summary's Space label.

    A stamped lease identifies its slot, including a shared account-less slot. An
    older OpenAI grant identifies its binding without using the asker's account.
    Neither lookup grants access to the binding's conversation or files.
    """
    channel = ChannelRef(
        tenant_id=str(origin.tenant_id),
        platform=origin.platform,
        channel_id=origin.parent_channel_id,
    )
    thread = ThreadRef(channel=channel, thread_id=origin.thread_id)
    if origin.lease_holder is not None or origin.lease_fence is not None:
        if origin.lease_holder is None or origin.lease_fence is None:
            return None
        try:
            row = (
                await session.execute(
                    select(ThreadLease.account_id).where(
                        ThreadLease.tenant_id == origin.tenant_id,
                        ThreadLease.platform == origin.platform,
                        ThreadLease.channel_id == origin.parent_channel_id,
                        ThreadLease.thread_id == origin.thread_id,
                        ThreadLease.active["holder"].as_string() == origin.lease_holder,
                        ThreadLease.last_fence == origin.lease_fence,
                    )
                )
            ).one_or_none()
        except MultipleResultsFound:
            return None
        if row is None:
            return None
        slot = Slot(thread=thread, account_id=row.account_id)
        active = await current_lease(session, slot, lock=False)
        if isinstance(active, str) or (active[0].holder, active[0].fence) != (
            origin.lease_holder,
            origin.lease_fence,
        ):
            return None
        return await get_binding(session, slot)
    grant = origin.chat_session_id
    if grant == str(origin.id):
        # Per-turn credentials have no lease stamp. The origin's own slot is
        # authoritative; shared threads bind the account-less slot instead.
        for account_id in (str(origin.account_id), None):
            binding = await get_binding(session, Slot(thread=thread, account_id=account_id))
            if binding is not None:
                return binding
        return None
    if grant is None:
        return None
    rows = (
        await session.execute(
            select(ProviderBindingSlot.account_id).where(
                ProviderBindingSlot.tenant_id == origin.tenant_id,
                ProviderBindingSlot.platform == origin.platform,
                ProviderBindingSlot.channel_id == origin.parent_channel_id,
                ProviderBindingSlot.thread_id == origin.thread_id,
            )
        )
    ).all()
    matches: list[BindingContract] = []
    for row in rows:
        binding = await get_binding(session, Slot(thread=thread, account_id=row.account_id))
        if binding is not None and binding.native_refs.get("daimon_chat_session_id") == grant:
            matches.append(binding)
    return matches[0] if len(matches) == 1 else None


async def current_lease(
    session: AsyncSession,
    slot: Slot,
    *,
    lock: bool,
    expected: leases.Acquisition | None = None,
    clock: Clock | None = None,
) -> tuple[Lease, datetime] | Literal["missing", "expired", "invalid", "changed"]:
    check_persisted_read(session, select(ThreadLease.id), reject_new=True)
    try:
        with session.no_autoflush:
            state = await _lease_state(session, slot, lock="share" if lock else "none")
    except (MultipleResultsFound, ValidationError):
        return "invalid"
    if state is None or state.active is None:
        return "missing"
    active = state.active
    if not (state.slot == active.slot == slot and state.last_fence == active.fence):
        return "invalid"
    try:
        active_key = leases.acquisition_key(active)
        expires_at = leases.lease_instant(active.expires_at)
        expected_key = leases.acquisition_key(expected) if expected is not None else None
    except ValueError:
        return "invalid"
    if expected_key is not None and active_key != expected_key:
        return "changed"
    with session.no_autoflush:
        now = await (clock or database_clock)(session)
    return "expired" if expires_at <= now else (active, now)


async def _locked_lease_state(session: AsyncSession, slot: Slot) -> LeaseState | None:
    await session.execute(
        insert(ThreadLease).values(**_slot_values(slot), last_fence=0).on_conflict_do_nothing()
    )
    return await _lease_state(session, slot, lock="update")


async def _save_lease(session: AsyncSession, state: LeaseState) -> None:
    await session.execute(
        update(ThreadLease)
        .where(*_where_slot(ThreadLease, state.slot))
        .values(
            last_fence=state.last_fence,
            active=_json(state.active) if state.active is not None else None,
        )
    )


async def _check_fence(
    session: AsyncSession, target: Slot | None, fence: Lease | None, clock: Clock
) -> None:
    state = await _lease_state(session, target, lock="share") if target else None
    leases.check_target(state, target, fence, await clock(session))


async def require_lease(session: AsyncSession, lease: Lease) -> None:
    """Fence host authorization writes in the same transaction as their lease check.

    The shared row lock prevents a takeover until the authorized write commits.
    """
    await _check_fence(session, lease.slot, lease, database_clock)


async def acquire_lease(
    session: AsyncSession,
    slot: Slot,
    *,
    holder: str,
    turn_id: str,
    clock: Clock,
    ttl: timedelta,
) -> Lease:
    await mux_erasure.fence_writers(session, slot.account_id)
    state = await _locked_lease_state(session, slot)
    new_state, acquired = leases.acquire(
        state, slot, holder=holder, turn_id=turn_id, now=await clock(session), ttl=ttl
    )
    await _save_lease(session, new_state)
    return acquired


async def renew_lease(
    session: AsyncSession, lease: Lease, *, clock: Clock, ttl: timedelta
) -> Lease:
    await mux_erasure.fence_writers(session, lease.slot.account_id)
    state = await _lease_state(session, lease.slot, lock="update")
    new_state, renewed = leases.renew(state, lease, now=await clock(session), ttl=ttl)
    await _save_lease(session, new_state)
    return renewed


async def release_lease(session: AsyncSession, lease: Lease) -> None:
    await mux_erasure.fence_writers(session, lease.slot.account_id)
    state = await _lease_state(session, lease.slot, lock="update")
    await _save_lease(session, leases.release(state, lease))


# Operations


def _op_where(scope: Scope, key: str) -> list[ColumnElement[bool]]:
    tenant_id, account_id = operations.operation_scope(scope)
    return [
        MuxOperation.tenant_id == _tenant(tenant_id),
        MuxOperation.account_id == account_id,
        MuxOperation.key == key,
    ]


async def _operation(
    session: AsyncSession, scope: Scope, key: str, *, lock: bool
) -> OperationRecord | None:
    query = select(MuxOperation.record).where(*_op_where(scope, key))
    body = await session.scalar(query.with_for_update() if lock else query)
    return OperationRecord.model_validate(body) if body is not None else None


async def _save_operation(session: AsyncSession, scope: Scope, record: OperationRecord) -> None:
    await session.execute(
        update(MuxOperation)
        .where(*_op_where(scope, record.operation.key))
        .values(
            status=record.operation.status,
            record=_json(record),
            updated_at=record.operation.updated_at,
        )
    )


async def begin_operation(
    session: AsyncSession,
    scope: Scope,
    *,
    key: str,
    request_digest: str,
    operation_id: str,
    now: datetime,
    slot: Slot | None = None,
) -> Begun:
    def decide(existing: OperationRecord | None) -> Begun:
        return operations.begin(
            existing,
            scope,
            key=key,
            request_digest=request_digest,
            operation_id=operation_id,
            now=now,
            slot=slot,
        )

    await mux_erasure.fence_writers(
        session,
        scope.account_id,
        slot.account_id if slot else None,
        principal_ids=(scope.principal_id,),
    )
    begun = decide(await _operation(session, scope, key, lock=True))
    if not begun.fresh:
        return begun
    record = begun.record
    inserted = await session.scalar(
        insert(MuxOperation)
        .values(
            tenant_id=_tenant(record.tenant_id),
            account_id=record.account_id,
            key=key,
            principal_id=record.principal_id,
            status=record.operation.status,
            record=_json(record),
            updated_at=record.operation.updated_at,
        )
        .on_conflict_do_nothing()
        .returning(MuxOperation.key)
    )
    if inserted is None:
        return decide(await _operation(session, scope, key, lock=True))
    return Begun.model_validate(_json(begun))


async def get_operation(session: AsyncSession, scope: Scope, key: str) -> OperationRecord | None:
    record = await _operation(session, scope, key, lock=False)
    if record is not None:
        operations.check_owner(record, scope)
    return record


async def read_execution_cancel(
    session: AsyncSession, scope: Scope, key: str
) -> OperationRecord | Literal["missing", "invalid"]:
    statement = select(MuxOperation.principal_id).where(*_op_where(scope, key))
    try:
        row = (await read_persisted_columns(session, statement, reject_new=True)).one_or_none()
        if row is None:
            return "missing"
        if row.principal_id != scope.principal_id:
            return "invalid"
        with session.no_autoflush:
            record = await get_operation(session, scope, key)
    except (MultipleResultsFound, ScopeViolation, ValidationError):
        return "invalid"
    return "invalid" if record is None else record


async def _owned(session: AsyncSession, scope: Scope, key: str) -> OperationRecord:
    record = await _operation(session, scope, key, lock=True)
    if record is None:
        raise KeyError(f"no operation {key!r}")
    operations.check_owner(record, scope)
    return record


async def claim_send(
    session: AsyncSession,
    scope: Scope,
    key: str,
    *,
    now: datetime,
    clock: Clock,
    fence: Lease | None,
) -> OperationRecord:
    await mux_erasure.fence_writers(session, scope.account_id, principal_ids=(scope.principal_id,))
    record = await _owned(session, scope, key)
    await _check_fence(session, record.slot, fence, clock)
    claimed = operations.claim(record, now=now)
    await _save_operation(session, scope, claimed)
    return claimed


async def advance_operation(
    session: AsyncSession,
    scope: Scope,
    key: str,
    status: OperationStatus,
    *,
    now: datetime,
    clock: Clock,
    fence: Lease | None,
    resource: ResourceRef | None = None,
    result: Mapping[str, JsonValue] | None = None,
    expected_status: OperationStatus | None = None,
    expected_updated_at: datetime | None = None,
) -> OperationRecord:
    await mux_erasure.fence_writers(session, scope.account_id, principal_ids=(scope.principal_id,))
    record = await _owned(session, scope, key)
    await _check_fence(session, record.slot, fence, clock)
    # Under the row lock `_owned` took, so the expected-state check is atomic.
    advanced = operations.advance(
        record,
        status,
        now=now,
        resource=resource,
        result=result,
        expected_status=expected_status,
        expected_updated_at=expected_updated_at,
    )
    await _save_operation(session, scope, advanced)
    return OperationRecord.model_validate(_json(advanced))


# Journal


async def _session_owner(session: AsyncSession, session_id: str) -> tuple[str, Slot] | None:
    row = (
        await session.execute(
            select(JournalSession.binding_id).where(JournalSession.session_id == session_id)
        )
    ).one_or_none()
    if row is None:
        return None
    slot_row = (
        await session.execute(
            select(ProviderBindingSlot.generation).where(
                ProviderBindingSlot.binding_id == row.binding_id
            )
        )
    ).one()
    binding = await _binding(session, row.binding_id, slot_row.generation)
    return row.binding_id, binding_slot(binding)


async def append_events(
    session: AsyncSession,
    target: ResourceRef,
    entries: Sequence[JournalEntry],
    *,
    fence: Lease,
    cursor: str,
    now: datetime,
    clock: Clock,
) -> JournalAppend:
    # The writer's account is fenced before the journal head is locked: a private
    # slot's owner, and the account the write is made for (which may be an erased
    # caller writing into a shared conversation).
    owner = await _session_owner(session, target.id)
    if owner is None:
        raise ScopeViolation(target.id, "no binding names this session")
    await mux_erasure.fence_writers(session, owner[1].account_id, target.account_id)
    head = (
        await session.execute(
            select(
                JournalSession.next_sequence, JournalSession.projection, JournalSession.tenant_id
            )
            .where(JournalSession.session_id == target.id)
            .with_for_update()
        )
    ).one_or_none()
    if head is None:
        raise ScopeViolation(target.id, "no binding names this session")
    await _check_fence(session, owner[1], fence, clock)
    incoming = [journal.storable(entry) for entry in entries]
    keys = {entry.source_key for entry in incoming}
    seen: set[tuple[str, int, bool]] = set()
    if keys:
        rows = await session.execute(
            select(Journal.source_key, Journal.revision, Journal.preview).where(
                Journal.session_id == target.id, Journal.source_key.in_(keys)
            )
        )
        seen = {(row.source_key, row.revision, row.preview) for row in rows}
    planned, duplicates = journal.plan_append(target.id, seen, head.next_sequence, incoming)
    appended = tuple(event for _, event in planned)
    prior = (
        ProjectionSnapshot.model_validate(head.projection)
        if head.projection is not None
        else journal.empty_projection(target, now)
    )
    projection = journal.project_all(prior, appended, cursor=cursor, now=now)
    if planned:
        await session.execute(
            insert(Journal),
            [
                {
                    "session_id": target.id,
                    "sequence": event.sequence,
                    "tenant_id": head.tenant_id,
                    "source_key": entry.source_key,
                    "revision": entry.revision,
                    "preview": entry.identity[2],
                    "event": _json(event),
                }
                for entry, event in planned
            ],
        )
    await session.execute(
        update(JournalSession)
        .where(JournalSession.session_id == target.id)
        .values(
            next_sequence=head.next_sequence + len(planned),
            projection=_json(projection),
            last_appended_at=now,
        )
    )
    return JournalAppend.model_validate(
        _json(JournalAppend(appended=appended, duplicates=duplicates, projection=projection))
    )


async def read_events(
    session: AsyncSession,
    session_id: str,
    *,
    after: int = -1,
    limit: int = 1000,
    read_persisted: bool = False,
) -> list[Event]:
    statement = (
        select(Journal.event)
        .where(Journal.session_id == session_id, Journal.sequence > after)
        .order_by(Journal.sequence)
        .limit(limit)
    )
    bodies = (
        (await read_persisted_columns(session, statement)).scalars()
        if read_persisted
        else await session.scalars(statement)
    )
    return [Event.model_validate(body) for body in bodies]


async def running_turn_start(session: AsyncSession, session_id: str) -> int:
    """The sequence just before the session's running root turn's first event, so
    `read_events(after=...)` reads that turn and what follows it. Late events of earlier
    turns (a reconciled end, a late usage record) sit inside that range and are skipped
    by their type. A running turn with no event yet reads nothing; -1 reads all, as when
    no turn is running."""
    active = await session.scalar(
        select(JournalSession.projection["active_root_turn"].astext).where(
            JournalSession.session_id == session_id
        )
    )
    if active is None:
        return -1
    first = await session.scalar(
        select(func.min(Journal.sequence)).where(
            Journal.session_id == session_id, Journal.event["turn_id"].astext == active
        )
    )
    if first is not None:
        return first - 1
    last = await session.scalar(
        select(func.max(Journal.sequence)).where(Journal.session_id == session_id)
    )
    return -1 if last is None else last


async def projection(
    session: AsyncSession, session_id: str, *, read_persisted: bool = False
) -> ProjectionSnapshot | None:
    statement = select(JournalSession.projection).where(JournalSession.session_id == session_id)
    body = (
        (await read_persisted_columns(session, statement)).scalar_one_or_none()
        if read_persisted
        else await session.scalar(statement)
    )
    return ProjectionSnapshot.model_validate(body) if body is not None else None


# Usage and the accounting outbox


async def record_usage(
    session: AsyncSession,
    binding_id: str,
    observation: ObservationContract,
    *,
    platform_user_id: str | None = None,
    channel_id: str | None = None,
) -> OutboxRow | None:
    owner = await _session_owner(session, observation.session.id)
    if owner is None or owner[0] != binding_id:
        raise ScopeViolation(binding_id, "binding does not own the observed session")
    # A shared slot names no owner: the observed session's account is who wrote.
    await mux_erasure.fence_writers(session, owner[1].account_id, observation.session.account_id)
    tenant_id = _tenant(owner[1].tenant_id)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"mux.usage\x1f{binding_id}\x1f{observation.id}"},
    )
    prior_body = await session.scalar(
        select(UsageObservation.applied)
        .where(
            UsageObservation.binding_id == binding_id,
            UsageObservation.observation_id == observation.id,
        )
        .order_by(UsageObservation.revision.desc())
        .limit(1)
    )
    prior = AppliedUsage.model_validate(prior_body) if prior_body is not None else None
    outcome = usage_ledger.apply_observation(
        prior, binding_id, ObservationContract.model_validate(_json(observation))
    )
    if outcome is None:
        return None
    applied, row = outcome
    await session.execute(
        insert(UsageObservation).values(
            binding_id=binding_id,
            observation_id=observation.id,
            revision=applied.revision,
            tenant_id=tenant_id,
            applied=_json(applied),
            provider=applied.observation.session.provider,
            observed_at=applied.observation.observed_at,
        )
    )
    await session.execute(
        insert(AccountingOutbox).values(
            binding_id=binding_id,
            observation_id=observation.id,
            revision=row.revision,
            prior_applied_revision=row.prior_applied_revision,
            tenant_id=tenant_id,
            row=_json(row),
            platform_user_id=platform_user_id,
            channel_id=channel_id,
        )
    )
    return OutboxRow.model_validate(_json(row))


async def get_newest_usage_revision(
    session: AsyncSession, binding_id: str, observation_id: str
) -> int | None:
    """The newest revision recorded for an observation; None before any."""
    return await session.scalar(
        select(func.max(UsageObservation.revision)).where(
            UsageObservation.binding_id == binding_id,
            UsageObservation.observation_id == observation_id,
        )
    )


async def pending_outbox(session: AsyncSession, *, limit: int = 100) -> list[OutboxRow]:
    bodies = await session.scalars(
        select(AccountingOutbox.row)
        .where(AccountingOutbox.applied_at.is_(None))
        .order_by(
            AccountingOutbox.created_at,
            AccountingOutbox.binding_id,
            AccountingOutbox.observation_id,
            AccountingOutbox.revision,
        )
        .limit(limit)
    )
    return [OutboxRow.model_validate(body) for body in bodies]


@dataclass(frozen=True)
class PendingSettlement:
    """An outbox row with what the host reads from its binding to settle or re-read it."""

    row: OutboxRow
    tenant_id: uuid.UUID
    profile: str
    channel_id: str
    platform_user_id: str | None


async def pending_outbox_for_profiles(
    session: AsyncSession,
    profiles: Collection[str],
    *,
    limit: int,
    after: tuple[str, str, int] | None = None,
) -> list[PendingSettlement]:
    """Unapplied outbox rows of bindings that only ever had one of `profiles`.

    Every generation of the binding must be one of them: a binding id survives a
    rebind to another profile, and a row of that other profile must not be read as
    this one. Keyed by (binding, observation, newest revision first), from just after
    `after`, so a caller can page past rows it could not settle. Each comes with its
    tenant, the binding's current profile, the budget channel and person recorded with
    the row (the binding's channel and no person for a row recorded before they were
    kept). A binding whose slot account
    erasure removed is read from its `AccountingBindingContext`, which records the same.
    """
    return await _settlements(
        session, profiles, AccountingOutbox.applied_at.is_(None), limit=limit, after=after
    )


async def not_final_outbox_for_profiles(
    session: AsyncSession,
    provider: str,
    profiles: Collection[str],
    *,
    seen_since: datetime,
    limit: int,
    after: tuple[str, str, int] | None = None,
) -> list[PendingSettlement]:
    """Each `provider` observation's newest revision seen since `seen_since`, applied or
    not, plus every pending one, unless its usage is final; read as
    `pending_outbox_for_profiles` reads.

    A billed fallback leaves no pending row, yet its turn's usage may still change. Rows
    written before observations carried a provider (0216) are found as pending ones.
    """
    newer = aliased(AccountingOutbox)
    superseded = (
        select(newer.revision)
        .where(
            newer.binding_id == AccountingOutbox.binding_id,
            newer.observation_id == AccountingOutbox.observation_id,
            newer.revision > AccountingOutbox.revision,
        )
        .exists()
    )
    seen = tuple_(
        AccountingOutbox.binding_id, AccountingOutbox.observation_id, AccountingOutbox.revision
    ).in_(
        select(
            UsageObservation.binding_id, UsageObservation.observation_id, UsageObservation.revision
        ).where(UsageObservation.provider == provider, UsageObservation.observed_at >= seen_since)
    )
    final = AccountingOutbox.row["observation"]["final"].astext
    # Two index-driven reads, merged: one OR of them stops the planner starting from the
    # observation index and scans the whole outbox instead.
    found = {
        (s.row.binding_id, s.row.observation_id, s.row.revision): s
        for condition in (AccountingOutbox.applied_at.is_(None), seen)
        for s in await _settlements(
            session,
            profiles,
            condition,
            ~superseded,
            final.is_distinct_from("true"),
            limit=limit,
            after=after,
        )
    }
    ordered = sorted(found.items(), key=lambda item: (*item[0][:2], -item[0][2]))
    return [settlement for _, settlement in ordered[:limit]]


async def _settlements(
    session: AsyncSession,
    profiles: Collection[str],
    *where: ColumnElement[bool],
    limit: int,
    after: tuple[str, str, int] | None,
) -> list[PendingSettlement]:
    generation = aliased(ProviderBinding)
    other = (
        select(generation.binding_id)
        .where(
            generation.binding_id == AccountingOutbox.binding_id,
            generation.profile.not_in(profiles),
        )
        .correlate(AccountingOutbox)
        .exists()
    )
    profile = func.coalesce(ProviderBinding.profile, AccountingBindingContext.profile)
    channel_id = func.coalesce(
        AccountingOutbox.channel_id,
        ProviderBindingSlot.channel_id,
        AccountingBindingContext.channel_id,
    )
    live = and_(ProviderBindingSlot.binding_id.is_not(None), ~other)
    erased = and_(
        ProviderBindingSlot.binding_id.is_(None),
        AccountingBindingContext.profiles.contained_by(list(profiles)),
    )
    statement = (
        select(
            AccountingOutbox.row,
            AccountingOutbox.tenant_id,
            profile,
            channel_id,
            AccountingOutbox.platform_user_id,
        )
        .outerjoin(
            ProviderBindingSlot, ProviderBindingSlot.binding_id == AccountingOutbox.binding_id
        )
        .outerjoin(
            ProviderBinding,
            (ProviderBinding.binding_id == ProviderBindingSlot.binding_id)
            & (ProviderBinding.generation == ProviderBindingSlot.generation),
        )
        .outerjoin(
            AccountingBindingContext,
            AccountingBindingContext.binding_id == AccountingOutbox.binding_id,
        )
        .where(*where, profile.is_not(None), or_(live, erased))
        .order_by(
            AccountingOutbox.binding_id,
            AccountingOutbox.observation_id,
            AccountingOutbox.revision.desc(),
        )
        .limit(limit)
    )
    if after is not None:
        binding_id, observation_id, revision = after
        statement = statement.where(
            (
                tuple_(AccountingOutbox.binding_id, AccountingOutbox.observation_id)
                > tuple_(literal(binding_id), literal(observation_id))
            )
            | (
                (AccountingOutbox.binding_id == binding_id)
                & (AccountingOutbox.observation_id == observation_id)
                & (AccountingOutbox.revision < revision)
            )
        )
    rows = (await session.execute(statement)).all()
    return [
        PendingSettlement(
            row=OutboxRow.model_validate(row),
            tenant_id=tenant_id,
            profile=profile_name,
            channel_id=channel,
            platform_user_id=person,
        )
        for row, tenant_id, profile_name, channel, person in rows
    ]


async def slot_of_binding(session: AsyncSession, binding_id: str) -> Slot | None:
    """The slot a binding id lives in; None once account erasure removed it."""
    generation = await session.scalar(
        select(ProviderBindingSlot.generation).where(ProviderBindingSlot.binding_id == binding_id)
    )
    if generation is None:
        return None
    return binding_slot(await _binding(session, binding_id, generation))


async def slots_of_thread(
    session: AsyncSession, *, tenant_id: uuid.UUID, thread_id: str
) -> list[tuple[Slot, int]]:
    """Every bound slot of one thread in the tenant, with its generation."""
    rows = await session.execute(
        select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation).where(
            ProviderBindingSlot.tenant_id == tenant_id,
            ProviderBindingSlot.thread_id == thread_id,
        )
    )
    return [
        (binding_slot(await _binding(session, row.binding_id, row.generation)), row.generation)
        for row in rows.all()
    ]


@dataclass(frozen=True)
class AgentThread:
    """One journaled session of a thread bound to an agent's provider revision."""

    session_id: str
    platform: str
    channel_id: str
    thread_id: str
    account_id: str | None
    created_at: datetime
    last_appended_at: datetime
    # The journal's projected state (`ProjectionSnapshot.state`): idle, running, ...
    state: str = "idle"


@dataclass(frozen=True)
class AgentBindingFact:
    platform: str
    channel_id: str
    thread_id: str
    provider: Provider
    origin: str
    model: str | None
    local: int
    shared: bool


@dataclass(frozen=True)
class ChannelPinFact:
    platform: str
    channel_id: str
    provider: str


async def list_channel_pin_facts(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[ChannelPinFact]:
    """Current explicit channel pins across the workspace, excluding cleared pins."""
    revision = ChannelConfigRevision
    latest = (
        select(
            revision.platform,
            revision.channel_id,
            func.max(revision.local).label("local"),
        )
        .where(
            revision.tenant_id == tenant_id,
            revision.origin.in_(("channel", "channel_clear")),
        )
        .group_by(revision.platform, revision.channel_id)
        .subquery()
    )
    rows = await session.execute(
        select(revision.platform, revision.channel_id, revision.origin, revision.revision)
        .join(
            latest,
            and_(
                revision.platform == latest.c.platform,
                revision.channel_id == latest.c.channel_id,
                revision.local == latest.c.local,
            ),
        )
        .where(revision.tenant_id == tenant_id)
    )
    return [
        ChannelPinFact(
            row.platform, row.channel_id, ConfigRevision.model_validate(row.revision).backend
        )
        for row in rows
        if row.origin == "channel"
    ]


async def list_agent_binding_facts(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[AgentBindingFact]:
    """Current thread bindings for one agent, including explicit thread model picks."""
    slot = ProviderBindingSlot
    binding = ProviderBinding
    revision = ChannelConfigRevision
    rows = await session.execute(
        select(
            slot.platform,
            slot.channel_id,
            slot.thread_id,
            binding.provider,
            revision.origin,
            binding.binding,
            revision.revision,
            revision.local,
            slot.account_id,
        )
        .join(
            binding,
            and_(
                binding.binding_id == slot.binding_id,
                binding.generation == slot.generation,
            ),
        )
        .join(
            revision,
            and_(
                revision.tenant_id == slot.tenant_id,
                revision.platform == slot.platform,
                revision.channel_id == slot.channel_id,
                revision.local == binding.binding["config_revision"].astext.cast(Integer),
            ),
        )
        .where(
            slot.tenant_id == tenant_id,
            revision.origin.in_(("agent", "thread")),
            revision.agent_backend_ref[0].astext == str(agent_id),
        )
    )
    return [
        AgentBindingFact(
            row.platform,
            row.channel_id,
            row.thread_id,
            cast(Provider, row.provider),
            row.origin,
            ConfigRevision.model_validate(row.revision).model,
            row.local,
            row.account_id is None,
        )
        for row in rows
        if not is_released(BindingContract.model_validate(row.binding))
    ]


async def agent_threads(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    session_id: str | None = None,
) -> list[AgentThread]:
    """The journaled sessions whose slot's current binding runs one of `agent_id`'s
    backend revisions, newest first (only `session_id`, given one)."""
    statement = (
        select(
            JournalSession.session_id,
            JournalSession.last_appended_at,
            JournalSession.projection["state"].astext.label("state"),
            ProviderBindingSlot.platform,
            ProviderBindingSlot.channel_id,
            ProviderBindingSlot.thread_id,
            ProviderBindingSlot.account_id,
            ProviderBinding.created_at,
        )
        .join(ProviderBindingSlot, ProviderBindingSlot.binding_id == JournalSession.binding_id)
        .join(
            ProviderBinding,
            and_(
                ProviderBinding.binding_id == ProviderBindingSlot.binding_id,
                ProviderBinding.generation == ProviderBindingSlot.generation,
            ),
        )
        .join(
            ChannelConfigRevision,
            and_(
                ChannelConfigRevision.tenant_id == ProviderBindingSlot.tenant_id,
                ChannelConfigRevision.platform == ProviderBindingSlot.platform,
                ChannelConfigRevision.channel_id == ProviderBindingSlot.channel_id,
                ChannelConfigRevision.local
                == ProviderBinding.binding["config_revision"].astext.cast(Integer),
            ),
        )
        .where(
            JournalSession.tenant_id == tenant_id,
            ChannelConfigRevision.origin.in_(("agent", "thread")),
            ChannelConfigRevision.agent_backend_ref[0].astext == str(agent_id),
        )
        .order_by(JournalSession.last_appended_at.desc())
    )
    if session_id is not None:
        statement = statement.where(JournalSession.session_id == session_id)
    return [
        AgentThread(
            session_id=row.session_id,
            platform=row.platform,
            channel_id=row.channel_id,
            thread_id=row.thread_id,
            account_id=row.account_id,
            created_at=row.created_at,
            last_appended_at=row.last_appended_at,
            state=row.state or "idle",
        )
        for row in (await session.execute(statement)).all()
    ]


async def agent_of_usage_session(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, managed_session_id: str
) -> str | None:
    """The one agent a pending usage row's session belongs to, in this tenant; else None.

    As migration 0158 attributed older rows: the session's other usage rows first, then
    the thread sessions of the binding's thread. Several agents, or none, leave it None.
    """
    recorded = (
        select(UsageEvent.agent_id)
        .where(
            UsageEvent.tenant_id == tenant_id,
            UsageEvent.managed_session_id == managed_session_id,
            UsageEvent.agent_id.is_not(None),
        )
        .distinct()
        .limit(2)
    )
    threaded = (
        select(ThreadSession.ma_agent_id)
        .join(
            ProviderBindingSlot,
            and_(
                ProviderBindingSlot.tenant_id == ThreadSession.tenant_id,
                ProviderBindingSlot.platform == ThreadSession.platform,
                ProviderBindingSlot.thread_id == ThreadSession.thread_id,
            ),
        )
        .where(
            ThreadSession.tenant_id == tenant_id,
            ProviderBindingSlot.binding_id == binding_id,
            ThreadSession.ma_agent_id.is_not(None),
        )
        .distinct()
        .limit(2)
    )
    for statement in (recorded, threaded):
        agents = (await session.scalars(statement)).all()
        if len(agents) == 1:
            return agents[0]
        if agents:
            return None  # ambiguous: never guess between agents
    return None


async def mark_outbox_applied(session: AsyncSession, row: OutboxRow) -> bool:
    """True the first time. Run it in the transaction that writes the ledger rows."""
    where = (
        AccountingOutbox.binding_id == row.binding_id,
        AccountingOutbox.observation_id == row.observation_id,
        AccountingOutbox.revision == row.revision,
    )
    marked = await session.scalar(
        update(AccountingOutbox)
        .where(*where, AccountingOutbox.applied_at.is_(None))
        .values(applied_at=func.now())
        .returning(AccountingOutbox.revision)
    )
    if marked is not None:
        return True
    if await session.scalar(select(AccountingOutbox.revision).where(*where)) is None:
        raise KeyError(f"no outbox row {row.key}")
    return False


async def close_superseded_outbox(session: AsyncSession, row: OutboxRow) -> None:
    """Mark the observation's unapplied revisions older than `row` applied, with no debit.

    Only for a final exact settlement, where the newest settled revision carries the whole cost.
    """
    await session.execute(
        update(AccountingOutbox)
        .where(
            AccountingOutbox.binding_id == row.binding_id,
            AccountingOutbox.observation_id == row.observation_id,
            AccountingOutbox.revision < row.revision,
            AccountingOutbox.applied_at.is_(None),
        )
        .values(applied_at=func.now())
    )


# Legacy thread_sessions links


async def link_legacy_thread_sessions(session: AsyncSession, *, batch: int = 2000) -> int:
    """Fill `binding_id`/`binding_generation` on up to `batch` backfilled rows.

    Migration 0074 leaves them NULL so it never holds a long lock on
    `thread_sessions`. Run this in its own short transaction, repeatedly,
    until it returns 0; rows already linked are skipped, so it is safe to
    stop and rerun at any time.
    """
    pending = (
        select(ThreadSession.id)
        .join(ProviderBinding, ProviderBinding.legacy_row_id == ThreadSession.id)
        .where(ThreadSession.binding_id.is_(None))
        .limit(batch)
        .with_for_update(of=ThreadSession, skip_locked=True)
        .scalar_subquery()
    )
    linked = await session.execute(
        update(ThreadSession)
        .where(ThreadSession.id.in_(pending), ProviderBinding.legacy_row_id == ThreadSession.id)
        .values(
            binding_id=ProviderBinding.binding_id, binding_generation=ProviderBinding.generation
        )
        .returning(ThreadSession.id)
    )
    return len(linked.all())


class PostgresStateStore:
    """The `StateStore` protocol over the functions above, one transaction per call."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        trust_caller_clock: bool = False,
    ) -> None:
        self._factory = session_factory
        self._trust_caller_clock = trust_caller_clock

    def owns_sessions(self, session_factory: async_sessionmaker[AsyncSession]) -> bool:
        """Whether journal claims use the host's actual transaction owner."""
        return self._factory is session_factory

    def _clock(self, now: datetime) -> Clock:
        return fixed_clock(now) if self._trust_caller_clock else database_clock

    @asynccontextmanager
    async def _tx(self) -> AsyncIterator[AsyncSession]:
        async with self._factory() as session, session.begin():
            yield session

    async def put_config_revision(self, revision: ConfigRevision) -> ConfigRevision:
        async with self._tx() as session:
            return await put_config_revision(session, revision)

    async def get_config_revision(self, channel: ChannelRef, local: int) -> ConfigRevision | None:
        async with self._tx() as session:
            return await get_config_revision(session, channel, local)

    async def latest_config_revision(self, channel: ChannelRef) -> ConfigRevision | None:
        async with self._tx() as session:
            return await latest_config_revision(session, channel)

    async def get_binding(
        self, slot: Slot, *, include_released: bool = False
    ) -> BindingContract | None:
        async with self._tx() as session:
            return await get_binding(session, slot, include_released=include_released)

    async def put_binding(
        self, binding: BindingContract, *, expected_generation: int
    ) -> BindingContract:
        async with self._tx() as session:
            return await put_binding(session, binding, expected_generation=expected_generation)

    async def begin_operation(
        self,
        scope: Scope,
        *,
        key: str,
        request_digest: str,
        operation_id: str,
        now: datetime,
        slot: Slot | None = None,
    ) -> Begun:
        async with self._tx() as session:
            return await begin_operation(
                session,
                scope,
                key=key,
                request_digest=request_digest,
                operation_id=operation_id,
                now=now,
                slot=slot,
            )

    async def get_operation(self, scope: Scope, key: str) -> OperationRecord | None:
        async with self._tx() as session:
            return await get_operation(session, scope, key)

    async def claim_send(
        self, scope: Scope, key: str, *, now: datetime, fence: Lease | None
    ) -> OperationRecord:
        async with self._tx() as session:
            return await claim_send(
                session, scope, key, now=now, clock=self._clock(now), fence=fence
            )

    async def advance_operation(
        self,
        scope: Scope,
        key: str,
        status: OperationStatus,
        *,
        now: datetime,
        fence: Lease | None,
        resource: ResourceRef | None = None,
        result: Mapping[str, JsonValue] | None = None,
        expected_status: OperationStatus | None = None,
        expected_updated_at: datetime | None = None,
    ) -> OperationRecord:
        async with self._tx() as session:
            return await advance_operation(
                session,
                scope,
                key,
                status,
                now=now,
                clock=self._clock(now),
                fence=fence,
                resource=resource,
                result=result,
                expected_status=expected_status,
                expected_updated_at=expected_updated_at,
            )

    async def acquire_lease(
        self, slot: Slot, *, holder: str, turn_id: str, now: datetime, ttl: timedelta
    ) -> Lease:
        async with self._tx() as session:
            return await acquire_lease(
                session, slot, holder=holder, turn_id=turn_id, clock=self._clock(now), ttl=ttl
            )

    async def renew_lease(self, lease: Lease, *, now: datetime, ttl: timedelta) -> Lease:
        async with self._tx() as session:
            return await renew_lease(session, lease, clock=self._clock(now), ttl=ttl)

    async def release_lease(self, lease: Lease) -> None:
        async with self._tx() as session:
            await release_lease(session, lease)

    async def append_events(
        self,
        session: ResourceRef,
        entries: Sequence[JournalEntry],
        *,
        fence: Lease,
        cursor: str,
        now: datetime,
    ) -> JournalAppend:
        async with self._tx() as db:
            return await append_events(
                db, session, entries, fence=fence, cursor=cursor, now=now, clock=self._clock(now)
            )

    async def read_events(
        self, session_id: str, *, after: int = -1, limit: int = 1000
    ) -> Sequence[Event]:
        async with self._tx() as session:
            return await read_events(session, session_id, after=after, limit=limit)

    async def projection(self, session_id: str) -> ProjectionSnapshot | None:
        async with self._tx() as session:
            return await projection(session, session_id)

    async def record_usage(
        self, binding_id: str, observation: ObservationContract
    ) -> OutboxRow | None:
        async with self._tx() as session:
            return await record_usage(session, binding_id, observation)

    async def pending_outbox(self, *, limit: int = 100) -> Sequence[OutboxRow]:
        async with self._tx() as session:
            return await pending_outbox(session, limit=limit)

    async def mark_outbox_applied(self, row: OutboxRow) -> bool:
        async with self._tx() as session:
            return await mark_outbox_applied(session, row)


async def next_config_local(session: AsyncSession, channel: ChannelRef) -> int:
    """Allocate under the caller's existing tenant policy write fence."""
    latest = await session.scalar(
        select(func.max(ChannelConfigRevision.local)).where(*_channel_where(channel))
    )
    return int(latest or 0) + 1


async def effective_revision(
    session: AsyncSession,
    channel: ChannelRef,
    digest: str,
    origin: str,
    *,
    agent_revision: AgentBackendRevision | None = None,
    thread_id: str | None = None,
) -> ConfigRevision | None:
    reference = _agent_backend_reference(channel, origin, agent_revision, thread_id)
    body = await session.scalar(
        select(ChannelConfigRevision.revision)
        .where(
            *_channel_where(channel),
            ChannelConfigRevision.origin == origin,
            ChannelConfigRevision.digest == digest,
            ChannelConfigRevision.agent_backend_ref == reference
            if reference is not None
            else ChannelConfigRevision.agent_backend_ref.is_(None),
        )
        .order_by(ChannelConfigRevision.local.desc())
        .limit(1)
    )
    return ConfigRevision.model_validate(body) if body is not None else None


async def put_step_revision(
    session: AsyncSession, lane: ConfigRevision, selection: ResolvedBackend
) -> ConfigRevision:
    """A workflow step's own model on its lane's revision `lane`: a revision of its own,
    found again by content. It keeps an agent's or a conversation's association, so
    preparation recovers the same agent revision; a channel pin's is stored as `step`,
    which never reads as the channel's pin. Allocate under the policy write fence."""
    channel = lane.channel
    row = (
        await session.execute(
            select(ChannelConfigRevision.origin, ChannelConfigRevision.agent_backend_ref).where(
                *_channel_where(channel), ChannelConfigRevision.local == lane.local
            )
        )
    ).one_or_none()
    origin, reference = (
        tuple(row)
        if row is not None and row[0] in ("agent", "thread")
        else (
            "step",
            None,
        )
    )
    digest = selection.content_digest()
    for _ in range(3):
        body = await session.scalar(
            select(ChannelConfigRevision.revision)
            .where(
                *_channel_where(channel),
                ChannelConfigRevision.origin == origin,
                ChannelConfigRevision.digest == digest,
                ChannelConfigRevision.agent_backend_ref == reference
                if reference is not None
                else ChannelConfigRevision.agent_backend_ref.is_(None),
            )
            .order_by(ChannelConfigRevision.local.desc())
            .limit(1)
        )
        if body is not None:
            return ConfigRevision.model_validate(body)
        revision = ConfigRevision.create(
            channel, await next_config_local(session, channel), selection
        )
        inserted = await session.scalar(
            insert(ChannelConfigRevision)
            .values(
                tenant_id=_tenant(channel.tenant_id),
                platform=channel.platform,
                channel_id=channel.channel_id,
                local=revision.local,
                digest=revision.digest,
                revision=_json(revision),
                origin=origin,
                agent_backend_ref=reference,
            )
            .on_conflict_do_nothing()
            .returning(ChannelConfigRevision.local)
        )
        if inserted is not None:
            return revision
    raise ConfigRevisionConflict(channel.channel_id, lane.local)


async def config_origin(session: AsyncSession, channel: ChannelRef, local: int) -> str | None:
    return await session.scalar(
        select(ChannelConfigRevision.origin).where(
            *_channel_where(channel), ChannelConfigRevision.local == local
        )
    )


async def config_agent_id(
    session: AsyncSession, channel: ChannelRef, local: int
) -> uuid.UUID | None:
    """The agent an `agent` or `thread` revision was made for, else None."""
    raw = await session.scalar(
        select(ChannelConfigRevision.agent_backend_ref).where(
            *_channel_where(channel),
            ChannelConfigRevision.local == local,
            ChannelConfigRevision.origin.in_(("agent", "thread")),
        )
    )
    if not isinstance(raw, list) or not raw:
        return None
    try:
        return uuid.UUID(str(cast(list[JsonValue], raw)[0]))
    except ValueError:
        return None


async def config_thread_pin(
    session: AsyncSession, channel: ChannelRef, local: int
) -> tuple[str, str] | None:
    """The conversation and revision digest a `thread` revision was made with, else None."""
    raw = await session.scalar(
        select(ChannelConfigRevision.agent_backend_ref).where(
            *_channel_where(channel),
            ChannelConfigRevision.local == local,
            ChannelConfigRevision.origin == "thread",
        )
    )
    if not isinstance(raw, list) or len(cast(list[JsonValue], raw)) != 4:
        return None
    thread_id, digest = cast(list[JsonValue], raw)[2:]
    return (thread_id, digest) if isinstance(thread_id, str) and isinstance(digest, str) else None


async def get_config_agent_revision(
    session: AsyncSession, revision: ConfigRevision, *, agent_id: uuid.UUID
) -> AgentBackendRevision | None:
    """Recover the agent backend revision retained with this effective revision.

    A conversation's model choice (origin `thread`) recovers that conversation's
    revision, only while it is still the one the revision was made with."""
    statement = select(ChannelConfigRevision.agent_backend_ref).where(
        *_channel_where(revision.channel),
        ChannelConfigRevision.local == revision.local,
        ChannelConfigRevision.origin.in_(("agent", "thread")),
    )
    raw = (await read_persisted_columns(session, statement)).scalar_one_or_none()
    if raw is None:
        return None
    thread: tuple[str, str] | None = None
    try:
        if isinstance(raw, list) and len(cast(list[JsonValue], raw)) == 4:
            identity, local, *pinned = TypeAdapter(
                tuple[uuid.UUID, Annotated[int, Field(gt=0, strict=True)], str, str]
            ).validate_python(raw)
            thread = (pinned[0], pinned[1])
        else:
            identity, local = TypeAdapter(
                tuple[uuid.UUID, Annotated[int, Field(gt=0, strict=True)]]
            ).validate_python(raw)
    except ValueError:
        raise ScopeViolation(
            revision.channel.channel_id, "invalid agent backend association"
        ) from None
    if identity != agent_id:
        raise ScopeViolation(revision.channel.channel_id, "foreign agent backend association")
    if thread is not None:
        consent = await thread_models.get_thread_consent(
            session,
            tenant_id=_tenant(revision.channel.tenant_id),
            platform=revision.channel.platform,
            thread_id=thread[0],
            agent_id=identity,
        )
        if consent is None or consent.digest != thread[1]:
            raise ScopeViolation(revision.channel.channel_id, "missing original backend revision")
        return consent
    retained = await agent_backends.current(
        session, _tenant(revision.channel.tenant_id), identity, local=local, persisted=True
    )
    if retained is None:
        raise ScopeViolation(revision.channel.channel_id, "missing original backend revision")
    return retained


async def put_agent_config_revision(
    session: AsyncSession, revision: ConfigRevision, *, retained: AgentBackendRevision | None
) -> ConfigRevision:
    """Re-put an agent's revision under the association admission stored it with.

    Admission reports a conversation's model choice (stored as `thread`) as the
    agent's own, so its thread comes from the row: re-put as `agent`, it conflicts.
    `retained` is `get_config_agent_revision`'s; None for a record born on its provider.
    """
    pin = await config_thread_pin(session, revision.channel, revision.local)
    return await put_config_revision(
        session,
        revision,
        origin="agent" if pin is None else "thread",
        agent_revision=retained,
        thread_id=None if pin is None else pin[0],
    )


async def shared_thread_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID | None = None
) -> list[tuple[uuid.UUID, str, str, str]]:
    """(tenant, platform, channel, thread) of every shared slot, or one tenant's."""
    slot = ProviderBindingSlot
    stmt = select(slot.tenant_id, slot.platform, slot.channel_id, slot.thread_id).where(
        slot.account_id.is_(None)
    )
    if tenant_id is not None:
        stmt = stmt.where(slot.tenant_id == tenant_id)
    return list((await session.execute(stmt)).tuples())


async def recent_shared_chat_threads(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    since: datetime,
    owners: set[str],
) -> set[tuple[str, str, str]]:
    """Recent shared chat rows for one answering agent."""
    rows = await session.execute(
        select(ThreadSession.platform, ThreadSession.channel_id, ThreadSession.thread_id).where(
            ThreadSession.tenant_id == tenant_id,
            ThreadSession.ma_agent_id == agent_id,
            ThreadSession.last_turn_at >= since,
            (
                ThreadSession.account_id.is_(None)
                | ThreadSession.account_id.cast(String).in_(owners)
            ),
        )
    )
    return {
        (platform, channel_id, thread_id)
        for platform, channel_id, thread_id in rows.tuples()
        if channel_id is not None
    }


async def recent_shared_bindings(
    session: AsyncSession, *, tenant_id: uuid.UUID, since: datetime
) -> list[BindingContract]:
    """Current shared provider bindings with a recent journaled session."""
    rows = await session.scalars(
        select(ProviderBinding.binding)
        .join(
            ProviderBindingSlot,
            and_(
                ProviderBindingSlot.binding_id == ProviderBinding.binding_id,
                ProviderBindingSlot.generation == ProviderBinding.generation,
            ),
        )
        .join(JournalSession, JournalSession.binding_id == ProviderBinding.binding_id)
        .where(
            ProviderBindingSlot.tenant_id == tenant_id,
            ProviderBindingSlot.account_id.is_(None),
            JournalSession.session_id == ProviderBinding.binding["native_refs"]["session"].astext,
            JournalSession.last_appended_at >= since,
        )
    )
    bindings = [BindingContract.model_validate(body) for body in rows]
    return [binding for binding in bindings if not is_released(binding)]
