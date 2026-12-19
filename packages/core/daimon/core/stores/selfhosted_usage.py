"""Host billing admission and receipt context in the durable operation store.

These are local accounting operations, not provider send operations. A frozen
admission is committed before model I/O. The first receipt association retains
that snapshot across corrections without modifying the native usage DTO.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from daimon.core._models import (
    AccountingOutbox,
    JournalSession,
    MuxOperation,
    ProviderBinding,
    UsageObservation,
)
from daimon.core.stores.selfhosted_catalog import setup_tenant_ids
from mux.contracts.ids import ModelRef, ResourceRef
from mux.contracts.receipts import Operation
from mux.contracts.usage import UsageObservation as ObservedUsage
from mux.errors import ScopeViolation
from mux.state.operations import OperationRecord
from mux.state.usage_ledger import AppliedUsage, OutboxRow
from pydantic import JsonValue
from sqlalchemy import and_, delete, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

#: A receipt's mark that its request's measured cost is in its conversation's.
COUNTED = "counted_in_conversation"

#: A receipt's mark that the harness closed its request as `usage_unavailable` with an
#: estimate (its token counts): the harness reports the usage later, that estimate or the
#: gateway's record.
CLOSED = "closed_with_estimate"


def context_key(kind: str, binding_id: str, identity: str) -> str:
    digest = hashlib.sha256(json.dumps([binding_id, identity]).encode()).hexdigest()
    return f"selfhosted-billing:{kind}:{digest}"


def context_account(binding_id: str) -> str:
    return f"selfhosted-billing:{binding_id}"


async def check_session(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, native: ResourceRef
) -> None:
    if (
        native.kind != "session"
        or native.provider != "selfhosted"
        or native.tenant_id != str(tenant_id)
    ):
        raise ScopeViolation(native.id, "billing requires the authorized selfhosted session")
    provider_binding = select(ProviderBinding.binding_id).where(
        ProviderBinding.tenant_id == tenant_id,
        ProviderBinding.provider == "selfhosted",
        ProviderBinding.binding["native_refs"]["session"].astext == native.id,
    )
    owner = await session.scalar(
        select(JournalSession.session_id).where(
            JournalSession.tenant_id == tenant_id,
            JournalSession.binding_id == binding_id,
            JournalSession.session_id == native.id,
            JournalSession.binding_id.in_(provider_binding),
        )
    )
    if owner is None:
        raise ScopeViolation(native.id, "billing session differs from its tenant binding")


async def read_context(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, key: str, lock: bool = False
) -> dict[str, JsonValue] | None:
    query = select(MuxOperation.record).where(
        MuxOperation.tenant_id == tenant_id,
        MuxOperation.account_id == context_account(binding_id),
        MuxOperation.key == key,
    )
    body = await session.scalar(query.with_for_update() if lock else query)
    if body is None:
        return None
    return dict(OperationRecord.model_validate(body).result)


async def recorded_model(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, observation_id: str
) -> ModelRef | None:
    """Lock the observation and recover identity without consulting tariff context."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"mux.usage\x1f{binding_id}\x1f{observation_id}"},
    )
    body = await session.scalar(
        select(UsageObservation.applied)
        .where(
            UsageObservation.tenant_id == tenant_id,
            UsageObservation.binding_id == binding_id,
            UsageObservation.observation_id == observation_id,
        )
        .order_by(UsageObservation.revision.desc())
        .limit(1)
    )
    return AppliedUsage.model_validate(body).observation.model if body is not None else None


async def create_context(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    key: str,
    value: dict[str, JsonValue],
) -> dict[str, JsonValue]:
    """First writer wins; frozen admission/receipt identity is never replaced."""
    now = datetime.now(UTC)
    record = OperationRecord(
        tenant_id=str(tenant_id),
        account_id=context_account(binding_id),
        principal_id="host:selfhosted-billing",
        operation=Operation(
            id=key, key=key, request_digest=key, status="processed", created_at=now, updated_at=now
        ),
        result=value,
    )
    await session.execute(
        insert(MuxOperation)
        .values(
            tenant_id=tenant_id,
            account_id=record.account_id,
            key=key,
            principal_id=record.principal_id,
            status="processed",
            record=record.model_dump(mode="json"),
            updated_at=now,
        )
        .on_conflict_do_nothing()
    )
    result = await read_context(
        session, tenant_id=tenant_id, binding_id=binding_id, key=key, lock=True
    )
    assert result is not None
    return result


async def adopt_admission(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    key: str,
    observation_id: str,
    admission: dict[str, JsonValue],
    deployment: str,
    model: ModelRef,
    earliest_observed_at: datetime,
) -> dict[str, JsonValue]:
    """Associate an unpriced receipt once, before any settlement.

    Only host accounting model aliases in unclaimed rows are normalised. Token
    counts, native meters and source aliases remain intact. The caller validates
    the existing admission against the receipt before entering this transition.
    """
    original = await read_context(
        session, tenant_id=tenant_id, binding_id=binding_id, key=key, lock=True
    )
    if original is None:
        raise ValueError("receipt context must exist before admission adoption")
    if original.get("admission") is not None or original.get("invalid_context") is not None:
        return original
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"mux.usage\x1f{binding_id}\x1f{observation_id}"},
    )
    # Match the accounting producer's lock order before examining its rows.
    from daimon.core.stores.accounting_outbox import lock_provider_billing

    await lock_provider_billing(session, binding_id)
    outbox = list(
        await session.scalars(
            select(AccountingOutbox).where(
                AccountingOutbox.tenant_id == tenant_id,
                AccountingOutbox.binding_id == binding_id,
                AccountingOutbox.observation_id == observation_id,
            )
        )
    )
    observations = list(
        await session.scalars(
            select(UsageObservation).where(
                UsageObservation.tenant_id == tenant_id,
                UsageObservation.binding_id == binding_id,
                UsageObservation.observation_id == observation_id,
            )
        )
    )
    saved_outbox = [OutboxRow.model_validate(row.row) for row in outbox]
    saved_usage = [AppliedUsage.model_validate(row.applied) for row in observations]
    if any(row.applied_at is not None for row in outbox) or any(
        value.observation.observed_at < earliest_observed_at
        or (
            value.observation.model is not None
            and value.observation.model
            not in (model, ModelRef(provider="selfhosted", id=deployment))
        )
        for value in [*saved_outbox, *saved_usage]
    ):
        raise ValueError("admission cannot replace a settled or unrelated billing identity")
    for row, value in zip(outbox, saved_outbox, strict=True):
        row.row = value.model_copy(
            update={"observation": value.observation.model_copy(update={"model": model})}
        ).model_dump(mode="json")
    for usage_row, usage in zip(observations, saved_usage, strict=True):
        usage_row.applied = usage.model_copy(
            update={"observation": usage.observation.model_copy(update={"model": model})}
        ).model_dump(mode="json")
    body = await session.scalar(
        select(MuxOperation.record).where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == context_account(binding_id),
            MuxOperation.key == key,
        )
    )
    record = OperationRecord.model_validate(body)
    result: dict[str, JsonValue] = {**original, "admission": admission}
    await session.execute(
        update(MuxOperation)
        .where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == context_account(binding_id),
            MuxOperation.key == key,
        )
        .values(record=record.model_copy(update={"result": result}).model_dump(mode="json"))
    )
    await session.flush()
    return result


async def note_pending_reason(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    key: str,
    revision: int,
    reason: str | None,
    native_model: ModelRef | None,
    counted: bool = False,
) -> None:
    """Save revision status and source aliases without replacing the admitted tariff, and
    once `counted`, that the request's measured cost is in its conversation's."""
    query = select(MuxOperation.record).where(
        MuxOperation.tenant_id == tenant_id,
        MuxOperation.account_id == context_account(binding_id),
        MuxOperation.key == key,
    )
    body = await session.scalar(query.with_for_update())
    if body is None:
        raise ValueError("receipt context must be saved before its pending reason")
    try:
        record = OperationRecord.model_validate(body)
    except ValueError:
        now = datetime.now(UTC)
        record = OperationRecord(
            tenant_id=str(tenant_id),
            account_id=context_account(binding_id),
            principal_id="host:selfhosted-billing",
            operation=Operation(
                id=key,
                key=key,
                request_digest=key,
                status="processed",
                created_at=now,
                updated_at=now,
            ),
            result={"invalid_context": body},
        )
    prior = record.result.get("pending_reasons")
    reasons: dict[str, JsonValue] = dict(prior) if isinstance(prior, dict) else {}
    reasons[str(revision)] = reason
    prior_models = record.result.get("native_models")
    models: dict[str, JsonValue] = dict(prior_models) if isinstance(prior_models, dict) else {}
    models.setdefault(
        str(revision), native_model.model_dump(mode="json") if native_model is not None else None
    )
    result: dict[str, JsonValue] = {
        **record.result,
        "pending_reasons": reasons,
        "native_models": models,
        **({COUNTED: True} if counted else {}),
    }
    record = record.model_copy(update={"result": result})
    await session.execute(
        update(MuxOperation)
        .where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == context_account(binding_id),
            MuxOperation.key == key,
        )
        .values(record=record.model_dump(mode="json"))
    )


def _counts(value: object) -> dict[str, int] | None:
    if not isinstance(value, dict):
        return None
    counts = cast(dict[str, object], value)
    found = {name: counts.get(name) for name in ("input_tokens", "output_tokens")}
    if not all(type(count) is int and count >= 0 for count in found.values()):
        return None
    return cast(dict[str, int], found)


def closed_estimate(usage: ObservedUsage) -> dict[str, int] | None:
    """The estimate a `usage_unavailable` closure carries; None for any other revision."""
    if usage.native_meter.get("kind") != "usage_unavailable":
        return None
    return _counts(usage.native_meter.get("estimate"))


async def note_closed(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    key: str,
    estimate: dict[str, int],
) -> None:
    """Mark a receipt `CLOSED` with its estimate; a damaged receipt is left as it is."""
    await create_context(
        session, tenant_id=tenant_id, binding_id=binding_id, key=key, value={"admission": None}
    )
    where = (
        MuxOperation.tenant_id == tenant_id,
        MuxOperation.account_id == context_account(binding_id),
        MuxOperation.key == key,
    )
    try:
        record = OperationRecord.model_validate(
            await session.scalar(select(MuxOperation.record).where(*where))
        )
    except ValueError:
        return
    result: dict[str, JsonValue] = {**record.result, CLOSED: dict(estimate)}
    await session.execute(
        update(MuxOperation)
        .where(*where)
        .values(record=record.model_copy(update={"result": result}).model_dump(mode="json"))
    )


async def closed(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, request_id: str
) -> dict[str, int] | None:
    """The estimate the harness closed a request with (`CLOSED`), or None."""
    found = await read_context(
        session,
        tenant_id=tenant_id,
        binding_id=binding_id,
        key=context_key("receipt", binding_id, request_id),
    )
    return None if found is None else _counts(found.get(CLOSED))


async def replay_cursor(session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str) -> int:
    value = await read_context(
        session,
        tenant_id=tenant_id,
        binding_id=binding_id,
        key=context_key("replay", binding_id, "cursor"),
    )
    cursor = value.get("seq", 0) if value is not None else 0
    if not isinstance(cursor, int) or cursor < 0:
        raise ValueError("invalid self-hosted replay cursor")
    return cursor


async def advance_replay_cursor(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, seq: int
) -> None:
    """Advance only after every receipt through seq has been durably recorded."""
    key = context_key("replay", binding_id, "cursor")
    await create_context(
        session, tenant_id=tenant_id, binding_id=binding_id, key=key, value={"seq": 0}
    )
    current = await replay_cursor(session, tenant_id=tenant_id, binding_id=binding_id)
    if seq <= current:
        return
    body = await session.scalar(
        select(MuxOperation.record).where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == context_account(binding_id),
            MuxOperation.key == key,
        )
    )
    record = OperationRecord.model_validate(body)
    await session.execute(
        update(MuxOperation)
        .where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == context_account(binding_id),
            MuxOperation.key == key,
        )
        .values(record=record.model_copy(update={"result": {"seq": seq}}).model_dump(mode="json"))
    )


#: The `operation` account of the marks of sessions a reply could not read to their end,
#: one per binding (keyed by its id): found by primary key for each self-hosted team.
UNREAD_TAILS = "selfhosted-billing:unread-tails"

#: The account of the marks of unmeasured requests no person pays for, keyed by request id.
UNMEASURED_EXEMPT = "selfhosted-billing:unmeasured-exempt"


async def note_unread_tail(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    binding_id: str,
    native: ResourceRef,
    platform_user_id: str | None,
    channel_id: str | None,
    at: datetime,
) -> None:
    """Mark the binding's session as read short of its end (a reply's last read or its
    cancel failed), so the scheduler reads it on; the newest mark wins."""
    await _put_mark(
        session,
        tenant_id=tenant_id,
        account=UNREAD_TAILS,
        key=binding_id,
        result={
            "binding_id": binding_id,
            "session": native.model_dump(mode="json"),
            "platform_user_id": platform_user_id,
            "channel_id": channel_id,
            "at": at.isoformat(),
        },
    )


def awaits_record(usage: ObservedUsage) -> bool:
    """An estimate naming the generation its gateway records: the harness asks for that
    record for about a day, and a revision measuring it replaces the estimate."""
    return usage.estimated and isinstance(usage.native_meter.get("generation_id"), str)


async def note_unmeasured_exempt(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, request: ObservedUsage
) -> None:
    """Mark a request no person pays for as still unmeasured, or billed by an estimate
    that awaits its record (`awaits_record`): it writes no usage row, so this lists it for
    the scheduler (`awaited_usage`) as a paid one's row does."""
    await _put_mark(
        session,
        tenant_id=tenant_id,
        account=UNMEASURED_EXEMPT,
        key=request.id,
        result={
            "binding_id": binding_id,
            "request_id": request.id,
            "session": request.session.model_dump(mode="json"),
            "at": request.observed_at.isoformat(),
            "estimated": request.estimated,
        },
    )


async def clear_unmeasured_exempt(
    session: AsyncSession, *, tenant_id: uuid.UUID, request_id: str
) -> None:
    """Drop a request's unmeasured mark: it was measured, or is read no more."""
    await session.execute(
        delete(MuxOperation).where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == UNMEASURED_EXEMPT,
            MuxOperation.key == request_id,
        )
    )


async def _put_mark(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account: str,
    key: str,
    result: dict[str, JsonValue],
) -> None:
    now = datetime.now(UTC)
    record = OperationRecord(
        tenant_id=str(tenant_id),
        account_id=account,
        principal_id="host:selfhosted-billing",
        operation=Operation(
            id=key, key=key, request_digest=key, status="processed", created_at=now, updated_at=now
        ),
        result=result,
    )
    values = {"record": record.model_dump(mode="json"), "updated_at": now}
    await session.execute(
        insert(MuxOperation)
        .values(
            tenant_id=tenant_id,
            account_id=account,
            key=key,
            principal_id=record.principal_id,
            status="processed",
            **values,
        )
        .on_conflict_do_update(index_elements=["tenant_id", "account_id", "key"], set_=values)
    )


async def clear_unread_tail(
    session: AsyncSession, *, tenant_id: uuid.UUID, binding_id: str, at: datetime
) -> None:
    """Drop the mark of a tail read to its end, unless a later reply marked it again."""
    await session.execute(
        delete(MuxOperation).where(
            MuxOperation.tenant_id == tenant_id,
            MuxOperation.account_id == UNREAD_TAILS,
            MuxOperation.key == binding_id,
            MuxOperation.record["result"]["at"].astext == at.isoformat(),
        )
    )


@dataclass(frozen=True)
class AwaitedUsage:
    """A self-hosted binding the scheduler reads on: its newest request whose usage is
    still unknown, its newest billed by an estimate that awaits its record (`estimated`), a
    request no person pays for still unmeasured, or (`request_id` None) its session's tail
    a reply could not read. `observation` is a paid request's newest revision."""

    tenant_id: uuid.UUID
    binding_id: str
    request_id: str | None
    session: ResourceRef
    seen_at: datetime
    platform_user_id: str | None
    channel_id: str | None
    estimated: bool = False
    observation: ObservedUsage | None = None


async def awaited_usage(
    session: AsyncSession, *, seen_since: datetime, estimated_since: datetime, limit: int
) -> list[AwaitedUsage]:
    """One per self-hosted binding with a request seen since `seen_since` whose newest
    revision is still unknown and unbilled (its newest such request), one more for its
    newest whose newest revision is a billed estimate awaiting its record, seen since
    `estimated_since`, and each unread tail and unmeasured exempt request marked since
    (an estimated one since `estimated_since`); newest first."""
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
    seen = UsageObservation.observed_at
    observed = AccountingOutbox.row["observation"]
    estimated = observed["estimated"].astext == "true"
    newest = (
        select(
            AccountingOutbox.tenant_id,
            AccountingOutbox.row,
            AccountingOutbox.platform_user_id,
            AccountingOutbox.channel_id,
            seen.label("seen_at"),
            estimated.label("estimated"),
        )
        .join(
            UsageObservation,
            and_(
                UsageObservation.tenant_id == AccountingOutbox.tenant_id,
                UsageObservation.binding_id == AccountingOutbox.binding_id,
                UsageObservation.observation_id == AccountingOutbox.observation_id,
                UsageObservation.revision == AccountingOutbox.revision,
            ),
        )
        .where(
            UsageObservation.provider == "selfhosted",
            seen >= seen_since,
            or_(
                and_(
                    AccountingOutbox.applied_at.is_(None),
                    observed["completeness"].astext == "unknown",
                ),
                and_(
                    AccountingOutbox.applied_at.is_not(None),
                    estimated,
                    observed["native_meter"]["generation_id"].astext.is_not(None),
                    seen >= estimated_since,
                ),
            ),
            ~superseded,
        )
        .distinct(AccountingOutbox.binding_id, estimated)
        .order_by(AccountingOutbox.binding_id, estimated, seen.desc())
        .subquery()
    )
    rows = await session.execute(select(newest).order_by(newest.c.seen_at.desc()).limit(limit))
    found: list[AwaitedUsage] = []
    for each in rows:
        row = OutboxRow.model_validate(each.row)
        found.append(
            AwaitedUsage(
                tenant_id=each.tenant_id,
                binding_id=row.binding_id,
                request_id=row.observation.id,
                session=row.observation.session,
                seen_at=row.observation.observed_at,
                platform_user_id=each.platform_user_id,
                channel_id=each.channel_id,
                estimated=bool(each.estimated),
                observation=row.observation,
            )
        )
    tails = await session.scalars(
        select(MuxOperation.record)
        .where(
            MuxOperation.tenant_id.in_(setup_tenant_ids()),
            MuxOperation.account_id.in_((UNREAD_TAILS, UNMEASURED_EXEMPT)),
            MuxOperation.updated_at >= seen_since,
            or_(
                MuxOperation.record["result"]["estimated"].astext.is_distinct_from("true"),
                MuxOperation.updated_at >= estimated_since,
            ),
        )
        .order_by(MuxOperation.updated_at.desc())
        .limit(limit)
    )
    for body in tails:
        record = OperationRecord.model_validate(body)
        tail = record.result
        found.append(
            AwaitedUsage(
                tenant_id=uuid.UUID(record.tenant_id),
                binding_id=str(tail["binding_id"]),
                request_id=_text(tail.get("request_id")),
                session=ResourceRef.model_validate(tail["session"]),
                seen_at=datetime.fromisoformat(str(tail["at"])),
                platform_user_id=_text(tail.get("platform_user_id")),
                channel_id=_text(tail.get("channel_id")),
                estimated=tail.get("estimated") is True,
            )
        )
    return sorted(found, key=lambda each: each.seen_at, reverse=True)[:limit]


def _text(value: JsonValue) -> str | None:
    return value if isinstance(value, str) else None
