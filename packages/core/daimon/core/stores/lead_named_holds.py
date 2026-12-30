"""Private delivery queue for named held mail. Ordinary intake readers never query it."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final
from uuid import UUID, uuid4

import structlog
from daimon.core._models import LeadNamedHold
from daimon.core.erasure import (
    PURGE_ATTEMPTS,
    PURGE_LOCK_TIMEOUT,
    retryable_purge_error,
    set_purge_lock_timeout,
)
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.tenants import live_tenant_ids
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

# Reclaim inside the platform's short nonce deduplication window when a
# process dies after an unconfirmed outbound request.
STALE = timedelta(minutes=2)
MAX_ATTEMPTS = 5
SETTLE_LOCK_RETRY_S = 0.1
log = structlog.get_logger()
REFUSAL_REASONS = frozenset(
    {
        "Discord could not deliver a private message",
        "Recipient is unavailable",
        "Private message did not arrive after five tries",
        "Private message delivery could not be confirmed",
        "Private message blocked by delivery policy",
    }
)


class Condition(StrEnum):
    DELIVERED = "delivered"
    TEMPORARY_FAILURE = "temporary_failure"
    PERMANENT_FAILURE = "permanent_failure"
    POLICY_BLOCKED = "policy_blocked"
    WORKER_STOPPING = "worker_stopping"
    NO_LONGER_ELIGIBLE = "no_longer_eligible"
    ATTEMPTS_EXHAUSTED = "attempts_exhausted"


class Outcome(StrEnum):
    SENT = "sent"
    RETRY = "retry"
    REFUSED = "refused"
    GIVE_BACK = "give_back"


# Every delivery condition has one outcome. The caller supplies a fixed refusal
# reason for permanent failures; the other rows use the reasons below.
OUTCOME_BY_CONDITION: Final = {
    Condition.DELIVERED: Outcome.SENT,
    Condition.TEMPORARY_FAILURE: Outcome.RETRY,
    Condition.PERMANENT_FAILURE: Outcome.REFUSED,
    Condition.POLICY_BLOCKED: Outcome.REFUSED,
    Condition.WORKER_STOPPING: Outcome.GIVE_BACK,
    Condition.NO_LONGER_ELIGIBLE: Outcome.GIVE_BACK,
    Condition.ATTEMPTS_EXHAUSTED: Outcome.REFUSED,
}


def live_hold(now: datetime) -> ColumnElement[bool]:
    """The single visibility rule for delivery reads of held mail."""
    return LeadNamedHold.expires_at > now


def may_send(row: LeadNamedHold, person: str, now: datetime, attempts: int) -> bool:
    """A named, live hold with an attempt still within the limit."""
    return person in row.recipient_ids and row.expires_at > now and 0 < attempts <= MAX_ATTEMPTS


def claim_clock(delivery: dict[str, str | int]) -> datetime:
    """The latest claim or send-entry time; a new send restarts stale recovery."""
    return datetime.fromisoformat(str(delivery["at"]))


def call_entered(delivery: dict[str, str | int]) -> bool:
    """Older in-flight rows used `started`; unknown old rows may have sent."""
    return bool(delivery.get("entered", delivery.get("started", True)))


@dataclass(frozen=True)
class Claim:
    tenant_id: UUID
    digest: str
    guild_id: str
    recipient: str
    sealed_link: bytes
    token: str
    nonce: str
    previous: dict[str, str | int]


async def due(
    sessions: async_sessionmaker[AsyncSession], now: datetime
) -> list[tuple[UUID, str, str]]:
    async with sessions() as session:
        rows = (
            await session.execute(
                select(
                    LeadNamedHold.tenant_id,
                    LeadNamedHold.source_digest,
                    LeadNamedHold.recipient_ids,
                    LeadNamedHold.deliveries,
                )
                .where(
                    live_hold(now),
                    LeadNamedHold.tenant_id.in_(live_tenant_ids()),
                )
                .order_by(LeadNamedHold.created_at)
            )
        ).all()
    return [
        (tenant_id, digest, person)
        for tenant_id, digest, recipients, deliveries in rows
        for person in recipients
        if deliveries.get(person, {}).get("state") not in ("sent", "refused")
        and (
            deliveries.get(person, {}).get("state") != "sending"
            or claim_clock(deliveries[person]) <= now - STALE
        )
    ]


async def claim(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    digest: str,
    person: str,
    now: datetime,
    retry_after: timedelta = timedelta(minutes=1),
) -> Claim | None:
    async with sessions() as session, session.begin():
        row = await session.scalar(
            select(LeadNamedHold)
            .where(
                LeadNamedHold.tenant_id == tenant_id,
                LeadNamedHold.source_digest == digest,
                live_hold(now),
                LeadNamedHold.tenant_id.in_(live_tenant_ids()),
            )
            .with_for_update(skip_locked=True)
        )
        if row is None:
            return None
        state = row.deliveries.get(person, {})
        if state.get("state") in ("sent", "refused"):
            return None
        if state.get("state") == "sending" and claim_clock(state) > now - STALE:
            return None
        if state.get("state") == "sending" and not call_entered(state):
            # A process lost this claim before its outbound call. It did not
            # consume an attempt; the old nonce remains available to retry.
            state = {
                "state": "retry",
                "at": (now - retry_after).isoformat(),
                "attempts": int(state.get("attempts", 0)),
                "nonce": str(state["nonce"]),
            }
        if state.get("state") == "retry" and claim_clock(state) > now - retry_after:
            return None
        attempts = int(state.get("attempts", 0))
        if state.get("state") == "sending" and attempts >= MAX_ATTEMPTS:
            _refuse(row, person, now, "Private message delivery could not be confirmed")
            return None
        if not may_send(row, person, now, attempts + 1):
            return None
        token = str(uuid4())
        nonce = state.get("nonce") or str(uuid4().int & ((1 << 64) - 1))
        row.deliveries = {
            **row.deliveries,
            person: {
                "state": "sending",
                "at": now.isoformat(),
                "token": token,
                "nonce": nonce,
                "attempts": attempts,
                "marked": False,
                "entered": False,
            },
        }
        return Claim(
            tenant_id,
            digest,
            row.guild_id,
            person,
            row.encrypted_link,
            token,
            str(nonce),
            dict(state),
        )


async def mark_send_prepared(
    sessions: async_sessionmaker[AsyncSession], item: Claim, now: datetime
) -> bool:
    """Mark preparation without spending an attempt; never restore an erased row."""
    async with sessions() as session, session.begin():
        row = await session.scalar(
            select(LeadNamedHold)
            .where(
                LeadNamedHold.tenant_id == item.tenant_id,
                LeadNamedHold.source_digest == item.digest,
                live_hold(now),
                LeadNamedHold.tenant_id.in_(live_tenant_ids()),
            )
            .with_for_update(skip_locked=True)
        )
        if row is None:
            return False
        delivery = row.deliveries.get(item.recipient, {})
        attempts = int(delivery.get("attempts", 0))
        if delivery.get("token") != item.token or not may_send(
            row, item.recipient, now, attempts + 1
        ):
            return False
        row.deliveries = {**row.deliveries, item.recipient: {**delivery, "marked": True}}
        return True


async def enter_send(
    sessions: async_sessionmaker[AsyncSession], item: Claim, now: datetime
) -> bool:
    """Commit call entry and restart its clock immediately before the outbound call."""
    async with sessions() as session, session.begin():
        row = await session.scalar(
            select(LeadNamedHold)
            .where(
                LeadNamedHold.tenant_id == item.tenant_id,
                LeadNamedHold.source_digest == item.digest,
                live_hold(now),
                LeadNamedHold.tenant_id.in_(live_tenant_ids()),
            )
            .with_for_update(skip_locked=True)
        )
        if row is None:
            return False
        delivery = row.deliveries.get(item.recipient, {})
        attempts = int(delivery.get("attempts", 0))
        if (
            delivery.get("token") != item.token
            or delivery.get("marked") is not True
            or call_entered(delivery)
            or not may_send(row, item.recipient, now, attempts + 1)
        ):
            return False
        row.deliveries = {
            **row.deliveries,
            item.recipient: {
                **delivery,
                "entered": True,
                "attempts": attempts + 1,
                "at": max(claim_clock(delivery), now).isoformat(),
            },
        }
        return True


def _refuse(row: LeadNamedHold, person: str, now: datetime, reason: str) -> None:
    row.deliveries = {
        **row.deliveries,
        person: {
            "state": OUTCOME_BY_CONDITION[Condition.ATTEMPTS_EXHAUSTED].value,
            "at": now.isoformat(),
            "reason": reason,
        },
    }


async def ready_for_send(
    sessions: async_sessionmaker[AsyncSession], item: Claim, now: datetime
) -> bool:
    """Read the claim, recipient, hold and workspace switch without a row lock."""
    async with sessions() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(
                LeadNamedHold.tenant_id == item.tenant_id,
                LeadNamedHold.source_digest == item.digest,
                live_hold(now),
                LeadNamedHold.tenant_id.in_(live_tenant_ids()),
            )
        )
        if row is None:
            return False
        delivery = row.deliveries.get(item.recipient, {})
        return (
            delivery.get("token") == item.token
            and may_send(row, item.recipient, now, int(delivery.get("attempts", 0)) + 1)
            and await dm_enabled(session, tenant_id=item.tenant_id)
        )


def settle_locked(
    row: LeadNamedHold, item: Claim, state: Outcome, reason: str | None, now: datetime
) -> None:
    """Settle only the claim still on this row, including a final refusal."""
    previous = row.deliveries.get(item.recipient, {})
    if previous.get("token") != item.token:
        return
    if state == Outcome.GIVE_BACK and call_entered(previous):
        # Send entry is durable. A caller cannot undo its spent attempt.
        state = Outcome.RETRY
    if state == Outcome.GIVE_BACK:
        deliveries = dict(row.deliveries)
        if item.previous:
            deliveries[item.recipient] = item.previous
        else:
            deliveries[item.recipient] = {
                "state": "retry",
                "at": datetime.fromtimestamp(0, UTC).isoformat(),
                "attempts": 0,
                "nonce": item.nonce,
            }
        row.deliveries = deliveries
        return
    # A failed try spends one attempt: entry counted it if the send started;
    # settlement counts it otherwise. Give-back above spends nothing.
    attempts = int(previous["attempts"])
    if state == Outcome.RETRY and not call_entered(previous):
        attempts += 1
    if state == Outcome.RETRY and attempts >= MAX_ATTEMPTS:
        state = OUTCOME_BY_CONDITION[Condition.ATTEMPTS_EXHAUSTED]
        reason = reason or "Private message did not arrive after five tries"
    entry: dict[str, str | int] = {"state": state.value, "at": now.isoformat()}
    if state == Outcome.RETRY:
        entry.update(attempts=attempts, nonce=item.nonce)
    if state == Outcome.REFUSED:
        entry["reason"] = (
            reason
            if reason in REFUSAL_REASONS
            else "Private message delivery could not be confirmed"
        )
    row.deliveries = {**row.deliveries, item.recipient: entry}


async def settle(
    sessions: async_sessionmaker[AsyncSession],
    item: Claim,
    state: Outcome,
    reason: str | None,
    now: datetime,
) -> None:
    """Retry a lock wait with the same outcome, never starting another delivery."""
    for attempt in range(PURGE_ATTEMPTS):
        try:
            async with sessions() as session, session.begin():
                await set_purge_lock_timeout(session, timeout=PURGE_LOCK_TIMEOUT)
                row = await session.scalar(
                    select(LeadNamedHold)
                    .where(
                        LeadNamedHold.tenant_id == item.tenant_id,
                        LeadNamedHold.source_digest == item.digest,
                        live_hold(now),
                    )
                    .with_for_update()
                )
                if row is not None:
                    settle_locked(row, item, state, reason, now)
            return
        except DBAPIError as error:
            if not retryable_purge_error(error) or attempt + 1 == PURGE_ATTEMPTS:
                raise
            log.info("lead_named_hold.settle_lock_retry", attempt=attempt + 1)
            await asyncio.sleep(SETTLE_LOCK_RETRY_S)


async def issues(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID, now: datetime | None = None
) -> list[tuple[str, datetime, str, str]]:
    """Only the operator CLI calls this; no mail identity, text or link leaves here."""
    now = now or datetime.now(UTC)
    async with sessions() as session:
        rows = (
            await session.execute(
                select(LeadNamedHold.kind, LeadNamedHold.deliveries)
                .where(LeadNamedHold.tenant_id == tenant_id, live_hold(now))
                .order_by(LeadNamedHold.created_at)
            )
        ).all()
    return [
        (kind, datetime.fromisoformat(delivery["at"]), person, delivery["reason"])
        for kind, deliveries in rows
        for person, delivery in deliveries.items()
        if delivery.get("state") == "refused"
    ]
