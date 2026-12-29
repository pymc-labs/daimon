"""Private delivery queue for named held mail. Ordinary intake readers never query it."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from daimon.core._models import LeadNamedHold
from daimon.core.stores.tenants import live_tenant_ids
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# The sender times out after 30 seconds; reclaim inside the platform's short
# nonce deduplication window when a process dies before recording the result.
STALE = timedelta(minutes=2)
MAX_ATTEMPTS = 5
REFUSAL_REASONS = frozenset(
    {
        "Discord could not deliver a private message",
        "Recipient is unavailable",
        "Private message did not arrive after five tries",
    }
)


@dataclass(frozen=True)
class Claim:
    tenant_id: UUID
    digest: str
    guild_id: str
    recipient: str
    sealed_link: bytes
    token: str
    nonce: str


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
                    LeadNamedHold.expires_at > now,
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
                LeadNamedHold.tenant_id.in_(live_tenant_ids()),
            )
            .with_for_update()
        )
        if row is None or row.expires_at <= now or person not in row.recipient_ids:
            return None
        state = row.deliveries.get(person, {})
        if state.get("state") in ("sent", "refused"):
            return None
        if state.get("state") == "sending" and datetime.fromisoformat(state["at"]) > now - STALE:
            return None
        if (
            state.get("state") == "retry"
            and datetime.fromisoformat(state["at"]) > now - retry_after
        ):
            return None
        token = str(uuid4())
        nonce = state.get("nonce") or str(uuid4().int & ((1 << 64) - 1))
        attempts = int(state.get("attempts", 0)) + 1
        row.deliveries = {
            **row.deliveries,
            person: {
                "state": "sending",
                "at": now.isoformat(),
                "token": token,
                "nonce": nonce,
                "attempts": attempts,
            },
        }
        return Claim(tenant_id, digest, row.guild_id, person, row.encrypted_link, token, nonce)


async def settle(
    sessions: async_sessionmaker[AsyncSession],
    item: Claim,
    state: str,
    reason: str | None,
    now: datetime,
) -> None:
    """The permanent refusal and operator issue are one update and one commit."""
    async with sessions() as session, session.begin():
        row = await session.scalar(
            select(LeadNamedHold)
            .where(
                LeadNamedHold.tenant_id == item.tenant_id,
                LeadNamedHold.source_digest == item.digest,
            )
            .with_for_update()
        )
        if row is None or row.deliveries.get(item.recipient, {}).get("token") != item.token:
            return
        previous = row.deliveries[item.recipient]
        attempts = int(previous["attempts"])
        if state == "paused":
            state = "retry"
            attempts -= 1
        elif state == "retry" and attempts >= MAX_ATTEMPTS:
            state = "refused"
            reason = "Private message did not arrive after five tries"
        entry: dict[str, str | int] = {"state": state, "at": now.isoformat()}
        if state in ("retry", "sending"):
            entry.update(attempts=attempts, nonce=item.nonce)
        if state == "refused":
            entry["reason"] = (
                reason if reason in REFUSAL_REASONS else "Private message could not be delivered"
            )
        row.deliveries = {**row.deliveries, item.recipient: entry}


async def issues(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID
) -> list[tuple[str, datetime, str, str]]:
    """Only the operator CLI calls this; no mail identity, text or link leaves here."""
    async with sessions() as session:
        rows = (
            await session.execute(
                select(LeadNamedHold.kind, LeadNamedHold.deliveries)
                .where(LeadNamedHold.tenant_id == tenant_id)
                .order_by(LeadNamedHold.created_at)
            )
        ).all()
    return [
        (kind, datetime.fromisoformat(delivery["at"]), person, delivery["reason"])
        for kind, deliveries in rows
        for person, delivery in deliveries.items()
        if delivery.get("state") == "refused"
    ]
