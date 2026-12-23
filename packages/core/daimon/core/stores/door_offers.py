"""What a data server said about a file or a tool's teams, kept for a coming approval."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal

from daimon.core._models import DoorOffer
from sqlalchemy import ColumnElement, and_, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

OFFER_LIFETIME: Final = timedelta(minutes=30)
_KEY: Final = (
    "tenant_id",
    "account_id",
    "conversation",
    "agent_id",
    "server",
    "kind",
    "subject",
)


@dataclass(frozen=True)
class OfferKey:
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    conversation: str
    agent_id: uuid.UUID
    server: str
    kind: Literal["file", "teams"]
    subject: str


@dataclass(frozen=True)
class Offer:
    facts: Mapping[str, Any]
    asked_at: datetime
    seen_at: datetime


def private_chat(channel_id: str) -> str:
    """The `conversation` of a private Discord chat (its channel or thread id)."""
    return f"dm:{channel_id}"


def _is(key: OfferKey) -> ColumnElement[bool]:
    return and_(*(getattr(DoorOffer, name) == value for name, value in asdict(key).items()))


async def save(
    session: AsyncSession, key: OfferKey, *, facts: Mapping[str, Any], asked_at: datetime
) -> bool:
    """Keep this answer; False when a newer question's answer is already kept."""
    row = insert(DoorOffer).values(
        **asdict(key), facts=dict(facts), asked_at=asked_at, seen_at=func.clock_timestamp()
    )
    saved = await session.execute(
        row.on_conflict_do_update(
            index_elements=list(_KEY),
            set_={
                "facts": row.excluded.facts,
                "asked_at": row.excluded.asked_at,
                "seen_at": row.excluded.seen_at,
            },
            where=DoorOffer.asked_at <= row.excluded.asked_at,
        ).returning(DoorOffer.subject)
    )
    return saved.first() is not None


async def fresh(session: AsyncSession, key: OfferKey) -> Offer | None:
    """The kept answer, or None when there is none or it is over 30 minutes old."""
    found = await session.execute(
        select(DoorOffer.facts, DoorOffer.asked_at, DoorOffer.seen_at).where(
            _is(key), DoorOffer.seen_at > func.clock_timestamp() - OFFER_LIFETIME
        )
    )
    row = found.first()
    return Offer(row.facts, row.asked_at, row.seen_at) if row is not None else None


async def forget(session: AsyncSession, key: OfferKey) -> bool:
    """Drop one answer the server has since contradicted; True when it was there."""
    gone = await session.execute(delete(DoorOffer).where(_is(key)).returning(DoorOffer.subject))
    return gone.first() is not None


async def delete_expired(session: AsyncSession, *, now: datetime) -> int:
    gone = await session.execute(
        delete(DoorOffer)
        .where(DoorOffer.seen_at <= now - OFFER_LIFETIME)
        .returning(DoorOffer.subject)
    )
    return len(gone.all())


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    count = await session.scalar(
        select(func.count()).select_from(DoorOffer).where(DoorOffer.account_id == account_id)
    )
    return int(count or 0)


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Erase the person's answers; deleted before the account so the report counts it."""
    result = await session.execute(
        delete(DoorOffer).where(DoorOffer.account_id == account_id).returning(DoorOffer.account_id)
    )
    return len(result.all())
