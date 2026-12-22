"""Short PostgreSQL transactions for shared Discord admission."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from uuid import UUID

from daimon.core._models import HubOAuthKv
from daimon.core.discord_rest import GuildSnapshot
from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

COLLECTION = "discord_admission__v1"
_TTL_S = 300.0

type DbNow = Callable[[AsyncSession], Awaitable[datetime]]


@dataclass(frozen=True)
class SerializedGuildObservation:
    snapshot: GuildSnapshot
    categories: dict[str, str]
    preview_features: tuple[str, ...]
    bot_user_id: str


class StoredAdmissionRow(BaseModel):
    v: Literal[1] = 1
    claim_id: str | None = None
    claim_expires_at: AwareDatetime | None = None
    last_started_at: AwareDatetime | None = None
    next_allowed_start_at: AwareDatetime | None = None
    send_timestamps: list[AwareDatetime] = Field(default_factory=list[datetime])
    snapshot_at: AwareDatetime | None = None
    snapshot_claim_id: str | None = None
    invalidated_at: AwareDatetime | None = None
    observation: SerializedGuildObservation | None = None

    def clear_snapshot(self) -> None:
        self.observation = None
        self.snapshot_at = None
        self.snapshot_claim_id = None


ROW_CODEC = TypeAdapter(StoredAdmissionRow)


async def database_now(session: AsyncSession) -> datetime:
    now = cast(object, await session.scalar(select(func.now())))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("the database clock must return a timestamp with time zone")
    return now.astimezone(UTC)


class DiscordAdmissionStore:
    def __init__(
        self, sessionmaker: async_sessionmaker[AsyncSession], db_now: DbNow | None = None
    ) -> None:
        self._sessions = sessionmaker
        self._now = db_now if db_now is not None else database_now

    @asynccontextmanager
    async def lock(self, tenant_id: UUID) -> AsyncIterator[tuple[StoredAdmissionRow, datetime]]:
        key = str(tenant_id)
        async with self._sessions.begin() as session:
            now = await self._now(session)
            expires = now + timedelta(seconds=_TTL_S)
            ensure_row = (
                insert(HubOAuthKv)
                .values(
                    collection=COLLECTION,
                    key=key,
                    value=ROW_CODEC.dump_python(StoredAdmissionRow(), mode="json"),
                    ttl=_TTL_S,
                    created_at=now,
                    expires_at=expires,
                )
                .on_conflict_do_nothing(index_elements=[HubOAuthKv.collection, HubOAuthKv.key])
            )
            select_row = (
                select(HubOAuthKv)
                .where(HubOAuthKv.collection == COLLECTION, HubOAuthKv.key == key)
                .with_for_update()
            )
            # The expiry sweep can delete an old row between INSERT and SELECT.
            record = None
            while record is None:
                await session.execute(ensure_row)
                record = (await session.execute(select_row)).scalar_one_or_none()
            row = ROW_CODEC.validate_python(record.value)
            before = row.model_copy()
            yield row, now
            if row != before:
                record.value = ROW_CODEC.dump_python(row, mode="json")
                record.ttl = _TTL_S
                record.expires_at = expires


async def mark_material_change(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: UUID
) -> None:
    async with DiscordAdmissionStore(sessionmaker).lock(tenant_id) as (row, now):
        # PostgreSQL now() is the start of this transaction. A claim could have committed
        # while this transaction waited for the row, so fence that claim as well.
        row.invalidated_at = max(
            t for t in (now, row.last_started_at, row.invalidated_at) if t is not None
        )
        row.clear_snapshot()
