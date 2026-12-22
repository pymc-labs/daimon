"""Short PostgreSQL transactions for shared Discord admission."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from uuid import UUID

from daimon.core._models import HubOAuthKv
from daimon.core.discord_rest import GuildSnapshot
from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter
from sqlalchemy import DateTime, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

COLLECTION = "discord_admission__v1"
_TTL_S = 300.0
_DB_STEP_S = 1.0
_MAX_MISSING_ROOMS = 100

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
    missing_room_ids: list[str] = Field(default_factory=list[str], max_length=_MAX_MISSING_ROOMS)
    bot_refused_claims: dict[str, AwareDatetime] = Field(default_factory=dict[str, datetime])

    def remember_missing_rooms(self, requested: set[str]) -> None:
        if requested and self.observation is not None:
            present = {channel.id for channel in self.observation.snapshot.channels}
            missing = set(self.missing_room_ids) | (requested - present)
            self.missing_room_ids = sorted(missing)[:_MAX_MISSING_ROOMS]

    def clear_snapshot(self) -> None:
        self.observation = None
        self.missing_room_ids = []
        self.snapshot_at = None
        self.snapshot_claim_id = None


ROW_CODEC = TypeAdapter(StoredAdmissionRow)


async def database_now(session: AsyncSession) -> datetime:
    now = cast(object, await session.scalar(select(func.clock_timestamp())))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("the database clock must return a timestamp with time zone")
    return now.astimezone(UTC)


class DiscordAdmissionStore:
    def __init__(
        self, sessionmaker: async_sessionmaker[AsyncSession], db_now: DbNow | None = None
    ) -> None:
        self._sessions = sessionmaker
        self._now = db_now if db_now is not None else database_now

    async def observation_is_current_in(
        self,
        session: AsyncSession,
        tenant_id: UUID,
        *,
        snapshot_at: datetime,
        max_age: timedelta,
        deadline: float,
    ) -> bool:
        """Check the invalidation time on the caller's lock-holding transaction."""
        # Serialize with invalidation until the decision transaction ends. Scan claims,
        # send reservations and publication hold the write lock only for database work.
        query = (
            select(HubOAuthKv.value["invalidated_at"].as_string().cast(DateTime(timezone=True)))
            .where(HubOAuthKv.collection == COLLECTION, HubOAuthKv.key == str(tenant_id))
            .with_for_update(read=True)
        )
        try:
            async with asyncio.timeout_at(deadline):
                row = (await session.execute(query)).one_or_none()
                if row is None:
                    return False
                (invalidated_at,) = row
                now = await self._now(session)
        except TimeoutError:
            return False
        # Sample after the row lock so time spent waiting counts toward the age limit.
        return (invalidated_at is None or invalidated_at < snapshot_at) and (
            now - snapshot_at <= max_age
        )

    @asynccontextmanager
    async def lock(
        self, tenant_id: UUID, *, deadline: float | None = None
    ) -> AsyncIterator[tuple[StoredAdmissionRow, datetime]]:
        loop = asyncio.get_running_loop()
        step_deadline = loop.time() + _DB_STEP_S
        if deadline is not None:
            step_deadline = min(deadline, step_deadline)
        if loop.time() >= step_deadline:
            raise TimeoutError
        key = str(tenant_id)
        async with asyncio.timeout_at(step_deadline), self._sessions.begin() as session:
            ensure_row = (
                insert(HubOAuthKv)
                .values(
                    collection=COLLECTION,
                    key=key,
                    value=ROW_CODEC.dump_python(StoredAdmissionRow(), mode="json"),
                    ttl=_TTL_S,
                )
                .on_conflict_do_nothing(index_elements=[HubOAuthKv.collection, HubOAuthKv.key])
                .returning(HubOAuthKv.key)
            )
            select_row = (
                select(HubOAuthKv)
                .where(HubOAuthKv.collection == COLLECTION, HubOAuthKv.key == key)
                .with_for_update()
            )
            # The expiry sweep can delete an old row between INSERT and SELECT.
            record = None
            inserted = False
            while record is None:
                inserted = (await session.execute(ensure_row)).scalar_one_or_none() is not None
                record = (await session.execute(select_row)).scalar_one_or_none()
            now = await self._now(session)
            if inserted:
                record.created_at = now
                record.expires_at = now + timedelta(seconds=_TTL_S)
            row = ROW_CODEC.validate_python(record.value)
            before = row.model_copy()
            yield row, now
            if row != before:
                record.value = ROW_CODEC.dump_python(row, mode="json")
                record.ttl = _TTL_S
                record.expires_at = now + timedelta(seconds=_TTL_S)


async def mark_material_change(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: UUID
) -> None:
    async with DiscordAdmissionStore(sessionmaker).lock(tenant_id) as (row, now):
        row.invalidated_at = now
        row.clear_snapshot()
