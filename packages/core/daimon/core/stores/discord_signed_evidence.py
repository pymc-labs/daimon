"""Ordered certification writes and independent Discord member comparison."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Final
from uuid import UUID

from daimon.core._models import DiscordSignedEvidence, WorkspaceMember, WorkspaceMemberSync
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
from daimon.core.stores.discord_raw_facts import Member
from sqlalchemy import BigInteger, DateTime, Nullable, bindparam, func, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

SIGNED_PROOF_S: Final = 20
SIGNED_SCAN_S: Final = 360


@dataclass(frozen=True)
class CertificationSample:
    certification: int
    scan_started_at: datetime


class EvidenceRefusal(Enum):
    OWNER = "owner"
    NOT_CURRENT = "not_current"


# pg_locks is live, while the lease row comes from the statement's MVCC snapshot.
# A connection replacement advances the lease before retaking the advisory locks.
_OWNER_LOCKS = text("""
    SELECT current_setting('transaction_isolation') = 'read committed' AND EXISTS (
        SELECT pid FROM pg_locks
        WHERE pid IS NOT NULL AND locktype = 'advisory'
          AND mode = 'ExclusiveLock' AND granted AND objsubid = 1
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND (classid, objid) IN (
              (CAST(:gateway_high AS oid), CAST(:gateway_low AS oid)),
              (CAST(:owner_high AS oid), CAST(:owner_low AS oid))
          )
        GROUP BY pid HAVING count(DISTINCT (classid, objid)) = 2
    )
""")

_LEASE_CURRENT = """
    EXISTS (
        SELECT 1 FROM discord_gateway_lease
        WHERE id = 1 AND holder_owner_key = :owner AND released_at IS NULL
          AND acquired_at < :scan_started_at
    )
"""

_GENERATION_CURRENT = """
    EXISTS (
        SELECT 1
        FROM discord_audience_state AS state
        JOIN discord_guild_facts AS raw USING (tenant_id, generation)
        WHERE state.tenant_id = :tenant AND state.generation = :generation AND state.generation > 0
          AND state.complete AND db_time.checked_at < state.fresh_until
    )
"""

_CLOCK = "WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS checked_at)"
_POSITIVE_DEADLINES = """
    :scan_started_at <= :confirmed_at
    AND :confirmed_at <= db_time.checked_at
    AND db_time.checked_at < :scan_started_at + :scan_s * interval '1 second'
    AND db_time.checked_at < :confirmed_at + :proof_s * interval '1 second'
"""


async def _observe_owner(session: AsyncSession, owner_key: int) -> bool:
    return bool(
        await session.scalar(
            _OWNER_LOCKS,
            {
                "gateway_high": DISCORD_GATEWAY_LOCK_KEY >> 32,
                "gateway_low": DISCORD_GATEWAY_LOCK_KEY & 0xFFFFFFFF,
                "owner_high": owner_key >> 32,
                "owner_low": owner_key & 0xFFFFFFFF,
            },
        )
    )


async def sample(session: AsyncSession, *, owner_key: int) -> CertificationSample | EvidenceRefusal:
    """Allocate before the scan and verify that the same gateway acquisition precedes it."""
    certification, scan_started_at = (
        (
            await session.execute(
                select(
                    func.nextval(
                        func.pg_get_serial_sequence("discord_signed_evidence", "certification"),
                        type_=BigInteger(),
                    ),
                    func.clock_timestamp(type_=DateTime(timezone=True)),
                )
            )
        )
        .tuples()
        .one()
    )
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    if not await session.scalar(
        text(f"SELECT {_LEASE_CURRENT}"), {"owner": owner_key, "scan_started_at": scan_started_at}
    ):
        return EvidenceRefusal.OWNER
    return CertificationSample(certification, scan_started_at)


async def grant(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    sample: CertificationSample,
    generation: int,
    owner_key: int,
    bot_user_id: str,
    contents_sha256: bytes,
    categories: Mapping[str, str],
    confirmed_at: datetime,
) -> EvidenceRefusal | None:
    """Store a newer certification in the caller's transaction, returning a refusal on a miss."""
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    written = await session.scalar(
        text(f"""
            {_CLOCK}
            INSERT INTO discord_signed_evidence AS proof
                (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                 contents_sha256, categories, scan_started_at, confirmed_at)
            SELECT :tenant, :certification, :generation, :owner, :bot, :digest,
                   :categories, :scan_started_at, :confirmed_at
            FROM db_time
            WHERE {_LEASE_CURRENT} AND {_GENERATION_CURRENT} AND ({_POSITIVE_DEADLINES})
            ON CONFLICT (tenant_id) DO UPDATE SET
                certification = excluded.certification, generation = excluded.generation,
                holder_owner_key = excluded.holder_owner_key, bot_user_id = excluded.bot_user_id,
                contents_sha256 = excluded.contents_sha256, categories = excluded.categories,
                scan_started_at = excluded.scan_started_at, confirmed_at = excluded.confirmed_at
            WHERE proof.certification < excluded.certification
            RETURNING certification
        """).bindparams(bindparam("categories", type_=JSONB())),
        {
            "tenant": tenant_id,
            "certification": sample.certification,
            "generation": generation,
            "owner": owner_key,
            "bot": bot_user_id,
            "digest": contents_sha256,
            "categories": dict(categories),
            "scan_started_at": sample.scan_started_at,
            "confirmed_at": confirmed_at,
            "scan_s": SIGNED_SCAN_S,
            "proof_s": SIGNED_PROOF_S,
        },
    )
    return EvidenceRefusal.NOT_CURRENT if written is None else None


async def renew(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    certification: int,
    generation: int,
    owner_key: int,
    confirmed_at: datetime,
) -> EvidenceRefusal | None:
    """Advance the confirmation of the exact positive row before its old deadline."""
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    # A row lock can wait behind a withdrawal. Check both the lease's snapshot
    # and the clock after the wait, so a stale confirmation cannot be revived.
    scan_started_at = await session.scalar(
        select(DiscordSignedEvidence.scan_started_at)
        .where(
            DiscordSignedEvidence.tenant_id == tenant_id,
            DiscordSignedEvidence.certification == certification,
            DiscordSignedEvidence.generation == generation,
            DiscordSignedEvidence.holder_owner_key == owner_key,
            DiscordSignedEvidence.confirmed_at.is_not(None),
        )
        .with_for_update()
    )
    if scan_started_at is None:
        return EvidenceRefusal.NOT_CURRENT
    written = await session.scalar(
        text(f"""
            {_CLOCK}
            UPDATE discord_signed_evidence AS proof SET confirmed_at = :confirmed_at
            FROM db_time
            WHERE proof.tenant_id = :tenant AND proof.certification = :certification
              AND {_LEASE_CURRENT} AND {_GENERATION_CURRENT} AND ({_POSITIVE_DEADLINES})
              AND proof.confirmed_at < :confirmed_at
              AND db_time.checked_at < proof.confirmed_at + :proof_s * interval '1 second'
            RETURNING certification
        """),
        {
            "tenant": tenant_id,
            "certification": certification,
            "generation": generation,
            "owner": owner_key,
            "scan_started_at": scan_started_at,
            "confirmed_at": confirmed_at,
            "scan_s": SIGNED_SCAN_S,
            "proof_s": SIGNED_PROOF_S,
        },
    )
    return EvidenceRefusal.NOT_CURRENT if written is None else None


async def withdraw(
    session: AsyncSession, *, tenant_id: UUID, certification: int
) -> EvidenceRefusal | None:
    """Record a withdrawal through a previously allocated certification, even before its grant."""
    written = await session.scalar(
        text("""
        INSERT INTO discord_signed_evidence AS proof (tenant_id, certification)
        SELECT id, :certification FROM tenants WHERE id = :tenant
        ON CONFLICT (tenant_id) DO UPDATE SET
            certification = excluded.certification,
            generation = NULL, holder_owner_key = NULL, bot_user_id = NULL,
            contents_sha256 = NULL, categories = NULL, scan_started_at = NULL, confirmed_at = NULL
        WHERE proof.certification <= excluded.certification
        RETURNING certification
    """),
        {"tenant": tenant_id, "certification": certification},
    )
    return EvidenceRefusal.NOT_CURRENT if written is None else None


async def mirror_matches(session: AsyncSession, tenant_id: UUID, members: Sequence[Member]) -> bool:
    """Compare every mirrored role set in the same snapshot as the completed-sync marker."""
    humans: dict[str, frozenset[str]] = {}
    for member in members:
        if not member.is_bot:
            if member.id in humans:
                return False
            humans[member.id] = frozenset(member.role_ids)
    rows = (
        (
            await session.execute(
                select(Nullable(WorkspaceMember.platform_user_id), WorkspaceMember.role_ids)
                .select_from(WorkspaceMemberSync)
                .outerjoin(
                    WorkspaceMember, WorkspaceMember.tenant_id == WorkspaceMemberSync.tenant_id
                )
                .where(WorkspaceMemberSync.tenant_id == tenant_id)
            )
        )
        .tuples()
        .all()
    )
    if not rows:
        return False
    return {
        user_id: None if roles is None else frozenset(roles)
        for user_id, roles in rows
        if user_id is not None
    } == humans
