"""Ordered certification writes and independent Discord member comparison."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Final, Literal
from uuid import UUID

from daimon.core._models import DiscordSignedEvidence, WorkspaceMember, WorkspaceMemberSync
from daimon.core.signed_contents import ScanFacts, encode_scan_facts
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
from daimon.core.stores.discord_raw_facts import Member
from sqlalchemy import BigInteger, DateTime, Nullable, Text, bindparam, func, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession

SIGNED_PROOF_S: Final = 20
SIGNED_SCAN_S: Final = 360

type Checkpoint = Callable[
    [Literal["sample_clock", "owner", "write"], datetime | None], Awaitable[None]
]


@dataclass(frozen=True)
class CertificationSample:
    certification: int
    scan_started_at: datetime


class EvidenceRefusal(Enum):
    OWNER = "owner"
    NOT_CURRENT = "not_current"


# pg_locks is live, while the lease row comes from the statement's MVCC snapshot.
# A connection replacement advances the lease before retaking the advisory locks.
_READ_COMMITTED = "current_setting('transaction_isolation') = 'read committed'"
_OWNER_PAIR = """
    EXISTS (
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
"""
_OWNER_LOCKS = text(f"SELECT {_READ_COMMITTED} AND {_OWNER_PAIR}")
CONFIRMATION_OWNER_COLUMNS_SQL = f"""
    ({_READ_COMMITTED} AND current_setting('transaction_read_only') = 'off') AS mode_ok,
    {_OWNER_PAIR} AS locks_held
"""
_CONFIRMATION_OWNER = text(f"SELECT {CONFIRMATION_OWNER_COLUMNS_SQL}")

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


def owner_lock_parameters(owner_key: int) -> dict[str, int]:
    return {
        "gateway_high": DISCORD_GATEWAY_LOCK_KEY >> 32,
        "gateway_low": DISCORD_GATEWAY_LOCK_KEY & 0xFFFFFFFF,
        "owner_high": owner_key >> 32,
        "owner_low": owner_key & 0xFFFFFFFF,
    }


async def _observe_owner(session: AsyncSession, owner_key: int) -> bool:
    return bool(await session.scalar(_OWNER_LOCKS, owner_lock_parameters(owner_key)))


async def sample(
    session: AsyncSession,
    *,
    owner_key: int,
    checkpoint: Checkpoint | None = None,
) -> CertificationSample | EvidenceRefusal:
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
    if checkpoint is not None:
        await checkpoint("sample_clock", scan_started_at)
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    if checkpoint is not None:
        await checkpoint("owner", None)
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
    scan_facts: ScanFacts,
    confirmed_at: datetime,
    checkpoint: Checkpoint | None = None,
) -> EvidenceRefusal | None:
    """Store a newer certification in the caller's transaction, returning a refusal on a miss."""
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    if checkpoint is not None:
        await checkpoint("write", None)
    written = await session.scalar(
        text(f"""
            {_CLOCK}
            INSERT INTO discord_signed_evidence AS proof
                (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                 contents_sha256, scan_facts, scan_started_at, confirmed_at)
            SELECT :tenant, :certification, :generation, :owner, :bot, :digest,
                   :scan_facts, :scan_started_at, :confirmed_at
            FROM db_time
            WHERE {_LEASE_CURRENT} AND {_GENERATION_CURRENT} AND ({_POSITIVE_DEADLINES})
            ON CONFLICT (tenant_id) DO UPDATE SET
                certification = excluded.certification, generation = excluded.generation,
                holder_owner_key = excluded.holder_owner_key, bot_user_id = excluded.bot_user_id,
                contents_sha256 = excluded.contents_sha256, scan_facts = excluded.scan_facts,
                scan_started_at = excluded.scan_started_at, confirmed_at = excluded.confirmed_at
            WHERE proof.certification < excluded.certification
            RETURNING certification
        """).bindparams(bindparam("scan_facts", type_=JSONB())),
        {
            "tenant": tenant_id,
            "certification": sample.certification,
            "generation": generation,
            "owner": owner_key,
            "bot": bot_user_id,
            "digest": contents_sha256,
            "scan_facts": encode_scan_facts(scan_facts),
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
    checkpoint: Checkpoint | None = None,
) -> EvidenceRefusal | None:
    """Advance the confirmation of the exact positive row before its old deadline."""
    if not await _observe_owner(session, owner_key):
        return EvidenceRefusal.OWNER
    if checkpoint is not None:
        await checkpoint("owner", None)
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
    if checkpoint is not None:
        await checkpoint("write", None)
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
            contents_sha256 = NULL, scan_facts = NULL, scan_started_at = NULL, confirmed_at = NULL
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


@dataclass(frozen=True, slots=True)
class StoredProof:
    tenant_id: UUID
    certification: int
    generation: int
    holder_owner_key: int
    bot_user_id: str
    contents_sha256: bytes
    scan_facts_json: str
    scan_started_at: datetime
    confirmed_at: datetime


@dataclass(frozen=True, slots=True)
class ProofSnapshot:
    checked_at: datetime
    proof: StoredProof | None


@dataclass(frozen=True, slots=True)
class ProofConfirmation:
    checked_at: datetime
    fresh_until: datetime
    sampled_at: float


class ProofReadRefusal(Enum):
    INVALID = "invalid"
    OWNER = "owner"
    REPLACED = "replaced"
    EXPIRED = "expired"


@dataclass(frozen=True, slots=True)
class ConfirmationOwner:
    """The transaction mode and the live lock pair from one observation."""

    mode_ok: bool
    locks_held: bool

    @classmethod
    def from_row(cls, row: RowMapping) -> ConfirmationOwner:
        mode = row["mode_ok"]
        locks = row["locks_held"]
        if type(mode) is not bool or type(locks) is not bool:
            raise ValueError("invalid confirmation owner observation")
        return cls(mode, locks)

    def refusal(self) -> ProofReadRefusal | None:
        if not self.mode_ok:
            return ProofReadRefusal.INVALID
        if not self.locks_held:
            return ProofReadRefusal.OWNER
        return None


async def observe_confirmation_owner(session: AsyncSession, owner_key: int) -> ConfirmationOwner:
    """Observe the original transaction and both locks without reading the lease."""
    params = owner_lock_parameters(owner_key)
    row = (await session.execute(_CONFIRMATION_OWNER, params)).mappings().one()
    return ConfirmationOwner.from_row(row)


async def read_proof_in(
    session: AsyncSession, *, tenant_id: UUID
) -> ProofSnapshot | ProofReadRefusal:
    row = (
        await session.execute(
            text(f"""
            {_CLOCK}
            SELECT db_time.checked_at,
                   current_setting('transaction_isolation') AS isolation,
                   current_setting('transaction_read_only') AS read_only,
                   p.tenant_id, p.certification, p.generation, p.holder_owner_key,
                   p.bot_user_id, p.contents_sha256,
                   CAST(p.scan_facts AS text) AS scan_facts_json, p.scan_started_at,
                   p.confirmed_at
            FROM db_time
            LEFT JOIN discord_signed_evidence AS p ON p.tenant_id = :tenant
            """),
            {"tenant": tenant_id},
        )
    ).one()
    if row.isolation != "repeatable read" or row.read_only != "on":
        return ProofReadRefusal.INVALID
    if row.tenant_id is None:
        return ProofSnapshot(row.checked_at, None)
    if row.certification <= 0:
        return ProofReadRefusal.INVALID
    if row.confirmed_at is None:
        return ProofSnapshot(row.checked_at, None)
    scan_facts_json: object = row.scan_facts_json
    if not isinstance(scan_facts_json, str):
        return ProofReadRefusal.INVALID
    return ProofSnapshot(
        row.checked_at,
        StoredProof(
            row.tenant_id,
            row.certification,
            row.generation,
            row.holder_owner_key,
            row.bot_user_id,
            row.contents_sha256,
            scan_facts_json,
            row.scan_started_at,
            row.confirmed_at,
        ),
    )


def _monotonic() -> float:
    return asyncio.get_running_loop().time()


PROOF_CONFIRMATION_CLOCK_SQL = _CLOCK
PROOF_CONFIRMATION_COLUMNS_SQL = f"""
    db_time.checked_at,
    current_state.fresh_until,
    EXISTS (
        SELECT 1
        FROM discord_signed_evidence AS p
        WHERE p.tenant_id = :tenant
          AND p.certification = :certification
          AND p.generation = :generation
          AND p.holder_owner_key = :owner
          AND p.bot_user_id = :bot
          AND p.contents_sha256 = :digest
          AND CAST(p.scan_facts AS text) = :scan_facts_json
          AND p.scan_started_at = :scan_started_at
          AND p.confirmed_at = :confirmed_at
    ) AS same_proof,
    {_LEASE_CURRENT} AS same_acquisition,
    {_GENERATION_CURRENT} AS current_generation,
    ({_POSITIVE_DEADLINES}) AS current_time_ok
"""
PROOF_CONFIRMATION_FROM_SQL = """
    FROM db_time
    LEFT JOIN (
        SELECT fresh_until FROM discord_audience_state WHERE tenant_id = :tenant
    ) AS current_state ON true
"""
_PROOF_CONFIRMATION = text(f"""
    {PROOF_CONFIRMATION_CLOCK_SQL}
    SELECT {PROOF_CONFIRMATION_COLUMNS_SQL}
    {PROOF_CONFIRMATION_FROM_SQL}
""").bindparams(bindparam("scan_facts_json", type_=Text()))


def start_proof_confirmation(proof: StoredProof) -> tuple[dict[str, object], float]:
    """Bind the original proof and sample the clock for the immediately following statement."""
    params: dict[str, object] = {
        "tenant": proof.tenant_id,
        "certification": proof.certification,
        "generation": proof.generation,
        "owner": proof.holder_owner_key,
        "bot": proof.bot_user_id,
        "digest": proof.contents_sha256,
        "scan_facts_json": proof.scan_facts_json,
        "scan_started_at": proof.scan_started_at,
        "confirmed_at": proof.confirmed_at,
        "scan_s": SIGNED_SCAN_S,
        "proof_s": SIGNED_PROOF_S,
    }
    return params, _monotonic()


def proof_confirmation_result(
    *,
    proof: StoredProof,
    sampled_at: float,
    checked_at: datetime,
    fresh_until: datetime,
    same_proof: bool,
    same_acquisition: bool,
    current_generation: bool,
    current_time_ok: bool,
) -> ProofConfirmation | ProofReadRefusal:
    if not same_acquisition:
        return ProofReadRefusal.OWNER
    if not same_proof:
        return ProofReadRefusal.REPLACED
    if not current_generation:
        return ProofReadRefusal.EXPIRED
    if checked_at < proof.confirmed_at:
        return ProofReadRefusal.INVALID
    if not current_time_ok:
        return ProofReadRefusal.EXPIRED
    return ProofConfirmation(checked_at, fresh_until, sampled_at)


async def confirm_proof_in(
    session: AsyncSession, *, proof: StoredProof
) -> ProofConfirmation | ProofReadRefusal:
    if not await _observe_owner(session, proof.holder_owner_key):
        return ProofReadRefusal.OWNER
    params, sampled_at = start_proof_confirmation(proof)
    row = (await session.execute(_PROOF_CONFIRMATION, params)).one()
    return proof_confirmation_result(
        proof=proof,
        sampled_at=sampled_at,
        checked_at=row.checked_at,
        fresh_until=row.fresh_until,
        same_proof=row.same_proof,
        same_acquisition=row.same_acquisition,
        current_generation=row.current_generation,
        current_time_ok=row.current_time_ok,
    )
