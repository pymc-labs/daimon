"""Decide and confirm evidence for a signed operation in a public Discord thread."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Final, Literal, TypeGuard, cast, overload
from uuid import UUID

import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import PUBLIC_THREAD_TYPES
from daimon.core.call_place import CallPlace
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_GUILD,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.config import Settings
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import LiveGuild
from daimon.core.door_document import document_person
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_selection import door_declaration, write_may_be_asked
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.native_admins import is_guild_admin_by_permissions
from daimon.core.permissions import ChannelPermissions, channel_permissions
from daimon.core.place_decision import (
    History,
    Operation,
    Restriction,
    calculate_place_in,
    receiver_restriction,
    room_maps,
)
from daimon.core.signed_contents import (
    SIGNED_ROOM_TYPES,
    THREAD_PARENT_TYPES,
    ScanFacts,
    decode_scan_facts,
    is_canonical_id,
    signed_contents,
)
from daimon.core.spaces import WORKSPACE, signed_room_of, spaces_of
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBase,
    load_access_policy_and_revision,
    spaces_on,
)
from daimon.core.stores.audience_facts import StoredChannelFact, list_channel_facts
from daimon.core.stores.discord_raw_facts import (
    Channel,
    Member,
    RawFacts,
    StoredRawFacts,
    raw_facts_in,
)
from daimon.core.stores.discord_signed_evidence import (
    SIGNED_PROOF_S,
    SIGNED_SCAN_S,
    ProofConfirmation,
    ProofReadRefusal,
    ProofSnapshot,
    StoredProof,
    confirm_proof_in,
    mirror_matches,
    read_proof_in,
)
from daimon.core.stores.external_ids import PersonalEmailUnreadable
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import list_synced
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon_door import Person
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

type EvidenceReason = Literal[
    "synchronizing",
    "unavailable",
    "uncategorized",
    "not_public",
    "audience_changed",
    "not_internal",
    "space_denied",
    "policy_denied",
    "invalid",
]


@dataclass(frozen=True, slots=True)
class EvidenceRefused:
    reason: EvidenceReason


@dataclass(frozen=True, slots=True)
class SignedViewer:
    discord_id: str
    role_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _RoomEvidence:
    tenant_id: UUID
    guild_id: str
    thread_id: str
    thread_type: Literal[10, 11]
    parent_id: str
    category_id: str
    receiver: str
    asker_id: str
    person: Person
    asker_standing: Literal["member"]
    asker_platform_admin: bool
    space_name: str
    settings_json: str = field(repr=False)
    room_claim: Literal["team", "narrow"]
    viewers: tuple[SignedViewer, ...]
    history: History
    room: ChannelPermissions
    restrictions: tuple[Restriction, ...]
    policy: TenantAccessPolicy = field(repr=False)
    policy_rev: int
    policy_digest: str
    generation: int | None
    certification: int | None


@dataclass(frozen=True, slots=True)
class EvidenceCandidate:
    facts: _RoomEvidence
    proof: StoredProof | LiveGuild
    checked_at: datetime
    valid_until: datetime
    deadline: float


@dataclass(frozen=True, slots=True)
class RoutineRoomEvidence:
    receiver: str
    parent_id: str
    thread_id: str | None
    category_id: str
    space_name: str
    settings_json: str = field(repr=False)
    history: History
    policy_rev: int
    deadline: float


@dataclass(frozen=True, slots=True)
class SignedEvidence(_RoomEvidence):
    checked_at: datetime
    valid_until: datetime
    deadline: float


@dataclass(frozen=True, slots=True)
class EvidenceBase:
    tenant_id: UUID
    guild_id: str
    sampled_at: float
    snapshot: ProofSnapshot
    policy: TenantAccessPolicy
    base: PolicyBase
    live: LiveGuild | None = None


@dataclass(frozen=True, slots=True)
class EvidencePublication:
    raw: StoredRawFacts
    rows: tuple[StoredChannelFact, ...]
    members: tuple[Member, ...]
    proof: StoredProof | LiveGuild | None
    scan: ScanFacts | None
    valid_until: datetime | None
    pending: bool


@dataclass(frozen=True, slots=True)
class EvidenceWindow:
    checked_at: datetime
    valid_until: datetime
    deadline: float


_PROOF_REASONS: Final[Mapping[ProofReadRefusal, EvidenceReason]] = {
    ProofReadRefusal.INVALID: "invalid",
    ProofReadRefusal.OWNER: "unavailable",
    ProofReadRefusal.REPLACED: "synchronizing",
    ProofReadRefusal.EXPIRED: "unavailable",
}


def _monotonic() -> float:
    return asyncio.get_running_loop().time()


def clean_evidence_transaction(session: AsyncSession) -> bool:
    return (
        session.in_transaction()
        and session.is_active
        and not (session.new or session.dirty or session.deleted)
    )


def _operation_field(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value) and value == value.strip()


def _viewer_ids(value: object) -> bool:
    return isinstance(value, frozenset) and all(
        is_canonical_id(viewer) for viewer in cast("frozenset[object]", value)
    )


def _contents_digest(
    raw: RawFacts, rows: Sequence[StoredChannelFact], proof: StoredProof
) -> tuple[ScanFacts, bytes]:
    facts = decode_scan_facts(json.loads(proof.scan_facts_json), raw=raw)
    digest = sha256(
        signed_contents(raw, rows, bot_user_id=proof.bot_user_id, scan_facts=facts)
    ).digest()
    return facts, digest


def _normalized_members(raw: RawFacts) -> tuple[Member, ...]:
    return tuple(
        replace(member, role_ids=tuple(sorted(set(member.role_ids) - {raw.guild_id})))
        for member in raw.members
    )


def confirmed_history(
    history: History, *, raw: RawFacts, rows: Sequence[StoredChannelFact]
) -> History:
    channels = {channel.id: channel for channel in raw.channels}
    ordinary = {row.channel_id: row for row in rows}
    prefix = f"discord:{raw.guild_id}:"
    kept_rooms = {
        key
        for key in history.rooms
        if key.startswith(prefix)
        and (channel := channels.get(key[len(prefix) :])) is not None
        and channel.type in SIGNED_ROOM_TYPES
        and (row := ordinary.get(channel.id)) is not None
        and not row.public_thread
    }
    closed_threads = set(history.closed_threads)
    kept_threads: set[str] = set()
    for key in history.open_threads:
        if not key.startswith(prefix) or key in closed_threads:
            continue
        channel = channels.get(key[len(prefix) :])
        if channel is None or channel.type not in PUBLIC_THREAD_TYPES or channel.parent_id is None:
            continue
        row = ordinary.get(channel.id)
        parent_id = channel.parent_id
        if (
            row is not None
            and row.public_thread
            and row.parent_id == parent_id
            and prefix + parent_id in kept_rooms
            and channels[parent_id].type in THREAD_PARENT_TYPES[channel.type]
        ):
            kept_threads.add(key)
    closed_threads.update(set(history.open_threads) - kept_threads)
    return History(
        rooms=tuple(sorted(kept_rooms)),
        closed_threads=tuple(sorted(closed_threads)),
        open_threads=tuple(sorted(kept_threads)),
    )


def finite_number(value: object) -> TypeGuard[int | float]:
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(cast("int | float", value))
    except OverflowError:
        return False


def evidence_window_live(deadline: float) -> bool:
    now = _monotonic()
    return finite_number(now) and finite_number(deadline) and 0 <= now < deadline


def valid_evidence_timestamp(value: object) -> TypeGuard[datetime]:
    if not isinstance(value, datetime):
        return False
    try:
        if value.utcoffset() is None:
            return False
        return value.replace(tzinfo=None) not in (datetime.min, datetime.max) and value.astimezone(
            UTC
        ).replace(tzinfo=None) not in (datetime.min, datetime.max)
    except (TypeError, ValueError, OverflowError):
        return False


def _proof_bounds(proof: StoredProof) -> tuple[datetime, datetime] | EvidenceRefused:
    if (
        not valid_evidence_timestamp(proof.scan_started_at)
        or not valid_evidence_timestamp(proof.confirmed_at)
        or proof.scan_started_at > proof.confirmed_at
    ):
        return EvidenceRefused("invalid")
    if any(
        not finite_number(seconds) or seconds <= 0 for seconds in (SIGNED_SCAN_S, SIGNED_PROOF_S)
    ):
        return EvidenceRefused("unavailable")
    try:
        scan_bound = proof.scan_started_at + timedelta(seconds=SIGNED_SCAN_S)
        proof_bound = proof.confirmed_at + timedelta(seconds=SIGNED_PROOF_S)
    except OverflowError:
        return EvidenceRefused("invalid")
    if not valid_evidence_timestamp(scan_bound) or not valid_evidence_timestamp(proof_bound):
        return EvidenceRefused("invalid")
    return scan_bound, proof_bound


def _window_deadline(
    sampled_at: float, checked_at: datetime, valid_until: datetime
) -> float | None:
    if (
        not finite_number(sampled_at)
        or sampled_at < 0
        or not valid_evidence_timestamp(checked_at)
        or not valid_evidence_timestamp(valid_until)
    ):
        return None
    remaining = (valid_until - checked_at).total_seconds()
    if not finite_number(remaining) or remaining <= 0:
        return None
    deadline = sampled_at + remaining
    return deadline if finite_number(deadline) and deadline > sampled_at else None


def evidence_deadline(
    *, sampled_at: float, checked_at: datetime, valid_until: datetime
) -> float | None:
    deadline = _window_deadline(sampled_at, checked_at, valid_until)
    if deadline is None:
        return None
    now = _monotonic()
    return deadline if finite_number(now) and sampled_at <= now < deadline else None


def _permission_bits(value: object) -> bool:
    return type(value) is int and 0 <= value < 1 << 63


def certified_bot_can_read(
    member: Member,
    *,
    raw: RawFacts,
    checked_at: datetime,
    history: History,
    parent_id: str | None,
) -> bool:
    try:
        if (
            member.is_bot is not True
            or not is_canonical_id(member.id)
            or not is_canonical_id(raw.guild_id)
            or not is_canonical_id(raw.owner_id)
            or not valid_evidence_timestamp(checked_at)
            or not all(is_canonical_id(role) and role in raw.roles for role in member.role_ids)
            or raw.guild_id not in raw.roles
            or not all(
                is_canonical_id(role) and _permission_bits(bits) for role, bits in raw.roles.items()
            )
        ):
            return False
        timeout = member.timed_out_until
        if timeout is not None and not valid_evidence_timestamp(timeout):
            return False
        bot = DiscordMember(
            user_id=member.id,
            role_ids=frozenset(member.role_ids),
            is_owner=member.id == raw.owner_id,
            timed_out=timeout is not None and timeout > checked_at,
        )
        channels: dict[str, Channel] = {}
        for channel in raw.channels:
            if not is_canonical_id(channel.id) or channel.id in channels:
                return False
            channels[channel.id] = channel
        prefix = f"discord:{raw.guild_id}:"
        room_ids: set[str] = set()
        for key in history.rooms:
            if (
                type(cast(object, key)) is not str
                or not key.startswith(prefix)
                or not is_canonical_id(key[len(prefix) :])
            ):
                return False
            room_ids.add(key[len(prefix) :])
        if parent_id is not None:
            if not is_canonical_id(parent_id):
                return False
            room_ids.add(parent_id)
        base = discord_base_permissions(bot, guild_id=raw.guild_id, role_permissions=raw.roles)
        required = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
        for room_id in room_ids:
            channel = channels.get(room_id)
            if (
                channel is None
                or type(channel.type) is not int
                or channel.type not in SIGNED_ROOM_TYPES
            ):
                return False
            overwrites: dict[tuple[int, str], DiscordOverwrite] = {}
            for overwrite in channel.overwrites:
                key = overwrite.target_type, overwrite.target_id
                if (
                    type(overwrite.target_type) is not int
                    or overwrite.target_type not in (0, 1)
                    or not is_canonical_id(overwrite.target_id)
                    or key in overwrites
                    or (overwrite.target_type == 0 and overwrite.target_id not in raw.roles)
                    or not _permission_bits(overwrite.allow)
                    or not _permission_bits(overwrite.deny)
                ):
                    return False
                overwrites[key] = DiscordOverwrite(
                    overwrite.target_id, overwrite.target_type, overwrite.allow, overwrite.deny
                )
            bits = discord_channel_permissions(
                bot,
                guild_id=raw.guild_id,
                base_permissions=base,
                overwrites=tuple(overwrites.values()),
            )
            if not (bits & DISCORD_ADMINISTRATOR or bits & required == required):
                return False
    except (TypeError, ValueError, AttributeError, LookupError, OverflowError):
        return False
    return True


def certified_platform_admin(member: Member, *, raw: RawFacts) -> bool:
    bits = discord_base_permissions(
        DiscordMember(
            user_id=member.id,
            role_ids=frozenset(member.role_ids),
            is_owner=member.id == raw.owner_id,
        ),
        guild_id=raw.guild_id,
        role_permissions=raw.roles,
    )
    return is_guild_admin_by_permissions(
        user_id=int(member.id),
        owner_id=int(raw.owner_id),
        administrator=bool(bits & DISCORD_ADMINISTRATOR),
        manage_guild=bool(bits & DISCORD_MANAGE_GUILD),
    )


async def evidence_base_in(
    session: AsyncSession, *, tenant_id: UUID, live: LiveGuild | None = None
) -> EvidenceBase | EvidenceRefused:
    if not clean_evidence_transaction(session):
        return EvidenceRefused("invalid")
    sampled_at = _monotonic()
    if not finite_number(sampled_at) or sampled_at < 0:
        return EvidenceRefused("unavailable")
    if live is None:
        snapshot = await read_proof_in(session, tenant_id=tenant_id)
        if isinstance(snapshot, ProofReadRefusal):
            return EvidenceRefused(_PROOF_REASONS[snapshot])
    else:
        checked_at = await session.scalar(
            text("""
            SELECT clock_timestamp()
            WHERE current_setting('transaction_isolation') = 'repeatable read'
              AND current_setting('transaction_read_only') = 'on'
        """)
        )
        if not valid_evidence_timestamp(checked_at):
            return EvidenceRefused("invalid")
        snapshot = ProofSnapshot(checked_at, None)
    if not valid_evidence_timestamp(snapshot.checked_at):
        return EvidenceRefused("invalid")
    try:
        tenant = await get_tenant(session, tenant_id)
        if (
            tenant is None
            or tenant.id != tenant_id
            or tenant.platform != "discord"
            or tenant.archived_at is not None
            or not is_canonical_id(tenant.external_id)
            or derive_tenant_uuid(platform="discord", workspace_id=tenant.external_id) != tenant_id
        ):
            return EvidenceRefused("invalid")
        guild_id = tenant.external_id
        if not await spaces_on(session, tenant_id):
            return EvidenceRefused("space_denied")
        policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    except (AccessPolicyUnreadable, ValidationError) as error:
        if is_database_io_failure(error):
            raise
        return EvidenceRefused("invalid")
    return EvidenceBase(tenant_id, guild_id, sampled_at, snapshot, policy, base, live)


async def evidence_publication_in(
    session: AsyncSession, *, base: EvidenceBase
) -> EvidencePublication | EvidenceRefused:
    live = base.live
    if live is not None:
        if not base.policy.internal_role_ids:
            return EvidenceRefused("not_internal")
        checked_at = base.snapshot.checked_at
        if live.raw.guild_id != base.guild_id:
            return EvidenceRefused("invalid")
        if not evidence_window_live(live.ready_by):
            return EvidenceRefused("unavailable")
        if any(
            member.timed_out_until is not None
            and not valid_evidence_timestamp(member.timed_out_until)
            for member in live.raw.members
        ):
            return EvidenceRefused("invalid")
        try:
            rooms = await asyncio.to_thread(live.rooms, base.policy, checked_at)
            rows = tuple(
                StoredChannelFact(
                    channel_id,
                    room.parent_id,
                    room.facts.contained,
                    room.facts.narrow,
                    room.facts.team_by_mark,
                    room.public_thread,
                )
                for channel_id, room in sorted(rooms.items())
                if room.facts.known
            )
            remaining = live.ready_by - base.sampled_at
            if not finite_number(remaining) or remaining <= 0:
                return EvidenceRefused("unavailable")
            valid_until = checked_at + timedelta(seconds=remaining)
        except (ValueError, TypeError, OverflowError):
            return EvidenceRefused("invalid")
        if (
            not valid_evidence_timestamp(valid_until)
            or valid_until <= checked_at
            or not evidence_window_live(live.ready_by)
        ):
            return EvidenceRefused("unavailable")
        # A request-local snapshot has no persisted publication generation.
        current = StoredRawFacts(live.raw, 0, True, valid_until, 0)
        members = _normalized_members(live.raw)
        return EvidencePublication(current, rows, members, live, live.scan, valid_until, False)
    raw = await raw_facts_in(session, base.tenant_id)
    checked_at = base.snapshot.checked_at
    if raw is not None and raw.facts.guild_id != base.guild_id:
        return EvidenceRefused("invalid")
    if (
        raw is not None
        and raw.fresh_until is not None
        and not valid_evidence_timestamp(raw.fresh_until)
    ):
        return EvidenceRefused("invalid")
    if raw is None or raw.generation <= 0 or not raw.usable(checked_at):
        return EvidenceRefused("unavailable")
    rows = tuple(await list_channel_facts(session, tenant_id=base.tenant_id))
    proof = base.snapshot.proof
    if proof is not None and proof.generation > raw.generation:
        return EvidenceRefused("invalid")
    if proof is not None and proof.generation < raw.generation:
        proof = None
    pending = proof is None
    valid_until = None
    scan = None
    if proof is not None:
        bounds = _proof_bounds(proof)
        if isinstance(bounds, EvidenceRefused):
            return bounds
        if proof.confirmed_at > checked_at:
            return EvidenceRefused("invalid")
        if raw.fresh_until is None:
            return EvidenceRefused("unavailable")
        valid_until = min(*bounds, raw.fresh_until)
        if checked_at >= valid_until:
            return EvidenceRefused("unavailable")
        try:
            scan, digest = await asyncio.to_thread(_contents_digest, raw.facts, rows, proof)
        except (ValueError, RecursionError):
            return EvidenceRefused("invalid")
        if digest != proof.contents_sha256:
            return EvidenceRefused("invalid")
    elif any(
        not is_canonical_id(member.id)
        or not all(is_canonical_id(role_id) for role_id in member.role_ids)
        for member in raw.facts.members
    ):
        # Without a matching proof the encoder has not validated IDs before normalization.
        return EvidenceRefused("invalid")
    members = _normalized_members(raw.facts)
    if not await mirror_matches(session, base.tenant_id, members):
        if base.tenant_id in await list_synced(session, tenant_ids=(base.tenant_id,)):
            return EvidenceRefused("audience_changed")
        pending = True
    return EvidencePublication(raw, rows, members, proof, scan, valid_until, pending)


async def signed_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    expected_viewers: frozenset[str] | None = None,
    live: LiveGuild | None = None,
) -> EvidenceCandidate | EvidenceRefused:
    """Calculate a read's evidence. A rule that asks refuses it, as a denial does."""
    return await _room_evidence_in(
        session,
        caller=caller,
        operation=operation,
        expected_viewers=expected_viewers,
        live=live,
        refuse_ask=True,
    )


async def routine_room_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    live: LiveGuild | None,
) -> RoutineRoomEvidence | EvidenceRefused:
    """Resolve an unattended routine's room from a live Discord observation."""
    return await _room_evidence_in(
        session,
        caller=caller,
        operation=operation,
        expected_viewers=None,
        live=live,
        refuse_ask=True,
        routine=True,
    )


async def signed_write_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    settings: Settings,
    registration: DoorRegistration,
    agent_name: str,
    policy: ToolSafetyPolicy,
    live: LiveGuild | None = None,
) -> EvidenceCandidate | EvidenceRefused:
    """Calculate the evidence for asking a person about a write. It never permits the write."""
    refused = EvidenceRefused("policy_denied")
    declaration = door_declaration(settings, registration)
    if (
        declaration is None
        or agent_name not in declaration.agents
        or operation.server != registration.name
        or operation.server_url != registration.local_url
        or operation.tool is None
    ):
        return refused
    result = await _room_evidence_in(
        session,
        caller=caller,
        operation=operation,
        expected_viewers=None,
        live=live,
        refuse_ask=False,
    )
    if isinstance(result, EvidenceCandidate) and (
        declaration.workspaces != frozenset({f"discord:{result.facts.guild_id}"})
        or not write_may_be_asked(
            declaration,
            caller=caller,
            tool=operation.tool,
            policy=policy,
            restrictions=result.facts.restrictions,
        )
    ):
        return refused
    return result


@overload
async def _room_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    expected_viewers: frozenset[str] | None,
    live: LiveGuild | None,
    refuse_ask: bool,
    routine: Literal[False] = False,
) -> EvidenceCandidate | EvidenceRefused: ...


@overload
async def _room_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    expected_viewers: None,
    live: LiveGuild | None,
    refuse_ask: Literal[True],
    routine: Literal[True],
) -> RoutineRoomEvidence | EvidenceRefused: ...


async def _room_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    expected_viewers: frozenset[str] | None,
    live: LiveGuild | None,
    refuse_ask: bool,
    routine: bool = False,
) -> EvidenceCandidate | RoutineRoomEvidence | EvidenceRefused:
    """Calculate room evidence in the caller's fresh read-only snapshot."""
    if not clean_evidence_transaction(session):
        return EvidenceRefused("invalid")
    if routine:
        if (
            caller.path not in (("routine", "discord", "channel"), ("routine", "discord", "thread"))
            or caller.person is not None
            or caller.attended
            or not isinstance(caller.routine_id, UUID)
            or caller.reach
            or caller.held is not None
        ):
            return EvidenceRefused("invalid")
        if live is None:
            return EvidenceRefused("unavailable")
    elif (
        caller.path != ("turn", "discord", "channel")
        or not isinstance(caller.person, UUID)
        or not caller.attended
        or caller.routine_id is not None
        or caller.reach
    ):
        return EvidenceRefused("invalid")
    channel_only = routine and caller.kind == "channel"
    asker_id, parent_id, thread_id = caller.asker_user_id, caller.room_id, caller.thread_id
    if not is_canonical_id(asker_id) or not is_canonical_id(parent_id):
        return EvidenceRefused("invalid")
    if channel_only:
        if thread_id is not None or caller.public_thread:
            return EvidenceRefused("invalid")
    elif not is_canonical_id(thread_id) or parent_id == thread_id:
        return EvidenceRefused("invalid")
    elif not caller.public_thread:
        return EvidenceRefused("not_public")
    if caller.held not in (None, parent_id, thread_id):
        return EvidenceRefused("invalid")
    tool = operation.tool
    if (
        operation.listing
        or not _operation_field(operation.agent)
        or not _operation_field(operation.server)
        or not _operation_field(operation.server_url)
        or not _operation_field(tool)
    ):
        return EvidenceRefused("invalid")
    if expected_viewers is not None and not _viewer_ids(expected_viewers):
        return EvidenceRefused("invalid")

    evidence = await evidence_base_in(session, tenant_id=caller.tenant_id, live=live)
    if isinstance(evidence, EvidenceRefused):
        return evidence
    policy = evidence.policy
    if not policy.internal_role_ids:
        return EvidenceRefused("not_internal")

    publication = await evidence_publication_in(session, base=evidence)
    if isinstance(publication, EvidenceRefused):
        return publication
    raw, rows, proof = publication.raw, publication.rows, publication.proof
    members, facts, valid_until = publication.members, publication.scan, publication.valid_until
    pending = publication.pending
    checked_at = evidence.snapshot.checked_at

    channels = {channel.id: channel for channel in raw.facts.channels}
    ordinary = {row.channel_id: row for row in rows}
    parent, parent_row = channels.get(parent_id), ordinary.get(parent_id)
    if parent is None or parent_row is None or parent_row.public_thread:
        return EvidenceRefused("not_public")
    if parent.type not in ((0, 5) if channel_only else SIGNED_ROOM_TYPES):
        return EvidenceRefused("not_public")
    thread, thread_row = None, None
    thread_type = None
    if thread_id is not None:
        thread, thread_row = channels.get(thread_id), ordinary.get(thread_id)
        if thread is not None and thread_row is not None:
            if (
                thread.type not in (10, 11)
                or parent.type not in THREAD_PARENT_TYPES[thread.type]
                or thread.parent_id != parent_id
                or thread_row.parent_id != parent_id
                or not thread_row.public_thread
            ):
                return EvidenceRefused("not_public")
            thread_type = thread.type
        elif thread is not None or thread_row is not None:
            return EvidenceRefused("not_public")

    if (
        parent_row.contained
        or parent_row.team_by_mark
        or (thread_row is not None and (thread_row.contained or thread_row.team_by_mark))
    ):
        return EvidenceRefused("not_internal")
    if thread_row is not None and thread_row.narrow != parent_row.narrow:
        return EvidenceRefused("invalid")
    category_id = None
    if facts is not None:
        category_id = facts.categories.get(parent_id)
        if category_id is None:
            return EvidenceRefused("uncategorized")
        if facts.preview_features:
            return EvidenceRefused("policy_denied")
    if thread is None and not channel_only:
        if live is not None:
            return EvidenceRefused("not_public")
        pending = True

    room_facts, public_threads = room_maps(rows)
    try:
        calculation = await calculate_place_in(
            session,
            caller,
            now=checked_at,
            raw=raw,
            policy=policy,
            mode="on",
            room_facts=room_facts,
            public_threads=public_threads,
        )
    except (AccessPolicyUnreadable, ValueError) as error:
        if is_database_io_failure(error):
            raise
        return EvidenceRefused("invalid")
    effective = policy.model_copy(
        deep=True,
        update={
            "automatic_channel_rules": dict(calculation.rules.automatic_channel_rules),
            "automatic_public_threads": dict(calculation.rules.automatic_public_threads),
            "automatic_unknown_narrow": calculation.rules.automatic_unknown_narrow,
            "automatic_facts_missing": calculation.rules.automatic_facts_missing,
        },
    )
    room = channel_permissions(
        effective,
        channel_id=thread_id if thread_id is not None else parent_id,
        parent_channel_id=parent_id if thread_id is not None else None,
        category_id=category_id,
        category_unresolved=False,
        parent_unresolved=False,
    )
    if (
        room.writers == "none"
        or room.home_unknown
        or parent_id in policy.excluded_room_ids
        or thread_id in policy.excluded_room_ids
    ):
        return EvidenceRefused("policy_denied")

    found = calculation.found
    if asker_id not in found.readers:
        return EvidenceRefused("not_internal")
    if found.place != "space" or len(found.spaces) != 1:
        return EvidenceRefused("space_denied")
    (space_name,) = found.spaces
    try:
        spec = spaces_of(calculation.facts["policy"]).get(space_name)
    except ValueError:
        return EvidenceRefused("invalid")
    space_id = calculation.workspace.named.get(space_name)
    if (
        spec is None
        or space_name == WORKSPACE
        or parent_id not in spec.rooms
        or operation.server not in spec.mcp_servers
        or space_id is None
        or calculation.workspace.pinned.get(parent_id) != space_id
        or found.standing != "member"
    ):
        return EvidenceRefused("space_denied")
    (opened,) = calculation.open_spaces(operation.server)
    if opened.settings is None:
        return EvidenceRefused("space_denied")
    room_claim = signed_room_of(found)
    if room_claim not in ("team", "narrow"):
        return EvidenceRefused("space_denied")

    members_by_id = {member.id: member for member in members}
    if thread is not None and not found.all_readers_internal:
        return EvidenceRefused("not_internal")
    internal_roles = frozenset(policy.internal_role_ids)
    viewers: list[SignedViewer] = []
    for viewer_id in sorted(found.readers):
        member = members_by_id.get(viewer_id)
        if member is None or member.is_bot:
            return EvidenceRefused("not_internal")
        if thread is None and internal_roles.isdisjoint(member.role_ids):
            return EvidenceRefused("not_internal")
        viewers.append(SignedViewer(member.id, member.role_ids))
    if (
        expected_viewers is not None
        and frozenset(v.discord_id for v in viewers) != expected_viewers
    ):
        return EvidenceRefused("audience_changed")

    history = None
    if proof is not None and facts is not None:
        history = confirmed_history(calculation.history(), raw=raw.facts, rows=rows)
        member = members_by_id[proof.bot_user_id]  # the encoder verified the certified bot
        if not certified_bot_can_read(
            member, raw=raw.facts, checked_at=checked_at, history=history, parent_id=parent_id
        ):
            return EvidenceRefused("policy_denied")

    restrictions = await calculation.restrictions_in(session, operation)
    rule = receiver_restriction(restrictions, server=operation.server, tool=tool)
    if rule == "deny" or (rule == "ask" and refuse_ask):
        return EvidenceRefused("policy_denied")
    if pending:
        return EvidenceRefused("synchronizing")

    assert proof is not None and valid_until is not None
    assert category_id is not None and history is not None
    deadline = (
        proof.ready_by
        if isinstance(proof, LiveGuild)
        else evidence_deadline(
            sampled_at=evidence.sampled_at, checked_at=checked_at, valid_until=valid_until
        )
    )
    if deadline is None:
        return EvidenceRefused("unavailable")
    if routine:
        if not evidence_window_live(deadline):
            return EvidenceRefused("unavailable")
        return RoutineRoomEvidence(
            operation.server,
            parent_id,
            thread_id,
            category_id,
            space_name,
            opened.settings,
            history,
            evidence.base.rev,
            deadline,
        )
    assert isinstance(caller.person, UUID) and thread_id is not None and thread_type is not None
    asker_platform_admin = certified_platform_admin(members_by_id[asker_id], raw=raw.facts)
    try:
        person = await document_person(
            session,
            tenant_id=evidence.tenant_id,
            account_id=caller.person,
            platform_user_id=asker_id,
        )
    except PersonalEmailUnreadable:
        # It names nobody, and a read that needs no address goes on without one.
        log.warning(
            "door.address_contradictory",
            workspace_id=evidence.guild_id,
            account_id=str(caller.person),
        )
        person = Person(str(caller.person))
    return EvidenceCandidate(
        _RoomEvidence(
            evidence.tenant_id,
            evidence.guild_id,
            thread_id,
            thread_type,
            parent_id,
            category_id,
            operation.server,
            asker_id,
            person,
            "member",
            asker_platform_admin,
            space_name,
            opened.settings,
            room_claim,
            tuple(viewers),
            history,
            room,
            restrictions,
            effective,
            evidence.base.rev,
            evidence.base.digest,
            proof.generation if isinstance(proof, StoredProof) else None,
            proof.certification if isinstance(proof, StoredProof) else None,
        ),
        proof,
        checked_at,
        valid_until,
        deadline,
    )


def begin_evidence_confirmation(
    session: AsyncSession, *, checked_at: datetime, valid_until: datetime, deadline: float
) -> float | EvidenceRefused:
    if (
        not clean_evidence_transaction(session)
        or not valid_evidence_timestamp(checked_at)
        or not valid_evidence_timestamp(valid_until)
    ):
        return EvidenceRefused("invalid")
    now = _monotonic()
    if (
        checked_at >= valid_until
        or not finite_number(deadline)
        or not finite_number(now)
        or not 0 <= now < deadline
    ):
        return EvidenceRefused("unavailable")
    return now


def finish_evidence_confirmation(
    *,
    sampled_at: float,
    proof: StoredProof,
    checked_at: datetime,
    valid_until: datetime,
    deadline: float,
    confirmation: ProofConfirmation | ProofReadRefusal,
) -> EvidenceWindow | EvidenceRefused:
    if isinstance(confirmation, ProofReadRefusal):
        return EvidenceRefused(_PROOF_REASONS[confirmation])
    if (
        not finite_number(sampled_at)
        or sampled_at < 0
        or not finite_number(confirmation.sampled_at)
        or confirmation.sampled_at < sampled_at
        or not finite_number(deadline)
        or deadline <= 0
    ):
        return EvidenceRefused("unavailable")
    if (
        not valid_evidence_timestamp(checked_at)
        or not valid_evidence_timestamp(valid_until)
        or not valid_evidence_timestamp(confirmation.checked_at)
        or not valid_evidence_timestamp(confirmation.fresh_until)
        or confirmation.checked_at < checked_at
    ):
        return EvidenceRefused("invalid")
    bounds = _proof_bounds(proof)
    if isinstance(bounds, EvidenceRefused):
        return bounds
    valid_until = min(valid_until, *bounds, confirmation.fresh_until)
    observed_deadline = _window_deadline(
        confirmation.sampled_at, confirmation.checked_at, valid_until
    )
    if observed_deadline is None:
        return EvidenceRefused("unavailable")
    deadline = min(deadline, observed_deadline)
    now = _monotonic()
    if not finite_number(now) or not confirmation.sampled_at <= now < deadline:
        return EvidenceRefused("unavailable")
    return EvidenceWindow(confirmation.checked_at, valid_until, deadline)


async def confirm_evidence_window(
    session: AsyncSession,
    *,
    proof: StoredProof,
    checked_at: datetime,
    valid_until: datetime,
    deadline: float,
) -> EvidenceWindow | EvidenceRefused:
    sampled_at = begin_evidence_confirmation(
        session, checked_at=checked_at, valid_until=valid_until, deadline=deadline
    )
    if isinstance(sampled_at, EvidenceRefused):
        return sampled_at
    confirmation = await confirm_proof_in(session, proof=proof)
    return finish_evidence_confirmation(
        sampled_at=sampled_at,
        proof=proof,
        checked_at=checked_at,
        valid_until=valid_until,
        deadline=deadline,
        confirmation=confirmation,
    )


async def confirm_signed_evidence(
    session: AsyncSession, *, candidate: EvidenceCandidate
) -> SignedEvidence | EvidenceRefused:
    """Confirm the exact proof on the caller's lock-holding transaction."""
    if isinstance(candidate.proof, LiveGuild):
        if not clean_evidence_transaction(session):
            return EvidenceRefused("invalid")
        if not evidence_window_live(candidate.deadline) or not await candidate.proof.confirm_in(
            session, candidate.facts.tenant_id, deadline=candidate.deadline
        ):
            return EvidenceRefused("unavailable")
        if not evidence_window_live(candidate.deadline):
            return EvidenceRefused("unavailable")
        return SignedEvidence(
            **{field.name: getattr(candidate.facts, field.name) for field in fields(_RoomEvidence)},
            checked_at=candidate.checked_at,
            valid_until=candidate.valid_until,
            deadline=candidate.deadline,
        )
    window = await confirm_evidence_window(
        session,
        proof=candidate.proof,
        checked_at=candidate.checked_at,
        valid_until=candidate.valid_until,
        deadline=candidate.deadline,
    )
    if isinstance(window, EvidenceRefused):
        return window
    return SignedEvidence(
        **{field.name: getattr(candidate.facts, field.name) for field in fields(_RoomEvidence)},
        checked_at=window.checked_at,
        valid_until=window.valid_until,
        deadline=window.deadline,
    )
