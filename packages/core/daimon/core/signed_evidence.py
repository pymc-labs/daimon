"""Decide and confirm evidence for a signed read in a public Discord thread."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Final, Literal, TypeGuard, cast
from uuid import UUID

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
from daimon.core.db_transient import is_database_io_failure
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.native_admins import is_guild_admin_by_permissions
from daimon.core.permissions import ChannelPermissions, channel_permissions
from daimon.core.place_decision import (
    History,
    Operation,
    Restriction,
    calculate_place_in,
    is_receiver_tool_restricted,
    room_maps,
)
from daimon.core.signed_contents import (
    AGE_ROOM_TYPES,
    THREAD_PARENT_TYPES,
    ScanFacts,
    decode_scan_facts,
    is_canonical_id,
    signed_contents,
    signed_room_allowed,
)
from daimon.core.spaces import WORKSPACE, signed_room_of, spaces_of
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy_and_revision,
    spaces_on,
)
from daimon.core.stores.audience_facts import StoredChannelFact, list_channel_facts
from daimon.core.stores.discord_raw_facts import Channel, Member, RawFacts, raw_facts_in
from daimon.core.stores.discord_signed_evidence import (
    SIGNED_PROOF_S,
    SIGNED_SCAN_S,
    ProofReadRefusal,
    StoredProof,
    confirm_proof_in,
    mirror_matches,
    read_proof_in,
)
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import list_synced
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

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
    asker_standing: Literal["member"]
    asker_platform_admin: bool
    space_name: str
    room_claim: Literal["team", "narrow"]
    viewers: tuple[SignedViewer, ...]
    history: History
    room: ChannelPermissions
    restrictions: tuple[Restriction, ...]
    policy: TenantAccessPolicy
    policy_rev: int
    policy_digest: str
    generation: int
    certification: int


@dataclass(frozen=True, slots=True)
class EvidenceCandidate:
    facts: _RoomEvidence
    proof: StoredProof
    checked_at: datetime
    valid_until: datetime
    deadline: float


@dataclass(frozen=True, slots=True)
class SignedEvidence(_RoomEvidence):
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


def _clean_transaction(session: AsyncSession) -> bool:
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


def _confirmed_history(
    history: History, *, raw: RawFacts, rows: Sequence[StoredChannelFact], scan_facts: ScanFacts
) -> History:
    channels = {channel.id: channel for channel in raw.channels}
    ordinary = {row.channel_id: row for row in rows}
    prefix = f"discord:{raw.guild_id}:"
    kept_rooms = {
        key
        for key in history.rooms
        if key.startswith(prefix)
        and (channel := channels.get(key[len(prefix) :])) is not None
        and channel.type in AGE_ROOM_TYPES
        and (row := ordinary.get(channel.id)) is not None
        and not row.public_thread
        and signed_room_allowed(
            channel.id,
            categories=scan_facts.categories,
            room_nsfw=scan_facts.room_nsfw,
            category_nsfw=scan_facts.category_nsfw,
        )
    }
    closed_threads = set(history.closed_threads) | {
        prefix + thread_id for thread_id in scan_facts.unknown_threads
    }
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


def _bot_can_read(
    bot: DiscordMember,
    *,
    raw: RawFacts,
    channels: Mapping[str, Channel],
    parent_id: str,
    history: History,
) -> bool:
    base = discord_base_permissions(bot, guild_id=raw.guild_id, role_permissions=raw.roles)
    required = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
    room_ids = {parent_id, *(key.rsplit(":", 1)[1] for key in history.rooms)}
    for room_id in room_ids:
        bits = discord_channel_permissions(
            bot,
            guild_id=raw.guild_id,
            base_permissions=base,
            overwrites=tuple(
                DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
                for o in channels[room_id].overwrites
            ),
        )
        if not (bits & DISCORD_ADMINISTRATOR or bits & required == required):
            return False
    return True


async def signed_evidence_in(
    session: AsyncSession,
    *,
    caller: CallPlace,
    operation: Operation,
    expected_viewers: frozenset[str] | None = None,
) -> EvidenceCandidate | EvidenceRefused:
    """Calculate room evidence in the caller's fresh read-only snapshot."""
    if not _clean_transaction(session):
        return EvidenceRefused("invalid")
    if (
        caller.path != ("turn", "discord", "channel")
        or not isinstance(caller.person, UUID)
        or not caller.attended
        or caller.routine_id is not None
        or caller.reach
    ):
        return EvidenceRefused("invalid")
    asker_id, parent_id, thread_id = caller.asker_user_id, caller.room_id, caller.thread_id
    if (
        not is_canonical_id(asker_id)
        or not is_canonical_id(parent_id)
        or not is_canonical_id(thread_id)
        or parent_id == thread_id
    ):
        return EvidenceRefused("invalid")
    if not caller.public_thread:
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

    tenant_id = caller.tenant_id
    sampled_at = _monotonic()
    snapshot = await read_proof_in(session, tenant_id=tenant_id)
    if isinstance(snapshot, ProofReadRefusal):
        return EvidenceRefused(_PROOF_REASONS[snapshot])
    checked_at = snapshot.checked_at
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
    except (AccessPolicyUnreadable, ValidationError):
        return EvidenceRefused("invalid")
    if not policy.internal_role_ids:
        return EvidenceRefused("not_internal")

    raw = await raw_facts_in(session, tenant_id)
    if raw is not None and raw.facts.guild_id != guild_id:
        return EvidenceRefused("invalid")
    if raw is None or raw.generation <= 0 or not raw.usable(checked_at):
        return EvidenceRefused("unavailable")
    rows = await list_channel_facts(session, tenant_id=tenant_id)
    proof = snapshot.proof
    if proof is not None and proof.generation > raw.generation:
        return EvidenceRefused("invalid")
    if proof is not None and proof.generation < raw.generation:
        proof = None
    pending = proof is None
    valid_until = None
    facts = None
    if proof is not None:
        if not proof.scan_started_at <= proof.confirmed_at <= checked_at:
            return EvidenceRefused("invalid")
        assert raw.fresh_until is not None  # usable publication
        valid_until = min(
            proof.scan_started_at + timedelta(seconds=SIGNED_SCAN_S),
            proof.confirmed_at + timedelta(seconds=SIGNED_PROOF_S),
            raw.fresh_until,
        )
        if checked_at >= valid_until:
            return EvidenceRefused("unavailable")
        try:
            facts, digest = await asyncio.to_thread(_contents_digest, raw.facts, rows, proof)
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
    if not await mirror_matches(session, tenant_id, members):
        if tenant_id in await list_synced(session, tenant_ids=(tenant_id,)):
            return EvidenceRefused("audience_changed")
        pending = True

    channels = {channel.id: channel for channel in raw.facts.channels}
    ordinary = {row.channel_id: row for row in rows}
    parent, parent_row = channels.get(parent_id), ordinary.get(parent_id)
    if parent is None or parent_row is None or parent_row.public_thread:
        return EvidenceRefused("not_public")
    if parent.type not in AGE_ROOM_TYPES:
        return EvidenceRefused("not_public")
    thread, thread_row = channels.get(thread_id), ordinary.get(thread_id)
    thread_type = None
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
        if (
            facts.preview_features
            or facts.nsfw_level not in {0, 2}
            or not signed_room_allowed(
                parent_id,
                categories=facts.categories,
                room_nsfw=facts.room_nsfw,
                category_nsfw=facts.category_nsfw,
            )
            or thread_id in facts.unknown_threads
        ):
            return EvidenceRefused("policy_denied")
    if thread is None:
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
        channel_id=thread_id,
        parent_channel_id=parent_id,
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
        history = _confirmed_history(
            calculation.history(), raw=raw.facts, rows=rows, scan_facts=facts
        )
        member = members_by_id[proof.bot_user_id]  # the encoder verified the certified bot
        bot = DiscordMember(
            user_id=member.id,
            role_ids=frozenset(member.role_ids),
            is_owner=member.id == raw.facts.owner_id,
            timed_out=member.timed_out_until is not None and member.timed_out_until > checked_at,
        )
        if not _bot_can_read(
            bot, raw=raw.facts, channels=channels, parent_id=parent_id, history=history
        ):
            return EvidenceRefused("policy_denied")

    restrictions = await calculation.restrictions_in(session, operation)
    if is_receiver_tool_restricted(restrictions, server=operation.server, tool=tool):
        return EvidenceRefused("policy_denied")
    if pending:
        return EvidenceRefused("synchronizing")

    assert proof is not None and valid_until is not None
    assert thread_type is not None and category_id is not None and history is not None
    deadline = sampled_at + (valid_until - checked_at).total_seconds()
    if _monotonic() >= deadline:
        return EvidenceRefused("unavailable")
    member = members_by_id[asker_id]
    bits = discord_base_permissions(
        DiscordMember(
            user_id=member.id,
            role_ids=frozenset(member.role_ids),
            is_owner=member.id == raw.facts.owner_id,
        ),
        guild_id=raw.facts.guild_id,
        role_permissions=raw.facts.roles,
    )
    asker_platform_admin = is_guild_admin_by_permissions(
        user_id=int(member.id),
        owner_id=int(raw.facts.owner_id),
        administrator=bool(bits & DISCORD_ADMINISTRATOR),
        manage_guild=bool(bits & DISCORD_MANAGE_GUILD),
    )
    return EvidenceCandidate(
        _RoomEvidence(
            tenant_id,
            guild_id,
            thread_id,
            thread_type,
            parent_id,
            category_id,
            operation.server,
            asker_id,
            "member",
            asker_platform_admin,
            space_name,
            room_claim,
            tuple(viewers),
            history,
            room,
            restrictions,
            effective,
            base.rev,
            base.digest,
            proof.generation,
            proof.certification,
        ),
        proof,
        checked_at,
        valid_until,
        deadline,
    )


async def confirm_signed_evidence(
    session: AsyncSession, *, candidate: EvidenceCandidate
) -> SignedEvidence | EvidenceRefused:
    """Confirm the exact proof on the caller's lock-holding transaction."""
    if not _clean_transaction(session):
        return EvidenceRefused("invalid")
    if _monotonic() >= candidate.deadline:
        return EvidenceRefused("unavailable")

    proof = candidate.proof
    confirmation = await confirm_proof_in(session, proof=proof)
    if isinstance(confirmation, ProofReadRefusal):
        return EvidenceRefused(_PROOF_REASONS[confirmation])
    if confirmation.checked_at < candidate.checked_at:
        return EvidenceRefused("invalid")
    valid_until = min(
        candidate.valid_until,
        proof.scan_started_at + timedelta(seconds=SIGNED_SCAN_S),
        proof.confirmed_at + timedelta(seconds=SIGNED_PROOF_S),
        confirmation.fresh_until,
    )
    deadline = min(
        candidate.deadline,
        confirmation.sampled_at + (valid_until - confirmation.checked_at).total_seconds(),
    )
    if confirmation.checked_at >= valid_until or _monotonic() >= deadline:
        return EvidenceRefused("unavailable")
    return SignedEvidence(
        **{field.name: getattr(candidate.facts, field.name) for field in fields(_RoomEvidence)},
        checked_at=confirmation.checked_at,
        valid_until=valid_until,
        deadline=deadline,
    )
