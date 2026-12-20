"""Qualify and maintain stored evidence on the isolated Discord worker."""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from hashlib import sha256
from typing import Final, Literal
from uuid import UUID

import structlog
from daimon.core.audience_facts import is_client_name
from daimon.core.db import read_only_snapshot
from daimon.core.signed_contents import (
    PERMISSION_MASK,
    ROOM_TYPES,
    THREAD_PARENT_TYPES,
    ScanFacts,
    signed_contents,
)
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy_and_revision,
    spaces_on,
)
from daimon.core.stores.audience_facts import list_channel_facts
from daimon.core.stores.discord_raw_facts import Member, RawFacts, raw_facts_in
from daimon.core.stores.discord_signed_evidence import (
    SIGNED_SCAN_S,
    CertificationSample,
    EvidenceRefusal,
    grant,
    mirror_matches,
    renew,
    sample,
    withdraw,
)
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession

from . import signed_worker as worker
from .audience_raw import raw_facts_of
from .audience_rest import ParsedScan, ValidationError, validate_rest_payloads
from .member_sync import tenant_of
from .signed_events import (
    CertifiedProjection,
    EventEffect,
    GatewayState,
    ReadyAllocation,
    ScanTicket,
    SignedNotice,
    WriterState,
    classify_frame,
)
from .signed_worker import (
    Claim,
    MirrorFinished,
    Offered,
    Publication,
    Report,
    Roles,
    Sessions,
    SignedInbox,
    WorkerConfig,
)

SIGNED_REFRESH_S: Final = 5.0
SIGNED_RETRY_S: Final = 1.0

_log = structlog.get_logger(__name__)
_NEVER = math.inf

type Reason = Literal[
    "ineligible",
    "owner",
    "gateway",
    "service_gap",
    "clock",
    "lost",
    "changed",
    "unknown",
    "writer",
    "crossed",
    "ticket",
    "publication",
    "validation",
    "generation",
    "contents",
    "mirror",
    "policy",
    "not_current",
    "timeout",
    "database",
    "stopped",
    "worker_failed",
]
type Phase = Literal[
    "service", "classify", "allocate", "validate", "compare", "grant", "renew", "withdraw"
]

_INVALIDATIONS: Final[Mapping[str, Reason]] = {
    "gateway_age": "service_gap",
    "wake_failed": "service_gap",
    "elapsed_invalid": "clock",
    "mirror_entry": "writer",
    "mirror_failed": "writer",
    "raw_failed": "writer",
    "retirement": "writer",
    "closure": "writer",
    "commit_uncertain": "writer",
}

_VALIDATION_FIELDS = frozenset(
    {
        "guild",
        "guild_id",
        "owner_id",
        "roles",
        "role",
        "role_id",
        "role_permissions",
        "channels",
        "channel",
        "channel_type",
        "channel_id",
        "channel_name",
        "overwrites",
        "overwrite",
        "overwrite_type",
        "overwrite_id",
        "overwrite_allow",
        "overwrite_deny",
        "threads",
        "thread",
        "thread_type",
        "thread_id",
        "thread_name",
        "thread_parent",
        "members",
        "member",
        "member_user",
        "member_id",
        "member_role",
        "timeout",
    }
)
_VALIDATION_CAUSES = frozenset(
    {
        "now_timezone",
        "invalid_id",
        "guild_id_mismatch",
        "permission_bits",
        "role_duplicate",
        "everyone_role_missing",
        "member_page_too_long",
        "member_page_short",
        "member_pages_incomplete",
        "member_order",
        "owner_not_a_member",
        "member_role_unresolved",
        "member_role_duplicate",
        "member_bot",
        "timeout",
        "timeout_timezone",
        "bot_missing",
        "bot_not_bot",
        "guild_features_missing",
        "guild_features_invalid",
        "guild_nsfw_level_missing",
        "guild_nsfw_level_invalid",
        "channel_duplicate",
        "channel_flags",
        "channel_masked",
        "permission_shape",
        "channel_type",
        "overwrite_type",
        "overwrite_duplicate",
        "overwrite_role_unresolved",
        "category_missing",
        "category_invalid",
        "thread_type",
        "thread_parent_unresolved",
        "thread_metadata",
        "thread_archived",
    }
) | frozenset(f"{name}_missing" for name in _VALIDATION_FIELDS)


@dataclass(frozen=True)
class PublicationKey:
    n: int
    generation: int
    roles: Roles = field(repr=False)


@dataclass(frozen=True)
class Versions:
    mirror: int
    raw: int
    ordinary: int


@dataclass(frozen=True)
class Barrier:
    G: int
    t: UUID = field(repr=False)
    epoch: int
    socket_epoch: int
    owner_key: int = field(repr=False)
    bot_user_id: str = field(repr=False)
    publication: PublicationKey | None
    versions: Versions | None


@dataclass(frozen=True)
class Compared:
    claim: Claim
    publication: PublicationKey
    digest: bytes = field(repr=False)
    projection: CertifiedProjection = field(repr=False)
    barrier: Barrier


@dataclass(frozen=True)
class Proof:
    claim: Claim
    publication: PublicationKey
    confirmed_at: datetime
    projection: CertifiedProjection = field(repr=False)


@dataclass
class _Guild:
    G: int
    t: UUID
    epoch: int = 0
    writers: WriterState | None = None
    roles: Roles | None = None
    publication: PublicationKey | None = None
    taken: Claim | None = None
    parsed: bool = False
    candidate: tuple[Publication, Claim] | None = field(default=None, repr=False)
    proof: Proof | None = None
    offered: Offered | None = None
    submitted: int | None = None
    withdraw_through: int | None = None
    withdrawal_reason: tuple[Reason, str | None] = ("changed", None)
    allocate_due: float = 0.0
    refresh_due: float = _NEVER
    renew_due: float = _NEVER
    withdraw_due: float = _NEVER
    last_refusal: tuple[Reason, str | None, str | None] | None = None
    last_withdrawal_error: tuple[Reason, str | None, str] | None = None

    @property
    def versions(self) -> Versions | None:
        state = self.writers
        if state is None:
            return None
        return Versions(state.mirror_version, state.raw_version, state.ordinary_version)

    @property
    def quiet(self) -> bool:
        state = self.writers
        return state is not None and not (
            state.mirror_active
            or state.raw_due
            or state.raw_active
            or state.retirement_due
            or state.retirement_active
            or state.closure_due
            or state.closure_active
        )


class _Refused(Exception):
    def __init__(self, reason: Reason, cause: str | None = None) -> None:
        self.reason: Reason = reason
        self.cause = cause


class _Crossed(_Refused):
    def __init__(self, cause: str = "interval") -> None:
        super().__init__("crossed", cause)


class _InvalidNotice(Exception):
    def __init__(self, cause: str = "notice_invalid") -> None:
        self.cause = cause


def _member_roles(member: Member, guild: str) -> tuple[str, ...]:
    return tuple(sorted(set(member.role_ids) - {guild}))


def projection_of(raw: RawFacts, *, bot_user_id: str, scan_facts: ScanFacts) -> CertifiedProjection:
    channels: dict[str, tuple[int, str | None, bool, tuple[tuple[int, str, int, int], ...]]] = {}
    for channel in raw.channels:
        overwrites = sorted(
            (
                entry.target_type,
                entry.target_id,
                entry.allow & PERMISSION_MASK,
                entry.deny & PERMISSION_MASK,
            )
            for entry in channel.overwrites
        )
        channels[channel.id] = (
            channel.type,
            channel.parent_id if channel.type in THREAD_PARENT_TYPES else None,
            channel.type in ROOM_TYPES and is_client_name(channel.name),
            tuple(entry for entry in overwrites if entry[2] or entry[3]),
        )
    return CertifiedProjection(
        raw.guild_id,
        raw.owner_id,
        bot_user_id,
        raw.roles,
        {member.id: (member.is_bot, _member_roles(member, raw.guild_id)) for member in raw.members},
        channels,
        scan_facts,
    )


def _gateway_cause(state: GatewayState, guild: int) -> str | None:
    if not state.connected:
        return "disconnected"
    if not state.leased:
        return "unleased"
    if not state.hook_current:
        return "hook_displaced"
    if not state.members_intent:
        return "members_intent"
    if state.bot_user_id is None:
        return "bot_missing"
    if guild not in state.allowed_available:
        return "guild_unavailable"
    return None


def _healthy_age(now: float, earlier: float | None) -> bool:
    return earlier is not None and 0 <= now - earlier < worker.SIGNED_MAX_GAP_S


async def run_proof(config: WorkerConfig, inbox: SignedInbox, sessions: Sessions) -> None:
    await SignedProof(config, inbox, sessions).run()


class SignedProof:
    def __init__(self, config: WorkerConfig, inbox: SignedInbox, sessions: Sessions) -> None:
        self.config = config
        self.inbox = inbox
        self.sessions = sessions
        self.processed: int = inbox.base_issued
        self._guilds: dict[UUID, _Guild] = {}
        self._projections: dict[int, CertifiedProjection] = {}
        self._gateway: GatewayState | None = None
        self._report: Report | None = None
        self._owner_key: int | None = None
        self._held_notice: SignedNotice | None = None
        self._lost = False
        self._last_elapsed: float | None = None
        self._primary: datetime | None = None
        self._primary_recovering = False
        self._service_gap: str | None = None
        self._service_request: int | None = None
        self._watchdog_handle: asyncio.TimerHandle | None = None
        self._deadline = _NEVER
        self._phase: Phase = "service"
        self._failure_cause = "eligibility"
        self._retried: set[UUID] = set()
        self._waiting: dict[tuple[UUID, str], None] = {}

    async def run(self) -> None:
        self._watchdog()
        try:
            while not self._stopping():
                self._phase = "service"
                if not any(
                    guild.withdraw_through is not None and guild.withdraw_due == 0.0
                    for guild in self._guilds.values()
                ):
                    await self._drain()
                if self._stopping():
                    break
                delay = await self._maintain()
                await asyncio.sleep(delay)
        finally:
            if self._watchdog_handle is not None:
                self._watchdog_handle.cancel()
            for guild in self._guilds.values():
                self._drop_candidate(guild)
            if self._held_notice is not None:
                self._discard(self._held_notice)
                self._held_notice = None

    def _stopping(self) -> bool:
        return self.inbox.stopped or self.inbox.failed or self.inbox.head().stopped

    def _now(self) -> float | None:
        try:
            now = self.inbox.clock()
        except Exception:
            self._interrupt_service("elapsed_invalid")
            return None
        if not math.isfinite(now) or (self._last_elapsed is not None and now < self._last_elapsed):
            self._interrupt_service("elapsed_invalid")
            return None
        self._last_elapsed = now
        return now

    def _interrupt_service(self, cause: str) -> None:
        if self._service_gap is None:
            reason = "clock" if cause == "elapsed_invalid" else "service_gap"
            self._invalidate_all(reason, cause)
        if self._service_gap != cause:
            self._service_gap = cause
            self._service_request = None
        self._report = None

    def _watchdog(self) -> None:
        if self._stopping():
            return
        now = self._now()
        if now is not None:
            old = self.inbox.worker_at
            if old is not None and not _healthy_age(now, old):
                self._interrupt_service("worker_age")
            head = self.inbox.head()
            if head.gateway_at is not None and not _healthy_age(now, head.gateway_at):
                self._interrupt_service("gateway_age")
            self.inbox.worker_at = now
        self._watchdog_handle = asyncio.get_running_loop().call_later(
            worker.SIGNED_WATCHDOG_S, self._watchdog
        )

    def _observe_primary(self, stamp: datetime | None) -> None:
        if stamp is None or stamp.utcoffset() is None:
            self._invalidate_all("clock", "primary_invalid")
            raise _Refused("clock", "primary_invalid")
        previous = self._primary
        if previous is not None and (
            stamp < previous or (self._primary_recovering and stamp == previous)
        ):
            if not self._primary_recovering:
                self._primary_recovering = True
                self._invalidate_all("clock", "primary_regressed")
            raise _Refused("clock", "primary_regressed")
        self._primary = stamp
        self._primary_recovering = False

    def _observe_loss(self) -> None:
        if self.inbox.lost or self.inbox.head().lost_through > self.inbox.base_issued:
            self._lose("handoff")

    async def _drain(self) -> None:
        through = self.inbox.head().issued
        while not self._stopping():
            for _ in range(worker.SIGNED_BATCH):
                self._observe_loss()
                notice = self._held_notice or self.inbox.pop()
                if notice is None:
                    return
                self._held_notice = None
                if self._lost:
                    self._discard(notice)
                    continue
                try:
                    if notice.n != self.processed + 1:
                        raise _InvalidNotice("number_gap")
                    if self.processed == self.inbox.base_issued and notice.kind != "report":
                        raise _InvalidNotice("number_gap")
                    if notice.kind == "take" and isinstance(notice.payload, Claim):
                        accepted = self.inbox.accept_claim(notice.payload)
                        if accepted is None:
                            self._held_notice = notice
                            return
                        if not accepted:
                            raise _InvalidNotice()
                    self._apply(notice)
                except _InvalidNotice as error:
                    self._lose(error.cause)
                    if (
                        isinstance(notice.payload, Publication)
                        and notice.payload.ticket is not None
                    ):
                        self.inbox.release_scan(notice.payload.ticket)
                else:
                    self.processed = notice.n
                    if isinstance(notice.payload, Report) and self._report is notice.payload:
                        self.inbox.report_applied(notice.n, notice.payload)
                finally:
                    if self._held_notice is None:
                        self.inbox.released(notice)
                if self.processed >= through:
                    return
            await asyncio.sleep(0)
            if self._lost:
                return

    def _discard(self, notice: SignedNotice) -> None:
        if isinstance(notice.payload, Publication) and notice.payload.ticket is not None:
            self.inbox.release_scan(notice.payload.ticket)
        self.inbox.released(notice)

    def _apply(self, notice: SignedNotice) -> None:
        match notice.kind:
            case (
                "frame"
                | "ownership_probe_failed"
                | "ownership_discarding"
                | "ownership_restored"
                | "report"
                | "gateway_changed"
                | "stop"
            ):
                if notice.guild_id is not None or notice.tenant_id is not None:
                    raise _InvalidNotice()
                self._apply_global(notice)
            case "writers_changed" | "mirror_started" | "mirror_finished":
                if notice.guild_id is not None or notice.tenant_id is None:
                    raise _InvalidNotice()
                payload = notice.payload
                state = payload.state if isinstance(payload, MirrorFinished) else payload
                if not isinstance(state, WriterState) or (
                    (notice.kind == "mirror_finished") != isinstance(payload, MirrorFinished)
                ):
                    raise _InvalidNotice()
                guild = self._guilds.get(notice.tenant_id)
                if guild is not None:
                    self._apply_writers(guild, state, notice.kind)
                    if isinstance(payload, MirrorFinished) and not payload.ok:
                        self._invalidate(guild.t, "writer", "mirror_failed")
            case "invalidate":
                cause = notice.payload
                if (
                    notice.guild_id is not None
                    or not isinstance(cause, str)
                    or cause not in _INVALIDATIONS
                ):
                    raise _InvalidNotice()
                if _INVALIDATIONS[cause] in ("service_gap", "clock"):
                    if notice.tenant_id is not None:
                        raise _InvalidNotice()
                    self._interrupt_service(cause)
                elif notice.tenant_id is None:
                    self._invalidate_all(_INVALIDATIONS[cause], cause)
                else:
                    self._invalidate(notice.tenant_id, _INVALIDATIONS[cause], cause)
            case "take" | "parsed" | "abandon" | "published":
                G, t = notice.guild_id, notice.tenant_id
                if G is None or t is None or tenant_of(G) != t:
                    raise _InvalidNotice()
                guild = self._guilds.get(t)
                if guild is None:
                    publication = notice.payload
                    if (
                        notice.kind == "published"
                        and isinstance(publication, Publication)
                        and publication.generation > 0
                        and publication.ticket is None
                        and publication.parsed is None
                        and publication.rooms is None
                    ):
                        return
                    raise _InvalidNotice()
                self._apply_scan(guild, notice)
            case _:
                raise _InvalidNotice()

    def _apply_global(self, notice: SignedNotice) -> None:
        payload = notice.payload
        if notice.kind == "frame" and isinstance(payload, str):
            self._classify(payload)
        elif notice.kind == "report" and isinstance(payload, Report):
            self._apply_report(notice.n, payload)
        elif notice.kind == "gateway_changed" and isinstance(payload, GatewayState):
            self._apply_gateway(payload)
        elif payload is None and notice.kind == "ownership_restored":
            self._owner_key = self.config.owner_key
            self._invalidate_all("owner", "unverified")
            self._report = None
        elif payload is None and notice.kind in ("ownership_probe_failed", "ownership_discarding"):
            self._owner_key = None
            self._invalidate_all(
                "owner", "probe_failed" if notice.kind == "ownership_probe_failed" else "discarding"
            )
        elif payload is None and notice.kind == "stop":
            self.inbox.stop()
        else:
            raise _InvalidNotice()

    @staticmethod
    def _effects(
        frame: str, projections: Mapping[int, CertifiedProjection]
    ) -> tuple[EventEffect, ...]:
        try:
            effects = classify_frame(frame, projections)
        except Exception as error:
            raise _InvalidNotice("classifier_failed") from error
        if (
            not isinstance(effects, tuple)  # pyright: ignore[reportUnnecessaryIsInstance]
            or not effects
            or any(
                not isinstance(effect, EventEffect)  # pyright: ignore[reportUnnecessaryIsInstance]
                or effect.decision not in ("no", "yes", "unknown")
                or (
                    effect.guild_id is not None
                    and (type(effect.guild_id) is not int or effect.guild_id <= 0)
                )
                for effect in effects
            )
        ):
            raise _InvalidNotice("classifier_failed")
        return effects

    def _classify(self, frame: str) -> None:
        for effect in self._effects(frame, self._projections):
            if effect.decision == "no":
                continue
            reason: Reason = "changed" if effect.decision == "yes" else "unknown"
            if effect.guild_id is None:
                self._invalidate_all(reason)
            else:
                self._invalidate(tenant_of(effect.guild_id), reason)

        pending = [
            guild
            for guild in self._guilds.values()
            if guild.taken is not None and guild.G in self._projections
        ]
        if not pending:
            return

        for effect in self._effects(frame, {}):
            if effect.decision == "no":
                continue
            for guild in pending:
                if effect.guild_id is None or effect.guild_id == guild.G:
                    guild.taken, guild.parsed = None, False

    def _apply_report(self, number: int, report: Report) -> None:
        if (
            not math.isfinite(report.at)
            or report.request < 0
            or report.request > self.inbox.requested_report
            or (self._report is not None and report.request < self._report.request)
        ):
            raise _InvalidNotice()
        verified = report.verified_owner_key == self.config.owner_key
        if number == self.inbox.base_issued + 1 and verified:
            self._owner_key = self.config.owner_key
        if not verified and self._owner_key is not None:
            self._owner_key = None
            self._invalidate_all("owner", "unverified")
        self._apply_gateway(report.gateway)
        for t, guild in self._guilds.items():
            state = report.writers.get(t)
            if state is None:
                # A complete report names every tracked guild.
                raise _InvalidNotice("writer_state_invalid")
            self._apply_writers(guild, state, "report")
        now = self._now()
        if now is None or not _healthy_age(now, report.at) or self._owner_key is None:
            return
        if self._service_gap is not None:
            if self._service_request is None or report.request < self._service_request:
                return
            self._service_gap = None
            self._service_request = None
        self._report = report

    def _apply_gateway(self, state: GatewayState) -> None:
        old = self._gateway
        self._gateway = state
        if old is not None and state.socket_epoch < old.socket_epoch:
            raise _InvalidNotice()
        for G in sorted(state.allowed_available):
            t = tenant_of(G)
            self._guilds.setdefault(t, _Guild(G, t))
        if old is None:
            return
        for guild in self._guilds.values():
            cause = _gateway_cause(state, guild.G)
            if state.socket_epoch != old.socket_epoch:
                cause = "socket_changed"
            elif old.bot_user_id is not None and old.bot_user_id != state.bot_user_id:
                cause = "bot_changed"
            if cause is not None and (state != old):
                self._invalidate(guild.t, "gateway", cause)

    def _apply_writers(self, guild: _Guild, state: WriterState, kind: str) -> None:
        old = guild.writers
        numbers = (
            state.mirror_version,
            state.mirror_active,
            state.raw_version,
            state.raw_active,
            state.ordinary_version,
            state.retirement_active,
            state.closure_active,
        )
        flags = (state.raw_due, state.retirement_due, state.closure_due)
        if any(type(value) is not int or value < 0 for value in numbers):
            raise _InvalidNotice("writer_state_invalid")
        if any(type(value) is not bool for value in flags):
            raise _InvalidNotice("writer_state_invalid")

        if old is not None:
            version = state.mirror_version - old.mirror_version
            active = state.mirror_active - old.mirror_active
            raw_changed = (old.raw_due, old.raw_active) != (
                state.raw_due,
                state.raw_active,
            )
            previous_ordinary = (
                old.retirement_due,
                old.retirement_active,
                old.closure_due,
                old.closure_active,
            )
            current_ordinary = (
                state.retirement_due,
                state.retirement_active,
                state.closure_due,
                state.closure_active,
            )
            ordinary_changed = current_ordinary != previous_ordinary

            if (
                version < abs(active)
                or (version + active) % 2
                or state.raw_version < old.raw_version + int(raw_changed)
                or state.ordinary_version < old.ordinary_version + int(ordinary_changed)
                or (kind == "mirror_started" and (version, active) != (1, 1))
                or (kind == "mirror_finished" and (version, active) != (1, -1))
            ):
                raise _InvalidNotice("writer_state_invalid")

            if version + active > 0:
                self._invalidate(guild.t, "writer", "mirror_entry")
            elif state.ordinary_version != old.ordinary_version:
                if state.retirement_due or state.retirement_active:
                    self._invalidate(guild.t, "writer", "retirement")
                elif state.closure_due or state.closure_active:
                    self._invalidate(guild.t, "writer", "closure")
                elif not ordinary_changed:
                    # Work began and ended between otherwise quiet reports.
                    self._invalidate(guild.t, "writer")

        guild.writers = state

    def _apply_scan(self, guild: _Guild, notice: SignedNotice) -> None:
        payload = notice.payload
        if notice.kind == "take" and isinstance(payload, Claim):
            self._require_ticket_scope(guild, payload.ticket)
            if payload.ticket.n != notice.n:
                raise _InvalidNotice()
            if guild.offered is not None and guild.offered.allocation is payload.ticket.allocation:
                self._forget_offer(guild)
            if self._claim_current(guild, payload):
                guild.taken, guild.parsed = payload, False
        elif notice.kind in ("parsed", "abandon") and isinstance(payload, ScanTicket):
            self._require_ticket_scope(guild, payload)
            if guild.taken is not None and guild.taken.ticket is payload:
                if notice.kind == "parsed" and not guild.parsed:
                    guild.parsed = True
                else:
                    guild.taken, guild.parsed = None, False
        elif notice.kind == "published" and isinstance(payload, Publication):
            self._published(guild, notice.n, payload)
        else:
            raise _InvalidNotice()

    @staticmethod
    def _require_ticket_scope(guild: _Guild, ticket: ScanTicket) -> None:
        if (ticket.guild_id, ticket.tenant_id, ticket.allocation.t) != (guild.G, guild.t, guild.t):
            raise _InvalidNotice()

    def _claim_current(self, guild: _Guild, claim: Claim) -> bool:
        allocation = claim.ticket.allocation
        state = self._gateway
        now = self._now()
        return (
            state is not None
            and _gateway_cause(state, guild.G) is None
            and self._owner_key == allocation.owner_key == self.config.owner_key
            and state.bot_user_id == allocation.bot_user_id
            and state.socket_epoch == allocation.socket_epoch
            and guild.epoch == allocation.epoch
            and now is not None
            and 0 <= now - claim.sampled_at < SIGNED_SCAN_S
        )

    def _published(self, guild: _Guild, number: int, publication: Publication) -> None:
        ticket, parsed = publication.ticket, publication.parsed
        self._retire(guild, "publication", "superseded")
        self._drop_candidate(guild)
        guild.publication = PublicationKey(number, publication.generation, publication.roles)
        taken, was_parsed = guild.taken, guild.parsed
        guild.taken, guild.parsed = None, False
        if publication.generation <= 0:
            raise _InvalidNotice()
        if ticket is None:
            if parsed is not None or publication.rooms is not None:
                raise _InvalidNotice()
            self._refusal(
                guild,
                "compare",
                "publication",
                "ordinary_only" if publication.raw else "raw_absent",
            )
            return
        self._require_ticket_scope(guild, ticket)
        if not publication.raw or not isinstance(parsed, ParsedScan) or publication.rooms is None:
            raise _InvalidNotice()
        if parsed.guild_id != str(guild.G) or parsed.snapshot.guild_id != parsed.guild_id:
            raise _InvalidNotice()
        if (
            taken is None
            or taken.ticket is not ticket
            or not was_parsed
            or not self._claim_current(guild, taken)
        ):
            self.inbox.release_scan(ticket)
            self._refusal(guild, "compare", "ticket", "identity")
            return
        if guild.roles != publication.roles:
            self.inbox.release_scan(ticket)
            self._invalidate(guild.t, "policy", "tuples_changed")
            return
        guild.candidate = publication, taken

    def _drop_candidate(self, guild: _Guild) -> None:
        candidate, guild.candidate = guild.candidate, None
        if candidate is not None:
            self.inbox.release_scan(candidate[1].ticket)

    def _retire(self, guild: _Guild, reason: Reason, cause: str | None) -> None:
        for affected in (
            guild.submitted,
            guild.proof.claim.ticket.allocation.k if guild.proof is not None else None,
        ):
            if affected is not None and (
                guild.withdraw_through is None or affected > guild.withdraw_through
            ):
                guild.withdraw_through = affected
                guild.withdrawal_reason = reason, cause
                guild.withdraw_due = 0.0
        guild.proof = None
        guild.submitted = None
        guild.renew_due = _NEVER
        self._projections.pop(guild.G, None)

    def _after(self, seconds: float) -> float:
        now = self._now()
        base = now if now is not None else (self._last_elapsed or 0.0)
        return base + seconds

    def _retry_at(self) -> float:
        return self._after(SIGNED_RETRY_S)

    def _defer(self, guild: _Guild, seconds: float) -> None:
        guild.allocate_due = max(guild.allocate_due, self._after(seconds))

    @staticmethod
    def _forget_offer(guild: _Guild) -> None:
        guild.offered = None
        guild.refresh_due = _NEVER

    @staticmethod
    def _blocked(guild: _Guild) -> bool:
        state = guild.writers
        return state is None or bool(
            state.mirror_active
            or state.retirement_due
            or state.retirement_active
            or state.closure_due
            or state.closure_active
        )

    def _invalidate(self, t: UUID, reason: Reason, cause: str | None = None) -> None:
        guild = self._guilds.get(t)
        if guild is None:
            return
        self._retire(guild, reason, cause)
        self._drop_candidate(guild)
        guild.epoch += 1
        guild.taken, guild.parsed = None, False
        self._forget_offer(guild)
        self.inbox.clear_ready(t)
        self._refusal(guild, self._phase, reason, cause)

    def _invalidate_all(self, reason: Reason, cause: str | None = None) -> None:
        for t in self._guilds:
            self._invalidate(t, reason, cause)

    def _lose(self, cause: str) -> None:
        if self._lost:
            return
        self.inbox.lost = self._lost = True
        self._invalidate_all("lost", cause)
        head = self.inbox.head()
        with suppress(Exception):
            _log.warning(
                "discord.signed.observation_lost",
                reason="lost",
                cause=cause,
                pending=max(0, head.issued - self.processed),
                frame_bytes=self.inbox._admitted_bytes - self.inbox._released_bytes,  # pyright: ignore[reportPrivateUsage]
            )

    def _refusal(
        self,
        guild: _Guild,
        phase: Phase,
        reason: Reason,
        cause: str | None = None,
        error: Exception | None = None,
    ) -> None:
        err_type = type(error).__name__ if error is not None else None
        identity = reason, cause, err_type
        if identity == guild.last_refusal:
            return
        guild.last_refusal = identity
        details: dict[str, str] = {}
        if cause is not None:
            details["cause"] = cause
        if err_type is not None:
            details["err_type"] = err_type
        with suppress(Exception):
            _log.info(
                "discord.signed.refused",
                guild_id=str(guild.G),
                phase=phase,
                reason=reason,
                **details,
            )

    def _service_healthy(self, now: float) -> bool:
        head = self.inbox.head()
        if not _healthy_age(now, head.gateway_at):
            self._interrupt_service("gateway_age")
            return False
        if not _healthy_age(now, self.inbox.worker_at):
            self._interrupt_service("worker_age")
            return False
        return True

    def _request_report(self) -> int:
        try:
            return self.inbox.request_report()
        except RuntimeError as error:
            self._observe_loss()
            self._interrupt_service("wake_failed")
            raise _Refused("service_gap", "wake_failed") from error

    def _capture(self, guild: _Guild, *, publication: bool) -> Barrier:
        state = self._gateway
        if state is None:
            raise _Refused("gateway", "disconnected")
        if (cause := _gateway_cause(state, guild.G)) is not None:
            raise _Refused("gateway", cause)
        if self._owner_key != self.config.owner_key:
            raise _Refused("owner", "unverified")
        assert state.bot_user_id is not None
        return Barrier(
            guild.G,
            guild.t,
            guild.epoch,
            state.socket_epoch,
            self.config.owner_key,
            state.bot_user_id,
            guild.publication if publication else None,
            guild.versions if publication else None,
        )

    def _positive_time(self) -> float:
        self._observe_loss()
        if self._stopping():
            raise _Refused("stopped")
        if self._lost:
            raise _Refused("lost", "handoff")
        now = self._now()
        if now is None:
            raise _Refused("clock", "elapsed_invalid")
        if not self._service_healthy(now) or self._service_gap is not None:
            raise _Refused("service_gap", self._service_gap)
        if now >= self._deadline:
            raise TimeoutError
        return now

    async def _check(
        self,
        barrier: Barrier,
        *,
        report_after: int | None = None,
        claim: Claim | None = None,
        proof: Proof | None = None,
    ) -> None:
        while True:
            self._positive_time()
            await self._drain()
            self._positive_time()
            head = self.inbox.head()
            report = self._report
            guild = self._guilds[barrier.t]
            current = self._capture(guild, publication=False)
            if (
                current.epoch != barrier.epoch
                or current.socket_epoch != barrier.socket_epoch
                or current.owner_key != barrier.owner_key
                or current.bot_user_id != barrier.bot_user_id
                or head.socket_epoch != barrier.socket_epoch
            ):
                raise _Crossed()
            if barrier.publication is not None:
                if guild.publication != barrier.publication:
                    raise _Crossed("publication")
                if guild.versions != barrier.versions:
                    raise _Crossed("writer_version")
                if not guild.quiet:
                    raise _Crossed("writer_busy")
                if guild.roles != barrier.publication.roles:
                    raise _Refused("policy", "tuples_changed")
            if proof is not None and guild.proof is not proof:
                raise _Crossed("publication")
            if claim is not None and not self._claim_current(guild, claim):
                raise _Refused("ticket", "expired")
            if (
                self.processed < head.issued
                or report is None
                or (report_after is not None and report.request < report_after)
            ):
                await asyncio.sleep(worker.SIGNED_IDLE_S)
                continue
            self._positive_time()
            if self.inbox.head().issued == self.processed:
                return

    async def _eligible(self, session: AsyncSession, t: UUID, G: int) -> Roles:
        if tenant_of(G) != t:
            raise _Refused("ineligible", "tenant_mismatch")
        tenant = await get_tenant(session, t)
        if tenant is None:
            raise _Refused("ineligible", "tenant_missing")
        if (tenant.id, tenant.platform, tenant.external_id) != (t, "discord", str(G)):
            raise _Refused("ineligible", "tenant_mismatch")
        if tenant.archived_at is not None:
            raise _Refused("ineligible", "archived")
        if not await spaces_on(session, t):
            raise _Refused("ineligible", "spaces_not_on")
        try:
            policy, _ = await load_access_policy_and_revision(session, tenant_id=t)
        except AccessPolicyUnreadable as error:
            raise _Refused("policy", "unreadable") from error
        if not policy.internal_role_ids:
            raise _Refused("ineligible", "internal_roles_empty")
        return policy.internal_role_ids, policy.team_role_ids, policy.team_room_ids

    @asynccontextmanager
    async def _session(self, *, comparison: bool = False) -> AsyncIterator[AsyncSession]:
        now = self._now()
        self._deadline = now + worker.SIGNED_DB_STEP_S if now is not None else _NEVER
        stack = AsyncExitStack()
        async with asyncio.timeout(worker.SIGNED_DB_STEP_S):
            try:
                if comparison:
                    session = await stack.enter_async_context(read_only_snapshot(self.sessions))
                else:
                    session = await stack.enter_async_context(self.sessions())
                    await stack.enter_async_context(session.begin())
                yield session
            except BaseException as error:
                await self._exit(stack, error)
                raise
            else:
                self._failure_cause = "transaction_exit"
                await self._exit(stack, None)
        now = self._now()
        if now is not None and now >= self._deadline:
            raise TimeoutError

    @staticmethod
    async def _exit(stack: AsyncExitStack, error: BaseException | None) -> None:
        # Keep the transaction owner alive through commit, rollback and close.
        exit_task = asyncio.create_task(
            stack.__aexit__(
                type(error) if error is not None else None,
                error,
                error.__traceback__ if error is not None else None,
            )
        )
        cancellation = None
        while not exit_task.done():
            try:
                await asyncio.shield(exit_task)
            except asyncio.CancelledError as stopped:
                if exit_task.cancelled():
                    raise
                cancellation = stopped
        exit_task.result()
        if cancellation is not None:
            raise cancellation

    def _failed_database(self, guild: _Guild, error: Exception) -> tuple[Reason, str]:
        reason: Reason = "timeout" if isinstance(error, TimeoutError) else "database"
        self._refusal(guild, self._phase, reason, self._failure_cause, error)
        return reason, self._failure_cause

    async def _allocate(self, G: int, t: UUID) -> None:
        guild = self._guilds[t]
        self._phase = "allocate"
        self._failure_cause = "eligibility"
        barrier = self._capture(guild, publication=False)

        async def checkpoint(
            stage: Literal["sample_clock", "owner", "write"], stamp: datetime | None
        ) -> None:
            if stage == "sample_clock":
                self._observe_primary(stamp)
                await self._check(barrier, report_after=self._request_report())
            else:
                await self._check(barrier)

        try:
            async with self._session() as session:
                await self._check(barrier)
                roles = await self._eligible(session, t, G)
                if guild.roles is not None and guild.roles != roles:
                    self._invalidate(t, "policy", "tuples_changed")
                    guild.roles = roles
                    return
                guild.roles = roles
                self._failure_cause = "sampling"
                await self._check(barrier)
                sampled_at = self._positive_time()
                basis = await sample(
                    session, owner_key=self.config.owner_key, checkpoint=checkpoint
                )
                self._check_store(basis if isinstance(basis, EvidenceRefusal) else None)
                assert isinstance(basis, CertificationSample)
                await self._check(barrier)
            await self._check(barrier)
            now = self._positive_time()
            if not 0 <= now - sampled_at < SIGNED_SCAN_S:
                raise _Refused("ticket", "expired")
            offered = Offered(
                ReadyAllocation(
                    t,
                    basis.certification,
                    basis.scan_started_at,
                    barrier.epoch,
                    barrier.socket_epoch,
                    barrier.owner_key,
                    barrier.bot_user_id,
                ),
                sampled_at,
            )
            while not self.inbox.put_ready(G, offered):
                await asyncio.sleep(worker.SIGNED_IDLE_S)
                await self._check(barrier)
            guild.offered = offered
            guild.allocate_due = 0.0
            guild.refresh_due = sampled_at + SIGNED_REFRESH_S
            guild.last_refusal = None
        except _Refused as refusal:
            if refusal.reason in ("ineligible", "policy"):
                guild.roles = None
                self._invalidate(t, refusal.reason, refusal.cause)
                self._defer(guild, SIGNED_REFRESH_S)
            elif refusal.reason == "owner":
                self._invalidate(t, refusal.reason, refusal.cause)
                self._defer(guild, SIGNED_RETRY_S)
            elif refusal.reason in ("clock", "ticket", "not_current"):
                self._defer(guild, SIGNED_RETRY_S)
            self._refusal(guild, self._phase, refusal.reason, refusal.cause)
        except Exception as error:
            reason, cause = self._failed_database(guild, error)
            if cause == "eligibility":
                guild.roles = None
                self._invalidate(t, reason, cause)
            self._defer(guild, SIGNED_RETRY_S)

    async def _compare(self, publication: Publication, barrier: Barrier, claim: Claim) -> Compared:
        guild = self._guilds[barrier.t]
        allocation = claim.ticket.allocation
        self._phase = "validate"
        parsed, rooms = publication.parsed, publication.rooms
        assert parsed is not None and rooms is not None and barrier.publication is not None
        try:
            validated = validate_rest_payloads(
                parsed.guild_id,
                guild=parsed.guild,
                channels=parsed.channels,
                threads=parsed.threads,
                member_pages=parsed.member_pages,
                bot_user_id=allocation.bot_user_id,
                now=parsed.now,
            )
        except Exception as error:
            raise _Refused("validation", "invalid_payload") from error
        if isinstance(validated, ValidationError):
            code = validated.reason
            raise _Refused("validation", code if code in _VALIDATION_CAUSES else "invalid_payload")
        if validated.bot_user_id != allocation.bot_user_id:
            raise _Refused("validation", "invalid_payload")
        facts, bot = validated.scan_facts, validated.bot_user_id
        try:
            raw = raw_facts_of(parsed.snapshot)
            expected = sha256(
                signed_contents(raw, rooms, bot_user_id=bot, scan_facts=facts)
            ).digest()
        except ValueError as error:
            raise _Refused("contents", "encoding") from error
        try:
            projection = projection_of(raw, bot_user_id=bot, scan_facts=facts)
        except ValueError as error:
            raise _Refused("contents", "projection") from error
        members = tuple(
            replace(member, role_ids=_member_roles(member, raw.guild_id)) for member in raw.members
        )
        del publication, parsed, rooms, raw
        self._phase = "compare"
        self._failure_cause = "comparison"
        await self._check(barrier, claim=claim)
        async with self._session(comparison=True) as session:
            await self._check(barrier)
            stored = await raw_facts_in(session, guild.t)
            await self._check(barrier)
            rows = await list_channel_facts(session, tenant_id=guild.t)
            await self._check(barrier)
            matches = await mirror_matches(session, guild.t, members)
            await self._check(barrier)
            checked_at = await database_clock(session)
            self._observe_primary(checked_at)
            await self._check(barrier)
            if stored is None:
                raise _Refused("generation", "missing")
            if (
                stored.generation != barrier.publication.generation
                or stored.state_generation != stored.generation
            ):
                raise _Refused("generation", "different")
            if not stored.complete:
                raise _Refused("generation", "incomplete")
            if not stored.usable(checked_at):
                raise _Refused("generation", "expired")
            if not matches:
                raise _Refused("mirror")
            try:
                actual = sha256(
                    signed_contents(stored.facts, rows, bot_user_id=bot, scan_facts=facts)
                ).digest()
            except ValueError as error:
                raise _Refused("contents", "encoding") from error
            if expected != actual:
                raise _Refused("contents", "digest_mismatch")
            await self._check(barrier)
        await self._check(barrier)
        return Compared(claim, barrier.publication, expected, projection, barrier)

    @staticmethod
    def _check_store(refusal: EvidenceRefusal | None) -> None:
        if refusal is EvidenceRefusal.OWNER:
            raise _Refused("owner", "store_owner")
        if refusal is EvidenceRefusal.NOT_CURRENT:
            raise _Refused("not_current")

    async def _grant(self, compared: Compared) -> None:
        await self._confirm(
            compared.barrier, compared.claim, compared.projection, compared=compared
        )

    async def _renew(self, G: int, t: UUID, proof: Proof) -> None:
        await self._confirm(
            self._capture(self._guilds[t], publication=True),
            proof.claim,
            proof.projection,
            previous=proof,
        )

    async def _confirm(
        self,
        barrier: Barrier,
        claim: Claim,
        projection: CertifiedProjection,
        *,
        compared: Compared | None = None,
        previous: Proof | None = None,
    ) -> None:
        guild = self._guilds[barrier.t]
        key = barrier.publication
        assert key is not None
        allocation = claim.ticket.allocation
        self._phase = "grant" if compared is not None else "renew"
        self._failure_cause = "eligibility"

        async def check(*, report_after: int | None = None) -> None:
            await self._check(barrier, report_after=report_after, claim=claim, proof=previous)

        async def checkpoint(
            stage: Literal["sample_clock", "owner", "write"], _: datetime | None
        ) -> None:
            await check()
            if stage == "write":
                guild.submitted = allocation.k

        try:
            async with self._session() as session:
                await check()
                requested_at = self._positive_time()
                frozen = await database_clock(session)
                self._observe_primary(frozen)
                await check(report_after=self._request_report())
                if await self._eligible(session, guild.t, guild.G) != key.roles:
                    raise _Refused("policy", "tuples_changed")
                self._failure_cause = "positive"
                await check()
                if compared is not None:
                    result = await grant(
                        session,
                        tenant_id=guild.t,
                        sample=CertificationSample(allocation.k, allocation.S),
                        generation=key.generation,
                        owner_key=barrier.owner_key,
                        bot_user_id=barrier.bot_user_id,
                        contents_sha256=compared.digest,
                        scan_facts=projection.scan_facts,
                        confirmed_at=frozen,
                        checkpoint=checkpoint,
                    )
                else:
                    result = await renew(
                        session,
                        tenant_id=guild.t,
                        certification=allocation.k,
                        generation=key.generation,
                        owner_key=barrier.owner_key,
                        confirmed_at=frozen,
                        checkpoint=checkpoint,
                    )
                self._check_store(result)
                await check()
            await check()
            if guild.withdraw_through is not None and guild.withdraw_through > allocation.k:
                raise _Crossed("publication")
            guild.proof = Proof(claim, key, frozen, projection)
            self._projections[guild.G] = projection
            guild.submitted = None
            self._clear_withdrawal(guild, allocation.k)
            guild.renew_due = requested_at + SIGNED_REFRESH_S
            guild.last_refusal = None
            if compared is not None:
                with suppress(Exception):
                    _log.info(
                        "discord.signed.granted",
                        guild_id=str(guild.G),
                        generation=key.generation,
                    )
        except _Refused as refusal:
            if refusal.reason in ("ineligible", "policy"):
                guild.roles = None
                self._invalidate(guild.t, refusal.reason, refusal.cause)
                if (refusal.reason, refusal.cause) != ("policy", "tuples_changed"):
                    self._defer(guild, SIGNED_REFRESH_S)
            elif refusal.reason == "owner" or previous is not None or guild.submitted is not None:
                self._invalidate(guild.t, refusal.reason, refusal.cause)
            if refusal.reason in ("owner", "clock"):
                self._defer(guild, SIGNED_RETRY_S)
            self._refusal(guild, self._phase, refusal.reason, refusal.cause)
        except Exception as error:
            reason, cause = self._failed_database(guild, error)
            if cause == "eligibility":
                guild.roles = None
            if cause == "eligibility" or previous is not None or guild.submitted is not None:
                self._invalidate(guild.t, reason, cause)
            if cause == "eligibility":
                self._defer(guild, SIGNED_RETRY_S)

    @staticmethod
    def _clear_withdrawal(guild: _Guild, cutoff: int) -> None:
        if guild.withdraw_through is not None and guild.withdraw_through <= cutoff:
            guild.withdraw_through = None
            guild.withdraw_due = _NEVER
            guild.last_withdrawal_error = None

    async def _withdraw(self, t: UUID, cutoff: int) -> None:
        guild = self._guilds[t]
        self._phase = "withdraw"
        self._failure_cause = "withdrawal"
        reason, cause = guild.withdrawal_reason
        details = {"cause": cause} if cause is not None else {}
        try:
            async with self._session() as session:
                result = await withdraw(session, tenant_id=t, certification=cutoff)
        except Exception as error:
            guild.withdraw_due = self._retry_at()
            err_type = type(error).__name__
            identity = reason, cause, err_type
            if guild.last_withdrawal_error != identity:
                guild.last_withdrawal_error = identity
                with suppress(Exception):
                    _log.warning(
                        "discord.signed.withdraw_failed",
                        guild_id=str(guild.G),
                        reason=reason,
                        err_type=err_type,
                        **details,
                    )
            return
        self._clear_withdrawal(guild, cutoff)
        with suppress(Exception):
            _log.info(
                "discord.signed.withdrawn",
                guild_id=str(guild.G),
                reason=reason,
                outcome="written" if result is None else "not_current",
                **details,
            )

    async def _qualify(self, guild: _Guild) -> None:
        candidate, guild.candidate = guild.candidate, None
        assert candidate is not None
        publication, claim = candidate
        del candidate
        barrier = self._capture(guild, publication=True)
        try:
            if not self._claim_current(guild, claim):
                raise _Refused("ticket", "expired")
            comparing = self._compare(publication, barrier, claim)
            del publication
            compared = await comparing
        except _Refused as refusal:
            self._refusal(guild, self._phase, refusal.reason, refusal.cause)
            return
        except Exception as error:
            self._failed_database(guild, error)
            return
        finally:
            self.inbox.release_scan(claim.ticket)
        await self._grant(compared)

    def _rest(self, next_at: float = _NEVER) -> float:
        now = self._now()
        at = now if now is not None else (self._last_elapsed or 0.0)
        withdrawal = min(
            (guild.withdraw_due for guild in self._guilds.values()),
            default=_NEVER,
        )
        if withdrawal <= at:
            return 0.0
        delay = min(worker.SIGNED_IDLE_S, withdrawal - at)
        if next_at < _NEVER:
            return min(delay, max(0.0, next_at - at))
        return delay

    async def _maintain(self) -> float:
        self._phase = "service"
        self._deadline = _NEVER
        self._observe_loss()
        now = self._now()
        healthy = now is not None and self._service_healthy(now)
        at = now if now is not None else (self._last_elapsed or 0.0)

        if self._stopping():
            return worker.SIGNED_IDLE_S

        pending = min(
            (
                guild
                for guild in self._guilds.values()
                if guild.withdraw_through is not None and guild.withdraw_due <= at
            ),
            key=lambda guild: guild.withdraw_due,
            default=None,
        )
        # New losses always go first. Before repeating a round of overdue
        # retries, give one other runnable duty a turn.
        next_at = _NEVER
        if pending is None or (pending.withdraw_due != 0.0 and pending.t in self._retried):
            self._retried.clear()
            if not self._lost and now is not None and healthy:
                next_at = await self._positive_turn(now)
                if next_at is None:
                    return self._rest()
        if pending is None:
            return self._rest(next_at)

        cutoff = pending.withdraw_through
        assert cutoff is not None
        if pending.withdraw_due != 0.0:
            self._retried.add(pending.t)
        await self._withdraw(pending.t, cutoff)
        return 0.0

    async def _positive_turn(self, now: float) -> float | None:
        """Return the next deadline if idle, or None after doing work."""
        if self._service_gap is not None:
            if self._service_request is None and self._owner_key is not None:
                with suppress(_Refused):
                    self._service_request = self._request_report()
            return _NEVER

        state = self._gateway
        head = self.inbox.head()
        if (
            state is None
            or self._report is None
            or self._owner_key != self.config.owner_key
            or self.processed != head.issued
            or state.socket_epoch != head.socket_epoch
        ):
            return _NEVER

        runnable = [
            guild for guild in self._guilds.values() if _gateway_cause(state, guild.G) is None
        ]
        next_at = _NEVER
        ready: dict[tuple[UUID, str], None] = {}

        for guild in runnable:
            if guild.proof is not None and guild.quiet:
                if guild.renew_due <= now:
                    ready[guild.t, "renew"] = None
                next_at = min(next_at, guild.renew_due)

        for guild in runnable:
            if guild.offered is None and not self._blocked(guild):
                if guild.allocate_due <= now:
                    ready[guild.t, "allocate"] = None
                next_at = min(next_at, guild.allocate_due)

        for guild in runnable:
            if guild.candidate is not None and guild.quiet:
                ready[guild.t, "qualify"] = None

        for guild in runnable:
            if guild.offered is not None and not self._blocked(guild):
                due = max(guild.allocate_due, guild.refresh_due)
                if due <= now:
                    ready[guild.t, "allocate"] = None
                next_at = min(next_at, due)

        # Keep only positions. Recheck all prerequisites on every turn.
        self._waiting = {key: None for key in self._waiting if key in ready}
        self._waiting.update(ready)
        if not self._waiting:
            return next_at

        t, duty = next(iter(self._waiting))
        del self._waiting[t, duty]
        guild = self._guilds[t]
        if duty == "renew":
            assert guild.proof is not None
            await self._renew(guild.G, t, guild.proof)
        elif duty == "qualify":
            await self._qualify(guild)
        else:
            await self._allocate(guild.G, t)
        return None
