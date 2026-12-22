"""Produce signed evidence observations on the gateway loop."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import structlog

from ._guild_identity import tenant_of
from .signed_events import (
    DiscardSignedSink,
    GatewayState,
    ScanTicket,
    SignedObservationHandle,
    WriterState,
    guard_observation,
)
from .signed_proof import run_proof
from .signed_worker import (
    SIGNED_MAX_GAP_S,
    SIGNED_WATCHDOG_S,
    Head,
    MirrorFinished,
    Publication,
    Report,
    SignedInbox,
    SignedWorker,
    elapsed,
)

if TYPE_CHECKING:
    from uuid import UUID

    from daimon.core.discord_rest import GuildSnapshot, ParsedScan
    from daimon.core.stores.audience_facts import StoredRoom

    from .signed_worker import Roles, Seconds, WorkerConfig

_log = structlog.get_logger(__name__)
_QUIET = WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0)


class _Unbound:
    pass


_UNBOUND = _Unbound()


@dataclass
class _Read:
    ticket: ScanTicket
    called: bool = False
    parsed: ParsedScan | None = None


def _interval_changed(old: GatewayState | None, current: GatewayState, guild: int) -> bool:
    if old is None:
        return True
    return (
        old.socket_epoch != current.socket_epoch
        or old.bot_user_id != current.bot_user_id
        or old.connected != current.connected
        or old.leased != current.leased
        or old.hook_current != current.hook_current
        or old.members_intent != current.members_intent
        or (guild in old.allowed_available) != (guild in current.allowed_available)
    )


class SignedGateway(SignedObservationHandle):
    def __init__(self, config: WorkerConfig, *, clock: Seconds = elapsed) -> None:
        super().__init__()
        self._config = config
        self._clock = clock
        self._verified_owner_key: int | None = None
        self._sample_state: Callable[[], GatewayState] | _Unbound | None = _UNBOUND
        self._loop: asyncio.AbstractEventLoop | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._inbox: SignedInbox | None = None
        self._worker: SignedWorker | None = None
        self._gateway_seen = False
        self._reads: dict[int, _Read] = {}

    def _head(self) -> Head:
        return Head(
            self.issued,
            self.lost_through,
            self.stopped,
            self.gateway_at if self._gateway_seen else None,
            self.socket_epoch,
        )

    def _bind(
        self, loop: asyncio.AbstractEventLoop, *, state: Callable[[], GatewayState]
    ) -> SignedInbox:
        entry_lost = self.lost_through
        if (
            self.stopped
            or self._sample_state is not _UNBOUND
            or self._inbox is not None
            or self._worker is not None
            or entry_lost != 0
        ):
            raise RuntimeError("The observer cannot be bound")

        self._sample_state = state
        issued = self.issued
        try:
            initial = state()
            now = self._clock()
            if not math.isfinite(now):
                raise ValueError("Invalid initial elapsed clock")
            if self._sample_state is not state or self.stopped:
                raise RuntimeError("Binding interrupted during sampling")
            self.gateway_state = initial
            for guild in initial.allowed_available:
                self.writers.setdefault(tenant_of(guild), _QUIET)
            if (
                self.lost_through != entry_lost
                or self._sample_state is not state
                or self.stopped
                or self._inbox is not None
            ):
                raise RuntimeError("Binding interrupted before inbox construction")

            base_issued = self.issued
            inbox = SignedInbox(
                head=self._head,
                base_issued=base_issued,
                gateway_loop=loop,
                service=self._emit_report,
                clock=self._clock,
            )
            if self._sample_state is not state or self.stopped or self.lost_through != entry_lost:
                inbox.stop()
                raise RuntimeError("Binding interrupted during inbox construction")
            self._loop = loop
            self._inbox = inbox
            self.sink = inbox
            issued = self.issued
            self._first_report(initial, now)
            if (
                self.issued != base_issued + 1
                or self.lost_through > base_issued
                or self._sample_state is not state
                or not self._gateway_seen
                or self._terminal()
                or inbox.lost
            ):
                raise RuntimeError("Initial report was not accepted")
            return inbox
        except (Exception, asyncio.CancelledError):
            if self.lost_through == entry_lost and not self._retired() and not self.stopped:
                if self.issued == issued:
                    self._record_loss()
                else:
                    self.lost_through = self.issued
            self._close_unused()
            raise

    def _first_report(self, initial: GatewayState, now: float) -> None:
        self.gateway_at = now
        self._gateway_seen = True
        self._offer(
            "report", None, None, Report(initial, self.writers, now, 0, self._verified_owner_key)
        )

    def start(self, *, state: Callable[[], GatewayState]) -> None:
        if (
            self.stopped
            or self._sample_state is not _UNBOUND
            or self._inbox is not None
            or self._worker is not None
        ):
            return
        try:
            inbox = self._bind(asyncio.get_running_loop(), state=state)
            if not self._launchable(state, inbox):
                self._close_unused()
                return
            self._arm_timer()
            if not self._launchable(state, inbox):
                self._close_unused()
                return
            worker = SignedWorker(self._config, inbox, runner=run_proof)
            self._worker = worker
            if not self._launchable(state, inbox):
                self._close_unused()
                return
            worker.start()
            if not worker.started:
                self._close_unused()
                self._start_failed("RuntimeError")
                return
            if worker.failed or worker.exited or inbox.stopped:
                self._end_scheduling()
                self._release_reads()
            else:
                self._eligible_for_service()
        except (Exception, asyncio.CancelledError) as error:
            worker = self._worker
            if worker is not None and worker.started:
                self._retire()
                if worker.failed or worker.exited:
                    return
            elif self._sample_state is not _UNBOUND:
                self._close_unused()
            else:
                return
            self._start_failed(type(error).__name__)

    def _launchable(self, state: Callable[[], GatewayState], inbox: SignedInbox) -> bool:
        return self._sample_state is state and self._inbox is inbox and self._eligible_for_service()

    def _start_failed(self, error_type: str) -> None:
        guard_observation(
            self,
            lambda: _log.error("discord.signed.worker_failed", phase="start", err_type=error_type),
        )

    def _close_unused(self) -> None:
        self._sample_state = None
        try:
            guard_observation(self, self._retire)
            guard_observation(self, self._end_scheduling)
            if self._inbox is not None:
                guard_observation(self, self._inbox.stop)
        finally:
            self.sink = DiscardSignedSink()

    def _retired(self) -> bool:
        return self._sample_state is None

    def _terminal(self) -> bool:
        inbox = self._inbox
        return self.stopped or (
            inbox is not None and (inbox.stopped or inbox.failed or inbox.exited)
        )

    def _eligible_for_service(self) -> bool:
        inbox = self._inbox
        if inbox is None:
            return False
        if self._terminal() or self.lost_through > inbox.base_issued or inbox.lost:
            self._end_scheduling()
            self._release_reads()
            return False
        return self._loop is not None

    def _end_scheduling(self) -> None:
        self._loop = None
        self._cancel_timer()

    def _cancel_timer(self) -> None:
        timer, self._timer = self._timer, None
        if timer is not None:
            timer.cancel()

    def _arm_timer(self) -> None:
        if self._eligible_for_service() and self._timer is None:
            loop = self._loop
            assert loop is not None
            self._timer = loop.call_later(SIGNED_WATCHDOG_S, self._tick)

    def _tick(self) -> None:
        firing, self._timer = self._timer, None
        if not self._eligible_for_service():
            return
        self._emit_report()
        if not self._eligible_for_service():
            return
        try:
            self._arm_timer()
        except (Exception, asyncio.CancelledError):
            inbox = self._inbox
            assert inbox is not None
            inbox.require_fresh_report()
            guard_observation(self, lambda: self._offer("invalidate", None, None, "wake_failed"))
            self._eligible_for_service()
            if firing is None or firing.cancelled():
                raise

    def _emit_report(self) -> None:
        inbox = self._inbox
        if inbox is not None and self._eligible_for_service():
            request = inbox.requested_report
            guard_observation(self, lambda: self._report(request))
            self._eligible_for_service()

    def _report(self, request: int) -> None:
        inbox = self._inbox
        if inbox is None or not self._eligible_for_service():
            return
        try:
            now = self._clock()
        except (Exception, asyncio.CancelledError):
            self._invalid_clock()
            return
        if not self._eligible_for_service():
            return
        if not math.isfinite(now) or (self._gateway_seen and now < self.gateway_at):
            self._invalid_clock()
            return
        if self._gateway_seen and now - self.gateway_at >= SIGNED_MAX_GAP_S:
            inbox.require_fresh_report()
            self._offer("invalidate", None, None, "gateway_age")
            if not self._eligible_for_service():
                return

        supplier = self._sample_state
        state = supplier() if callable(supplier) else self.gateway_state
        if not self._eligible_for_service():
            return
        if self._sample_state is not supplier:
            if not self._retired():
                return
            state = self.gateway_state
        if state is None:
            return
        if state != self.gateway_state:
            self._set_gateway(state)
        if not self._eligible_for_service() or self.gateway_state is None:
            return
        self._gateway_seen = True
        self.gateway_at = now
        self._offer(
            "report",
            None,
            None,
            Report(self.gateway_state, self.writers, now, request, self._verified_owner_key),
        )

    def _invalid_clock(self) -> None:
        inbox = self._inbox
        if inbox is not None and self._eligible_for_service():
            inbox.require_fresh_report()
            self._offer("invalidate", None, None, "elapsed_invalid")

    def _set_gateway(self, state: GatewayState) -> None:
        inbox = self._inbox
        if (
            self._retired()
            or self._terminal()
            or self.lost_through
            or (inbox is not None and inbox.lost)
        ):
            state = replace(state, connected=False, hook_current=False)
        self.gateway_state = state
        for guild in state.allowed_available:
            self.writers.setdefault(tenant_of(guild), _QUIET)
        if self._inbox is None or self.stopped or self._eligible_for_service():
            self._offer("gateway_changed", None, None, state)

    def gateway_changed(self, state: GatewayState) -> None:
        guard_observation(self, lambda: self._set_gateway(state))
        self._emit_report()

    def _socket_changed(self) -> None:
        if self.gateway_state is None:
            return
        state = replace(
            self.gateway_state, connected=False, hook_current=False, socket_epoch=self.socket_epoch
        )
        if self._inbox is None:
            self.gateway_state = state
        else:
            self.gateway_changed(state)

    def _retire(self) -> None:
        retired = self._retired()
        self._sample_state = None
        state = self.gateway_state
        if state is not None:
            self.gateway_state = replace(state, connected=False, hook_current=False)
        self._release_reads()
        inbox = self._inbox
        if not retired and inbox is not None and self._eligible_for_service():
            inbox.require_fresh_report()
            if self.gateway_state is not None:
                self.gateway_changed(self.gateway_state)

    def ownership_probe_failed(self) -> None:
        self._verified_owner_key = None
        guard_observation(self, super().ownership_probe_failed)
        if self._inbox is not None and self._eligible_for_service():
            self._inbox.require_fresh_report()
        self._emit_report()

    def ownership_discarding(self) -> None:
        self._verified_owner_key = None
        guard_observation(self, super().ownership_discarding)
        self._emit_report()

    def ownership_restored(self) -> None:
        self._verified_owner_key = self._config.owner_key
        guard_observation(self, super().ownership_restored)
        self._emit_report()

    def invalidate(self, t: UUID, reason: str) -> None:
        self._offer("invalidate", None, t, reason)

    def writers_changed(self, t: UUID, state: WriterState) -> None:
        if (
            min(
                state.mirror_active, state.raw_active, state.retirement_active, state.closure_active
            )
            < 0
        ):
            raise ValueError("Invalid active writer count")
        self.writers[t] = state
        self._offer("writers_changed", None, t, state)

    def mirror_started(self, t: UUID) -> None:
        old = self.writers.get(t, _QUIET)
        state = replace(
            old, mirror_version=old.mirror_version + 1, mirror_active=old.mirror_active + 1
        )
        self.writers[t] = state
        self._offer("mirror_started", None, t, state)

    def mirror_finished(self, t: UUID, *, ok: bool, is_reload: bool) -> None:
        old = self.writers.get(t, _QUIET)
        if old.mirror_active <= 0:
            raise ValueError("Invalid active mirror writer count")
        state = replace(
            old, mirror_version=old.mirror_version + 1, mirror_active=old.mirror_active - 1
        )
        self.writers[t] = state
        self._offer("mirror_finished", None, t, MirrorFinished(state, ok, is_reload))
        if not ok:
            self.invalidate(t, "mirror_failed")

    def take_ready_allocation(self, G: int, t: UUID) -> ScanTicket | None:
        try:
            return guard_observation(self, lambda: self._take(G, t))
        finally:
            self._eligible_for_service()

    def _positive(self, inbox: SignedInbox) -> bool:
        return self._inbox is inbox and self._eligible_for_service() and not self._retired()

    def _take(self, guild: int, tenant: UUID) -> ScanTicket | None:
        inbox = self._inbox
        if inbox is None or not self._positive(inbox):
            return None
        supplier = self._sample_state
        if not callable(supplier):
            return None

        old = self.gateway_state
        current = supplier()
        if self._sample_state is not supplier or not self._positive(inbox):
            return None
        if old != current:
            self.gateway_changed(current)
            if _interval_changed(old, current, guild):
                return None

        state = self.gateway_state
        if (
            not self._positive(inbox)
            or self._sample_state is not supplier
            or state is None
            or _interval_changed(current, state, guild)
            or not state.connected
            or not state.leased
            or not state.members_intent
            or guild not in state.allowed_available
            or state.bot_user_id is None
            or not state.hook_current
            or state.socket_epoch != self.socket_epoch
            or tenant != tenant_of(guild)
            or self._verified_owner_key != self._config.owner_key
        ):
            return None
        try:
            now = self._clock()
        except (Exception, asyncio.CancelledError):
            self._invalid_clock()
            return None
        if not math.isfinite(now) or (self._gateway_seen and now < self.gateway_at):
            self._invalid_clock()
            return None
        final = self.gateway_state
        if (
            not self._positive(inbox)
            or final is None
            or _interval_changed(state, final, guild)
            or self._verified_owner_key != self._config.owner_key
        ):
            return None
        claim = inbox.take(guild, tenant, self.issued + 1, now)
        if claim is None:
            return None
        ticket = claim.ticket
        if not self._handoff("take", guild, tenant, claim) or not self._positive(inbox):
            return None
        allocation = ticket.allocation
        if (
            allocation.owner_key != self._verified_owner_key
            or allocation.bot_user_id != state.bot_user_id
        ):
            return None
        self._reads[ticket.n] = _Read(ticket)
        return ticket

    def _handoff(self, kind: str, guild: int, tenant: UUID, payload: object) -> bool:
        inbox = self._inbox
        self._offer(kind, guild, tenant, payload)
        return inbox is not None and self.lost_through <= inbox.base_issued

    def parsed(self, ticket: ScanTicket, parsed_scan: ParsedScan) -> None:
        def retain() -> None:
            inbox = self._inbox
            read = self._reads.get(ticket.n)
            if (
                inbox is None
                or read is None
                or read.ticket is not ticket
                or not self._positive(inbox)
            ):
                return
            if read.called:
                read.parsed = None
                inbox.release_scan(ticket)
                return
            read.called = True
            if (
                parsed_scan.guild_id != str(ticket.guild_id)
                or parsed_scan.snapshot.guild_id != parsed_scan.guild_id
                or tenant_of(ticket.guild_id) != ticket.tenant_id
                or not inbox.reserve_scan(ticket)
            ):
                return
            try:
                if (
                    self._positive(inbox)
                    and self._reads.get(ticket.n) is read
                    and self._handoff("parsed", ticket.guild_id, ticket.tenant_id, ticket)
                    and self._positive(inbox)
                    and self._reads.get(ticket.n) is read
                ):
                    read.parsed = parsed_scan
            finally:
                if read.parsed is None:
                    inbox.release_scan(ticket)

        guard_observation(self, retain)
        self._eligible_for_service()

    def abandon(self, ticket: ScanTicket) -> None:
        read = self._reads.get(ticket.n)
        if read is None or read.ticket is not ticket:
            return
        del self._reads[ticket.n]
        inbox = self._inbox
        assert inbox is not None
        inbox.release_scan(ticket)
        guard_observation(
            self, lambda: self._offer("abandon", ticket.guild_id, ticket.tenant_id, ticket)
        )

    def published(
        self,
        t: UUID,
        ticket_or_none: ScanTicket | None,
        generation: int,
        raw: bool,
        roles: Roles,
        rooms: Mapping[str, StoredRoom],
        snapshot: GuildSnapshot,
    ) -> None:
        def transfer() -> None:
            inbox = self._inbox
            ticket = ticket_or_none
            try:
                guild = int(snapshot.guild_id)
                if generation <= 0 or tenant_of(guild) != t:
                    raise ValueError("Invalid publication identity")
            except (Exception, asyncio.CancelledError):
                if ticket is not None:
                    self.abandon(ticket)
                raise
            if inbox is None or self.stopped:
                self._offer("published", guild, t, None)
                return
            if not self._eligible_for_service():
                if ticket is not None:
                    self.abandon(ticket)
                return
            read = self._reads.get(ticket.n) if ticket is not None else None
            parsed = read.parsed if read is not None and read.ticket is ticket else None
            if (
                ticket is None
                or ticket.guild_id != guild
                or ticket.tenant_id != t
                or parsed is None
                or parsed.snapshot is not snapshot
                or not raw
                or not self._positive(inbox)
            ):
                if ticket is not None:
                    self.abandon(ticket)
                if self._eligible_for_service():
                    self._handoff(
                        "published", guild, t, Publication(generation, raw, roles, None, None, None)
                    )
                return

            # Until handoff, the live reservation belongs to this exact parsed record.
            del self._reads[ticket.n]
            accepted = False
            try:
                accepted = self._handoff(
                    "published",
                    guild,
                    t,
                    Publication(generation, raw, roles, ticket, parsed, rooms),
                )
            finally:
                if not accepted:
                    inbox.release_scan(ticket)

        guard_observation(self, transfer)
        self._eligible_for_service()

    def _release_reads(self) -> None:
        inbox = self._inbox
        if inbox is not None:
            for read in self._reads.values():
                inbox.release_scan(read.ticket)
        self._reads.clear()

    def stop(self) -> None:
        if self.stopped:
            return
        self._sample_state = None
        if self.gateway_state is not None:
            self.gateway_state = replace(self.gateway_state, connected=False, hook_current=False)
        try:
            guard_observation(self, super().stop)
            guard_observation(self, self._end_scheduling)
            inbox = self._inbox
            if inbox is not None:
                guard_observation(self, inbox.stop)
            guard_observation(self, self._release_reads)
            worker = self._worker
            if worker is not None:
                guard_observation(self, worker.stop)
        finally:
            self.sink = DiscardSignedSink()
