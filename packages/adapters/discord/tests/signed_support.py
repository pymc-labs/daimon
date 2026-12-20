"""Offline gateway producer and worker probes."""

from __future__ import annotations

import asyncio
import math
import threading
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING
from uuid import UUID

import discord
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.member_sync import tenant_of
from daimon.adapters.discord.signed_events import (
    EventEffect,
    GatewayState,
    ScanTicket,
    SignedNotice,
    SignedObservationHandle,
    WriterState,
    classify_frame,
    guard_observation,
    install_signed_observer,
    signed_hook_current,
)
from daimon.core.stores import discord_signed_evidence as evidence_store
from daimon.testing.db import build_test_engine, require_owned_sessionmaker
from discord.gateway import DiscordWebSocket
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine

if TYPE_CHECKING:
    from daimon.adapters.discord.audience_rest import GuildSnapshot, ParsedScan
    from daimon.core.stores.audience_facts import StoredRoom

GUILD = 1
OWNER = 7
BOT = "9"
FRAME = '{"op":0,"t":"GUILD_MEMBER_UPDATE","s":2,"d":{"guild_id":"1","user":{"id":"2"}}}'
QUIET = WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0)


HANG_S = 30
SCRIPT_HANG_S = 90


async def private_gateway_key(engine, schema, monkeypatch):
    require_owned_sessionmaker(engine)
    async with engine.connect() as conn:
        oid = await conn.scalar(
            text("SELECT CAST(oid AS bigint) FROM pg_namespace WHERE nspname = :schema"),
            {"schema": schema},
        )
    assert oid is not None
    key = (1 << 62) | oid
    monkeypatch.setattr(evidence_store, "DISCORD_GATEWAY_LOCK_KEY", key)
    return key


class WorkerSteps:
    """Acknowledge work started after a numbered gateway wake."""

    def __init__(self, monkeypatch, handle, proof, signal):
        self.gateway = asyncio.get_running_loop()
        self.handle = handle
        self.signal = signal
        self.loop = None
        self.driver = None

        # Gateway-loop state.
        self.sent = 0
        self.last = (-1, -1, False, None)
        self.rested = asyncio.Event()

        # Worker-loop state.
        self.work = asyncio.Event()
        self.pending = 0
        self.active = 0
        self.qualified = False

        offer = handle._offer
        watchdog = proof.SignedProof._watchdog
        maintain = proof.SignedProof._maintain
        qualify = proof.SignedProof._qualify

        def notify(*args, **kwargs):
            try:
                return offer(*args, **kwargs)
            finally:
                self.wake()

        def service(driver):
            self.driver = driver
            self.loop = asyncio.get_running_loop()
            watchdog(driver)
            if driver._watchdog_handle is not None:
                driver._watchdog_handle.cancel()

        async def observed_qualify(driver, guild):
            self.qualified = True
            return await qualify(driver, guild)

        async def observed_maintain(driver):
            self.qualified = False
            delay = await maintain(driver)
            if (
                delay > 0
                and driver._phase == "service"
                and not self.qualified
                and driver._held_notice is None
                and not driver._stopping()
                and (driver._lost or driver.processed == driver.inbox.head().issued)
            ):
                if not self.work.is_set():
                    self.gateway.call_soon_threadsafe(
                        self.publish,
                        self.active,
                        driver.processed,
                        driver._lost,
                        driver._service_gap,
                    )

                await self.work.wait()
                self.work.clear()
                self.active = self.pending

            return delay

        monkeypatch.setattr(handle, "_offer", notify)
        monkeypatch.setattr(proof.SignedProof, "_watchdog", service)
        monkeypatch.setattr(proof.SignedProof, "_qualify", observed_qualify)
        monkeypatch.setattr(proof.SignedProof, "_maintain", observed_maintain)
        monkeypatch.setattr(
            proof,
            "asyncio",
            SimpleNamespace(
                **(
                    vars(asyncio)
                    | {
                        "sleep": lambda delay: asyncio.sleep(0),
                        "timeout": lambda delay: asyncio.timeout(2 * HANG_S),
                    }
                )
            ),
        )

    def wake(self):
        if self.loop is not None:
            self.sent += 1
            with suppress(RuntimeError):
                self.loop.call_soon_threadsafe(self.deliver, self.sent)

    def deliver(self, number):
        if number > self.pending:
            self.pending = number
            self.work.set()

    def publish(self, number, processed, lost, gap):
        self.last = number, processed, lost, gap
        self.signal.set()
        self.rested.set()

    async def tick(self):
        async def service():
            self.driver._watchdog()
            return self.driver.inbox.worker_at

        assert self.loop is not None
        future = asyncio.run_coroutine_threadsafe(service(), self.loop)
        async with asyncio.timeout(HANG_S):
            observed = await asyncio.wrap_future(future)
        assert observed == self.handle.clock.now, "worker serviced this clock step"

    async def idle(self):
        assert self.loop is not None
        self.wake()
        try:
            async with asyncio.timeout(HANG_S):
                while True:
                    self.rested.clear()
                    number, processed, lost, gap = self.last
                    if number == self.sent and (
                        lost or (processed >= self.handle.issued and gap is None)
                    ):
                        return
                    await self.rested.wait()
        except TimeoutError as error:
            driver = self.driver
            raise AssertionError(
                f"worker did not settle: phase={driver._phase}, "
                f"processed={driver.processed}, issued={self.handle.issued}, "
                f"lost={driver._lost}, gap={driver._service_gap}, "
                f"sent={self.sent}, last={self.last}"
            ) from error


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.on_read: Callable[[], None] | None = None

    def __call__(self) -> float:
        if self.on_read is not None:
            self.on_read()
        return self.now


@dataclass
class _Read:
    ticket: ScanTicket
    called: bool = False
    parsed: ParsedScan | None = None


class ActiveHandle(SignedObservationHandle):
    def __init__(
        self, owner_key: int, *, clock: worker.Seconds = worker.elapsed, guilds: Iterable[int] = ()
    ) -> None:
        super().__init__()
        self.owner_key = owner_key
        self.verified_owner_key: int | None = None
        self.gateway_seen = False
        self.clock = clock
        allowed = frozenset(guilds)
        self.writers.update({tenant_of(guild): QUIET for guild in allowed})
        self.gateway_state = GatewayState(allowed, False, None, False, False, False, 0)
        self.inbox: worker.SignedInbox | None = None
        self.bot: discord.Client | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._reads: dict[int, _Read] = {}

    def head(self) -> worker.Head:
        return worker.Head(
            self.issued,
            self.lost_through,
            self.stopped,
            self.gateway_at if self.gateway_seen else None,
            self.socket_epoch,
        )

    def bind(
        self, loop: asyncio.AbstractEventLoop, *, periodic: bool = False
    ) -> worker.SignedInbox:
        if self.stopped or self.inbox is not None:
            raise RuntimeError("The observer cannot be bound")
        inbox = worker.SignedInbox(
            head=self.head,
            base_issued=self.issued,
            gateway_loop=loop,
            service=self._emit_report,
            clock=self.clock,
        )
        self._loop = loop
        self.sink = self.inbox = inbox
        if periodic:
            self._tick()
        else:
            self._emit_report()
        return inbox

    def _tick(self) -> None:
        self._timer = None
        if not self.stopped:
            self._emit_report()
            if not self.stopped:
                assert self._loop is not None and self.inbox is not None
                try:
                    self._timer = self._loop.call_later(worker.SIGNED_WATCHDOG_S, self._tick)
                except BaseException:
                    self.inbox.require_fresh_report()
                    guard_observation(
                        self, lambda: self._offer("invalidate", None, None, "wake_failed")
                    )
                    raise

    def _emit_report(self) -> None:
        inbox = self.inbox
        if inbox is not None and not self.stopped:
            request = inbox.requested_report
            guard_observation(self, lambda: self._report(request))

    def _report(self, request: int) -> None:
        previous = self.gateway_at if self.gateway_seen else None
        try:
            now = self.clock()
        except Exception:
            self._invalid_clock()
            return
        if not math.isfinite(now) or (previous is not None and now < previous):
            self._invalid_clock()
            return
        if previous is not None and now - previous >= worker.SIGNED_MAX_GAP_S:
            self._offer("invalidate", None, None, "gateway_age")
        state = self.gateway_state
        assert state is not None
        if state.connected and not (self.bot is not None and signed_hook_current(self.bot, self)):
            self.gateway_seen = False
            return
        self.gateway_seen = True
        self.gateway_at = now
        state = replace(state, socket_epoch=self.socket_epoch, hook_current=state.connected)
        self._offer(
            "report",
            None,
            None,
            worker.Report(state, self.writers, now, request, self.verified_owner_key),
        )

    def _invalid_clock(self) -> None:
        assert self.inbox is not None
        self.inbox.require_fresh_report()
        self._offer("invalidate", None, None, "elapsed_invalid")

    def ownership_probe_failed(self) -> None:
        self.verified_owner_key = None
        guard_observation(self, super().ownership_probe_failed)
        self._emit_report()

    def ownership_discarding(self) -> None:
        self.verified_owner_key = None
        guard_observation(self, super().ownership_discarding)
        self._emit_report()

    def ownership_restored(self) -> None:
        self.verified_owner_key = self.owner_key
        guard_observation(self, super().ownership_restored)
        self._emit_report()

    def gateway_changed(self, state: GatewayState) -> None:
        def update() -> None:
            self.gateway_state = state
            for guild in state.allowed_available:
                self.writers.setdefault(tenant_of(guild), QUIET)
            self._offer("gateway_changed", None, None, state)

        guard_observation(self, update)
        self._emit_report()

    def invalidate(self, t: UUID, reason: str) -> None:
        guard_observation(self, lambda: self._offer("invalidate", None, t, reason))

    def writers_changed(self, t: UUID, state: WriterState) -> None:
        def update() -> None:
            self.writers[t] = state
            self._offer("writers_changed", None, t, state)

        guard_observation(self, update)

    def mirror_started(self, t: UUID) -> None:
        def start() -> None:
            old = self.writers.get(t, QUIET)
            state = replace(
                old, mirror_version=old.mirror_version + 1, mirror_active=old.mirror_active + 1
            )
            self.writers[t] = state
            self._offer("mirror_started", None, t, state)

        guard_observation(self, start)

    def mirror_finished(self, t: UUID, *, ok: bool, is_reload: bool) -> None:
        def finish() -> None:
            old = self.writers.get(t, QUIET)
            state = replace(
                old, mirror_version=old.mirror_version + 1, mirror_active=old.mirror_active - 1
            )
            self.writers[t] = state
            self._offer("mirror_finished", None, t, worker.MirrorFinished(state, ok, is_reload))
            if not ok:
                self.invalidate(t, "mirror_failed")

        guard_observation(self, finish)

    def take_ready_allocation(self, G: int, t: UUID) -> ScanTicket | None:
        return guard_observation(self, lambda: self._take(G, t))

    def _take(self, guild: int, tenant: UUID) -> ScanTicket | None:
        inbox, state = self.inbox, self.gateway_state
        if (
            inbox is None
            or state is None
            or not state.leased
            or not state.connected
            or not state.members_intent
            or guild not in state.allowed_available
            or self.verified_owner_key is None
            or state.bot_user_id is None
            or state.socket_epoch != self.socket_epoch
            or self.bot is None
            or not signed_hook_current(self.bot, self)
        ):
            return None
        claim = inbox.take(guild, tenant, self.issued + 1, self.clock())
        if claim is None:
            return None
        ticket = claim.ticket
        if (
            not self._handoff("take", guild, tenant, claim)
            or self.stopped
            or inbox.stopped
            or inbox.lost
            or inbox.failed
            or inbox.exited
        ):
            return None
        allocation = ticket.allocation
        if (
            allocation.owner_key != self.verified_owner_key
            or allocation.bot_user_id != state.bot_user_id
        ):
            return None
        self._reads[ticket.n] = _Read(ticket)
        return ticket

    def _handoff(self, kind: str, guild: int, tenant: UUID, payload: object) -> bool:
        inbox = self.inbox
        self._offer(kind, guild, tenant, payload)
        return inbox is not None and self.lost_through <= inbox.base_issued

    def on_parsed(self, ticket: ScanTicket) -> Callable[[ParsedScan], None]:
        return lambda parsed: self.parsed(ticket, parsed)

    def parsed(self, ticket: ScanTicket, parsed_scan: ParsedScan) -> None:
        def retain() -> None:
            inbox = self.inbox
            read = self._reads.get(ticket.n)
            if inbox is None or read is None or read.ticket is not ticket:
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
                if self._handoff("parsed", ticket.guild_id, ticket.tenant_id, ticket):
                    read.parsed = parsed_scan
            finally:
                if read.parsed is None:
                    inbox.release_scan(ticket)

        guard_observation(self, retain)

    def abandon(self, ticket: ScanTicket) -> None:
        def discard() -> None:
            read = self._reads.get(ticket.n)
            if read is not None and read.ticket is ticket:
                del self._reads[ticket.n]
                read.parsed = None
                assert self.inbox is not None
                self.inbox.release_scan(ticket)
            self._offer("abandon", ticket.guild_id, ticket.tenant_id, ticket)

        guard_observation(self, discard)

    def published(
        self,
        t: UUID,
        ticket_or_none: ScanTicket | None,
        generation: int,
        raw: bool,
        roles: worker.Roles,
        rooms: Mapping[str, StoredRoom],
        snapshot: GuildSnapshot,
    ) -> None:
        def transfer() -> None:
            ticket = ticket_or_none
            read = self._reads.get(ticket.n) if ticket is not None else None
            parsed = read.parsed if read is not None and read.ticket is ticket else None
            guild = int(snapshot.guild_id)
            if generation <= 0:
                if ticket is not None:
                    self.abandon(ticket)
                raise ValueError("Invalid publication generation")
            if (
                ticket is None
                or ticket.guild_id != guild
                or ticket.tenant_id != t
                or parsed is None
                or parsed.snapshot is not snapshot
                or not raw
            ):
                if ticket is not None:
                    self.abandon(ticket)
                self._handoff(
                    "published",
                    guild,
                    t,
                    worker.Publication(generation, raw, roles, None, None, None),
                )
                return
            del self._reads[ticket.n]
            accepted = False
            try:
                accepted = self._handoff(
                    "published",
                    guild,
                    t,
                    worker.Publication(generation, raw, roles, ticket, parsed, rooms),
                )
            finally:
                if not accepted:
                    assert self.inbox is not None
                    self.inbox.release_scan(ticket)

        guard_observation(self, transfer)

    def stop(self) -> None:
        guard_observation(self, super().stop)
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        if self.inbox is not None:
            self.inbox.stop()
            for read in self._reads.values():
                self.inbox.release_scan(read.ticket)
        self._reads.clear()


class _SocketTransport:
    closed = False

    async def close(self, *, code: int) -> None:
        self.closed = True


async def connect(
    handle: ActiveHandle, *, bot_user_id: str = BOT
) -> tuple[discord.Client, DiscordWebSocket, list[int]]:
    bot = discord.Client(intents=discord.Intents.all())
    await bot._async_setup_hook()
    ws = DiscordWebSocket(_SocketTransport(), loop=asyncio.get_running_loop())
    ws.shard_id = 0
    parsed: list[int] = []
    ws._discord_parsers = {
        "GUILD_MEMBER_UPDATE": lambda payload: parsed.append(int(payload["user"]["id"]))
    }
    bot.ws = ws
    install_signed_observer(bot, handle)
    handle.bot = bot
    assert handle.gateway_state is not None
    handle.gateway_state = replace(
        handle.gateway_state,
        connected=True,
        leased=True,
        members_intent=True,
        bot_user_id=bot_user_id,
        hook_current=True,
        socket_epoch=handle.socket_epoch,
    )
    return bot, ws, parsed


def drain(inbox: worker.SignedInbox) -> list[SignedNotice]:
    notices = []
    while (notice := inbox.pop()) is not None:
        notices.append(notice)
        inbox.released(notice)
    return notices


class ProbeDeath(BaseException):
    pass


class Probe:
    def __init__(self, *, pause: str | None = None, check_executor: bool = False) -> None:
        self.pause = pause
        self.check_executor = check_executor
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls: list[tuple[worker.WorkerConfig, worker.SignedInbox, worker.Sessions]] = []
        self.thread: int | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.backend_pid: int | None = None
        self.engine = None
        self.processed: int | None = None
        self._pending_take: SignedNotice | None = None
        self.report_request: int | None = None
        self.effects: tuple[EventEffect, ...] | None = None
        self.executor_rejected = False

    def pause_here(self) -> None:
        self.entered.set()
        self.release.wait()

    def drain(self, inbox: worker.SignedInbox) -> None:
        if self.processed is None:
            self.processed = inbox.base_issued
        while (notice := self._pending_take or inbox.pop()) is not None:
            self._pending_take = None
            try:
                if inbox.lost or inbox.stopped:
                    continue
                if notice.n != self.processed + 1:
                    inbox.lost = True
                    continue
                if notice.kind == "frame":
                    if self.pause in {"classify", "death"}:
                        self.pause_here()
                        if self.pause == "death":
                            raise ProbeDeath("secret-frame-payload")
                    assert isinstance(notice.payload, str)
                    self.effects = classify_frame(notice.payload, {})
                elif notice.kind == "take":
                    assert isinstance(notice.payload, worker.Claim)
                    accepted = inbox.accept_claim(notice.payload)
                    if accepted is None:
                        self._pending_take = notice
                        return
                    assert accepted, "the notice must carry the exact claim"
                self.processed = notice.n
                if notice.kind == "report":
                    assert isinstance(notice.payload, worker.Report)
                    self.report_request = notice.payload.request
                    inbox.report_applied(notice.n, notice.payload)
            finally:
                if self._pending_take is None:
                    inbox.released(notice)

    def prefix_complete(self, inbox: worker.SignedInbox) -> bool:
        return not inbox.lost and not inbox.stopped and self.processed == inbox.head().issued

    def report_received(self, inbox: worker.SignedInbox, request: int) -> bool:
        return (
            self.prefix_complete(inbox)
            and self.report_request is not None
            and self.report_request >= request
        )

    async def __call__(
        self, config: worker.WorkerConfig, inbox: worker.SignedInbox, sessions: worker.Sessions
    ) -> None:
        self.calls.append((config, inbox, sessions))
        self.thread = threading.get_ident()
        self.loop = asyncio.get_running_loop()
        self.engine = sessions.kw["bind"]
        require_owned_sessionmaker(sessions)
        inbox.worker_at = inbox.clock()
        self.drain(inbox)
        assert self.effects == (EventEffect(GUILD, "unknown"),), (
            "real classifier consumed the frame"
        )
        if self.check_executor:
            try:
                await self.loop.run_in_executor(None, int)
            except RuntimeError:
                self.executor_rejected = True
        async with sessions() as session:
            self.backend_pid = await session.scalar(text("select pg_backend_pid()"))


class ObservedWorker(worker.SignedWorker):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.done = threading.Event()

    def _entry(self) -> None:
        try:
            super()._entry()
        finally:
            self.done.set()


async def wait_thread(daemon: ObservedWorker) -> None:
    finished = await asyncio.to_thread(daemon.done.wait, HANG_S)
    assert finished and daemon.exited, (
        f"worker did not exit: started={daemon.started}, "
        f"failed={daemon.failed}, stopped={daemon.inbox.stopped}"
    )


class PrimaryClock:
    """A worker-only database clock in the test's own schema, moved by its control engine."""

    origin = datetime(2020, 1, 1, tzinfo=UTC)

    def __init__(self, schema: str, control: AsyncEngine) -> None:
        self.schema = schema
        self.control = control

    async def install(self) -> datetime:
        require_owned_sessionmaker(self.control)
        async with self.control.begin() as conn:
            # The schema outlives one case, so a later case reuses both objects.
            await conn.execute(
                text(f"""
                    CREATE SEQUENCE IF NOT EXISTS "{self.schema}".signed_test_clock
                    AS bigint MINVALUE 1 START WITH 1 CACHE 1
                """)
            )
            await conn.execute(
                text(f"""
                    CREATE OR REPLACE FUNCTION "{self.schema}".clock_timestamp()
                    RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
                        SELECT TIMESTAMPTZ '2020-01-01 00:00:00+00'
                             + last_value * INTERVAL '1 microsecond'
                        FROM "{self.schema}".signed_test_clock
                    $$
                """)
            )
            now = await conn.scalar(text("SELECT pg_catalog.clock_timestamp()"))
        start = now + timedelta(seconds=1)
        await self.set(start)
        return start

    async def set(self, stamp: datetime) -> None:
        elapsed = stamp - self.origin
        ticks = (elapsed.days * 86400 + elapsed.seconds) * 1000000 + elapsed.microseconds
        async with self.control.begin() as conn:
            await conn.execute(
                text(f"""SELECT setval('"{self.schema}".signed_test_clock', :ticks)"""),
                {"ticks": ticks},
            )

    def engine(self, config: worker.WorkerConfig, timeout_s: float) -> AsyncEngine:
        engine = build_test_engine(
            config.url, self.schema, pool_size=1, max_overflow=3, pool_timeout=HANG_S
        )
        require_owned_sessionmaker(engine)

        @event.listens_for(engine.sync_engine, "do_connect")
        def inject_clock(dialect, connection_record, args, params):
            server_settings = dict(params["server_settings"])
            server_settings["search_path"] = f"{self.schema}, pg_catalog, public"
            params["server_settings"] = server_settings

        return engine
