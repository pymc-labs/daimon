"""Private execution lane and bounded gateway handoff for signed evidence."""

from __future__ import annotations

import _thread
import asyncio
import math
import socket
import sys
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import Executor
from contextlib import suppress
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

import structlog
from daimon.core.db import build_engine, build_session_factory
from daimon.core.stores.discord_signed_evidence import SIGNED_SCAN_S

from .signed_events import ScanTicket

if TYPE_CHECKING:
    from uuid import UUID

    from daimon.core.discord_rest import ParsedScan
    from daimon.core.stores.audience_facts import StoredRoom
    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

    from .signed_events import GatewayState, ReadyAllocation, SignedNotice, WriterState

SIGNED_PENDING = 16384
SIGNED_FRAME_BYTES = 16 * 1024 * 1024
SIGNED_SCAN_SLOTS = 4
SIGNED_BATCH = 64
SIGNED_IDLE_S = 0.05
SIGNED_WATCHDOG_S = 1.0
SIGNED_MAX_GAP_S = 5.0
SIGNED_DB_STEP_S = 2.0

_log = structlog.get_logger(__name__)

type Roles = tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]
type Seconds = Callable[[], float]
type Sessions = async_sessionmaker[AsyncSession]
type ReadHead = Callable[[], Head]
type Service = Callable[[], None]
type Runner = Callable[[WorkerConfig, SignedInbox, Sessions], Awaitable[None]]
type EngineFactory = Callable[[WorkerConfig, float], AsyncEngine]


@dataclass(frozen=True)
class WorkerConfig:
    url: str = field(repr=False)
    crypto_keys: tuple[str, ...] = field(repr=False)
    allow_plaintext: bool
    owner_key: int = field(repr=False)


@dataclass(frozen=True)
class Head:
    issued: int
    lost_through: int
    stopped: bool
    gateway_at: float | None
    socket_epoch: int


@dataclass(frozen=True)
class Report:
    gateway: GatewayState = field(repr=False)
    writers: Mapping[UUID, WriterState] = field(repr=False)
    at: float
    request: int
    verified_owner_key: int | None = field(repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "writers", MappingProxyType(dict(self.writers)))


@dataclass(frozen=True)
class Offered:
    allocation: ReadyAllocation = field(repr=False)
    sampled_at: float


@dataclass(frozen=True)
class Claim:
    ticket: ScanTicket = field(repr=False)
    sampled_at: float


@dataclass(frozen=True)
class MirrorFinished:
    state: WriterState = field(repr=False)
    ok: bool
    is_reload: bool


@dataclass(frozen=True)
class Publication:
    generation: int
    raw: bool
    roles: Roles = field(repr=False)
    ticket: ScanTicket | None = field(repr=False)
    parsed: ParsedScan | None = field(repr=False)
    rooms: Mapping[str, StoredRoom] | None = field(repr=False)


def elapsed() -> float:
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    return time.monotonic()


def worker_engine(config: WorkerConfig, timeout_s: float) -> AsyncEngine:
    return build_engine(config.url, pool_size=1, max_overflow=3, pool_timeout=timeout_s)


@dataclass
class _Ready:
    guild: int
    offered: Offered
    clearing: bool = False


@dataclass
class _Reservation:
    ticket: ScanTicket
    releasing: bool = False


def _frame_size(notice: SignedNotice) -> int:
    return sys.getsizeof(notice.payload) if notice.kind == "frame" else 0


def _within_age(now: float, earlier: float | None, limit: float) -> bool:
    return earlier is not None and 0 <= now - earlier < limit


class SignedInbox:
    def __init__(
        self,
        *,
        head: ReadHead,
        base_issued: int,
        gateway_loop: asyncio.AbstractEventLoop,
        service: Service,
        clock: Seconds = elapsed,
    ) -> None:
        self.head = head
        self.base_issued = base_issued
        self.clock = clock
        self.started = self.exited = self.failed = self.stopped = self.lost = False
        self.worker_at: float | None = None
        self._gateway_loop = gateway_loop
        self._service = service
        self._requested_report = 0
        self._wake_sent = 0
        self._wake_seen: int = 0
        self._failed_wake_request = -1
        self._report_required_after = base_issued - 1
        self._applied_report = (base_issued, 0)

        self._notices: deque[SignedNotice] | None = deque()
        self._admitted = self._released = 0
        self._admitted_bytes = self._released_bytes = 0

        self._mailbox_lock = threading.Lock()
        self._ready: dict[UUID, _Ready] = {}
        self._claims: dict[UUID, Claim] = {}
        self._reservations: dict[UUID, _Reservation] = {}

    def _available(self, head: Head, *, stopping: bool = False) -> bool:
        if head.lost_through > self.base_issued:
            self.lost = True
        return not (
            self.lost
            or self.stopped
            or self.failed
            or self.exited
            or (head.stopped and not stopping)
        )

    def offer(self, notice: SignedNotice) -> bool:
        notices = self._notices
        if notices is None or not self._available(self.head(), stopping=notice.kind == "stop"):
            return False
        size = _frame_size(notice)
        if (
            self._admitted - self._released >= SIGNED_PENDING
            or self._admitted_bytes - self._released_bytes + size > SIGNED_FRAME_BYTES
        ):
            self.lost = True
            return False
        # The consumer can release a notice as soon as the append is visible.
        self._admitted += 1
        self._admitted_bytes += size
        try:
            notices.append(notice)
        except BaseException:
            self.lost = True
            self._admitted -= 1
            self._admitted_bytes -= size
            raise
        return True

    def pop(self) -> SignedNotice | None:
        self._available(self.head())
        notices = self._notices
        if notices is None:
            return None
        try:
            return notices.popleft()
        except IndexError:
            self._prune_mailboxes()
            return None

    def released(self, notice: SignedNotice) -> None:
        self._released += 1
        self._released_bytes += _frame_size(notice)

    @property
    def requested_report(self) -> int:
        return self._requested_report

    def request_report(self) -> int:
        if not self._available(self.head()):
            raise RuntimeError("Signed observation is unavailable")
        self._requested_report += 1
        if self._wake_sent == self._wake_seen:
            self._wake_sent += 1
            try:
                self._gateway_loop.call_soon_threadsafe(self._service_wake)
            except BaseException:
                # Service may already have captured this request before scheduling failed.
                self._failed_wake_request = self._requested_report
                self._wake_sent -= 1
                raise
        return self._requested_report

    def _service_wake(self) -> None:
        self._wake_seen = self._wake_sent
        try:
            self._service()
        except BaseException:
            self.lost = True
            raise

    def require_fresh_report(self) -> None:
        """Record a service interruption on the gateway after its last issued notice."""
        self._report_required_after = self.head().issued

    def report_applied(self, n: int, report: Report) -> None:
        """Acknowledge a healthy report after the worker applies its numbered notice."""
        self._applied_report = (n, report.request)

    def _transfer_allowed(self, head: Head, now: float) -> bool:
        applied, request = self._applied_report
        return (
            self._available(head)
            and applied > self._report_required_after
            and request > self._failed_wake_request
            and _within_age(now, head.gateway_at, SIGNED_MAX_GAP_S)
            and _within_age(now, self.worker_at, SIGNED_MAX_GAP_S)
        )

    def take(self, G: int, t: UUID, n: int, now: float) -> Claim | None:
        head = self.head()
        if not math.isfinite(now) or not self._mailbox_lock.acquire(blocking=False):
            return None
        try:
            ready = self._ready.get(t)
            if (
                not self._transfer_allowed(head, now)
                or ready is None
                or ready.clearing
                or ready.guild != G
                or t in self._claims
                or ready.offered.allocation.t != t
                or ready.offered.allocation.socket_epoch != head.socket_epoch
                or not _within_age(now, ready.offered.sampled_at, SIGNED_SCAN_S)
            ):
                return None
            claim = Claim(ScanTicket(n, G, t, ready.offered.allocation), ready.offered.sampled_at)
            self._claims[t] = claim
            del self._ready[t]
            return claim
        finally:
            self._mailbox_lock.release()

    def accept_claim(self, claim: Claim) -> bool | None:
        if not self._mailbox_lock.acquire(blocking=False):
            return None
        try:
            t = claim.ticket.tenant_id
            if self._claims.get(t) is not claim:
                return False
            del self._claims[t]
            return True
        finally:
            self._mailbox_lock.release()

    def put_ready(self, G: int, offered: Offered) -> bool:
        head = self.head()
        if not self._mailbox_lock.acquire(blocking=False):
            return False
        try:
            if not self._available(head):
                return False
            self._ready[offered.allocation.t] = _Ready(G, offered)
            return True
        finally:
            self._mailbox_lock.release()

    def clear_ready(self, t: UUID) -> None:
        ready = self._ready.get(t)
        if ready is None:
            return
        if not self._mailbox_lock.acquire(blocking=False):
            # Mark this offer, including when a take or replacement already removed it.
            ready.clearing = True
            return
        try:
            if self._ready.get(t) is ready:
                del self._ready[t]
        finally:
            self._mailbox_lock.release()

    def reserve_scan(self, ticket: ScanTicket) -> bool:
        now = self.clock()
        head = self.head()
        if not self._mailbox_lock.acquire(blocking=False):
            return False
        try:
            if not self._transfer_allowed(head, now):
                return False
            self._prune_releases()
            t = ticket.tenant_id
            if t in self._reservations or len(self._reservations) >= SIGNED_SCAN_SLOTS:
                return False
            self._reservations[t] = _Reservation(ticket)
            return True
        finally:
            self._mailbox_lock.release()

    def release_scan(self, ticket: ScanTicket) -> None:
        t = ticket.tenant_id
        reservation = self._reservations.get(t)
        if reservation is None or reservation.ticket is not ticket:
            return
        if not self._mailbox_lock.acquire(blocking=False):
            reservation.releasing = True
            return
        try:
            if self._reservations.get(t) is reservation:
                del self._reservations[t]
        finally:
            self._mailbox_lock.release()

    def _prune_releases(self) -> None:
        for t, reservation in tuple(self._reservations.items()):
            if reservation.releasing:
                del self._reservations[t]

    def _prune_mailboxes(self) -> None:
        if self._mailbox_lock.acquire(blocking=False):
            try:
                self._prune_releases()
                for t, ready in tuple(self._ready.items()):
                    if ready.clearing:
                        del self._ready[t]
            finally:
                self._mailbox_lock.release()

    def stop(self) -> None:
        self.stopped = True

    async def _discard(self) -> None:
        self.stop()
        # A concurrent offer may still hold the detached deque until it returns.
        self._notices = None
        while not self._mailbox_lock.acquire(blocking=False):
            await asyncio.sleep(SIGNED_IDLE_S)
        try:
            self._ready.clear()
            self._claims.clear()
            self._reservations.clear()
        finally:
            self._mailbox_lock.release()


class _WorkerLoop(asyncio.SelectorEventLoop):
    async def getaddrinfo(
        self,
        host: str | bytes | None,
        port: str | bytes | int | None,
        *,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> list[
        tuple[
            socket.AddressFamily,
            socket.SocketKind,
            int,
            str,
            tuple[str, int] | tuple[str, int, int, int],
        ]
    ]:
        # A stuck OS resolver may hold this daemon, but cannot register a thread for Python to join.
        return socket.getaddrinfo(  # pyright: ignore[reportReturnType]  # asyncio stubs omit CAN addresses
            host, port, family, type, proto, flags
        )

    def run_in_executor[T](
        self, executor: Executor | None, func: Callable[..., T], *args: object
    ) -> asyncio.Future[T]:
        raise RuntimeError("The signed worker does not use executors")


class SignedWorker:
    def __init__(
        self,
        config: WorkerConfig,
        inbox: SignedInbox,
        *,
        runner: Runner,
        engine_factory: EngineFactory = worker_engine,
    ) -> None:
        self.config = config
        self.inbox = inbox
        self.runner = runner
        self._engine_factory = engine_factory
        self._launch_attempted = False
        self._stop_requested = False
        self._loop: _WorkerLoop | None = None
        self._runner_task: asyncio.Task[None] | None = None

    @property
    def started(self) -> bool:
        return self.inbox.started

    @property
    def exited(self) -> bool:
        return self.inbox.exited

    @property
    def failed(self) -> bool:
        return self.inbox.failed

    @property
    def worker_at(self) -> float | None:
        return self.inbox.worker_at

    def start(self) -> None:
        if self._launch_attempted or self.inbox.started or self.inbox.exited or self.inbox.stopped:
            return
        self._launch_attempted = True
        try:
            _thread.start_new_thread(self._entry, ())
        except BaseException:
            self.inbox.failed = self.inbox.exited = True
        else:
            self.inbox.started = True

    def stop(self) -> None:
        self.inbox.stop()
        if self._stop_requested:
            return
        self._stop_requested = True
        loop = self._loop
        if loop is not None:
            # The worker may finish closing the loop while stop is being sent.
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(self._cancel_runner)

    def _cancel_runner(self) -> None:
        task = self._runner_task
        if task is not None and not task.cancelling():
            task.cancel()

    def _entry(self) -> None:
        try:
            loop = _WorkerLoop()
            self._loop = loop
            try:
                asyncio.set_event_loop(loop)
                loop.set_exception_handler(self._callback_failed)
                host = loop.create_task(self._run())
                try:
                    loop.run_until_complete(host)
                except BaseException as error:
                    self._fail("service", error)
                    self._cancel_runner()
                    if not host.done():
                        loop.run_until_complete(host)
                loop.run_until_complete(loop.shutdown_asyncgens())
            finally:
                loop.close()
                asyncio.set_event_loop(None)
        except BaseException as error:
            self._fail("cleanup" if self._loop is not None else "start", error)
        finally:
            self.inbox.exited = True

    async def _run(self) -> None:
        engine = None
        phase = "start"
        try:
            if not self.inbox.stopped:
                engine = self._engine_factory(self.config, SIGNED_DB_STEP_S)
                sessions = build_session_factory(
                    engine,
                    crypto_keys=self.config.crypto_keys,
                    allow_plaintext=self.config.allow_plaintext,
                )
                phase = "service"
                self._info("discord.signed.started")
                if not self.inbox.stopped:
                    self._runner_task = asyncio.create_task(self._run_runner(sessions))
                    await self._runner_task
        except asyncio.CancelledError as error:
            if not self.inbox.stopped:
                self._fail(phase, error)
        except BaseException as error:
            self._fail(phase, error)
        finally:
            self._runner_task = None
            try:
                if engine is not None:
                    await engine.dispose()
            except BaseException as error:
                self._fail("cleanup", error)
            finally:
                await self.inbox._discard()  # pyright: ignore[reportPrivateUsage]  # host owns terminal cleanup
            if self._stop_requested:
                self._info("discord.signed.stopped")

    async def _run_runner(self, sessions: Sessions) -> None:
        try:
            if not self.inbox.stopped:
                await self.runner(self.config, self.inbox, sessions)
        except asyncio.CancelledError as error:
            if not self.inbox.stopped:
                self._fail("service", error)
            raise
        except BaseException as error:
            self._fail("service", error)
        finally:
            self.inbox.stop()

    def _callback_failed(
        self, loop: asyncio.AbstractEventLoop, context: Mapping[str, object]
    ) -> None:
        self._fail("service", context.get("exception", RuntimeError()))
        self._cancel_runner()

    def _fail(self, phase: str, error: object) -> None:
        self.inbox.failed = True
        # Diagnostics must not interrupt worker cleanup.
        with suppress(BaseException):
            _log.error("discord.signed.worker_failed", phase=phase, err_type=type(error).__name__)

    @staticmethod
    def _info(event: str) -> None:
        with suppress(BaseException):
            _log.info(event)
