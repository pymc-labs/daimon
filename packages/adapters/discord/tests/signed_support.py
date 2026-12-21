"""Offline gateway producer and worker probes."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Iterable
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING

import discord
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.member_sync import tenant_of
from daimon.adapters.discord.signed_events import (
    EventEffect,
    GatewayState,
    ScanTicket,
    SignedNotice,
    WriterState,
    classify_frame,
    install_signed_observer,
    signed_hook_current,
)
from daimon.adapters.discord.signed_gateway import SignedGateway
from daimon.core.stores import discord_signed_evidence as evidence_store
from daimon.testing.db import build_test_engine, require_owned_sessionmaker
from discord.gateway import DiscordWebSocket
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine

if TYPE_CHECKING:
    from daimon.adapters.discord.audience_rest import ParsedScan

GUILD = 1
OWNER = 7
BOT = "9"
FRAME = '{"op":0,"t":"GUILD_MEMBER_UPDATE","s":2,"d":{"guild_id":"1","user":{"id":"2"}}}'
QUIET = WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0)


HANG_S = 30
SCRIPT_HANG_S = 90


@asynccontextmanager
async def hold_exit(monkeypatch, caller, selected):
    """Hold the selected real transaction exit inside the factory's cleanup task."""
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction

    entered = asyncio.Event()
    release = asyncio.Event()
    exits = []
    original = AsyncSessionTransaction.__aexit__

    async def exit_transaction(transaction, exc_type, exc, traceback):
        if exc_type is None and selected(transaction.session):
            exits.append(asyncio.current_task())
            entered.set()
            await release.wait()
        return await original(transaction, exc_type, exc, traceback)

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
        try:
            await asyncio.wait_for(entered.wait(), 5)
            assert len(exits) == 1 and exits[0] is not None and exits[0] is not caller, (
                "the session factory owns the outstanding transaction exit"
            )
            assert not caller.done() and not exits[0].done()
            yield exits[0]
        finally:
            release.set()
            if not caller.done():
                caller.cancel()
            await asyncio.wait_for(asyncio.gather(caller, return_exceptions=True), 5)
            if exits:
                await asyncio.wait_for(asyncio.shield(exits[0]), 5)


def controlled_waits(monkeypatch, module):
    """Park a module's scheduled pauses until the test releases each one."""
    waits = asyncio.Queue()

    async def sleep(delay):
        release = asyncio.Event()
        waits.put_nowait((delay, release))
        await release.wait()

    async def next_wait(delay):
        actual, release = await asyncio.wait_for(waits.get(), 5)
        assert actual == delay, "the expected phase reached its scheduled pause"
        return release

    monkeypatch.setattr(module, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": sleep})))
    return next_wait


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

    def __init__(self, monkeypatch, handle, proof, signal, *, clock=None):
        self.gateway = asyncio.get_running_loop()
        self.handle = handle
        self.clock = handle.clock if clock is None else clock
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
            if driver.inbox is not handle._inbox:
                return watchdog(driver)
            self.driver = driver
            self.loop = asyncio.get_running_loop()
            watchdog(driver)
            if driver._watchdog_handle is not None:
                driver._watchdog_handle.cancel()

        async def observed_qualify(driver, guild):
            if driver.inbox is handle._inbox:
                self.qualified = True
            return await qualify(driver, guild)

        async def observed_maintain(driver):
            if driver.inbox is not handle._inbox:
                return await maintain(driver)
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
        assert observed == self.clock.now, "worker serviced this clock step"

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


class ActiveHandle(SignedGateway):
    def __init__(
        self, owner_key: int, *, clock: worker.Seconds = worker.elapsed, guilds: Iterable[int] = ()
    ) -> None:
        super().__init__(worker.WorkerConfig("", (), False, owner_key), clock=clock)
        self.bot: discord.Client | None = None
        allowed = frozenset(guilds)
        self.gateway_state = GatewayState(allowed, False, None, False, False, False, 0)
        self.writers.update({tenant_of(guild): QUIET for guild in allowed})

    @property
    def owner_key(self) -> int:
        return self._config.owner_key

    @property
    def verified_owner_key(self) -> int | None:
        return self._verified_owner_key

    @verified_owner_key.setter
    def verified_owner_key(self, owner: int | None) -> None:
        self._verified_owner_key = owner

    @property
    def inbox(self) -> worker.SignedInbox | None:
        return self._inbox

    @property
    def clock(self) -> worker.Seconds:
        return self._clock

    @property
    def gateway_seen(self) -> bool:
        return self._gateway_seen

    def head(self) -> worker.Head:
        return self._head()

    def _fixture_state(self) -> GatewayState:
        state = self.gateway_state
        assert state is not None
        current = state.connected and self.bot is not None and signed_hook_current(self.bot, self)
        return replace(state, socket_epoch=self.socket_epoch, hook_current=current)

    def bind(
        self, loop: asyncio.AbstractEventLoop, *, periodic: bool = False
    ) -> worker.SignedInbox:
        inbox = self._bind(loop, state=self._fixture_state)
        if periodic:
            self._arm_timer()
        return inbox

    def on_parsed(self, ticket: ScanTicket) -> Callable[[ParsedScan], None]:
        return lambda parsed: self.parsed(ticket, parsed)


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
