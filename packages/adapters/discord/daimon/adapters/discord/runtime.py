"""DiscordRuntime -- DI bundle for the Discord adapter process."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from secrets import randbits
from typing import TYPE_CHECKING, Literal

import structlog
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from asyncpg import (  # pyright: ignore[reportMissingTypeStubs]
    InterfaceError,
    InternalClientError,
    PostgresError,
)
from daimon.core.billing import BillingConfig, load_billing_config
from daimon.core.channel_budget_notice import drain_budget_notices
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.db import build_engine, build_session_factory, ensure_database_migrated
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.features.snapshot import deployment_on
from daimon.core.legacy_workspace import open_legacy_client
from daimon.core.ma_resolver import ResolverCache, new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.ops_events import drain_ops_events
from daimon.core.posted_controls.tool_rule_confirmation import shutdown_rule_saves
from daimon.core.process_owner import (
    HardExit,
    OwnerConnection,
    OwnerHeartbeat,
    close_engine,
    wait_for_end,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.stores.discord_gateway_lease import GatewayLease, GatewayLeaseLost
from daimon.core.stores.message_workers import register_worker, stop_worker
from daimon.core.stores.worker_ownership import (
    OWNER_HARD_EXIT_S,
    OWNER_LOSS_GRACE_S,
    OWNER_PROBE_INTERVAL_S,
    OWNER_PROBE_TIMEOUT_S,
    OWNER_RETRY_BUDGET_S,
)
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.lifecycle import CLEANUP_BUDGET_S, finish_cleanup
from daimon.core.turn.outcomes import drain_outcomes
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    pass


log = structlog.get_logger()


# One statement, so that it commits as a whole on a connection in AUTOCOMMIT too: releases
# before the message record, and the gateway lease, judge a process by the first table, the
# record by the second, and neither may look fresher than the other. A row that is gone or
# has run out is never brought back.
_BEAT = text("""
    WITH fresh AS (
        SELECT owner_key FROM discord_worker_heartbeats
         WHERE owner_key = :key AND seen_at > clock_timestamp() - (:grace * interval '1 second')
           FOR UPDATE
    ), registered AS (
        UPDATE message_workers SET last_seen_at = clock_timestamp()
         WHERE owner_key IN (SELECT owner_key FROM fresh)
           AND last_seen_at > clock_timestamp() - (:grace * interval '1 second')
        RETURNING owner_key
    )
    UPDATE discord_worker_heartbeats SET seen_at = clock_timestamp()
     WHERE owner_key IN (SELECT owner_key FROM registered)
    RETURNING owner_key""")
_STILL_BEATING = text("""
    SELECT EXISTS (
        SELECT 1 FROM discord_worker_heartbeats JOIN message_workers USING (owner_key)
         WHERE owner_key = :key
           AND seen_at > clock_timestamp() - (:grace * interval '1 second')
           AND last_seen_at > clock_timestamp() - (:grace * interval '1 second'))""")


class OwnershipExpired(Exception):
    """A replacement may already have reclaimed this owner's work."""


class GatewayLeaseExpired(OwnershipExpired, GatewayLeaseLost):
    """Another process may already have taken the Discord gateway."""


async def _beat(connection: AsyncConnection, owner_key: int) -> bool:
    """Refresh both heartbeats of this process, or neither; False once either ran out."""
    # A lease call that failed leaves its transaction open, and nothing runs in that.
    await connection.rollback()
    beaten = await connection.execute(_BEAT, {"key": owner_key, "grace": OWNER_LOSS_GRACE_S})
    refreshed = beaten.first() is not None
    await connection.commit()
    return refreshed


def time_for_tries(silent_s: float, probe_interval_s: float) -> float:
    """How long a process that lost its connection may try to get it back. Counted from its
    last confirmed beat, so that a slow start or a late beat does not add to it; one try is
    always left, and the grace is checked before that one."""
    give_up_s = probe_interval_s + OWNER_PROBE_TIMEOUT_S + OWNER_RETRY_BUDGET_S
    return max(give_up_s - silent_s, OWNER_PROBE_TIMEOUT_S)


@asynccontextmanager
async def hold_worker_owner(
    engine: AsyncEngine,
    *,
    owner_key: int,
    ownership_lost: asyncio.Event,
    hard_exit: HardExit,
    probe_interval_s: float = OWNER_PROBE_INTERVAL_S,
    gateway_lock_key: int | None = None,
    mode: Literal["reader", "writer"] = "reader",
    heartbeat: OwnerHeartbeat | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> AsyncIterator[GatewayLease]:
    """Retry brief owner-connection loss; fail stop before reclaim becomes safe.

    Registers the process in `message_workers` as `mode`, and beats there and in
    `discord_worker_heartbeats` together. `heartbeat` says what this process itself knows of
    that. A process that was silent for the whole grace, by its own clock or the database's,
    never beats and never takes its key again: others may have taken its messages. From a loss
    on, `hard_exit` leaves the process the time that the grace counts with.

    Yields the gateway lease that shares this owner connection: a lease that
    cannot be re-confirmed after a reconnect fails stop like an expired owner.

    `engine` must be this guard's own (`OwnerConnection`). Every call to the database is
    given up by cutting that connection: this process then relies on neither key nor lease.
    """
    # asyncpg failures can surface as raw socket errors, not SQLAlchemyError.
    failures = (
        SQLAlchemyError,
        InterfaceError,
        InternalClientError,
        PostgresError,
        OSError,
        TimeoutError,
    )

    beats = OwnerHeartbeat() if heartbeat is None else heartbeat

    def lose(err: Exception) -> None:
        beats.lost.set()
        ownership_lost.set()
        hard_exit.begin(OWNER_HARD_EXIT_S)
        with suppress(Exception):
            log.error("discord.worker_owner_lost", error_type=type(err).__name__)

    def check_not_silent() -> None:
        """Before the database is asked: a key taken again would count as alive at once."""
        if beats.lost.is_set() or beats.silent_for(clock=clock) >= OWNER_LOSS_GRACE_S:
            beats.lost.set()
            raise OwnershipExpired("this process was silent for too long")

    def confirm(started: float) -> None:
        """A beat was committed. It does not count when the loss was noticed meanwhile."""
        if beats.confirmed_at is not None:
            check_not_silent()
        beats.confirmed_at = started

    # Its lock serialises the heartbeat probe, reconnects and gateway lease queries.
    line = OwnerConnection(engine)
    lease = GatewayLease(
        owner_key,
        line,
        **({} if gateway_lock_key is None else {"lock_key": gateway_lock_key}),
    )

    async def acquire(*, reconnect: bool = False) -> None:
        candidate = await line.open()
        params = {"key": owner_key, "grace": OWNER_LOSS_GRACE_S}
        if reconnect:
            # Before the lock: with it, a process whose beats ran out would be alive again.
            beating = await candidate.scalar(_STILL_BEATING, params)
            await candidate.commit()
            if not beating:
                raise OwnershipExpired("owner heartbeat expired before reacquisition")
            check_not_silent()  # the read took time, and others may have noticed a loss
        owned = await candidate.scalar(
            text("SELECT pg_try_advisory_lock(:key)"), {"key": owner_key}
        )
        await candidate.commit()
        if not owned:
            raise SQLAlchemyError("worker owner key is still held")
        if reconnect:
            if lease.held and not await lease.confirm_after_reconnect(candidate):
                raise GatewayLeaseExpired("gateway lease moved on during owner reconnect")
            # The age is judged once more, by the beat itself.
            if not await _beat(candidate, owner_key):
                raise OwnershipExpired("owner heartbeat expired during reacquisition")
            return
        async with AsyncSession(candidate) as session, session.begin():
            if not await register_worker(
                session, owner_key=owner_key, platform="discord", mode=mode
            ):
                raise RuntimeError("owner key is already registered")
        await candidate.execute(
            text("""INSERT INTO discord_worker_heartbeats (owner_key, seen_at, lease_aware)
                 VALUES (:key, clock_timestamp(), true)"""),
            {"key": owner_key},
        )
        await candidate.commit()
        await candidate.execute(
            text("""DELETE FROM discord_worker_heartbeats
                 WHERE owner_key != :key AND seen_at <
                   clock_timestamp() - (:age * interval '1 second')
                   AND NOT EXISTS (
                     SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
                       AND granted AND objsubid = 1
                       AND database = (SELECT oid FROM pg_database
                                       WHERE datname = current_database())
                       AND classid = CAST(discord_worker_heartbeats.owner_key >> 32 AS oid)
                       AND objid = CAST(
                         discord_worker_heartbeats.owner_key & 4294967295 AS oid)
                   )"""),
            {"key": owner_key, "age": 3 * OWNER_LOSS_GRACE_S},
        )
        await candidate.commit()

    async def take(limit_s: float, *, reconnect: bool = False) -> None:
        if reconnect:
            check_not_silent()
        # Before it is sent: never later than the database's own time for the beat.
        started = clock()
        try:
            await line.within(
                limit_s, acquire(reconnect=reconnect), name="discord.worker_owner_take"
            )
        except BaseException:
            await line.drop()
            raise
        confirm(started)

    # Nothing is owned yet, so a slow start may take longer than a heartbeat.
    await take(OWNER_RETRY_BUDGET_S)

    async def probe() -> None:
        check_not_silent()
        connection = line.usable
        if connection is None:
            raise ConnectionError("the owner connection is gone")
        started = clock()
        if not await _beat(connection, owner_key):
            raise OwnershipExpired("owner heartbeat expired or is gone")
        confirm(started)

    async def guard() -> None:
        while True:
            # A slow start has used this pause up, and some of the time for tries too.
            late = beats.silent_for(clock=clock) >= probe_interval_s
            await asyncio.sleep(0 if late else probe_interval_s)
            try:
                await line.alone(OWNER_PROBE_TIMEOUT_S, probe, name="discord.worker_owner_probe")
                continue
            except OwnershipExpired as err:
                # Others may have judged this process by that row: no reconnect repairs it.
                lose(err)
                await line.drop()
                return
            except Exception as err:
                log.warning("discord.worker_owner_probe_failed", error_type=type(err).__name__)
            left = time_for_tries(beats.silent_for(clock=clock), probe_interval_s)
            deadline = asyncio.get_running_loop().time() + left
            try:
                async with asyncio.timeout_at(deadline):
                    while True:
                        try:
                            # Free between two attempts, so that a stop or a lease call need
                            # not wait out all of them: both can do without a connection.
                            async with line.lock:
                                await line.drop()
                                await take(OWNER_PROBE_TIMEOUT_S, reconnect=True)
                            log.info("discord.worker_owner_recovered")
                            break
                        except OwnershipExpired:
                            raise
                        except failures as err:
                            log.warning(
                                "discord.worker_owner_retry_failed",
                                error_type=type(err).__name__,
                            )
                            await asyncio.sleep(1)
            except (TimeoutError, OwnershipExpired) as err:
                lose(err)
                await line.drop()
                return

    async def stop() -> None:
        # Its turn: no heartbeat is under way that the cancel would cut off, with the connection.
        guard_task.cancel()
        await asyncio.wait({guard_task})
        connection = line.usable
        if connection is None:
            return
        await connection.rollback()
        # Committed before the unlock: a successor that sees the key free must not still find
        # a heartbeat to wait out.
        async with AsyncSession(connection) as session, session.begin():
            await stop_worker(session, owner_key=owner_key)
            await session.execute(
                text("DELETE FROM discord_worker_heartbeats WHERE owner_key = :key"),
                {"key": owner_key},
            )
        await connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": owner_key})
        await connection.commit()
        await line.close()

    guard_task = asyncio.create_task(guard(), name="discord.worker_owner_guard")
    try:
        yield lease
    finally:
        try:
            # Alone: a heartbeat or lease call still on this connection must finish first.
            with suppress(*failures):
                await line.alone(OWNER_PROBE_TIMEOUT_S, stop, name="discord.worker_owner_stop")
        finally:
            try:
                # One that hung, or a reconnect, is ended here.
                guard_task.cancel()
                await wait_for_end(guard_task)
            finally:
                await line.drop()


@dataclass(frozen=True)
class DiscordRuntime:
    settings: Settings
    anthropic: AsyncAnthropic
    sessionmaker: async_sessionmaker[AsyncSession]
    notebook_rate_limiter: RateLimiter
    billing_config: BillingConfig | None
    deployment_default: DeploymentDefault
    resolver_cache: ResolverCache
    turn_deps: TurnDeps
    # Each production process holds this advisory key on a dedicated connection.
    owner_key: int = field(default_factory=lambda: randbits(63))
    ownership_lost: asyncio.Event = field(default_factory=asyncio.Event)
    # What this process knows of its own liveness, by its own clock.
    heartbeat: OwnerHeartbeat = field(default_factory=OwnerHeartbeat)
    # Read once at startup: a `writer` records how each message ended and tells its sender.
    message_mode: Literal["reader", "writer"] = "reader"
    # Decides which Discord process may hold the gateway when two run at once.
    # None means "no lease to take" (tests, tools that never connect).
    gateway_lease: GatewayLease | None = None
    # Connections, made once so every press and card shares one; None where no encryption
    # key is set.
    connections: CallDeps | None = None


@asynccontextmanager
async def build_runtime(
    settings: Settings, *, hard_exit: HardExit | None = None
) -> AsyncIterator[DiscordRuntime]:
    """Build the Discord runtime. `hard_exit` begins before what a failed start closes."""
    hard_exit = hard_exit or HardExit()
    engine = build_engine(
        str(settings.database.url),
        pool_size=settings.database.pool_size,
        max_overflow=settings.database.max_overflow,
        pool_timeout=settings.database.pool_timeout,
        role="app",
        apply_role_timeouts=settings.database.apply_role_timeouts,
    )
    sessionmaker = build_session_factory(
        engine,
        crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
        allow_plaintext=settings.crypto.allow_plaintext,
    )
    await ensure_database_migrated(sessionmaker)
    deployment_default = parse_deployment_default(settings.defaults_root)
    resolver_cache = new_resolver_cache()
    billing_config = load_billing_config()
    async with (
        AsyncAnthropic(
            api_key=settings.anthropic.resolved_api_key(),
            base_url=str(settings.anthropic.base_url),
            max_retries=MA_MAX_RETRIES,
            http_client=DefaultAsyncHttpxClient(
                transport=SkillsRateLimitedTransport(settings.anthropic.skills_requests_per_minute)
            ),
        ) as anthropic,
        open_legacy_client(settings.anthropic) as legacy_anthropic,
    ):
        notebook_rate_limiter = RateLimiter(
            max_requests=settings.notebook.publish_rate_per_hour,
        )
        turn_deps = build_turn_deps(
            settings,
            anthropic,
            sessionmaker,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            billing_config=billing_config,
            legacy_anthropic=legacy_anthropic,
        )
        owner_key = randbits(63)
        ownership_lost = asyncio.Event()
        heartbeat = OwnerHeartbeat()
        message_mode: Literal["reader", "writer"] = (
            "writer"
            if deployment_on(settings, "discord_message_lifecycle", "discord")
            else "reader"
        )
        # Keep ownership outside the turn pool's preparation/mutation budget.
        # This pool opens one connection; its unused overflow satisfies the
        # shared builder's minimum capacity contract.
        owner_engine = build_engine(
            str(settings.database.url),
            pool_size=1,
            max_overflow=3,
            role="advisory_lock",
            apply_role_timeouts=settings.database.apply_role_timeouts,
        )
        try:
            turn_deps.start_context_providers()
            async with hold_worker_owner(
                owner_engine,
                owner_key=owner_key,
                ownership_lost=ownership_lost,
                hard_exit=hard_exit,
                mode=message_mode,
                heartbeat=heartbeat,
            ) as gateway_lease:
                yield DiscordRuntime(
                    owner_key=owner_key,
                    ownership_lost=ownership_lost,
                    heartbeat=heartbeat,
                    message_mode=message_mode,
                    settings=settings,
                    anthropic=anthropic,
                    sessionmaker=sessionmaker,
                    notebook_rate_limiter=notebook_rate_limiter,
                    billing_config=billing_config,
                    deployment_default=deployment_default,
                    resolver_cache=resolver_cache,
                    turn_deps=turn_deps,
                    gateway_lease=gateway_lease,
                    connections=build_connection_deps(
                        sessions=sessionmaker,
                        client=anthropic,
                        fernet=turn_deps.fernet,
                        settings=settings,
                    ),
                )
        finally:
            hard_exit.begin()
            await finish_cleanup(
                turn_deps.running_turns.close,
                turn_deps.context_providers.aclose,
                turn_deps.provider_clients.aclose,
                drain_outcomes,
                drain_ops_events,
                drain_budget_notices,
                lambda: shutdown_rule_saves(CLEANUP_BUDGET_S),
                lambda: close_engine(owner_engine, "owner"),
                lambda: close_engine(engine, "app"),
            )
