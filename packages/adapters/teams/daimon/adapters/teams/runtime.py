"""Process-lifetime dependencies for the Teams adapter."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from functools import partial
from secrets import randbits

import httpx
import structlog
from anthropic import AsyncAnthropic
from daimon.core.billing import BillingConfig, load_billing_config
from daimon.core.channel_budget_notice import drain_budget_notices
from daimon.core.config import Settings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build as build_connection_deps
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.db import (
    DatabaseRole,
    build_engine,
    build_session_factory,
    ensure_database_migrated,
)
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.features.snapshot import deployment_on
from daimon.core.legacy_workspace import open_legacy_client
from daimon.core.ma_resolver import ResolverCache, new_resolver_cache
from daimon.core.native_admins import GroupMembers, GroupMembersCache
from daimon.core.ops_events import drain_ops_events
from daimon.core.posted_controls.tool_rule_confirmation import shutdown_rule_saves
from daimon.core.process_owner import HardExit, OwnerHeartbeat, close_engine, hold_owner_key
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.worker_ownership import OWNER_REVIVAL_LIMIT_S
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.lifecycle import CLEANUP_BUDGET_S, finish_cleanup
from daimon.core.turn.message_endings import within
from daimon.core.turn.outcomes import drain_outcomes
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger()


@dataclass(frozen=True)
class TeamsRuntime:
    """DI bundle for the Teams adapter process."""

    settings: Settings
    anthropic: AsyncAnthropic
    sessionmaker: async_sessionmaker[AsyncSession]
    billing_config: BillingConfig | None
    # Outbound HTTP outside the SDK. Redirects stay off: callers check every hop.
    http_client: httpx.AsyncClient
    resolver_cache: ResolverCache
    turn_deps: TurnDeps
    # Bottom tier of the channel→tenant→deployment config cascade.
    deployment_default: DeploymentDefault = field(default_factory=DeploymentDefault)
    # Owners of the admin team by Entra group id; None (no Graph) admits nobody
    # by team. Production wires `fetch_team_owner_ids`.
    team_owners: GroupMembers | None = None
    # Everyone in a team by Entra group id, for DM grants and rules naming it; None
    # (no Graph) leaves such groups unknown. Production wires `fetch_team_member_ids`.
    team_members: GroupMembers | None = None
    group_members: GroupMembersCache = field(default_factory=GroupMembersCache)
    # Connecting servers and answering their cards; None where no database key is set up.
    connections: CallDeps | None = None
    # This process's message admissions; `hold_owner_key` makes it read as alive.
    owner_key: int = field(default_factory=lambda: randbits(63))
    heartbeat: OwnerHeartbeat = field(default_factory=OwnerHeartbeat)
    # `teams_message_lifecycle`, read once: this process records how its messages end.
    writes_messages: bool = False


# A writer's budget for the waits of its own after its turns, inside its container's 90 s. The
# engines have a limit of their own (`close_engine`); what else hangs is ended by `HardExit`.
CLEANUP_STEPS_S = 3.5
CLIENTS_CLOSE_S = 1.5


class _Shares:
    """Closing steps that share one limit: one that hangs uses up only its share, and what a
    step leaves over goes to those after it."""

    def __init__(
        self, limit_s: float, steps: Sequence[Callable[[], Awaitable[None]] | None]
    ) -> None:
        self._left_s = limit_s
        self._to_run = len(steps)
        self._steps = steps

    def __iter__(self) -> Iterator[Callable[[], Awaitable[None]]]:
        for step in self._steps:
            if step is not None:
                yield partial(self.run, step)

    async def run(self, step: Callable[[], Awaitable[None]]) -> None:
        async def work() -> None:
            await step()

        now = asyncio.get_running_loop().time
        started, share = now(), self._left_s / self._to_run
        self._to_run -= 1
        try:
            await within(share, work())
        except TimeoutError:
            log.warning("teams.cleanup.step_timed_out", step=getattr(step, "__qualname__", "step"))
        finally:
            self._left_s -= min(share, now() - started)

    @asynccontextmanager
    async def bounded[T](self, opened: AbstractAsyncContextManager[T]) -> AsyncIterator[T]:
        """`opened`, left within its share of the limit."""
        value = await opened.__aenter__()

        async def leave() -> None:
            await opened.__aexit__(None, None, None)

        try:
            yield value
        finally:
            await self.run(leave)


@asynccontextmanager
async def build_runtime(
    settings: Settings,
    *,
    make_engine: Callable[..., AsyncEngine] | None = None,
    hold_key: Callable[..., AbstractAsyncContextManager[OwnerHeartbeat]] = hold_owner_key,
    hard_exit: HardExit | None = None,
) -> AsyncIterator[TeamsRuntime]:
    """Build the Teams runtime: DB, MA client and turn deps.

    `make_engine` opens the database, by default `build_engine`; `hold_key` is `hold_owner_key`,
    or that with other timings. `hard_exit` begins before what a failed start closes.
    """
    hard_exit = hard_exit or HardExit()
    if settings.teams is None:
        raise ValueError("Teams runtime requires configured Teams settings")

    def open_engine(*, pool_size: int, max_overflow: int, role: DatabaseRole) -> AsyncEngine:
        url, pool_timeout = str(settings.database.url), settings.database.pool_timeout
        timeouts = settings.database.apply_role_timeouts
        if make_engine is not None:
            return make_engine(
                url,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_timeout=pool_timeout,
                role=role,
                apply_role_timeouts=timeouts,
            )
        # By name: the scan for processes that must check the migration before they serve
        # finds this one by its call to `build_engine`.
        return build_engine(
            url,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout=pool_timeout,
            role=role,
            apply_role_timeouts=timeouts,
        )

    engine = open_engine(
        pool_size=settings.database.pool_size,
        max_overflow=settings.database.max_overflow,
        role="app",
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
    owner_key = randbits(63)
    writes = deployment_on(settings, "teams_message_lifecycle", "teams")
    lock_engine = open_engine(pool_size=1, max_overflow=3, role="advisory_lock")
    exits = _Shares(CLIENTS_CLOSE_S, (None, None, None))

    def clients[T](opened: AbstractAsyncContextManager[T]) -> AbstractAsyncContextManager[T]:
        return exits.bounded(opened) if writes else opened

    async with AsyncExitStack() as stack:
        stack.push_async_callback(close_engine, engine, "app")
        stack.push_async_callback(close_engine, lock_engine, "owner")
        stack.callback(hard_exit.begin)
        async with (
            hold_key(
                lock_engine,
                owner_key,
                "teams",
                "writer" if writes else "reader",
                give_up_s=OWNER_REVIVAL_LIMIT_S,
                silent_for_s=OWNER_REVIVAL_LIMIT_S,
                hard_exit=hard_exit,
            ) as heartbeat,
            clients(
                AsyncAnthropic(
                    api_key=settings.anthropic.resolved_api_key(),
                    base_url=str(settings.anthropic.base_url),
                    max_retries=MA_MAX_RETRIES,
                )
            ) as anthropic,
            clients(open_legacy_client(settings.anthropic)) as legacy_anthropic,
            clients(httpx.AsyncClient(timeout=30.0)) as http_client,
        ):
            turn_deps = build_turn_deps(
                settings,
                anthropic,
                sessionmaker,
                deployment_default=deployment_default,
                resolver_cache=resolver_cache,
                billing_config=billing_config,
                legacy_anthropic=legacy_anthropic,
            )
            turn_deps.start_context_providers()
            try:
                yield TeamsRuntime(
                    settings=settings,
                    anthropic=anthropic,
                    sessionmaker=sessionmaker,
                    billing_config=billing_config,
                    http_client=http_client,
                    resolver_cache=resolver_cache,
                    turn_deps=turn_deps,
                    deployment_default=deployment_default,
                    connections=build_connection_deps(
                        sessions=sessionmaker,
                        client=anthropic,
                        fernet=turn_deps.fernet,
                        settings=settings,
                    ),
                    owner_key=owner_key,
                    heartbeat=heartbeat,
                    writes_messages=writes,
                )
            finally:
                steps: tuple[Callable[[], Awaitable[None]], ...] = (
                    turn_deps.running_turns.close,
                    turn_deps.context_providers.aclose,
                    turn_deps.provider_clients.aclose,
                    drain_outcomes,
                    drain_ops_events,
                    drain_budget_notices,
                    lambda: shutdown_rule_saves(CLEANUP_BUDGET_S),
                )
                hard_exit.begin()
                await finish_cleanup(*(_Shares(CLEANUP_STEPS_S, steps) if writes else steps))
