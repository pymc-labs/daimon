"""Run routine dispatch and background work under a PostgreSQL session lock."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import os
import signal
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import anthropic
import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import structlog
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from cryptography.fernet import MultiFernet
from daimon.adapters.scheduler import github_requests_resume, server_move, staged, workflows
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.adapters.scheduler.daimon_actions import DaimonActionsClient, daimon_action_handlers
from daimon.adapters.scheduler.settings import SchedulerSettings
from daimon.core import selfhosted_models, tenant_retirement
from daimon.core.agent_chat_turns import AgentChats
from daimon.core.billing import BillingConfig, load_billing_config
from daimon.core.bot_access import bot_access_blocked, bot_access_wait_on
from daimon.core.channel_backend import (
    backend_refusal_causes,
)
from daimon.core.compute_provider import compute_provider_for
from daimon.core.compute_sessions import ComputeSessions
from daimon.core.config import (
    Settings,
    env_admits,
    load_settings,
)
from daimon.core.connections.deps import build as build_connections
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.db import build_engine, build_session_factory, ensure_database_migrated
from daimon.core.db_transient import database_failure_fields, is_database_io_failure
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.defaults.provisioning import reconcile_tenant_defaults
from daimon.core.direct_messages import run_dm_routine
from daimon.core.discord_membership import (
    DiscordRestMembershipResolver,
    open_discord_dm,
    send_discord_error_dm,
)
from daimon.core.dm_access import roles_by_membership, sender_admits
from daimon.core.door_registration import door_declaration_digests
from daimon.core.erasure_queue import sweep_erasure
from daimon.core.fire.run import FireDeps, fire_turn
from daimon.core.fire.subject import routine_subject
from daimon.core.github_app_session import (
    GitHubTokenMintUnavailable,
    archive_app_vault,
    effective_repo_state,
    revoke_session_tokens,
    revoke_token,
    rotate_live_app_tokens,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.github_installation_reconcile import drain_github_installation_reconciliations
from daimon.core.github_issued_token_sweep import sweep_closed_github_issued_tokens
from daimon.core.github_reviews.build import build_runner
from daimon.core.github_reviews.runner import ReviewRunner
from daimon.core.headless_runner import run_turn
from daimon.core.health import start_liveness_responder
from daimon.core.hub_oauth_kv_sweep import sweep_expired_hub_oauth_kv
from daimon.core.legacy_workspace import open_legacy_client
from daimon.core.logging_setup import configure_logging, mark_shutting_down
from daimon.core.long_jobs import LongJobExecutor
from daimon.core.long_jobs_ma import ManagedLongJobPort
from daimon.core.long_jobs_selfhosted import RoutedLongJobPort, SelfHostedLongJobPort
from daimon.core.ma_resolver import (
    ResolverCache,
    new_resolver_cache,
    resolve_agent,
    resolve_environment,
    retrieve_agent_cached,
)
from daimon.core.mcp_identity import identity_signer
from daimon.core.mcp_vault_janitor import archive_idle_relay_vaults
from daimon.core.membership import MembershipResolver
from daimon.core.mux_compat import archive_session, retrieve_agent
from daimon.core.observability import init_sentry
from daimon.core.ops_events import drain_ops_events
from daimon.core.owner_notices import (
    OwnerDm,
    build_owner_notifier,
    discord_owner_dm,
    held_discord_dm,
    poll_owner_notices_once,
)
from daimon.core.pending_carry_over_sweep import sweep_stale_pending_carry_overs
from daimon.core.pending_file_sweeper import sweep_pending_file_deletes
from daimon.core.process_owner import HardExit, close_engine
from daimon.core.promo_settlement import settle_promo_credit
from daimon.core.provider_routine import admit_provider_routine, run_provider_routine
from daimon.core.purge import sweep_privacy_session_deletes
from daimon.core.retention import sweep as retention_sweep
from daimon.core.runtime_health import current_turn_counts, runtime_health
from daimon.core.scheduler import (
    FireFn,
    OwnerNotifier,
    RoutineDispatcher,
    RoutineFireStore,
    drain_owner_notices,
    run_one_tick,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.session_compat import valid_unavailable_repo_urls
from daimon.core.session_mutation import session_mutation_fence
from daimon.core.session_ports_compat import retrieve_session_record, session_scope
from daimon.core.skill_sync.resync_queue import drain_github_push_resync_queue
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.slack_event_dedup_sweep import sweep_expired_slack_event_dedup
from daimon.core.stores import (
    company_data_calls,
    company_data_changes,
    erasure_work,
    file_grants,
    write_proofs,
)
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.domain import RoutineRow, TenantRow, ThreadSessionRow
from daimon.core.stores.file_uploads import ROUTINE_OUTPUT_TITLE, delete_uploads
from daimon.core.stores.github_connect import delete_expired_flows
from daimon.core.stores.github_issued_tokens import (
    LiveMcpAppSession,
    close_expired_tokens,
    closed_app_session_for_id,
    decrypt_issued_token,
    finish_headless_app_session,
    list_closed_app_sessions,
    list_live_app_session_ids,
    list_live_app_sessions,
    list_live_mcp_app_sessions,
    list_session_tokens,
    mark_headless_app_session_closed,
    mark_revoked,
    recheck_token_revoke_due,
    record_revoke_attempt,
    select_abandoned_pending_tokens,
    select_due_superseded_tokens,
    select_stale_tokens,
    session_token_needs_rotation,
    tokens_wider,
    touch_running_mcp_app_session,
)
from daimon.core.stores.github_router_sessions import close_for_ma_session
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.mux_state import database_clock
from daimon.core.stores.routines import (
    record_result,
    update_routine_agent_id,
)
from daimon.core.stores.secret_shares import clear_lapsed_shares
from daimon.core.stores.security_audit import append_github_token_event
from daimon.core.stores.thread_sessions import mark_dead, record_app_token_refresh
from daimon.core.stores.worker_ownership import (
    OWNER_HARD_EXIT_S,
    OWNER_PROBE_INTERVAL_S,
    OWNER_PROBE_TIMEOUT_S,
    OWNER_RETRY_BUDGET_S,
)
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn_card_intent_sweep import sweep_retired_turn_card_intents
from daimon.core.usage_sweep import sweep_headless_usage
from daimon.core.wizard_sweep import sweep_expired_wizard_sessions
from daimon.core.workflows import waits as workflow_waits
from daimon.core.workflows.action_step import ActionStepExecutor
from daimon.core.workflows.agent_step import AgentStepExecutor, session_files, skill_text
from daimon.core.workflows.always_allow import always_allow
from daimon.core.workflows.call_step import WorkflowStepExecutor
from daimon.core.workflows.code_step import CodeStepExecutor
from daimon.core.workflows.code_worker import ManagedCodeWorker
from daimon.core.workflows.post_step import PostStepExecutor
from daimon.core.workflows.tool_client import McpPollClient, McpToolClient
from mux.errors import ScopeViolation
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)


@scheduler_step
async def _run_one_tick_step(
    *,
    now: datetime,
    sm: async_sessionmaker[AsyncSession],
    fire: FireFn,
    max_age: timedelta,
    max_concurrent_fires: int,
    dispatch_timeout_s: float,
    dispatcher: RoutineDispatcher | None = None,
    wait_for_completion: bool = False,
    notify_owner: OwnerNotifier | None = None,
) -> None:
    """Run the routine claim and dispatch step behind the shared boundary.

    `run_one_tick` opens its transaction outside its own catches, so a database
    error on connect or commit would otherwise end every loop.
    """
    await run_one_tick(
        now=now,
        sm=sm,
        fire=fire,
        max_age=max_age,
        max_concurrent_fires=max_concurrent_fires,
        dispatch_timeout_s=dispatch_timeout_s,
        dispatcher=dispatcher,
        wait_for_completion=wait_for_completion,
        notify_owner=notify_owner,
    )


@scheduler_step
async def _sweep_compute(compute: ComputeSessions) -> None:
    # Cleanup is independent of launch enablement and user routines.
    if not compute.settings.deployment_id or not compute.settings.provider_configured:
        return
    try:
        await compute.reconcile()
    except Exception:
        log.warning("compute.sweep_retry")


@scheduler_step
async def _poll_compute_tasks(compute: ComputeSessions) -> None:
    # Background commands are read and reported even if new launches are disabled.
    if not compute.settings.deployment_id or compute.settings.session_auth_key is None:
        return
    try:
        await compute.poll_tasks()
    except Exception:
        log.warning("compute.task_poll_retry")


async def _acquire_advisory_lock(engine: AsyncEngine, key: int) -> AsyncConnection | None:
    """Return the checked-out lock holder. Pool check-in can leave the lock held."""
    conn = await engine.connect()
    try:
        result = await conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": key})
        got = result.scalar_one()
        # The lock is session-scoped and survives the commit. Leaving the
        # autobegun transaction open would hold a snapshot for the process
        # lifetime and block every CREATE INDEX CONCURRENTLY in migrations.
        await conn.commit()
    except (Exception, asyncio.CancelledError):
        # A failed statement or commit can leave a session lock in the pool.
        try:
            await conn.invalidate()
        finally:
            await conn.close()
        raise
    if not got:
        await conn.close()
        return None
    return conn


async def _holds_scheduler_lock(
    connection: AsyncConnection, key: int, *, require_live: Callable[[], object] | None = None
) -> bool:
    if connection.closed or connection.invalidated:
        return False
    held = await connection.scalar(
        text("""
            SELECT EXISTS (
                SELECT 1
                FROM pg_locks
                WHERE locktype = 'advisory'
                  AND granted
                  AND mode = 'ExclusiveLock'
                  AND pid = pg_backend_pid()
                  AND database = (
                      SELECT oid FROM pg_database
                      WHERE datname = current_database()
                  )
                  AND classid = CAST(:upper AS oid)
                  AND objid = CAST(:lower AS oid)
                  AND objsubid = 1
            )
        """),
        {"upper": (key >> 32) & 0xFFFFFFFF, "lower": key & 0xFFFFFFFF},
    )
    # A failed or cancelled command leaves a suspect socket. Its owner
    # discards it instead of sending a rollback to the same socket.
    if require_live is not None:
        require_live()
    await connection.rollback()
    return held is True


_SCHEDULER_LOCK_CHECK_BUDGET_S = OWNER_PROBE_TIMEOUT_S + OWNER_RETRY_BUDGET_S
# For the closing steps of a stop: direct messages and agent chats have 60 s each and owner
# notices 30, one after the other, and the rest is for what closes after them.
_CLOSE_LIMIT_S = 200.0


class _SchedulerLockLost(RuntimeError):
    """The original scheduler session can no longer be trusted."""


class _SchedulerLock:
    """Watch one physical session and serialize its ownership checks."""

    def __init__(
        self,
        connection: AsyncConnection,
        key: int,
        *,
        on_lost: Callable[[], None] | None = None,
    ) -> None:
        self.connection = connection
        self.key = key
        self.raw: asyncpg.Connection | None = None
        self.lost = asyncio.Event()
        self._use_connection = asyncio.Lock()
        self._discard = False
        self._on_lost = on_lost

    async def watch(self) -> None:
        raw = (await self.connection.get_raw_connection()).driver_connection
        if not isinstance(raw, asyncpg.Connection):
            raise self._lose("missing_driver")
        self.raw = raw
        raw.add_termination_listener(self.on_disconnect)  # pyright: ignore[reportUnknownMemberType]
        self.require_live()

    def on_disconnect(self, _raw: object) -> None:
        self._lose("session_terminated")

    def _lose(self, reason: str, error: Exception | None = None) -> _SchedulerLockLost:
        if not self.lost.is_set():
            self.lost.set()
            if self._on_lost is not None:
                self._on_lost()
            # Last: a log whose reader hangs blocks, and one whose reader is gone raises.
            with contextlib.suppress(Exception):
                log.error(
                    "scheduler.lock.lost",
                    reason=reason,
                    error_type=type(error).__name__ if error is not None else None,
                )
        return _SchedulerLockLost(reason)

    def require_live(self) -> asyncpg.Connection:
        if self.lost.is_set():
            raise _SchedulerLockLost("session_lost")
        if (
            self._discard
            or self.raw is None
            or self.raw.is_closed()
            or self.connection.closed
            or self.connection.invalidated
        ):
            raise self._lose("session_closed")
        return self.raw

    @contextlib.asynccontextmanager
    async def _checked_connection(
        self,
    ) -> AsyncIterator[tuple[asyncpg.Connection, Callable[[], asyncpg.Connection]]]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _SCHEDULER_LOCK_CHECK_BUDGET_S

        def check() -> asyncpg.Connection:
            if loop.time() >= deadline:
                raise TimeoutError
            return self.require_live()

        # Report expiry even if the driver stalls while handling cancellation.
        timer = loop.call_at(deadline, self._lose, "probe_timeout", TimeoutError())
        try:
            async with asyncio.timeout_at(deadline), self._use_connection:
                raw = check()
                try:
                    yield raw, check
                except asyncio.CancelledError:
                    # Cancellation while waiting for the lock has no effect on
                    # the owner. Cancellation inside a command does.
                    self._discard = True
                    raise
                check()
        except TimeoutError as error:
            raise self._lose("probe_timeout", error) from None
        except _SchedulerLockLost:
            raise
        except Exception as error:
            raise self._lose("probe_failed", error) from None
        finally:
            timer.cancel()

    async def probe(self) -> None:
        async with self._checked_connection() as (raw, _):
            # One command gets the full budget. At five seconds it can still
            # complete on the original connection.
            await raw.fetchval("SELECT 1")  # pyright: ignore[reportUnknownMemberType]

    async def verify_holder(self) -> None:
        async with self._checked_connection() as (_, check):
            if not await _holds_scheduler_lock(self.connection, self.key, require_live=check):
                raise self._lose("lock_missing")

    async def release(self) -> None:
        raw, connection = self.raw, self.connection
        if raw is not None:
            raw.remove_termination_listener(self.on_disconnect)  # pyright: ignore[reportUnknownMemberType]

        try:
            if (
                raw is not None
                and not self.lost.is_set()
                and not self._discard
                and not raw.is_closed()
                and not connection.invalidated
                and not connection.closed
            ):
                async with asyncio.timeout(OWNER_PROBE_TIMEOUT_S):
                    unlocked = await connection.scalar(
                        text("SELECT pg_advisory_unlock(:key)"), {"key": self.key}
                    )
                    if unlocked is True:
                        await connection.close()
                        return
                log.error("scheduler.erasure_cleanup_failed")
        except Exception:
            log.error("scheduler.erasure_cleanup_failed")
        finally:
            # Break the physical session before handing a suspect connection
            # back. Invalidation clears the pool entry and SQLAlchemy state.
            if not connection.closed:
                try:
                    if raw is not None and not raw.is_closed():
                        raw.terminate()
                except Exception:
                    log.error("scheduler.erasure_cleanup_failed")
                deadline = asyncio.get_running_loop().time() + OWNER_PROBE_TIMEOUT_S
                try:
                    async with asyncio.timeout_at(deadline):
                        await connection.invalidate()
                except Exception:
                    log.error("scheduler.erasure_cleanup_failed")
                if connection.invalidated or (raw is not None and raw.is_closed()):
                    try:
                        async with asyncio.timeout_at(deadline):
                            await connection.close()
                    except Exception:
                        log.error("scheduler.erasure_cleanup_failed")


async def _dm_open(
    session: AsyncSession, settings: Settings, *, tenant_id: uuid.UUID, platform: str, owner: str
) -> bool:
    """Whether a routine may DM its owner: Discord, routine DMs on, owner allowed."""
    return (
        platform == "discord"
        and env_admits(settings.direct_message_policies, tenant_id, owner)
        and await dm_enabled(session, tenant_id=tenant_id)
    )


async def _owner_granted(
    sm: async_sessionmaker[AsyncSession],
    resolver: MembershipResolver | None,
    *,
    tenant: TenantRow,
    agent_name: str,
    owner: str,
) -> bool:
    """The agent's DM grant admits the owner, by their current server roles."""
    return await sender_admits(
        sm,
        tenant_id=tenant.id,
        agent_name=agent_name,
        user_id=owner,
        groups=roles_by_membership(resolver, tenant_id=tenant.id, guild_id=tenant.external_id),
    )


def _fire_deps(
    *,
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    deployment_default: DeploymentDefault,
    resolver_cache: ResolverCache,
    membership_resolver: MembershipResolver | None = None,
    billing_config: BillingConfig | None = None,
    dm_turn_deps: TurnDeps | None = None,
    send_dm: Callable[[str, str, str], Awaitable[None]] | None = None,
) -> Callable[[], FireDeps]:
    """The `FireDeps` a fire's turn runs with; the runtime clients are this module's names,
    read at fire time."""

    membership_resolver = membership_resolver or (
        DiscordRestMembershipResolver(settings.discord.bot_token.get_secret_value())
        if settings.discord is not None
        else None
    )

    if send_dm is None and settings.discord is not None:
        send_dm = functools.partial(
            send_discord_error_dm, settings.discord.bot_token.get_secret_value()
        )

    turn_deps: list[TurnDeps] = [] if dm_turn_deps is None else [dm_turn_deps]

    def _turn_deps() -> TurnDeps:
        """The ordinary turn dependencies a DM routine runs with, built on first use."""
        if not turn_deps:
            turn_deps.append(
                replace(
                    build_turn_deps(
                        settings,
                        client,
                        sm,
                        deployment_default=deployment_default,
                        resolver_cache=resolver_cache,
                        billing_config=billing_config,
                    ),
                    membership_resolver=membership_resolver,
                )
            )
        return turn_deps[0]

    def deps() -> FireDeps:
        return FireDeps(
            client=client,
            sm=sm,
            settings=settings,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            membership_resolver=membership_resolver,
            turn_deps=_turn_deps,
            send_dm=send_dm,
            dm_open=_dm_open,
            owner_granted=_owner_granted,
            run_turn=run_turn,
            run_dm_routine=run_dm_routine,
            resolve_agent=resolve_agent,
            resolve_environment=resolve_environment,
            retrieve_agent=retrieve_agent,
            reconcile_tenant_defaults=reconcile_tenant_defaults,
            get_or_create_platform_principal=get_or_create_platform_principal,
            bot_access_wait_on=bot_access_wait_on,
            bot_access_blocked=bot_access_blocked,
            retrieve_agent_cached=retrieve_agent_cached,
            open_discord_dm=open_discord_dm,
            admit_provider_routine=admit_provider_routine,
            run_provider_routine=run_provider_routine,
        )

    return deps


async def _build_fire(
    *,
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    deployment_default: DeploymentDefault,
    resolver_cache: ResolverCache,
    membership_resolver: MembershipResolver | None = None,
    billing_config: BillingConfig | None = None,
    dm_turn_deps: TurnDeps | None = None,
    send_dm: Callable[[str, str, str], Awaitable[None]] | None = None,
    notify_owner: OwnerNotifier | None = None,
) -> FireFn:
    """Construct the per-row ``fire`` callable consumed by ``run_one_tick``.

    Each fire runs `fire_turn` over a `RoutineFireStore` for the claimed row.
    Errors propagate out of this callable into the guarded gather member's
    named error boundary, which records ``last_error``.
    """
    deps = _fire_deps(
        client=client,
        sm=sm,
        settings=settings,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        membership_resolver=membership_resolver,
        billing_config=billing_config,
        dm_turn_deps=dm_turn_deps,
        send_dm=send_dm,
    )

    async def _fire(row: RoutineRow) -> None:
        store = RoutineFireStore(
            sm, row, notify_owner, record=record_result, heal=update_routine_agent_id
        )
        await fire_turn(routine_subject(row), store, deps())

    return _fire


@scheduler_step
async def _reattach_agent_chats(chats: AgentChats, *, wait: bool = False) -> None:
    """Go on with the agent chat turns whose process stopped, and the follow-ups queued
    behind them, which otherwise wait for someone to read their conversation; with `wait`
    (`--once`), until they end."""
    await chats.reattach_stale()
    if wait:
        await chats.wait()


@scheduler_step
async def _drain_pending_usage(
    sm: async_sessionmaker[AsyncSession], *, markup: Decimal, openai_project: str | None
) -> None:
    """Re-read late OpenAI and self-hosted usage, then settle pending usage of profiles
    with no infrastructure charge; failures retry on the next scheduler tick (an applied
    row is never applied twice)."""
    from daimon.core.turn.openai_late_usage import DURABLE_REREADS
    from daimon.core.turn.selfhosted_late_usage import SELFHOSTED_REREADS
    from daimon.core.usage_outbox_drain import drain_pending_usage

    try:
        await DURABLE_REREADS.run(
            sm, markup=markup, now=datetime.now(UTC), openai_project=openai_project
        )
    except Exception:
        log.exception("scheduler.late_usage_reread.failed")
    try:
        await SELFHOSTED_REREADS.run(sm, markup=markup, now=datetime.now(UTC))
    except Exception:
        log.exception("scheduler.selfhosted_usage_reread.failed")
    try:
        await drain_pending_usage(sm, markup=markup)
    except Exception:
        log.exception("scheduler.pending_usage_drain.failed")


@scheduler_step
async def _sweep_pending_files(
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    legacy_anthropic: AsyncAnthropic | None = None,
) -> None:
    """Drain the Files-API TTL queue once. Boundary catch: a sweep failure must
    not kill the scheduler loop — the failing rows stay queued for the next tick.

    Running every tick is fine: the sweeper no-ops when nothing is due.
    """
    try:
        await sweep_pending_file_deletes(
            client, sm, now=datetime.now(UTC), legacy_anthropic=legacy_anthropic
        )
    except anthropic.APIError as error:
        log.exception("scheduler.sweep.failed", causes=backend_refusal_causes(error))


@scheduler_step
async def _sweep_privacy_deletes(
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> None:
    """Retry failed account erasures and retired tenants' upstream cleanup."""
    try:
        await sweep_privacy_session_deletes(
            client,
            sm,
            legacy_anthropic=legacy_anthropic,
            openai_project=settings.channel_openai_project,
        )
    except Exception:
        log.exception("scheduler.privacy_delete_sweep.failed")
    try:
        await tenant_retirement.sweep(client, sm, settings, legacy_anthropic=legacy_anthropic)
    except Exception:
        log.exception("scheduler.tenant_retirement_sweep.failed")


@scheduler_step
async def _sweep_headless_usage(
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    markup: Decimal,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> None:
    """Settle the headless sends nobody polled to the end, once. Boundary catch:
    a failure must not kill the scheduler — idempotent recording means the next
    pass re-reads and records anything missed.
    """
    try:
        await sweep_headless_usage(client, sm, markup=markup, legacy_anthropic=legacy_anthropic)
    except (anthropic.APIError, SQLAlchemyError) as error:
        # Named boundary: a sweep failure (upstream MA error OR a DB write that
        # trips a constraint, e.g. a stray foreign-tenant session) must not kill
        # the sweep loop. Idempotent recording means the next pass retries.
        log.exception("scheduler.usage_sweep.failed", causes=backend_refusal_causes(error))


@scheduler_step
async def _send_held_owner_notices(
    sm: async_sessionmaker[AsyncSession], discord_dm: OwnerDm | None
) -> None:
    """Tell the Discord owners of runs an update cut short, held while the last scheduler
    stopped; Slack and Teams adapters send their own (`owner_notices._HELD`). `discord_dm`
    asks again whether Daimon may DM the owner (`held_discord_dm`)."""
    if discord_dm is not None:
        await poll_owner_notices_once(sm, platform="discord", send=discord_dm)


@scheduler_step
async def _sweep_github_reviews(github_reviews: ReviewRunner | None, *, wait: bool = False) -> None:
    """Start the reviews and questions asked on GitHub; each runs in its own task. With
    `wait` (`--once`), until they end."""
    if github_reviews is not None:
        await github_reviews.sweep()
        if wait:
            await github_reviews.wait()


@scheduler_step
async def _sweep_long_jobs(long_jobs: LongJobExecutor) -> None:
    """Claim and start due long jobs; database errors retry on the next tick."""
    try:
        await long_jobs.sweep()
    except SQLAlchemyError:
        log.exception("scheduler.long_jobs_sweep.failed")


@scheduler_step
async def _sweep_wizard_sessions(sm: async_sessionmaker[AsyncSession]) -> None:
    """Abandon expired open wizard_session rows once. Boundary catch: a sweep
    failure must not kill the scheduler loop — the next tick retries.

    No `anthropic.APIError` in the catch: this sweep makes no upstream call.
    """
    try:
        await sweep_expired_wizard_sessions(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.wizard_sweep.failed")


@scheduler_step
async def _sweep_secret_shares(sm: async_sessionmaker[AsyncSession]) -> None:
    """Delete shared-secret values past their day, revealed or not, so none outlives it.
    Boundary catch: a sweep failure must not kill the scheduler loop; the next tick retries.
    """
    try:
        async with sm.begin() as session:
            cleared = await clear_lapsed_shares(session, now=datetime.now(UTC))
        log.info("secret_share_sweep.cleared", count=cleared)
    except SQLAlchemyError:
        log.exception("scheduler.secret_share_sweep.failed")


@scheduler_step
async def _sweep_slack_event_dedup(sm: async_sessionmaker[AsyncSession]) -> None:
    """Prune aged slack_event_dedup rows once. Boundary catch: a sweep
    failure must not kill the scheduler loop — the next tick retries.

    No `anthropic.APIError` in the catch: this sweep makes no upstream call.
    """
    try:
        await sweep_expired_slack_event_dedup(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.slack_event_dedup_sweep.failed")


@scheduler_step
async def _sweep_pending_carry_overs(sm: async_sessionmaker[AsyncSession]) -> None:
    """Drop framing no session was sent within a week; database errors retry next tick."""
    try:
        await sweep_stale_pending_carry_overs(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.pending_carry_over_sweep.failed")


@scheduler_step
async def _sweep_company_data_changes(
    sm: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """Count changes that ended as calls, then drop their values; errors retry on the next tick."""
    try:
        async with sm.begin() as session:
            await company_data_calls.add_confirmed_changes(
                session, keep_days=settings.retention.company_data_calls_days
            )
            await company_data_changes.sweep(session)
    except SQLAlchemyError:
        log.exception("scheduler.company_data_change_sweep.failed")


@scheduler_step
async def _sweep_file_grants(sm: async_sessionmaker[AsyncSession]) -> None:
    """End permissions to edit a file that ran out; database errors retry on the next tick."""
    try:
        async with sm.begin() as session:
            await file_grants.sweep(session)
    except SQLAlchemyError:
        log.exception("scheduler.file_grant_sweep.failed")


async def _sweep_write_proofs(sm: async_sessionmaker[AsyncSession]) -> bool:
    """Report whether recovery finished so a single-pass run can signal skips."""
    skipped = await write_proofs.sweep(sm, clock=database_clock)
    if skipped:
        log.warning("scheduler.write_proof_sweep_incomplete", skipped=skipped)
    return skipped == 0


@scheduler_step
async def _sweep_retired_turn_card_intents(
    sm: async_sessionmaker[AsyncSession],
) -> None:
    """Prune old retired card intents; database errors retry on the next tick."""
    try:
        await sweep_retired_turn_card_intents(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.turn_card_intent_sweep.failed")


@scheduler_step
async def _sweep_hub_oauth_kv(sm: async_sessionmaker[AsyncSession]) -> None:
    """Prune expired hub login rows once. Boundary catch: a sweep failure
    must not kill the scheduler loop; the next tick retries. No upstream call.
    """
    try:
        await sweep_expired_hub_oauth_kv(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.hub_oauth_kv_sweep.failed")


@scheduler_step
async def _sweep_lead_intake(sm: async_sessionmaker[AsyncSession]) -> None:
    """Erase expired lead content independently of mailbox activity."""
    from daimon.core.stores.lead_intake import purge_expired

    try:
        async with sm.begin() as session:
            await purge_expired(session, datetime.now(UTC))
    except SQLAlchemyError:
        log.error("scheduler.lead_retention_failed")


@scheduler_step
async def _sweep_mcp_tokens(sm: async_sessionmaker[AsyncSession]) -> None:
    """Bound ephemeral credential history without pruning operator/external keys."""
    from daimon.core.admin_actions import BILLING_PANEL_TOKEN_LABEL
    from daimon.core.mcp_auth import (
        CHAT_TOKEN_LABEL_PREFIX,
        DOOR_TOKEN_LABEL_PREFIX,
        EPHEMERAL_TOKEN_RETENTION,
        HELD_CHAT_TOKEN_LABEL_PREFIX,
        HELD_RECEIVER_SESSION_TOKEN_LABEL_PREFIX,
        INTERNAL_TOKEN_LABEL_PREFIX,
        RECEIVER_SESSION_TOKEN_LABEL_PREFIX,
    )
    from daimon.core.stores.mcp_tokens import prune_expired_ephemeral_tokens

    try:
        async with sm.begin() as session:
            await prune_expired_ephemeral_tokens(
                session,
                expires_before=datetime.now(UTC) - EPHEMERAL_TOKEN_RETENTION,
                chat_label_prefixes=(
                    CHAT_TOKEN_LABEL_PREFIX,
                    DOOR_TOKEN_LABEL_PREFIX,
                    HELD_CHAT_TOKEN_LABEL_PREFIX,
                    HELD_RECEIVER_SESSION_TOKEN_LABEL_PREFIX,
                    INTERNAL_TOKEN_LABEL_PREFIX,
                    RECEIVER_SESSION_TOKEN_LABEL_PREFIX,
                ),
                panel_label=BILLING_PANEL_TOKEN_LABEL,
            )
    except SQLAlchemyError:
        log.exception("scheduler.mcp_token_sweep.failed")


@scheduler_step
async def _sweep_github_connect_flows(sm: async_sessionmaker[AsyncSession]) -> None:
    """Discard expired encrypted GitHub browser-flow tokens."""
    try:
        async with sm.begin() as session:
            await delete_expired_flows(session, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.github_connect_flow_sweep.failed")


@scheduler_step
async def _resume_github_requests(
    sm: async_sessionmaker[AsyncSession], settings: Settings, fernet: MultiFernet | None
) -> None:
    await github_requests_resume.resume_github_requests(sm, settings, fernet)


# A provider routine's staged files outlive a missed delivery by this much:
# a later fire replaces the outbox entry and leaves its files behind.
_ROUTINE_OUTPUT_RETENTION = timedelta(days=7)


@scheduler_step
async def _sweep_routine_outputs(sm: async_sessionmaker[AsyncSession]) -> None:
    """Drop provider routine files that no delivery took."""
    try:
        async with sm.begin() as session:
            await delete_uploads(
                session,
                title=ROUTINE_OUTPUT_TITLE,
                created_before=datetime.now(UTC) - _ROUTINE_OUTPUT_RETENTION,
            )
    except SQLAlchemyError:
        log.exception("scheduler.routine_output_sweep.failed")


# How often to look for closed GitHub token rows. Each run scans the table, and
# about 3,000 rows close a day, so a tick every 30 seconds would only repeat it.
_GITHUB_TOKEN_PRUNE_INTERVAL = timedelta(minutes=10)
# Start of the last run, under one key so the module needs no `global`.
_last_github_token_prune: dict[str, datetime] = {}


@scheduler_step
async def _sweep_github_issued_tokens(
    sm: async_sessionmaker[AsyncSession], *, now: datetime | None = None
) -> None:
    """Delete closed GitHub token rows at most once per interval. Boundary catch:
    a sweep failure must not kill the scheduler loop. A failed run waits out the
    interval too, so a database fault is logged once per interval, not per tick.

    No GitHub call: only revoked and never-stored rows go, and nothing is
    revoked here.
    """
    current = now or datetime.now(UTC)
    last = _last_github_token_prune.get("started")
    if last is not None and current - last < _GITHUB_TOKEN_PRUNE_INTERVAL:
        return
    _last_github_token_prune["started"] = current
    try:
        await sweep_closed_github_issued_tokens(sm, now=current)
    except SQLAlchemyError:
        log.exception("scheduler.github_issued_token_sweep.failed")


# How often the loop asks which rules are due; each rule's own day is kept in the database.
_RETENTION_POLL = timedelta(minutes=10)
_last_retention_poll: dict[str, datetime] = {}


_SELFHOSTED_CATALOG_SWEEP_S = 60.0


@scheduler_step
async def _sweep_selfhosted_catalogs(sm: async_sessionmaker[AsyncSession]) -> None:
    """Refresh the self-hosted model catalogs that are due; a tenant's failure is logged there."""
    async with httpx.AsyncClient(timeout=30) as http:
        await selfhosted_models.refresh_due_catalogs(
            sm, http=http, environ=os.environ, now=datetime.now(UTC)
        )


@scheduler_step
async def _sweep_retention(
    sm: async_sessionmaker[AsyncSession], settings: Settings, *, now: datetime | None = None
) -> None:
    """Run the retention rules that are due. Boundary catch: a database failure is
    logged and the loop goes on; each rule's own failure is handled in the sweep."""
    current = now or datetime.now(UTC)
    last = _last_retention_poll.get("started")
    if last is not None and current - last < _RETENTION_POLL:
        return
    _last_retention_poll["started"] = current
    try:
        await retention_sweep(sm, settings, now=current)
    except SQLAlchemyError:
        log.exception("scheduler.retention.failed")


# Each run lists every vault, and live sessions once a relay vault is old enough.
# `run` seeds the time so a restart does not sweep at once.
_RELAY_VAULT_ARCHIVE_INTERVAL = timedelta(minutes=10)
_last_relay_vault_archive: dict[str, datetime] = {}


@scheduler_step
async def _archive_idle_relay_vaults(
    client: AsyncAnthropic, sm: async_sessionmaker[AsyncSession], *, now: datetime | None = None
) -> None:
    """Archive idle relay vaults and delete unbound shared ones, at most once per interval.
    Boundary catch: a failure must not kill the scheduler loop; the next run retries.
    """
    current = now or datetime.now(UTC)
    last = _last_relay_vault_archive.get("started")
    if last is not None and current - last < _RELAY_VAULT_ARCHIVE_INTERVAL:
        return
    _last_relay_vault_archive["started"] = current
    try:
        await archive_idle_relay_vaults(client, session_factory=sm, now=current)
    except (anthropic.APIError, ValueError) as error:
        log.exception("scheduler.relay_vault_archive.failed", causes=backend_refusal_causes(error))


def _never_stopping() -> bool:
    return False


#: One statement a tick; a backlog drains over the next ticks.
_EXPIRED_TOKEN_BATCH = 2000


# The three GitHub session steps end between two sessions once `stopping` is true:
# a token swap cut in the middle can leave a session without its GitHub access.
@scheduler_step
async def _sweep_github_app_tokens(
    sm: async_sessionmaker[AsyncSession],
    *,
    fernet: MultiFernet | None,
    stopping: Callable[[], bool] = _never_stopping,
) -> None:
    if fernet is None:
        return
    async with sm.begin() as session:
        closed = await close_expired_tokens(
            session, now=datetime.now(UTC), batch=_EXPIRED_TOKEN_BATCH
        )
    if closed:
        log.info("scheduler.github_tokens_expired.closed", count=closed)
    async with sm() as session:
        stale = await select_stale_tokens(session)
        stale.extend(await select_abandoned_pending_tokens(session))
        due_superseded = await select_due_superseded_tokens(session)
        stale.extend(due_superseded)
    stale = list({row.token_id: row for row in stale}.values())
    async with httpx.AsyncClient() as github:
        for candidate in stale:
            if stopping():
                return
            try:
                async with (
                    session_mutation_fence(sm, candidate.session_id, check=False),
                    sm.begin() as session,
                ):
                    checked = await recheck_token_revoke_due(
                        session, token_id=candidate.token_id, now=datetime.now(UTC)
                    )
                    if checked is None:
                        continue
                    row, naturally_expired = checked
                    if not naturally_expired:
                        token = decrypt_issued_token(row, fernet=fernet)
                        if token is None:
                            continue
                        try:
                            await revoke_token(github, token)
                        except httpx.HTTPError:
                            await record_revoke_attempt(session, token_id=row.token_id)
                            log.exception(
                                "scheduler.github_token_revoke.failed", token_id=str(row.token_id)
                            )
                            continue
                    await mark_revoked(session, token_id=row.token_id)
                    await append_github_token_event(
                        session,
                        tenant_id=row.tenant_id,
                        agent_id=row.agent_id,
                        account_id=row.requester_account_id,
                        kind="github_token_revoke",
                        outcome="allowed",
                        reason="stale access",
                        token_id=row.token_id,
                        session_id=row.session_id,
                        installation_id=row.installation_id,
                        repo_ids=row.repo_ids,
                        permissions=row.permissions,
                        expires_at=row.expires_at,
                        grant_versions=row.grant_versions,
                    )
            except SessionBusyError:
                # We could not acquire the session lock within its budget.
                # The token stays due. Continue with the other candidates.
                log.warning(
                    "scheduler.github_token_revoke.deferred",
                    token_id=str(candidate.token_id),
                    session_id=candidate.session_id,
                )


_last_app_access_checks: dict[str, datetime] = {}
# Session id -> (consecutive failures, earliest next attempt). A failing refresh
# mints fresh tokens each attempt, so retries back off from 1 to 30 minutes.
_app_refresh_failures: dict[str, tuple[int, datetime]] = {}
# MA session id -> why its refresh stopped. A session MA reports archived or gone is
# never refreshed again; the turn path replaces it on the next message. In memory
# only, so a restart gives each one more attempt before it is retired again.
_app_refresh_retired: dict[str, str] = {}
_REFRESH_BACKOFF_START = timedelta(minutes=1)
_REFRESH_BACKOFF_MAX = timedelta(minutes=30)
# A refresh is due 15 minutes before the token expires. Backoff attempts land at
# 0, 1, 3, 7 and 15 minutes, so the fifth consecutive failure means the old token
# is about to expire. Until then a GitHub mint outage is retried quietly (WARNING);
# from then on it is an ERROR, so a real outage or broken session still alerts.
_REFRESH_DEFERRED_FAILURES = 4
# A turn running continuously for longer than this is treated as abandoned and
# stops renewing its tokens. Mapped turns use active_turn_started_at; MCP
# sessions use when the scheduler first saw MA report them running.
_ACTIVE_TURN_REFRESH_CAP = timedelta(hours=12)
_mcp_running_since: dict[str, datetime] = {}


def _refresh_backing_off(session_id: str, now: datetime) -> bool:
    failure = _app_refresh_failures.get(session_id)
    return failure is not None and failure[1] > now


def _record_refresh_failure(session_id: str, now: datetime) -> None:
    count = _app_refresh_failures.get(session_id, (0, now))[0] + 1
    delay = min(_REFRESH_BACKOFF_START * 2 ** min(count - 1, 5), _REFRESH_BACKOFF_MAX)
    _app_refresh_failures[session_id] = (count, now + delay)


# With this little life left on the current token, a mint outage is no longer
# something to wait out. The count above resets when the scheduler restarts, so
# the token's own expiry (persisted) is the second trigger.
_REFRESH_URGENT_MARGIN = timedelta(minutes=5)


def _is_transient_cause(error: BaseException) -> bool:
    """True when the wrapped cause is clearly a passing GitHub or network problem.

    `GitHubTokenMintUnavailable` wraps every mint failure, including a 401 and
    unknown bugs, so only a timeout, a network error, a 5xx or a 429 count.
    """
    seen: set[int] = set()
    cause = error.__cause__ or error.__context__
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if isinstance(cause, httpx.TransportError):
            return True
        if isinstance(cause, httpx.HTTPStatusError):
            status = cause.response.status_code
            return status == 429 or status >= 500
        cause = cause.__cause__ or cause.__context__
    return False


def _log_refresh_failure(
    event_prefix: str,
    session_id: str,
    error: Exception,
    *,
    expires_at: datetime | None,
    now: datetime,
    token_in_use: bool,
) -> None:
    """Log a failed refresh as `<prefix>.deferred` (WARNING) or `<prefix>.failed` (ERROR).

    Call it inside the `except` block, after `_record_refresh_failure`, so the
    traceback is attached and the failure count includes this failure. It defers
    only a transient mint outage, only while the session is inside its retry
    budget and, when something can use its token (``token_in_use``), the token
    is not about to expire. Used by the mapped-session loop
    (`scheduler.github_app_session_refresh`) and the MCP loop
    (`scheduler.github_mcp_app_session_refresh`).
    """
    failures = _app_refresh_failures[session_id][0]
    token_urgent = (
        token_in_use and expires_at is not None and expires_at <= now + _REFRESH_URGENT_MARGIN
    )
    if (
        isinstance(error, GitHubTokenMintUnavailable)
        and _is_transient_cause(error)
        and failures <= _REFRESH_DEFERRED_FAILURES
        and not token_urgent
    ):
        log.warning(
            f"{event_prefix}.deferred", session_id=session_id, consecutive_failures=failures
        )
        return
    log.exception(f"{event_prefix}.failed", session_id=session_id)


def _dead_session_refresh_reason(error: BaseException) -> str | None:
    """Name the failure when MA says the session is archived or gone, else None.

    Only these two messages count. Any other 400 or 404 (a vault or resource not
    found, say), auth, rate limit, server and network errors stay retryable.
    """
    message = str(error).lower()
    if isinstance(error, anthropic.BadRequestError) and "archived session" in message:
        return "session_archived"
    if isinstance(error, anthropic.NotFoundError) and "session not found" in message:
        return "session_not_found"
    return None


async def _ma_session_confirmed_gone(
    anthropic_client: AsyncAnthropic, mapping: ThreadSessionRow, session_id: str
) -> bool:
    """True only when MA itself shows the session archived, terminated or missing."""
    try:
        record = await retrieve_session_record(
            anthropic_client,
            session_id,
            scope=session_scope(
                tenant_id=mapping.tenant_id,
                account_id=mapping.account_id,
                call_site="scheduler:refresh_github_app_sessions",
            ),
        )
    except anthropic.NotFoundError:
        return True
    except Exception:
        return False
    return record.archived_at is not None or record.status == "terminated"


async def _retire_mcp_app_session(
    anthropic_client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    item: LiveMcpAppSession,
    *,
    fernet: MultiFernet,
) -> None:
    scope = session_scope(
        tenant_id=item.tenant_id,
        account_id=item.account_id,
        call_site="scheduler:retire_mcp_app_session",
    )
    # Local revocation first: the router bearer stops working before remote cleanup.
    async with sm.begin() as session:
        await close_for_ma_session(session, ma_session_id=item.session_id)
    await archive_session(anthropic_client, item.session_id, scope=scope)
    async with sm.begin() as session:
        await finish_headless_app_session(session, session_id=item.session_id)
    async with httpx.AsyncClient() as github:
        await revoke_session_tokens(sm, github, session_id=item.session_id, fernet=fernet)
    await archive_app_vault(anthropic_client, vault_id=item.vault_id, scope=scope)
    async with sm.begin() as session:
        await mark_headless_app_session_closed(session, session_id=item.session_id)


@scheduler_step
async def _refresh_github_app_sessions(
    anthropic_client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    fernet: MultiFernet | None,
    stopping: Callable[[], bool] = _never_stopping,
) -> None:
    """Keep the GitHub token of each running turn fresh, and narrow live tokens on access loss.

    A mapped session is only used by a turn, and a turn renews a token that is
    missing, revoked or 40 minutes old when it starts (`prepare_session_for_turn`).
    So an idle session's token is left to lapse: renewing every session ever
    created made one pass outgrow the token lifetime. An idle session that still
    holds an unexpired token keeps its access check. The clock is read per session
    because a pass can be long.
    """
    if fernet is None:
        return
    async with sm() as session:
        live = await list_live_app_sessions(session, refresh_at=datetime.now(UTC))
    for candidate in live:
        if stopping():
            return
        now = datetime.now(UTC)
        session_id = candidate.mapping.ma_session_id
        if session_id in _app_refresh_retired:
            continue
        active_turn = candidate.mapping.active_turn_message_id is not None
        holds_live_token = candidate.last_expires_at is not None and candidate.last_expires_at > now
        if not active_turn and not holds_live_token:
            continue
        due_for_expiry = candidate.expires_at is None or candidate.expires_at <= now + timedelta(
            minutes=15
        )
        last_check = _last_app_access_checks.get(session_id)
        due_for_access = last_check is None or last_check <= now - timedelta(minutes=5)
        if not due_for_expiry and not due_for_access:
            continue
        if _refresh_backing_off(session_id, now):
            continue
        try:
            async with session_mutation_fence(sm, session_id, check=False):
                # Turn start and finish take this fence too. Re-read the mapping
                # inside it so the active-turn decision can't go stale.
                async with sm() as session:
                    item = next(
                        iter(await list_live_app_sessions(session, session_id=session_id)), None
                    )
                if item is None:
                    continue
                snapshot = item.mapping.effective_config
                if snapshot is None or snapshot.vault_id is None:
                    continue
                active_turn = item.mapping.active_turn_message_id is not None
                started = item.mapping.active_turn_started_at
                if active_turn and (started is None or started <= now - _ACTIVE_TURN_REFRESH_CAP):
                    # An abandoned running turn cannot renew its tokens indefinitely.
                    continue
                desired_state = await effective_repo_state(
                    sm,
                    tenant_id=item.mapping.tenant_id,
                    agent_id=item.agent_id,
                    account_id=item.mapping.account_id,
                    config=settings.github_app,
                    fernet=fernet,
                    mounted_only=True,
                )
                valid_exclusions = valid_unavailable_repo_urls(snapshot, now=now)
                desired_urls, desired_permissions = desired_state.urls, desired_state.permissions
                comparable_urls = tuple(url for url in desired_urls if url not in valid_exclusions)
                # A session that ever had a refused repo, or still owes a notice, is
                # replaced at the turn boundary instead, which carries notice history.
                refusal_history = bool(
                    snapshot.unavailable_repos or snapshot.unavailable_notice_pending
                )
                if (
                    comparable_urls != snapshot.repo_urls
                    and not active_turn
                    and not refusal_history
                ):
                    scope = session_scope(
                        tenant_id=item.mapping.tenant_id,
                        account_id=item.mapping.account_id,
                        call_site="scheduler:refresh_github_app_sessions",
                    )
                    async with sm.begin() as session:
                        await close_for_ma_session(session, ma_session_id=session_id)
                    await archive_session(anthropic_client, session_id, scope=scope)
                    async with sm.begin() as session:
                        await mark_dead(session, id=item.mapping.id)
                    async with httpx.AsyncClient() as github:
                        await revoke_session_tokens(
                            sm, github, session_id=session_id, fernet=fernet
                        )
                    await archive_app_vault(
                        anthropic_client, vault_id=snapshot.vault_id, scope=scope
                    )
                    _app_refresh_failures.pop(session_id, None)
                    continue
                narrowed = tokens_wider(item.permissions_by_repo, desired_permissions)
                async with sm() as session:
                    changed_token = await session_token_needs_rotation(
                        session, session_id=session_id
                    )
                # Read inside the fence: a turn that just started may have renewed it.
                renew = active_turn and (
                    item.expires_at is None or item.expires_at <= now + timedelta(minutes=15)
                )
                if not renew and not narrowed and not changed_token:
                    _last_app_access_checks[session_id] = now
                    _app_refresh_failures.pop(session_id, None)
                    continue
                access = await rotate_live_app_tokens(
                    anthropic_client,
                    sm,
                    session_id=session_id,
                    tenant_id=item.mapping.tenant_id,
                    agent_id=item.agent_id,
                    account_id=item.mapping.account_id,
                    vault_id=snapshot.vault_id,
                    resource_ids=snapshot.repo_resource_ids,
                    unavailable_repos=snapshot.unavailable_repos,
                    config=settings.github_app,
                    fernet=fernet,
                    active_turn=active_turn,
                )
                async with sm.begin() as session:
                    await record_app_token_refresh(
                        session,
                        ma_session_id=session_id,
                        issued_at=int(now.timestamp()),
                        access=access,
                        now=now,
                    )
            _last_app_access_checks[session_id] = now
            _app_refresh_failures.pop(session_id, None)
        except Exception as error:
            _last_app_access_checks[session_id] = now
            reason = _dead_session_refresh_reason(error)
            if reason is not None and await _ma_session_confirmed_gone(
                anthropic_client, candidate.mapping, session_id
            ):
                _app_refresh_retired[session_id] = reason
                _app_refresh_failures.pop(session_id, None)
                log.info(
                    "scheduler.github_app_session_refresh.retired",
                    session_id=session_id,
                    reason=reason,
                )
                continue
            _record_refresh_failure(session_id, now)
            _log_refresh_failure(
                "scheduler.github_app_session_refresh",
                session_id,
                error,
                expires_at=candidate.expires_at,
                now=now,
                token_in_use=active_turn,
            )
    async with sm() as session:
        mcp_live = await list_live_mcp_app_sessions(
            session, now=datetime.now(UTC), include_expired=True
        )
    for candidate in mcp_live:
        if stopping():
            return
        now = datetime.now(UTC)
        try:
            async with session_mutation_fence(sm, candidate.session_id, check=False):
                # Continue and close use this fence too. Re-read after acquiring it.
                async with sm() as session:
                    current = next(
                        iter(
                            await list_live_mcp_app_sessions(
                                session,
                                now=datetime.now(UTC),
                                session_id=candidate.session_id,
                                include_expired=True,
                            )
                        ),
                        None,
                    )
                if current is None:
                    continue
                try:
                    observed = await retrieve_session_record(
                        anthropic_client,
                        current.session_id,
                        scope=session_scope(
                            tenant_id=current.tenant_id,
                            account_id=current.account_id,
                            call_site="scheduler:refresh_mcp_app_sessions",
                        ),
                    )
                except anthropic.NotFoundError:
                    async with sm.begin() as session:
                        await finish_headless_app_session(session, session_id=current.session_id)
                    continue
                active_turn = observed.status in ("running", "rescheduling")
                if observed.status not in ("idle", "running", "rescheduling"):
                    async with sm.begin() as session:
                        await finish_headless_app_session(session, session_id=current.session_id)
                    continue
                if not active_turn:
                    _mcp_running_since.pop(current.session_id, None)
                    if current.last_started_at <= now - timedelta(minutes=46):
                        continue
                else:
                    async with sm.begin() as session:
                        await touch_running_mcp_app_session(
                            session, session_id=current.session_id, now=datetime.now(UTC)
                        )
                    running_since = _mcp_running_since.setdefault(current.session_id, now)
                    if running_since <= now - _ACTIVE_TURN_REFRESH_CAP:
                        # An abandoned running turn cannot renew its tokens indefinitely.
                        continue
                if current.account_id is None:
                    if active_turn:
                        continue
                    await _retire_mcp_app_session(anthropic_client, sm, current, fernet=fernet)
                    continue
                due_for_expiry = (
                    current.expires_at is None or current.expires_at <= now + timedelta(minutes=15)
                )
                last_check = _last_app_access_checks.get(current.session_id)
                due_for_access = last_check is None or last_check <= now - timedelta(minutes=5)
                if not due_for_expiry and not due_for_access:
                    continue
                if _refresh_backing_off(current.session_id, now):
                    continue
                desired_state = await effective_repo_state(
                    sm,
                    tenant_id=current.tenant_id,
                    agent_id=current.agent_id,
                    account_id=current.account_id,
                    config=settings.github_app,
                    fernet=fernet,
                    mounted_only=True,
                )
                desired_urls, desired_permissions = desired_state.urls, desired_state.permissions
                if desired_urls != current.repo_urls and not active_turn:
                    await _retire_mcp_app_session(anthropic_client, sm, current, fernet=fernet)
                    continue
                narrowed = tokens_wider(current.permissions_by_repo, desired_permissions)
                async with sm() as session:
                    changed_token = await session_token_needs_rotation(
                        session, session_id=current.session_id
                    )
                if not due_for_expiry and not narrowed and not changed_token:
                    _last_app_access_checks[current.session_id] = now
                    _app_refresh_failures.pop(current.session_id, None)
                    continue
                access = None
                if current.expires_at is not None or current.repo_urls or desired_permissions:
                    access = await rotate_live_app_tokens(
                        anthropic_client,
                        sm,
                        session_id=current.session_id,
                        tenant_id=current.tenant_id,
                        agent_id=current.agent_id,
                        account_id=current.account_id,
                        vault_id=current.vault_id,
                        resource_ids=current.repo_resource_ids,
                        config=settings.github_app,
                        fernet=fernet,
                        active_turn=active_turn,
                    )
                _last_app_access_checks[current.session_id] = now
                if access is not None and access.excluded_repo_urls:
                    _record_refresh_failure(current.session_id, now)
                else:
                    _app_refresh_failures.pop(current.session_id, None)
        except Exception as error:
            _last_app_access_checks[candidate.session_id] = now
            _record_refresh_failure(candidate.session_id, now)
            _log_refresh_failure(
                "scheduler.github_mcp_app_session_refresh",
                candidate.session_id,
                error,
                expires_at=candidate.expires_at,
                now=now,
                # An MCP session renews only while running or just after a
                # start, when a client can still continue it.
                token_in_use=True,
            )
    # Drop state for sessions that died or closed since the last sweep.
    async with sm() as session:
        tracked = await list_live_app_session_ids(session)
        tracked.update(
            item.session_id
            for item in await list_live_mcp_app_sessions(
                session, now=datetime.now(UTC), include_expired=True
            )
        )
    for state in (
        _last_app_access_checks,
        _app_refresh_failures,
        _app_refresh_retired,
        _mcp_running_since,
    ):
        for session_id in set(state) - tracked:
            del state[session_id]


@scheduler_step
async def _close_github_app_sessions(
    anthropic_client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    fernet: MultiFernet | None,
    stopping: Callable[[], bool] = _never_stopping,
) -> None:
    async with sm() as session:
        closed = await list_closed_app_sessions(session, now=datetime.now(UTC))
    async with httpx.AsyncClient() as github:
        for item in closed:
            if stopping():
                return
            try:
                async with session_mutation_fence(sm, item.session_id, check=False):
                    async with sm() as session:
                        current = await closed_app_session_for_id(
                            session, session_id=item.session_id, now=datetime.now(UTC)
                        )
                    if current is None:
                        continue
                    if current.tenant_id is None:
                        raise ScopeViolation(item.session_id, "closed app session has no tenant")
                    scope = session_scope(
                        tenant_id=current.tenant_id,
                        account_id=current.account_id,
                        call_site="scheduler:close_github_app_sessions",
                    )
                    if current.is_mcp:
                        try:
                            observed = await retrieve_session_record(
                                anthropic_client, item.session_id, scope=scope
                            )
                        except anthropic.NotFoundError:
                            observed = None
                        except Exception:
                            # Unknown upstream state must not destroy a running turn.
                            continue
                        if observed is not None and observed.status in ("running", "rescheduling"):
                            async with sm.begin() as session:
                                await touch_running_mcp_app_session(
                                    session, session_id=item.session_id, now=datetime.now(UTC)
                                )
                            continue
                    if fernet is None:
                        async with sm() as session:
                            if await list_session_tokens(session, session_id=item.session_id):
                                continue
                    else:
                        await revoke_session_tokens(
                            sm, github, session_id=item.session_id, fernet=fernet
                        )
                    if current.vault_id is not None:
                        await archive_app_vault(
                            anthropic_client, vault_id=current.vault_id, scope=scope
                        )
                    async with sm.begin() as session:
                        await mark_headless_app_session_closed(session, session_id=item.session_id)
            except Exception:
                log.exception(
                    "scheduler.github_app_session_close.failed",
                    session_id=item.session_id,
                )


@scheduler_step
async def _settle_promo_credit(sm: async_sessionmaker[AsyncSession]) -> None:
    """Grant opened timed promo windows, expire closed ones, credit back late spend.

    The usage sweep runs on its own loop, so a session's spend can land up to
    two passes plus one housekeeping pass late. ``LATE_SPEND_GRACE`` assumes that
    is well under its 15 minutes; a debit landing later counts as ordinary
    spend. Idempotent; boundary catch so a DB failure retries on the next tick.
    """
    try:
        await settle_promo_credit(sm, now=datetime.now(UTC))
    except SQLAlchemyError:
        log.exception("scheduler.promo_credit_settle.failed")


_MISSING_JWT = (
    "DAIMON_MCP__JWT_SECRET is required for the scheduler — "
    "routine fires bind the daimon-mcp vault per-account using this secret."
)
_MISSING_URL = (
    "DAIMON_MCP__PUBLIC_URL is required for the scheduler — "
    "routine fires bind the daimon-mcp vault per-account"
)


def _validate_mcp_settings(settings: Settings) -> None:
    """Routine fires require the signing secret and public MCP URL."""
    if settings.mcp.jwt_secret is None:
        raise RuntimeError(_MISSING_JWT)
    if settings.mcp.public_url is None:
        raise RuntimeError(_MISSING_URL)


async def _repeat_until_stopped(
    step: Callable[[], Awaitable[None]], *, interval_s: float, stop_event: asyncio.Event
) -> None:
    while not stop_event.is_set():
        await step()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)


_TICK_LOG_INTERVAL_S = 60.0


def _tick_progress(
    tick: Callable[[], Awaitable[None]],
    *,
    event: str = "scheduler.tick_completed",
    clock: Callable[[], float] = time.monotonic,
) -> Callable[[], Awaitable[None]]:
    """`tick` that logs `event` after a pass that finished, at most once per
    minute (the first always). A pass that raises logs nothing."""
    last_logged: float | None = None

    async def step() -> None:
        nonlocal last_logged
        started = clock()
        await tick()
        now = clock()
        if last_logged is None or now - last_logged >= _TICK_LOG_INTERVAL_S:
            last_logged = now
            log.info(event, duration_ms=int((now - started) * 1000))

    return step


@scheduler_step
async def _usage_sweep_once(*, enabled: bool, sweep: Callable[[], Awaitable[None]]) -> None:
    """One usage pass for `--once`, honouring the same switch as the loop."""
    if not enabled:
        log.warning("scheduler.usage_sweep.disabled")
        return
    await sweep()


_WORKFLOW_RESTART_S = 5.0


@scheduler_step
async def _workflow_loops(
    engine: workflows.WorkflowEngine, *, stop_event: asyncio.Event, db: AsyncEngine
) -> None:
    """The workflow engine's own loops (`scheduler.workflows`), each step guarded there.

    An error that ends them restarts them after a pause, so they never stay off until restart."""
    while not stop_event.is_set():
        try:
            await workflows.run_loops(engine, stop_event=stop_event, db=db)
        except Exception:  # named boundary: the workflow engine never ends routine dispatch
            log.exception("scheduler.workflows.stopped")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), _WORKFLOW_RESTART_S)


@scheduler_step
async def _workflows_once(engine: workflows.WorkflowEngine) -> None:
    await workflows.run_once(engine)


async def _wait_for_lock_loss(lost: asyncio.Event) -> None:
    await lost.wait()
    raise _SchedulerLockLost("session_lost")


async def _probe_before_stop(
    probe: Callable[[], Awaitable[None]], stop_event: asyncio.Event
) -> None:
    if stop_event.is_set():
        return
    checking = asyncio.ensure_future(probe())
    stopping = asyncio.create_task(stop_event.wait())
    try:
        done, _ = await asyncio.wait((checking, stopping), return_when=asyncio.FIRST_COMPLETED)
        if checking in done:
            checking.result()
    finally:
        checking.cancel()
        stopping.cancel()
        await asyncio.gather(checking, stopping, return_exceptions=True)


async def _probe_lock_until_stopped(
    probe: Callable[[], Awaitable[None]], stop_event: asyncio.Event
) -> None:
    while not stop_event.is_set():
        try:
            async with asyncio.timeout(OWNER_PROBE_INTERVAL_S):
                await stop_event.wait()
        except TimeoutError:
            await _probe_before_stop(probe, stop_event)


@contextlib.asynccontextmanager
async def _watch_lock_loss(
    lost: asyncio.Event | None,
    stop_event: asyncio.Event,
    probe: Callable[[], Awaitable[None]] | None,
) -> AsyncIterator[None]:
    if lost is None:
        yield
        return
    if lost.is_set():
        raise _SchedulerLockLost("session_lost")

    try:
        async with asyncio.TaskGroup() as watchers:
            waiter = watchers.create_task(_wait_for_lock_loss(lost))
            monitor = (
                watchers.create_task(_probe_lock_until_stopped(probe, stop_event))
                if probe is not None
                else None
            )
            yield
            if lost.is_set():
                raise _SchedulerLockLost("session_lost")
            waiter.cancel()
            if monitor is not None:
                monitor.cancel()
    except BaseExceptionGroup as error:
        _, remaining = error.split(_SchedulerLockLost)
        if remaining is None:
            raise _SchedulerLockLost("session_lost") from None
        # Keep the error that the watched pass would have raised on its own.
        if len(error.exceptions) == 1:
            raise error.exceptions[0] from None
        raise


async def _run_loops(
    *,
    tick: Callable[[], Awaitable[None]],
    housekeeping: Callable[[], Awaitable[None]],
    github_sessions: Callable[[], Awaitable[None]],
    usage_sweep: Callable[[], Awaitable[None]] | None,
    privacy_sweep: Callable[[], Awaitable[None]],
    compute_sweep: Callable[[], Awaitable[None]],
    compute_task_poll: Callable[[], Awaitable[None]],
    interval_s: float,
    stop_event: asyncio.Event,
    workflow_loops: Callable[[], Awaitable[None]] | None = None,
    retention_sweep: Callable[[], Awaitable[None]] | None = None,
    erasure_sweep: Callable[[], Awaitable[None]] | None = None,
    catalog_sweep: Callable[[], Awaitable[None]] | None = None,
    staged_loops: Sequence[Callable[[], Awaitable[None]]] = (),
    lock_loss_event: asyncio.Event | None = None,
    probe_lock: Callable[[], Awaitable[None]] | None = None,
    passes_ended: Callable[[], object] | None = None,
) -> None:
    """Run routine dispatch, housekeeping and upstream sweeps on separate loops until stopped.

    ``tick`` only claims and dispatches due routines: a slot found late is skipped,
    so nothing that can be slow may share its loop. ``github_sessions`` walks every
    live GitHub session one at a time and can outlast many ticks; on its own loop it
    delays neither dispatch nor ``housekeeping``. Both log their duration.

    ``usage_sweep=None`` (the sweep is switched off) runs no usage loop; the
    privacy deletion and compute cleanup loops always run, since deletion must
    not wait on an unrelated setting. Compute inventory may outlast many ticks;
    it has no total sweep timeout, so growing inventory cannot starve cleanup.
    Background command polling has its own loop, so a slow machine delays
    neither cleanup nor dispatch.

    The retention sweep has its own loop too: it deletes in batches and can run long,
    and usage settlement and routine claims must not wait on it.

    A usage pass settles whole session histories and can outlast many ticks;
    inline, routine claims waited for it. On stop the usage, privacy and compute
    passes in flight are cancelled: each model call commits on its own and an
    unfinished session keeps its settle request. Dispatch, housekeeping and GitHub
    sessions finish their pass, and a GitHub pass ends at the next session. An
    uncaught error in any loop ends all loops.
    `catalog_sweep` refreshes self-hosted model catalogs every minute; a slow harness
    delays nothing else.
    `workflow_loops` runs until `stop_event` on its own intervals. Each of `staged_loops`
    (`staged.LOOPS`, and the move of agents' servers) runs on its own loop and is cancelled on stop.
    `passes_ended` is called once no pass may still finish, after a stop or an error: what is left
    is cancelled, and can hang on a silent network.
    """
    async with (
        _watch_lock_loss(lock_loss_event, stop_event, probe_lock),
        asyncio.TaskGroup() as loops,
    ):
        # Not cancelled on stop: each ends after the pass in flight.
        finishing = [
            loops.create_task(
                _repeat_until_stopped(
                    _tick_progress(step, event=event), interval_s=interval_s, stop_event=stop_event
                )
            )
            for step, event in (
                (housekeeping, "scheduler.housekeeping_completed"),
                (github_sessions, "scheduler.github_sessions_completed"),
            )
        ]
        background = [
            loops.create_task(
                _repeat_until_stopped(privacy_sweep, interval_s=interval_s, stop_event=stop_event)
            ),
            loops.create_task(
                _repeat_until_stopped(compute_sweep, interval_s=interval_s, stop_event=stop_event)
            ),
            loops.create_task(
                _repeat_until_stopped(
                    compute_task_poll, interval_s=interval_s, stop_event=stop_event
                )
            ),
        ]
        if workflow_loops is not None:
            run_workflows = workflow_loops

            async def workflows_until_stopped() -> None:
                await run_workflows()

            background.append(loops.create_task(workflows_until_stopped()))
        if retention_sweep is not None:
            background.append(
                loops.create_task(
                    _repeat_until_stopped(
                        retention_sweep, interval_s=interval_s, stop_event=stop_event
                    )
                )
            )
        if erasure_sweep is not None:
            background.append(
                loops.create_task(
                    _repeat_until_stopped(
                        erasure_sweep, interval_s=interval_s, stop_event=stop_event
                    )
                )
            )
        if catalog_sweep is not None:
            background.append(
                loops.create_task(
                    _repeat_until_stopped(
                        catalog_sweep,
                        interval_s=_SELFHOSTED_CATALOG_SWEEP_S,
                        stop_event=stop_event,
                    )
                )
            )
        background.extend(
            loops.create_task(
                _repeat_until_stopped(step, interval_s=interval_s, stop_event=stop_event)
            )
            for step in staged_loops
        )
        if usage_sweep is not None:
            background.append(
                loops.create_task(
                    _repeat_until_stopped(usage_sweep, interval_s=interval_s, stop_event=stop_event)
                )
            )
        try:
            await _repeat_until_stopped(
                _tick_progress(tick), interval_s=interval_s, stop_event=stop_event
            )
            # After a lost lock `_watch_lock_loss` ends the group, and that cancels each of them.
            # A second cancel here would stop a cancelled query while it closes its connection,
            # and the pool would never get the connection back.
            if lock_loss_event is None or not lock_loss_event.is_set():
                for task in background:
                    task.cancel()
                await asyncio.wait(finishing)
        finally:  # an error too: the group then cancels every pass
            if passes_ended is not None:
                passes_ended()


async def run(
    argv: list[str] | None = None,
    *,
    _anthropic_factory: Callable[[Settings], Awaitable[AsyncAnthropic]] | None = None,
    _engine_override: AsyncEngine | None = None,
    _hard_exit: HardExit | None = None,
) -> int:
    """Entrypoint. Returns the process exit code.

    ``_hard_exit`` ends the process when its closing steps hang, or after a lost lock.

    ``_anthropic_factory`` is a test seam: integration tests substitute a
    fake ``AsyncAnthropic`` (built via ``httpx.MockTransport`` or the
    in-process event-shaped fake) without globally monkeypatching the
    SDK constructor. Production passes ``None``.

    ``_engine_override`` is a test seam: integration tests pass a
    pre-configured engine (typically bound to a per-test schema via
    ``schema_translate_map``) so ``run()`` operates against the same
    database state as the test's setup code. When provided, ``run`` does
    NOT dispose the engine on exit — the test owns its lifecycle.
    """
    _last_relay_vault_archive["started"] = datetime.now(UTC)
    parser = argparse.ArgumentParser(prog="daimon-scheduler")
    parser.add_argument("--once", action="store_true", help="Run exactly one tick and exit")
    args = parser.parse_args(argv)

    settings = load_settings()
    # Configure the JSON log chain BEFORE the first log line so structured output
    # takes effect for the whole process (OB-1; this entrypoint owns the call site
    # since 61 is unexecuted).
    configure_logging(settings.log.level, process="scheduler")
    log.info("door.declaration", receivers=door_declaration_digests(settings.mcp_identity))
    init_sentry(
        dsn=settings.sentry.dsn.get_secret_value() if settings.sentry.dsn else None,
        environment=settings.sentry.environment,
        process="scheduler",
        release=None,
        traces_sample_rate=settings.sentry.traces_sample_rate,
        integrations=[AsyncioIntegration()],
    )
    scheduler_settings = SchedulerSettings()
    routine_error: RuntimeError | None = None
    try:
        _validate_mcp_settings(settings)
    except RuntimeError as error:
        routine_error = error

    hard_exit = _hard_exit or HardExit()
    # Left before the closing steps begin, and after the passes in flight: those have no limit.
    # Where loops are cancelled, `_run_loops` begins it before it waits for them.
    async with contextlib.AsyncExitStack() as stack, hard_exit.leaving():
        engine = _engine_override or build_engine(
            str(settings.database.url),
            pool_size=settings.database.pool_size,
            max_overflow=settings.database.max_overflow,
            pool_timeout=settings.database.pool_timeout,
            role="app",
            apply_role_timeouts=settings.database.apply_role_timeouts,
        )
        if _engine_override is None:
            stack.push_async_callback(close_engine, engine, "app")
        sm = build_session_factory(
            engine,
            crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
            allow_plaintext=settings.crypto.allow_plaintext,
        )
        await ensure_database_migrated(sm)

        # Signal handlers and normal clients outlive the lock during shutdown.
        signal_handlers = stack.enter_context(contextlib.ExitStack())
        normal_clients = await stack.enter_async_context(contextlib.AsyncExitStack())
        key = scheduler_settings.advisory_lock_key
        enrolled = routine_error is not None and any(
            door.door.erasure is True for door in settings.mcp_identity.doors
        )
        try:
            if routine_error is not None and not enrolled:
                async with sm() as session:
                    outstanding = await erasure_work.pending_ids(session)
                if not outstanding:
                    raise routine_error
            lock_engine = _engine_override or build_engine(
                str(settings.database.url),
                pool_size=1,
                max_overflow=3,
                pool_timeout=settings.database.pool_timeout,
                role="advisory_lock",
                apply_role_timeouts=settings.database.apply_role_timeouts,
            )
            if lock_engine is not engine:
                stack.push_async_callback(close_engine, lock_engine, "owner")
            lock_conn = await _acquire_advisory_lock(lock_engine, key)
        except Exception as error:
            if error is routine_error or not is_database_io_failure(error):
                raise
            fields = database_failure_fields(error)
            fields["reason"] = "store_failed"
            if routine_error is not None:
                fields["detail"] = _MISSING_JWT if settings.mcp.jwt_secret is None else _MISSING_URL
            log.error("scheduler.erasure_start_failed", **fields)
            return 1
        if lock_conn is None:
            log.warning("scheduler.lock.not_acquired", key=key)
            return 1
        stop_event = asyncio.Event()
        stop_routines: Callable[[], None] | None = None
        event_loop = asyncio.get_running_loop()

        def on_signal() -> None:
            mark_shutting_down()
            stop_event.set()

        def on_lock_loss() -> None:
            hard_exit.begin(OWNER_HARD_EXIT_S)
            # Not `on_signal`: a loss is a fault, and its log lines must not read as a deploy's.
            stop_event.set()
            if stop_routines is not None:
                stop_routines()
            if args.once or routine_error is not None:
                with contextlib.suppress(Exception):
                    log.error("scheduler.erasure_lock_lost")

        lock_session = _SchedulerLock(lock_conn, key, on_lost=on_lock_loss)
        stack.push_async_callback(lock_session.release)
        try:
            await lock_session.watch()
        except _SchedulerLockLost:
            return 1

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                event_loop.add_signal_handler(sig, on_signal)
            except NotImplementedError:
                # Signal handlers aren't available on every platform (e.g. Windows
                # ProactorEventLoop). Tests / non-Unix runs proceed without them.
                log.debug("scheduler.signal_handler_unavailable", signal=sig.name)
            else:
                signal_handlers.callback(event_loop.remove_signal_handler, sig)

        health_server = await start_liveness_responder(scheduler_settings.health_port)
        stack.push_async_callback(health_server.wait_closed)
        stack.callback(health_server.close)
        signer = identity_signer(settings.mcp_identity)

        async def may_dispatch() -> bool:
            if stop_event.is_set():
                return False
            try:
                await lock_session.verify_holder()
            except _SchedulerLockLost:
                if not args.once and routine_error is None:
                    log.error("scheduler.erasure_lock_lost")
                    raise
                return False
            return not stop_event.is_set()

        async def _sweep_erasure() -> bool:
            return await sweep_erasure(
                sm,
                settings=settings,
                signer=signer,
                clock=lambda: datetime.now(UTC),
                stopping=stop_event.is_set,
                may_dispatch=may_dispatch,
            )

        async def erasure_sweep() -> None:
            await _sweep_erasure()

        if routine_error is not None:
            log.warning(
                "scheduler.erasure_only",
                message=(
                    "Routine dispatch is unavailable because its MCP configuration "
                    "is incomplete. Receiver erasure cleanup is still running."
                ),
                detail=str(routine_error),
            )
            try:
                async with _watch_lock_loss(lock_session.lost, stop_event, lock_session.probe):
                    if args.once:
                        erasure_complete = await _sweep_erasure()
                        return 0 if erasure_complete else 1

                    await _repeat_until_stopped(
                        erasure_sweep,
                        interval_s=scheduler_settings.tick_interval_s,
                        stop_event=stop_event,
                    )
            except _SchedulerLockLost:
                return 1
            return int(lock_session.lost.is_set())

        client = (
            await _anthropic_factory(settings)
            if _anthropic_factory is not None
            else AsyncAnthropic(
                api_key=settings.anthropic.resolved_api_key(),
                base_url=str(settings.anthropic.base_url),
                max_retries=MA_MAX_RETRIES,
                http_client=DefaultAsyncHttpxClient(
                    transport=SkillsRateLimitedTransport(
                        settings.anthropic.skills_requests_per_minute
                    )
                ),
            )
        )
        normal_clients.push_async_callback(drain_ops_events)
        normal_clients.push_async_callback(drain_outcomes)
        normal_clients.push_async_callback(client.close)
        crypto_keys = tuple(secret.get_secret_value() for secret in settings.crypto.keys)
        push_resync_fernet = build_multifernet(crypto_keys) if crypto_keys else None

        # Sessions left in the previous Anthropic workspace: read, settled and deleted there.
        legacy_anthropic = await normal_clients.enter_async_context(
            open_legacy_client(settings.anthropic)
        )

        deployment_default = parse_deployment_default(settings.defaults_root)
        resolver_cache = new_resolver_cache()
        billing_config = load_billing_config()
        dm_turn_deps = build_turn_deps(
            settings,
            client,
            sm,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            billing_config=billing_config,
            legacy_anthropic=legacy_anthropic,
        )
        stack.push_async_callback(dm_turn_deps.provider_clients.aclose)
        stack.push_async_callback(dm_turn_deps.context_providers.aclose)
        stack.push_async_callback(drain_owner_notices, timeout_s=30)
        dispatch_resources = await stack.enter_async_context(contextlib.AsyncExitStack())
        stack.callback(dm_turn_deps.running_turns.begin_shutdown)
        agent_chats = AgentChats(dm_turn_deps)

        async def wait_for_agent_chats() -> None:
            with contextlib.suppress(TimeoutError):  # one left running is claimed again later
                await asyncio.wait_for(agent_chats.wait(), timeout=60)

        async def wait_for_direct_messages() -> None:
            # Match live-DM shutdown: give accepted turns time before interrupting them.
            dm_tasks = dm_turn_deps.running_turns.tasks()
            if dm_tasks:
                await asyncio.wait(dm_tasks, timeout=60)

        stack.push_async_callback(wait_for_agent_chats)
        stack.push_async_callback(wait_for_direct_messages)
        discord_dm = (
            discord_owner_dm(settings.discord.bot_token.get_secret_value())
            if settings.discord is not None
            else None
        )
        notify_owner = build_owner_notifier(
            sm=sm,
            settings=settings,
            anthropic=client,
            discord_dm=discord_dm,
            membership=DiscordRestMembershipResolver(settings.discord.bot_token.get_secret_value())
            if settings.discord is not None
            else None,
        )
        held_dm = held_discord_dm(sm, settings, discord_dm) if discord_dm is not None else None
        fire = await _build_fire(
            client=client,
            sm=sm,
            settings=settings,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            billing_config=billing_config,
            dm_turn_deps=dm_turn_deps,
            notify_owner=notify_owner,
        )
        dispatcher = RoutineDispatcher(scheduler_settings.max_concurrent_fires)
        dispatch_resources.push_async_callback(dispatcher.close)

        def stop_routine_dispatch() -> None:
            dm_turn_deps.running_turns.begin_shutdown()
            dispatcher.begin_shutdown()

        stop_routines = stop_routine_dispatch
        compute = ComputeSessions(sm, settings.compute, compute_provider_for(settings.compute))
        long_jobs = LongJobExecutor(
            sm,
            RoutedLongJobPort(
                ManagedLongJobPort(client, sm, settings), SelfHostedLongJobPort(sm, settings)
            ),
            settings.long_jobs,
            settings=settings,
            markup=settings.billing.markup,
        )
        dispatch_resources.push_async_callback(long_jobs.close)
        github_reviews = build_runner(
            sm, settings, await dispatch_resources.enter_async_context(httpx.AsyncClient())
        )
        if github_reviews is not None:
            dispatch_resources.push_async_callback(github_reviews.close)
        lane_turn = workflows.HeadlessLaneTurn(
            client,
            sm,
            settings,
            deployment_default,
            resolver_cache,
            DiscordRestMembershipResolver(settings.discord.bot_token.get_secret_value())
            if settings.discord is not None
            else None,
            workflows.ProviderLaneTurn(dm_turn_deps),
        )
        given = build_connections(
            sessions=sm, client=client, fernet=push_resync_fernet, settings=settings
        )
        tool_client = McpToolClient(client, sm, settings, lane_turn.targets, given)
        servers = server_move.ServerMove(given, due=datetime.now(UTC))
        workflow_engine = workflows.WorkflowEngine(
            sm,
            settings,
            {
                "agent": AgentStepExecutor(
                    sm,
                    settings,
                    lane_turn,
                    tool_client,
                    collect_files=functools.partial(session_files, client),
                    skill_text=functools.partial(skill_text, client),
                    targets=lane_turn.targets,
                    always=functools.partial(always_allow, sm, settings, client),
                    connections=given,
                ),
                "action": ActionStepExecutor(
                    sm,
                    settings,
                    DaimonActionsClient(
                        tool_client,
                        daimon_action_handlers(
                            sm, settings, push_resync_fernet, client, resolver_cache
                        ),
                    ),
                ),
                "workflow": WorkflowStepExecutor(sm, settings),
                "post": PostStepExecutor(sm),
                "code": CodeStepExecutor(
                    sm,
                    ManagedCodeWorker(client, sm, settings, lane_turn.targets),
                    limit=settings.workflows.code_io_max_bytes,
                ),
                **workflow_waits.executors(sm),
            },
            poll_client=McpPollClient(client, sm, settings, lane_turn.agent_id, given),
            max_age=timedelta(seconds=scheduler_settings.max_age_s),
        )

        dm_turn_deps.start_context_providers()
        first_tick = True

        async def _check_lock_session() -> None:
            nonlocal first_tick
            if first_tick:
                lock_session.require_live()
                first_tick = False
            else:
                await _probe_before_stop(lock_session.probe, stop_event)

        if args.once:
            try:
                async with _watch_lock_loss(lock_session.lost, stop_event, lock_session.probe):
                    await _check_lock_session()
                    if stop_event.is_set():
                        return int(lock_session.lost.is_set())
                    await _run_one_tick_step(
                        now=datetime.now(UTC),
                        sm=sm,
                        fire=fire,
                        max_age=timedelta(seconds=scheduler_settings.max_age_s),
                        max_concurrent_fires=scheduler_settings.max_concurrent_fires,
                        dispatch_timeout_s=scheduler_settings.dispatch_timeout_s,
                        dispatcher=dispatcher,
                        wait_for_completion=True,
                        notify_owner=notify_owner,
                    )
                    await _send_held_owner_notices(sm, held_dm)
                    await _sweep_github_reviews(github_reviews, wait=True)
                    await _sweep_long_jobs(long_jobs)
                    await _sweep_compute(compute)
                    await _poll_compute_tasks(compute)
                    await _drain_pending_usage(
                        sm,
                        markup=settings.billing.markup,
                        openai_project=settings.channel_openai_project,
                    )
                    await _sweep_pending_files(client, sm, legacy_anthropic)
                    await _sweep_privacy_deletes(client, sm, settings, legacy_anthropic)
                    await _usage_sweep_once(
                        enabled=scheduler_settings.usage_sweep_enabled,
                        sweep=lambda: _sweep_headless_usage(
                            client,
                            sm,
                            markup=settings.billing.markup,
                            legacy_anthropic=legacy_anthropic,
                        ),
                    )
                    await _sweep_wizard_sessions(sm)
                    await _sweep_secret_shares(sm)
                    await _sweep_slack_event_dedup(sm)
                    await _sweep_retired_turn_card_intents(sm)
                    approval_recovery_complete = await _sweep_write_proofs(sm)
                    await _sweep_pending_carry_overs(sm)
                    await _sweep_company_data_changes(sm, settings)
                    await _sweep_file_grants(sm)
                    await _sweep_hub_oauth_kv(sm)
                    await _sweep_mcp_tokens(sm)
                    await _sweep_lead_intake(sm)
                    await _sweep_github_connect_flows(sm)
                    await _resume_github_requests(sm, settings, push_resync_fernet)
                    await _sweep_routine_outputs(sm)
                    await _sweep_github_issued_tokens(sm)
                    await _sweep_retention(sm, settings)
                    await _sweep_selfhosted_catalogs(sm)
                    for loop in staged.LOOPS:
                        await staged.run_staged_loop(loop, sm, settings)
                    await _archive_idle_relay_vaults(client, sm)
                    await _sweep_github_app_tokens(sm, fernet=push_resync_fernet)
                    await _refresh_github_app_sessions(
                        client, sm, settings=settings, fernet=push_resync_fernet
                    )
                    await _close_github_app_sessions(client, sm, fernet=push_resync_fernet)
                    await _settle_promo_credit(sm)
                    await _drain_github_push_resync(
                        engine=lock_engine,
                        sm=sm,
                        client=client,
                        settings=settings,
                        fernet=push_resync_fernet,
                    )
                    await _drain_github_installation_reconciliations(sm=sm, settings=settings)
                    await _workflows_once(workflow_engine)
                    erasure_complete = await _sweep_erasure()
                    # Last: a long turn must not hold back a sweep, and the providers are started.
                    if not stop_event.is_set():
                        await _reattach_agent_chats(agent_chats, wait=True)
                    return (
                        0
                        if approval_recovery_complete
                        and erasure_complete
                        and not lock_session.lost.is_set()
                        else 1
                    )
            except _SchedulerLockLost:
                return 1

        async def tick() -> None:
            await _check_lock_session()
            if stop_event.is_set():
                return
            await _run_one_tick_step(
                now=datetime.now(UTC),
                sm=sm,
                fire=fire,
                max_age=timedelta(seconds=scheduler_settings.max_age_s),
                max_concurrent_fires=scheduler_settings.max_concurrent_fires,
                dispatch_timeout_s=scheduler_settings.dispatch_timeout_s,
                dispatcher=dispatcher,
                notify_owner=notify_owner,
            )

        async def housekeeping() -> None:
            await _send_held_owner_notices(sm, held_dm)
            await _reattach_agent_chats(agent_chats)
            await _sweep_github_reviews(github_reviews)
            await _sweep_long_jobs(long_jobs)
            await _drain_pending_usage(
                sm,
                markup=settings.billing.markup,
                openai_project=settings.channel_openai_project,
            )
            await _sweep_pending_files(client, sm, legacy_anthropic)
            await _sweep_wizard_sessions(sm)
            await _sweep_secret_shares(sm)
            await _sweep_slack_event_dedup(sm)
            await _sweep_retired_turn_card_intents(sm)
            await _sweep_write_proofs(sm)
            await _sweep_pending_carry_overs(sm)
            await _sweep_company_data_changes(sm, settings)
            await _sweep_file_grants(sm)
            await _sweep_hub_oauth_kv(sm)
            await _sweep_mcp_tokens(sm)
            await _sweep_lead_intake(sm)
            await _sweep_github_connect_flows(sm)
            await _resume_github_requests(sm, settings, push_resync_fernet)
            await _sweep_routine_outputs(sm)
            await _sweep_github_issued_tokens(sm)
            await _archive_idle_relay_vaults(client, sm)
            await _settle_promo_credit(sm)
            await _drain_github_push_resync(
                engine=lock_engine,
                sm=sm,
                client=client,
                settings=settings,
                fernet=push_resync_fernet,
            )
            await _drain_github_installation_reconciliations(sm=sm, settings=settings)

        async def github_sessions() -> None:
            await _sweep_github_app_tokens(
                sm, fernet=push_resync_fernet, stopping=stop_event.is_set
            )
            await _refresh_github_app_sessions(
                client,
                sm,
                settings=settings,
                fernet=push_resync_fernet,
                stopping=stop_event.is_set,
            )
            await _close_github_app_sessions(
                client, sm, fernet=push_resync_fernet, stopping=stop_event.is_set
            )

        async def usage_sweep() -> None:
            await _sweep_headless_usage(
                client, sm, markup=settings.billing.markup, legacy_anthropic=legacy_anthropic
            )

        async def privacy_sweep() -> None:
            await _sweep_privacy_deletes(client, sm, settings, legacy_anthropic)

        async def retention_sweep_loop() -> None:
            await _sweep_retention(sm, settings)

        async with runtime_health(
            "scheduler", engine, settings.observability.health_interval_s, current_turn_counts
        ):
            if not scheduler_settings.usage_sweep_enabled:
                log.warning("scheduler.usage_sweep.disabled")
            try:
                await _run_loops(
                    tick=tick,
                    housekeeping=housekeeping,
                    github_sessions=github_sessions,
                    usage_sweep=usage_sweep if scheduler_settings.usage_sweep_enabled else None,
                    privacy_sweep=privacy_sweep,
                    retention_sweep=retention_sweep_loop,
                    erasure_sweep=erasure_sweep,
                    catalog_sweep=lambda: _sweep_selfhosted_catalogs(sm),
                    compute_sweep=lambda: _sweep_compute(compute),
                    compute_task_poll=lambda: _poll_compute_tasks(compute),
                    interval_s=scheduler_settings.tick_interval_s,
                    stop_event=stop_event,
                    lock_loss_event=lock_session.lost,
                    probe_lock=lock_session.probe,
                    passes_ended=hard_exit.begin,
                    workflow_loops=lambda: _workflow_loops(
                        workflow_engine, stop_event=stop_event, db=engine
                    ),
                    staged_loops=[
                        functools.partial(staged.run_staged_loop, loop, sm, settings)
                        for loop in staged.LOOPS
                    ]
                    + [functools.partial(server_move.move_servers, servers)],
                )
            except _SchedulerLockLost:
                return 1
            finally:
                if lock_session.lost.is_set():
                    await dispatcher.close()

    return int(lock_session.lost.is_set())


@scheduler_step
async def _drain_github_push_resync(
    *,
    engine: AsyncEngine,
    sm: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    settings: Settings,
    fernet: MultiFernet | None,
) -> None:
    """Keep queue failures inside a named scheduler boundary; later ticks retry."""
    try:
        await drain_github_push_resync_queue(
            engine=engine,
            sessionmaker=sm,
            fernet=fernet,
            anthropic_client=client,
            github_settings=settings.github,
            github_app=settings.github_app,
        )
    except Exception:
        log.exception("scheduler.github_push_resync.failed")


@scheduler_step
async def _drain_github_installation_reconciliations(
    *, sm: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """Keep GitHub API failures inside a scheduler boundary; later ticks retry."""
    try:
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=False) as http_client:
            await drain_github_installation_reconciliations(
                sessionmaker=sm,
                http_client=http_client,
                github_app=settings.github_app,
            )
    except Exception:
        log.exception("scheduler.github_installation_reconciliation.failed")


def run_sync() -> None:
    """Console-script entrypoint. ``daimon-scheduler`` resolves here."""
    sys.exit(asyncio.run(run(_hard_exit=HardExit(os._exit, limit_s=_CLOSE_LIMIT_S))))


if __name__ == "__main__":
    run_sync()
