"""SlackRuntime -- DI bundle for the Slack adapter process."""

from __future__ import annotations

import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from functools import cached_property
from secrets import randbits
from typing import Any, Literal

import aiohttp
import httpx
import structlog
from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from cryptography.fernet import MultiFernet
from daimon.adapters.slack.output_delivery import NoticeKeys
from daimon.adapters.slack.tool_confirmation import SlackConfirmationCards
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
from daimon.core.dm_debounce import DmBursts
from daimon.core.features.snapshot import deployment_on
from daimon.core.github_credentials import build_multifernet
from daimon.core.legacy_workspace import open_legacy_client
from daimon.core.ma_resolver import ResolverCache, new_resolver_cache
from daimon.core.native_admins import GroupMembersCache
from daimon.core.ops_events import drain_ops_events
from daimon.core.output_delivery import NoticedFiles
from daimon.core.posted_controls.tool_rule_confirmation import shutdown_rule_saves
from daimon.core.process_owner import OwnerHeartbeat, hold_owner_key
from daimon.core.scope import DeploymentDefault
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.slack_mrkdwn import escape_mrkdwn
from daimon.core.stores.worker_ownership import OWNER_REVIVAL_LIMIT_S
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.errors import AdmissionDenialReason, BackendRefusalCause
from daimon.core.turn.lifecycle import CLEANUP_BUDGET_S, finish_cleanup
from daimon.core.turn.message_endings import within
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn_origin import ResponderAccount
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

log = structlog.get_logger()

# A stop has one time limit, counted from its first sign. The owner key's own stop takes up to
# 5 s more, and the container kills the process at 90 s.
STOP_LIMIT_S = 81.0
# What the drain leaves of it for closing everything else, and what the cleanup leaves of that
# for closing the clients.
RUNTIME_CLOSE_S = 5.0
CLIENTS_CLOSE_S = 1.0
# For each engine that closes outside the cleanup, where no lost key forces the exit.
ENGINE_CLOSE_S = 2.0


@dataclass
class StopClock:
    """How much of its time limit a stop has left."""

    limit_s: float = STOP_LIMIT_S
    close_s: float = RUNTIME_CLOSE_S
    engine_s: float = ENGINE_CLOSE_S
    clock: Callable[[], float] = time.monotonic
    _began: float | None = None

    def begin(self) -> None:
        """The stop begins now, unless it already had."""
        if self._began is None:
            self._began = self.clock()

    def left(self) -> float:
        """Seconds until the limit. Asked before anything stopped, the stop begins here."""
        self.begin()
        assert self._began is not None
        return max(0.0, self.limit_s - (self.clock() - self._began))

    def left_to_drain(self) -> float:
        return max(0.0, self.left() - self.close_s)


async def cut_off(limit_s: float, work: Awaitable[object]) -> bool:
    """Wait for `work`, at most `limit_s`; True when it was cancelled there.

    The cancelled work is not waited for: it may ignore the cancel. Its own error, a
    `TimeoutError` included, passes through.
    """
    ended = False

    async def run() -> None:
        nonlocal ended
        try:
            await work
        finally:
            ended = True

    try:
        await within(limit_s, run())
    except TimeoutError:
        if ended:
            raise
        return True
    return False


def new_dm_bursts() -> DmBursts[tuple[str, str, str], dict[str, Any]]:
    """No open bursts, keyed by (team, channel, user) and read by each event's text."""
    return DmBursts(
        lambda event: str(event.get("text") or ""),
        lambda event: f"{event.get('channel')}:{event.get('ts')}",
    )


def _shared(
    stop: StopClock, *steps: tuple[str, Callable[[], Awaitable[None]]]
) -> list[Callable[[], Awaitable[None]]]:
    """The steps of the cleanup, each with an equal share of the time the ones before it left."""

    def limited(
        name: str, step: Callable[[], Awaitable[None]], remaining: int
    ) -> Callable[[], Awaitable[None]]:
        async def run() -> None:
            share = max(0.0, stop.left() - CLIENTS_CLOSE_S) / remaining
            if await cut_off(share, step()):
                log.warning("slack.cleanup.step_timed_out", step=name)

        return run

    return [limited(name, step, len(steps) - i) for i, (name, step) in enumerate(steps)]


@asynccontextmanager
async def _bounded[T](
    opened: AbstractAsyncContextManager[T], stop: StopClock, *, name: str, remaining: int
) -> AsyncIterator[T]:
    """A client whose closing has a share of the time left, `remaining` clients included."""
    value = await opened.__aenter__()
    try:
        yield value
    finally:
        # An error on its way out goes on, whether or not the client closed in time.
        if await cut_off(stop.left() / remaining, opened.__aexit__(*sys.exc_info())):
            log.warning("slack.cleanup.step_timed_out", step=name)


async def _close_engine(engine: AsyncEngine, stop: StopClock, *, name: str) -> None:
    """Close an engine, whose connection may have gone silent, without hiding why it closes."""
    try:
        if await cut_off(stop.engine_s, engine.dispose()):
            log.warning("slack.cleanup.step_timed_out", step=name)
    except Exception:
        log.warning("slack.cleanup.step_failed", step=name, exc_info=True)


@dataclass(frozen=True)
class SlackRuntime:
    settings: Settings
    anthropic: AsyncAnthropic
    sessionmaker: async_sessionmaker[AsyncSession]
    billing_config: BillingConfig | None
    http_client: httpx.AsyncClient
    resolver_cache: ResolverCache
    turn_deps: TurnDeps
    # Bottom tier of the channel→tenant→deployment config cascade. Defaults to
    # empty (no deployment fallback) so existing construction sites stay valid;
    # build_runtime always parses the real defaults/config.yaml.
    deployment_default: DeploymentDefault = field(default_factory=DeploymentDefault)
    # One connection pool for every workspace's per-event AsyncWebClient; None
    # (tests) lets slack_sdk open a throwaway session per call.
    slack_http: aiohttp.ClientSession | None = None
    # User group members for DM grants and rules (`user_groups`), a minute at most.
    group_members: GroupMembersCache = field(default_factory=GroupMembersCache)
    # The messages each person sent in each direct message that no turn has answered yet.
    dm_bursts: DmBursts[tuple[str, str, str], dict[str, Any]] = field(default_factory=new_dm_bursts)
    # Approval cards awaiting a click, in threads and private chats alike.
    confirmations: SlackConfirmationCards = field(default_factory=SlackConfirmationCards)
    # Output-delivery notice dedup per thread, and each oversize output announced once; both
    # last as long as the process, in a thread and in a private chat alike.
    notice_keys: NoticeKeys = field(default_factory=NoticeKeys)
    noticed_files: NoticedFiles = field(default_factory=NoticedFiles)
    # Connections, made once so every press and card shares one; None where no encryption
    # key is set.
    connections: CallDeps | None = None
    # This process, as others see it in the database; `hold_owner_key` makes it read as alive.
    owner_key: int = field(default_factory=lambda: randbits(63))
    heartbeat: OwnerHeartbeat = field(default_factory=OwnerHeartbeat)
    # Whether this process records how its messages end (`message_lifecycle`), as it is
    # registered. Read once: a registered key never changes its mode.
    message_mode: Literal["reader", "writer"] = "reader"
    # Started by whoever first learns that the process must stop.
    stop_clock: StopClock = field(default_factory=StopClock)

    @cached_property
    def fernet(self) -> MultiFernet:
        """Token cipher over `settings.crypto.keys`, built on first use.

        The keys never change in-process, so events need not rebuild it; an
        empty key set raises `ValueError` on every access, as building did.
        """
        return build_multifernet(tuple(k.get_secret_value() for k in self.settings.crypto.keys))


def resolve_bot_display_name(settings: Settings) -> str:
    """Use the configured Slack name, including when the Slack block is absent."""
    return settings.slack.bot_display_name if settings.slack is not None else "daimon"


SLACK_REFUSAL_NOUNS = RefusalNouns.for_platform("slack")


SLACK_FOREIGN_REFUSAL_NOUNS = RefusalNouns.for_platform("slack", foreign=True)

_HOST_PEOPLE = "someone in the workspace that added Daimon"

#: What a member of another workspace is told where the shared copy would send them to a
#: command they cannot run or to "an admin" they have no way to reach: the people at the
#: workspace that added Daimon are the ones who can act. `None` keeps the shared headline.
_FOREIGN_REFUSALS: dict[AdmissionDenialReason, tuple[str | None, str]] = {
    "balance_depleted": ("Daimon's credit has run out.", f"Ask {_HOST_PEOPLE} to top it up."),
    "channel_budget_exceeded": (None, f"Ask {_HOST_PEOPLE} to raise it."),
    "allowance_exhausted": (None, f"Ask {_HOST_PEOPLE} to add more."),
    "invoker_not_allowed": (None, f"Ask {_HOST_PEOPLE} to add you."),
    "own_agents_only": (None, f"Ask {_HOST_PEOPLE} to pick one."),
    "backend_unsupported": (None, f"Ask {_HOST_PEOPLE} to fix the agent's model provider."),
    "writers_none": (None, f"Ask somewhere else, or ask {_HOST_PEOPLE}."),
}


def admission_refusal_message(
    reason: AdmissionDenialReason,
    settings: Settings,
    *,
    in_dm: bool = False,
    foreign: bool = False,
    cause: BackendRefusalCause | None = None,
    provider: str | None = None,
) -> str:
    """The shared admission refusal in Slack's nouns, naming this deployment's bot.

    `foreign` is a member of another workspace: the words send them to the people at the
    workspace that added Daimon, never to `/billing`, `/agent-setup` or "an admin".
    """
    text = admission_refusal_text(
        reason,
        SLACK_FOREIGN_REFUSAL_NOUNS if foreign else SLACK_REFUSAL_NOUNS,
        bot_name=escape_mrkdwn(resolve_bot_display_name(settings)),
        in_dm=in_dm,
        cause=cause,
        provider=provider,
    )
    # A provider refusal with a cause already names its fix in the foreign nouns
    # (the people at the workspace that added Daimon): keep its two lines together.
    caused = reason == "backend_unsupported" and cause is not None
    override = _FOREIGN_REFUSALS.get(reason) if foreign and not caused else None
    if override is not None and cause == "no_credit_yet":
        override = ("Daimon has no credit yet.", f"Ask {_HOST_PEOPLE} to add some.")
    if override is None:
        return text
    headline, next_step = override
    return "\n\n".join((headline or text.split("\n\n", 1)[0], next_step))


def responder_handle(settings: Settings) -> str:
    """The handle people mention this deployment by, for the turn controls.

    The MA agent is named `daimon` while the Slack app may be installed under
    whatever name the operator chose; the controls carry both under one
    responder so the difference is never read as a second agent.
    """
    return f"@{resolve_bot_display_name(settings)}"


def responder_account(bot_user_id: str) -> ResponderAccount | None:
    """The bot account a mention in this workspace names, for the turn controls.

    `bot_user_id` comes from `auth.test` and differs per workspace; people's
    messages carry it as `<@U…>`, never as the display handle. Empty (Slack
    returned no user) renders no account rather than an unmatchable one.
    """
    if not bot_user_id:
        return None
    return ResponderAccount(user_id=bot_user_id, mention=f"<@{bot_user_id}>")


def open_slack_http_session() -> aiohttp.ClientSession:
    """The process's Slack Web API session; call inside the running loop.

    Without an injected session slack_sdk opens and closes one per API call,
    paying a fresh TCP and TLS handshake each time. It holds no token, so
    sharing it keeps the per-event token rule.
    """
    return aiohttp.ClientSession(
        # An injected session's timeout replaces AsyncWebClient's; keep its 30 s.
        timeout=aiohttp.ClientTimeout(total=30),
        # Unbounded like the per-call sessions it replaces: a pool cap would
        # queue calls inside the 30 s total timeout.
        connector=aiohttp.TCPConnector(limit=0),
        # A cookie one workspace's call sets must not ride along on another's.
        cookie_jar=aiohttp.DummyCookieJar(),
    )


@asynccontextmanager
async def build_runtime(
    settings: Settings,
    *,
    make_engine: Callable[..., AsyncEngine] | None = None,
    hold_key: Callable[..., AbstractAsyncContextManager[OwnerHeartbeat]] = hold_owner_key,
    stop_clock: StopClock | None = None,
) -> AsyncIterator[SlackRuntime]:
    """Build the Slack runtime: DB, owner key, clients and turn deps, and close it in reverse.

    `make_engine` opens the database, by default `build_engine`; `hold_key` is `hold_owner_key`,
    or that with other timings; `stop_clock` is the limit of a stop.
    """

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
    lock_engine = open_engine(pool_size=1, max_overflow=3, role="advisory_lock")
    stop = stop_clock or StopClock()
    started = False
    try:
        sm = build_session_factory(
            engine,
            crypto_keys=tuple(k.get_secret_value() for k in settings.crypto.keys),
            allow_plaintext=settings.crypto.allow_plaintext,
        )
        await ensure_database_migrated(sm)
        deployment_default = parse_deployment_default(settings.defaults_root)
        # Reuse one resolver cache across turns for the adapter process.
        # ID mappings and full-resource entries retain the shared resolver owner's
        # separate expiration policies.
        resolver_cache = new_resolver_cache()
        billing_config = load_billing_config()
        owner_key = randbits(63)
        message_mode: Literal["reader", "writer"] = (
            "writer" if deployment_on(settings, "slack_message_lifecycle", "slack") else "reader"
        )
        async with (
            # First in, last out: nothing runs under an unregistered key, and others see
            # this process alive until everything below has ended.
            hold_key(
                lock_engine,
                owner_key,
                "slack",
                message_mode,
                give_up_s=OWNER_REVIVAL_LIMIT_S,
                silent_for_s=OWNER_REVIVAL_LIMIT_S,
            ) as heartbeat,
            _bounded(
                AsyncAnthropic(
                    api_key=settings.anthropic.resolved_api_key(),
                    base_url=str(settings.anthropic.base_url),
                    max_retries=MA_MAX_RETRIES,
                    http_client=DefaultAsyncHttpxClient(
                        transport=SkillsRateLimitedTransport(
                            settings.anthropic.skills_requests_per_minute
                        )
                    ),
                ),
                stop,
                name="agent_client",
                remaining=1,
            ) as anthropic,
            _bounded(
                open_legacy_client(settings.anthropic),
                stop,
                name="legacy_agent_client",
                remaining=2,
            ) as legacy_anthropic,
            _bounded(
                httpx.AsyncClient(timeout=30.0), stop, name="http", remaining=3
            ) as http_client,
            _bounded(open_slack_http_session(), stop, name="slack_http", remaining=4) as slack_http,
        ):
            turn_deps = build_turn_deps(
                settings,
                anthropic,
                sm,
                deployment_default=deployment_default,
                resolver_cache=resolver_cache,
                billing_config=billing_config,
                legacy_anthropic=legacy_anthropic,
            )
            turn_deps.start_context_providers()
            started = True
            try:
                yield SlackRuntime(
                    settings=settings,
                    anthropic=anthropic,
                    sessionmaker=sm,
                    billing_config=billing_config,
                    http_client=http_client,
                    resolver_cache=resolver_cache,
                    turn_deps=turn_deps,
                    deployment_default=deployment_default,
                    slack_http=slack_http,
                    connections=build_connection_deps(
                        sessions=sm,
                        client=anthropic,
                        fernet=turn_deps.fernet,
                        settings=settings,
                    ),
                    owner_key=owner_key,
                    heartbeat=heartbeat,
                    message_mode=message_mode,
                    stop_clock=stop,
                )
            finally:
                await finish_cleanup(
                    *_shared(
                        stop,
                        ("running_turns", turn_deps.running_turns.close),
                        ("context_providers", turn_deps.context_providers.aclose),
                        ("provider_clients", turn_deps.provider_clients.aclose),
                        ("outcomes", drain_outcomes),
                        ("ops_events", drain_ops_events),
                        ("budget_notices", drain_budget_notices),
                        ("rule_saves", lambda: shutdown_rule_saves(CLEANUP_BUDGET_S)),
                    ),
                    engine.dispose,
                )
    finally:
        # Once started, the cleanup above has closed the app's engine.
        if not started:
            await _close_engine(engine, stop, name="app_engine")
        await _close_engine(lock_engine, stop, name="lock_engine")
