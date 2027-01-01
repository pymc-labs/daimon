"""Process-lifetime dependencies for the web adapter."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import cached_property
from typing import TYPE_CHECKING

import httpx
import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.adapters.web.card_listener import NoticeListener
from daimon.adapters.web.directory import AgentDirectory
from daimon.adapters.web.single_process import hold_web_process_lock
from daimon.adapters.web.turns import WebTurns
from daimon.core.agent_github import VersionTimeCache
from daimon.core.billing import BillingConfig, load_billing_config
from daimon.core.channel_budget_notice import drain_budget_notices
from daimon.core.config import Settings, WebSettings
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.calls import CallDeps
from daimon.core.constants import MA_MAX_RETRIES
from daimon.core.db import build_engine, build_session_factory, ensure_database_migrated
from daimon.core.defaults.loader import (
    load_agent_templates,
    load_skill_descriptions,
    parse_deployment_default,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.legacy_workspace import open_legacy_client
from daimon.core.ma_resolver import ResolverCache, new_resolver_cache
from daimon.core.mcp_identity import IdentitySigner, identity_signer
from daimon.core.mcp_tool_listing import McpToolLister
from daimon.core.ops_events import drain_ops_events
from daimon.core.posted_controls.tool_rule_confirmation import shutdown_rule_saves
from daimon.core.scope import DeploymentDefault
from daimon.core.specs import AgentSpec
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.lifecycle import CLEANUP_BUDGET_S, finish_cleanup
from daimon.core.turn.outcomes import drain_outcomes
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.node_exchange import NodeAccessProblem
    from stripe import StripeClient

log = structlog.get_logger(__name__)


def _no_holds() -> dict[tuple[uuid.UUID, str], tuple[datetime, NodeAccessProblem]]:
    return {}


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class WebRuntime:
    """DI bundle for the web adapter process."""

    settings: Settings
    web: WebSettings
    sessionmaker: async_sessionmaker[AsyncSession]
    # Outbound HTTP to sign-in providers and connection nodes. Redirects stay off.
    http_client: httpx.AsyncClient
    fernet: MultiFernet
    # Managed Agents, for the agents pages; None where the process reads no agents.
    anthropic: AsyncAnthropic | None = None
    # The previous Anthropic workspace's client, for sessions left there; None when unset.
    legacy_anthropic: AsyncAnthropic | None = None
    # Agent lookups this process caches; an agent edit here clears its entries.
    resolver_cache: ResolverCache | None = None
    # Chat turns; None where the process runs no agents (sign-in only, and tests of it).
    turns: WebTurns | None = None
    # Card checkout for credit; None where Stripe is not set up.
    billing_config: BillingConfig | None = None
    stripe: StripeClient | None = None
    now: Callable[[], datetime] = field(default=_utcnow)
    # What the agent editor reads: servers' tool lists, the shipped skills' descriptions,
    # and the agent templates.
    mcp_tool_lister: McpToolLister | None = None
    #: How connections reach their servers; None builds it from this runtime on first use.
    connections: CallDeps | None = None
    deployment_default: DeploymentDefault = DeploymentDefault()
    skill_descriptions: Mapping[str, str] = field(default_factory=dict[str, str])
    agent_templates: Sequence[AgentSpec] = ()
    # When skill versions were made, for the agent GitHub panel.
    github_version_times: VersionTimeCache = field(default_factory=VersionTimeCache)
    # Signs who a chat sign-in is, for node token exchanges; None where no node is set.
    identity_signer: IdentitySigner | None = None
    # (person, node kind) whose exchange failed: until when it is not tried again, and why.
    exchange_held: dict[tuple[uuid.UUID, str], tuple[datetime, NodeAccessProblem]] = field(
        default_factory=_no_holds
    )
    # Artifact page calls, on a small pool of their own so a busy page never starves chat.
    page_sessionmaker: async_sessionmaker[AsyncSession] | None = None

    @cached_property
    def agents(self) -> AgentDirectory:
        """Each workspace's agents; the turns' own list, so that a chat asks the provider once."""
        return AgentDirectory() if self.turns is None else self.turns.agents

    @cached_property
    def call_deps(self) -> CallDeps | None:
        """How connections reach their servers, one for the whole process as its listing cache is
        shared; None where this process reads no agents."""
        if self.connections is not None or self.anthropic is None:
            return self.connections
        return connection_deps.build(
            sessions=self.sessionmaker,
            client=self.anthropic,
            fernet=self.fernet,
            settings=self.settings,
        )

    def __post_init__(self) -> None:
        if self.identity_signer is not None and (
            self.identity_signer.door_names != self.settings.mcp_identity.door_names
        ):
            raise ValueError("identity signer belongs to different settings")

    @property
    def pages_db(self) -> async_sessionmaker[AsyncSession]:
        return self.page_sessionmaker or self.sessionmaker


def _stripe_client(config: BillingConfig | None) -> StripeClient | None:
    """The Stripe client for card top-ups, when billing is configured and installed."""
    if config is None:
        return None
    try:
        from stripe import StripeClient  # the optional `billing` extra
    except ImportError:
        log.warning("web.checkout.stripe_missing")
        return None
    return StripeClient(config.secret_key.get_secret_value())


@asynccontextmanager
async def build_runtime(settings: Settings) -> AsyncIterator[WebRuntime]:
    """Open the database and HTTP client, and build the runtime around them."""
    if settings.web is None:
        raise ValueError("Web runtime requires configured web settings")
    _ = settings.mcp_identity.ordinary_servers
    web = settings.web
    keys = tuple(k.get_secret_value() for k in settings.crypto.keys)
    engine = build_engine(
        str(settings.database.url),
        pool_size=settings.database.pool_size,
        max_overflow=settings.database.max_overflow,
        pool_timeout=settings.database.pool_timeout,
        role="app",
        apply_role_timeouts=settings.database.apply_role_timeouts,
    )
    sessionmaker = build_session_factory(
        engine, crypto_keys=keys, allow_plaintext=settings.crypto.allow_plaintext
    )
    await ensure_database_migrated(sessionmaker)
    page_engine = build_engine(
        str(settings.database.url),
        pool_size=web.artifact_db_pool_size,
        max_overflow=0,
        pool_timeout=settings.database.pool_timeout,
        role="app",
        apply_role_timeouts=settings.database.apply_role_timeouts,
    )
    page_sessionmaker = build_session_factory(
        page_engine, crypto_keys=keys, allow_plaintext=settings.crypto.allow_plaintext
    )
    lock_engine = build_engine(
        str(settings.database.url),
        pool_size=1,
        max_overflow=3,
        pool_timeout=settings.database.pool_timeout,
        role="advisory_lock",
        apply_role_timeouts=settings.database.apply_role_timeouts,
    )
    try:
        async with (
            hold_web_process_lock(lock_engine),
            httpx.AsyncClient(timeout=15.0) as http_client,
            AsyncAnthropic(
                api_key=settings.anthropic.resolved_api_key(),
                base_url=str(settings.anthropic.base_url),
                max_retries=MA_MAX_RETRIES,
            ) as anthropic,
            open_legacy_client(settings.anthropic) as legacy_anthropic,
        ):
            billing_config = load_billing_config()
            deployment_default = parse_deployment_default(settings.defaults_root)
            # One cache, so an agent edited here is re-read by the next turn.
            resolver_cache = new_resolver_cache()
            deps = build_turn_deps(
                settings,
                anthropic,
                sessionmaker,
                deployment_default=deployment_default,
                resolver_cache=resolver_cache,
                billing_config=billing_config,
                legacy_anthropic=legacy_anthropic,
            )
            turns = WebTurns(settings, web, deps)
            listener = asyncio.create_task(NoticeListener(engine, turns.on_notice).run())
            try:
                yield WebRuntime(
                    settings=settings,
                    web=web,
                    sessionmaker=sessionmaker,
                    http_client=http_client,
                    fernet=build_multifernet(keys),
                    anthropic=anthropic,
                    legacy_anthropic=legacy_anthropic,
                    resolver_cache=resolver_cache,
                    turns=turns,
                    billing_config=billing_config,
                    stripe=_stripe_client(billing_config),
                    mcp_tool_lister=McpToolLister(),
                    deployment_default=deployment_default,
                    skill_descriptions=load_skill_descriptions(settings.defaults_root / "skills"),
                    agent_templates=load_agent_templates(settings.defaults_root / "agents"),
                    identity_signer=identity_signer(settings.mcp_identity)
                    if web.nodes.configured()
                    else None,
                    page_sessionmaker=page_sessionmaker,
                )
            finally:
                listener.cancel()
                await finish_cleanup(deps.running_turns.close, deps.provider_clients.aclose)
    finally:
        await finish_cleanup(
            drain_outcomes,
            drain_ops_events,
            drain_budget_notices,
            lambda: shutdown_rule_saves(CLEANUP_BUDGET_S),
            engine.dispose,
            page_engine.dispose,
            lock_engine.dispose,
        )
