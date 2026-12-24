"""TurnDeps -- frozen DI bundle for the pre-turn admission sequence.

Built once per adapter runtime (Discord/Slack `build_runtime`, the scheduler,
the CLI) and threaded through `admit()` / `run_prepared_turn`. Carries every
dependency the pre-turn sequence needs that does NOT vary per turn -- the
per-turn values (tenant_id, platform, external_user_id, channel_id, now) are
passed as separate arguments instead.

`build_turn_deps` derives the bundle without I/O. Runtime owners explicitly
start and close background context-provider connections.
"""

from __future__ import annotations

import functools
import hashlib
import hmac
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, cast

from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials
from daimon.core.billing import BillingConfig
from daimon.core.channel_budget_notice import BudgetNotifier
from daimon.core.channel_skills import PlatformSkillMemory
from daimon.core.config import (
    DirectMessagePolicy,
    DiscordSettings,
    GithubAppSettings,
    McpContextSettings,
    McpSettings,
    ProviderLimitsSettings,
    RepoMemorySettings,
    Settings,
    TurnSettings,
    WebSettings,
    get_repo_memory_settings,
)
from daimon.core.context_provider import ContextProviders, ProviderConfig
from daimon.core.defaults.loader import load_platform_skills
from daimon.core.discord_membership import DiscordRestMembershipResolver
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_resolver import ResolverCache
from daimon.core.membership import MembershipResolver
from daimon.core.mux_backend import TurnRuntime
from daimon.core.native_admins import ServerAdminIds
from daimon.core.provider_clients import ProviderClients
from daimon.core.provider_key_gate import ProviderKeyGate
from daimon.core.scope import DeploymentDefault
from daimon.core.session_preparation_gate import PreparationGate
from daimon.core.specs import SkillRef
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.daily_model_cap import ProviderCeiling
from daimon.core.turn.mcp_context import TurnContextFetch, build_turn_context_fetch
from daimon.core.turn.running import RunningTurns
from daimon.core.turn.runtimes import RuntimeFactory, build_channel_runtime
from daimon.core.web_links import WebLinks
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.state.store import StateStore
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.connections.given_context import GivenContext


@dataclass(frozen=True)
class TurnDeps:
    """Frozen DI bundle shared by every turn stage.

    `fernet` is built ONCE here from `settings.crypto.keys` at adapter runtime
    construction -- this is the mechanism that makes a missing fernet on the
    Slack adapter impossible by construction (a caller can't forget to build
    it per turn). `resolver_cache` is likewise reused across turns for the
    lifetime of the adapter process. Its ID mappings and full agent/environment
    entries retain the shared resolver owner's separate expiration policies.
    """

    anthropic: AsyncAnthropic
    sessionmaker: async_sessionmaker[AsyncSession]
    deployment_default: DeploymentDefault
    resolver_cache: ResolverCache
    defaults_root: Path
    mcp: McpSettings
    billing_config: BillingConfig | None
    markup: Decimal
    fernet: MultiFernet | None
    github_fallback_pat: str | None
    github_app_id: str | None
    github_app_private_key: str | None
    public_url: str | None
    # Identity-relay servers that set `channel_scoped=false` (`daimon.core.relay_scope`).
    relay_unscoped: frozenset[str] = frozenset()
    # The web app's links, from `settings.web`; None when there is no web app.
    web_links: WebLinks | None = None
    membership_resolver: MembershipResolver | None = None
    direct_message_policies: Mapping[uuid.UUID, DirectMessagePolicy] = field(
        default_factory=dict[uuid.UUID, DirectMessagePolicy]
    )
    agent_github_app: GithubAppSettings | None = None
    # `DAIMON_GITHUB__MCP_ROUTER`: new multi-token sessions reach GitHub's MCP
    # server through the router (`daimon.core.sessions.create_session`).
    github_mcp_router: bool = False
    repo_memory: RepoMemorySettings = field(default_factory=RepoMemorySettings)
    # The deployment tier of every feature, legacy variables included; None reads the env.
    settings: Settings | None = None
    # Required: safety off is the explicit `enabled=False` policy from settings.
    tool_safety: ToolSafetyPolicy = field(kw_only=True)
    preparation_gate: PreparationGate = field(default_factory=lambda: PreparationGate(1))
    # Sends the channel budget notice; set by an adapter with a platform client.
    budget_notifier: BudgetNotifier | None = None
    # The notice's server admins, where the stored role is not the source (Teams).
    server_admins: ServerAdminIds | None = None
    # Native MA client remains during the rollout; ancillary Messages calls
    # have a separate injection point and never go through Events/Sessions.
    messages: AsyncAnthropic | None = None
    # The previous Anthropic workspace's client (`daimon.core.legacy_workspace`):
    # reads a dead session's transcript the current key cannot find. Never runs a turn.
    legacy_anthropic: AsyncAnthropic | None = None
    backend: ManagedAgents | None = None
    backend_session_ref: Callable[[str, Scope], ResourceRef] | None = None
    # `DAIMON_TURN__CHANNEL_BACKENDS`: admission reads channel backend configuration.
    channel_backends: bool = False
    agent_backends: bool = False
    # Microsoft accounts are configured, so sessions ask before `microsoft_send`.
    microsoft_send: bool = False
    # Provider owners supply transports and durable stores; no credentials
    # or SDK clients are discovered by profile dispatch.
    turn_runtimes: Mapping[str, TurnRuntime] = field(default_factory=dict[str, TurnRuntime])
    # Built-in application composition resolves only an admitted explicit channel.
    turn_runtime_factory: RuntimeFactory | None = None
    # Only prepared mux turns use this; default composition uses Postgres.
    state_store: StateStore | None = None
    # Every turn inside `run_prepared_turn`, whatever started it; read by shutdown drains.
    running_turns: RunningTurns = field(default_factory=RunningTurns)
    # `DAIMON_BILLING__OPENAI_DAILY_MODEL_CAP_USD`: each OpenAI model's daily spend cap
    # per tenant. None (a bundle built by hand) checks nothing.
    openai_daily_model_cap_usd: Decimal | None = None
    # `DAIMON_BILLING__GEMINI_DAILY_MODEL_CAP_USD`, the same cap for Gemini models.
    gemini_daily_model_cap_usd: Decimal | None = None
    selfhosted_daily_model_cap_usd: Decimal | None = None
    # `DAIMON_CHANNEL_OPENAI_PROJECT`: the project every call on the deployment's OpenAI
    # key names, and where its code defaults file their records (`runtime_defaults`).
    # None: the key's default project, under the fixed label, as before.
    openai_project: str | None = None
    # `DAIMON_PROVIDER_DAILY_CEILING_USD__*`: each provider's daily spend across every
    # tenant. None (a bundle built by hand) checks nothing.
    provider_ceiling: ProviderCeiling | None = None
    # `DAIMON_MCP_CONTEXT__ENABLED`: asks the agent's MCP servers about each chat
    # message (`daimon.core.turn.mcp_context`). None asks nothing.
    turn_context: TurnContextFetch | None = None
    # The same for the connections given to an agent. None asks none.
    given_context: GivenContext | None = None
    # Each default agent's platform-limited skills, read from `defaults_root`
    # once (`load_platform_skills`); admission adds them on their platforms.
    platform_skills: Mapping[str, tuple[SkillRef, ...]] = field(
        default_factory=dict[str, tuple[SkillRef, ...]]
    )
    # What admission learned about those skills in this process: the last ids
    # read, and the ones the provider refused (`create_ma_session`).
    platform_skill_memory: PlatformSkillMemory = field(default_factory=PlatformSkillMemory)
    context_providers: ContextProviders = field(default_factory=ContextProviders)
    # One SDK client per provider and key for the process; closed with the runtime.
    provider_clients: ProviderClients = field(default_factory=ProviderClients)
    # Rate-limit waits and turn caps per provider key; None (a bundle built by hand) gates nothing.
    provider_gate: ProviderKeyGate | None = None

    def start_context_providers(self) -> None:
        """Schedule pre-connect/config refresh on the runtime's event loop."""
        from daimon.core.stores.context_providers import warmup_configs

        async def load() -> list[ProviderConfig]:
            async with self.sessionmaker.begin() as session:
                return await warmup_configs(session)

        self.context_providers.start(load)

    @property
    def backend_selection_enabled(self) -> bool:
        """Use the settings owner's opt-in boundary for every turn stage."""
        return self.channel_backends


def _reveal(secret: SecretStr | None) -> str | None:
    return secret.get_secret_value() if secret is not None else None


def _preparation_limit(settings: Settings) -> int:
    """Use the configured bound; tolerate incomplete settings mocks in adapter tests."""
    configured: object = settings.database.preparation_concurrency
    if isinstance(configured, int) and configured > 0:
        return configured
    pool_size = cast(object, settings.database.pool_size)
    return max(1, pool_size // 2) if isinstance(pool_size, int) else 1


def _github_mcp_router(settings: Settings) -> bool:
    """`DAIMON_GITHUB__MCP_ROUTER`; tolerate settings mocks in adapter tests."""
    github: object = getattr(settings, "github", None)
    return getattr(github, "mcp_router", False) is True


def _openai_project(settings: Settings) -> str | None:
    """`DAIMON_CHANNEL_OPENAI_PROJECT`; tolerate settings mocks in adapter tests."""
    project: object = getattr(settings, "channel_openai_project", None)
    return project if isinstance(project, str) else None


def build_turn_deps(
    settings: Settings,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    deployment_default: DeploymentDefault,
    resolver_cache: ResolverCache,
    billing_config: BillingConfig | None,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> TurnDeps:
    """Derive `TurnDeps` from `settings`, once per adapter runtime."""
    # Deferred: the connection rules import the turn's own machinery.
    from daimon.core.connections.deps import build as build_connections
    from daimon.core.connections.given_context import GivenContext

    turn_settings = cast(object, settings.turn)
    crypto_keys = tuple(secret.get_secret_value() for secret in settings.crypto.keys)
    fernet = build_multifernet(crypto_keys) if crypto_keys else None
    limits = cast(object, getattr(settings, "provider_limits", None))
    context = cast(object, settings.mcp_context)
    web = cast(object, settings.web)
    whole = settings if isinstance(cast(object, settings), Settings) else None
    id_key = (
        hmac.new(crypto_keys[0].encode(), b"daimon mcp context thread ids", hashlib.sha256).digest()
        if crypto_keys
        else b""
    )
    return TurnDeps(
        membership_resolver=(
            DiscordRestMembershipResolver(settings.discord.bot_token.get_secret_value())
            if isinstance(settings.discord, DiscordSettings)
            else None
        ),
        direct_message_policies=settings.direct_message_policies,
        repo_memory=get_repo_memory_settings(settings),
        settings=whole,
        anthropic=anthropic,
        messages=anthropic,
        legacy_anthropic=legacy_anthropic,
        turn_runtime_factory=build_channel_runtime,
        channel_backends=(
            turn_settings.channel_backends if isinstance(turn_settings, TurnSettings) else False
        ),
        agent_backends=(
            turn_settings.agent_backends if isinstance(turn_settings, TurnSettings) else False
        ),
        sessionmaker=sessionmaker,
        provider_gate=(
            ProviderKeyGate(sessionmaker, limits)
            if isinstance(limits, ProviderLimitsSettings)
            else None
        ),
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        defaults_root=settings.defaults_root,
        mcp=settings.mcp,
        billing_config=billing_config,
        markup=settings.billing.markup,
        fernet=fernet,
        github_fallback_pat=None,
        github_app_id=settings.github_app.app_id,
        github_app_private_key=_reveal(settings.github_app.private_key),
        agent_github_app=settings.github_app,
        github_mcp_router=_github_mcp_router(settings),
        public_url=str(settings.mcp.public_url) if settings.mcp.public_url is not None else None,
        relay_unscoped=settings.mcp_identity.unscoped_names,
        web_links=WebLinks.from_settings(web if isinstance(web, WebSettings) else None),
        tool_safety=settings.tool_safety,
        microsoft_send=settings.microsoft_accounts.configured,
        preparation_gate=PreparationGate(_preparation_limit(settings)),
        openai_daily_model_cap_usd=settings.billing.openai_daily_model_cap_usd,
        gemini_daily_model_cap_usd=settings.billing.gemini_daily_model_cap_usd,
        selfhosted_daily_model_cap_usd=settings.billing.selfhosted_daily_model_cap_usd,
        openai_project=_openai_project(settings),
        provider_ceiling=ProviderCeiling(settings.provider_daily_ceiling_usd.model_dump()),
        turn_context=(
            build_turn_context_fetch(
                context,
                credentials=functools.partial(
                    resolve_agent_mcp_credentials, sessionmaker=sessionmaker, fernet=fernet
                ),
                id_key=id_key,
            )
            if fernet is not None and isinstance(context, McpContextSettings)
            else None
        ),
        given_context=(
            GivenContext(
                build_connections(
                    sessions=sessionmaker, client=anthropic, fernet=fernet, settings=whole
                ),
                whole.mcp_context,
                id_key,
            )
            if fernet is not None and whole is not None
            else None
        ),
        platform_skills=load_platform_skills(
            settings.defaults_root, features=settings.configured_features
        ),
    )
