"""Preconditions and agent/environment resolution for session creation.

MA session creation itself lives in ``daimon.core.sessions.create_session``;
this module owns the "can we create?" and "which agent/env?" steps.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Literal

import asyncpg.exceptions  # type: ignore[reportMissingTypeStubs]
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaEnvironment, BetaManagedAgentsAgent
from daimon.adapters.cli.mux_compat import retrieve_environment
from daimon.core.agent_record_ports import claude_cannot_run
from daimon.core.config import Settings
from daimon.core.defaults.provisioning import reconcile_tenant_defaults
from daimon.core.errors import DaimonError
from daimon.core.ma_resolver import (
    MAResolverMissError,
    ResolverCache,
    resolve_agent,
    resolve_environment,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.scope import (
    DeploymentDefault,
    ScopeContext,
    TenantConfigRow,
    TenantScopeRef,
)
from daimon.core.stores.scoped_config_read import get_scope, resolve
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

BootstrapErrorKind = Literal[
    "db_not_migrated",
    "defaults_missing",
    "no_default_agent",
    "no_default_environment",
    "agent_not_found",
    "agent_backend",
    "environment_not_found",
    "tenant_not_found",
    "tenant_override_conflict",
    "tenant_override_invalid",
]


class SessionBootstrapError(DaimonError):
    def __init__(self, kind: BootstrapErrorKind, message: str) -> None:
        super().__init__(message)
        self.kind: BootstrapErrorKind = kind
        self.message: str = message


async def check_preconditions(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    default: DeploymentDefault,
) -> None:
    try:
        async with sessionmaker() as s:
            raw = await get_scope(s, scope=TenantScopeRef(tenant_id=tenant_id))
    except (ProgrammingError, asyncpg.exceptions.UndefinedTableError) as err:
        raise SessionBootstrapError(
            "db_not_migrated",
            "database not migrated.\n  run: uv run alembic upgrade head\n"
            "  (with DAIMON_DATABASE_URL set to your target DB)",
        ) from err
    cfg = raw if isinstance(raw, TenantConfigRow) else None
    tenant_agent_name = cfg.agent_name if cfg is not None else None
    # A tenant is ready when an agent name resolves from EITHER an explicit
    # tenant_config row OR the injected deployment default (config.yaml). The
    # latter is the one-click path: a fresh tenant with zero config rows.
    if tenant_agent_name is None and default.agent_name is None:
        raise SessionBootstrapError(
            "defaults_missing",
            "system defaults not loaded.\n  run: daimon defaults apply\n"
            "  (or ask your administrator to run it in a shared deployment)",
        )


async def configured_names(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_flag: str | None,
    default: DeploymentDefault,
) -> tuple[str, str | None]:
    """The agent name (the flag, else the configured one) and the configured environment name."""
    context = ScopeContext(account_id=account_id, tenant_id=tenant_id)
    async with session_factory() as session:
        resolved = await resolve(session, context=context, default=default)
    agent_name = agent_flag or resolved.agent_name
    if agent_name is None:
        raise SessionBootstrapError(
            "no_default_agent",
            "no default agent configured. run: daimon defaults apply, or pass --agent NAME",
        )
    return agent_name, resolved.environment_name


async def resolve_agent_and_environment(
    session_factory: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_flag: str | None,
    environment_flag: str | None,
    defaults_root: Path,
    default: DeploymentDefault,
    cache: ResolverCache,
    settings: Settings | None,
) -> tuple[BetaManagedAgentsAgent, BetaEnvironment]:
    """Resolve names via scoped config, then ids via ma_resolver, then re-retrieve
    full SDK objects (downstream callers consume BetaManagedAgentsAgent /
    BetaEnvironment fields beyond .id). MAResolverMissError is mapped to the
    existing SessionBootstrapError taxonomy so caller UX is unchanged."""
    agent_name, configured_env = await configured_names(
        session_factory,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_flag=agent_flag,
        default=default,
    )
    env_name = environment_flag or configured_env
    if env_name is None:
        raise SessionBootstrapError(
            "no_default_environment",
            "no default environment configured. run: daimon defaults apply, "
            "or pass --environment NAME",
        )

    try:
        agent_id = await resolve_agent(
            anthropic,
            tenant_id=tenant_id,
            daimon_tag=agent_name,
            cached_id=None,
            apply_callable=lambda: reconcile_tenant_defaults(
                anthropic,
                session_factory,
                defaults_root,
                tenant_id=tenant_id,
                public_url=None,
                settings=settings,
            ),
            cache=cache,
            records=session_factory,
        )
    except MAResolverMissError as err:
        raise SessionBootstrapError(
            "agent_not_found",
            f"no agent named {agent_name!r} found on MA for this tenant.",
        ) from err
    if text := claude_cannot_run(agent_id, agent_name, "Pass --agent NAME for a Claude agent."):
        raise SessionBootstrapError("agent_backend", text)
    try:
        env_id = await resolve_environment(
            anthropic,
            tenant_id=tenant_id,
            daimon_tag=env_name,
            cached_id=None,
            apply_callable=lambda: reconcile_tenant_defaults(
                anthropic,
                session_factory,
                defaults_root,
                tenant_id=tenant_id,
                public_url=None,
                settings=settings,
            ),
            cache=cache,
            records=session_factory,
            agent_id=agent_id,
        )
    except MAResolverMissError as err:
        raise SessionBootstrapError(
            "environment_not_found",
            f"no environment named {env_name!r} found on MA for this tenant.",
        ) from err
    # (a)-pattern re-retrieve: resolver returns the live MA id; we re-fetch the
    # full SDK objects so downstream code (create_session, name printing) has
    # access to fields beyond .id. Small TOCTOU window is acceptable for the CLI.
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))
    agent = await retrieve_agent(anthropic, agent_id, scope=scope, records=session_factory)
    env = await retrieve_environment(anthropic, env_id, scope=scope, records=session_factory)
    return agent, env
