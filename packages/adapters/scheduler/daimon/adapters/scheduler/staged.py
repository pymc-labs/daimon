"""Scheduler passes for staged switches, without a transaction around GitHub calls."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

import httpx
import structlog
from daimon.adapters.scheduler.boundary import scheduler_step
from daimon.core import github_person_answers
from daimon.core._models import (
    AgentGitHubGrant,
    GitHubAccessRequest,
    GitHubAccountAccess,
    GitHubRouterSession,
    ThreadSession,
)
from daimon.core.config import Settings
from daimon.core.features.deployment import deployment_value
from daimon.core.features.registry import FEATURES
from daimon.core.features.staged import StagedSwitch, github_person_mode, switch_on
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_access, staged_switches
from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)
Step = Callable[[async_sessionmaker[AsyncSession], Settings, uuid.UUID], Awaitable[None]]


@dataclass(frozen=True)
class StagedLoop:
    switch: StagedSwitch
    name: str
    step: Step


def registered(declared: Iterable[tuple[StagedSwitch, str, Step | None]]) -> tuple[StagedLoop, ...]:
    return tuple(StagedLoop(s, name, step) for s, name, step in declared if step is not None)


async def keep_warm(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    tenant_id: uuid.UUID,
    *,
    http: httpx.AsyncClient | None = None,
) -> None:
    """Fill active people's answers; each HTTP response lands in its own transaction."""
    since = datetime.now(UTC) - timedelta(hours=24)
    async with sessions.begin() as session:
        agent_ids = set(
            await session.scalars(
                select(AgentGitHubGrant.agent_id)
                .where(
                    AgentGitHubGrant.tenant_id == tenant_id, AgentGitHubGrant.app_visible.is_(True)
                )
                .distinct()
            )
        )
        recent = list(
            await session.execute(
                select(
                    ThreadSession.ma_agent_id,
                    ThreadSession.account_id,
                    ThreadSession.last_turn_at,
                    ThreadSession.ma_session_id,
                ).where(
                    ThreadSession.tenant_id == tenant_id,
                    ThreadSession.status == "live",
                    ThreadSession.last_turn_at >= since,
                    ThreadSession.ma_agent_id.is_not(None),
                )
            )
        )
        routers = list(
            await session.execute(
                select(
                    GitHubRouterSession.agent_id,
                    GitHubRouterSession.account_id,
                    GitHubRouterSession.id,
                ).where(
                    GitHubRouterSession.tenant_id == tenant_id,
                    GitHubRouterSession.closed_at.is_(None),
                    GitHubRouterSession.expires_at > datetime.now(UTC),
                )
            )
        )
        requests = list(
            await session.execute(
                select(
                    GitHubAccessRequest.agent_id, GitHubAccessRequest.requester_account_id
                ).where(
                    GitHubAccessRequest.tenant_id == tenant_id,
                    GitHubAccessRequest.status.in_(("open", "waiting_github")),
                )
            )
        )
        oldest = {
            (agent_id, account_id): fresh_until
            for agent_id, account_id, fresh_until in await session.execute(
                select(
                    AgentGitHubGrant.agent_id,
                    GitHubAccountAccess.account_id,
                    func.min(GitHubAccountAccess.fresh_until),
                )
                .join(
                    GitHubAccountAccess,
                    and_(
                        GitHubAccountAccess.tenant_id == AgentGitHubGrant.tenant_id,
                        GitHubAccountAccess.repo_id == AgentGitHubGrant.repo_id,
                    ),
                )
                .where(AgentGitHubGrant.tenant_id == tenant_id)
                .group_by(AgentGitHubGrant.agent_id, GitHubAccountAccess.account_id)
            )
        }
        modes = {
            agent_id: await github_person_mode(session, tenant_id, agent_id)
            for agent_id in agent_ids
        }
    people: dict[tuple[uuid.UUID, uuid.UUID | None], bool] = {}
    session_ids: dict[tuple[uuid.UUID, uuid.UUID | None], set[str]] = {}
    for ma_agent_id, account_id, _, session_id in recent:
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)
        if agent_id in agent_ids:
            people[(agent_id, account_id)] = True
            session_ids.setdefault((agent_id, account_id), set()).add(session_id)
    for agent_id, account_id, router_id in routers:
        if agent_id in agent_ids:
            people[(agent_id, account_id)] = True
            session_ids.setdefault((agent_id, account_id), set()).add(str(router_id))
    for agent_id, account_id in requests:
        if agent_id in agent_ids:
            people.setdefault((agent_id, account_id), False)
    for (agent_id, account_id), _ in sorted(
        people.items(),
        key=lambda item: (
            not item[1],
            oldest.get(item[0], datetime.min.replace(tzinfo=UTC)),
        ),
    ):
        mode = modes[agent_id]
        if mode in ("shadow", "on"):
            await github_person_answers.ensure(
                sessions,
                settings,
                None,
                tenant_id,
                agent_id,
                account_id,
                mode=mode,
                wait=None,
                background=True,
                http=http,
            )
            if mode == "shadow":
                async with sessions.begin() as session:
                    reach = await github_access.request_repositories(
                        session,
                        tenant_id=tenant_id,
                        agent_id=agent_id,
                        asker=github_access.asker_or_unknown(
                            account_id,
                            github_access.NoPerson.NO_ACCOUNT,
                        ),
                    )
                if reach.would is not None:
                    for session_id in sorted(session_ids.get((agent_id, account_id), ())):
                        _log.info(
                            "github_user_access.would",
                            tenant_id=str(tenant_id),
                            agent_id=str(agent_id),
                            session_id=session_id,
                            withheld=reach.withheld,
                        )
            _log.info(
                "github_user_access.keep_warm", tenant_id=str(tenant_id), agent_id=str(agent_id)
            )


_DECLARED: Final[tuple[tuple[StagedSwitch, str, Step | None], ...]] = (
    ("github_user_access", "github_access_keep_warm", keep_warm),
)
LOOPS: Final[tuple[StagedLoop, ...]] = registered(_DECLARED)


async def _maybe_on(session: AsyncSession, switch: StagedSwitch) -> list[uuid.UUID]:
    server = deployment_value(None, FEATURES[switch])
    include_shadow = switch == "github_user_access"
    on_for_all = server is not None and (
        server.value in ("on", "shadow") if include_shadow else server.value == "on"
    )
    return await staged_switches.live_tenants_maybe_on(
        session, key=switch, on_for_all=on_for_all, include_shadow=include_shadow
    )


@scheduler_step
async def run_staged_loop(
    loop: StagedLoop, sessionmaker: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """One pass over eligible workspaces; the step opens only short transactions."""
    async with sessionmaker() as session:
        tenants = await _maybe_on(session, loop.switch)
    for tenant in tenants:
        if loop.switch != "github_user_access":
            async with sessionmaker() as session:
                if not await switch_on(session, tenant, loop.switch):
                    continue
        await loop.step(sessionmaker, settings, tenant)
