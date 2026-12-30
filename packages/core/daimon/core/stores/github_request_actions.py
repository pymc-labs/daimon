"""Apply an admin's GitHub request decision and wake the waiting chat."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Literal

from daimon.core._models import (
    Account,
    AgentGitHubGrantDraft,
    GitHubAccessRequest,
    TenantGitHubRepo,
)
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.features.staged import github_person_mode
from daimon.core.github_person_decisions import decide_request
from daimon.core.stores import github_access
from daimon.core.stores.github_access import (
    InstallationLimitError,
    ReadOnlyMultiInstallationError,
    SessionVaultBudgetError,
    read_person_request_facts_in_session,
)
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    grant_wake_key,
    is_person_wait,
    ready_and_continue,
    require_admin_wait,
)
from daimon.core.stores.github_links import account_link_status
from daimon.core.stores.github_lock_order import WorkspaceLock, acquire_github_locks
from daimon.core.stores.github_panel_grants import (
    activate_grants,
    load_grants_panel,
    stage_panel_grant,
)
from daimon.core.stores.github_person_identity import resolve as resolve_identity
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.tenants import live_tenant_ids
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def lock_confirmed_request_repos(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    approved_by_account_id: uuid.UUID,
    extra_repo_ids: set[int] | None = None,
    pending_requests: list[GitHubAccessRequest] | None = None,
    workspace: WorkspaceLock = "share",
) -> tuple[uuid.UUID, ...]:
    """Prelock all repos a confirmation may activate before it locks agents."""
    await acquire_github_locks(session, tenant_id=tenant_id, workspace=workspace, grants=True)
    requests = pending_requests
    if requests is None:
        requests = list(
            await session.scalars(
                select(GitHubAccessRequest).where(
                    GitHubAccessRequest.tenant_id == tenant_id,
                    GitHubAccessRequest.approved_by_account_id == approved_by_account_id,
                    GitHubAccessRequest.status == "waiting_github",
                    GitHubAccessRequest.expires_at > datetime.now(UTC),
                )
            )
        )
    names = {name.casefold() for request in requests for name in request.repo_names}
    agent_ids = {request.agent_id for request in requests}
    repo_ids = set(extra_repo_ids or ())
    if names:
        repos = await session.execute(
            select(TenantGitHubRepo.repo_id, TenantGitHubRepo.repo_full_name).where(
                TenantGitHubRepo.tenant_id == tenant_id
            )
        )
        repo_ids.update(repo_id for repo_id, name in repos if name.casefold() in names)
    if agent_ids:
        repo_ids.update(
            await session.scalars(
                select(AgentGitHubGrantDraft.repo_id).where(
                    AgentGitHubGrantDraft.tenant_id == tenant_id,
                    AgentGitHubGrantDraft.agent_id.in_(agent_ids),
                )
            )
        )
    await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        repository_ids=frozenset(repo_ids),
        repository_query=(
            select(TenantGitHubRepo)
            .where(TenantGitHubRepo.tenant_id == tenant_id, TenantGitHubRepo.repo_id.in_(repo_ids))
            .order_by(TenantGitHubRepo.repo_id, TenantGitHubRepo.scope_agent_id)
        )
        if repo_ids
        else None,
    )
    return tuple(request.id for request in requests)


async def _go_on_with_grant(session: AsyncSession, request: GitHubAccessRequest) -> None:
    """Queue the waiting work of an agent that has its repo now."""
    if await account_link_status(session, account_id=request.requester_account_id):
        await ready_and_continue(session, tenant_id=request.tenant_id, request_id=request.id)
    elif request.requested_work:
        # Continue the same request once so it can show the personal link card.
        # The request stays open; linking later queues its final continuation.
        await record_continuation(
            session,
            tenant_id=request.tenant_id,
            platform=request.platform,
            parent_channel_id=request.parent_channel_id,
            thread_id=request.thread_id,
            requester_account_id=request.requester_account_id,
            requester_external_user_id=request.requester_platform_user_id,
            target_ma_agent_id=request.ma_agent_id,
            target_name=request.agent_name,
            reason="github_access_ready",
            attended=True,
            idempotency_key=grant_wake_key(request.id),
            requested_work=request.requested_work,
            available_at=datetime.now(UTC),
        )


async def go_on_with_granted_dms(
    session: AsyncSession, *, needs_fetch: list[AccessRequest] | None = None
) -> int:
    """Go on with each request in a direct message whose repo an admin has added since.

    No admin is asked there, so none answers its card: they add the repo in the server. This
    grants nothing. Only a grant newer than the request counts, so an agent that asks again with
    the repo already granted is not woken over and over.
    """
    eligible = (
        GitHubAccessRequest.thread_id.startswith(DM_SCOPE_PREFIX),
        GitHubAccessRequest.status == "open",
        GitHubAccessRequest.approved_by_account_id.is_(None),
        GitHubAccessRequest.expires_at > datetime.now(UTC),
        GitHubAccessRequest.tenant_id.in_(live_tenant_ids()),
    )
    tenants = await session.scalars(
        select(GitHubAccessRequest.tenant_id)
        .where(*eligible)
        .distinct()
        .order_by(GitHubAccessRequest.tenant_id)
    )
    count = 0
    for tenant_id in sorted(set(tenants)):
        locked = await acquire_github_locks(
            session,
            tenant_id=tenant_id,
            grants=True,
            workspace="share",
            request_query=select(GitHubAccessRequest).where(
                *eligible, GitHubAccessRequest.tenant_id == tenant_id
            ),
            request_skip_locked=True,
        )
        for request in locked.requests:
            if is_person_wait(request):
                continue
            granted = {
                repo.repo_full_name.casefold(): grant
                for grant, repo in await github_access.agent_repository_inventory(
                    session, tenant_id=request.tenant_id, agent_id=request.agent_id
                )
                if grant.ceiling_access == "write" and grant.granted_at >= request.created_at
            }
            added = [granted.get(name.casefold()) for name in request.repo_names]
            by = next((grant.granted_by_account_id for grant in added if grant is not None), None)
            if None in added or by is None:
                continue
            mode_on = await github_person_mode(session, request.tenant_id, request.agent_id) == "on"
            if mode_on:
                identity = await resolve_identity(session, account_id=request.requester_account_id)
                facts = await read_person_request_facts_in_session(
                    session,
                    tenant_id=request.tenant_id,
                    agent_id=request.agent_id,
                    account_id=request.requester_account_id,
                    repo_name=request.repo_names[0],
                    expected_mode="on",
                    expected_identity=identity,
                )
                outcome = decide_request(
                    person=facts.person,
                    agent_has_repo=facts.connected is not None and facts.grant is not None,
                    workspace_limit=facts.connected.max_access if facts.connected else "write",
                    grant_ceiling=facts.grant.ceiling_access if facts.grant else "write",
                    own_level=facts.own_level,
                )
                if outcome == "person_wait" and facts.person == "unsettled":
                    if needs_fetch is not None:
                        needs_fetch.append(AccessRequest.model_validate(request))
                    continue
                if outcome in ("refused", "limit"):
                    request.status = "cancelled"
                    request.updated_at = datetime.now(UTC)
                    request.dm_settled_outcome = outcome
                    count += 1
                    continue
                if outcome != "ready":
                    continue
            request.approved_by_account_id = by
            if mode_on:
                await ready_and_continue(
                    session, tenant_id=request.tenant_id, request_id=request.id
                )
            else:
                await _go_on_with_grant(session, request)
            count += 1
    return count


async def approve_connected_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
) -> bool:
    """Add every requested connected repo with today's limits, then resume once."""
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    actor = await session.get(Account, account_id)
    if actor is None or actor.tenant_id != tenant_id or actor.role != "admin":
        raise ValueError("Only an admin can approve this request.")
    # Read enough to name every repo lock before taking the request row lock.
    request = await session.get(GitHubAccessRequest, request_id)
    if request is not None and request.tenant_id == tenant_id:
        require_admin_wait(request)
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status != "open"
        or request.expires_at <= datetime.now(UTC)
    ):
        return False
    requester = await session.get(Account, request.requester_account_id)
    if requester is None or requester.tenant_id != tenant_id:
        return False
    panel = await load_grants_panel(
        session, tenant_id=tenant_id, agent_id=request.agent_id, agent_name=request.agent_name
    )
    selected = [
        next(
            (repo for repo in panel.repos if repo.full_name.casefold() == name.casefold()),
            None,
        )
        for name in request.repo_names
    ]
    if any(repo is None for repo in selected):
        raise ValueError("Connect the repo first.")
    draft_ids = set(
        await session.scalars(
            select(AgentGitHubGrantDraft.repo_id).where(
                AgentGitHubGrantDraft.tenant_id == tenant_id,
                AgentGitHubGrantDraft.agent_id == request.agent_id,
            )
        )
    )
    repo_ids = draft_ids | {repo.repo_id for repo in selected if repo is not None}
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        repository_ids=frozenset(repo_ids),
        repository_query=(
            select(TenantGitHubRepo)
            .where(TenantGitHubRepo.tenant_id == tenant_id, TenantGitHubRepo.repo_id.in_(repo_ids))
            .order_by(TenantGitHubRepo.repo_id, TenantGitHubRepo.scope_agent_id)
        ),
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    request = locked.requests[0] if locked.requests else None
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status != "open"
        or request.expires_at <= datetime.now(UTC)
    ):
        return False
    require_admin_wait(request)
    for repo in selected:
        assert repo is not None
        ceiling: Literal["write"] = "write"
        await stage_panel_grant(
            session,
            tenant_id=tenant_id,
            agent_id=request.agent_id,
            repo_id=repo.repo_id,
            baseline_access=ceiling,
            ceiling_access=ceiling,
            account_id=account_id,
            is_working_repo=repo.working,
        )
    await activate_grants(
        session,
        tenant_id=tenant_id,
        agent_id=request.agent_id,
        account_id=account_id,
        agent_name=request.agent_name,
    )
    request.approved_by_account_id = account_id
    if await github_person_mode(session, tenant_id, request.agent_id) == "on":
        await ready_and_continue(session, tenant_id=tenant_id, request_id=request_id)
    else:
        await _go_on_with_grant(session, request)
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=request.agent_id,
        platform=request.platform,
        platform_user_id=None,
        tool_name="github_access_request",
        operation="github_grant",
        outcome="allowed",
        reason="admin approved waiting GitHub request",
        github_repo_ids=[repo.repo_id for repo in selected if repo is not None],
    )
    return True


async def approve_connection_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
) -> bool:
    """Remember the one admin decision while GitHub confirmation is pending."""
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    actor = await session.get(Account, account_id)
    if actor is None or actor.tenant_id != tenant_id or actor.role != "admin":
        raise ValueError("Only an admin can connect repos.")
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    request = locked.requests[0] if locked.requests else None
    if request is not None and request.tenant_id == tenant_id:
        require_admin_wait(request)
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status != "open"
        or request.expires_at <= datetime.now(UTC)
    ):
        return False
    request.status = "waiting_github"
    request.approved_by_account_id = account_id
    request.updated_at = datetime.now(UTC)
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=request.agent_id,
        platform=request.platform,
        platform_user_id=None,
        tool_name="github_access_request",
        operation="github_connect",
        outcome="allowed",
        reason="admin approved waiting GitHub connection",
    )
    return True


async def finish_confirmed_requests(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    approved_by_account_id: uuid.UUID,
    prelocked_request_ids: tuple[uuid.UUID, ...] | None = None,
) -> int:
    """After GitHub confirms, add approved repos with the confirmed abilities."""
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    if prelocked_request_ids is None:
        prelocked_request_ids = await lock_confirmed_request_repos(
            session,
            tenant_id=tenant_id,
            approved_by_account_id=approved_by_account_id,
            workspace="share",
        )
    query = select(GitHubAccessRequest).where(
        GitHubAccessRequest.tenant_id == tenant_id,
        GitHubAccessRequest.approved_by_account_id == approved_by_account_id,
        GitHubAccessRequest.status == "waiting_github",
        GitHubAccessRequest.expires_at > datetime.now(UTC),
    )
    query = query.where(GitHubAccessRequest.id.in_(prelocked_request_ids))
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=query.order_by(GitHubAccessRequest.id),
        request_skip_locked=True,
    )
    rows = list(locked.requests)
    count = 0
    for row in rows:
        # A different confirmed ability or a still-missing repo needs a new decision.
        row.status = "open"
        row.approved_by_account_id = None
        try:
            async with session.begin_nested():
                if await approve_connected_request(
                    session,
                    tenant_id=tenant_id,
                    request_id=row.id,
                    account_id=approved_by_account_id,
                ):
                    count += 1
        except (InstallationLimitError, SessionVaultBudgetError, ReadOnlyMultiInstallationError):
            raise
        except ValueError:
            continue
    return count
