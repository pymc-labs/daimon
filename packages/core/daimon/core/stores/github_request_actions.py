"""Apply an admin's GitHub request decision and wake the waiting chat."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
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
from daimon.core.stores import github_access
from daimon.core.stores.github_access import (
    InstallationLimitError,
    ReadOnlyMultiInstallationError,
    SessionVaultBudgetError,
)
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    continue_or_abort,
    finished_by_release_before,
    handed_out_for_turn,
    is_person_wait,
    lock_open_request,
    retire_open_request,
)
from daimon.core.stores.github_lock_order import WorkspaceLock, acquire_github_locks
from daimon.core.stores.github_panel_grants import activate_grants, stage_panel_grant
from daimon.core.stores.github_request_choices import (
    RequestOver,
    admin_choices,
    request_refusal,
)
from daimon.core.stores.security_audit import append_event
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


async def go_on_with_granted_dms(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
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
    count = 0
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
    now = datetime.now(UTC)
    for request in locked.requests:
        if request.expires_at <= now or is_person_wait(request):
            continue
        if await finished_by_release_before(session, request, now=now):
            continue  # Seen here only when its approver's account is gone.
        by = await _new_grant_by(session, request)
        if by is None:
            continue
        await continue_or_abort(
            session, tenant_id=request.tenant_id, request_id=request.id, now=now, approved_by=by
        )
        count += 1
    return count


async def _new_grant_by(session: AsyncSession, request: GitHubAccessRequest) -> uuid.UUID | None:
    """Who gave the agent the request's repos since it was made, if someone did."""
    mode = await github_person_mode(session, request.tenant_id, request.agent_id)
    granted = await github_access.granted_repositories(
        session,
        tenant_id=request.tenant_id,
        agent_id=request.agent_id,
        ability="write" if request.required_ability == "write" else "read",
        mode=mode,
        granted_since=request.created_at,
    )
    added = [granted.get(name.casefold()) for name in request.repo_names]
    if None in added:
        return None
    return next((grant.granted_by_account_id for grant in added if grant is not None), None)


@dataclass(frozen=True)
class SettledWait:
    """What a turn's call did with the request its person had waiting.

    The card of `handed_out` or `ended` may change. Another turn's request that stays open is in
    neither, and its card stays as it is."""

    served: bool = True
    """False when the answer was `ready` and the repo gets no token: the call goes on as for an
    agent without access."""

    handed_out: uuid.UUID | None = None
    """This turn's own request: its work is in the queue, so the turn must not do it."""
    now: bool = False
    """Whether this call queued it."""
    ended: AccessRequest | None = None


async def settle_wait_before_answer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    thread_id: str,
    requester_account_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_name: str,
    requested_work: str | None,
    turn_origin_id: uuid.UUID,
    answer: Literal["ready", "limit", "refused"] | None,
) -> SettledWait:
    """Settle the saved request before a turn's call for `repo_name` is answered with `answer`.

    The work of a saved request is started only by its own queue entry. A turn never does the work
    of a request it saved: its session got its GitHub access when it was prepared and may have no
    token for a repo granted since. And it never ends another turn's admin wait, which is other
    work. `answer` is None when the call will save a request instead.

    `ready` holds only for a repo that gets a token in this person's turns, by the same selection
    as their token preparation, under the caller's grant locks. The scheduled pass has no person
    to ask about (`granted_repositories`).
    """
    handed_out = await handed_out_for_turn(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        requester_account_id=requester_account_id,
        agent_id=agent_id,
        repo_name=repo_name,
        turn_origin_id=turn_origin_id,
    )
    if handed_out is not None:
        return SettledWait(handed_out=handed_out)
    if answer is None:
        return SettledWait()
    if answer == "ready":
        # The person is known here, so this asks what their own tokens cover.
        reach = await github_access.request_repositories(
            session, tenant_id=tenant_id, agent_id=agent_id, asker=requester_account_id
        )
        tokens = github_access.rows_given_a_token(*github_access.admissible_grant_rows(reach.rows))
        if not any(
            level == "write" and repo.repo_full_name.casefold() == repo_name.casefold()
            for _, repo, level in tokens
        ):
            return SettledWait(served=False)
    row = await lock_open_request(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        requester_account_id=requester_account_id,
        agent_id=agent_id,
    )
    now = datetime.now(UTC)
    if row is None or row.expires_at <= now:
        return SettledWait()
    same_repo = repo_name.casefold() in {name.casefold() for name in row.repo_names}
    own = row.turn_origin_id == turn_origin_id
    if own and same_repo and answer == "ready":
        if requested_work:
            row.requested_work = requested_work[:500]
        by = None
        if row.approved_by_account_id is None and not is_person_wait(row):
            by = await _new_grant_by(session, row)
        await continue_or_abort(
            session, tenant_id=tenant_id, request_id=row.id, now=now, approved_by=by
        )
        return SettledWait(handed_out=row.id, now=True)
    if not (own and same_repo) and (
        not is_person_wait(row)
        or (own and answer == "ready")
        or (not same_repo and await github_person_mode(session, tenant_id, agent_id) != "on")
    ):
        return SettledWait()
    # An earlier turn's personal wait ends here: the person's next turn with access goes on for
    # them ("linked it, go on"), and leaving the wait open would start its work twice. The limit:
    # other work asked for at that moment replaces the work that waited.
    ended = AccessRequest.model_validate(row)
    await retire_open_request(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        requester_account_id=requester_account_id,
        agent_id=agent_id,
        only=row.id,
        now=now,
    )
    return SettledWait(ended=ended)


async def _hold_admin(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> None:
    """Hold the deciding account's row, so that its role stays as `admin_choices` reads it."""
    await session.scalar(
        select(Account.id)
        .where(Account.id == account_id, Account.tenant_id == tenant_id)
        .with_for_update(read=True)
    )


async def _locked_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    now: datetime | None,
    repo_ids: frozenset[int] = frozenset(),
) -> GitHubAccessRequest | None:
    """Hold the request, and the connections of the repos its approval saves.

    One that the release before this one finished is closed here, for Approve, Connect and Decline.
    A confirmation closes it in `finish_confirmed_requests`."""
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        repository_ids=repo_ids,
        repository_query=(
            select(TenantGitHubRepo)
            .where(TenantGitHubRepo.tenant_id == tenant_id, TenantGitHubRepo.repo_id.in_(repo_ids))
            .order_by(TenantGitHubRepo.repo_id, TenantGitHubRepo.scope_agent_id)
        )
        if repo_ids
        else None,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    request = locked.requests[0] if locked.requests else None
    if request is None or request.tenant_id != tenant_id:
        return None
    await finished_by_release_before(session, request, now=now or datetime.now(UTC))
    return request


def _goes_through(refusal: ValueError | None) -> bool:
    """False when the request no longer waits for it. Raises any other refusal, in public words."""
    if refusal is None:
        return True
    if isinstance(refusal, RequestOver):
        return False
    raise refusal


async def _repo_ids_to_lock(session: AsyncSession, request: GitHubAccessRequest) -> frozenset[int]:
    """Every repo an approval may save: the ones asked for, and the agent's waiting changes."""
    names = {name.casefold() for name in request.repo_names}
    connected = await session.execute(
        select(TenantGitHubRepo.repo_id, TenantGitHubRepo.repo_full_name).where(
            TenantGitHubRepo.tenant_id == request.tenant_id
        )
    )
    waiting = await session.scalars(
        select(AgentGitHubGrantDraft.repo_id).where(
            AgentGitHubGrantDraft.tenant_id == request.tenant_id,
            AgentGitHubGrantDraft.agent_id == request.agent_id,
        )
    )
    return frozenset(
        {*waiting, *(repo_id for repo_id, name in connected if name.casefold() in names)}
    )


async def approve_connected_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime | None = None,
) -> bool:
    """Add every requested connected repo with today's limits, then resume once.

    `now` is the caller's own decision time; without it the clock is read after the last
    lock the decision waits for.
    """
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    asked = await session.get(GitHubAccessRequest, request_id)
    if asked is None or asked.tenant_id != tenant_id:
        return False
    # The agent can be moved to another id during the wait; the locks are for this one.
    target = (asked.agent_id, asked.ma_agent_id, asked.requester_account_id)
    request = await _locked_request(
        session,
        tenant_id=tenant_id,
        request_id=request_id,
        now=now,
        repo_ids=await _repo_ids_to_lock(session, asked),
    )
    await _hold_admin(session, tenant_id=tenant_id, account_id=account_id)
    current = now or datetime.now(UTC)
    if request is None or target != (
        request.agent_id,
        request.ma_agent_id,
        request.requester_account_id,
    ):
        return False
    choices = await admin_choices(session, request, account_id=account_id, now=current)
    if not _goes_through(choices.refused.get("approve")):
        return False
    for repo in choices.addable:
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
    # Linked or not: the turn itself applies what the asker may reach.
    await continue_or_abort(
        session, tenant_id=tenant_id, request_id=request_id, now=current, approved_by=account_id
    )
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
        occurred_at=current,
        github_repo_ids=[repo.repo_id for repo in choices.addable],
    )
    return True


async def approve_connection_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime | None = None,
) -> bool:
    """Remember the one admin decision while GitHub confirmation is pending.

    `now` as for `approve_connected_request`.
    """
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    request = await _locked_request(session, tenant_id=tenant_id, request_id=request_id, now=now)
    await _hold_admin(session, tenant_id=tenant_id, account_id=account_id)
    current = now or datetime.now(UTC)
    if request is None:
        return False
    choices = await admin_choices(session, request, account_id=account_id, now=current)
    if not _goes_through(choices.refused.get("connect")):
        return False
    request.status = "waiting_github"
    request.approved_by_account_id = account_id
    request.updated_at = current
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
        occurred_at=current,
    )
    return True


async def decline_admin_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    now: datetime | None = None,
) -> bool:
    """End a request that still waits for an admin. One that is over stays as it is.

    It rests on the locked request alone, so an admin can always end a request: also when its
    repos, its agent or the access settings can't be read.
    """
    request = await _locked_request(session, tenant_id=tenant_id, request_id=request_id, now=now)
    current = now or datetime.now(UTC)
    if request is None:
        return False
    if not _goes_through(await request_refusal(session, request, now=current)):
        return False
    request.status = "declined"
    request.updated_at = current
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
    now = datetime.now(UTC)
    rows = [row for row in locked.requests if row.expires_at > now]
    count = 0
    for row in rows:
        if await finished_by_release_before(session, row, now=now):
            continue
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
                    now=now,
                ):
                    count += 1
        except (InstallationLimitError, SessionVaultBudgetError, ReadOnlyMultiInstallationError):
            raise
        except ValueError:
            continue
    return count
