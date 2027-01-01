"""Durable, asker-bound GitHub access decisions for unfinished thread work.

This store records intent and decisions. Dispatching a continued turn belongs
to the platform continuation dispatcher after it can preserve finished work.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Literal

import httpx
from cryptography.fernet import MultiFernet
from daimon.core._models import (
    Account,
    GitHubAccessRequest,
    GitHubAccessRequestDelivery,
    PlatformPrincipal,
)
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.config import Settings
from daimon.core.db import allow_provider_lock_wait
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.task_continuations import (
    cancel_wake_row,
    get_continuation,
    record_continuation,
)
from daimon.core.stores.tenants import live_tenant_ids
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

RequestStatus = Literal["open", "waiting_github", "ready", "cancelled", "declined", "expired"]
_ACTIVE = ("open", "waiting_github")
_REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
_LIFETIME = timedelta(days=7)
PERSON_WAIT_ERROR = "This request isn't waiting for an admin."


async def lock_request_mode(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> Literal["off", "shadow", "on"]:
    """Hold the switch revision through the continuation's commit."""
    from daimon.core.features.staged import github_person_mode

    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    return await github_person_mode(session, tenant_id, agent_id)


def _thread_lock_key(
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    requester_account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> str:
    return f"github-access:{tenant_id}:{platform}:{thread_id}:{requester_account_id}:{agent_id}"


def is_person_wait(row: GitHubAccessRequest | AccessRequest) -> bool:
    return getattr(row, "waits_for", None) == "person"


def require_admin_wait(row: GitHubAccessRequest) -> None:
    if is_person_wait(row):
        raise ValueError(PERSON_WAIT_ERROR)


class AccessRequest(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    requester_account_id: uuid.UUID
    requester_platform_user_id: str
    platform: str
    parent_channel_id: str
    thread_id: str
    agent_id: uuid.UUID
    ma_agent_id: str
    agent_name: str
    repo_names: list[str]
    required_ability: Literal["read", "write"]
    waits_for: Literal["person"] | None
    approved_by_account_id: uuid.UUID | None
    requested_work: str | None
    status: RequestStatus
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    admin_notified_at: datetime | None
    admin_card_message_id: str | None = None
    resumed_at: datetime | None
    expiry_notice_sent_at: datetime | None = None
    turn_origin_id: uuid.UUID | None = None


class RequestDelivery(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    request_id: uuid.UUID
    recipient_account_id: uuid.UUID
    platform_user_id: str
    message_id: str | None
    delivered_at: datetime | None
    dismissed_at: datetime | None


class AdminRecipient(BaseModel):
    model_config = ConfigDict(frozen=True)

    account_id: uuid.UUID
    platform_user_id: str


async def list_server_admin_recipients(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    exclude_account_id: uuid.UUID | None = None,
    limit: int = 3,
) -> list[AdminRecipient]:
    rows = await session.execute(
        select(Account.id, PlatformPrincipal.external_id)
        .join(PlatformPrincipal, PlatformPrincipal.account_id == Account.id)
        .where(
            Account.tenant_id == tenant_id,
            Account.role == "admin",
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform == platform,
            *([Account.id != exclude_account_id] if exclude_account_id is not None else []),
        )
        .order_by(Account.id)
        .limit(limit)
    )
    return [
        AdminRecipient(account_id=account_id, platform_user_id=platform_user_id)
        for account_id, platform_user_id in rows
    ]


async def request_access(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    requester_account_id: uuid.UUID,
    requester_platform_user_id: str,
    platform: Literal["discord", "slack"],
    parent_channel_id: str,
    thread_id: str,
    agent_id: uuid.UUID,
    ma_agent_id: str,
    agent_name: str,
    repo_name: str,
    requested_work: str | None,
    is_admin: bool,
    required_ability: Literal["read", "write"] = "read",
    waits_for: Literal["person"] | None = None,
    turn_origin_id: uuid.UUID | None = None,
    now: datetime | None = None,
) -> AccessRequest:
    """Keep each approval card limited to one repo and its own ability.

    `turn_origin_id` is the turn that asks: only its own work counts as handed out for it.
    """
    current = now or datetime.now(UTC)
    if not _REPO_NAME.fullmatch(repo_name) or len(repo_name) > 255:
        raise ValueError("Name one GitHub repo as owner/repo.")
    if not thread_id or not parent_channel_id or not requester_platform_user_id:
        raise ValueError("This request needs a conversation and an asker.")
    await acquire_github_locks(session, tenant_id=tenant_id, workspace="share", grants=True)
    account = await session.get(Account, requester_account_id)
    if account is None or account.tenant_id != tenant_id:
        raise ValueError("GitHub requests are unavailable here.")
    key = _thread_lock_key(tenant_id, platform, thread_id, requester_account_id, agent_id)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=(
            select(GitHubAccessRequest).where(
                GitHubAccessRequest.tenant_id == tenant_id,
                GitHubAccessRequest.platform == platform,
                GitHubAccessRequest.thread_id == thread_id,
                GitHubAccessRequest.requester_account_id == requester_account_id,
                GitHubAccessRequest.agent_id == agent_id,
                GitHubAccessRequest.status.in_(_ACTIVE),
            )
        ),
    )
    row = locked.requests[0] if locked.requests else None
    if row is not None and row.expires_at <= current:
        row.status = "expired"
        row.updated_at = current
        await session.flush()
        row = None
    same_repo = row is not None and repo_name.casefold() in {
        name.casefold() for name in row.repo_names
    }
    if (
        row is not None
        and same_repo
        and await finished_by_release_before(session, row, now=current)
    ):
        row = None  # New work gets a request of its own.
    if row is not None and (
        not same_repo or row.required_ability != required_ability or row.waits_for != waits_for
    ):
        # Only one live card is allowed per thread. Supersede the old decision
        # so the new card cannot inherit its write access or approve its repo.
        await _cancel(session, row, now=current)
        row = None
    if row is None:
        if not is_admin and waits_for is None:
            since = current - timedelta(hours=24)
            count = await session.scalar(
                select(func.count(GitHubAccessRequest.id)).where(
                    GitHubAccessRequest.tenant_id == tenant_id,
                    GitHubAccessRequest.requester_account_id == requester_account_id,
                    GitHubAccessRequest.created_at >= since,
                    GitHubAccessRequest.waits_for.is_(None),
                )
            )
            if (count or 0) >= 3:
                raise ValueError("Your admins already have requests from you waiting.")
        row = GitHubAccessRequest(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            requester_account_id=requester_account_id,
            requester_platform_user_id=requester_platform_user_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=thread_id,
            agent_id=agent_id,
            ma_agent_id=ma_agent_id,
            agent_name=agent_name,
            repo_names=[],
            required_ability=required_ability,
            waits_for=waits_for,
            created_at=current,
            updated_at=current,
            expires_at=current + _LIFETIME,
        )
        session.add(row)
    row.repo_names = [repo_name]
    row.requested_work = requested_work[:500] if requested_work else None
    row.required_ability = required_ability
    row.agent_name = agent_name
    row.ma_agent_id = ma_agent_id
    row.turn_origin_id = turn_origin_id
    row.updated_at = current
    await session.flush()
    return AccessRequest.model_validate(row)


async def get_request(
    session: AsyncSession, *, tenant_id: uuid.UUID, request_id: uuid.UUID
) -> AccessRequest | None:
    row = await session.get(GitHubAccessRequest, request_id)
    return (
        AccessRequest.model_validate(row)
        if row is not None and row.tenant_id == tenant_id
        else None
    )


async def lookup_request(session: AsyncSession, *, request_id: uuid.UUID) -> AccessRequest | None:
    """Find a card's tenant; callers must verify its recipient before disclosing it."""
    row = await session.get(GitHubAccessRequest, request_id)
    return AccessRequest.model_validate(row) if row is not None else None


async def added_by_admin(session: AsyncSession, request: AccessRequest) -> bool:
    """Whether the account that added the request's repo is a stored admin of its server."""
    if request.approved_by_account_id is None:
        return False
    role = await session.scalar(
        select(Account.role).where(
            Account.id == request.approved_by_account_id, Account.tenant_id == request.tenant_id
        )
    )
    return role == "admin"


async def list_asker_requests(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime | None = None,
) -> list[AccessRequest]:
    current = now or datetime.now(UTC)
    rows = await session.scalars(
        select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.requester_account_id == account_id,
            GitHubAccessRequest.status.in_(_ACTIVE),
            GitHubAccessRequest.expires_at > current,
        )
        .order_by(GitHubAccessRequest.created_at.desc())
    )
    return [AccessRequest.model_validate(row) for row in rows]


async def list_thread_requests(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> list[tuple[AccessRequest, str | None]]:
    """Every request made in one conversation, newest first, with its asker's card."""
    rows = await session.execute(
        select(GitHubAccessRequest, GitHubAccessRequestDelivery.message_id)
        .outerjoin(
            GitHubAccessRequestDelivery,
            and_(
                GitHubAccessRequestDelivery.request_id == GitHubAccessRequest.id,
                GitHubAccessRequestDelivery.recipient_account_id
                == GitHubAccessRequest.requester_account_id,
            ),
        )
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.thread_id == thread_id,
        )
        .order_by(GitHubAccessRequest.created_at.desc())
    )
    return [(AccessRequest.model_validate(row), message_id) for row, message_id in rows]


async def tenants_with_open_requests(session: AsyncSession) -> list[uuid.UUID]:
    """Find live workspaces with an unexpired personal wait or direct-message admin wait."""
    return list(
        await session.scalars(
            select(GitHubAccessRequest.tenant_id)
            .where(
                GitHubAccessRequest.status.in_(_ACTIVE),
                or_(
                    GitHubAccessRequest.waits_for == "person",
                    and_(
                        GitHubAccessRequest.waits_for.is_(None),
                        GitHubAccessRequest.thread_id.startswith(DM_SCOPE_PREFIX),
                    ),
                ),
                GitHubAccessRequest.expires_at > datetime.now(UTC),
                GitHubAccessRequest.tenant_id.in_(live_tenant_ids()),
            )
            .distinct()
        )
    )


async def resume_settled(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None = None,
    *,
    wait: float = 0,
) -> tuple[list[AccessRequest], set[uuid.UUID]]:
    """Continue personal waits when access is settled or their switch is no longer On."""
    from daimon.core.features.staged import github_person_mode
    from daimon.core.github_person_answers import reach_for_request

    async with sessions() as session:
        query = select(GitHubAccessRequest).where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.waits_for == "person",
            GitHubAccessRequest.status.in_(_ACTIVE),
            GitHubAccessRequest.expires_at > datetime.now(UTC),
        )
        if account_id is not None:
            query = query.where(GitHubAccessRequest.requester_account_id == account_id)
        pending = [AccessRequest.model_validate(row) for row in await session.scalars(query)]
    continued: set[uuid.UUID] = set()
    for request in pending:
        try:
            async with sessions() as session:
                mode = await github_person_mode(session, tenant_id, request.agent_id)
            settled = mode != "on"
            if not settled:
                reach = await reach_for_request(
                    sessions,
                    settings,
                    fernet,
                    tenant_id,
                    request.agent_id,
                    request.requester_account_id,
                    wait=wait,
                )
                settled = reach.mode == "on" and reach.state == "known" and reach.settled
            async with sessions.begin() as session:
                current_mode = await lock_request_mode(
                    session, tenant_id=tenant_id, agent_id=request.agent_id
                )
                locked = await acquire_github_locks(
                    session,
                    tenant_id=tenant_id,
                    request_query=select(GitHubAccessRequest).where(
                        GitHubAccessRequest.id == request.id
                    ),
                )
                current = locked.requests[0] if locked.requests else None
                if (
                    current is None
                    or current.agent_id != request.agent_id
                    or current.requester_account_id != request.requester_account_id
                ):
                    continue
                if current_mode == "on":
                    from daimon.core.stores.github_access import request_repositories

                    stored = await request_repositories(
                        session,
                        tenant_id=tenant_id,
                        agent_id=current.agent_id,
                        asker=current.requester_account_id,
                    )
                    may_continue = stored.state == "known" and stored.settled
                else:
                    may_continue = True
                if may_continue and await ready_and_continue(
                    session, tenant_id=tenant_id, request_id=current.id
                ):
                    continued.add(request.id)
        except httpx.HTTPError:
            continue
    return pending, continued


async def list_waiting(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    visible_agent_ids: frozenset[uuid.UUID],
    now: datetime | None = None,
) -> list[AccessRequest]:
    """List only requests for agents the caller has independently proved visible."""
    if not visible_agent_ids:
        return []
    current = now or datetime.now(UTC)
    rows = await session.scalars(
        select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.agent_id.in_(visible_agent_ids),
            GitHubAccessRequest.waits_for.is_(None),
            GitHubAccessRequest.status.in_(_ACTIVE),
            or_(
                GitHubAccessRequest.status == "waiting_github",
                GitHubAccessRequest.approved_by_account_id.is_(None),
            ),
            GitHubAccessRequest.expires_at > current,
        )
        .order_by(GitHubAccessRequest.created_at)
    )
    return [AccessRequest.model_validate(row) for row in rows]


async def handed_out_for_turn(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    thread_id: str,
    requester_account_id: uuid.UUID,
    agent_id: uuid.UUID,
    repo_name: str,
    turn_origin_id: uuid.UUID,
) -> uuid.UUID | None:
    """The request this turn saved for this repo whose work is in the queue, if any.

    The turn must not do that work, nor ask for it again. Another turn's request is other work,
    even for the same repo. Waits for a decision being written on the request.
    """
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": _thread_lock_key(tenant_id, platform, thread_id, requester_account_id, agent_id)},
    )
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.thread_id == thread_id,
            GitHubAccessRequest.requester_account_id == requester_account_id,
            GitHubAccessRequest.agent_id == agent_id,
            GitHubAccessRequest.turn_origin_id == turn_origin_id,
            GitHubAccessRequest.status.in_((*_ACTIVE, "ready")),
        ),
    )
    for row in locked.requests:
        await finished_by_release_before(session, row, now=datetime.now(UTC))
        if row.status != "ready" or repo_name.casefold() not in {
            name.casefold() for name in row.repo_names
        }:
            continue
        # A worker of the release before can have queued it while this turn ran.
        for key in (row.id, grant_wake_key(row.id)):
            if await has_queue_entry(session, key):
                return row.id
    return None


def grant_wake_key(request_id: uuid.UUID) -> uuid.UUID:
    """The key of work that the release before this one queued while its request stayed open.

    Nothing queues under it now. An approval of that release still can have such an entry."""
    return uuid.uuid5(request_id, "agent-grant")


async def has_queue_entry(session: AsyncSession, key: uuid.UUID) -> bool:
    """Whether work under `key` is in the queue or has run, and was not dropped."""
    entry = await get_continuation(session, idempotency_key=key)
    return entry is not None and entry.status not in ("cancelled", "skipped")


async def finished_by_release_before(
    session: AsyncSession, row: GitHubAccessRequest, *, now: datetime
) -> bool:
    """Close a locked request that the release before this one finished; whether it was one.

    That release recorded the approver, queued the work and left the request open. This one never
    does: it records an approver only with `ready` or `waiting_github`. So an open request with an
    approver is finished, also when retention has deleted its queue entry. The entry tells it once
    the approver's account is erased.

    The entry stands, whatever became of it: work that waits runs on its own, and work that
    started, or that a newer message replaced, must not start again. So nothing more is queued for
    the request, and no later work is saved on it."""
    if row.status not in _ACTIVE:
        return False
    if (row.status != "open" or row.approved_by_account_id is None) and (
        await get_continuation(session, idempotency_key=grant_wake_key(row.id)) is None
    ):
        return False
    row.status = "ready"
    row.updated_at = now
    await session.flush()
    return True


async def _cancel(session: AsyncSession, row: GitHubAccessRequest, *, now: datetime) -> None:
    """End a request, with any work the release before this one queued for it and not started."""
    row.status = "cancelled"
    row.updated_at = now
    await cancel_wake_row(session, tenant_id=row.tenant_id, idempotency_key=grant_wake_key(row.id))


async def cancel_request(
    session: AsyncSession, *, tenant_id: uuid.UUID, request_id: uuid.UUID, account_id: uuid.UUID
) -> bool:
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    row = locked.requests[0] if locked.requests else None
    if (
        row is None
        or row.tenant_id != tenant_id
        or row.requester_account_id != account_id
        or row.status not in (*_ACTIVE, "declined")
    ):
        return False
    await _cancel(session, row, now=datetime.now(UTC))
    return True


async def set_status(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    expected: RequestStatus,
    status: RequestStatus,
    now: datetime | None = None,
) -> bool:
    current = now or datetime.now(UTC)
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    row = locked.requests[0] if locked.requests else None
    if row is None or row.tenant_id != tenant_id or row.status != expected:
        return False
    if row.expires_at <= current and status not in ("expired", "cancelled"):
        row.status = "expired"
        row.updated_at = current
        return False
    row.status = status
    row.updated_at = current
    return True


async def decline_admin_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    expected: RequestStatus,
    now: datetime | None = None,
) -> bool:
    """Decline only an admin wait, after checking the locked row's kind.

    A request that is over stays as it is, whatever the presser saw: one with a finished
    status, one past its deadline, and one an admin approved that waits for the requester's
    sign-in."""
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    row = locked.requests[0] if locked.requests else None
    current = now or datetime.now(UTC)
    if (
        row is None
        or row.tenant_id != tenant_id
        or row.status not in _ACTIVE
        or row.expires_at <= current
        or (row.status == "open" and row.approved_by_account_id is not None)
        or await finished_by_release_before(session, row, now=current)
    ):
        return False
    require_admin_wait(row)
    return await set_status(
        session,
        tenant_id=tenant_id,
        request_id=request_id,
        expected=expected,
        status="declined",
        now=current,
    )


async def lock_open_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    thread_id: str,
    requester_account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> GitHubAccessRequest | None:
    """The one request a person can have open with an agent in a conversation, locked.

    None for one that the release before this one finished (`finished_by_release_before`)."""
    key = _thread_lock_key(tenant_id, platform, thread_id, requester_account_id, agent_id)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=(
            select(GitHubAccessRequest).where(
                GitHubAccessRequest.tenant_id == tenant_id,
                GitHubAccessRequest.platform == platform,
                GitHubAccessRequest.thread_id == thread_id,
                GitHubAccessRequest.requester_account_id == requester_account_id,
                GitHubAccessRequest.agent_id == agent_id,
                GitHubAccessRequest.status.in_(_ACTIVE),
            )
        ),
    )
    row = locked.requests[0] if locked.requests else None
    if row is None or await finished_by_release_before(session, row, now=datetime.now(UTC)):
        return None
    return row


async def retire_open_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    thread_id: str,
    requester_account_id: uuid.UUID,
    agent_id: uuid.UUID,
    only: uuid.UUID | None = None,
    now: datetime | None = None,
) -> bool:
    """Cancel an old wait when this turn has already answered the request.

    `only` is the wait that was answered: another one that took its place is left alone."""
    current = now or datetime.now(UTC)
    row = await lock_open_request(
        session,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        requester_account_id=requester_account_id,
        agent_id=agent_id,
    )
    if row is None or only not in (None, row.id):
        return False
    await _cancel(session, row, now=current)
    return True


async def ready_and_continue(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    now: datetime | None = None,
    approved_by: uuid.UUID | None = None,
) -> bool:
    """Close one pending request and enqueue its remaining work atomically.

    False when the request was over already, or the release before this one finished it
    (`finished_by_release_before`). `approved_by` is recorded only here, with the closing.

    `now` is when the caller judged the request. The work counts from the clock here, after the
    last lock: a message the person wrote while the decision waited does not replace it.
    """
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    decided = datetime.now(UTC)
    current = now or decided
    row = locked.requests[0] if locked.requests else None
    if row is None or row.tenant_id != tenant_id or row.status not in _ACTIVE:
        return False
    if await finished_by_release_before(session, row, now=current):
        return False
    if row.expires_at <= current:
        row.status = "expired"
        row.updated_at = current
        return False
    row.status = "ready"
    if approved_by is not None:
        row.approved_by_account_id = approved_by
    row.updated_at = current
    if row.requested_work:
        await record_continuation(
            session,
            tenant_id=row.tenant_id,
            platform=row.platform,
            parent_channel_id=row.parent_channel_id,
            thread_id=row.thread_id,
            requester_account_id=row.requester_account_id,
            requester_external_user_id=row.requester_platform_user_id,
            target_ma_agent_id=row.ma_agent_id,
            target_name=row.agent_name,
            reason="github_access_ready",
            attended=True,
            idempotency_key=row.id,
            requested_work=row.requested_work,
            available_at=current,
            counts_from=decided,
        )
    return True


class RequestTransitionRefused(Exception):
    """A request could not move on after its decision was written; the transaction rolls back.

    Not a `ValueError`: callers show those to people and may commit what came before.
    """


async def continue_or_abort(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    now: datetime,
    approved_by: uuid.UUID | None = None,
) -> None:
    """`ready_and_continue` for a caller that has already written on the decision."""
    if not await ready_and_continue(
        session, tenant_id=tenant_id, request_id=request_id, now=now, approved_by=approved_by
    ):
        raise RequestTransitionRefused(f"GitHub request {request_id} did not become ready")


async def claim_due_expiry_group(
    session: AsyncSession,
    *,
    platform: Literal["discord", "slack"],
    now: datetime,
    skip: Collection[uuid.UUID] = (),
) -> list[AccessRequest]:
    """Lock expired requests in one thread for one final status line; `skip` names requests
    this poll could not tell."""
    due = await session.execute(
        select(
            GitHubAccessRequest.tenant_id,
            GitHubAccessRequest.thread_id,
        )
        .where(
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.expires_at <= now,
            GitHubAccessRequest.expiry_notice_sent_at.is_(None),
            GitHubAccessRequest.status.in_((*_ACTIVE, "expired")),
            GitHubAccessRequest.id.not_in(skip),
            # An archived workspace is told nothing; its rows wait for it to come back.
            GitHubAccessRequest.tenant_id.in_(live_tenant_ids()),
        )
        .order_by(GitHubAccessRequest.expires_at, GitHubAccessRequest.id)
        .limit(1)
    )
    candidate = due.first()
    if candidate is None:
        return []
    tenant_id, thread_id = candidate
    key = f"github-expiry:{platform}:{tenant_id}:{thread_id}"
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.thread_id == thread_id,
            GitHubAccessRequest.expires_at <= now,
            GitHubAccessRequest.expiry_notice_sent_at.is_(None),
            GitHubAccessRequest.status.in_((*_ACTIVE, "expired")),
        )
        .order_by(GitHubAccessRequest.expires_at, GitHubAccessRequest.id),
    )
    group = [
        row
        for row in locked.requests
        if not await finished_by_release_before(session, row, now=now)
    ]
    for row in group:
        row.status = "expired"
        row.updated_at = now
    await session.flush()
    return [AccessRequest.model_validate(row) for row in group]


async def mark_expiry_notice_sent(
    session: AsyncSession, *, request_ids: tuple[uuid.UUID, ...], now: datetime
) -> None:
    for request_id in request_ids:
        row = await session.get(GitHubAccessRequest, request_id)
        if row is not None and row.status == "expired":
            row.expiry_notice_sent_at = now


async def get_delivery(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    recipient_account_id: uuid.UUID,
) -> RequestDelivery | None:
    request = await get_request(session, tenant_id=tenant_id, request_id=request_id)
    if request is None:
        return None
    row = await session.get(GitHubAccessRequestDelivery, (request_id, recipient_account_id))
    return RequestDelivery.model_validate(row) if row is not None else None


async def lock_delivery_slot(
    session: AsyncSession, *, request_id: uuid.UUID, recipient_account_id: uuid.UUID
) -> None:
    """Serialize a post/edit across MCP turns so a person gets one card."""
    key = f"github-request-card:{request_id}:{recipient_account_id}"
    await allow_provider_lock_wait(session)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )


async def lock_shared_card_slot(session: AsyncSession, *, request: AccessRequest) -> None:
    """Serialize posts and the per-thread mention budget across requests."""
    key = f"github-request-admin-card:{request.tenant_id}:{request.platform}:{request.thread_id}"
    await allow_provider_lock_wait(session)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )


async def shared_card_mention_allowed(session: AsyncSession, *, request: AccessRequest) -> bool:
    since = datetime.now(UTC) - timedelta(hours=1)
    count = await session.scalar(
        select(func.count(GitHubAccessRequest.id)).where(
            GitHubAccessRequest.tenant_id == request.tenant_id,
            GitHubAccessRequest.platform == request.platform,
            GitHubAccessRequest.thread_id == request.thread_id,
            GitHubAccessRequest.admin_notified_at >= since,
        )
    )
    return (count or 0) < 3


async def record_shared_card(
    session: AsyncSession, *, request: AccessRequest, message_id: str, mentioned: bool
) -> None:
    locked = await acquire_github_locks(
        session,
        tenant_id=request.tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request.id),
    )
    row = locked.requests[0] if locked.requests else None
    if row is None or row.tenant_id != request.tenant_id:
        return
    row.admin_card_message_id = message_id
    if mentioned:
        row.admin_notified_at = datetime.now(UTC)


async def record_delivery(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    recipient_account_id: uuid.UUID,
    platform_user_id: str,
    message_id: str,
) -> bool:
    locked = await acquire_github_locks(
        session,
        tenant_id=tenant_id,
        request_query=select(GitHubAccessRequest).where(GitHubAccessRequest.id == request_id),
    )
    request = locked.requests[0] if locked.requests else None
    recipient = await session.get(Account, recipient_account_id)
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status not in _ACTIVE
        or request.expires_at <= datetime.now(UTC)
        or recipient is None
        or recipient.tenant_id != tenant_id
    ):
        return False
    row = await session.get(GitHubAccessRequestDelivery, (request_id, recipient_account_id))
    if row is None:
        row = GitHubAccessRequestDelivery(
            request_id=request_id,
            recipient_account_id=recipient_account_id,
            platform_user_id=platform_user_id,
        )
        session.add(row)
    elif row.dismissed_at is not None or (
        request.platform != "slack" and row.message_id not in (None, message_id)
    ):
        return False
    row.message_id = message_id
    row.delivered_at = datetime.now(UTC)
    if recipient_account_id != request.requester_account_id:
        request.admin_notified_at = row.delivered_at
    return True


async def record_reposted_requester_card(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    recipient_account_id: uuid.UUID,
    message_id: str,
) -> bool:
    """Bind a new Slack ephemeral card even after an admin has declined."""
    request = await session.get(GitHubAccessRequest, request_id)
    row = await session.get(
        GitHubAccessRequestDelivery, (request_id, recipient_account_id), with_for_update=True
    )
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.platform != "slack"
        or request.requester_account_id != recipient_account_id
        or row is None
        or row.dismissed_at is not None
    ):
        return False
    row.message_id = message_id
    row.delivered_at = datetime.now(UTC)
    return True


async def dismiss_delivery(
    session: AsyncSession, *, tenant_id: uuid.UUID, request_id: uuid.UUID, account_id: uuid.UUID
) -> bool:
    request = await session.get(GitHubAccessRequest, request_id)
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status not in _ACTIVE
        or request.requester_account_id == account_id
    ):
        return False
    row = await session.get(
        GitHubAccessRequestDelivery, (request_id, account_id), with_for_update=True
    )
    if row is None or row.dismissed_at is not None:
        return False
    row.dismissed_at = datetime.now(UTC)
    return True
