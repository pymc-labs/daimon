"""Durable, asker-bound GitHub access decisions for unfinished thread work.

This store records intent and decisions. Dispatching a continued turn belongs
to the platform continuation dispatcher after it can preserve finished work.
"""

from __future__ import annotations

import re
import uuid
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
from daimon.core.config import Settings
from daimon.core.db import allow_provider_lock_wait
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.tenants import live_tenant_ids
from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

RequestStatus = Literal["open", "waiting_github", "ready", "cancelled", "declined", "expired"]
RequestKind = Literal["admin", "person"]
_ACTIVE = ("open", "waiting_github")
_REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
_LIFETIME = timedelta(days=7)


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
    now: datetime | None = None,
) -> AccessRequest:
    """Keep each approval card limited to one repo and its own ability."""
    current = now or datetime.now(UTC)
    if not _REPO_NAME.fullmatch(repo_name) or len(repo_name) > 255:
        raise ValueError("Name one GitHub repo as owner/repo.")
    if not thread_id or not parent_channel_id or not requester_platform_user_id:
        raise ValueError("This request needs a conversation and an asker.")
    account = await session.get(Account, requester_account_id)
    if account is None or account.tenant_id != tenant_id:
        raise ValueError("GitHub requests are unavailable here.")
    key = f"github-access:{tenant_id}:{platform}:{thread_id}:{requester_account_id}:{agent_id}"
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )
    row = await session.scalar(
        select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.thread_id == thread_id,
            GitHubAccessRequest.requester_account_id == requester_account_id,
            GitHubAccessRequest.agent_id == agent_id,
            GitHubAccessRequest.status.in_(_ACTIVE),
        )
        .with_for_update()
    )
    if row is not None and row.expires_at <= current:
        row.status = "expired"
        row.updated_at = current
        await session.flush()
        row = None
    if row is not None and (
        repo_name.casefold() not in {name.casefold() for name in row.repo_names}
        or row.required_ability != required_ability
        or row.waits_for != waits_for
    ):
        # Only one live card is allowed per thread. Supersede the old decision
        # so the new card cannot inherit its write access or approve its repo.
        row.status = "cancelled"
        row.updated_at = current
        await session.flush()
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
    row.waits_for = waits_for
    row.agent_name = agent_name
    row.ma_agent_id = ma_agent_id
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


async def list_person_waits(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    now: datetime | None = None,
) -> list[AccessRequest]:
    """The asker's open requests waiting for their GitHub account."""
    current = now or datetime.now(UTC)
    rows = await session.scalars(
        select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.requester_account_id == account_id,
            GitHubAccessRequest.waits_for == "person",
            GitHubAccessRequest.status.in_(_ACTIVE),
            GitHubAccessRequest.expires_at > current,
        )
        .order_by(GitHubAccessRequest.created_at.desc())
    )
    return [AccessRequest.model_validate(row) for row in rows]


async def list_linked_admin_waits(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> list[AccessRequest]:
    """The asker's approved admin requests that a sign-in may finish in legacy mode."""
    rows = await session.scalars(
        select(GitHubAccessRequest).where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.requester_account_id == account_id,
            GitHubAccessRequest.waits_for.is_(None),
            GitHubAccessRequest.approved_by_account_id.is_not(None),
            GitHubAccessRequest.status.in_(_ACTIVE),
            GitHubAccessRequest.expires_at > datetime.now(UTC),
        )
    )
    return [AccessRequest.model_validate(row) for row in rows]


async def tenants_with_open_requests(session: AsyncSession) -> list[uuid.UUID]:
    return list(
        await session.scalars(
            select(GitHubAccessRequest.tenant_id)
            .where(
                GitHubAccessRequest.status.in_(_ACTIVE),
                GitHubAccessRequest.waits_for == "person",
                GitHubAccessRequest.expires_at > datetime.now(UTC),
                GitHubAccessRequest.tenant_id.in_(live_tenant_ids()),
            )
            .distinct()
        )
    )


async def resume_settled(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None = None,
    *,
    wait: float = 0,
) -> tuple[list[AccessRequest], set[uuid.UUID]]:
    """Continue settled person waits and approved legacy admin waits after sign-in."""
    from daimon.core.features.staged import github_person_mode
    from daimon.core.github_app_session import effective_repo_state
    from daimon.core.github_person_answers import reach_for_request
    from daimon.core.github_person_decisions import decide_request
    from daimon.core.stores.github_access import list_authorized_repos
    from daimon.core.stores.github_person_identity import resolve as resolve_person

    async with sessions() as session:
        if account_id is not None:
            pending = await list_person_waits(session, tenant_id=tenant_id, account_id=account_id)
            pending.extend(
                await list_linked_admin_waits(session, tenant_id=tenant_id, account_id=account_id)
            )
        else:
            requests = await session.scalars(
                select(GitHubAccessRequest).where(
                    GitHubAccessRequest.tenant_id == tenant_id,
                    GitHubAccessRequest.waits_for == "person",
                    GitHubAccessRequest.status.in_(_ACTIVE),
                    GitHubAccessRequest.expires_at > datetime.now(UTC),
                )
            )
            pending = [AccessRequest.model_validate(row) for row in requests]
    ready: set[uuid.UUID] = set()
    for request in pending:
        try:
            async with sessions() as session:
                mode = await github_person_mode(session, tenant_id, request.agent_id)
                identity = await resolve_person(session, account_id=request.requester_account_id)
            if request.waits_for == "person":
                if mode != "on" or identity is None or identity.status == "broken":
                    continue
                reach = await reach_for_request(
                    sessions,
                    settings,
                    fernet,
                    tenant_id,
                    request.agent_id,
                    request.requester_account_id,
                    wait=wait,
                )
                outcome = decide_request(
                    mode=mode,
                    grant_covers=False,
                    link_state="settled"
                    if reach.mode == "on" and reach.state == "known" and reach.settled
                    else "waiting",
                )
            else:
                if mode == "on":
                    outcome = decide_request(mode=mode, grant_covers=True, link_state="waiting")
                else:
                    if identity is None or identity.status == "broken":
                        continue
                    state = await effective_repo_state(
                        sessions,
                        tenant_id=tenant_id,
                        agent_id=request.agent_id,
                        account_id=request.requester_account_id,
                        config=settings.github_app,
                        fernet=fernet,
                    )
                    async with sessions() as session:
                        repos = await list_authorized_repos(
                            session, tenant_id=tenant_id, agent_id=request.agent_id
                        )
                    by_name = {repo.repo_full_name.casefold(): repo.repo_id for repo in repos}
                    available = {
                        name.removeprefix("https://github.com/").casefold() for name in state.urls
                    }
                    grant_covers = all(name.casefold() in available for name in request.repo_names)
                    if request.required_ability == "write":
                        grant_covers = grant_covers and all(
                            state.permissions.get(by_name.get(name.casefold(), -1), {}).get(
                                "contents"
                            )
                            == "write"
                            for name in request.repo_names
                        )
                    outcome = decide_request(
                        mode=mode, grant_covers=grant_covers, link_state="allowed"
                    )
        except (ValueError, httpx.HTTPError):
            continue
        if outcome == "ready" or (request.waits_for is None and outcome == "person_wait"):
            async with sessions.begin() as session:
                if await github_person_mode(session, tenant_id, request.agent_id) != mode:
                    continue
                if request.waits_for == "person":
                    continued = await ready_and_continue(
                        session, tenant_id=tenant_id, request_id=request.id, kind="person"
                    )
                else:
                    continued = await ready_and_continue(
                        session, tenant_id=tenant_id, request_id=request.id, kind="admin"
                    )
                if continued:
                    ready.add(request.id)
    return pending, ready


async def list_admin_waits(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    visible_agent_ids: frozenset[uuid.UUID],
    now: datetime | None = None,
) -> list[AccessRequest]:
    """List admin waits only for agents the caller has proved visible."""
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


async def cancel_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
    kind: RequestKind,
) -> bool:
    row = await session.get(GitHubAccessRequest, request_id, with_for_update=True)
    if (
        row is None
        or row.tenant_id != tenant_id
        or row.requester_account_id != account_id
        or row.waits_for != ("person" if kind == "person" else None)
        or row.status not in (*_ACTIVE, "declined")
    ):
        return False
    row.status = "cancelled"
    row.updated_at = datetime.now(UTC)
    return True


async def set_status(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    kind: RequestKind,
    expected: RequestStatus,
    status: RequestStatus,
    now: datetime | None = None,
) -> bool:
    current = now or datetime.now(UTC)
    row = await session.get(GitHubAccessRequest, request_id, with_for_update=True)
    if (
        row is None
        or row.tenant_id != tenant_id
        or row.status != expected
        or row.waits_for != ("person" if kind == "person" else None)
    ):
        return False
    if row.expires_at <= current and status not in ("expired", "cancelled"):
        row.status = "expired"
        row.updated_at = current
        return False
    row.status = status
    row.updated_at = current
    return True


async def ready_and_continue(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    kind: RequestKind,
    now: datetime | None = None,
) -> bool:
    """Close one pending request and enqueue its remaining work atomically."""
    current = now or datetime.now(UTC)
    row = await session.get(GitHubAccessRequest, request_id, with_for_update=True)
    if (
        row is None
        or row.tenant_id != tenant_id
        or row.status not in _ACTIVE
        or row.waits_for != ("person" if kind == "person" else None)
    ):
        return False
    if row.expires_at <= current:
        row.status = "expired"
        row.updated_at = current
        return False
    row.status = "ready"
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
        )
    return True


async def claim_due_expiry_group(
    session: AsyncSession,
    *,
    platform: Literal["discord", "slack"],
    now: datetime,
) -> list[AccessRequest]:
    """Lock expired requests in one thread for one final status line."""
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
    rows = await session.scalars(
        select(GitHubAccessRequest)
        .where(
            GitHubAccessRequest.tenant_id == tenant_id,
            GitHubAccessRequest.platform == platform,
            GitHubAccessRequest.thread_id == thread_id,
            GitHubAccessRequest.expires_at <= now,
            GitHubAccessRequest.expiry_notice_sent_at.is_(None),
            GitHubAccessRequest.status.in_((*_ACTIVE, "expired")),
        )
        .order_by(GitHubAccessRequest.expires_at, GitHubAccessRequest.id)
        .with_for_update()
    )
    group = list(rows)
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
            GitHubAccessRequest.waits_for.is_(None),
            GitHubAccessRequest.admin_notified_at >= since,
        )
    )
    return (count or 0) < 3


async def record_shared_card(
    session: AsyncSession, *, request: AccessRequest, message_id: str, mentioned: bool
) -> None:
    row = await session.get(GitHubAccessRequest, request.id, with_for_update=True)
    if row is None or row.tenant_id != request.tenant_id or row.waits_for is not None:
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
    request = await session.get(GitHubAccessRequest, request_id, with_for_update=True)
    recipient = await session.get(Account, recipient_account_id)
    if (
        request is None
        or request.tenant_id != tenant_id
        or request.status not in _ACTIVE
        or request.expires_at <= datetime.now(UTC)
        or recipient is None
        or recipient.tenant_id != tenant_id
        or (recipient_account_id != request.requester_account_id and request.waits_for is not None)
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
