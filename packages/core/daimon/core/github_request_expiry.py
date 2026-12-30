"""Settle requests nobody answered in time.

Two kinds of request share this poller: a GitHub access wait gets one final
line after seven days, and an unclicked private form (a credential request)
has its card re-rendered as expired once its deadline passes, so the channel
never shows a live button for a form that can no longer open.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Literal

import structlog
from daimon.core.access_policy import DM_SCOPE_PREFIX
from daimon.core.stores.credential_requests import expire_unclicked_credential_requests
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    claim_dm_settlement,
    claim_due_expiry_group,
    mark_dm_settlement_delivered,
    mark_expiry_notice_sent,
    pending_dm_settlements,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PostExpiry = Callable[[AccessRequest], Awaitable[bool]]
PostSettlement = Callable[[AccessRequest], Awaitable[bool]]
RetireForm = Callable[[CredentialRequestRow], Awaitable[None]]
_log = structlog.get_logger(__name__)


async def poll_settled_dm_requests_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: Literal["discord", "slack"],
    post: PostSettlement,
) -> int:
    """Deliver committed outcomes on their card, retrying a failed post next pass."""
    async with sessionmaker() as session:
        tenants = await pending_dm_settlements(session, platform=platform)
    delivered = 0
    for tenant_id in tenants:
        async with sessionmaker.begin() as session:
            request = await claim_dm_settlement(session, tenant_id=tenant_id, platform=platform)
            if request is None:
                continue
            if await _posted(post, request):
                await mark_dm_settlement_delivered(session, request_id=request.id)
                delivered += 1
    return delivered


async def poll_expired_requests_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: Literal["discord", "slack"],
    post: PostExpiry,
    settle_dm: PostSettlement | None = None,
    now: datetime | None = None,
    limit: int = 20,
) -> int:
    """Claim, post and settle groups while the row locks prevent duplicate posts.

    A group whose post fails waits for the next poll; the ones after it are told now.
    """
    current = now or datetime.now(UTC)
    delivered = 0
    failed: set[uuid.UUID] = set()
    for _ in range(limit):
        async with sessionmaker.begin() as session:
            group = await claim_due_expiry_group(
                session, platform=platform, now=current, skip=failed
            )
            if not group:
                break
            request_ids = tuple(row.id for row in group)
            # One line for a thread. A direct message has a card for each request, and each says so.
            told = group if group[0].thread_id.startswith(DM_SCOPE_PREFIX) else group[:1]
            if not all([await _posted(post, request) for request in told]):
                failed.update(request_ids)
                continue
            await mark_expiry_notice_sent(session, request_ids=request_ids, now=current)
            delivered += 1
    return delivered


async def _posted(post: PostExpiry, request: AccessRequest) -> bool:
    try:
        return await post(request)
    except Exception:
        _log.exception("github_request.expiry_post_failed", platform=request.platform)
        return False


async def retire_expired_forms_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: Literal["discord", "slack"],
    retire: RetireForm,
    now: datetime | None = None,
) -> int:
    """Spend this platform's unclicked, past-deadline forms, then retire each card.

    The rows commit as spent before any card edit: `retire` is a best-effort
    re-render (a deleted message or archived thread must not bring the row
    back every tick), and a late click still gets the expired reply from the
    row itself.
    """
    async with sessionmaker.begin() as session:
        rows = await expire_unclicked_credential_requests(
            session, platform=platform, now=now or datetime.now(UTC)
        )
    for row in rows:
        await retire(row)
    return len(rows)


async def run_request_expiry_poller(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    platform: Literal["discord", "slack"],
    post: PostExpiry,
    should_stop: Callable[[], bool],
    retire_form: RetireForm | None = None,
    retire_sign_ins: Callable[[], Awaitable[object]] | None = None,
    settle_dm: PostSettlement | None = None,
    interval_s: float = 60.0,
) -> None:
    """`retire_sign_ins` draws the connection cards whose sign-in link ran out unused."""
    while not should_stop():
        try:
            await poll_expired_requests_once(sessionmaker, platform=platform, post=post)
        except Exception:
            _log.exception("github_request.expiry_poll_failed", platform=platform)
        if settle_dm is not None:
            try:
                await poll_settled_dm_requests_once(sessionmaker, platform=platform, post=settle_dm)
            except Exception:
                _log.exception("github_request.dm_settlement_failed", platform=platform)
        if retire_form is not None:
            try:
                await retire_expired_forms_once(sessionmaker, platform=platform, retire=retire_form)
            except Exception:
                _log.exception("credential_request.expiry_poll_failed", platform=platform)
        if retire_sign_ins is not None:
            try:
                await retire_sign_ins()
            except Exception:
                _log.exception("connection.sign_in_expiry_poll_failed", platform=platform)
        await asyncio.sleep(interval_s)
