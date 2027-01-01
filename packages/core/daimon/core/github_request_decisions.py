"""An admin's decision on a GitHub access request, shared by every chat platform.

The platform checks who clicked and renders its own screens; this does the
write and says what the requester's card should now show.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog
from daimon.core.config import Settings
from daimon.core.db_transient import sqlstate
from daimon.core.github_panel import connect_link, sync_connect_admin
from daimon.core.github_request_cards import continuation_card_text
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    lookup_request,
)
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    decline_admin_request,
)
from daimon.core.stores.github_request_choices import (
    UNKNOWN_ADMIN_TEXT,
    WAITING_TEXT,
    NotAnAdmin,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

DECLINED_TEXT = "An admin declined GitHub access for this request."
EXPIRED_TEXT = "Stopped waiting for GitHub access. Ask again any time."
RETRY_TEXT = "This request couldn't be saved just now. Try the button again."
#: A safety stop for `write_requester_card`, which its docstring says is not reached.
CARD_WRITES = 10

log = structlog.get_logger(__name__)


@asynccontextmanager
async def _decision_transaction(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Words for an admin of the platform: one Daimon doesn't know yet, or a database abort."""
    try:
        async with sessionmaker.begin() as session:
            yield session
    except NotAnAdmin as error:
        raise ValueError(UNKNOWN_ADMIN_TEXT) from error
    except DBAPIError as error:
        if sqlstate(error) in ("40001", "40P01"):
            raise ValueError(RETRY_TEXT) from error
        raise


def added_text(agent_name: str) -> str:
    return f"✓ Added. {agent_name} is continuing."


@dataclass(frozen=True)
class RequesterUpdate:
    """What the requester's card says after a decision, and its buttons."""

    text: str
    can_cancel: bool
    link_url: str | None = None
    #: Nobody has decided yet, so there is nothing to say.
    is_open: bool = False


OPEN = RequesterUpdate("", can_cancel=True, is_open=True)
WAITING = RequesterUpdate(WAITING_TEXT, can_cancel=True)
DECLINED = RequesterUpdate(DECLINED_TEXT, can_cancel=True)


def requester_update(request: AccessRequest, *, now: datetime) -> RequesterUpdate:
    """What the requester's card says about the request as it is stored."""
    if request.status == "ready":
        text = added_text(request.agent_name)
        if request.approved_by_account_id is None:  # The asker signed in; nobody added a repo.
            text = continuation_card_text(request, added_by_admin=False)
        return RequesterUpdate(text, can_cancel=False)
    if request.status == "cancelled":
        return RequesterUpdate("Request cancelled.", can_cancel=False)
    if request.status == "declined":
        return DECLINED
    if request.status == "expired" or request.expires_at <= now:
        return RequesterUpdate(EXPIRED_TEXT, can_cancel=False)
    if request.status == "waiting_github":
        return WAITING
    return OPEN


async def write_requester_card(
    sessionmaker: async_sessionmaker[AsyncSession],
    request_id: uuid.UUID,
    write: Callable[[RequesterUpdate], Awaitable[bool]],
) -> bool:
    """Let `write` put on the requester's card how the request stands, until that is what is saved.

    Every decision commits before its card is written. Each writer checks the request again after
    writing and corrects its own late update. Writers cannot keep one another running. Stop after
    ten writes and log any remaining mismatch. This helper releases its database connection before
    calling `write`. A failed write is not retried.

    An open request has no outcome, and only its first card knows who was asked: its card is left
    alone. Answers whether anything was written."""
    shown: RequesterUpdate | None = None
    for left in range(CARD_WRITES, -1, -1):
        async with sessionmaker() as session:
            request = await lookup_request(session, request_id=request_id)
        if request is None:
            break
        update = requester_update(request, now=datetime.now(UTC))
        if update.is_open or update == shown:
            break
        if not left:
            log.info("github_request.card_keeps_changing", status=request.status)
        elif not await write(update):
            break
        else:
            shown = update
    return shown is not None


async def decline(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, request: AccessRequest
) -> bool:
    """Decline a request that still waits for an admin."""
    async with _decision_transaction(sessionmaker) as session:
        return await decline_admin_request(session, tenant_id=tenant_id, request_id=request.id)


async def approve_connected(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
) -> bool:
    """Grant a request whose repos are all connected. Raises `ValueError` with public text."""
    async with _decision_transaction(sessionmaker) as session:
        return await approve_connected_request(
            session, tenant_id=tenant_id, request_id=request_id, account_id=account_id
        )


@dataclass(frozen=True)
class ConnectOrigin:
    """Where the GitHub connect link was asked for, so its result can be told back."""

    workspace_label: str | None
    requester_label: str | None
    parent_channel_id: str | None
    thread_id: str | None
    followup_token: str | None
    followup_expires_at: datetime | None


async def approve_with_connect(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    tenant_id: uuid.UUID,
    platform: str,
    admin_user_id: str,
    is_admin: bool,
    request_id: uuid.UUID,
    account_id: uuid.UUID,
    origin: ConnectOrigin,
) -> tuple[str, bool]:
    """Record the approval and return the admin's GitHub connect link and whether it changed.

    Raises `ValueError` with public text.
    """
    async with _decision_transaction(sessionmaker) as session:
        changed = await approve_connection_request(
            session, tenant_id=tenant_id, request_id=request_id, account_id=account_id
        )
        if not changed:
            return "", False
        await sync_connect_admin(
            session,
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=admin_user_id,
            is_platform_admin=is_admin,
        )
        url = await connect_link(
            session,
            settings=settings,
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=admin_user_id,
            verified_tenant_admin=is_admin,
            workspace_label=origin.workspace_label,
            requester_label=origin.requester_label,
            origin_parent_channel_id=origin.parent_channel_id,
            origin_thread_id=origin.thread_id,
            origin_followup_token=origin.followup_token,
            origin_followup_expires_at=origin.followup_expires_at,
        )
    return url, changed
