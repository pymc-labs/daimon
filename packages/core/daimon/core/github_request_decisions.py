"""An admin's decision on a GitHub access request, shared by every chat platform.

The platform checks who clicked and renders its own screens; this does the
write and says what the requester's card should now show.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime

from daimon.core.config import Settings
from daimon.core.db_transient import sqlstate
from daimon.core.github_panel import connect_link, sync_connect_admin
from daimon.core.stores.github_access_requests import AccessRequest, decline_admin_request
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

WAITING_TEXT = "Waiting for GitHub confirmation."
DECLINED_TEXT = "An admin declined GitHub access for this request."
RETRY_TEXT = "This request couldn't be saved just now. Try the button again."


@asynccontextmanager
async def _decision_transaction(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Give chat handlers a retryable card for a concurrent database abort."""
    try:
        async with sessionmaker.begin() as session:
            yield session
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


WAITING = RequesterUpdate(WAITING_TEXT, can_cancel=True)
DECLINED = RequesterUpdate(DECLINED_TEXT, can_cancel=True)


async def decline(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, request: AccessRequest
) -> bool:
    """Decline a request still in the status the admin saw."""
    async with _decision_transaction(sessionmaker) as session:
        return await decline_admin_request(
            session,
            tenant_id=tenant_id,
            request_id=request.id,
            expected=request.status,
        )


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
