"""Where an account stands in its chat workspace: the one read of the member list by account."""

from __future__ import annotations

from typing import Any

from daimon.core._models import PlatformPrincipal, Tenant, WorkspaceMember, WorkspaceMemberSync
from daimon.core.stores.domain import CHAT_PLATFORMS
from sqlalchemy import ColumnElement, Select, select


def chat_standings(*accounts: ColumnElement[bool]) -> Select[Any]:
    """One row for each account that `accounts` picks (conditions on `PlatformPrincipal`)
    and that has a chat account in its workspace; its columns are `ChatStandingRow`'s.

    An account with two ids on the workspace's platform stands by the oldest, the one its
    turns run as (`web_identity.linked_identity`). Read by `list_chat_standings` and by the
    rules for a running turn's credential (`stores.mcp_tokens`), so they never differ.
    """
    return (
        select(
            PlatformPrincipal.tenant_id,
            PlatformPrincipal.account_id,
            PlatformPrincipal.platform,
            PlatformPrincipal.external_id.label("platform_user_id"),
            WorkspaceMemberSync.tenant_id.is_not(None).label("synced"),
            WorkspaceMember.platform_user_id.is_not(None).label("member"),
            WorkspaceMember.is_admin,
            PlatformPrincipal.foreign_home_id,
        )
        .join(
            Tenant,
            (Tenant.id == PlatformPrincipal.tenant_id)
            & (Tenant.platform == PlatformPrincipal.platform),
        )
        .outerjoin(
            WorkspaceMemberSync, WorkspaceMemberSync.tenant_id == PlatformPrincipal.tenant_id
        )
        .outerjoin(
            WorkspaceMember,
            (WorkspaceMember.tenant_id == PlatformPrincipal.tenant_id)
            & (WorkspaceMember.platform_user_id == PlatformPrincipal.external_id),
        )
        .where(PlatformPrincipal.platform.in_(CHAT_PLATFORMS), *accounts)
        .distinct(PlatformPrincipal.tenant_id, PlatformPrincipal.account_id)
        .order_by(
            PlatformPrincipal.tenant_id, PlatformPrincipal.account_id, PlatformPrincipal.created_at
        )
    )
