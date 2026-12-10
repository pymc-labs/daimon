"""Whether anything reads a workspace's file yet: only Demo chat (`demo_workspace`) does."""

from __future__ import annotations

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.ids import Platform, PlatformKey, TenantId
from daimon.core.stores import tenants, workspace_members
from sqlalchemy.ext.asyncio import AsyncSession


async def tenant_of(session: AsyncSession, workspace: PlatformKey) -> TenantId | None:
    """The workspace a file's `workspace` line names, or None when Daimon has no such install."""
    found = await tenants.find_tenant(session, workspace.platform, workspace.external_id)
    return None if found is None else TenantId(found.id)


async def workspace_label(session: AsyncSession, workspace: PlatformKey) -> str:
    """The workspace as an operator knows it: its name and key (`Harbor Studio (discord:100)`), or
    the key alone while Daimon has not loaded its name."""
    tenant_id = await tenant_of(session, workspace)
    names = (
        {}
        if tenant_id is None
        else await workspace_members.list_synced(session, tenant_ids=[tenant_id])
    )
    name = names.get(tenant_id) if tenant_id is not None else None
    return f"{name} ({workspace.key()})" if name else workspace.key()


async def file_is_read(
    session: AsyncSession, settings: Settings | None, tenant_id: TenantId, platform: Platform
) -> bool:
    """Whether Demo chat is on for the workspace, the one reader of its file. The commands
    work either way, so an operator can prepare a file before it is turned on."""
    place = FeaturePlace(tenant_id, platform)
    return (await feature_in(session, settings, place, "demo_workspace")).on


async def unread_line(
    session: AsyncSession, settings: Settings | None, workspace: PlatformKey | None
) -> str | None:
    """The one line a command prints while Demo chat is off for the workspace and nothing
    reads its file yet; None when it is on, or when there is no such workspace."""
    if workspace is None or (tenant_id := await tenant_of(session, workspace)) is None:
        return None
    if await file_is_read(session, settings, tenant_id, workspace.platform):
        return None
    return f"Demo chat is off for {workspace.key()}: nothing reads this file yet."
