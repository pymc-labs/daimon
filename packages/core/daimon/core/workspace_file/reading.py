"""Whether anything reads a workspace's file yet: only Demo chat (`demo_workspace`) does."""

from __future__ import annotations

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.ids import Platform, PlatformKey, TenantId
from daimon.core.stores import workspace_file_revisions as revisions
from sqlalchemy.ext.asyncio import AsyncSession


async def tenant_of(session: AsyncSession, workspace: PlatformKey) -> TenantId | None:
    """The workspace a file's `workspace` line names, or None when Daimon has no such install."""
    return await revisions.find_workspace(session, workspace)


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
