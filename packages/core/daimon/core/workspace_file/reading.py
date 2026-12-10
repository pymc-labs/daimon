"""Whether anything reads a workspace's file yet: Server history (`server_history`) and Add-on tools
(`addon_tools`) do (`READERS`)."""

from __future__ import annotations

from typing import Final

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.ids import Platform, PlatformKey, TenantId
from daimon.core.stores import tenants, workspace_members
from sqlalchemy.ext.asyncio import AsyncSession

#: The features that read a workspace's file: the copied history's groups and reader lines,
#: and the add-ons' families.
READERS: Final = ("server_history", "addon_tools")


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
    """Whether a reader of its file (`READERS`) is on for the workspace. The commands work
    either way, so an operator can prepare a file before one is turned on."""
    place = FeaturePlace(tenant_id, platform)
    for key in READERS:
        if (await feature_in(session, settings, place, key)).on:
            return True
    return False


async def unread_line(
    session: AsyncSession, settings: Settings | None, workspace: PlatformKey | None
) -> str | None:
    """The one line a command prints while Server history and Add-on tools are off for the
    workspace and nothing reads its file yet; None when one is on, or when there is no such
    workspace."""
    if workspace is None or (tenant_id := await tenant_of(session, workspace)) is None:
        return None
    if await file_is_read(session, settings, tenant_id, workspace.platform):
        return None
    off = f"Server history and Add-on tools are off for {workspace.key()}"
    return f"{off}: nothing reads this file yet."
