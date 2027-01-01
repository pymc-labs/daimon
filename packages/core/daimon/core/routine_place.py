"""One verified place for a live routine fire, including whether it began private."""

from __future__ import annotations

import uuid

from daimon.core.call_place import CallPlace, of_routine
from daimon.core.config import Settings
from daimon.core.routine_approval import private_run, revision_now
from daimon.core.stores.execution_grants import fire_revision
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession

RUN_UNAVAILABLE = "This routine run is no longer available. Ask its owner to start it again."


async def live_routine_place(
    session: AsyncSession,
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID | None,
    platform: str | None,
    started_private: bool | None,
    held: str | None = None,
) -> CallPlace:
    """Read the row and its fire revision together. An edit or deletion is nowhere.

    The row establishes the revision; the signed starting kind decides whether its
    containment proof can grant owner reads.
    """
    unknown = CallPlace.unknown(tenant_id, platform or "", held=held)
    if execution_id is None:
        return unknown
    started = await fire_revision(session, tenant_id, routine_id, execution_id)
    row = await get_routine(session, routine_id, tenant_id=tenant_id)
    if started is None or row is None or await revision_now(session, row) != started:
        return unknown
    if platform is None:
        tenant = await get_tenant(session, tenant_id)
        platform = tenant.platform if tenant is not None else None
    if platform is None:
        return unknown
    owner = (
        await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=row.created_by_user_id
        )
        if row.created_by_user_id
        else None
    )
    proven = await private_run(
        session,
        settings,
        row,
        execution_id,
        started_private=started_private,
        held=held,
    )
    return of_routine(
        row, platform=platform, owner=owner.account_id if owner else None,
        held=held, private_run=proven,
    )  # fmt: skip


__all__ = ["RUN_UNAVAILABLE", "live_routine_place"]
