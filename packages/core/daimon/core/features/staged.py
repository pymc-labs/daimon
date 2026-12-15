"""Whether a staged switch is On for a workspace: the one test every seam hook makes.

A staged switch (`history_search`, `spaces`, `builtin_integrations`, `github_user_access`)
goes Off, then Report only (`shadow`), then On. A hook that a later module fills changes
what Daimon does only at On: Report only changes nothing people see, so it counts as Off
here. Its tools are hidden and refused until On by the feature gate (`staged_tools`).
"""

from __future__ import annotations

import uuid
from typing import Final, Literal, get_args

from sqlalchemy.ext.asyncio import AsyncSession

StagedSwitch = Literal["history_search", "spaces", "builtin_integrations", "github_user_access"]
STAGED_SWITCHES: Final[tuple[StagedSwitch, ...]] = get_args(StagedSwitch)


async def switch_on(session: AsyncSession, tenant_id: uuid.UUID, key: StagedSwitch) -> bool:
    """Whether `key` is On for the workspace, read at its own platform in the caller's
    session. A workspace that is gone is Off. Imported here, not at the top: the feature
    modules import the stores this reads."""
    from daimon.core.features.snapshot import FeaturePlace, feature_in
    from daimon.core.stores.tenants import get_tenant

    tenant = await get_tenant(session, tenant_id)
    if tenant is None:
        return False
    found = await feature_in(session, None, FeaturePlace(tenant_id, tenant.platform), key)
    return found.value == "on"
