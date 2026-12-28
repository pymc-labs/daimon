"""Whether a staged switch is On for a workspace: the one test every seam hook makes.

A staged switch (`spaces`, `github_user_access`)
goes Off, then Report only (`shadow`), then On. A hook that a later module fills changes
what Daimon does only at On: Report only changes nothing people see, so it counts as Off
here. Its tools are hidden and refused until On by the feature gate (`staged_tools`).
"""

from __future__ import annotations

import uuid
from typing import Final, Literal, get_args

from sqlalchemy.ext.asyncio import AsyncSession

StagedSwitch = Literal["spaces", "github_user_access"]
STAGED_SWITCHES: Final[tuple[StagedSwitch, ...]] = get_args(StagedSwitch)


async def github_person_mode(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> Literal["off", "shadow", "on"]:
    """Resolve the GitHub request switch at its deployment, workspace and agent tiers."""
    from daimon.core.features.deployment import deployment_value
    from daimon.core.features.registry import FEATURES
    from daimon.core.features.resolver import TierValue, resolve_feature
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import agent_rows_for_key, get_feature_value

    spec = FEATURES["github_user_access"]
    values: list[TierValue] = []
    deployment = deployment_value(None, spec)
    if deployment is not None:
        values.append(deployment)
    workspace = await get_feature_value(
        session, tenant_id=tenant_id, target=FeatureTarget("workspace"), key=spec.key
    )
    if workspace is not None:
        values.append(TierValue("workspace", workspace.value, workspace.locked))
    for row in await agent_rows_for_key(session, tenant_id=tenant_id, key=spec.key):
        if derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) == agent_id:
            values.append(TierValue("agent", row.value, row.locked))
            break
    return resolve_feature(spec, values).value  # type: ignore[return-value]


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
