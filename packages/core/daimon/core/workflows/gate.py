"""Whether workflows are on for a workspace, read the way every entry point reads it."""

from __future__ import annotations

import uuid

from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.stores import tenants, workflows
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.workflows.features import KEYS, WorkflowFeatures, workflow_features
from daimon.core.workflows.spec import Spec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]

OFF = "Workflows are off here. Ask an admin to turn them on."


async def features_at(
    sm: Sessions, settings: Settings, tenant_id: uuid.UUID, channel_id: str | None = None
) -> WorkflowFeatures | None:
    """The workflow features of the workspace (or one of its channels); None for no workspace."""
    async with sm() as session:
        tenant = await tenants.get_tenant(session, tenant_id)
    if tenant is None:
        return None
    snapshot = await resolve_features(
        sm, settings, FeaturePlace(tenant.id, tenant.platform, channel_id), keys=KEYS
    )
    return workflow_features(snapshot)


async def home_features(
    sm: Sessions,
    settings: Settings,
    tenant_id: uuid.UUID,
    workflow: uuid.UUID | WorkflowRow,
    spec: Spec | None = None,
) -> WorkflowFeatures | None:
    """A workflow's features at its home channel (`spec`'s, else the published one), the one
    place every workflow path reads them; None for no workspace or workflow. A channel's own
    setting (a feature off, its run budget) applies to every run homed there. Given the row
    in hand (a routine's move checks one not yet made), nothing is read for it."""
    if isinstance(workflow, uuid.UUID):
        async with sm() as session:
            found = await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=workflow)
        if found is None:
            return None
        workflow = found
    home = spec.home.channel if spec is not None and spec.home is not None else None
    return await features_at(sm, settings, tenant_id, home or workflow.home_channel_id)


async def enabled(
    sm: Sessions, settings: Settings, tenant_id: uuid.UUID, channel_id: str | None = None
) -> bool:
    features = await features_at(sm, settings, tenant_id, channel_id)
    return features is not None and features.enabled
