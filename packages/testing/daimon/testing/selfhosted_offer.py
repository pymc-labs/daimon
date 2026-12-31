"""A tenant's stored self-hosted offer, for tests that pick from it."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any

from daimon.core._models import SelfHostedAgentRecord, SelfHostedEnvironmentRecord
from daimon.core.selfhosted_models import catalog_row
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.domain import SelfHostedSetupRow
from mux.contracts.resources import AgentSpec
from mux.drivers.selfhosted.wire import ModelEntry
from sqlalchemy.ext.asyncio import AsyncSession


async def offer_hosted_models(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    models: dict[str, list[dict[str, Any]] | None],
    *,
    names: Mapping[str, str] = MappingProxyType({}),
) -> None:
    """Offer free `models` (the first is the default), each with who runs it and, when it
    is in `names`, the name its gateway lists it by."""
    environment_id = f"sh_env_{uuid.uuid4().hex[:8]}"
    session.add(
        SelfHostedEnvironmentRecord(
            id=environment_id, tenant_id=tenant_id, name="default", spec={"name": "default"}
        )
    )
    await session.flush()
    setup = SelfHostedSetupRow(
        tenant_id=tenant_id,
        environment_id=environment_id,
        agent_id="sh_agent_a",
        harness_origin="https://harness.example",
        auth_ref="TOKEN",
        default_model=next(iter(models)),
    )
    await selfhosted_catalog.upsert_setup(session, setup)
    now = datetime.now(UTC)
    rows = [
        catalog_row(
            ModelEntry.model_validate(
                {
                    "id": model,
                    "provider": "gateway",
                    "name": names.get(model, model),
                    "supports": ["tools"],
                    "price": {"source": "free", "as_of": now.isoformat()},
                    "hosts": hosts,
                }
            ),
            tenant_id=tenant_id,
            environment_id=environment_id,
            now=now,
        )
        for model, hosts in models.items()
    ]
    await selfhosted_catalog.replace_models(session, setup, rows)


async def offer_hosted_agent(session: AsyncSession, tenant_id: uuid.UUID, spec: AgentSpec) -> None:
    """Store a local agent for a provider-key-free operator command test."""
    session.add(
        SelfHostedAgentRecord(
            id=f"sh_agent_{uuid.uuid4().hex[:12]}",
            tenant_id=tenant_id,
            name=spec.name,
            spec=spec.model_dump(mode="json"),
            revision=1,
        )
    )
    await session.flush()
