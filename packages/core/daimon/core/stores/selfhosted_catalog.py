"""A tenant's harness setup and the model catalog refreshed from it.

Every read and write names its tenant. The catalog of a (tenant, environment) pair is
replaced whole, in the caller's transaction, so a reader sees one refresh or the other.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime

from daimon.core._models import (
    AgentBackendRevisionRecord,
    ProviderBinding,
    SeededSkill,
    SelfHostedEnvironmentRecord,
    SelfHostedModel,
    SelfHostedSetup,
)
from daimon.core.stores.domain import SelfHostedModelRow, SelfHostedSetupRow
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.selfhosted import HarnessConfig
from mux.errors import ScopeViolation
from mux.profiles.selfhosted import LOOP
from sqlalchemy import Select, delete, exists, func, insert, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


async def get_setup(session: AsyncSession, *, tenant_id: uuid.UUID) -> SelfHostedSetupRow | None:
    row = await session.get(SelfHostedSetup, tenant_id)
    return None if row is None else SelfHostedSetupRow.model_validate(row)


def setup_tenant_ids() -> Select[tuple[uuid.UUID]]:
    """Every team with a setup, as a subquery for another store's filter."""
    return select(SelfHostedSetup.tenant_id)


async def uses_other_provider(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Whether the team ever ran a conversation, or pinned an agent, on a provider other than
    self-hosted, or was given its default agents on Claude (used or not): the database's
    evidence that it has agents a self-hosted record could hide."""
    bound = exists().where(
        ProviderBinding.tenant_id == tenant_id, ProviderBinding.provider != LOOP.provider
    )
    pinned = exists().where(
        AgentBackendRevisionRecord.tenant_id == tenant_id,
        AgentBackendRevisionRecord.backend.is_not(None),
        AgentBackendRevisionRecord.backend != LOOP.provider,
    )
    # Written with the default agents, and only through a Claude key.
    seeded = exists().where(SeededSkill.tenant_id == tenant_id)
    return bool(await session.scalar(select(bound | pinned | seeded)))


async def upsert_setup(session: AsyncSession, setup: SelfHostedSetupRow) -> None:
    """Save the tenant's setup, whose environment must be the tenant's own."""
    owner = await session.scalar(
        select(SelfHostedEnvironmentRecord.tenant_id).where(
            SelfHostedEnvironmentRecord.id == setup.environment_id
        )
    )
    if owner != setup.tenant_id:
        raise ScopeViolation(setup.environment_id, "self-hosted environment of another tenant")
    values = setup.model_dump()
    await session.execute(
        pg_insert(SelfHostedSetup)
        .values(values)
        .on_conflict_do_update(
            index_elements=[SelfHostedSetup.tenant_id],
            set_={**values, "updated_at": func.now()},
        )
    )


async def list_setups_due(
    session: AsyncSession, *, fetched_before: datetime
) -> list[SelfHostedSetupRow]:
    """Setups whose newest catalog row was fetched before `fetched_before`, or that have none."""
    newest = (
        select(func.max(SelfHostedModel.fetched_at))
        .where(
            SelfHostedModel.tenant_id == SelfHostedSetup.tenant_id,
            SelfHostedModel.environment_id == SelfHostedSetup.environment_id,
        )
        .scalar_subquery()
    )
    rows = await session.scalars(
        select(SelfHostedSetup)
        .where(or_(newest.is_(None), newest < fetched_before))
        .order_by(SelfHostedSetup.tenant_id)
    )
    return [SelfHostedSetupRow.model_validate(row) for row in rows]


async def get_harness_config(
    session: AsyncSession, *, tenant_id: uuid.UUID, environment_id: str
) -> HarnessConfig | None:
    """The harness routing of the tenant's live environment record, or None."""
    spec = await session.scalar(
        select(SelfHostedEnvironmentRecord.spec).where(
            SelfHostedEnvironmentRecord.tenant_id == tenant_id,
            SelfHostedEnvironmentRecord.id == environment_id,
            SelfHostedEnvironmentRecord.archived_at.is_(None),
        )
    )
    if spec is None:
        return None
    native = EnvironmentSpec.model_validate(spec).native_config
    if native is None or (native.namespace, native.version) != ("selfhosted.environment", 1):
        return None
    return HarnessConfig.model_validate(dict(native.value))


async def replace_models(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    environment_id: str,
    rows: Sequence[SelfHostedModelRow],
) -> None:
    """Make `rows` the pair's whole catalog. Call inside a transaction."""
    if any((row.tenant_id, row.environment_id) != (tenant_id, environment_id) for row in rows):
        raise ValueError("catalog rows belong to another tenant or environment")
    await session.execute(
        delete(SelfHostedModel).where(
            SelfHostedModel.tenant_id == tenant_id,
            SelfHostedModel.environment_id == environment_id,
        )
    )
    if rows:
        await session.execute(
            insert(SelfHostedModel),
            [
                {**row.model_dump(), **row.model_dump(mode="json", include={"hosts"})}
                for row in rows
            ],
        )


async def drop_other_environments(
    session: AsyncSession, *, tenant_id: uuid.UUID, environment_id: str
) -> None:
    """Delete the tenant's catalog rows of every environment but `environment_id`.

    A setup that moved to another environment leaves the old one's rows nothing reads.
    Call inside a transaction.
    """
    await session.execute(
        delete(SelfHostedModel).where(
            SelfHostedModel.tenant_id == tenant_id,
            SelfHostedModel.environment_id != environment_id,
        )
    )


async def load_models(
    session: AsyncSession, *, tenant_id: uuid.UUID, environment_id: str
) -> list[SelfHostedModelRow]:
    rows = await session.scalars(
        select(SelfHostedModel)
        .where(
            SelfHostedModel.tenant_id == tenant_id,
            SelfHostedModel.environment_id == environment_id,
        )
        .order_by(SelfHostedModel.model_id)
    )
    return [SelfHostedModelRow.model_validate(row) for row in rows]
