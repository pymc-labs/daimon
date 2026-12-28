"""A tenant's harness setup and the model list of each harness.

A harness's list is stored once, for every tenant whose setup names the same address and
token, and replaced whole in the caller's transaction, so a reader sees one refresh or the
other.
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
    SelfHostedHarnessModel,
    SelfHostedSetup,
    Tenant,
)
from daimon.core.selfhosted_setup import deployment_setup
from daimon.core.stores.domain import SelfHostedModelRow, SelfHostedSetupRow
from daimon.core.stores.selfhosted_deployment_records import deployment_record
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.selfhosted import HarnessConfig
from mux.errors import ScopeViolation
from mux.profiles.selfhosted import LOOP
from sqlalchemy import ColumnElement, delete, exists, func, insert, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


async def own_setup(session: AsyncSession, *, tenant_id: uuid.UUID) -> SelfHostedSetupRow | None:
    """The setup `daimon selfhosted init` saved for the tenant, or None."""
    row = await session.get(SelfHostedSetup, tenant_id)
    return None if row is None else SelfHostedSetupRow.model_validate(row)


async def get_setup(session: AsyncSession, *, tenant_id: uuid.UUID) -> SelfHostedSetupRow | None:
    """The tenant's own setup, else the deployment's harness; None when it has neither."""
    return await own_setup(session, tenant_id=tenant_id) or deployment_setup(tenant_id)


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


async def list_own_setups(session: AsyncSession) -> list[SelfHostedSetupRow]:
    """Every setup `daimon selfhosted init` saved for a live tenant."""
    rows = await session.scalars(
        select(SelfHostedSetup)
        .join(Tenant, Tenant.id == SelfHostedSetup.tenant_id)
        .where(Tenant.archived_at.is_(None))
        .order_by(SelfHostedSetup.tenant_id)
    )
    return [SelfHostedSetupRow.model_validate(row) for row in rows]


async def last_fetched(session: AsyncSession, setup: SelfHostedSetupRow) -> datetime | None:
    """When the setup's harness last gave its list."""
    return await session.scalar(
        select(func.max(SelfHostedHarnessModel.fetched_at)).where(*_of_harness(setup))
    )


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
        record = deployment_record(tenant_id, environment_id)
        if record is None:
            return None
        spec = record.spec
    native = EnvironmentSpec.model_validate(spec).native_config
    if native is None or (native.namespace, native.version) != ("selfhosted.environment", 1):
        return None
    return HarnessConfig.model_validate(dict(native.value))


def _of_harness(setup: SelfHostedSetupRow) -> tuple[ColumnElement[bool], ...]:
    return (
        SelfHostedHarnessModel.harness_origin == setup.harness_origin,
        SelfHostedHarnessModel.auth_ref == setup.auth_ref,
    )


_FOR_TENANT = {"tenant_id", "environment_id"}
"""What a row is loaded for; the harness's list is the same for everyone."""


async def replace_models(
    session: AsyncSession, setup: SelfHostedSetupRow, rows: Sequence[SelfHostedModelRow]
) -> None:
    """Make `rows` the whole list of the setup's harness. Call inside a transaction."""
    harness = {"harness_origin": setup.harness_origin, "auth_ref": setup.auth_ref}
    # One writer at a time: two would delete the same rows and then both insert.
    await session.execute(
        select(func.pg_advisory_xact_lock(func.hashtextextended("harness:" + str(harness), 0)))
    )
    await session.execute(delete(SelfHostedHarnessModel).where(*_of_harness(setup)))
    if rows:
        await session.execute(
            insert(SelfHostedHarnessModel),
            [
                {
                    **row.model_dump(exclude=_FOR_TENANT),
                    **row.model_dump(mode="json", include={"hosts"}),
                    **harness,
                }
                for row in rows
            ],
        )


async def load_models(session: AsyncSession, setup: SelfHostedSetupRow) -> list[SelfHostedModelRow]:
    """The stored list of the setup's harness, stamped with who asked."""
    rows = await session.scalars(
        select(SelfHostedHarnessModel)
        .where(*_of_harness(setup))
        .order_by(SelfHostedHarnessModel.model_id)
    )
    names = SelfHostedModelRow.model_fields.keys() - _FOR_TENANT
    return [
        SelfHostedModelRow(
            tenant_id=setup.tenant_id,
            environment_id=setup.environment_id,
            **{name: getattr(row, name) for name in names},
        )
        for row in rows
    ]
