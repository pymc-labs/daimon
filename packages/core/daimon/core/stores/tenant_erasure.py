"""Preserve receiver work before a tenant loses accounts or linked identities."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING
from uuid import UUID

from daimon.core._models import Account, CliPrincipal, ErasureWork, PlatformPrincipal, Tenant
from daimon.core.erasure import ErasureMembershipChanged, recording_boundary
from daimon.core.errors import StoreError
from daimon.core.stores import erasure_work, github_links
from daimon.core.stores.domain import TenantDependentCounts
from daimon.core.stores.erasure_capture import (
    capture_workspace,
    lock_capture_accounts,
    lock_erasure_web_rows,
    preserve_receivers,
    uuid_array,
)
from daimon.core.stores.privacy_session_deletes import lock_account
from sqlalchemy import Select, String, Table, any_, delete, literal_column, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.config import DoorServer
    from daimon.core.stores.tenant_retirement import RetirementStart

type PrincipalTriple = tuple[UUID, UUID, UUID]
type TenantProjection = tuple[UUID, str, str, datetime, datetime | None, datetime | None, str]


@dataclass(frozen=True)
class TenantCapture:
    tenant_id: UUID
    home_accounts: frozenset[UUID]
    platform: tuple[PrincipalTriple, ...]
    cli: tuple[PrincipalTriple, ...]

    @property
    def parent_ids(self) -> frozenset[UUID]:
        return self.home_accounts.union(
            account_id for _, account_id, _ in (*self.platform, *self.cli)
        )


@dataclass(frozen=True)
class IdentityBatch:
    table: Table
    limit: int
    selected_ids: tuple[UUID, ...]
    capture: TenantCapture


@dataclass(frozen=True)
class TenantTarget:
    tenant_id: UUID
    platform: str
    external_id: str
    created_at: datetime
    archived_at: datetime | None
    retired_at: datetime | None
    row_version: str


@dataclass(frozen=True)
class OperatorReview:
    target: TenantTarget
    balance: Decimal
    counts: TenantDependentCounts | None
    cascade: bool
    force: bool


class TenantMissingError(StoreError):
    """The target disappeared at a required lifecycle check."""


class TenantDependentsError(StoreError):
    def __init__(self, counts: TenantDependentCounts) -> None:
        super().__init__()
        self.counts = counts


@dataclass(frozen=True)
class Retirement:
    target: TenantTarget
    workspace: str | None
    archived_at: datetime
    retired_at: datetime


class RetirementNeedsPass(Exception):
    """A local identity arrived after its table was visited."""


def select_tenant_targets() -> Select[TenantProjection]:
    return select(
        Tenant.id,
        Tenant.platform,
        Tenant.external_id,
        Tenant.created_at,
        Tenant.archived_at,
        Tenant.retired_at,
        literal_column("xmin::text", type_=String()),
    )


async def lock_lifecycle_tenant(session: AsyncSession, *, tenant_id: UUID) -> TenantTarget | None:
    query = select_tenant_targets().where(Tenant.id == tenant_id).with_for_update()
    row = (await session.execute(query)).tuples().one_or_none()
    return TenantTarget(*row) if row is not None else None


def same_tenant_identity(target: TenantTarget, expected: TenantTarget) -> bool:
    return (
        target.tenant_id == expected.tenant_id
        and target.platform == expected.platform
        and target.external_id == expected.external_id
        and target.created_at == expected.created_at
    )


def is_completed(tenant: TenantTarget) -> bool:
    return (
        tenant.archived_at is not None
        and tenant.retired_at is not None
        and tenant.retired_at >= tenant.archived_at
    )


def matches_retirement(target: TenantTarget, retirement: Retirement) -> bool:
    return (
        is_completed(target)
        and same_tenant_identity(target, retirement.target)
        and target.archived_at == retirement.target.archived_at == retirement.archived_at
        and target.retired_at == retirement.target.retired_at == retirement.retired_at
    )


def still_retiring(tenant: TenantTarget | None, *, start: RetirementStart) -> bool:
    return (
        tenant is not None
        and same_tenant_identity(tenant, start.target)
        and tenant.archived_at == start.archived_at
        and tenant.retired_at is None
    )


async def discover_tenant_capture(session: AsyncSession, *, tenant_id: UUID) -> TenantCapture:
    home = select(Account.id).where(Account.tenant_id == tenant_id).order_by(Account.id)
    home_accounts = frozenset(await session.scalars(home))
    parents = uuid_array(home_accounts)
    platform = select(
        PlatformPrincipal.id, PlatformPrincipal.account_id, PlatformPrincipal.tenant_id
    )
    cli = select(CliPrincipal.id, CliPrincipal.account_id, CliPrincipal.tenant_id)
    platform_rows = await session.execute(
        platform.where(
            or_(
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.account_id == any_(parents),
            )
        ).order_by(PlatformPrincipal.id)
    )
    cli_rows = await session.execute(
        cli.where(
            or_(
                CliPrincipal.tenant_id == tenant_id,
                CliPrincipal.account_id == any_(parents),
            )
        ).order_by(CliPrincipal.id)
    )
    return TenantCapture(
        tenant_id,
        home_accounts,
        tuple((principal, parent, tenant) for principal, parent, tenant in platform_rows),
        tuple((principal, parent, tenant) for principal, parent, tenant in cli_rows),
    )


async def discover_identity_batch(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    table: Table,
    limit: int,
) -> IdentityBatch:
    if table is Account.__table__:
        selected_ids = tuple(
            await session.scalars(
                select(Account.id)
                .where(Account.tenant_id == tenant_id)
                .order_by(Account.id)
                .limit(limit)
            )
        )
        parents = uuid_array(selected_ids)
        plat = PlatformPrincipal
        cli = CliPrincipal
        platform_rows = await session.execute(
            select(plat.id, plat.account_id, plat.tenant_id)
            .where(plat.account_id == any_(parents))
            .order_by(plat.id)
        )
        cli_rows = await session.execute(
            select(cli.id, cli.account_id, cli.tenant_id)
            .where(cli.account_id == any_(parents))
            .order_by(cli.id)
        )
        capture = TenantCapture(
            tenant_id,
            frozenset(selected_ids),
            tuple((principal, parent, tenant) for principal, parent, tenant in platform_rows),
            tuple((principal, parent, tenant) for principal, parent, tenant in cli_rows),
        )
    else:
        if table is PlatformPrincipal.__table__:
            principal_model = PlatformPrincipal
        elif table is CliPrincipal.__table__:
            principal_model = CliPrincipal
        else:
            raise ValueError("Unsupported identity table")
        rows = await session.execute(
            select(principal_model.id, principal_model.account_id, principal_model.tenant_id)
            .where(principal_model.tenant_id == tenant_id)
            .order_by(principal_model.id)
            .limit(limit)
        )
        triples = tuple((principal, parent, tenant) for principal, parent, tenant in rows)
        selected_ids = tuple(principal for principal, _, _ in triples)
        capture = TenantCapture(
            tenant_id,
            frozenset(),
            triples if table is PlatformPrincipal.__table__ else (),
            triples if table is CliPrincipal.__table__ else (),
        )
    return IdentityBatch(table, limit, selected_ids, capture)


async def lock_capture_parents(session: AsyncSession, *, capture: TenantCapture) -> None:
    for account_id in sorted(capture.parent_ids):
        await lock_account(session, account_id=account_id)


async def _lock_principals(session: AsyncSession, *, capture: TenantCapture) -> None:
    for model, expected in ((PlatformPrincipal, capture.platform), (CliPrincipal, capture.cli)):
        if not expected:
            continue
        query = (
            select(model.id, model.account_id, model.tenant_id)
            .where(model.id == any_(uuid_array([principal for principal, _, _ in expected])))
            .order_by(model.id)
            .with_for_update(nowait=True)
        )
        if tuple((await session.execute(query)).tuples()) != expected:
            raise ErasureMembershipChanged


async def _lock_relationships(session: AsyncSession, *, capture: TenantCapture) -> dict[UUID, UUID]:
    await _lock_principals(session, capture=capture)
    homes = await lock_capture_accounts(session, account_ids=capture.parent_ids)
    if homes.keys() != capture.parent_ids or any(
        homes[account_id] != capture.tenant_id for account_id in capture.home_accounts
    ):
        raise ErasureMembershipChanged
    return homes


async def verify_tenant_capture(
    session: AsyncSession, *, capture: TenantCapture
) -> dict[UUID, UUID]:
    if await discover_tenant_capture(session, tenant_id=capture.tenant_id) != capture:
        raise ErasureMembershipChanged
    homes = await _lock_relationships(session, capture=capture)
    if await discover_tenant_capture(session, tenant_id=capture.tenant_id) != capture:
        raise ErasureMembershipChanged
    return homes


async def verify_identity_batch(session: AsyncSession, *, batch: IdentityBatch) -> dict[UUID, UUID]:
    tenant_id = batch.capture.tenant_id
    if (
        await discover_identity_batch(
            session, tenant_id=tenant_id, table=batch.table, limit=batch.limit
        )
        != batch
    ):
        raise ErasureMembershipChanged
    if not batch.selected_ids:
        return {}
    homes = await _lock_relationships(session, capture=batch.capture)
    if batch.table is Account.__table__:
        await lock_erasure_web_rows(session, account_ids=batch.capture.home_accounts)
    if (
        await discover_identity_batch(
            session, tenant_id=tenant_id, table=batch.table, limit=batch.limit
        )
        != batch
    ):
        raise ErasureMembershipChanged
    return homes


async def preserve_tenant_receivers(
    session: AsyncSession,
    *,
    capture: TenantCapture,
    target: TenantTarget,
    homes: Mapping[UUID, UUID],
    doors: tuple[DoorServer, ...],
) -> None:
    from daimon.core.defaults.provisioning import derive_guild_account_uuid

    if target.tenant_id != capture.tenant_id:
        raise ErasureMembershipChanged
    capture_workspace(target.platform, target.external_id)
    workspaces: dict[UUID, set[UUID]] = defaultdict(set)
    for account_id in capture.home_accounts:
        workspaces[account_id].add(homes[account_id])
    for _, account_id, tenant_id in (*capture.platform, *capture.cli):
        workspaces[account_id].add(tenant_id)
    await preserve_receivers(
        session,
        tenants_by_account={
            account_id: tenant_ids
            for account_id, tenant_ids in workspaces.items()
            if account_id != derive_guild_account_uuid(homes[account_id])
        },
        doors=doors,
    )
    for account_id in sorted(homes):
        await erasure_work.for_account(session, account_id=account_id)


async def _delete_selected(session: AsyncSession, *, batch: IdentityBatch) -> frozenset[UUID]:
    table = batch.table
    statement = (
        delete(table)
        .where(table.c.tenant_id == batch.capture.tenant_id, table.c.id.in_(batch.selected_ids))
        .returning(table.c.id)
    )
    return frozenset(await session.scalars(statement))


def tenant_recording_boundary():
    return recording_boundary(
        StoreError(
            "Could not save connected-server deletion requests. The current step was rolled back."
        ),
        event="tenant_retirement.recording_failed",
    )


async def delete_identity_batch(
    session: AsyncSession,
    *,
    start: RetirementStart,
    table: Table,
    limit: int,
    doors: tuple[DoorServer, ...],
) -> int | None:
    tenant_id = start.target.tenant_id
    async with tenant_recording_boundary():
        batch = await discover_identity_batch(
            session, tenant_id=tenant_id, table=table, limit=limit
        )
        await lock_capture_parents(session, capture=batch.capture)
    target = await lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if target is None:
        raise TenantMissingError(f"tenant {tenant_id} not found")
    if not still_retiring(target, start=start):
        return None
    async with tenant_recording_boundary():
        homes = await verify_identity_batch(session, batch=batch)
        if table is Account.__table__ and any(
            principal_tenant == tenant_id
            for _, _, principal_tenant in (*batch.capture.platform, *batch.capture.cli)
        ):
            raise RetirementNeedsPass
        await preserve_tenant_receivers(
            session, capture=batch.capture, target=target, homes=homes, doors=doors
        )
    if not batch.selected_ids:
        return 0
    github_user_ids = (
        await github_links.lock_departing_github_links(
            session, account_ids=batch.capture.home_accounts
        )
        if table is Account.__table__
        else ()
    )
    removed = await _delete_selected(session, batch=batch)
    if removed != frozenset(batch.selected_ids):
        raise ErasureMembershipChanged
    for github_user_id in github_user_ids:
        await github_links.delete_unlinked_user(session, github_user_id=github_user_id)
    return len(removed)


async def has_local_identities(session: AsyncSession, *, tenant_id: UUID) -> bool:
    return bool(
        await session.scalar(
            select(
                or_(
                    select(Account.id).where(Account.tenant_id == tenant_id).exists(),
                    select(PlatformPrincipal.id)
                    .where(PlatformPrincipal.tenant_id == tenant_id)
                    .exists(),
                    select(CliPrincipal.id).where(CliPrincipal.tenant_id == tenant_id).exists(),
                )
            )
        )
    )


async def has_preserved_receiver_work(session: AsyncSession, *, target: TenantTarget) -> bool:
    workspace = capture_workspace(target.platform, target.external_id)
    tenant_id = target.tenant_id
    return bool(
        await session.scalar(
            select(
                select(ErasureWork.request_id)
                .where(
                    ErasureWork.account_id.is_not(None),
                    ErasureWork.acknowledged_by.is_(None),
                    ErasureWork.acknowledged_at.is_(None),
                    or_(
                        ErasureWork.workspace == workspace,
                        ErasureWork.account_id.in_(
                            select(Account.id).where(Account.tenant_id == tenant_id)
                        ),
                        ErasureWork.account_id.in_(
                            select(PlatformPrincipal.account_id).where(
                                PlatformPrincipal.tenant_id == tenant_id
                            )
                        ),
                        ErasureWork.account_id.in_(
                            select(CliPrincipal.account_id).where(
                                CliPrincipal.tenant_id == tenant_id
                            )
                        ),
                    ),
                )
                .exists()
            )
        )
    )
