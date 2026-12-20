"""Resolve and preserve receiver relationships in the caller's transaction."""

from collections import defaultdict
from collections.abc import Collection, Mapping
from typing import cast
from uuid import UUID

from daimon.core._models import Account, Tenant, WebPerson, WebSession, WebSessionPerson
from daimon.core.config import DoorServer, valid_door_workspace
from daimon.core.door_registration import ErasureRoute, erasure_receivers
from daimon.core.erasure import ErasureMembershipChanged
from daimon.core.errors import StoreError
from daimon.core.stores import erasure_work
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession


def _invalid_tenant() -> StoreError:
    return StoreError("Invalid tenant identity for connected-server deletion.")


async def routes_for_tenants(
    session: AsyncSession,
    *,
    tenant_ids: Collection[UUID],
    doors: tuple[DoorServer, ...],
) -> dict[UUID, tuple[ErasureRoute, ...]]:
    from daimon.core.node_exchange import workspace_of

    requested = frozenset(tenant_ids)
    if not requested:
        return {}

    rows = (
        await session.execute(
            select(Tenant.id, Tenant.platform, Tenant.external_id).where(Tenant.id.in_(requested))
        )
    ).all()
    if len(rows) != len(requested):
        raise _invalid_tenant()

    workspaces: dict[UUID, str] = {}
    routes: dict[UUID, tuple[ErasureRoute, ...]] = {}
    for tenant_id, platform, external_id in rows:
        if platform in ("cli", "web"):
            routes[tenant_id] = ()
            continue
        if not isinstance(external_id, str):
            raise _invalid_tenant()
        workspace = workspace_of(platform, external_id)
        if not valid_door_workspace(workspace):
            raise _invalid_tenant()
        workspaces[tenant_id] = cast("str", workspace)

    by_workspace: dict[str, list[ErasureRoute]] = defaultdict(list)
    for route in sorted(set(erasure_receivers(doors, workspaces=frozenset(workspaces.values())))):
        by_workspace[route[0]].append(route)
    routes.update(
        (tenant_id, tuple(by_workspace[workspace])) for tenant_id, workspace in workspaces.items()
    )
    return routes


async def preserve_receivers(
    session: AsyncSession,
    *,
    tenants_by_account: Mapping[UUID, Collection[UUID]],
    doors: tuple[DoorServer, ...],
) -> None:
    routes = await routes_for_tenants(
        session,
        tenant_ids={tenant_id for tenants in tenants_by_account.values() for tenant_id in tenants},
        doors=doors,
    )
    for account_id, tenants in sorted(tenants_by_account.items()):
        for workspace, server, issuer, origin in sorted(
            {route for tenant_id in tenants for route in routes[tenant_id]}
        ):
            await erasure_work.ensure_work(
                session,
                account_id=account_id,
                workspace=workspace,
                server=server,
                issuer=issuer,
                origin=origin,
            )


async def capture_account_home(session: AsyncSession, *, account_id: UUID) -> UUID | None:
    return await session.scalar(select(Account.tenant_id).where(Account.id == account_id))


async def lock_capture_tenants(
    session: AsyncSession, *, tenant_ids: Collection[UUID]
) -> frozenset[UUID]:
    if not tenant_ids:
        return frozenset()
    query = (
        select(Tenant.id)
        .where(Tenant.id.in_(tenant_ids))
        .order_by(Tenant.id)
        .with_for_update(read=True, key_share=True)
    )
    return frozenset(await session.scalars(query))


async def lock_capture_accounts(
    session: AsyncSession, *, account_ids: Collection[UUID]
) -> dict[UUID, UUID]:
    if not account_ids:
        return {}
    query = (
        select(Account.id, Account.tenant_id)
        .where(Account.id.in_(account_ids))
        .order_by(Account.id)
        .with_for_update(nowait=True)
    )
    return {account_id: tenant_id for account_id, tenant_id in await session.execute(query)}


async def lock_erasure_web_rows(
    session: AsyncSession, *, account_ids: Collection[UUID]
) -> tuple[frozenset[UUID], frozenset[UUID]]:
    if not account_ids:
        return frozenset(), frozenset()

    people = select(WebPerson.id).where(WebPerson.account_id.in_(account_ids))
    sessions = select(WebSession.id).where(
        or_(
            WebSession.current_person_id.in_(people),
            WebSession.id.in_(
                select(WebSessionPerson.session_id).where(WebSessionPerson.person_id.in_(people))
            ),
        )
    )
    person_ids = frozenset(await session.scalars(people))
    session_ids = frozenset(await session.scalars(sessions))
    locked_sessions = frozenset(
        await session.scalars(
            select(WebSession.id)
            .where(WebSession.id.in_(session_ids))
            .order_by(WebSession.id)
            .with_for_update(nowait=True)
        )
    )
    locked_people = frozenset(
        await session.scalars(
            select(WebPerson.id)
            .where(WebPerson.id.in_(person_ids))
            .order_by(WebPerson.id)
            .with_for_update(nowait=True)
        )
    )
    current_people = frozenset(await session.scalars(people))
    current_sessions = frozenset(await session.scalars(sessions))
    if current_sessions - locked_sessions or current_people - locked_people:
        raise ErasureMembershipChanged
    return current_sessions, current_people
