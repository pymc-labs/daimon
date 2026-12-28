"""Store for publish requests: a publish an agent asked for, that waits for a person.

One request is pending per workflow; a new one marks it `replaced`.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any, Literal

from daimon.core._models import (
    Account,
    PlatformPrincipal,
    Workflow,
    WorkflowGrant,
    WorkflowPublishRequest,
    WorkspaceAdmin,
    WorkspaceMember,
)
from daimon.core.stores import locked_batch_ids
from daimon.core.stores.tenants import live_tenant_ids
from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, func, literal, or_, select, true, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

#: How long after its decision a requester is still told it.
TELL_FOR = timedelta(days=1)


class PublishRequestRow(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    workflow_id: uuid.UUID
    revision: int
    spec: dict[str, Any]
    note: str
    grants: list[Any]
    status: str
    version: int | None
    requested_by_account_id: uuid.UUID | None
    requested_at: datetime
    decided_by_account_id: uuid.UUID | None
    decided_at: datetime | None
    comment: str | None
    cards: list[Any] | None = None
    told_at: datetime | None = None


async def open_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    revision: int,
    spec: dict[str, Any],
    note: str,
    grants: list[dict[str, Any]],
    requested_by: uuid.UUID,
) -> PublishRequestRow:
    """Ask for approval of `spec`, replacing the workflow's pending request: its cards then
    say a newer request replaced it (`claim_untold`)."""
    await session.execute(
        update(WorkflowPublishRequest)
        .where(
            WorkflowPublishRequest.workflow_id == workflow_id,
            WorkflowPublishRequest.status == "pending",
        )
        .values(status="replaced")
    )
    orm = WorkflowPublishRequest(
        tenant_id=tenant_id,
        workflow_id=workflow_id,
        revision=revision,
        spec=spec,
        note=note,
        grants=grants,
        requested_by_account_id=requested_by,
    )
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    return PublishRequestRow.model_validate(orm)


async def pending_request(
    session: AsyncSession, *, tenant_id: uuid.UUID, workflow_id: uuid.UUID
) -> PublishRequestRow | None:
    orm = (
        await session.execute(
            select(WorkflowPublishRequest).where(
                WorkflowPublishRequest.tenant_id == tenant_id,
                WorkflowPublishRequest.workflow_id == workflow_id,
                WorkflowPublishRequest.status == "pending",
            )
        )
    ).scalar_one_or_none()
    return None if orm is None else PublishRequestRow.model_validate(orm)


async def latest_request(
    session: AsyncSession, *, tenant_id: uuid.UUID, workflow_id: uuid.UUID
) -> PublishRequestRow | None:
    """The workflow's newest request: the pending one when any waits, as a newer one
    replaces it."""
    orm = await session.scalar(
        select(WorkflowPublishRequest)
        .where(
            WorkflowPublishRequest.tenant_id == tenant_id,
            WorkflowPublishRequest.workflow_id == workflow_id,
        )
        .order_by(WorkflowPublishRequest.requested_at.desc())
        .limit(1)
    )
    return None if orm is None else PublishRequestRow.model_validate(orm)


async def get_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    request_id: uuid.UUID,
    decider: uuid.UUID | None = None,
    lock: bool = False,
) -> PublishRequestRow | None:
    """One request; with `decider`, only one they decide (`_decided_by`)."""
    stmt = select(WorkflowPublishRequest).where(
        WorkflowPublishRequest.tenant_id == tenant_id,
        WorkflowPublishRequest.id == request_id,
        _decided_by(decider),
    )
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    orm = await session.scalar(stmt)
    return None if orm is None else PublishRequestRow.model_validate(orm)


async def tenant_of(session: AsyncSession, request_id: uuid.UUID) -> uuid.UUID | None:
    """A request's workspace, for a press in a private message that names none."""
    return await session.scalar(
        select(WorkflowPublishRequest.tenant_id).where(WorkflowPublishRequest.id == request_id)
    )


def _decided_by(account_id: uuid.UUID | None) -> ColumnElement[bool]:
    """The requests a person decides: all for an admin (None), else those their agent asked
    for and those on workflows they own (`service.request_of`)."""
    if account_id is None:
        return true()
    owned = select(Workflow.id).where(Workflow.owner_account_id == account_id)
    return or_(
        WorkflowPublishRequest.requested_by_account_id == account_id,
        WorkflowPublishRequest.workflow_id.in_(owned),
    )


async def inbox_requests(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    decider: uuid.UUID | None,
    decided_since: datetime,
) -> list[PublishRequestRow]:
    """A person's pending requests (`_decided_by`), and those decided since `decided_since`,
    newest first."""
    rows = await session.scalars(
        select(WorkflowPublishRequest)
        .where(
            WorkflowPublishRequest.tenant_id == tenant_id,
            _decided_by(decider),
            or_(
                WorkflowPublishRequest.status == "pending",
                WorkflowPublishRequest.decided_at >= decided_since,
            ),
        )
        .order_by(WorkflowPublishRequest.requested_at.desc())
        .limit(100)
    )
    return [PublishRequestRow.model_validate(r) for r in rows]


async def count_pending(
    session: AsyncSession, *, tenant_id: uuid.UUID, decider: uuid.UUID | None
) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(WorkflowPublishRequest)
            .where(
                WorkflowPublishRequest.tenant_id == tenant_id,
                _decided_by(decider),
                WorkflowPublishRequest.status == "pending",
            )
        )
        or 0
    )


async def decide_request(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    status: str,
    by: uuid.UUID,
    comment: str | None,
    version: int | None,
    now: datetime,
) -> None:
    await session.execute(
        update(WorkflowPublishRequest)
        .where(WorkflowPublishRequest.id == request_id)
        .values(
            status=status,
            decided_by_account_id=by,
            decided_at=now,
            comment=comment,
            version=version,
        )
    )


async def add_cards(
    session: AsyncSession, request_id: uuid.UUID, cards: list[dict[str, Any]]
) -> None:
    """Add the request cards just sent to those it has."""
    held = func.coalesce(WorkflowPublishRequest.cards, literal([], JSONB))
    await session.execute(
        update(WorkflowPublishRequest)
        .where(WorkflowPublishRequest.id == request_id)
        .values(cards=held.op("||")(literal(cards, JSONB)))
    )


async def unclaim(
    session: AsyncSession, request_id: uuid.UUID, claim: Literal["cards", "told_at"]
) -> None:
    """Give back a claim whose round failed, so the next round tries the request again."""
    await session.execute(
        update(WorkflowPublishRequest)
        .where(WorkflowPublishRequest.id == request_id)
        .values({claim: None})
    )


def _on(platform: str) -> ColumnElement[bool]:
    return WorkflowPublishRequest.tenant_id.in_(live_tenant_ids(platform))


async def claim_uncarded(
    session: AsyncSession, *, platform: str, limit: int = 20
) -> list[PublishRequestRow]:
    """Pending requests on `platform` nobody has a card for yet, claimed (`cards` = [])."""
    ids = locked_batch_ids(
        select(WorkflowPublishRequest.id)
        .where(
            WorkflowPublishRequest.status == "pending",
            WorkflowPublishRequest.cards.is_(None),
            _on(platform),
        )
        .order_by(WorkflowPublishRequest.requested_at),
        limit,
    )
    rows = await session.scalars(
        update(WorkflowPublishRequest)
        .where(WorkflowPublishRequest.id.in_(ids))
        .values(cards=[])
        .returning(WorkflowPublishRequest)
    )
    return [PublishRequestRow.model_validate(r) for r in rows]


async def claim_untold(
    session: AsyncSession, *, platform: str, now: datetime, limit: int = 20
) -> list[PublishRequestRow]:
    """Decided requests on `platform` whose chat cards don't show the decision yet, or
    whose requester was not told, claimed. Only those decided since
    `TELL_FOR` reach a requester by private message, so older ones never do."""
    ids = locked_batch_ids(
        select(WorkflowPublishRequest.id)
        .where(
            WorkflowPublishRequest.status != "pending",
            WorkflowPublishRequest.told_at.is_(None),
            or_(
                func.jsonb_array_length(WorkflowPublishRequest.cards) > 0,
                WorkflowPublishRequest.decided_at >= now - TELL_FOR,
            ),
            _on(platform),
        )
        .order_by(WorkflowPublishRequest.decided_at),
        limit,
    )
    rows = await session.scalars(
        update(WorkflowPublishRequest)
        .where(WorkflowPublishRequest.id.in_(ids))
        .values(told_at=now)
        .returning(WorkflowPublishRequest)
    )
    return [PublishRequestRow.model_validate(r) for r in rows]


async def list_admin_candidates(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, exclude: uuid.UUID | None
) -> list[tuple[uuid.UUID, str]]:
    """`(account, chat user id)` of each account linked on `platform` that holds some admin
    standing: a stored admin role, a web owner or admin grant, or the member list's admin.
    The caller keeps those who are one now (`access.admin_now`)."""
    granted = select(WorkspaceAdmin.account_id).where(WorkspaceAdmin.tenant_id == tenant_id)
    listed = select(WorkspaceMember.platform_user_id).where(
        WorkspaceMember.tenant_id == tenant_id, WorkspaceMember.is_admin
    )
    rows = await session.execute(
        select(Account.id, PlatformPrincipal.external_id)
        .join(PlatformPrincipal, PlatformPrincipal.account_id == Account.id)
        .where(
            Account.tenant_id == tenant_id,
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform == platform,
            or_(
                Account.role == "admin",
                Account.id.in_(granted),
                PlatformPrincipal.external_id.in_(listed),
            ),
            *([Account.id != exclude] if exclude is not None else []),
        )
        .order_by(Account.id)
    )
    return [(account_id, user) for account_id, user in rows]


async def add_grants(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    version: int,
    grants: Sequence[Mapping[str, Any]],
    approved_by: uuid.UUID,
    now: datetime,
) -> None:
    """The grants `approved_by` gave one version: kind, node and pins."""
    for g in grants:
        session.add(
            WorkflowGrant(
                tenant_id=tenant_id,
                workflow_id=workflow_id,
                version=version,
                kind=g["kind"],
                node_id=g.get("node_id"),
                tool=g.get("tool"),
                params=dict(g.get("params") or {}),
                pins=dict(g.get("pins") or {}),
                approved_by_account_id=approved_by,
                approved_at=now,
            )
        )
    await session.flush()
