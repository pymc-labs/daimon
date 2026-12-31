from dataclasses import dataclass
from datetime import datetime
from typing import Literal, cast
from uuid import UUID

import sqlalchemy as sa
from daimon.core._models import Account, ErasureWork
from daimon.core.erasure_wire import Op, check_erasure_answer, erasure_request_id
from daimon.core.errors import StoreError
from daimon.core.stores.accounts import account_exists
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement


@dataclass(frozen=True)
class ErasureWorkRow:
    request_id: UUID
    account_id: UUID
    workspace: str
    server: str
    issuer: str
    origin: str
    op: Op


type Unavailable = Literal["missing", "acknowledged", "live"]
type Acknowledgement = Literal["recorded", "missing", "acknowledged", "live", "changed"]
type _WorkColumns = tuple[UUID, UUID | None, str, str, str, str, str]

_IDENTITY_ERROR = "Erasure work identity does not match."
_WORK_COLUMNS = (
    ErasureWork.request_id,
    ErasureWork.account_id,
    ErasureWork.workspace,
    ErasureWork.server,
    ErasureWork.issuer,
    ErasureWork.origin,
    ErasureWork.op,
)
_UNACKNOWLEDGED = sa.and_(
    ErasureWork.acknowledged_by.is_(None), ErasureWork.acknowledged_at.is_(None)
)
_LIVE_ACCOUNT = (
    sa.select(Account.id)
    .where(Account.id == ErasureWork.account_id)
    .correlate(ErasureWork)
    .exists()
)

_OUTSTANDING = sa.and_(ErasureWork.account_id.is_not(None), _UNACKNOWLEDGED, ~_LIVE_ACCOUNT)


def _check_identity(work: ErasureWorkRow) -> None:
    try:
        request_id = erasure_request_id(
            account_id=work.account_id,
            workspace=work.workspace,
            server=work.server,
            issuer=work.issuer,
            origin=work.origin,
        )
    except ValueError:
        raise StoreError(_IDENTITY_ERROR) from None
    if request_id != work.request_id:
        raise StoreError(_IDENTITY_ERROR)


def _read_work(row: _WorkColumns) -> ErasureWorkRow:
    request_id, account_id, workspace, server, issuer, origin, op = row
    assert account_id is not None  # The query or row classification excludes acknowledgements.
    work = ErasureWorkRow(request_id, account_id, workspace, server, issuer, origin, cast(Op, op))
    _check_identity(work)
    return work


def _matches_outstanding(work: ErasureWorkRow) -> ColumnElement[bool]:
    # Account equality also excludes acknowledgements, which clear the account ID.
    return sa.and_(
        ErasureWork.request_id == work.request_id,
        ErasureWork.account_id == work.account_id,
        ErasureWork.workspace == work.workspace,
        ErasureWork.server == work.server,
        ErasureWork.issuer == work.issuer,
        ErasureWork.origin == work.origin,
        ErasureWork.op == work.op,
        ~_LIVE_ACCOUNT,
    )


async def ensure_work(
    session: AsyncSession,
    *,
    account_id: UUID,
    workspace: str,
    server: str,
    issuer: str,
    origin: str,
) -> ErasureWorkRow:
    request_id = erasure_request_id(
        account_id=account_id, workspace=workspace, server=server, issuer=issuer, origin=origin
    )
    locked = await session.scalar(
        sa.select(Account.id)
        .where(Account.id == account_id)
        .with_for_update(read=True, key_share=True)
    )
    if locked is None:
        raise StoreError("Cannot create erasure work for an absent account.")

    statement = (
        insert(ErasureWork)
        .values(
            request_id=request_id,
            account_id=account_id,
            workspace=workspace,
            server=server,
            issuer=issuer,
            origin=origin,
            op="preview",
        )
        .on_conflict_do_nothing(index_elements=[ErasureWork.request_id])
        .returning(*_WORK_COLUMNS)
    )
    inserted = (await session.execute(statement)).tuples().one_or_none()
    if inserted is not None:
        return _read_work(inserted)

    conflict = (
        (
            await session.execute(
                sa.select(*_WORK_COLUMNS, ErasureWork.acknowledged_by, ErasureWork.acknowledged_at)
                .where(ErasureWork.request_id == request_id)
                .with_for_update()
            )
        )
        .tuples()
        .one_or_none()
    )
    if (
        conflict is None
        or conflict[:6] != (request_id, account_id, workspace, server, issuer, origin)
        or conflict[7:] != (None, None)
    ):
        raise StoreError(_IDENTITY_ERROR)
    return _read_work(conflict[:7])


async def for_account(session: AsyncSession, *, account_id: UUID) -> tuple[ErasureWorkRow, ...]:
    rows = await session.execute(
        sa.select(*_WORK_COLUMNS)
        .where(ErasureWork.account_id == account_id, _UNACKNOWLEDGED)
        .order_by(ErasureWork.request_id)
    )
    return tuple(_read_work(row) for row in rows.tuples())


async def has_pending_for_workspace(session: AsyncSession, *, workspace: str) -> bool:
    return bool(
        await session.scalar(
            sa.select(sa.exists().where(_OUTSTANDING, ErasureWork.workspace == workspace))
        )
    )


def pending_ids_query() -> sa.Select[tuple[UUID]]:
    """The erasure worker's pending-work selection, reusable in another statement."""
    return sa.select(ErasureWork.request_id).where(_OUTSTANDING)


async def pending_ids(session: AsyncSession) -> tuple[UUID, ...]:
    return tuple(await session.scalars(pending_ids_query().order_by(ErasureWork.request_id)))


async def get_pending(session: AsyncSession, *, request_id: UUID) -> ErasureWorkRow | Unavailable:
    row = (
        (
            await session.execute(
                sa.select(*_WORK_COLUMNS, _LIVE_ACCOUNT).where(ErasureWork.request_id == request_id)
            )
        )
        .tuples()
        .one_or_none()
    )
    if row is None:
        return "missing"
    if row[1] is None:
        return "acknowledged"
    if row[7]:
        return "live"
    return _read_work(row[:7])


async def apply_answer(session: AsyncSession, *, work: ErasureWorkRow, body: bytes) -> bool:
    check_erasure_answer(body, op=work.op)
    _check_identity(work)
    condition = _matches_outstanding(work)
    if work.op == "preview":
        return (
            await session.scalar(
                sa.update(ErasureWork)
                .where(condition)
                .values(op="erase")
                .returning(ErasureWork.request_id)
            )
            is not None
        )
    return (
        await session.scalar(
            sa.delete(ErasureWork).where(condition).returning(ErasureWork.request_id)
        )
        is not None
    )


async def acknowledge(
    session: AsyncSession, *, work: ErasureWorkRow, local_user: str
) -> Acknowledgement:
    row = (
        (
            await session.execute(
                sa.select(*_WORK_COLUMNS)
                .where(ErasureWork.request_id == work.request_id)
                .with_for_update()
            )
        )
        .tuples()
        .one_or_none()
    )
    if row is None:
        return "missing"
    account_id = row[1]
    if account_id is None:
        return "acknowledged"
    if await account_exists(session, account_id=account_id):
        return "live"
    current = _read_work(row)
    if current != work:
        return "changed"

    acknowledged_by = sa.cast(
        sa.func.json_build_array(
            sa.cast(sa.literal_column("SESSION_USER"), sa.Text()),
            sa.cast(sa.bindparam("local_user", value=local_user), sa.Text()),
        ),
        sa.Text(),
    )
    acknowledged_at = sa.func.clock_timestamp(type_=sa.DateTime(timezone=True))
    updated = await session.scalar(
        sa.update(ErasureWork)
        .where(_matches_outstanding(work))
        .values(account_id=None, acknowledged_by=acknowledged_by, acknowledged_at=acknowledged_at)
        .returning(ErasureWork.request_id)
    )
    if updated is None:
        raise StoreError("Could not record erasure acknowledgement.")
    return "recorded"


async def prune_acknowledgements(session: AsyncSession, *, older_than: datetime, limit: int) -> int:
    if older_than.utcoffset() is None:
        raise ValueError("older_than must include a timezone")
    expired = sa.and_(
        ErasureWork.account_id.is_(None),
        ErasureWork.acknowledged_by.is_not(None),
        ErasureWork.acknowledged_at < older_than,
    )
    oldest = (
        sa.select(ErasureWork.request_id)
        .where(expired)
        .order_by(ErasureWork.acknowledged_at, ErasureWork.request_id)
        .limit(limit)
    )
    deleted = await session.scalars(
        sa.delete(ErasureWork)
        .where(expired, ErasureWork.request_id.in_(oldest))
        .returning(ErasureWork.request_id)
    )
    return len(deleted.all())
