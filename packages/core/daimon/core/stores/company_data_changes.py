"""Changes to company data an agent prepared and a person's own app confirms, or sent itself.

One row, one confirmation, at most one send. `dispatch_started_at` is committed before the first
byte leaves; nothing sends the row after that. A row's state is read from its times, by the
database's clock, so a process that stopped reads as "not sent" before that commit and as
"unknown" 150 seconds after it, with no worker.

The switch is one database row: turning it off adds one to `generation` in the same step. Each
change keeps the number it was made under, so what waited before is void for good.
"""

from __future__ import annotations

import secrets
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from daimon.core._models import CompanyDataChange, CompanyDataSwitch
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from sqlalchemy import ColumnElement, and_, case, delete, func, literal, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

type Kind = Literal["everyday", "sensitive", "file"]
"""`file`: a request to open one file, which `stores.file_grants` keeps once the person says yes."""
type Result = Literal[
    "changed", "unchanged", "needs_input", "partial", "refused", "not_sent", "unknown"
]
type State = Literal["waiting", "expired", "running"] | Result

WAITS: Final = timedelta(minutes=15)
START_WITHIN: Final = timedelta(seconds=20)
"""A claimed change that has not started by then never will."""
UNKNOWN_AFTER: Final = timedelta(seconds=150)
"""Longer than the longest send, so a live one is never called unknown."""
REPEATS: Final = timedelta(hours=24)
AGAIN: Final = timedelta(minutes=5)
"""An app that lost an answer sends the same change again. For so long after it was made, it is
not sent again."""
KEPT: Final = timedelta(days=30)
MAX_WAITING: Final = 10
PER_HOUR: Final[dict[Kind, int]] = {"everyday": 30, "sensitive": 10, "file": 10}
_ALPHABET = "23456789ABCDEFGHJKMNPQRSTVWXYZ"


@dataclass(frozen=True, slots=True)
class Prepared:
    """What the caller decided about a new change. One an app sends itself has no agent and no
    conversation."""

    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform_user_id: str
    agent_id: uuid.UUID | None
    conversation: str | None
    server: str
    registration: str
    tool: str
    kind: Kind
    arguments: str
    match_hash: str
    change: str
    details: str | None


@dataclass(frozen=True, slots=True)
class Change(Prepared):
    code: str
    created_at: datetime
    expires_at: datetime
    dispatch_started_at: datetime | None
    result: str | None
    data: str | None
    state: State


@dataclass(frozen=True, slots=True)
class Switch:
    enabled: bool
    generation: int


class TooMany(Exception):
    """The person already has as many as they may."""


class SwitchedOff(Exception):
    """Changes from apps are off, or were off since this change was prepared."""


def _now() -> ColumnElement[datetime]:
    return func.pg_catalog.clock_timestamp()


_generation = select(CompanyDataSwitch.generation).scalar_subquery()
_state: ColumnElement[str] = case(
    (
        and_(
            CompanyDataChange.status == "waiting",
            or_(
                CompanyDataChange.expires_at <= _now(),
                CompanyDataChange.generation.is_distinct_from(_generation),
            ),
        ),
        "expired",
    ),
    (
        and_(
            CompanyDataChange.status == "claimed",
            CompanyDataChange.dispatch_started_at.is_(None),
            CompanyDataChange.claimed_at <= _now() - START_WITHIN,
        ),
        "not_sent",
    ),
    (
        and_(
            CompanyDataChange.status == "claimed",
            CompanyDataChange.dispatch_started_at <= _now() - UNKNOWN_AFTER,
        ),
        "unknown",
    ),
    (CompanyDataChange.status == "claimed", "running"),
    else_=CompanyDataChange.status,
)


async def read_switch(session: AsyncSession) -> Switch:
    """The switch, held against a change until this transaction ends. No row means off."""
    row = (
        await session.execute(
            select(CompanyDataSwitch.enabled, CompanyDataSwitch.generation).with_for_update(
                read=True
            )
        )
    ).one_or_none()
    return Switch(False, 0) if row is None else Switch(row.enabled, row.generation)


async def set_switch(session: AsyncSession, *, enabled: bool) -> Switch:
    """Turn changes from apps on or off. Off also voids everything that waits, for good."""
    row = (
        await session.execute(
            insert(CompanyDataSwitch)
            .values(singleton=True, enabled=enabled, generation=1)
            .on_conflict_do_update(
                index_elements=[CompanyDataSwitch.singleton],
                set_={
                    "enabled": enabled,
                    "generation": CompanyDataSwitch.generation + (0 if enabled else 1),
                    "changed_at": _now(),
                },
            )
            .returning(CompanyDataSwitch.enabled, CompanyDataSwitch.generation)
        )
    ).one()
    return Switch(row.enabled, row.generation)


async def hold_person(session: AsyncSession, platform_user_id: str) -> None:
    """One person's changes, in every workspace, are counted one at a time."""
    key = func.hashtextextended(literal(f"company-data-changes:{platform_user_id}"), 0)
    await session.execute(select(func.pg_advisory_xact_lock(key)))


async def _changes(session: AsyncSession, *where: ColumnElement[bool]) -> list[Change]:
    rows = await session.execute(
        select(CompanyDataChange, _state.label("state"))
        .where(*where)
        .order_by(CompanyDataChange.created_at.desc())
    )
    return [
        Change(
            id=row.id,
            tenant_id=row.tenant_id,
            account_id=row.account_id,
            platform_user_id=row.platform_user_id,
            agent_id=row.agent_id,
            conversation=row.conversation,
            server=row.server,
            registration=row.registration,
            tool=row.tool,
            kind=cast(Kind, row.kind),
            arguments=row.arguments,
            match_hash=row.match_hash,
            change=row.change,
            details=row.details,
            code=row.code,
            created_at=row.created_at,
            expires_at=row.expires_at,
            dispatch_started_at=row.dispatch_started_at,
            result=row.result,
            data=row.data,
            state=cast(State, state),
        )
        for row, state in rows
    ]


async def earlier_same(
    session: AsyncSession, change: Prepared, exact: ExactArguments
) -> Change | None:
    """The newest same change of the last day whose answer decides what a repeat may do: it
    waits in this conversation, runs, or changed (or may have changed) something."""
    await hold_person(session, change.platform_user_id)
    for row in await _changes(
        session,
        CompanyDataChange.platform_user_id == change.platform_user_id,
        CompanyDataChange.tenant_id == change.tenant_id,
        CompanyDataChange.server == change.server,
        CompanyDataChange.tool == change.tool,
        CompanyDataChange.match_hash == change.match_hash,
        CompanyDataChange.created_at > _now() - REPEATS,
    ):
        here = (row.conversation, row.agent_id) == (change.conversation, change.agent_id)
        if row.state not in ("running", "changed", "partial", "unknown") and not (
            row.state == "waiting" and here
        ):
            continue
        if exact.matches(prepare_arguments(row.server, row.tool, row.arguments.encode())):
            return row
    return None


async def again_at(session: AsyncSession, earlier: Change) -> datetime | None:
    """When an app may send this change again; None: now."""
    at = CompanyDataChange.finished_at + AGAIN
    return await session.scalar(select(at).where(CompanyDataChange.id == earlier.id, at > _now()))


async def store(session: AsyncSession, change: Prepared) -> Change:
    """Keep a new change, waiting. The database allows one open row per equal change. A change an
    app sends itself never waits, so what does is not counted against it."""
    switch = await read_switch(session)
    if not switch.enabled:
        raise SwitchedOff
    await hold_person(session, change.platform_user_id)
    mine = CompanyDataChange.platform_user_id == change.platform_user_id
    await session.execute(
        update(CompanyDataChange)
        .where(mine, CompanyDataChange.status == "waiting", _state == "expired")
        # It ended when its time ran out, not now: its values are kept from that moment.
        .values(status="expired", finished_at=func.least(_now(), CompanyDataChange.expires_at))
        .execution_options(synchronize_session=False)
    )
    waiting = await session.scalar(
        select(func.count()).where(mine, CompanyDataChange.status == "waiting")
    )
    stays = change.conversation is not None or change.kind == "file"
    if stays and (waiting or 0) >= MAX_WAITING:
        raise TooMany
    drawn = "".join(secrets.choice(_ALPHABET) for _ in range(8))
    await session.execute(
        insert(CompanyDataChange).values(
            **{name: getattr(change, name) for name in Prepared.__slots__},
            code=f"{drawn[:4]}-{drawn[4:]}",
            generation=switch.generation,
            status="waiting",
            created_at=_now(),
            expires_at=_now() + WAITS,
        )
    )
    (kept,) = await _changes(session, CompanyDataChange.id == change.id)
    return kept


async def find(
    session: AsyncSession, *, code: str, platform_user_id: str, accounts: Sequence[uuid.UUID]
) -> Change | None:
    """A change by its code, only for the person it was prepared for."""
    found = await _changes(
        session,
        CompanyDataChange.code == code,
        CompanyDataChange.platform_user_id == platform_user_id,
        CompanyDataChange.account_id.in_(accounts),
        CompanyDataChange.created_at > _now() - REPEATS,
    )
    return found[0] if found else None


async def waiting_in(
    session: AsyncSession, *, conversation: str, account_id: uuid.UUID
) -> list[Change]:
    """What one conversation prepared and nobody confirmed yet, newest first."""
    return await _changes(
        session,
        CompanyDataChange.conversation == conversation,
        CompanyDataChange.account_id == account_id,
        _state == "waiting",
    )


async def claim(session: AsyncSession, change: Change) -> uuid.UUID | None:
    """Take the one confirmation. None when another call has it, it expired, or it is void."""
    if not (await read_switch(session)).enabled:
        raise SwitchedOff
    await hold_person(session, change.platform_user_id)
    # A second press reads how the first one ended, also when that one used up the hour.
    if not await _changes(session, CompanyDataChange.id == change.id, _state == "waiting"):
        return None
    confirmed = await session.scalar(
        select(func.count()).where(
            CompanyDataChange.platform_user_id == change.platform_user_id,
            CompanyDataChange.kind == change.kind,
            CompanyDataChange.claimed_at > _now() - timedelta(hours=1),
        )
    )
    if (confirmed or 0) >= PER_HOUR[change.kind]:
        raise TooMany
    mine = uuid.uuid4()
    moved = await _moved(
        session,
        change.id,
        _state == "waiting",
        status="claimed",
        claimed_at=_now(),
        claim_id=mine,
    )
    return mine if moved else None


async def start_dispatch(session: AsyncSession, change_id: uuid.UUID, claim_id: uuid.UUID) -> bool:
    """The last step before the first byte: commit it, then send. False means do not send."""
    if not (await read_switch(session)).enabled:
        raise SwitchedOff
    return await _moved(
        session,
        change_id,
        CompanyDataChange.claim_id == claim_id,
        CompanyDataChange.dispatch_started_at.is_(None),
        CompanyDataChange.expires_at > _now(),
        CompanyDataChange.generation == _generation,
        _state == "running",
        dispatch_started_at=_now(),
    )


async def settle(
    session: AsyncSession,
    change_id: uuid.UUID,
    claim_id: uuid.UUID,
    state: Result,
    *,
    result: str | None = None,
    data: str | None = None,
) -> bool:
    """Keep how the send ended. The same claim may still settle a change read as unknown."""
    return await _moved(
        session,
        change_id,
        CompanyDataChange.claim_id == claim_id,
        CompanyDataChange.status == "claimed",
        status=state,
        result=result,
        data=data,
        finished_at=_now(),
    )


async def drop_waiting(
    session: AsyncSession,
    *,
    accounts: Sequence[uuid.UUID],
    platform_user_id: str,
    kind: Kind,
    same: Prepared | None = None,
) -> int:
    """End what waits of one kind, a yes that has not taken effect yet included: all of it, or
    the same request made again (`same`). Answers with how many there were."""
    await hold_person(session, platform_user_id)
    names = ("match_hash", "conversation", "agent_id", "server") if same else ()
    where = [getattr(CompanyDataChange, name) == getattr(same, name) for name in names]
    said = "Another request replaced this." if same else "You stopped this."
    dropped = await session.execute(
        update(CompanyDataChange)
        .where(
            CompanyDataChange.account_id.in_(accounts),
            CompanyDataChange.platform_user_id == platform_user_id,
            CompanyDataChange.kind == kind,
            or_(
                _state == "waiting",
                and_(_state == "running", CompanyDataChange.dispatch_started_at.is_(None)),
            ),
            *where,
        )
        .values(status="refused", result=said, finished_at=_now())
        .execution_options(synchronize_session=False)
    )
    return cast(CursorResult[Any], dropped).rowcount


async def _moved(
    session: AsyncSession, change_id: uuid.UUID, *where: ColumnElement[bool], **values: object
) -> bool:
    row = await session.execute(
        update(CompanyDataChange)
        .where(CompanyDataChange.id == change_id, *where)
        .values(**values)
        .returning(CompanyDataChange.id)
        .execution_options(synchronize_session=False)
    )
    return row.one_or_none() is not None


async def count_changes_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    count = select(func.count()).where(CompanyDataChange.account_id == account_id)
    return await session.scalar(count) or 0


async def delete_changes_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    gone = delete(CompanyDataChange).where(CompanyDataChange.account_id == account_id)
    return cast(CursorResult[Any], await session.execute(gone)).rowcount


async def sweep(session: AsyncSession) -> None:
    """A day after a change ended its values go; after 30 days the row goes."""
    ended = func.coalesce(
        CompanyDataChange.finished_at,
        CompanyDataChange.dispatch_started_at,
        CompanyDataChange.expires_at,
    )
    await session.execute(delete(CompanyDataChange).where(ended < _now() - KEPT))
    await session.execute(
        update(CompanyDataChange)
        .where(
            ended < _now() - REPEATS,
            or_(
                CompanyDataChange.arguments != "",
                CompanyDataChange.result.is_not(None),
                CompanyDataChange.data.is_not(None),
            ),
        )
        .values(
            # Take expired rows out of the waiting index before they share a blank hash.
            status=case(
                (CompanyDataChange.status == "waiting", "expired"),
                else_=CompanyDataChange.status,
            ),
            arguments="",
            match_hash="",
            change="",
            details=None,
            result=None,
            data=None,
        )
        .execution_options(synchronize_session=False)
    )
