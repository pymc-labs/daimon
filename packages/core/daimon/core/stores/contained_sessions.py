"""The provider sessions of a contained run. Callers commit.

Every function takes the run whole (`RunIdentity`), and a row is the run's only when its
workspace, account, kind and id all match: one chain of sessions has one account, so it
goes at one time.

What decides takes its locks in one order, on every path: the workspace, the account, the
run's sessions, then the slot its conversation is bound in. A deletion takes the first two
before it reaches the others, so neither waits for the other in a circle.
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from daimon.core._models import ContainedSession
from daimon.core.stores.agent_backends import actor_exists
from daimon.core.stores.domain import ContainedSessionRow
from daimon.core.stores.mux_state import read_execution_binding
from mux.state.lease import Slot
from mux.state.store import SESSION_REF
from sqlalchemy import ColumnElement, and_, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.contained_run import RunIdentity

# What a statement of a stricter transaction reads is as old as the transaction's first one, so
# a session added while it waited for the run would be missed.
_READS_ANEW = func.current_setting("transaction_isolation") == "read committed"


def _of(run: RunIdentity) -> ColumnElement[bool]:
    return and_(
        ContainedSession.tenant_id == run.tenant_id,
        ContainedSession.account_id == run.account_id,
        ContainedSession.kind == run.kind,
        ContainedSession.run_id == run.id,
    )


async def register(
    session: AsyncSession, run: RunIdentity, *, session_id: str, replaces: str | None = None
) -> bool:
    """Bind a session to its run once; False when it is already bound differently, the run
    has a session and none is announced as replaced, `replaces` is not its own, or its
    account is gone. The run is held when it is True, a repeated call included.

    A successor follows the run's newest session: one made before it and never used, as when
    its worker stopped, stays in the chain and keeps nobody from replacing `replaces`."""
    if replaces is None:
        # Asked before the insert as well: a refusal writes nothing.
        if not await session.scalar(select(_READS_ANEW)) or not await actor_exists(
            session, run.tenant_id, run.account_id
        ):
            return False
    else:
        if not await hold(session, run):
            return False
        before = {row.session_id: row.replaces for row in await of_run(session, run)}
        if replaces not in before:
            return False
        if session_id in before:
            return replaces in _predecessors(before, session_id)
        (replaces,) = before.keys() - set(before.values())
    await session.execute(
        insert(ContainedSession)
        .values(
            tenant_id=run.tenant_id,
            account_id=run.account_id,
            session_id=session_id,
            kind=run.kind,
            run_id=run.id,
            replaces=replaces,
        )
        .on_conflict_do_nothing()
    )
    if replaces is None and not await hold(session, run):
        return False
    row = await get(session, run, session_id=session_id)
    return row is not None and row.replaces == replaces


async def get(
    session: AsyncSession, run: RunIdentity, *, session_id: str
) -> ContainedSessionRow | None:
    """The row of `session_id`, when it is a session of this run."""
    row = await session.scalar(
        select(ContainedSession)
        .where(_of(run), ContainedSession.session_id == session_id)
        .execution_options(populate_existing=True)
    )
    return None if row is None else ContainedSessionRow.model_validate(row)


def _predecessors(before: dict[str, str | None], session_id: str) -> list[str]:
    """Every session of the chain that came before this one."""
    found: list[str] = []
    while (earlier := before[session_id]) is not None:
        found.append(earlier)
        session_id = earlier
    return found


async def hold(session: AsyncSession, run: RunIdentity) -> bool:
    """Hold the run until the caller commits: its workspace and account, its first session,
    then all its sessions. False when one of the first three is gone, and in a transaction
    stricter than READ COMMITTED, which holds none of its sessions. Whoever adds a session or
    notes a request holds the run, so nothing the caller then does to its rows waits.

    The first session is locked by itself: a statement locks only the rows committed before it
    began, and one that waited here would miss the session it waited for."""
    if not await actor_exists(session, run.tenant_id, run.account_id):
        return False
    sessions = select(ContainedSession.session_id).where(_of(run)).with_for_update()
    first = await session.scalars(sessions.where(ContainedSession.replaces.is_(None), _READS_ANEW))
    if first.one_or_none() is None:
        return False
    await session.execute(
        sessions.order_by(ContainedSession.created_at, ContainedSession.session_id)
    )
    return True


async def is_current(
    session: AsyncSession, run: RunIdentity, slot: Slot, *, session_id: str
) -> bool:
    """Whether the run goes on in `session_id`, and does until the caller commits: a session
    of its own, and the one its conversation is bound to. A session that was replaced is not,
    and one made to replace it is not until it is bound. The slot is held, and is the last of
    these locks, so ask this after `hold`; a caller that writes a proof of the run waits for its
    record next (`ContainedDispatch._deciding`)."""
    if (slot.thread.channel.tenant_id, slot.account_id) != (
        str(run.tenant_id),
        str(run.account_id),
    ):
        return False
    bound = await read_execution_binding(session, slot, lock=True)
    if isinstance(bound, str) or bound.native_refs.get(SESSION_REF) != session_id:
        return False
    return await get(session, run, session_id=session_id) is not None


async def of_run(session: AsyncSession, run: RunIdentity) -> list[ContainedSessionRow]:
    """The run's sessions, oldest first."""
    rows = await session.scalars(
        select(ContainedSession)
        .where(_of(run))
        .order_by(ContainedSession.created_at, ContainedSession.session_id)
        .execution_options(populate_existing=True)
    )
    return [ContainedSessionRow.model_validate(row) for row in rows]


async def note_request(
    session: AsyncSession,
    run: RunIdentity,
    *,
    session_id: str,
    surface: list[tuple[str, list[str]]],
    at: datetime,
    once: bool,
) -> bool:
    """Record a session's first request; `once` allows one request in the whole run.

    The sessions are read after the run is held, so one registered while this waited
    counts too."""
    if not await hold(session, run):
        return False
    rows = await of_run(session, run)
    own = next((row for row in rows if row.session_id == session_id), None)
    if own is None or (once and any(row.request_posted_at is not None for row in rows)):
        return False
    if own.request_posted_at is None:
        await session.execute(
            update(ContainedSession)
            .where(_of(run), ContainedSession.session_id == session_id)
            .values(request_posted_at=at, surface=surface)
        )
    return True
