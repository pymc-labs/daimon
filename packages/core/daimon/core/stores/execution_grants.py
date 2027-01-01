"""Run grants: one row per live routine fire or workflow lane. The table keeps its first
name, because renaming it needs a migration."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import NamedTuple
from uuid import UUID, uuid4

import structlog
from daimon.core._models import ExecutionGrant
from daimon.core.execution_grant import (
    WorkflowExecution,
    current_execution,
    current_routine_start_private,
    lane_grant,
)
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

type RevisionReader = Callable[[AsyncSession], Awaitable[str]]
"""Reads a routine's revision in a transaction the caller gives."""


@asynccontextmanager
async def bind_routine_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    routine_id: UUID,
    execution_id: UUID,
    *,
    lifetime_s: float,
    started_private: bool,
    revision: RevisionReader | None = None,
) -> AsyncIterator[None]:
    """Issue a known grant and bind it to the turn. Its caller owns retirement. `revision`
    reads the routine's revision in the transaction that writes the grant: one connection, and
    a read that fails fails the grant."""
    async with sessions() as session, session.begin():
        held = None if revision is None else await revision(session)
        session.add(
            ExecutionGrant(
                tenant_id=tenant_id,
                id=execution_id,
                routine_id=routine_id,
                expires_at=datetime.now(UTC) + timedelta(seconds=lifetime_s),
                routine_revision=held,
            )
        )
    token = current_execution.set((routine_id, execution_id))
    private_token = current_routine_start_private.set(started_private)
    try:
        yield
    finally:
        current_routine_start_private.reset(private_token)
        current_execution.reset(token)


async def retire_routine_execution(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> None:
    """Retire only this fire's grant in the caller's transaction."""
    await session.execute(
        delete(ExecutionGrant).where(
            ExecutionGrant.tenant_id == tenant_id,
            ExecutionGrant.routine_id == routine_id,
            ExecutionGrant.id == execution_id,
        )
    )


@asynccontextmanager
async def routine_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    routine_id: UUID,
    *,
    lifetime_s: float,
    started_private: bool,
    revision: RevisionReader | None = None,
) -> AsyncIterator[None]:
    """A standalone routine grant. Dispatched fires retire it with their outcome."""
    identity = uuid4()
    completed = False
    try:
        async with bind_routine_execution(
            sessions,
            tenant_id,
            routine_id,
            identity,
            lifetime_s=lifetime_s,
            revision=revision,
            started_private=started_private,
        ):
            yield
        completed = True
    finally:
        try:
            async with sessions() as session, session.begin():
                await retire_routine_execution(session, tenant_id, routine_id, identity)
        except Exception as error:
            if completed:
                raise
            structlog.get_logger(__name__).warning(
                "scheduler.standalone_grant_cleanup_failed",
                tenant_id=str(tenant_id),
                routine_id=str(routine_id),
                error_class=type(error).__name__,
            )


@asynccontextmanager
async def workflow_execution(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    run_id: UUID,
    *,
    lane: str,
    lifetime_s: float,
) -> AsyncIterator[UUID]:
    """`routine_execution` for a workflow run's step in `lane`; yields the grant's id.

    One grant per lane (`lane_grant`), so a lane's session keeps one execution across its
    steps and names the step it runs now: each step extends it by `lifetime_s` and leaves
    it. Deleting the run (or its workflow) deletes it, and an expired one is purged.
    """
    identity = lane_grant(run_id, lane)
    expires = datetime.now(UTC) + timedelta(seconds=lifetime_s)
    async with sessions() as session, session.begin():
        await session.execute(
            insert(ExecutionGrant)
            .values(tenant_id=tenant_id, id=identity, expires_at=expires, workflow_run_id=run_id)
            .on_conflict_do_update(
                index_elements=[ExecutionGrant.tenant_id, ExecutionGrant.id],
                set_={"expires_at": func.greatest(ExecutionGrant.expires_at, expires)},
            )
        )
    token = current_execution.set(WorkflowExecution(run_id, identity))
    try:
        yield identity
    finally:
        current_execution.reset(token)


class RoutineExecutionRead(NamedTuple):
    expires_at: datetime
    revision: str | None
    tools_digest: str | None = None


async def read_routine_execution(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> RoutineExecutionRead | None:
    """Read the exact fire's expiry, revision and tool list in one statement."""
    row = (
        await session.execute(
            select(
                ExecutionGrant.expires_at,
                ExecutionGrant.routine_revision,
                ExecutionGrant.tools_digest,
            ).where(
                ExecutionGrant.tenant_id == tenant_id,
                ExecutionGrant.routine_id == routine_id,
                ExecutionGrant.id == execution_id,
            )
        )
    ).one_or_none()
    return RoutineExecutionRead(*row) if row is not None else None


async def record_tools_digest(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID, digest: str
) -> bool:
    """Note the tool list this live fire's session took, once for the fire. False when the fire
    ended or already took another list: a later session cannot replace what an earlier one
    was held to. Both are asked once the row is held, so a wait for it cannot outlast the fire."""
    fire = await session.scalar(
        select(ExecutionGrant)
        .where(
            ExecutionGrant.tenant_id == tenant_id,
            ExecutionGrant.routine_id == routine_id,
            ExecutionGrant.id == execution_id,
        )
        .with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )
    if (
        fire is None
        or fire.expires_at <= datetime.now(UTC)
        or fire.tools_digest not in (None, digest)
    ):
        return False
    fire.tools_digest = digest
    await session.flush()
    return True


async def execution_is_active(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> bool:
    row = await session.get(ExecutionGrant, (tenant_id, execution_id))
    return row is not None and row.routine_id == routine_id and row.expires_at > datetime.now(UTC)


async def fire_revision(
    session: AsyncSession, tenant_id: UUID, routine_id: UUID, execution_id: UUID
) -> str | None:
    """The routine revision a live fire of `routine_id` started under; None when the grant
    is gone, expired, another's, or recorded none."""
    row = await session.get(ExecutionGrant, (tenant_id, execution_id))
    if row is None or row.routine_id != routine_id or row.expires_at <= datetime.now(UTC):
        return None
    return row.routine_revision


async def workflow_execution_is_active(
    session: AsyncSession, tenant_id: UUID, run_id: UUID, execution_id: UUID
) -> bool:
    row = await session.get(ExecutionGrant, (tenant_id, execution_id))
    return row is not None and row.workflow_run_id == run_id and row.expires_at > datetime.now(UTC)


async def workflow_execution_expiry(
    session: AsyncSession, tenant_id: UUID, run_id: UUID, execution_id: UUID
) -> datetime | None:
    """When this run's lane grant ends; None when it is gone or another run's."""
    return await session.scalar(
        select(ExecutionGrant.expires_at).where(
            ExecutionGrant.tenant_id == tenant_id,
            ExecutionGrant.workflow_run_id == run_id,
            ExecutionGrant.id == execution_id,
        )
    )
