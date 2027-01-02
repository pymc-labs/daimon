"""Whether a routine nobody watches may make a confirmed write it was approved for.

In a run nobody watches, a write that waits for a person's press is refused
(`tool_safety._decide_tool_call`). A routine may carry an admin's approval for such a write
instead, bound to the routine's revision (`mcp_identity.routine_revision`): a new prompt,
agent, owner or destination asks again. A fire uses an approval only for the revision it
started under (kept on its grant, `stores.execution_grants.fire_revision`), and only while that
is still the routine's revision.

The approvals themselves are read by `stores.routine_approvals.fire_approval`, which counts an
approval only while its approver is known. Only a confirmed write named in
`tool_safety.ROUTINE_APPROVABLE_TOOLS` on Daimon's own server can be approved, and never
past an operator's or an agent rule's deny. Everything else decides as before.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import structlog
from daimon.core.mcp_identity import routine_revision
from daimon.core.private_job import tools_digest
from daimon.core.stores import routine_approvals
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.execution_grants import read_routine_execution, record_tools_digest
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ROUTINE_APPROVABLE_TOOLS, ToolCall
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.fire.subject import RoutineFacts
    from daimon.core.mcp_auth import SessionCredential

log = structlog.get_logger()


ApprovalCheck = Callable[[ToolCall], Awaitable[bool]]
"""Asks, per call, whether the running routine's approval covers it."""


async def _workspace(session: AsyncSession, tenant_id: uuid.UUID) -> str | None:
    tenant = await get_tenant(session, tenant_id)
    return f"{tenant.platform}:{tenant.external_id}" if tenant is not None else None


async def revision_now(session: AsyncSession, row: RoutineFacts) -> str:
    """`mcp_identity.routine_revision` of `row`, in its workspace as Daimon signs it."""
    return routine_revision(row, workspace=await _workspace(session, row.tenant_id))


async def private_run(
    session: AsyncSession,
    settings: Settings | None,
    routine: RoutineRow,
    execution_id: uuid.UUID,
    *,
    started_private: bool | None,
    held: str | None = None,
) -> bool:
    """Whether this live fire may read as its owner: the proof that it can send to nobody else.

    The signed starting kind is private, the routine is private now and reports to its owner's
    private chat, it is the routine the
    fire started under, and the fire's session took the list this process knows
    (`private_job.tools_digest`, noted before anything was sent to the session). Anything
    missing or other is no proof, and the fire reads as a shared job's.
    """
    return await _private_run(
        session,
        settings,
        routine,
        execution_id,
        started_private=started_private,
        held=held,
        require_proof=True,
    )


async def private_run_authority(
    session: AsyncSession,
    settings: Settings | None,
    routine: RoutineRow,
    execution_id: uuid.UUID,
) -> bool:
    """The live private fire checks before its session's tool-list proof exists."""
    return await _private_run(
        session,
        settings,
        routine,
        execution_id,
        started_private=True,
        held=None,
        require_proof=False,
    )


async def _private_run(
    session: AsyncSession,
    settings: Settings | None,
    routine: RoutineRow,
    execution_id: uuid.UUID,
    *,
    started_private: bool | None,
    held: str | None,
    require_proof: bool,
) -> bool:
    if started_private is not True or held is not None:
        return False
    if not routine.private or (routine.destination_kind, routine.destination_id) != (
        "dm",
        routine.created_by_user_id,
    ):
        return False
    fire = await read_routine_execution(session, routine.tenant_id, routine.id, execution_id)
    return (
        fire is not None
        and fire.expires_at > datetime.now(UTC)
        and (not require_proof or fire.tools_digest == tools_digest(settings))
        and fire.revision == await revision_now(session, routine)
    )


async def note_private_tools(
    session: AsyncSession,
    settings: Settings | None,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
) -> bool:
    """Write the proof `private_run` asks for; False when the fire ended or took another list
    before, so a change of the list ends the fire's sends and never rewrites its proof.

    The only writer. The check that compared the run's tools with the private list calls it,
    and commits before anything is sent, whichever provider runs the job."""
    return await record_tools_digest(
        session, tenant_id, routine_id, execution_id, tools_digest(settings)
    )


async def proven_private_run(
    session: AsyncSession, settings: Settings, credential: SessionCredential
) -> bool:
    """Whether this credential is a private job's run with its proof (`private_run`). One held
    to a room never is."""
    claim = credential.routine_execution
    # The signed starting kind is decisive: a shared run never gains owner reads after an
    # edit. An older credential without the claim can prove only a shared run, not this one.
    if claim is None:
        return False
    routine = await get_routine(session, claim[0], tenant_id=credential.tenant_id)
    return routine is not None and await private_run(
        session,
        settings,
        routine,
        claim[1],
        started_private=credential.routine_started_private,
        held=credential.hold and credential.hold.channel_id,
    )


def approval_for(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
) -> ApprovalCheck:
    """The per-call question for one fire of a routine. Only a confirmed write in
    `ROUTINE_APPROVABLE_TOOLS` is asked about: nothing else is read before that holds. Then
    one decision under the routine's row lock (`routine_approvals.fire_approval`): the
    approval must be for the revision the fire started under, and that must still be the
    routine's revision. Each call reads again, so an edit or a withdrawn approval counts at
    once. A failed read approves nothing. The decision still requires Daimon's own server."""

    async def ask(call: ToolCall) -> bool:
        if call.tool_name not in ROUTINE_APPROVABLE_TOOLS:
            return False
        try:
            async with sessions() as session, session.begin():
                workspace = await _workspace(session, tenant_id)
                approval = await routine_approvals.fire_approval(
                    session,
                    tenant_id=tenant_id,
                    routine_id=routine_id,
                    execution_id=execution_id,
                    tool=call.tool_name,
                    revision_of=lambda row: routine_revision(row, workspace=workspace),
                )
                return approval is not None
        except Exception:
            log.warning("routine_approval.read_failed", tool=call.tool_name, exc_info=True)
            return False

    return ask


__all__ = [
    "ApprovalCheck",
    "approval_for",
    "note_private_tools",
    "private_run",
    "private_run_authority",
    "proven_private_run",
    "revision_now",
]
