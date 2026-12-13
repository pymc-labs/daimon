"""Whether a routine nobody watches may make a built-in integration's confirmed write.

In a run nobody watches, a write that waits for a person's press is refused
(`tool_safety._decide_tool_call`). A routine may carry an admin's approval for such a write
instead, bound to the routine's revision (`mcp_identity.routine_revision`): a new prompt,
agent, owner or destination asks again. A fire uses an approval only for the revision it
started under (kept on its grant, `stores.lead_intake.fire_revision`), and only while that
is still the routine's revision.

The approvals themselves are read by `stores.routine_approvals.fire_approval`, which counts an
approval only while its approver is known. Only a built-in integration's confirmed write
(`integration_registry.CONFIRMED`) on Daimon's own server can be approved, only while the
workspace's `builtin_integrations` switch is On, and never past an operator's or an agent
rule's deny. Everything else decides as before.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

import structlog
from daimon.core.features.staged import switch_on
from daimon.core.integration_registry import CONFIRMED
from daimon.core.mcp_identity import routine_revision
from daimon.core.stores import routine_approvals
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ToolCall
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.fire.subject import RoutineFacts

log = structlog.get_logger()


ApprovalCheck = Callable[[ToolCall], Awaitable[bool]]
"""Asks, per call, whether the running routine's approval covers it."""


async def _workspace(session: AsyncSession, tenant_id: uuid.UUID) -> str | None:
    tenant = await get_tenant(session, tenant_id)
    return f"{tenant.platform}:{tenant.external_id}" if tenant is not None else None


async def revision_now(session: AsyncSession, row: RoutineFacts) -> str:
    """`mcp_identity.routine_revision` of `row`, in its workspace as Daimon signs it."""
    return routine_revision(row, workspace=await _workspace(session, row.tenant_id))


def approval_for(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
) -> ApprovalCheck:
    """The per-call question for one fire of a routine. Only a built-in integration's
    confirmed write is asked about, and only while the workspace's `builtin_integrations`
    switch is On: nothing else is read before both hold. Then one decision under the
    routine's row lock (`routine_approvals.fire_approval`): the approval must be for the
    revision the fire started under, and that must still be the routine's revision. Each
    call reads again, so an edit or a withdrawn approval counts at once. A failed read
    approves nothing. The decision still requires Daimon's own server."""

    async def ask(call: ToolCall) -> bool:
        if call.tool_name not in CONFIRMED:
            return False
        try:
            async with sessions() as session, session.begin():
                if not await switch_on(session, tenant_id, "builtin_integrations"):
                    return False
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


__all__ = ["ApprovalCheck", "approval_for", "revision_now"]
