"""Gather evidence for the caller classifier from a verified routine credential."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from daimon.core.caller_proof import RoutineEvidence
from daimon.core.mcp_auth import SessionCredential
from daimon.core.routine_approval import revision_now
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.lead_intake import execution_is_active, fire_revision
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_session_origin
from sqlalchemy.ext.asyncio import AsyncSession


async def gather_routine_evidence(
    session: AsyncSession,
    *,
    credential: SessionCredential,
    routine_execution: tuple[UUID, UUID],
    now: datetime,
) -> RoutineEvidence | None:
    """Gather the rows for the classifier using the execution claim from the verified token."""
    tenant_id, account_id = credential.tenant_id, credential.account_id
    routine_id, execution_id = routine_execution
    routine = await get_routine(session, routine_id, tenant_id=tenant_id)
    if routine is None:
        return None

    tenant = await get_tenant(session, tenant_id)
    if tenant is None:
        return None
    platform = tenant.platform
    owner = (
        await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=routine.created_by_user_id
        )
        if routine.created_by_user_id
        else None
    )
    origin = await get_session_origin(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        platform=platform,
        chat_session_id=credential.grant,
        now=now,
    )
    active = await execution_is_active(session, tenant_id, routine_id, execution_id)
    started = await fire_revision(session, tenant_id, routine_id, execution_id)
    return RoutineEvidence(
        routine=routine,
        execution=routine_execution,
        platform=platform,
        owner=owner.account_id if owner else None,
        run_account=account_id,
        origin=origin,
        execution_active=active,
        unedited=routine.enabled
        and started is not None
        and started == await revision_now(session, routine),
        thread_parent=None,
        held=credential.hold.channel_id if credential.hold else None,
    )
