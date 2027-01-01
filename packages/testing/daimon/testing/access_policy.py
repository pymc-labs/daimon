"""A workspace's access policy as a test's starting point.

A test that only needs a policy to be there says so with these; `set_access_policy` and
`clear_access_policy` are for the tests of a write itself.
"""

from __future__ import annotations

import uuid

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBase,
    clear_access_policy,
    load_access_policy_and_revision,
    set_access_policy,
)
from sqlalchemy.ext.asyncio import AsyncSession


async def _base(session: AsyncSession, tenant_id: uuid.UUID) -> PolicyBase | None:
    """What is stored now; None when it no longer reads, which a test may still replace."""
    try:
        return (await load_access_policy_and_revision(session, tenant_id=tenant_id))[1]
    except AccessPolicyUnreadable:
        return None


async def seed_access_policy(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    policy: TenantAccessPolicy,
    written_by: uuid.UUID | None = None,
    why: str | None = None,
    approved_by: str | None = None,
) -> int:
    """Store `policy` over whatever is stored; the new revision."""
    return await set_access_policy(
        session,
        tenant_id=tenant_id,
        policy=policy,
        base=await _base(session, tenant_id),
        written_by=written_by,
        why=why,
        approved_by=approved_by,
    )


async def unseed_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Delete the stored policy, whatever it is; True if there was one."""
    base = await _base(session, tenant_id)
    return await clear_access_policy(session, tenant_id=tenant_id, base=base)
