"""A workspace's access policy as a test's starting point.

Every write of the policy in the product names the policy it was made from (`base`), so that
none undoes another's. A test that only needs a policy to be there says so with these instead.
"""

from __future__ import annotations

import uuid

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.stores.access_policy import clear_access_policy, policy_base, set_access_policy
from sqlalchemy.ext.asyncio import AsyncSession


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
        base=await policy_base(session, tenant_id=tenant_id),
        written_by=written_by,
        why=why,
        approved_by=approved_by,
    )


async def unseed_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Delete the stored policy, whatever it is; True if there was one."""
    base = await policy_base(session, tenant_id=tenant_id)
    return await clear_access_policy(session, tenant_id=tenant_id, base=base)
