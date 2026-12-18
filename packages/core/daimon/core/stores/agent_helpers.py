"""Read of an agent's old helper list, kept for `awaits_its_switch`.

Goes with the `agent_helpers` table: both go when a later migration drops it.
"""

from __future__ import annotations

import uuid

from daimon.core._models import AgentHelper
from sqlalchemy.ext.asyncio import AsyncSession


async def is_listed_helper(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, helper_id: str
) -> bool:
    """Whether `helper_id` is on `agent_id`'s old helper list."""
    return await session.get(AgentHelper, (tenant_id, agent_id, helper_id)) is not None
