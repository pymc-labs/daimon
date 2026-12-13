"""Per-person GitHub access: what each person's own GitHub account may read.

`refresh_workspace` is one scheduler pass for one workspace, run only where its
`github_user_access` switch is On (`daimon.adapters.scheduler.staged`).
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.config import Settings


async def refresh_workspace(
    session: AsyncSession, settings: Settings, tenant_id: uuid.UUID
) -> None:
    """Bring the workspace's cached GitHub access up to date, in the caller's transaction."""
    del session, settings, tenant_id
