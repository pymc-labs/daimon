"""Per-person GitHub access: what each person's own GitHub account may read.

`refresh_workspace` is one scheduler pass for one workspace, run only where its
`github_user_access` switch is On (`daimon.adapters.scheduler.staged`). None until it is
built: the scheduler then runs no loop for it at all.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.config import Settings

refresh_workspace: Callable[[AsyncSession, Settings, uuid.UUID], Awaitable[None]] | None = None
"""Bring one workspace's cached GitHub access up to date, in the transaction it is given."""
