"""The hidden eval tenant: one per deployment, where eval runs keep their sessions and state
apart from every real workspace. Created on first use."""

from __future__ import annotations

import uuid
from typing import Final

from daimon.core.ma_identity import derive_tenant_uuid
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

EVAL_WORKSPACE: Final = "daimon-evals"
EVAL_TENANT_ID: Final[uuid.UUID] = derive_tenant_uuid(platform="cli", workspace_id=EVAL_WORKSPACE)


_CHANNEL_PREFIX: Final = "eval-"


def is_eval_tenant(tenant_id: uuid.UUID) -> bool:
    return tenant_id == EVAL_TENANT_ID


def item_channel(item_id: uuid.UUID) -> str:
    """The channel an item's spend is recorded under: 37 characters, inside the 64 that
    channel ids and environment names allow."""
    return f"{_CHANNEL_PREFIX}{item_id.hex}"


def item_of_channel(channel_id: str) -> uuid.UUID | None:
    """The item an `item_channel` names; None for any other channel."""
    if not channel_id.startswith(_CHANNEL_PREFIX):
        return None
    try:
        return uuid.UUID(hex=channel_id.removeprefix(_CHANNEL_PREFIX))
    except ValueError:
        return None


async def eval_tenant(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    """The eval tenant's id, creating it if this deployment has none yet."""
    from daimon.core.defaults.provisioning import provision_tenant  # stores import this module

    result = await provision_tenant(sessions, platform="cli", workspace_id=EVAL_WORKSPACE)
    return result.tenant_id
