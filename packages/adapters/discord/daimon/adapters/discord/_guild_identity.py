"""Map a Discord guild to its existing tenant identity."""

import uuid

from daimon.core.ma_identity import derive_tenant_uuid


def tenant_of(guild_id: int) -> uuid.UUID:
    return derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
