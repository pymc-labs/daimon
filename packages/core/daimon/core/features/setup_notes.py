"""What a feature turned on still needs before it works, said on every path that changes it.

`change_feature` asks `setup_note` after each change, so the CLI, chat `/settings`, the
settings tool and the web app all get the same note on `FeatureChange.note`, and each shows
it beside what changed. The change itself is never refused for it.

Server history reads copied history only for a Discord server whose internal roles are named: the
bot works out room permissions only for such a server. Turned on where they are not, the
note says so, who names them and where.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from daimon.core.access_policy import AccessPolicyUnreadable
from daimon.core.ids import TenantId
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The feature whose reads need the server's internal roles named.
NEEDS_ROLES: Final = "server_history"

ROLES_NEEDED: Final = (
    "Nobody can read copied history on this server until a server admin names its internal "
    "roles: /agent-setup, then Who answers where, then Permissions, then Name your internal "
    "roles. Copying can start meanwhile."
)


@dataclass(frozen=True)
class SetupNote:
    """What is left to do before a change works: in a person's words (`text`), and as the
    command whoever runs Daimon types for it (`command`)."""

    text: str
    command: str


async def setup_note(
    sessions: async_sessionmaker[AsyncSession], *, key: str, on: bool, tenant_id: TenantId
) -> SetupNote | None:
    """The note for `key` now `on` in the workspace, or None when nothing is left to do. A
    stored policy that cannot be read gives none: the change is made, and that policy's own
    refusal is said wherever it is read."""
    if key != NEEDS_ROLES or not on:
        return None
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.platform != "discord":
            return None
        try:
            policy = await load_access_policy(session, tenant_id=tenant_id)
        except AccessPolicyUnreadable:
            return None
    if policy.internal_role_ids:
        return None
    guild = tenant.external_id
    return SetupNote(
        ROLES_NEEDED,
        f"daimon tenants access-policy set discord {guild} --internal-role <role id>",
    )
