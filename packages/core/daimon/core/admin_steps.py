"""The one rule for who may run a step that only an admin may run.

Which steps those are is declared beside the tools and actions (`own_tools.ADMIN_STEP_TOOLS`,
`DaimonAction.admin_only`). Every path that runs such a step, and publish, asks this module,
so none has a rule of its own. The answer is the person's standing now, asked of the chat
platform each time: a stored role or an earlier answer is no proof.
"""

from __future__ import annotations

import uuid
from typing import Final, Literal

from daimon.core.admin_authority import attested_authority
from daimon.core.config import Settings
from daimon.core.daimon_actions import DAIMON_ACTIONS_SERVER, daimon_action
from daimon.core.own_tools import ADMIN_STEP_TOOLS, RETRY_HINT
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.workflows.access import who_of
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "NOT_ADMIN",
    "UNCHECKED",
    "AdminStepAnswer",
    "admin_only_step",
    "may_run_admin_step",
]

#: `refused`: the person is not an admin now. `unknown`: the platform did not answer, so a
#: later try may be allowed.
AdminStepAnswer = Literal["allowed", "refused", "unknown"]

#: What a run says when the person it acts as is not an admin now.
NOT_ADMIN: Final = (
    "Only an admin can use this step, and the person this runs as is not one. "
    "Nothing was changed. Ask an admin to publish the workflow."
)
#: What a run says when it could not check. It ends as an own tool's error ends when a retry
#: may get past it.
UNCHECKED: Final = (
    f"Daimon could not check just now whether the person this runs as is an admin. "
    f"Nothing was changed. {RETRY_HINT}"
)


def admin_only_step(tool: str) -> bool:
    """Whether the Action `server/tool` is one only an admin may run."""
    server, _, name = tool.rpartition("/")
    if server == DAIMON_ACTIONS_SERVER:
        action = daimon_action(server, name)
        return action is not None and action.admin_only
    return server == DAIMON_SERVER_NAME and name in ADMIN_STEP_TOOLS


async def may_run_admin_step(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> AdminStepAnswer:
    """Whether the account is a Daimon admin of the workspace now. An account that is
    suspended, has no chat user or is of another workspace is refused; a platform that cannot
    answer is unknown."""
    async with sessionmaker() as session:
        account = await get_account_with_tenant(session, account_id=account_id)
        if await who_of(session, tenant_id, account_id) is None:  # Suspended.
            return "refused"
    if account is None or account.tenant_id != tenant_id or account.platform_user_id is None:
        return "refused"
    authority = await attested_authority(
        sessionmaker,
        settings,
        tenant_id=tenant_id,
        platform_user_id=account.platform_user_id,
    )
    if authority is None:
        return "unknown"
    return "allowed" if authority.daimon_admin else "refused"
