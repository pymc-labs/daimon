"""What can happen to the stored access policy while a change of it is under way.

An agent's rename (`rename_policy_keys`) rewrites it and holds its row to its commit. A change
that read the policy before that commit still has the old name in hand. A direct edit of the
database takes none of the policy write locks either.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable

from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.permissions import with_agent_rule
from daimon.core.scope import ChannelScopeRef
from daimon.core.stores.access_policy import load_access_policy, load_access_policy_and_revision
from daimon.core.stores.agent_rename import rename_agent_references, rename_policy_keys
from daimon.core.stores.scoped_config_write import set_fields
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]

BLOCKS_ANOTHER = text(
    "SELECT EXISTS (SELECT 1 FROM pg_locks"
    " WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
)
"""Something waits for the asking connection. `pg_locks` is read anew by each statement."""


ASSISTANT = {"assistant": AgentRule(runs_in=("C-far",))}
"""The rule of the renamed agent: the one rule on an agent after a race that kept the rename."""


async def stored_policy(sessions: Sessions, tenant_id: uuid.UUID) -> tuple[TenantAccessPolicy, int]:
    """The whole stored policy and the number of its last revision."""
    async with sessions() as session:
        policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    return policy, base.rev


async def _rule_for_helper(sessions: Sessions, tenant_id: uuid.UUID) -> None:
    async with sessions.begin() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        ruled = with_agent_rule(policy, "helper", AgentRule(runs_in=("C-far",)))
        await seed_access_policy(session, tenant_id=tenant_id, policy=ruled)
        far = ChannelScopeRef(tenant_id=tenant_id, channel_id="C-far")
        await set_fields(session, scope=far, tenant_id=tenant_id, agent_name="helper")


async def _rename_helper(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """What a rename writes, in its order: the rows that name the agent, then the policy."""
    await rename_agent_references(session, tenant_id=tenant_id, old="helper", new="assistant")
    await rename_policy_keys(session, tenant_id=tenant_id, old="helper", new="assistant")


async def change_during_rename(
    sessions: Sessions, tenant_id: uuid.UUID, change: Callable[[], Awaitable[object]]
) -> object:
    """Give the agent `helper` a rule, rename it to `assistant`, start `change` before that
    commits, commit it once the change waits for it; what the change gave or raised."""
    await _rule_for_helper(sessions, tenant_id)
    async with sessions() as rename:
        await _rename_helper(rename, tenant_id)
        changing = asyncio.ensure_future(change())
        async with hang_limit("the change to wait for the rename"):
            while not await rename.scalar(BLOCKS_ANOTHER):
                assert not changing.done(), changing.result()
                await asyncio.sleep(0)
        await rename.commit()
    return (await asyncio.gather(changing, return_exceptions=True))[0]


async def rename_during_change(
    sessions: Sessions, tenant_id: uuid.UUID, change: Callable[[], Awaitable[object]]
) -> object:
    """The other way round: `change` has written the policy and is not committed when the rename
    reaches it, its other rows already rewritten. What the change gave or raised."""
    await _rule_for_helper(sessions, tenant_id)

    async def rename() -> None:
        async with sessions.begin() as session:
            renaming.set_result(await session.scalar(text("SELECT pg_backend_pid()")))
            await _rename_helper(session, tenant_id)

    renaming: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    async with sessions() as gate:  # a change numbers its revision right after it wrote the policy
        await gate.execute(text("LOCK TABLE access_policy_revisions IN SHARE MODE"))
        changing = asyncio.ensure_future(change())
        async with hang_limit("the change to have written the policy"):
            while not await gate.scalar(BLOCKS_ANOTHER):
                assert not changing.done(), changing.result()
                await asyncio.sleep(0)
        rename_task = asyncio.ensure_future(rename())
        waits = text("SELECT cardinality(pg_blocking_pids(:pid)) > 0")
        async with hang_limit("the rename to wait for the change"):
            while not await gate.scalar(waits, {"pid": await renaming}):
                assert not rename_task.done(), "the rename did not wait"
                await asyncio.sleep(0)
        await gate.rollback()
    changed, renamed = await asyncio.gather(changing, rename_task, return_exceptions=True)
    assert renamed is None, renamed
    return changed
