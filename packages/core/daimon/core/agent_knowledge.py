"""What an agent remembers, read-only: its shared memory, and its memory in each channel.

Shared memory is for an admin or the agent's owner. Channel memory is for admins only,
as a channel's own memory may come from a place the owner cannot see. A store is named
here by a key, never by its id, and is always looked up from the agent, so no request
can read another agent's memory. One memory per agent (`memory_store.keeps_daimon_memory`):
an agent whose record is Daimon's shows Daimon's own stores, any other its Anthropic ones.
"""

from __future__ import annotations

from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_target import AgentTarget, load_target, require_setup
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.memory_store import (
    ANTHROPIC_MEMORY_UNAVAILABLE,
    AnthropicMemoryStore,
    MemoryStore,
    keeps_daimon_memory,
    selfhosted_store,
)
from daimon.core.memory_view import get_memory_content, list_memory_paths
from daimon.core.permissions import SEALED_REFUSAL, sealed_outside
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_memory_stores import (
    get_channel_memory_store_id,
    get_memory_store_id,
    list_channel_memory_stores_for_agent,
)
from daimon.core.stores.platform_names import get_channel_names
from daimon.core.stores.selfhosted_memory import (
    SHARED_SCOPE,
    channel_scope,
    get_store_id,
    list_channel_stores_for_agent,
)
from pydantic import BaseModel, ConfigDict

SHARED = "shared"


class MemoryPlace(BaseModel):
    model_config = ConfigDict(frozen=True)

    store: str
    platform: str
    name: str


class KnowledgeStores(BaseModel):
    model_config = ConfigDict(frozen=True)

    shared: bool
    channels: list[MemoryPlace]


def channel_key(platform: str, channel_id: str) -> str:
    return f"{platform}/{channel_id}"


async def _store(
    deps: AgentEditDeps, target: AgentTarget, actor: AgentActor, store: str
) -> MemoryStore:
    """The memory store `store` names on this agent, or not found."""
    daimon = keeps_daimon_memory(target.agent.id)
    if not daimon and not anthropic_configured(deps.client):
        raise AgentEditError(ANTHROPIC_MEMORY_UNAVAILABLE, kind="unavailable")
    async with deps.session_factory() as session:
        if store == SHARED:
            scope = SHARED_SCOPE
            found = await get_memory_store_id(
                session, tenant_id=actor.tenant_id, agent_id=target.agent_id
            )
        else:
            platform, _, channel_id = store.partition("/")
            if not platform or not channel_id:
                raise AgentEditError("No such memory.", kind="not_found")
            if not actor.subject.is_admin:
                raise AgentEditError("Channel memory is for admins.", kind="forbidden")
            # The channel the store belongs to, not the agent used to reach it: a shared
            # agent serves a private channel too.
            policy = await load_access_policy(session, tenant_id=actor.tenant_id)
            if sealed_outside(
                policy,
                actor.subject.inside,
                channel_ids=(channel_id,),
                operator=actor.subject.operator,
            ):
                raise AgentEditError(SEALED_REFUSAL, kind="forbidden")
            scope = channel_scope(platform, channel_id)
            found = await get_channel_memory_store_id(
                session,
                tenant_id=actor.tenant_id,
                agent_id=target.agent_id,
                platform=platform,
                channel_id=channel_id,
            )
    if daimon:
        kept = await selfhosted_store(
            deps.session_factory, tenant_id=actor.tenant_id, agent_id=target.agent_id, scope=scope
        )
        if kept is not None:
            return kept
    elif found is not None:
        return AnthropicMemoryStore(deps.client, found, actor.scope())
    raise AgentEditError("No such memory.", kind="not_found")


async def list_stores(
    deps: AgentEditDeps, *, actor: AgentActor, ma_agent_id: str
) -> KnowledgeStores:
    """Which memory the agent has: its shared store, and (admins) each channel's."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Memory", read_only=True)  # names only; the text is `read`
    channels: list[MemoryPlace] = []
    tenant_id, agent_id = actor.tenant_id, target.agent_id
    daimon = keeps_daimon_memory(target.agent.id)
    async with deps.session_factory() as session:
        shared = (
            await get_store_id(session, tenant_id=tenant_id, agent_id=agent_id, scope=SHARED_SCOPE)
            if daimon
            else await get_memory_store_id(session, tenant_id=tenant_id, agent_id=agent_id)
        ) is not None
        if actor.subject.is_admin:
            rows = (
                set(
                    await list_channel_stores_for_agent(
                        session, tenant_id=tenant_id, agent_id=agent_id
                    )
                )
                if daimon
                else {
                    (p, c)
                    for p, c, _ in await list_channel_memory_stores_for_agent(
                        session, tenant_id=tenant_id, agent_id=agent_id
                    )
                }
            )
            for platform in sorted({p for p, _ in rows}):
                ids = [c for p, c in rows if p == platform]
                names = await get_channel_names(
                    session, tenant_id=actor.tenant_id, platform=platform, channel_ids=ids
                )
                channels += [
                    MemoryPlace(
                        store=channel_key(platform, c), platform=platform, name=names.get(c, c)
                    )
                    for c in sorted(ids)
                ]
    return KnowledgeStores(shared=shared, channels=channels)


async def list_paths(
    deps: AgentEditDeps, *, actor: AgentActor, ma_agent_id: str, store: str
) -> list[str]:
    """The paths of every memory in `store`."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Memory")
    return await list_memory_paths(await _store(deps, target, actor, store))


async def read(
    deps: AgentEditDeps, *, actor: AgentActor, ma_agent_id: str, store: str, path: str
) -> str:
    """The text of the memory at `path` in `store`."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Memory")
    content = await get_memory_content(await _store(deps, target, actor, store), path)
    if content is None:
        raise AgentEditError("No such memory.", kind="not_found")
    return content
