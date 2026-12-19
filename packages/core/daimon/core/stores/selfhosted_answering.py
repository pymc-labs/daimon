"""Which agent answers a self-hosted conversation.

A self-hosted reply runs on the setup's harness record, so a conversation's binding
names that record's agent. The agent answering is the one the binding's configuration
revision was made for (an agent's own backend or a conversation's model choice, as
admission reads it), else the setup's own agent: a channel pin's revision names no other.
"""

from __future__ import annotations

import uuid

from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import mux_state
from mux.contracts.ids import ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Slot
from sqlalchemy.ext.asyncio import AsyncSession


async def answers(session: AsyncSession, binding: ProviderBinding, ma_agent_id: str) -> bool:
    """Whether `ma_agent_id` answers the self-hosted conversation `binding` holds."""
    channel = binding.thread.channel
    owner = await mux_state.config_agent_id(session, channel, binding.config_revision)
    if owner is None:
        return binding.native_refs.get("agent") == ma_agent_id
    tenant_id = uuid.UUID(channel.tenant_id)
    return owner == derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)


async def answering_binding(
    session: AsyncSession, thread: ThreadRef, account_id: str, ma_agent_id: str
) -> tuple[ProviderBinding | None, bool]:
    """The self-hosted binding of `ma_agent_id`'s conversation in `thread`, and whether that
    agent answers it: the shared slot's, else the caller's own, as admission picks a slot.
    `(None, False)` when neither slot is self-hosted."""
    found: ProviderBinding | None = None
    for slot in (Slot(thread=thread), Slot(thread=thread, account_id=account_id)):
        binding = await mux_state.get_binding(session, slot)
        if binding is None or binding.provider != "selfhosted":
            continue
        if await answers(session, binding, ma_agent_id):
            return binding, True
        found = found or binding
    return found, False
