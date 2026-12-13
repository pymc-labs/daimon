"""Where a workspace's saved keys are, asked without opening one: the key home's port.

Core and the built-in integrations ask the key home which integrations have a key in reach
of a place, which of an agent's tool servers have a saved key, and which tool rules an
agent's page shows. While the workspace's `spaces` switch is not On, or the Spaces build
has not answered yet (`daimon.core.space_access.KEY_HOME`), the answer is today's, by
agent (`AGENT_KEY_HOME`); at On it is the Spaces one. The port reads the key tables only.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Final, Protocol

from daimon.core._models import AgentMcpCredential
from daimon.core.features.staged import switch_on
from daimon.core.integration_registry import REGISTRY
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_mcp_credentials, agent_tool_rules
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.stores.agent_tool_rules import AgentToolRule


class KeyHome(Protocol):
    """What core asks the key home."""

    async def saved_integrations(
        self, session: AsyncSession, place: FeaturePlace
    ) -> frozenset[str]:
        """The integrations with a key saved in reach of `place`."""
        ...

    async def credential_urls(
        self,
        session: AsyncSession,
        tenant_id: uuid.UUID,
        agents: Mapping[uuid.UUID, Iterable[str]],
    ) -> dict[uuid.UUID, frozenset[str]]:
        """Per agent (its uuid to its servers' URLs), which servers have a saved key."""
        ...

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        """The tool rules each agent's page shows (`agents`: agent id to name)."""
        ...


class _AgentKeyHome:
    """Today's key home: every key and rule belongs to an agent."""

    async def saved_integrations(
        self, session: AsyncSession, place: FeaturePlace
    ) -> frozenset[str]:
        """The integrations with a company key saved for the agent that answers at `place`,
        or for any agent when it names none. A person's own sign-in turns nothing on for
        others."""
        targets = {i.key_target: i.key for i in REGISTRY}
        query = select(AgentMcpCredential.mcp_server_url).where(
            AgentMcpCredential.tenant_id == place.tenant_id,
            AgentMcpCredential.mcp_server_url.in_(list(targets)),
        )
        if place.agent_id is not None:
            agent = derive_agent_uuid(tenant_id=place.tenant_id, ma_agent_id=place.agent_id)
            query = query.where(AgentMcpCredential.agent_id == agent)
        return frozenset(targets[url] for url in await session.scalars(query))

    async def credential_urls(
        self,
        session: AsyncSession,
        tenant_id: uuid.UUID,
        agents: Mapping[uuid.UUID, Iterable[str]],
    ) -> dict[uuid.UUID, frozenset[str]]:
        rows = await agent_mcp_credentials.list_credentials_many(
            session, tenant_id=tenant_id, agent_ids=list(agents)
        )
        return {agent: frozenset(r.mcp_server_url for r in rows.get(agent, ())) for agent in agents}

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        return await agent_tool_rules.list_rules(
            session, tenant_id=tenant_id, agent_ids=list(agents)
        )


AGENT_KEY_HOME: Final[KeyHome] = _AgentKeyHome()


async def key_home(session: AsyncSession, tenant_id: uuid.UUID) -> KeyHome:
    """The key home that answers for the workspace now."""
    from daimon.core import space_access

    if space_access.KEY_HOME is not None and await switch_on(session, tenant_id, "spaces"):
        return space_access.KEY_HOME
    return AGENT_KEY_HOME


async def saved_integrations(session: AsyncSession, place: FeaturePlace) -> frozenset[str]:
    """The integrations with a key saved in reach of `place`, from the home that answers."""
    home = await key_home(session, place.tenant_id)
    return await home.saved_integrations(session, place)
