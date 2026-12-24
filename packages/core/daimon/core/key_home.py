"""Where a workspace's saved keys are: the key home's port.

Core asks the key home two things: which of an agent's tool servers have a saved key, and
which tool rules an agent's page shows.

While the workspace's `spaces` switch is not On, or the Spaces build has not answered yet
(`daimon.core.space_access.KEY_HOME`), the answer is today's (`AGENT_KEY_HOME`): servers
and rules by agent. At On it is the Spaces one.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Final, Protocol

from daimon.core.features.staged import switch_on
from daimon.core.stores import agent_mcp_credentials, agent_tool_rules
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.stores.agent_tool_rules import AgentToolRule


class KeyAsk(Protocol):
    """Who asks and where, as a reader of the Spaces' keys takes it. The agent that runs is
    deliberately absent: a key belongs to where and for whom, never to an agent.

    A tool call's `daimon.core.call_place.CallPlace` satisfies it, and so does the Spaces
    build's place (`daimon.core.space_access.Place`).
    """

    @property
    def known(self) -> bool:
        """Daimon placed the call. An unknown place reaches no key at all."""
        ...

    @property
    def tenant_id(self) -> uuid.UUID: ...

    @property
    def platform(self) -> str:
        """The chat app the room is in (`web` for the web app)."""
        ...

    @property
    def room_id(self) -> str | None:
        """The room whose keys apply: a thread's parent channel. None for a direct message,
        or for a call that is in no room."""
        ...

    @property
    def person(self) -> uuid.UUID | None:
        """The account the call is for. None for an unattended run with no owner, or for a
        listing that is for nobody in particular."""
        ...

    @property
    def hide_personal(self) -> bool:
        """Others read the answer (a shared thread, a routine posting to a room): shared
        keys only, never the person's own sign-in."""
        ...


class KeyHome(Protocol):
    """What core asks the key home."""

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
    """Today's key home: servers' keys and rules belong to an agent."""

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
