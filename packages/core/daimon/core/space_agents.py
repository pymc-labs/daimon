"""An agent that answers a saved Space's name is not archived.

A Space whose name reaches no agent gives its people no answer, and an archive can't be
undone. Every archive asks here, through the lookup a turn uses, as its last wait.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence

from anthropic import AsyncAnthropic
from daimon.core.errors import UserFacingError
from daimon.core.ma_resolver import find_agent_id_cached, new_resolver_cache
from daimon.core.spaces import SpaceSpec
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    compiled_spaces,
    load_access_policy,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SETTINGS_UNREADABLE = (
    "The access settings here could not be read, so nothing was archived. "
    "Ask an admin to check them."
)


class AgentNamedBySpace(UserFacingError):
    """The archive is refused: the agent answers for these saved Spaces."""

    def __init__(self, spaces: Sequence[str]) -> None:
        self.spaces = tuple(spaces)
        self.step = (
            "Change the Space's agent" if len(spaces) == 1 else "Change the agent of these Spaces"
        )
        super().__init__(
            f"This agent can't be archived yet. {self.answers_for}. {self.step} first. "
            "Whoever runs Daimon can do that."
        )

    @property
    def answers_for(self) -> str:
        quoted = [f"'{space}'" for space in self.spaces]
        if len(quoted) == 1:
            return f"It answers for the Space {quoted[0]}"
        return f"It answers for the Spaces {', '.join(quoted[:-1])} and {quoted[-1]}"


async def load_saved_spaces(
    records: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> dict[str, SpaceSpec]:
    """The tenant's saved Spaces, whether or not the `spaces` switch is On. Takes no lock.

    Settings that can't be read may name any agent: `AccessPolicyUnreadable`, in words for
    the person who asked."""
    try:
        async with records() as session:
            return compiled_spaces(await load_access_policy(session, tenant_id=tenant_id))
    except AccessPolicyUnreadable as exc:
        raise AccessPolicyUnreadable(tenant_id=tenant_id, detail=_SETTINGS_UNREADABLE) from exc


async def spaces_this_agent_answers(
    client: AsyncAnthropic,
    spaces: Mapping[str, SpaceSpec],
    agent_id: str,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession],
) -> list[str]:
    """The saved Spaces whose agent name reaches the agent `agent_id` now.

    Each name is looked up as written, as a turn does, past any cached answer. With no
    name to look up, nothing is asked."""
    cache = new_resolver_cache()
    named = [(space.name, space.agent) for space in spaces.values() if space.agent is not None]
    answers = {
        name: await find_agent_id_cached(
            client, cache, tenant_id=tenant_id, name=name, records=records
        )
        for name in dict.fromkeys(name for _space, name in named)
    }
    return [space for space, name in named if answers[name] == agent_id]


async def refuse_archive_of_a_spaces_agent(
    client: AsyncAnthropic,
    spaces: Mapping[str, SpaceSpec],
    agent_id: str,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession],
) -> None:
    """Raise `AgentNamedBySpace` while the agent answers for a saved Space.

    Call it right before the archive. A Space saved, or a namesake archived, at the same
    moment can slip past; a turn that then finds no agent is refused."""
    answered = await spaces_this_agent_answers(
        client, spaces, agent_id, tenant_id=tenant_id, records=records
    )
    if answered:
        raise AgentNamedBySpace(answered)
