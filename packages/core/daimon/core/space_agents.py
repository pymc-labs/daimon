"""An agent that answers a saved Space's name is not archived.

A Space whose name reaches no agent gives its people no answer, and an archive can't be
undone. An archive a person asks for, the defaults sweep and the duplicate clean-up ask here,
through the lookup a turn uses, as their last wait. A person is refused; the two clean-ups keep
the agent and say why. The archives that do not ask yet are owed rows of
`packages/core/tests/who_asks_inventory.tsv`.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence

from anthropic import AsyncAnthropic
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_resolver import find_agent_id_cached, new_resolver_cache
from daimon.core.spaces import SpaceSpec
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    compiled_spaces,
    load_access_policy,
)
from mux.errors import ProviderError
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
        return f"It answers for the {self.space_list}"

    @property
    def space_list(self) -> str:
        quoted = [f"'{space}'" for space in self.spaces]
        if len(quoted) == 1:
            return f"Space {quoted[0]}"
        return f"Spaces {', '.join(quoted[:-1])} and {quoted[-1]}"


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


async def why_cleanup_keeps_agent(
    client: AsyncAnthropic,
    agent_id: str,
    *,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession],
    kept: str,
    then: str,
) -> str | None:
    """What an operator reads when Daimon's own clean-up must keep the agent; None when it may
    go. `kept` names the agent, `then` says how to run the clean-up again.

    It asks what a person's archive asks, also on a dry run. Call it right before the archive."""
    try:
        spaces = await load_saved_spaces(records, tenant_id=tenant_id)
        await refuse_archive_of_a_spaces_agent(
            client, spaces, agent_id, tenant_id=tenant_id, records=records
        )
    except AgentNamedBySpace as why:
        uses = "uses" if len(why.spaces) == 1 else "use"
        reason = f"the {why.space_list} {uses} it. {why.step}"
    except AccessPolicyUnreadable:
        reason = "the access settings could not be read, so a Space may use it. Fix them"
    except ProviderError:
        # Only a record stored here raises this: Anthropic's own errors stop the clean-up.
        reason = "an agent stored here could not be read, so a Space may use this one. Fix it"
    else:
        return None
    return f"Kept {kept}: {reason}, then {then}."


def run_defaults_again(tenant_id: uuid.UUID) -> str:
    """How the defaults run again: the command reaches only the local workspace."""
    if tenant_id == derive_tenant_uuid(platform="cli", workspace_id="local"):
        return "run `daimon defaults apply` again"
    return "restart Daimon"
