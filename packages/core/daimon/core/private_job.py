"""What a private job may use: the one list its session, its connections and its proof share.

A private job is a routine of one person that reads what they can read and, from its first
step, can send to nobody but them. Everything here is an allow-list: a tool that is not on it
cannot send, write or search the web, because the session never has it and each call to it is
refused (`turn.unattended_capabilities`). Its reads as its owner need the proof that its
session took this list (`routine_approval.private_run`).
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Final

from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import declared_door_choice, routine_read_receivers
from daimon.core.stores.routines import get_routine
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.unattended_capabilities import ServerTool, StepTools
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.connections.agent_use import AgentUse
    from daimon.core.connections.model import Reach

#: Daimon's own tools it keeps. None sends, writes, or runs another tool by name, and
#: `use_tool` reaches only `attached_reads`.
PRIVATE_DAIMON_TOOLS: Final = frozenset(
    {
        "where_am_i", "now", "convert", "parse_link", "list_channels", "list_threads",
        "read_channel", "read_thread", "read_window", "get_message", "search_messages",
        "get_session", "list_sessions", "list_session_events", "memory_view",
        "search_daimon_docs", "read_daimon_docs", "list_loadable_skills", "load_skill",
        "what_can_i_use", "use_tool", "get_long_job",
    }
)  # fmt: skip
#: The built-ins it keeps where its agent has the sandbox opt-in: they read its own files.
_BUILTINS: Final = frozenset({"read", "glob", "grep"})

ONLY_TO_OWNER: Final = (
    "This is a private job: it reports only to its owner. To send to other people, its owner "
    "can say 'make it a shared job'; it then stops reading their mail and closed rooms."
)


async def is_private(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, routine_id: uuid.UUID
) -> bool:
    """Whether the routine is a private job now. It limits a run and grants it nothing."""
    async with sessions() as session:
        routine = await get_routine(session, routine_id, tenant_id=tenant_id)
    return routine is not None and routine.private


def private_tools(*, builtins: bool) -> StepTools:
    """All a private job's session may use. Its agent's own tool list still applies: a tool the
    agent does not offer is not added."""
    return StepTools(
        builtins=_BUILTINS if builtins else frozenset(),
        tool_allowlist=frozenset(ServerTool(DAIMON_SERVER_NAME, t) for t in PRIVATE_DAIMON_TOOLS),
        refusal=ONLY_TO_OWNER,
    )


def attached_reads(settings: Settings | None) -> Mapping[str, frozenset[str]]:
    """The reads each attached data server declares, by its registered name: all that a private
    job may use of any connection."""
    if settings is None:
        return {}
    receivers = routine_read_receivers(settings, eligible_door_registrations(settings))
    return {
        registration.name: frozenset(declared_door_choice(registration, door).reads)
        for registration, door in receivers
    }


def private_use(use: AgentUse, attached: Mapping[str, frozenset[str]]) -> AgentUse:
    """What a private job is told of and may reach of `use`: the `attached_reads` servers with a
    read, by registered name. A handle can be an older name, or a person's own."""

    def allowed(reach: Reach) -> bool:
        return bool(attached.get(reach.connection.signed_server or "")) and not reach.needs_yes

    return replace(
        use,
        usable=tuple(r for r in use.usable if allowed(r)),
        waiting=(),  # nobody is present to answer a first-use question
        by_name=tuple(r for r in use.by_name if allowed(r)),
        elsewhere=(),
    )


def tools_digest(settings: Settings | None) -> str:
    """What containment rests on, as one value: Daimon's names, the built-ins and the attached
    servers' names. A read a server adds or drops does not change it; each is checked against
    the declaration when it is called."""
    held = [sorted(PRIVATE_DAIMON_TOOLS), sorted(_BUILTINS), sorted(attached_reads(settings))]
    return hashlib.sha256(json.dumps(held).encode()).hexdigest()


__all__ = [
    "ONLY_TO_OWNER",
    "PRIVATE_DAIMON_TOOLS",
    "attached_reads",
    "is_private",
    "private_tools",
    "private_use",
    "tools_digest",
]
