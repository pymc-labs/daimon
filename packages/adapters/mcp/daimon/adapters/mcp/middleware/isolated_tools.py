"""The tools an isolated agent may reach on Daimon's server, and nothing else.

An isolated agent gets none of Daimon's own tools but those that use connections
(`ISOLATED_AGENT_TOOLS`), and its own memory where Daimon runs its tools. Its credential
says so (`ISOLATED_CLAIM`). A credential without the claim is checked against the agent
itself, so one minted before the claim existed, or before the agent was marked, reaches no
more: a chat credential of any kind, on any provider, wherever its call comes from.
"""

from __future__ import annotations

import uuid
from typing import Final

import structlog
from anthropic import AnthropicError
from cachetools import LRUCache, TTLCache
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS, SKILL_LOADER_TOOLS
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.features.model_input import is_isolated
from daimon.core.host_memory import HOST_MEMORY_TOOLS
from daimon.core.ma_resolver import find_agent_by_derived_uuid_cached
from daimon.core.mcp_hold import held_catalogue
from daimon.core.tool_safety import DAIMON_SERVER_NAME, OPEN_TOOL_SAFETY, classify_tool

__all__ = [
    "DENIAL_REASON",
    "REFUSAL",
    "UNREAD",
    "IsolationCheck",
    "isolated_tools",
    "runs_unread",
]

log = structlog.get_logger(__name__)

#: Audit reason for a call an isolated agent made to any other tool.
DENIAL_REASON: Final = "isolated_tool_not_allowed"
REFUSAL: Final = (
    "This agent is isolated, so it has no Daimon tools but those for connections. Nothing "
    "was done. Tell the person that an admin can change that in the agent's settings."
)
#: For a call that changes something while nobody can tell whether the agent is isolated.
UNREAD: Final = (
    "Daimon can't read this agent's settings right now, so nothing was changed. Try again in "
    "a few minutes. If it stays like this, ask an admin."
)
#: These read though `classify_tool` can't say so of their names (`call_tool` runs another tool,
#: judged by its own name), and the last one hands out a credential though its name reads.
_ONLY_READ: Final = frozenset({"call_tool", "where_am_i", "now", "convert", "parse_link"})
_MINTS: Final = "get_cli_token"
#: How long an agent found not isolated is taken as such. Marking an agent ends its open
#: conversations, so this only bounds a turn that runs at that moment.
_ORDINARY_TTL_S: Final = 60


def isolated_tools(identity: AuthIdentity) -> frozenset[str]:
    """The tools of Daimon's an isolated agent's credential lists and calls. Of these a held
    turn keeps what any held turn may use, so it never asks where outsiders read."""
    memory = HOST_MEMORY_TOOLS if identity.daimon_builtins else ()
    own = ISOLATED_AGENT_TOOLS | {*memory}
    if identity.contained_grant is not None and identity.contained_grant.skills:
        # Its own skills, which another provider attaches to the session.
        own |= SKILL_LOADER_TOOLS
    return own if identity.hold is None else held_catalogue(own)


def runs_unread(tool: str) -> bool:
    """Whether a tool runs while nobody can tell if its agent is isolated: one an isolated agent
    has too, or one that only reads."""
    if tool in ISOLATED_AGENT_TOOLS or tool in HOST_MEMORY_TOOLS or tool in _ONLY_READ:
        return True
    effect = classify_tool(OPEN_TOOL_SAFETY, server_name=DAIMON_SERVER_NAME, tool_name=tool)
    return effect == "read" and tool != _MINTS


class IsolationCheck:
    """Whether the agent a chat credential names is isolated now, read from the agent. Where it
    can't be read: what the last read said, and None if there was none."""

    def __init__(self, runtime: McpRuntime) -> None:
        self._runtime = runtime
        self._ordinary = TTLCache[tuple[uuid.UUID, uuid.UUID], bool](10_000, _ORDINARY_TTL_S)
        self._last = LRUCache[tuple[uuid.UUID, uuid.UUID], bool](10_000)

    async def __call__(self, tenant_id: uuid.UUID, agent_id: uuid.UUID) -> bool | None:
        key = (tenant_id, agent_id)
        if key in self._ordinary:
            return False
        records = self._runtime.session_factory
        try:
            # One Daimon keeps itself is read without Anthropic, which a self-hosted reply
            # may not have.
            agent = await find_agent_by_derived_uuid(
                None, tenant_id=tenant_id, agent_id=agent_id, records=records
            ) or await find_agent_by_derived_uuid_cached(
                self._runtime.client,
                self._runtime.resolver_cache,
                tenant_id=tenant_id,
                agent_id=agent_id,
                records=records,
            )
        except (AnthropicError, AnthropicDisabled) as error:
            # Every agent's calls pass here, so a provider that is down must not stop them
            # all. An isolated agent's newer credentials carry the claim and need no read.
            log.warning(
                "isolated_tools.agent_read_failed",
                causes=backend_refusal_causes(error),
                exc_info=True,
            )
            return self._last.get(key)
        self._last[key] = agent is not None and is_isolated(agent)
        if self._last[key]:
            return True
        self._ordinary[key] = True
        return False
