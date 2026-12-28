"""Tool rules as they are shown: one about a tool that its server lists for some people only
(`lists_per_person`) does not name it to anyone else, and can still be changed or removed."""

from __future__ import annotations

import uuid

from daimon.core.connections.calls import UNNAMED, ToolNames, tool_names
from daimon.core.errors import DaimonError
from daimon.core.stores import connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.agent_tool_rules import AgentToolRule, list_rules
from sqlalchemy.ext.asyncio import AsyncSession


class NoSuchRule(DaimonError):
    """A key that `as_shown` gave out names no rule here; the message is for a person."""

    def __init__(self) -> None:
        super().__init__("That rule is not here. Open the rules again and pick one from the list.")


async def rule_names(session: AsyncSession, *, tenant_id: uuid.UUID) -> ToolNames:
    """`tool_names` for the workspace's rules where nobody is asked which tools are theirs."""
    conns = await store.list_connections(session, tenant_id=tenant_id)
    moves = await connection_moves.list_moves(session, tenant_id=tenant_id)
    return await tool_names(conns, moves=moves)


def as_shown(rule: AgentToolRule, names: ToolNames) -> AgentToolRule:
    """The rule under its own key, or under one that says no tool and that `key_of` reads."""
    shown = names.ruled(rule.tool_key, rule.server_url)
    if shown == rule.tool_key:
        return rule
    return rule.model_copy(update={"tool_key": f"{shown} {rule.id}"})


async def key_of(
    session: AsyncSession,
    shown: str,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    channel_id: str | None,
) -> str:
    """The key of the rule that `as_shown` gave out as `shown`; any other key as it is. Raises
    `NoSuchRule` where it gave out none, as no tool has such a name."""
    server, _, tool = shown.partition("/")
    if not tool.startswith(UNNAMED):
        return shown
    rules = await list_rules(session, tenant_id=tenant_id, agent_id=agent_id, channel_id=channel_id)
    for r in rules:
        if r.channel_id == channel_id and shown == f"{server}/{UNNAMED} {r.id}":
            return r.tool_key
    raise NoSuchRule


__all__ = ["NoSuchRule", "as_shown", "key_of", "rule_names"]
