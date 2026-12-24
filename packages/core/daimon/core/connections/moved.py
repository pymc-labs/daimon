"""What an agent's definition and rules said of a server before the move, and what the connection
makes of it.

`said` reads the saved entry (`connection_moves.entry`) into one setting for each tool, `Safety`
is what the agent's rules and the operator's tool safety said that day. `levels` makes of both
what each tool may do on the connection, once the server lists it (`review`).
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlsplit

from daimon.core.connections.model import free_key
from daimon.core.connector_relay import Connector, Permission
from daimon.core.stores import connection_moves, connector_tokens
from daimon.core.stores import connections as store
from daimon.core.stores.agent_tool_rules import AgentToolRule
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import Level
from daimon.core.tool_safety import (
    SERVER_SEPARATOR,
    WILDCARD_TOOL,
    ResolvedAgentToolRule,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
    operator_names_write,
    stricter_agent_tool_rule,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

Setting = Literal["off", "ask", "run"]
"""Turned off, always asks (`always_ask`), or runs as the other rules let it (`always_allow`)."""


@dataclass(frozen=True, slots=True)
class Said:
    """`tools` are those the definition named, `others` the rest."""

    tools: Mapping[str, Setting]
    others: Setting

    def of(self, tool: str) -> Setting:
        return self.tools.get(tool, self.others)


def _setting(config: Mapping[str, Any]) -> Setting:
    if config.get("enabled") is False:
        return "off"
    policy: Mapping[str, Any] = config.get("permission_policy") or {}
    return "run" if policy.get("type") == "always_allow" else "ask"


def said(entry: Mapping[str, Any] | None) -> Said:
    """Each tool's setting. As the provider does: a server with no toolset, or two, has every tool
    off, and a tool named twice follows the default. One that was in no definition had all on."""
    if entry is None:
        return Said({}, "run")
    toolsets: Sequence[Mapping[str, Any]] = entry["toolsets"]
    if len(toolsets) != 1:
        return Said({}, "off")
    configs: Sequence[Mapping[str, Any]] = toolsets[0].get("configs") or ()
    names = [config["name"] for config in configs]
    return Said(
        {c["name"]: _setting(c) for c in configs if names.count(c["name"]) == 1},
        _setting(toolsets[0].get("default_config") or {}),
    )


class Safety(BaseModel):
    """What decided about the server's tools beside the definition, on the day of the move.
    `asked`: `always_ask` asked a person, which it does on the providers Daimon runs itself; on
    Claude Daimon's own rules answered it. `hints`: the operator lets the server say which of its
    tools only read. `rules` are the agent's for every channel, by tool or `*`."""

    model_config = ConfigDict(frozen=True)

    asked: bool = False
    hints: bool = False
    policy: ToolSafetyPolicy = ToolSafetyPolicy()
    rules: dict[str, ResolvedAgentToolRule] = {}


def rules_for(
    rules: Sequence[AgentToolRule], server: str, url: str
) -> dict[str, ResolvedAgentToolRule]:
    """The agent's rules in every channel for its server `server`, by tool."""
    found: dict[str, ResolvedAgentToolRule] = {}
    for rule in rules:
        named, _, tool = rule.tool_key.partition(SERVER_SEPARATOR)
        if named == server and rule.channel_id is None and rule.rule and rule.server_url == url:
            found[tool] = ResolvedAgentToolRule(rule=rule.rule, scope=rule.scope)
    return found


def _level(row: MoveRow, tool: str, hints: ToolAnnotations | None) -> Level:
    """What the tool did for this agent, no looser: a card it showed in chat stays one."""
    safety, setting = Safety.model_validate(row.safety), said(row.entry).of(tool)
    rule = stricter_agent_tool_rule(safety.rules.get(tool), safety.rules.get(WILDCARD_TOOL))
    if setting == "off" or (rule is not None and rule.rule == "deny"):
        return "none"
    if (setting == "ask" and safety.asked) or (rule is not None and rule.rule == "ask"):
        return "ask"
    call = ToolCall(tool_use_id="move", server_name=row.name, tool_name=tool)
    chat, run = (
        decide_tool_call(
            safety.policy,
            call,
            attended=attended,
            agent_rule=rule,
            annotations=hints if safety.hints else None,
        ).outcome
        for attended in (True, False)
    )
    # A write the operator names for runs still asks in chat (`agent_safety.safety_of`).
    named = operator_names_write(safety.policy, server_name=row.name, tool_name=tool)
    return "full" if run == "allow" and (chat == "allow" or named) else "ask"


def level(rows: Sequence[MoveRow], tool: str, hints: ToolAnnotations | None) -> Level:
    """What a tool may do on a connection that several agents' servers became: nothing where
    every agent had it off, else the strictest of what the others had."""
    had = {_level(row, tool, hints) for row in rows}
    return "none" if had == {"none"} else "ask" if "ask" in had else "full"


def same_terms(one: MoveRow, other: MoveRow) -> bool:
    """Whether every tool does the same for both, whichever the server lists."""
    says, too = said(one.entry), said(other.entry)
    safety = Safety.model_validate(one.safety)
    policy = safety.policy
    listed = (*policy.effects, *policy.denied, *policy.unattended_writes)
    named = {key.partition(SERVER_SEPARATOR)[0] for key in listed}
    return (
        safety == Safety.model_validate(other.safety)
        and (one.name == other.name or not named & {one.name, other.name})
        and all(says.of(tool) == too.of(tool) for tool in ("", *says.tools, *too.tools))
    )


def handles(
    rows: Iterable[MoveRow], reached: Mapping[uuid.UUID, str], signed_in: Collection[uuid.UUID]
) -> dict[uuid.UUID, str]:
    """What one agent, whose moves are `rows`, calls the connections a person reaches (their keys)
    where that is not the key: the name its server had. Where some people had their own sign-in
    beside a shared key, that is the person's own once they are `signed_in`, else the shared one.
    Another connection with that key gets a number here, so the agent's word means one."""
    words: dict[uuid.UUID, str] = {}
    for row in rows:
        own, shared = row.own_connection_id, row.connection_id
        first = (own, shared) if own in signed_in else (shared, own)
        meant = next((each for each in first if each in reached), None)
        if row.undone_at is None and meant is not None:
            words[meant] = row.name
    used = set(words.values())
    for connection_id, key in reached.items():
        if connection_id not in words and key in used:
            words[connection_id] = free_key(key, used | set(reached.values()))
    return words


async def signed_in(
    session: AsyncSession, rows: Iterable[MoveRow], account_id: uuid.UUID | None
) -> set[uuid.UUID]:
    """The connections of people's own sign-ins among `rows` that the person signed in to."""
    found: set[uuid.UUID] = set()
    for own in {row.own_connection_id for row in rows} - {None}:
        assert own is not None, "None was taken out"
        if account_id is not None and await connector_tokens.has_token(
            session, agent_id=own, account_id=account_id
        ):
            found.add(own)
    return found


async def taken_keys(session: AsyncSession, tenant_id: uuid.UUID) -> set[str]:
    """The keys no new connection may get: those in use, and the names agents knew a server by,
    which a rule or a step may still use."""
    conns = await store.list_connections(session, tenant_id=tenant_id)
    rows = await connection_moves.list_moves(session, tenant_id=tenant_id)
    return {conn.key for conn in conns} | {free_key(row.name, ()) for row in rows}


def over_https(url: str) -> str:
    """The address over `https`, the only kind a connection has."""
    parts = urlsplit(url)
    if parts.scheme != "http":
        return url
    return parts._replace(scheme="https", netloc=parts.netloc.removesuffix(":80")).geturl()


async def still_served(
    session: AsyncSession,
    connectors: Mapping[str, Connector],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    since: datetime,
) -> dict[str, Connector]:
    """The servers Daimon's relay serves a turn that began at `since`: those of the definition,
    and those that left it while the turn ran, as they were. People's sign-ins went along."""
    found = dict(connectors)
    settings: dict[Setting, Permission] = {"off": "disabled", "ask": "ask", "run": "auto"}
    for row in await connection_moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id):
        if row.undone_at is not None or row.entry is None:
            continue
        if (server := found.get(row.name)) is None and row.moved_at > since:
            what = said(row.entry)
            tools: dict[str, Permission] = {t: settings[on] for t, on in what.tools.items()}
            server = Connector(row.name, row.url, settings[what.others], tools)
        if server is not None and server.url == row.url:
            ids = (row.own_connection_id, row.connection_id)
            found[row.name] = replace(server, moved_to=tuple(i for i in ids if i is not None))
    return found
