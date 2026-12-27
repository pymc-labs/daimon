"""What tool safety asks before an agent uses a connection: its verdict on the inner call,
and what the approval card says.

A connection reaches an agent through Daimon's own tools, so the session's rules see only
`use_tool` or `make_change`. `inner_verdict` judges the tool behind them as a server in
the agent's definition would be judged, under the connection's key. `connection_card` is what
the carded tools show: names and sign-ins come from the database, and where they cannot be
read there is no card.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Final

import structlog
from anthropic import AsyncAnthropic
from daimon.core.admin_authority import resolve_authority
from daimon.core.config import Settings
from daimon.core.confirmation import CHANGE_VALUES_LIMIT, ConnectionCard, card_words, exact_json
from daimon.core.connections.access import Sessions
from daimon.core.connections.agent_use import (
    UNCHECKED,
    AgentTurn,
    AgentUse,
    agent_use,
    ask_in_person,
    for_yes,
    pick,
    turn_on_record,
)
from daimon.core.connections.calls import Verdict, not_here
from daimon.core.connections.decide import Rule
from daimon.core.connections.declared import own_card_server
from daimon.core.connections.here import readers
from daimon.core.connections.manage_card import TOO_LONG, manage_card
from daimon.core.connections.model import Actor, Offered, Reach, Refused
from daimon.core.connections.standing import routine_yes
from daimon.core.connections.words import USES
from daimon.core.stores import connection_moves
from daimon.core.stores.connections import ConnectionRow
from daimon.core.tool_safety import (
    CONNECTION_MANAGE_TOOLS,
    WILDCARD_TOOL,
    ResolvedAgentToolRule,
    ToolAnnotations,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    decide_tool_call,
    stricter_agent_tool_rule,
    unattended_write_listed,
)
from daimon.core.turn.approvals import (
    ConnectionCardFor,
    OwnCard,
    RuleLookup,
    agent_rule_lookup,
    channel_for_tool_rules,
    read_error_verdict,
    rule_for,
)
from pydantic import JsonValue

log = structlog.get_logger(__name__)

ALREADY: Final = "You can use it here already. Run what_can_i_use."
_TOOL_WIDTH: Final = 64
_NAME_WIDTH: Final = 80
_STRICTEST: Final = ("deny", "ask", "allow")


def inner_verdict(sessions: Sessions, policy: ToolSafetyPolicy, turn: AgentTurn) -> Verdict:
    """Tool safety for the tools behind `use_tool` and `make_change` in this turn: the
    operator's lists and the agent's and the channel's rules, read for each call."""

    async def verdict(reach: Reach, tool: Offered, arguments: Mapping[str, JsonValue]) -> Rule:
        call = ToolCall(
            tool_use_id="connection",
            server_name=reach.handle,
            tool_name=tool.name,
            input=dict(arguments),
        )
        said = (await safety_of(sessions, policy, turn, reach, call, reads=tool.reads)).outcome
        return "alone" if said == "allow" and runs_alone(policy, turn, reach, tool) else said

    return verdict


def runs_alone(policy: ToolSafetyPolicy, turn: AgentTurn, reach: Reach, tool: Offered) -> bool:
    """Whether a change that asks first may run in this turn because nobody is there to ask and
    the operator lets it (`unattended_writes`), by the agent's name for the connection or its
    key. A change to what is kept to Spaces is a person's, but in a workflow's live step."""
    conn = reach.connection
    return (
        not tool.reads
        and not turn.place.attended
        and (not conn.kept_to_spaces or turn.where == "step")
        and any(
            unattended_write_listed(policy, server_name=name, tool_name=tool.name)
            for name in (reach.handle, conn.key)
        )
    )


async def connection_rule(
    policy: ToolSafetyPolicy, call: ToolCall, lookup: RuleLookup
) -> tuple[ResolvedAgentToolRule | None, bool]:
    """The agent's rule for a connection's tool, the stricter of the tool's own and
    `<name>/*`, whatever the two switches say, and whether one could not be read."""
    rule, unread = await rule_for(policy, call, lookup, always=True)
    every, every_unread = await rule_for(
        policy, call.model_copy(update={"tool_name": WILDCARD_TOOL}), lookup, always=True
    )
    return stricter_agent_tool_rule(rule, every), unread or every_unread


async def safety_of(
    sessions: Sessions,
    policy: ToolSafetyPolicy,
    turn: AgentTurn,
    reach: Reach,
    call: ToolCall,
    *,
    reads: bool,
) -> ToolVerdict:
    """What `inner_verdict` finds for one call, with its reason. The agent's rule for the tool
    and for `<name>/*` counts whatever the two switches say: with them off, only an "ask" or a
    "deny" does, and the stricter of the rule and tool safety's own answer wins. Tool safety
    judges a change as a read, as the tool's level already says whether a change asks first: only
    a tool the operator says writes is tightened. The verdict's effect stays true.
    A rule or list for a name the connection had on some agent still holds
    (`connections.move`): each name is judged and the strictest answer counts."""
    unread = False
    try:
        names = await names_of(sessions, reach)
    except Exception:  # named boundary: as a rule that cannot be read, it refuses or asks
        log.warning("connection.names_read_failed", exc_info=True)
        names, unread = [reach.handle], True
    found = [
        await _judged(
            sessions,
            policy,
            turn,
            call.model_copy(update={"server_name": name}),
            reach.connection.url,
            reads,
        )
        for name in names
    ]
    verdict = min(found, key=lambda each: _STRICTEST.index(each.outcome))
    return read_error_verdict(verdict, attended=turn.place.attended) if unread else verdict


async def names_of(sessions: Sessions, reach: Reach) -> list[str]:
    """Every name a rule can have for the connection: the agent's, its key, and each it had on
    any agent before it was a connection."""
    conn = reach.connection
    async with sessions() as session:
        rows = await connection_moves.list_moves(
            session, tenant_id=conn.tenant_id, connection_id=conn.id
        )
    return list(dict.fromkeys((reach.handle, conn.key, *(row.name for row in rows))))


async def _judged(
    sessions: Sessions,
    policy: ToolSafetyPolicy,
    turn: AgentTurn,
    call: ToolCall,
    url: str,
    reads: bool,
) -> ToolVerdict:
    place, name = turn.place, call.server_name
    assert name is not None, "a connection's call names it"
    lookup = agent_rule_lookup(
        sessions,
        tenant_id=place.tenant_id,
        agent_id=turn.agent_id,
        server_urls={name: url},
        channel_id=channel_for_tool_rules(
            platform=place.platform, channel_id=place.room_id, private_dm_id=None
        ),
    )
    rule, unread = await connection_rule(policy, call, lookup)
    decided = decide_tool_call(
        policy,
        call,
        attended=place.attended,
        agent_rule=rule,
        annotations=ToolAnnotations(read_only_hint=True),
    )
    if not reads:
        decided = decided.model_copy(update={"effect": "write"})
    if unread:
        return read_error_verdict(decided, attended=place.attended)
    return _tightened(decided, rule, attended=place.attended)


def _tightened(
    decided: ToolVerdict, rule: ResolvedAgentToolRule | None, *, attended: bool
) -> ToolVerdict:
    """`decided`, or what an "ask" or "deny" rule makes of it; a stored "allow" never loosens."""
    if rule is None or decided.outcome == "deny":
        return decided
    if rule.rule == "deny":
        return ToolVerdict(outcome="deny", effect=decided.effect, reason="agent_rule_deny")
    if rule.rule == "ask" and decided.outcome == "allow":
        return ToolVerdict(
            outcome="ask" if attended else "deny", effect=decided.effect, reason="agent_rule_ask"
        )
    return decided


async def connection_card(
    sessions: Sessions,
    settings: Settings,
    turn: AgentTurn,
    agent: str,
    call: ToolCall,
    *,
    client: AsyncAnthropic | None,
    admin: bool,
) -> ConnectionCard | OwnCard | Refused:
    """What the card for one of `CONNECTION_CARD_TOOLS` says in this turn, or why no card may
    be shown. `agent` is the agent's name as Daimon recorded it, `admin` the asker's standing
    now. A connection that cannot be used here is refused in the words its name alone gets, so
    no card names it. A change the server declares a card for gets that card."""
    if call.tool_name in CONNECTION_MANAGE_TOOLS:
        if turn.person is None or not turn.asks:
            return Refused(ask_in_person(settings, turn))
        return await manage_card(
            sessions, settings.mcp_identity, client, Actor(turn.person, admin), call
        )
    if call.tool_name == "use_my_connections" and call.input.get("routine"):
        return await _routine_card(sessions, settings, turn, call)
    use = await agent_use(sessions, settings, turn, now=datetime.now(UTC))
    if isinstance(use, Refused):
        return use
    if call.tool_name == "use_my_connections":
        return await _yes_card(sessions, turn, use, agent, call)
    found = pick(use.usable, str(call.input.get("connection") or ""), missing=use.missing)
    if isinstance(found, Refused):
        return found
    tool, sent = str(call.input.get("tool")), exact_json(call.input.get("arguments") or {})
    if len(tool) > _TOOL_WIDTH or len(sent) > CHANGE_VALUES_LIMIT:
        return Refused(TOO_LONG)
    conn = found.connection
    if (text := not_here(settings.mcp_identity, conn, tool, turn.where)) is not None:
        return Refused(text)
    if (own := _own_card(settings, conn, tool, call)) is not None:
        return own
    verb = tool.replace("_", " ")
    words = card_words(verb[:1].upper() + verb[1:], limit=_TOOL_WIDTH)
    action = f"{words} on {card_words(conn.name, limit=_NAME_WIDTH)}"
    return ConnectionCard(
        title=f"{action}?",
        note=USES[conn.sign_in],
        denied=f"{action} not completed",
        values=True,
    )


def _own_card(settings: Settings, conn: ConnectionRow, tool: str, call: ToolCall) -> OwnCard | None:
    """The call behind `make_change` when the connection's server describes the tool as one that
    asks in its own words: exactly that tool and those values are what the person allows."""
    server = own_card_server(settings.mcp_identity, conn, tool)
    if server is None:
        return None
    return OwnCard(
        call.model_copy(
            update={
                "server_name": server,
                "tool_name": tool,
                "input": call.input.get("arguments") or {},
            }
        )
    )


async def _yes_card(
    sessions: Sessions, turn: AgentTurn, use: AgentUse, agent: str, call: ToolCall
) -> ConnectionCard | Refused:
    """The card that asks to let the agent use one connection here: in all the person's private
    chats with it until they stop it, or in this one conversation for a day."""
    found = await for_yes(sessions, turn, use, str(call.input.get("connection") or ""))
    if isinstance(found, Refused):
        return found
    if found in use.usable:
        return Refused(ALREADY)
    name = card_words(agent, limit=_NAME_WIDTH)
    conn = card_words(found.connection.name, limit=_NAME_WIDTH)
    who = await readers(sessions, turn.place, use.room)
    stands = use.room.kind == "private"
    until = "until you stop it" if stands else "until tomorrow"
    return ConnectionCard(
        title=f"Let {name} use your {conn} {'in your private chats' if stands else 'here'}?",
        note=" ".join(filter(None, [who, f"Your yes lasts {until}."])),
        denied=f"{name} cannot use your {conn} here",
    )


async def _routine_card(
    sessions: Sessions, settings: Settings, turn: AgentTurn, call: ToolCall
) -> ConnectionCard | Refused:
    """The card that asks to let one routine use one connection of the person's."""
    found = await routine_yes(
        sessions,
        settings,
        turn,
        connection=str(call.input.get("connection") or ""),
        routine=str(call.input.get("routine")),
        now=datetime.now(UTC),
    )
    if isinstance(found, Refused):
        return found
    routine = card_words(found.name, limit=_NAME_WIDTH)
    conn = card_words(found.reach.connection.name, limit=_NAME_WIDTH)
    return ConnectionCard(
        title=f"Let {routine} use your {conn}?",
        note=f"Its answers go to {found.where}.",
        denied=f"{routine} cannot use your {conn}",
    )


def connection_card_lookup(
    sessions: Sessions,
    settings: Settings | None,
    *,
    origin_id: uuid.UUID | None,
    tenant_id: uuid.UUID,
    platform: str,
    held: str | None,
    client: AsyncAnthropic | None,
    admin: bool,
) -> ConnectionCardFor:
    """`connection_card` for the turn a decider serves, from the turn's own record.

    `admin` is what admitting the turn found. A web chat is admitted as the web app, where
    nobody has the workspace's own admin role, so there it is read as the tool reads it."""

    async def lookup(call: ToolCall) -> ConnectionCard | OwnCard | str:
        if settings is None or origin_id is None:
            return UNCHECKED
        now = datetime.now(UTC)
        async with sessions() as session:
            found = await turn_on_record(
                session,
                origin_id=origin_id,
                tenant_id=tenant_id,
                platform=platform,
                held=held,
                now=now,
            )
        if found is None:
            return UNCHECKED
        origin, turn = found
        stands = admin
        if (
            platform == "web"
            and held is None
            and turn.person is not None
            and call.tool_name in CONNECTION_MANAGE_TOOLS
        ):
            authority = await resolve_authority(
                sessions,
                settings,
                tenant_id=tenant_id,
                platform_user_id=turn.person.platform_user_id,
            )
            stands = authority.daimon_admin
        card = await connection_card(
            sessions, settings, turn, origin.responder_name, call, client=client, admin=stands
        )
        return card.text if isinstance(card, Refused) else card

    return lookup


__all__ = [
    "ALREADY",
    "TOO_LONG",
    "connection_card",
    "connection_card_lookup",
    "connection_rule",
    "inner_verdict",
    "names_of",
    "runs_alone",
    "safety_of",
]
