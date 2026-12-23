"""Chat tools to manage connections: add one, share it, review its tools and skills, give it to
an agent.

Each tool works out who asks (fresh on every call), calls the core in
`daimon.core.connections` and words the outcome. The rules (who may share, what waits for an
admin) are the core's; the one thing decided here is whether the asker may change an agent.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Annotated

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._admin import current_admin
from daimon.adapters.mcp.tools._card import require_card_in, require_older_than_card
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking, live_asker
from daimon.adapters.mcp.tools._owner import may_own
from daimon.adapters.mcp.tools.agents import require_agent_setup_change
from daimon.adapters.mcp.tools.setup_target import (
    get_chat_origin,
    origin_channel_id,
    require_unsealed_agent,
    resolve_setup_agent,
)
from daimon.core.agent_github import agent_name_of
from daimon.core.connections import agents, calls, inbox, requests, views, words
from daimon.core.connections.agent_use import (
    PRIVATE_ONLY,
    UNKNOWN,
    YOUR_OWN,
    agent_use,
    shown_in,
)
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.manage_card import CHOOSE, NO_SPACE, NOTHING_NAMED
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Audience,
    Changes,
    Done,
    Outcome,
    Person,
    Refused,
    SignIn,
    SkillsMode,
    Waiting,
    manages,
    shown_address,
    shown_host,
)
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connections as store
from daimon.core.stores import workspace_members as members
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.identity import (
    find_platform_principal,
    get_or_create_platform_principal,
    platform_external_ids,
)
from daimon.core.stores.spaces import space_ids
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_NOT_SET_UP = "Connections are not set up on this Daimon yet. Ask whoever runs Daimon."
_NOT_HERE = "Connections can only be managed from Discord by a person."
_UNKNOWN = "Daimon does not know that person. Check their Discord user id."
_NOT_A_MEMBER = (
    "That person is not a member of this server, so it cannot be shared with them. "
    "Check their Discord user id, or ask them to join the server first."
)
_CODING_TOOL = "Add this address to a coding tool to use these connections there."
_CALLS_SHOWN = 30


#: What each sign-in kind means, for the model.
SIGN_IN_HELP = (
    ", ".join(f"{key} ({words.SIGN_IN[key]})" for key in ("none", "key", "person"))
    + f", or, for an admin, signed ({words.SIGN_IN['signed']})."
)


Handle = Annotated[
    str,
    Field(description="The connection's handle from list_connections, or its name."),
]
People = Annotated[
    tuple[str, ...], Field(description="Discord user ids, digits only. Not mentions.")
]
Everyone = Annotated[bool, Field(description="Everyone, not one person or one Space.")]
SpaceName = Annotated[str | None, Field(description="The name of a Space.")]
ExpectedAgent = Annotated[
    str | None,
    Field(description="The agent's id from list_agents, so a namesake is never changed."),
]
OriginContext = Annotated[
    str | None, Field(description="This turn's origin_context_id, so its channel counts.")
]


class ConnectionLine(BaseModel):
    name: str
    handle: str
    server: str
    status: str
    sign_in: str
    changes: str
    added_by_you: bool


class RequestLine(BaseModel):
    id: str
    connection: str
    kind: str
    detail: str
    asked_by: str | None


class CodingTool(BaseModel):
    address: str
    say: str = _CODING_TOOL


class ConnectionList(BaseModel):
    connections: list[ConnectionLine]
    open_requests: list[RequestLine] = []
    signed_servers: list[str] = []
    coding_tool: CodingTool | None = None
    note: str | None = None


class ShareLine(BaseModel):
    who: str
    state: str


class ToolLine(BaseModel):
    name: str
    description: str
    suggested: str | None
    kind: str | None
    state: str


class SkillLine(BaseModel):
    name: str
    state: str


class ConnectionDetail(BaseModel):
    name: str
    handle: str
    server: str
    address: str | None
    status: str
    sign_in: str
    changes: str
    skills_mode: str
    signed_in: bool
    note: str | None
    changes_asked_for: str | None
    shares: list[ShareLine]
    tools: list[ToolLine]
    skills: list[SkillLine]
    knowledge: list[str]
    agents: list[str]


class CallLine(BaseModel):
    at: str
    who: str | None
    agent: str | None
    connection: str
    tool: str
    ran: bool
    why: str | None


class AgentShareList(BaseModel):
    cannot_be_shared: str | None
    shares: list[ShareLine]


@dataclass(frozen=True, slots=True)
class _Target:
    """One audience of a share: its words, and what the core takes."""

    label: str
    audience: Audience
    person_id: uuid.UUID | None = None
    space_id: uuid.UUID | None = None

    def held_in(self, shares: Sequence[store.ShareRow]) -> store.ShareRow | None:
        """The share among `shares` that is for this audience."""
        wanted = (self.audience, self.person_id, self.space_id)
        return next((s for s in shares if (s.audience, s.person_id, s.space_id) == wanted), None)


def _discord(user_id: str | None) -> str | None:
    return None if user_id is None else f"<@{user_id}>"


async def _asker(
    runtime: McpRuntime, auth: AuthIdentity, *, private: bool = False, card: str | None = None
) -> tuple[CallDeps, Actor, Asking | None]:
    """The connection deps, who asks, with their admin standing read now, and the agent's turn.
    An agent asks only for the person who asks it now: never in a routine, a watch or a helper's
    turn, nor in another person's. `private` is for what no room may hear, and `card` names a
    tool that runs only on that person's press."""
    deps = runtime.connections
    if deps is None:
        raise ToolError(_NOT_SET_UP)
    if auth.platform != "discord" or auth.platform_user_id is None or not may_own(auth):
        raise ToolError(_NOT_HERE)
    if (asking := await live_asker(runtime, auth)) is not None:
        if asking.turn.person is None or asking.turn.person.account_id != auth.account_id:
            raise ToolError(YOUR_OWN)
        if private and asking.turn.place.hide_personal:
            raise ToolError(PRIVATE_ONLY)
    if card is not None:
        await require_card_in(runtime, auth, asking and asking.origin, tool_name=card)
    async with runtime.session_factory() as session:
        admin = await current_admin(session, auth)
    person = Person(
        auth.tenant_id, auth.account_id, auth.platform, auth.platform_user_id, auth.external_id
    )
    return deps, Actor(person, admin), asking


async def _shown(
    deps: CallDeps, actor: Actor, asking: Asking | None
) -> tuple[frozenset[uuid.UUID] | None, str | None]:
    """Which connections a list or a screen may name where the asker is, and the line that says
    where the rest are (`shown_in`)."""
    if asking is None:
        return None, None
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    return await shown_in(sessions, actor.person, asking.turn.place, now=now)


async def _entry(
    deps: CallDeps, actor: Actor, name: str, *, only: frozenset[uuid.UUID] | None = None
) -> views.Entry:
    """The connection the asker names (`views.named`)."""
    found = await views.named(
        deps.upstream.sessions, actor, name, now=deps.upstream.clock(), only=only
    )
    if isinstance(found, Refused):
        raise ToolError(found.text)
    return found


async def _carded(
    runtime: McpRuntime,
    auth: AuthIdentity,
    asked: tuple[CallDeps, Actor, Asking | None],
    connection: str,
    *,
    card: str,
    tools: Sequence[str] = (),
    skills: Sequence[str] = (),
    first_share: bool = False,
) -> ConnectionRow:
    """The connection `card`'s press was about, by the name it gave. One made since under that
    name is another. So is a tool worded or a skill changed since: one of `tools` or `skills`,
    or any tool where a `first_share` approves all that wait."""
    deps, actor, asking = asked
    conn = (await _entry(deps, actor, connection)).connection
    async with runtime.session_factory() as session:
        rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        held = await store.list_skills(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    every = first_share and not conn.reviewed
    noted = [t.noted_at for t in rows if t.name in tools or (every and t.state == "waiting")]
    noted += [s.noted_at for s in held if s.name in skills or s.uri in skills]
    await require_older_than_card(
        runtime,
        auth,
        asking and asking.origin,
        tool_name=card,
        made=max([conn.created_at, *noted]),
    )
    return conn


def _say(outcome: Outcome) -> str:
    """The outcome in words; a refusal raises."""
    match outcome:
        case Done() | Waiting():
            return outcome.text
        case Refused():
            raise ToolError(outcome.text)


def _said(lines: list[tuple[str, Outcome]]) -> str:
    """Several outcomes, each worded; a refusal raises only when nothing else happened."""
    if len(lines) == 1:
        return _say(lines[0][1])
    texts: list[str] = []
    for label, outcome in lines:
        try:
            texts.append(f"{label}: {_say(outcome)}")
        except ToolError as err:
            texts.append(f"{label}: {err}")
    if all(isinstance(outcome, Refused) for _, outcome in lines):
        raise ToolError("\n".join(texts))
    return "\n".join(texts)


async def _targets(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    people: Sequence[str],
    everyone: bool,
    space: str | None,
    share: bool = False,
) -> list[_Target]:
    """Who a share is for: each person by Discord user id, everyone, a Space by name. Sharing
    reaches a member of the workspace who has not used Daimon yet: their principal is made."""
    found: list[_Target] = []
    async with runtime.session_factory() as session:
        for user_id in dict.fromkeys(people):
            if re.fullmatch(r"[0-9]{1,20}", user_id) is None:
                raise ToolError("Name a person by their Discord user id, digits only.")
            principal = await find_platform_principal(
                session, tenant_id=auth.tenant_id, platform="discord", external_id=user_id
            )
            if principal is None:
                listed = await members.list_member_tenant_ids(
                    session, platform_user_id=user_id, tenant_ids=[auth.tenant_id]
                )
                if not share or auth.tenant_id not in listed:
                    raise ToolError(_NOT_A_MEMBER if share else _UNKNOWN)
                principal = await get_or_create_platform_principal(
                    session, tenant_id=auth.tenant_id, platform="discord", external_id=user_id
                )
                await session.commit()
            found.append(_Target(f"<@{user_id}>", "person", person_id=principal.account_id))
        if everyone:
            found.append(_Target("Everyone", "everyone"))
        if space is not None:
            named = (await space_ids(session, tenant_id=auth.tenant_id)).named
            if space not in named:
                raise ToolError(NO_SPACE)
            found.append(_Target(space, "space", space_id=named[space]))
    if not found:
        raise ToolError(CHOOSE)
    return found


async def _share_lines(
    runtime: McpRuntime, tenant_id: uuid.UUID, shares: Sequence[store.ShareRow]
) -> list[ShareLine]:
    async with runtime.session_factory() as session:
        users = await platform_external_ids(
            session,
            tenant_id=tenant_id,
            platform="discord",
            account_ids={s.person_id for s in shares if s.person_id is not None},
        )
        named = (await space_ids(session, tenant_id=tenant_id)).named
    spaces = {space_id: label for label, space_id in named.items()}

    def who(share: store.ShareRow) -> str:
        match share.audience:
            case "everyone":
                return "Everyone"
            case "space":
                return (share.space_id and spaces.get(share.space_id)) or "A Space"
            case "person":
                return _discord(share.person_id and users.get(share.person_id)) or "One person"

    return [ShareLine(who=who(s), state=s.state) for s in shares]


async def _agent(
    runtime: McpRuntime,
    auth: AuthIdentity,
    name: str,
    expected_ma_agent_id: str | None,
    origin_context_id: str | None,
) -> BetaManagedAgentsAgent:
    """The agent as every agent-setup tool finds it, from the turn's own channel."""
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    return await resolve_setup_agent(
        runtime,
        auth,
        name=name,
        expected_ma_agent_id=expected_ma_agent_id,
        location_channel_id=origin_channel_id(origin),
    )


async def _agent_to_edit(
    runtime: McpRuntime,
    auth: AuthIdentity,
    name: str,
    expected_ma_agent_id: str | None,
    origin_context_id: str | None,
) -> BetaManagedAgentsAgent:
    """The agent, when the asker may change its settings: what `update_agent` requires."""
    agent = await _agent(runtime, auth, name, expected_ma_agent_id, origin_context_id)
    await require_agent_setup_change(runtime, auth, agent, agent_name=name, connection_editor=False)
    return agent


async def list_connections_impl(runtime: McpRuntime, auth: AuthIdentity) -> ConnectionList:
    deps, actor, asking = await _asker(runtime, auth)
    only, note = await _shown(deps, actor, asking)
    entries = await views.listing(
        deps.upstream.sessions, actor, now=deps.upstream.clock(), only=only
    )
    lines = [
        ConnectionLine(
            name=e.connection.name,
            handle=e.connection.key,
            server=shown_host(e.connection),
            status=words.STATUS[e.status],
            sign_in=words.SIGN_IN[e.connection.sign_in],
            changes=words.CHANGES[e.connection.changes],
            added_by_you=e.mine,
        )
        for e in entries
    ]
    coding_tool = None if deps.hub_address is None else CodingTool(address=deps.hub_address)
    if not actor.admin or only is not None:
        return ConnectionList(connections=lines, coding_tool=coding_tool, note=note)
    tenant_id = actor.person.tenant_id
    asked = await inbox.open_requests(deps.upstream.sessions, tenant_id)
    async with runtime.session_factory() as session:
        users = await platform_external_ids(
            session,
            tenant_id=tenant_id,
            platform="discord",
            account_ids={a.share.person_id for a in asked if a.share and a.share.person_id},
        )
    return ConnectionList(
        connections=lines,
        signed_servers=list(views.signed_servers(deps, actor)),
        coding_tool=coding_tool,
        open_requests=[
            RequestLine(
                id=str(a.request.id),
                connection=a.name,
                kind=a.request.kind,
                detail=inbox.detail(
                    a,
                    who=_discord(users.get(a.share.person_id))
                    if a.share and a.share.person_id
                    else None,
                ),
                asked_by=_discord(
                    a.request.requester_platform_user_id
                    if a.request.requester_platform == "discord"
                    else None
                ),
            )
            for a in asked
        ],
    )


async def show_connection_impl(
    runtime: McpRuntime, auth: AuthIdentity, connection: str
) -> ConnectionDetail:
    deps, actor, asking = await _asker(runtime, auth)
    only, _ = await _shown(deps, actor, asking)
    conn = (await _entry(deps, actor, connection, only=only)).connection
    unasked = None
    if asking is not None:
        # An agent has a server asked only where `use_tool` could reach it.
        use = await agent_use(
            deps.upstream.sessions, deps.settings, asking.turn, now=deps.upstream.clock()
        )
        reach = use if isinstance(use, Refused) else use.of(conn.id)
        unasked = reach.text if isinstance(reach, Refused) else None
    in_room = only is not None
    detail = await views.detail(deps, actor, conn.id, in_room=in_room, unasked=unasked)
    if detail is None:
        raise ToolError(UNKNOWN)
    entry = detail.entry
    return ConnectionDetail(
        name=conn.name,
        handle=conn.key,
        server=shown_host(conn),
        address=None if in_room else shown_address(actor, conn),
        status=words.STATUS[entry.status],
        sign_in=words.SIGN_IN[conn.sign_in],
        changes=words.CHANGES[conn.changes],
        skills_mode=words.SKILLS[conn.skills],
        signed_in=detail.signed_in,
        note=detail.note,
        changes_asked_for=(
            None if detail.requested_changes is None else words.CHANGES[detail.requested_changes]
        ),
        shares=await _share_lines(runtime, conn.tenant_id, entry.shares),
        tools=[
            ToolLine(
                name=t.name,
                description=str(t.snapshot.get("description") or ""),
                suggested=t.suggested,
                kind=t.kind,
                state=t.state,
            )
            for t in detail.tools
        ],
        skills=[SkillLine(name=s.name, state=s.state) for s in detail.skills],
        knowledge=[name for name, _ in detail.knowledge],
        agents=list(detail.agents),
    )


async def list_connection_calls_impl(
    runtime: McpRuntime, auth: AuthIdentity, connection: str | None, person: str | None
) -> list[CallLine]:
    deps, actor, _ = await _asker(runtime, auth, private=True)
    if not actor.admin:
        raise ToolError(ADMIN_ONLY)
    conn = None if connection is None else (await _entry(deps, actor, connection)).connection
    account_id: uuid.UUID | None = None
    if person is not None:
        (target,) = await _targets(runtime, auth, people=(person,), everyone=False, space=None)
        account_id = target.person_id
    recent = await calls.recent(
        deps.upstream.sessions,
        actor.person.tenant_id,
        connection=conn,
        account_id=account_id,
        limit=_CALLS_SHOWN,
    )
    tenant_id = actor.person.tenant_id
    agent_names = {
        derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=a.id): agent_name_of(a)
        for a in await list_agents_by_tenant(
            runtime.client, tenant_id=tenant_id, records=runtime.session_factory
        )
    }
    return [
        CallLine(
            at=c.at.isoformat(timespec="minutes"),
            who=_discord(c.platform_user_id),
            agent=calls.agent_label(c.agent_id, agent_names),
            connection=c.connection_key,
            tool=c.tool,
            ran=c.ran,
            why=c.why,
        )
        for c in recent
    ]


async def list_agent_shares_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> AgentShareList:
    deps, actor, _ = await _asker(runtime, auth, private=True)
    target = await _agent_to_edit(runtime, auth, agent, expected_ma_agent_id, origin_context_id)
    found = await views.agent_shares(deps.upstream.sessions, actor.person.tenant_id, target)
    return AgentShareList(
        cannot_be_shared=found.refusal,
        shares=await _share_lines(runtime, actor.person.tenant_id, found.shares),
    )


async def add_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    name: str,
    url: str | None,
    sign_in: SignIn,
    signed_server: str | None,
) -> tuple[str, ConnectionRow | None, TurnOriginRow | None]:
    """Add a connection: what to tell the asker, the connection when one was made, and the turn
    it was added in."""
    deps, actor, asking = await _asker(runtime, auth, card="add_connection")
    outcome = await requests.add(
        deps.changes, actor, name=name, url=url, sign_in=sign_in, signed_server=signed_server
    )
    text = _say(outcome)
    if isinstance(outcome, Done) and outcome.connection is not None:
        text = f"{text} Its handle is {outcome.connection.key}."
        return text, outcome.connection, asking and asking.origin
    return text, None, None


async def change_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    changes: Changes | None,
    skills: SkillsMode | None,
    paused: bool | None,
) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="change_connection")
    if changes is None and skills is None and paused is None:
        raise ToolError(NOTHING_NAMED)
    conn = await _carded(runtime, auth, asked, connection, card="change_connection")
    done: list[tuple[str, Outcome]] = []
    if changes is not None:
        done.append(("Changes", await requests.set_changes(deps.changes, actor, conn.id, changes)))
    if skills is not None:
        done.append(
            ("Skills", await requests.set_skills_mode(deps.changes, actor, conn.id, skills))
        )
    if paused is not None:
        act = requests.pause if paused else requests.resume
        done.append(("Paused" if paused else "Resumed", await act(deps.changes, actor, conn.id)))
    return _said(done)


async def remove_connection_impl(runtime: McpRuntime, auth: AuthIdentity, connection: str) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="remove_connection")
    conn = await _carded(runtime, auth, asked, connection, card="remove_connection")
    return _say(await requests.remove(deps.changes, actor, conn.id))


async def share_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    people: Sequence[str],
    everyone: bool,
    space: str | None,
) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="share_connection")
    conn = await _carded(
        runtime, auth, asked, connection, card="share_connection", first_share=True
    )
    targets = await _targets(
        runtime, auth, people=people, everyone=everyone, space=space, share=True
    )
    return _said(
        [
            (
                t.label,
                await requests.share(
                    deps.changes,
                    actor,
                    conn.id,
                    audience=t.audience,
                    person_id=t.person_id,
                    space_id=t.space_id,
                ),
            )
            for t in targets
        ]
    )


async def unshare_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    people: Sequence[str],
    everyone: bool,
    space: str | None,
) -> str:
    deps, actor, _ = await _asker(runtime, auth)
    entry = await _entry(deps, actor, connection)
    targets = await _targets(runtime, auth, people=people, everyone=everyone, space=space)
    done: list[tuple[str, Outcome]] = []
    for t in targets:
        share = t.held_in(entry.shares)
        if share is not None:
            outcome = await requests.unshare(deps.changes, actor, share.id)
        elif not manages(actor, entry.connection):
            outcome = Refused(NOT_YOURS)
        else:
            outcome = Done("It was not shared.")
        done.append((t.label, outcome))
    return _said(done)


async def review_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    reads: Sequence[str] = (),
    changes: Sequence[str] = (),
    off: Sequence[str] = (),
    skills: Sequence[str] = (),
) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="review_connection")
    conn = await _carded(
        runtime,
        auth,
        asked,
        connection,
        card="review_connection",
        tools=(*reads, *changes, *off),
        skills=skills,
    )
    return _say(
        await requests.review(
            deps.changes, actor, conn.id, reads=reads, changes=changes, off=off, skills=skills
        )
    )


async def _require_giver(
    runtime: McpRuntime,
    auth: AuthIdentity,
    actor: Actor,
    target: BetaManagedAgentsAgent,
    agent_name: str,
) -> None:
    """Who may give an agent connections: who may change it, and an admin for the built-in one."""
    if agents.built_in_by_admin(actor, target):
        await require_unsealed_agent(runtime, auth, target)
        return
    await require_agent_setup_change(
        runtime, auth, target, agent_name=agent_name, connection_editor=True
    )


async def give_connection_to_agent_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    agent: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="give_connection_to_agent")
    # The agent first: a private channel's own agent refuses before anything else is looked up.
    target = await _agent(runtime, auth, agent, expected_ma_agent_id, origin_context_id)
    give = agents.give
    try:
        await _require_giver(runtime, auth, actor, target, agent)
    except ToolError:
        if actor.admin:
            raise
        give = requests.ask_for_agent
    conn = await _carded(runtime, auth, asked, connection, card="give_connection_to_agent")
    return _say(await give(deps.changes, actor, conn.id, target))


async def take_connection_from_agent_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    agent: str,
    expected_ma_agent_id: str | None = None,
    origin_context_id: str | None = None,
) -> str:
    deps, actor, _ = await _asker(runtime, auth)
    # The agent first, as for giving: a private channel's own agent refuses before a lookup.
    target = await _agent(runtime, auth, agent, expected_ma_agent_id, origin_context_id)
    await _require_giver(runtime, auth, actor, target, agent)
    conn = (await _entry(deps, actor, connection)).connection
    return _say(await agents.take(deps.changes, actor, conn.id, target.id))


async def decide_connection_request_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    request_ids: Sequence[str],
    approve: bool,
    skills: SkillsMode | None,
) -> str:
    deps, actor, _ = await _asker(runtime, auth, card="decide_connection_request")
    try:
        ids = [uuid.UUID(request_id) for request_id in dict.fromkeys(request_ids)]
    except ValueError:
        raise ToolError("That is not a request id. Use one from list_connections.") from None
    if not ids:
        raise ToolError("Name the requests to decide, by their ids from list_connections.")
    done: list[tuple[str, Outcome]] = []
    for request_id in ids:
        decided = await requests.decide(
            deps.changes, actor, request_id, approve=approve, skills=skills
        )
        if isinstance(decided, Refused):
            done.append((str(request_id), decided))
        else:
            done.append((decided.name, Done("Approved." if approve else "Declined.")))
    return _said(done)


async def _agent_audience_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent: str,
    people: Sequence[str],
    everyone: bool,
    space: str | None,
    share: bool,
    expected_ma_agent_id: str | None,
    origin_context_id: str | None,
) -> str:
    deps, actor, _ = await _asker(runtime, auth, card="share_agent" if share else None)
    target = await _agent_to_edit(runtime, auth, agent, expected_ma_agent_id, origin_context_id)
    targets = await _targets(
        runtime, auth, people=people, everyone=everyone, space=space, share=share
    )
    held: Sequence[store.ShareRow] = (
        ()
        if share
        else (await views.agent_shares(deps.upstream.sessions, auth.tenant_id, target)).shares
    )
    done: list[tuple[str, Outcome]] = []
    for t in targets:
        if share:
            outcome = await requests.share_agent(
                deps.changes,
                actor,
                target,
                audience=t.audience,
                person_id=t.person_id,
                space_id=t.space_id,
            )
        else:
            row = t.held_in(held)
            outcome = (
                Done("It was not shared.")
                if row is None
                else await requests.unshare_agent(deps.changes, actor, target, row.id)
            )
        done.append((t.label, outcome))
    return _said(done)


def register_connection_chat_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def list_connections(ctx: Context) -> ConnectionList:  # pyright: ignore[reportUnusedFunction]
        """List the connections you can use, each with its handle, status, how people sign in
        and what it may change. An admin also gets the requests waiting for a decision. A
        connection is an outside server people reach through Daimon; it carries tools,
        skills and knowledge."""
        return await list_connections_impl(runtime, await _auth(ctx))

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def show_connection(ctx: Context, connection: Handle) -> ConnectionDetail:  # pyright: ignore[reportUnusedFunction]
        """Show one connection: its settings, tools, skills and knowledge, and, to whoever
        manages it, who it is shared with and which agents hold it."""
        return await show_connection_impl(runtime, await _auth(ctx), connection)

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def list_connection_calls(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Annotated[str | None, Field(description="Only this connection.")] = None,
        person: Annotated[str | None, Field(description="Only this person's Discord id.")] = None,
    ) -> list[CallLine]:
        """Admin only: the latest uses of connections, newest first, with the agent that made
        each (agent is empty for a person's own use, who is the person it was for) and whether
        it ran and why not."""
        return await list_connection_calls_impl(runtime, await _auth(ctx), connection, person)

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def list_agent_shares(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent: str,
        expected_ma_agent_id: ExpectedAgent = None,
        origin_context_id: OriginContext = None,
    ) -> AgentShareList:
        """List who an agent is shared with, so they can use it from their coding tool."""
        return await list_agent_shares_impl(
            runtime, await _auth(ctx), agent, expected_ma_agent_id, origin_context_id
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def change_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        changes: Annotated[
            Changes | None,
            Field(
                description="reads, ask (changes ask first) or allowed. Looser waits for an admin."
            ),
        ] = None,
        skills: Annotated[
            SkillsMode | None,
            Field(description="review (new skills wait) or free. Admin only."),
        ] = None,
        paused: Annotated[
            bool | None, Field(description="True stops all use; false resumes.")
        ] = None,
    ) -> str:
        """Change what a connection may do, how its skills are handled, or pause or resume it.
        The person confirms on a card."""
        return await change_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            changes=changes,
            skills=skills,
            paused=paused,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def remove_connection(ctx: Context, connection: Handle) -> str:  # pyright: ignore[reportUnusedFunction]
        """Remove a connection: it is taken from its agents and people's sign-ins to it are
        deleted. The person confirms on a card."""
        return await remove_connection_impl(runtime, await _auth(ctx), connection)

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def share_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        people: People = (),
        everyone: Everyone = False,
        space: SpaceName = None,
    ) -> str:
        """Share a connection with people, everyone or a Space. The person confirms on a card.
        Then an admin's share applies at once; anyone else's waits for an admin."""
        return await share_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            people=people,
            everyone=everyone,
            space=space,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def unshare_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        people: People = (),
        everyone: Everyone = False,
        space: SpaceName = None,
    ) -> str:
        """Stop sharing a connection with people, everyone or a Space. It applies at once."""
        return await unshare_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            people=people,
            everyone=everyone,
            space=space,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def review_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        reads: Annotated[
            tuple[str, ...],
            Field(description="Tools that only read, or the connection's Server instructions."),
        ] = (),
        changes: Annotated[tuple[str, ...], Field(description="Tools that change something.")] = (),
        off: Annotated[tuple[str, ...], Field(description="Tools nobody may use.")] = (),
        skills: Annotated[tuple[str, ...], Field(description="Skills that wait, to approve.")] = (),
    ) -> str:
        """Admin only: approve a connection's tools as reads or as changes, turn tools off and
        approve skills. The person confirms the whole review on one card, so put all of it in
        one call."""
        return await review_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            reads=reads,
            changes=changes,
            off=off,
            skills=skills,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def give_connection_to_agent(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        agent: str,
        expected_ma_agent_id: ExpectedAgent = None,
        origin_context_id: OriginContext = None,
    ) -> str:
        """Give a connection to an agent, so the agent can use its approved tools. Only the
        person who added the connection or an admin may, and they confirm on a card. Where they
        may not change that agent, an admin is asked to give it."""
        return await give_connection_to_agent_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            agent=agent,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def take_connection_from_agent(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        agent: str,
        expected_ma_agent_id: ExpectedAgent = None,
        origin_context_id: OriginContext = None,
    ) -> str:
        """Take a connection from an agent."""
        return await take_connection_from_agent_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            agent=agent,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def decide_connection_request(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        requests: Annotated[
            tuple[str, ...], Field(description="Request ids from list_connections.")
        ],
        approve: bool,
        skills: Annotated[
            SkillsMode | None,
            Field(description="With a connection's first approved share: review or free."),
        ] = None,
    ) -> str:
        """Admin only: approve or decline requests to share a connection, loosen what it may
        change, approve its new tools or skills, or share an agent. The person confirms on one
        card that lists each request."""
        return await decide_connection_request_impl(
            runtime, await _auth(ctx), request_ids=requests, approve=approve, skills=skills
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def share_agent(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent: str,
        people: People = (),
        everyone: Everyone = False,
        space: SpaceName = None,
        expected_ma_agent_id: ExpectedAgent = None,
        origin_context_id: OriginContext = None,
    ) -> str:
        """Share an agent so people can use it from their coding tool. The person confirms on a
        card. Then an admin's share applies at once; anyone else's waits for an admin."""
        return await _agent_audience_impl(
            runtime,
            await _auth(ctx),
            agent=agent,
            people=people,
            everyone=everyone,
            space=space,
            share=True,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"discord"})  # pyright: ignore[reportArgumentType]
    async def unshare_agent(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent: str,
        people: People = (),
        everyone: Everyone = False,
        space: SpaceName = None,
        expected_ma_agent_id: ExpectedAgent = None,
        origin_context_id: OriginContext = None,
    ) -> str:
        """Stop sharing an agent with people, everyone or a Space."""
        return await _agent_audience_impl(
            runtime,
            await _auth(ctx),
            agent=agent,
            people=people,
            everyone=everyone,
            space=space,
            share=False,
            expected_ma_agent_id=expected_ma_agent_id,
            origin_context_id=origin_context_id,
        )
