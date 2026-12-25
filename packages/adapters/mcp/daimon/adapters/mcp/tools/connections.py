"""Chat tools to manage connections: change one, share it, review its tools and skills.

Each tool works out who asks (fresh on every call), calls the core in
`daimon.core.connections` and words the outcome. The rules (who may share, what waits for an
admin) are the core's; the one thing decided here is whether the asker may change an agent.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated

import httpx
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
    resolve_setup_agent,
)
from daimon.adapters.mcp.tools.teams._directory import people_here
from daimon.core.agent_github import agent_name_of
from daimon.core.connections import calls, inbox, requests, review, views, words
from daimon.core.connections.agent_use import (
    PRIVATE_ONLY,
    UNKNOWN,
    YOUR_OWN,
    agent_use,
    shown_in,
)
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import hub_address
from daimon.core.connections.manage_card import CHOOSE, NO_SPACE, NOTHING_NAMED
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Audience,
    Done,
    Level,
    Outcome,
    Person,
    Refused,
    SkillsMode,
    Waiting,
    manages,
    shown_address,
    shown_host,
)
from daimon.core.connections.people import (
    NO_SPACE_MEMBERS,
    ONE_PERSON,
    PEOPLE,
    SPACE_MEMBERS,
    Listed,
    can_name,
    is_id,
    named,
    shown,
)
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.platform_words import space_for
from daimon.core.stores import connection_consents as consents
from daimon.core.stores import connections as store
from daimon.core.stores import workspace_members as members
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.identity import (
    find_platform_principal,
    get_or_create_platform_principal,
    platform_external_ids,
)
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.stores.spaces import space_ids
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_NOT_SET_UP = "Connections are not set up on this Daimon yet. Ask whoever runs Daimon."
_NOT_HERE = "Connections can only be managed from a chat by a person."
_CODING_TOOL = "Add this address to a coding tool to use these connections there."
_NOBODY_LISTED = "The chat app did not say who is here, so nothing was done. Try again in a moment."
_CALLS_SHOWN = 30
_NO_YES = (
    "{agent} has no yes from you to use {name} in your private chats. show_connection lists the "
    "agents that do, when you ask in a private chat."
)
_STOPPED = "Stopped. {agent} asks you again before it uses {name} in a private chat."


Handle = Annotated[
    str,
    Field(description="The connection's handle from list_connections, or its name."),
]
People = Annotated[
    tuple[str, ...],
    Field(
        description="User ids as the chat platform writes them. Not mentions or names. Where "
        "people never see an id: each person's full name or work email address."
    ),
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
    coding_tool: CodingTool | None = None
    note: str | None = None


class ShareLine(BaseModel):
    who: str
    state: str


class ToolLine(BaseModel):
    name: str
    description: str
    does: str
    level: str
    suggested: str | None = None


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
    skills_mode: str
    signed_in: bool
    note: str | None
    shares: list[ShareLine]
    tools: list[ToolLine]
    skills: list[SkillLine]
    knowledge: list[str]
    your_agents: list[str]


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


def _unknown(platform: str) -> str:
    return f"Daimon does not know that person. Check their {PEOPLE[platform].ask}."


def _not_a_member(platform: str) -> str:
    return (
        f"That person is not a member of this {space_for(platform)}, so it cannot be shared with "
        f"them. Check their {PEOPLE[platform].ask}, or ask them to join first."
    )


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
    platform = auth.platform
    if platform is None or platform not in PEOPLE or auth.platform_user_id is None:
        raise ToolError(_NOT_HERE)
    if not may_own(auth):
        raise ToolError(_NOT_HERE)
    if (asking := await live_asker(runtime, auth)) is not None:
        person = asking.turn.person
        if person is None or not asking.turn.asks or person.account_id != auth.account_id:
            raise ToolError(YOUR_OWN)
        if private and asking.turn.place.hide_personal:
            raise ToolError(PRIVATE_ONLY)
    if card is not None:
        await require_card_in(runtime, auth, asking and asking.origin, tool_name=card)
    async with runtime.session_factory() as session:
        admin = await current_admin(session, auth)
    person = Person(
        auth.tenant_id, auth.account_id, platform, auth.platform_user_id, auth.external_id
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
    noted = [t.noted_at for t in rows if t.name in tools or (every and t.level is None)]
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


async def _persons(
    runtime: McpRuntime, auth: AuthIdentity, platform: str, said: Sequence[str]
) -> list[Listed]:
    """Each person named: by their id, or by name or email address where people go by name."""
    if not all(can_name(platform, person) for person in said):
        raise ToolError(f"Name a person by their {PEOPLE[platform].ask}.")
    ids = {person: Listed(person) for person in said if is_id(platform, person)}
    if len(ids) == len(set(said)):
        return list(ids.values())
    try:
        here = await people_here(runtime, auth)
    except (httpx.HTTPError, ValueError) as exc:
        raise ToolError(_NOBODY_LISTED) from exc
    found: list[Listed] = []
    for person in said:
        match = ids.get(person) or named(platform, person, here)
        if isinstance(match, Refused):
            raise ToolError(match.text)
        found.append(match)
    return found


async def _targets(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    people: Sequence[str],
    everyone: bool,
    space: str | None,
    share: bool = False,
) -> list[_Target]:
    """Who a share is for: each person as `_persons` finds them, everyone, a Space by name.
    Sharing reaches a member of the workspace who has not used Daimon yet: their principal is
    made."""
    found: list[_Target] = []
    platform = auth.platform or ""
    if space is not None and platform not in SPACE_MEMBERS:
        raise ToolError(NO_SPACE_MEMBERS)
    # Before the session: Teams may be asked who is here.
    persons = {p.user_id: p for p in await _persons(runtime, auth, platform, people)}
    async with runtime.session_factory() as session:
        for user_id, person in persons.items():
            principal = await find_platform_principal(
                session, tenant_id=auth.tenant_id, platform=platform, external_id=user_id
            )
            if principal is None:
                listed = await members.list_member_tenant_ids(
                    session, platform_user_id=user_id, tenant_ids=[auth.tenant_id]
                )
                if not share or auth.tenant_id not in listed:
                    raise ToolError(_not_a_member(platform) if share else _unknown(platform))
                principal = await get_or_create_platform_principal(
                    session, tenant_id=auth.tenant_id, platform=platform, external_id=user_id
                )
            if share and person.name is not None:  # so a list can say who has it
                await upsert_user_names(
                    session,
                    tenant_id=auth.tenant_id,
                    platform=platform,
                    names={user_id: KnownName(person.name)},
                )
            await session.commit()
            names = await shown(
                session, tenant_id=auth.tenant_id, platform=platform, user_ids=[user_id]
            )
            label = person.name or names.get(user_id) or ONE_PERSON
            found.append(_Target(label, "person", person_id=principal.account_id))
        if everyone:
            found.append(_Target("Everyone", "everyone"))
        if space is not None:
            spaces = (await space_ids(session, tenant_id=auth.tenant_id)).named
            if space not in spaces:
                raise ToolError(NO_SPACE)
            found.append(_Target(space, "space", space_id=spaces[space]))
    if not found:
        raise ToolError(CHOOSE)
    return found


async def _share_lines(
    runtime: McpRuntime, tenant_id: uuid.UUID, platform: str, shares: Sequence[store.ShareRow]
) -> list[ShareLine]:
    async with runtime.session_factory() as session:
        users = await platform_external_ids(
            session,
            tenant_id=tenant_id,
            platform=platform,
            account_ids={s.person_id for s in shares if s.person_id is not None},
        )
        who_is = await shown(
            session, tenant_id=tenant_id, platform=platform, user_ids=users.values()
        )
        spaces_here = (await space_ids(session, tenant_id=tenant_id)).named
    spaces = {space_id: label for label, space_id in spaces_here.items()}

    def who(share: store.ShareRow) -> str:
        match share.audience:
            case "everyone":
                return "Everyone"
            case "space":
                return (share.space_id and spaces.get(share.space_id)) or "A Space"
            case "person":
                user_id = None if share.person_id is None else users.get(share.person_id)
                return ONE_PERSON if user_id is None else who_is.get(user_id, ONE_PERSON)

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
    await require_agent_setup_change(runtime, auth, agent, agent_name=name)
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
            added_by_you=e.mine,
        )
        for e in entries
    ]
    address = hub_address(deps.settings, actor.person.platform)
    coding_tool = None if address is None else CodingTool(address=address)
    if only is None:
        note = await views.unread_note(deps.upstream.sessions, actor, now=deps.upstream.clock())
    if not actor.admin or only is not None:
        return ConnectionList(connections=lines, coding_tool=coding_tool, note=note)
    tenant_id, platform = actor.person.tenant_id, actor.person.platform
    asked = await inbox.open_requests(deps.upstream.sessions, tenant_id)
    async with runtime.session_factory() as session:
        users = await platform_external_ids(
            session,
            tenant_id=tenant_id,
            platform=platform,
            account_ids={a.share.person_id for a in asked if a.share and a.share.person_id},
        )
        asked_by = {
            a.request.id: a.request.requester_platform_user_id
            for a in asked
            if a.request.requester_platform == platform
        }
        names = await shown(
            session,
            tenant_id=tenant_id,
            platform=platform,
            user_ids=[*users.values(), *asked_by.values()],
        )
    return ConnectionList(
        connections=lines,
        coding_tool=coding_tool,
        open_requests=[
            RequestLine(
                id=str(a.request.id),
                connection=a.name,
                kind=a.request.kind,
                detail=inbox.detail(
                    a,
                    who=names.get(users.get(a.share.person_id, ""))
                    if a.share and a.share.person_id
                    else None,
                ),
                asked_by=names.get(asked_by.get(a.request.id) or ""),
            )
            for a in asked
        ],
    )


async def _your_agents(
    runtime: McpRuntime, person: Person, connection_id: uuid.UUID
) -> dict[str, str]:
    """The agents the person let use the connection in every private chat, by id, with the name
    people call each."""
    async with runtime.session_factory() as session:
        allowed = await consents.private_agents(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            connection_id=connection_id,
        )
    if not allowed:
        return {}
    listed = await list_agents_by_tenant(
        runtime.client, tenant_id=person.tenant_id, records=runtime.session_factory
    )
    return {agent.id: agent_name_of(agent) for agent in listed if agent.id in allowed}


async def _stop_agent(
    runtime: McpRuntime, person: Person, conn: ConnectionRow, name: str
) -> Outcome:
    """The person takes back their own yes to the agent of this name, in all private chats."""
    wanted = name.strip().casefold()
    named_so = [
        agent_id
        for agent_id, its_name in (await _your_agents(runtime, person, conn.id)).items()
        if its_name.casefold() == wanted
    ]
    if not named_so:
        return Refused(_NO_YES.format(agent=name.strip(), name=conn.name))
    async with runtime.session_factory.begin() as session:
        for agent_id in named_so:
            key = consents.private_key(
                tenant_id=person.tenant_id, account_id=person.account_id, agent_id=agent_id
            )
            await consents.end_private(session, key, conn.id)
    return Done(_STOPPED.format(agent=name.strip(), name=conn.name))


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
        if isinstance(use, Refused):
            unasked = use.text
        elif all(reach.connection.id != conn.id for reach in use.usable):
            unasked = use.missing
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
        skills_mode=words.SKILLS[conn.skills],
        signed_in=detail.signed_in,
        note=detail.note,
        shares=await _share_lines(runtime, conn.tenant_id, actor.person.platform, entry.shares),
        tools=[
            ToolLine(
                name=t.name,
                description=str(t.snapshot.get("description") or ""),
                does=words.KIND[t.kind],
                level=words.WAITING if t.level is None else words.LEVEL[t.level],
                suggested=(
                    words.LEVEL[review.proposed(t, detail.tools)] if t.level is None else None
                ),
            )
            for t in detail.tools
        ],
        skills=[SkillLine(name=s.name, state=s.state) for s in detail.skills],
        knowledge=[name for name, _ in detail.knowledge],
        your_agents=[]
        if in_room
        else sorted({*(await _your_agents(runtime, actor.person, conn.id)).values()}),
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
    async with runtime.session_factory() as session:
        names = await shown(
            session,
            tenant_id=tenant_id,
            platform=actor.person.platform,
            user_ids=[c.platform_user_id for c in recent],
        )
    return [
        CallLine(
            at=c.at.isoformat(timespec="minutes"),
            who=names.get(c.platform_user_id or ""),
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
        shares=await _share_lines(
            runtime, actor.person.tenant_id, actor.person.platform, found.shares
        ),
    )


async def change_connection_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    connection: str,
    skills: SkillsMode | None,
    paused: bool | None,
    outside: bool | None = None,
) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="change_connection")
    if (skills, paused, outside) == (None, None, None):
        raise ToolError(NOTHING_NAMED)
    conn = await _carded(runtime, auth, asked, connection, card="change_connection")
    done: list[tuple[str, Outcome]] = []
    if skills is not None:
        done.append(
            ("Skills", await requests.set_skills_mode(deps.changes, actor, conn.id, skills))
        )
    if paused is not None:
        act = requests.pause if paused else requests.resume
        done.append(("Paused" if paused else "Resumed", await act(deps.changes, actor, conn.id)))
    if outside is not None:
        let = await requests.set_outside(deps.changes, actor, conn.id, outside=outside)
        done.append(("People from outside", let))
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
    agent: str | None = None,
) -> str:
    deps, actor, asking = await _asker(runtime, auth)
    only, _ = await _shown(deps, actor, asking)
    entry = await _entry(deps, actor, connection, only=only)
    done: list[tuple[str, Outcome]] = []
    if agent is not None:
        done.append((agent, await _stop_agent(runtime, actor.person, entry.connection, agent)))
        if not (people or everyone or space):
            return _said(done)
    targets = await _targets(runtime, auth, people=people, everyone=everyone, space=space)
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
    tools: Mapping[str, Level] | None = None,
    skills: Sequence[str] = (),
) -> str:
    levels = tools or {}
    asked = deps, actor, _ = await _asker(runtime, auth, card="review_connection")
    conn = await _carded(
        runtime,
        auth,
        asked,
        connection,
        card="review_connection",
        tools=tuple(levels),
        skills=skills,
    )
    return _say(await requests.review(deps.changes, actor, conn.id, tools=levels, skills=skills))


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
    @mcp.tool()
    async def list_connections(ctx: Context) -> ConnectionList:  # pyright: ignore[reportUnusedFunction]
        """List the connections you can use, each with its handle, status and how people sign
        in. An admin also gets the requests waiting for a decision. A connection is an outside
        server people reach through Daimon; it carries tools, skills and knowledge."""
        return await list_connections_impl(runtime, await _auth(ctx))

    @mcp.tool()
    async def show_connection(ctx: Context, connection: Handle) -> ConnectionDetail:  # pyright: ignore[reportUnusedFunction]
        """Show one connection: its settings, its tools with what each may do, its skills and
        knowledge, and, to whoever manages it, who it is shared with."""
        return await show_connection_impl(runtime, await _auth(ctx), connection)

    @mcp.tool()
    async def list_connection_calls(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Annotated[str | None, Field(description="Only this connection.")] = None,
        person: Annotated[
            str | None, Field(description="Only this person, named as in share_connection.")
        ] = None,
    ) -> list[CallLine]:
        """Admin only: the latest uses of connections, newest first, with the agent that made
        each (agent is empty for a person's own use, who is the person it was for) and whether
        it ran and why not."""
        return await list_connection_calls_impl(runtime, await _auth(ctx), connection, person)

    @mcp.tool()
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

    @mcp.tool()
    async def change_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        skills: Annotated[
            SkillsMode | None,
            Field(description="review (new skills wait) or free. Admin only."),
        ] = None,
        paused: Annotated[
            bool | None, Field(description="True stops all use; false resumes.")
        ] = None,
        outside: Annotated[
            bool | None,
            Field(
                description="Admin only, and only when they ask for it: whether it also works in "
                "rooms that people from outside read. Everyone here must have it."
            ),
        ] = None,
    ) -> str:
        """Change how a connection's skills are handled or where it works, or pause or resume
        it. What its tools may do is set with review_connection. The person confirms on a
        card."""
        return await change_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            skills=skills,
            paused=paused,
            outside=outside,
        )

    @mcp.tool()
    async def remove_connection(ctx: Context, connection: Handle) -> str:  # pyright: ignore[reportUnusedFunction]
        """Disconnect a server: remove its connection for everyone, with people's sign-ins to it.
        The person confirms on a card."""
        return await remove_connection_impl(runtime, await _auth(ctx), connection)

    @mcp.tool()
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

    @mcp.tool()
    async def unshare_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        people: People = (),
        everyone: Everyone = False,
        space: SpaceName = None,
        agent: Annotated[
            str | None,
            Field(
                description="The name of an agent this person let use the connection in their "
                "private chats, which they now stop. Only their own yes ends."
            ),
        ] = None,
    ) -> str:
        """Stop sharing a connection with people, everyone or a Space, or stop an agent using it
        in this person's private chats. It applies at once."""
        return await unshare_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            people=people,
            everyone=everyone,
            space=space,
            agent=agent,
        )

    @mcp.tool()
    async def review_connection(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        connection: Handle,
        tools: Annotated[
            dict[str, Level] | None,
            Field(
                description="Each tool's name with its level: none (no access), ask (a person is "
                "asked before each use) or full (never asks). Server instructions take full or "
                "none."
            ),
        ] = None,
        skills: Annotated[tuple[str, ...], Field(description="Skills that wait, to approve.")] = (),
    ) -> str:
        """Admin only: set what each tool of a connection may do, and approve its skills. A
        tool that waits has a suggested level. The person confirms the whole review on one card,
        so put all of it in one call."""
        return await review_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            tools=tools,
            skills=skills,
        )

    @mcp.tool()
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
        """Admin only: approve or decline requests to share a connection, approve its new tools
        or skills, or share an agent. The person confirms on one card that lists each
        request."""
        return await decide_connection_request_impl(
            runtime, await _auth(ctx), request_ids=requests, approve=approve, skills=skills
        )

    @mcp.tool()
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

    @mcp.tool()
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
