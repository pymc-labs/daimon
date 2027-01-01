"""Chat tools to manage connections: change one, share it, set what its tools may do.

Each tool works out who asks (fresh on every call), calls the core in
`daimon.core.connections` and words the outcome. The rules are the core's; the one thing decided
here is whether the asker may change an agent.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated

import httpx
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import decide_contained
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._admin import current_admin
from daimon.adapters.mcp.tools._card import require_card_in, require_older_than_card
from daimon.adapters.mcp.tools._channel_target import resolve_channel
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._live_asker import Asking, live_asker, reader_of
from daimon.adapters.mcp.tools._owner import may_own
from daimon.adapters.mcp.tools.agents import require_agent_setup_change
from daimon.adapters.mcp.tools.connection_use import NOT_SET_UP
from daimon.adapters.mcp.tools.setup_target import (
    get_chat_origin,
    origin_channel_id,
    resolve_setup_agent,
)
from daimon.adapters.mcp.tools.teams._directory import people_here
from daimon.core.agent_github import agent_name_of
from daimon.core.connections import calls, manage, review, views, words
from daimon.core.connections.access import on_the_team_in
from daimon.core.connections.agent_use import (
    PRIVATE_ONLY,
    ROOM_LIST_THEIRS,
    UNKNOWN,
    AgentUse,
    agent_use,
    ask_in_person,
    shown_in,
)
from daimon.core.connections.calls import CallDeps, Caller
from daimon.core.connections.manage_card import BOTH_WAYS, CHOOSE, NO_SPACE, NOTHING_NAMED
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Audience,
    Done,
    Level,
    Outcome,
    Person,
    Reach,
    Refused,
    manages,
    power_refusal,
    shown_address,
    shown_host,
)
from daimon.core.connections.own_app import hub_address
from daimon.core.connections.people import (
    NO_SPACE_MEMBERS,
    ONE_PERSON,
    PEOPLE,
    SPACE_MEMBERS,
    Listed,
    audience_words,
    can_name,
    is_id,
    named,
    shown,
)
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.platform_words import space_for
from daimon.core.routine_place import RUN_UNAVAILABLE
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

_NOT_HERE = "Connections can only be managed from a chat by a person."
_CODING_TOOL = "Add this address to a coding tool to use these connections there."
_NOBODY_LISTED = "The chat app did not say who is here, so nothing was done. Try again in a moment."
_CALLS_SHOWN = 30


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
    shared_by: str | None = None
    waits_for_your_yes: bool = False
    not_everyone_here: bool = False


class CodingTool(BaseModel):
    address: str
    say: str = _CODING_TOOL


class ConnectionList(BaseModel):
    connections: list[ConnectionLine]
    coding_tool: CodingTool | None = None
    note: str | None = None


class ShareLine(BaseModel):
    who: str


class ToolLine(BaseModel):
    name: str
    description: str
    does: str
    level: str


class ConnectionDetail(BaseModel):
    name: str
    handle: str
    server: str
    address: str | None
    status: str
    sign_in: str
    signed_in: bool
    note: str | None
    shares: list[ShareLine]
    tools: list[ToolLine]
    skills: list[str]
    knowledge: list[str]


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
    if await decide_contained(runtime, auth) is not None:
        raise ToolError(RUN_UNAVAILABLE)
    deps = runtime.connections
    if deps is None:
        raise ToolError(NOT_SET_UP)
    platform = auth.platform
    if platform is None or platform not in PEOPLE or auth.platform_user_id is None:
        raise ToolError(_NOT_HERE)
    if not may_own(auth):
        raise ToolError(_NOT_HERE)
    if (asking := await live_asker(runtime, auth)) is not None:
        person = asking.turn.person
        if person is None or not asking.turn.asks or person.account_id != auth.account_id:
            raise ToolError(ask_in_person(deps.settings, asking.turn))
        if private and asking.turn.place.hide_personal:
            raise ToolError(PRIVATE_ONLY)
    if card is not None:
        await require_card_in(runtime, auth, asking and asking.origin, tool_name=card)
    person = Person(
        auth.tenant_id, auth.account_id, platform, auth.platform_user_id, auth.external_id
    )
    async with runtime.session_factory() as session:
        admin = await current_admin(session, auth)
        team = admin or await on_the_team_in(session, person)
    return deps, Actor(person, admin, team), asking


async def _shown(
    deps: CallDeps, actor: Actor, asking: Asking | None
) -> tuple[frozenset[uuid.UUID] | None, str | None]:
    """Which connections a list or a screen may name where the asker is, and the line that says
    where the rest are (`shown_in`)."""
    if asking is None:
        return None, None
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    return await shown_in(sessions, actor.person, asking.turn.place, now=now)


def _reader(deps: CallDeps, actor: Actor, asking: Asking | None) -> Caller:
    """The agent that shows the answer (`reader_of`), else the person."""
    return reader_of(deps, asking) or actor.person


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
) -> ConnectionRow:
    """The connection `card`'s press was about, by the name it gave. One made since under that
    name is another."""
    deps, actor, asking = asked
    conn = (await _entry(deps, actor, connection)).connection
    await require_older_than_card(
        runtime,
        auth,
        asking and asking.origin,
        tool_name=card,
        made=conn.created_at,
    )
    return conn


def _say(outcome: Outcome) -> str:
    """The outcome in words; a refusal raises."""
    match outcome:
        case Done():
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
        user_id = None if share.person_id is None else users.get(share.person_id)
        return audience_words(
            share.audience,
            space=share.space_id and spaces.get(share.space_id),
            person=user_id and who_is.get(user_id),
        )

    return [ShareLine(who=who(s)) for s in shares]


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


async def _theirs(
    deps: CallDeps, asking: Asking | None
) -> tuple[tuple[Reach, ...], tuple[Reach, ...]]:
    """What only the asker has, that a team room's list also holds, marked, and what of it waits
    for their yes (`AgentUse.theirs`): nothing for a turn that is not an agent's. A private job
    and a workflow step never get here: `_asker` refuses a turn nobody is asking in."""
    if asking is None:
        return (), ()
    use = await agent_use(
        deps.upstream.sessions, deps.settings, asking.turn, now=deps.upstream.clock()
    )
    return (use.theirs, use.theirs_waiting) if isinstance(use, AgentUse) else ((), ())


async def list_connections_impl(runtime: McpRuntime, auth: AuthIdentity) -> ConnectionList:
    deps, actor, asking = await _asker(runtime, auth)
    only, note = await _shown(deps, actor, asking)
    ready: tuple[Reach, ...] = ()
    waits: tuple[Reach, ...] = ()
    if only is not None:
        ready, waits = await _theirs(deps, asking)
        if ready or waits:
            only |= {r.connection.id for r in (*ready, *waits)}
            note = ROOM_LIST_THEIRS
    entries = await views.listing(
        deps.upstream.sessions, actor, now=deps.upstream.clock(), only=only
    )
    held = {r.connection.id for r in waits}
    theirs = held | {r.connection.id for r in ready}
    lines = [
        ConnectionLine(
            name=e.connection.name,
            handle=e.connection.key,
            server=shown_host(e.connection),
            status=words.STATUS[e.status],
            sign_in=words.SIGN_IN[e.connection.sign_in],
            added_by_you=e.mine,
            shared_by=e.shared_by or None,
            waits_for_your_yes=e.needs_yes or e.connection.id in held,
            not_everyone_here=e.connection.id in theirs,
        )
        for e in entries
    ]
    address = hub_address(deps.settings, actor.person.platform)
    coding_tool = None if address is None else CodingTool(address=address)
    if only is None:
        note = await views.unread_note(deps.upstream.sessions, actor, now=deps.upstream.clock())
    return ConnectionList(connections=lines, coding_tool=coding_tool, note=note)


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
        else:
            here = (*use.usable, *use.waiting)
            mine = next((reach for reach in here if reach.connection.id == conn.id), None)
            found = Refused(use.missing) if mine is None else use.find(mine.handle)
            unasked = found.text if isinstance(found, Refused) else None
    in_room = only is not None
    detail = await views.detail(
        deps, actor, conn.id, in_room=in_room, unasked=unasked, caller=_reader(deps, actor, asking)
    )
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
        signed_in=detail.signed_in,
        note=detail.note,
        shares=await _share_lines(runtime, conn.tenant_id, actor.person.platform, entry.shares),
        tools=[
            ToolLine(
                name=t.name,
                description=str(t.snapshot.get("description") or ""),
                does=words.KIND[t.kind],
                level=words.LEVEL[review.level_of(t)],
            )
            for t in detail.tools
        ],
        skills=[s.name for s in detail.skills],
        knowledge=[name for name, _ in detail.knowledge],
    )


async def list_connection_calls_impl(
    runtime: McpRuntime, auth: AuthIdentity, connection: str | None, person: str | None
) -> list[CallLine]:
    deps, actor, asking = await _asker(runtime, auth, private=True)
    conn = None if connection is None else (await _entry(deps, actor, connection)).connection
    if conn is None and not actor.admin:
        raise ToolError(ADMIN_ONLY)
    if conn is not None and (refusal := power_refusal(actor, conn)) is not None:
        raise ToolError(refusal.text)
    account_id: uuid.UUID | None = None
    if person is not None:
        (target,) = await _targets(runtime, auth, people=(person,), everyone=False, space=None)
        account_id = target.person_id
    recent = await calls.recent(
        runtime.session_factory,
        _reader(deps, actor, asking),
        deps=deps,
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
    tools: Mapping[str, Level] | None = None,
    preapproved: bool | None = None,
    paused: bool | None = None,
    outside: bool | None = None,
    channels: Sequence[str] | None = None,
    anywhere: bool = False,
) -> str:
    asked = deps, actor, asking = await _asker(runtime, auth, card="change_connection")
    if (tools, preapproved, paused, outside, channels, anywhere or None) == (None,) * 6:
        raise ToolError(NOTHING_NAMED)
    if anywhere and channels is not None:
        raise ToolError(BOTH_WAYS)
    conn = await _carded(runtime, auth, asked, connection, card="change_connection")
    changes, done = deps.changes, list[tuple[str, Outcome]]()
    if tools is not None:
        listed = await calls.own_listing(deps, _reader(deps, actor, asking), conn)
        let = await manage.set_tools(changes, actor, conn.id, tools, listed=listed)
        done.append(("Tools", let))
    if preapproved is not None:
        let = await manage.set_preapproved(changes, actor, conn.id, preapproved=preapproved)
        done.append(("Approval", let))
    if paused is not None:
        act = manage.pause if paused else manage.resume
        done.append(("Paused" if paused else "Resumed", await act(changes, actor, conn.id)))
    if outside is not None:
        let = await manage.set_outside(changes, actor, conn.id, outside=outside)
        done.append(("People from outside", let))
    if channels is not None or anywhere:
        if (refused := power_refusal(actor, conn)) is not None:
            done.append(("Channels", refused))  # before any lookup of the channels it names
        else:
            kept = (
                None
                if anywhere
                else [(await resolve_channel(runtime, auth, c)).channel_id for c in channels or ()]
            )
            done.append(
                ("Channels", await manage.set_only_in(changes, actor, conn.id, channels=kept))
            )
    return _said(done)


async def remove_connection_impl(runtime: McpRuntime, auth: AuthIdentity, connection: str) -> str:
    asked = deps, actor, _ = await _asker(runtime, auth, card="remove_connection")
    conn = await _carded(runtime, auth, asked, connection, card="remove_connection")
    return _say(await manage.remove(deps.changes, actor, conn.id))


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
    conn = await _carded(runtime, auth, asked, connection, card="share_connection")
    targets = await _targets(
        runtime, auth, people=people, everyone=everyone, space=space, share=True
    )
    return _said(
        [
            (
                t.label,
                await manage.share(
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
    deps, actor, asking = await _asker(runtime, auth)
    only, _ = await _shown(deps, actor, asking)
    entry = await _entry(deps, actor, connection, only=only)
    done: list[tuple[str, Outcome]] = []
    targets = await _targets(runtime, auth, people=people, everyone=everyone, space=space)
    for t in targets:
        share = t.held_in(entry.shares)
        if share is not None:
            outcome = await manage.unshare(deps.changes, actor, share.id)
        elif not manages(actor, entry.connection):
            outcome = Refused(NOT_YOURS)
        else:
            outcome = Done("It was not shared.")
        done.append((t.label, outcome))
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
            outcome = await manage.share_agent(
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
                else await manage.unshare_agent(deps.changes, actor, target, row.id)
            )
        done.append((t.label, outcome))
    return _said(done)


def register_connection_chat_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool()
    async def list_connections(ctx: Context) -> ConnectionList:  # pyright: ignore[reportUnusedFunction]
        """List the connections you can use, each with its handle, status, how people sign in
        and who shared it. One that waits for the person's yes asks them once, when you first use
        it. A connection is an outside server people reach through Daimon; it carries tools,
        skills and knowledge."""
        return await list_connections_impl(runtime, await _auth(ctx))

    @mcp.tool()
    async def show_connection(ctx: Context, connection: Handle) -> ConnectionDetail:  # pyright: ignore[reportUnusedFunction]
        """Show one connection: its settings, its tools with what each may do, its skills and
        knowledge, and, to whoever manages it, who it is shared with. An agent sees these only
        for what the person has said yes to."""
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
        tools: Annotated[
            dict[str, Level] | None,
            Field(
                description="Admin, or whoever added it. Each tool's name with what it may do: "
                "none (nobody uses it), ask (the person approves each use) or full (runs without "
                "asking). Server instructions take full or none."
            ),
        ] = None,
        preapproved: Annotated[
            bool | None,
            Field(
                description="Admin, or whoever added it. True lets everyone who has it use it "
                "without being asked once first; false asks each person once."
            ),
        ] = None,
        paused: Annotated[
            bool | None, Field(description="True stops all use; false resumes.")
        ] = None,
        outside: Annotated[
            bool | None,
            Field(
                description="Admin, or whoever added it, and only when they ask for it: whether it "
                "also works in rooms that people from outside read, for those who have it, and "
                "for people from outside if everyone here has it."
            ),
        ] = None,
        channels: Annotated[
            list[str] | None,
            Field(
                description="Admin, or whoever added it: the ids of the only channels it works "
                "in, with their threads; it still works in private chats. An "
                "empty list means no channel. Leave out to keep it as it is."
            ),
        ] = None,
        anywhere: Annotated[
            bool,
            Field(description="Admin, or whoever added it: true lets it work in every channel."),
        ] = False,
    ) -> str:
        """Change what a connection's tools may do, whether people are asked before their first
        use, or where it works, or pause or resume it. Put all of it in one call: the person
        confirms on one card, and it applies at once."""
        return await change_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            tools=tools,
            preapproved=preapproved,
            paused=paused,
            outside=outside,
            channels=channels,
            anywhere=anywhere,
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
        """Share a connection with people, everyone or a Space. Whoever added it and
        admins can, but everyone or a Space only the team. The person confirms on a card, and
        the others have it at once: each of them is asked once, when an agent or their coding
        tool first uses it for them. Daimon tells nobody."""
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
    ) -> str:
        """Stop sharing a connection with people, everyone or a Space. It applies at once. When
        the person only wants to stop using it themselves, call use_my_connections with stop."""
        return await unshare_connection_impl(
            runtime,
            await _auth(ctx),
            connection=connection,
            people=people,
            everyone=everyone,
            space=space,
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
        """Share an agent so people can use it from their coding tool. Whoever may
        change the agent can. The person confirms on a card, and it applies at once."""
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
