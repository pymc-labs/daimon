"""What the approval card says before an agent changes who reaches a connection, what it may
do, or who has it.

Each card says in plain words all that the press sets off. Names, settings and audiences are
read from the database and the call only picks among them; a new connection's name and address
are the call's own, written out in full. Where something cannot be read, or does not fit, there
is no card and the call does not run.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Final

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_github import agent_name_of
from daimon.core.confirmation import CHANGE_VALUES_LIMIT, ConnectionCard, card_words
from daimon.core.connections import inbox, requests, views
from daimon.core.connections.access import Sessions
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Refused,
    SignIn,
    manages,
)
from daimon.core.connections.words import SIGN_IN
from daimon.core.defaults.ma_index import find_agents_by_daimon_tag
from daimon.core.host_calls import headline_words
from daimon.core.stores import connections as store
from daimon.core.stores.connections import Changes, ConnectionRow, ConnectionToolRow, SkillsMode
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.platform_names import KnownName, get_user_names
from daimon.core.stores.spaces import space_ids
from daimon.core.tool_safety import ToolCall
from pydantic import BaseModel, ConfigDict, Field, ValidationError

UNREADABLE: Final = "These arguments cannot be shown on a card, so nothing was done."
TOO_LONG: Final = "This is too long to show on a card, so nothing was done. Make it shorter."
WHICH_AGENT: Final = (
    "Pass the agent's name and its id as expected_ma_agent_id, both from list_agents. "
    "Nothing was done."
)
NO_SPACE: Final = "No Space has that name. Check the name."
NOTHING_NAMED: Final = "Say what to change: changes, skills or paused."
CHOOSE: Final = "Choose who to share with."
_WAITS: Final = "An admin decides it before it applies."
_FROM_A_CODING_TOOL: Final = "They can use it from their coding tool."
_FREE_SKILLS: Final = "New skills are used without a review."
_TITLE_NAME: Final = 80


class _Input(BaseModel):
    """A call's arguments, read as the tool itself reads them."""

    model_config = ConfigDict(extra="forbid")

    origin_context_id: str | None = None


class _Add(_Input):
    name: str
    sign_in: SignIn
    url: str | None = None
    signed_server: str | None = None


class _Change(_Input):
    connection: str
    changes: Changes | None = None
    skills: SkillsMode | None = None
    paused: bool | None = None


class _Remove(_Input):
    connection: str


class _Audience(_Input):
    people: tuple[Annotated[str, Field(pattern=r"^[0-9]{1,20}$")], ...] = ()
    everyone: bool = False
    space: str | None = None


class _Share(_Audience):
    connection: str


class _Review(_Input):
    connection: str
    reads: tuple[str, ...] = ()
    changes: tuple[str, ...] = ()
    off: tuple[str, ...] = ()
    skills: tuple[str, ...] = ()


class _Give(_Input):
    connection: str
    agent: str
    expected_ma_agent_id: str | None = None


class _Decide(_Input):
    requests: tuple[uuid.UUID, ...]
    approve: bool
    skills: SkillsMode | None = None


class _ShareAgent(_Audience):
    agent: str
    expected_ma_agent_id: str | None = None


class _Reading:
    """One card being written: who asks, and what the workspace holds."""

    def __init__(self, sessions: Sessions, client: AsyncAnthropic | None, actor: Actor) -> None:
        self.sessions, self.client, self.actor = sessions, client, actor
        self.tenant_id, self.platform = actor.person.tenant_id, actor.person.platform or ""

    async def connection(self, name: str) -> ConnectionRow | Refused:
        found = await views.named(self.sessions, self.actor, name, now=datetime.now(UTC))
        return found if isinstance(found, Refused) else found.connection

    async def managed(self, name: str) -> ConnectionRow | Refused:
        conn = await self.connection(name)
        if isinstance(conn, Refused) or manages(self.actor, conn):
            return conn
        return Refused(NOT_YOURS)

    async def agent(self, name: str, ma_agent_id: str | None) -> BetaManagedAgentsAgent | Refused:
        found = await find_agents_by_daimon_tag(
            self.client, tenant_id=self.tenant_id, name=name, records=self.sessions
        )
        return next((a for a in found if a.id == ma_agent_id), Refused(WHICH_AGENT))

    async def people(self, user_ids: Sequence[str]) -> list[str]:
        """Each person by the names Daimon knows them by; anyone it has not met, by their id."""
        async with self.sessions() as session:
            names = await get_user_names(
                session, tenant_id=self.tenant_id, platform=self.platform, user_ids=set(user_ids)
            )
        return [_person(user_id, names.get(user_id)) for user_id in dict.fromkeys(user_ids)]

    async def audience(self, sent: _Audience) -> list[str] | Refused:
        """The new audience of a share, in words."""
        said = await self.people(sent.people)
        if sent.everyone:
            said.append("everyone here")
        if sent.space is not None:
            async with self.sessions() as session:
                named = (await space_ids(session, tenant_id=self.tenant_id)).named
            if sent.space not in named:
                return Refused(NO_SPACE)
            said.append(f"the Space {_words(sent.space)}")
        return said or Refused(CHOOSE)

    async def tools(self, conn: ConnectionRow) -> list[ConnectionToolRow]:
        async with self.sessions() as session:
            return await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)

    async def holders(self, conn: ConnectionRow) -> str:
        """Who has the connection today: what a change to it changes for them."""
        async with self.sessions() as session:
            shares = [
                s
                for s in await store.list_shares(session, tenant_id=conn.tenant_id)
                if s.connection_id == conn.id and s.state == "approved"
            ]
            held = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            spaces = {
                id_: name
                for name, id_ in (await space_ids(session, tenant_id=conn.tenant_id)).named.items()
            }
        people = sum(s.audience == "person" for s in shares)
        who = ["everyone here"] if any(s.audience == "everyone" for s in shares) else []
        who += [f"the Space {_words(spaces.get(s.space_id, ''))}" for s in shares if s.space_id]
        who += [_count(people, "person", "people")] if people else []
        who += [_count(len(held), "agent", "agents")] if held else []
        return f"Who has it: {', '.join(who) or 'only the person who added it'}."


def _words(value: object) -> str:
    # Never cut: a card too long to show is refused instead.
    return card_words(value, limit=CHANGE_VALUES_LIMIT)


def _name(value: object) -> str:
    return card_words(value, limit=_TITLE_NAME)


def _count(number: int, one: str, many: str) -> str:
    return f"{number} {one if number == 1 else many}"


def _person(user_id: str, known: KnownName | None) -> str:
    if known is None or known.label is None:
        return f"the person with the user id {_words(user_id)}"
    handle = known.handle if known.handle != known.label else None
    return _words(known.label) + (f" ({_words(handle)})" if handle else "")


def _can(conn: ConnectionRow, changes: Changes | None = None) -> str:
    return f"{_name(conn.name)} can {inbox.CHANGES_WORDS[changes or conn.changes]}."


def _approves(tools: Sequence[ConnectionToolRow]) -> list[str]:
    return [f"{inbox.TOOLS_IT_APPROVES}: {_words(inbox.tool_list(tools))}."] if tools else []


def _named(label: str, names: Sequence[str]) -> list[str]:
    return [f"{label}: {', '.join(_words(name) for name in names)}."] if names else []


def _card(title: str, denied: str, lines: Sequence[str]) -> ConnectionCard:
    return ConnectionCard(title=title, note="\n".join(lines), denied=denied)


async def _add(on: _Reading, sent: _Add) -> ConnectionCard | Refused:
    if len(sent.name) > _TITLE_NAME:
        return Refused(TOO_LONG)
    signed = sent.sign_in == "signed"
    if signed and not on.actor.admin:
        return Refused(ADMIN_ONLY)
    name = _name(sent.name)
    where = f"Server: {_words(sent.signed_server)}" if signed else f"Address: {_words(sent.url)}"
    return _card(
        f"Add the connection {name}?",
        f"{name} not added",
        [
            where,
            f"Sign-in: {SIGN_IN[sent.sign_in]}",
            "Only you can use it until it is shared, and it can only read until that is changed.",
        ],
    )


async def _change(on: _Reading, sent: _Change) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    if sent.skills is not None and not on.actor.admin:
        return Refused(ADMIN_ONLY)
    if sent.changes is None and sent.skills is None and sent.paused is None:
        return Refused(NOTHING_NAMED)
    lines: list[str] = []
    if sent.changes is not None:
        lines.append(f"{_can(conn, sent.changes)} Today it can {_today(conn)}.")
        if requests.loosens(conn, sent.changes) and not on.actor.admin:
            lines.append(_WAITS)
    if sent.skills is not None:
        free = sent.skills == "free"
        lines.append(_FREE_SKILLS if free else "New skills wait for a review.")
    if sent.paused is not None:
        lines.append(
            "Nobody can use it until it is resumed." if sent.paused else "It can be used again."
        )
    name = _name(conn.name)
    return _card(f"Change {name}?", f"{name} not changed", [*lines, await on.holders(conn)])


def _today(conn: ConnectionRow) -> str:
    return inbox.CHANGES_WORDS[conn.changes]


async def _remove(on: _Reading, sent: _Remove) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    name = _name(conn.name)
    lines = ["It is deleted for everyone, with people's sign-ins to it.", await on.holders(conn)]
    return _card(f"Remove {name}?", f"{name} not removed", lines)


async def _share(on: _Reading, sent: _Share) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    who = await on.audience(sent)
    if isinstance(who, Refused):
        return who
    waiting = [] if conn.reviewed else [t for t in await on.tools(conn) if t.state == "waiting"]
    name = _name(conn.name)
    return _card(
        f"Share {name}?",
        f"{name} not shared",
        [
            f"With: {', '.join(who)}.",
            _can(conn),
            *_approves(waiting),
            *(() if on.actor.admin else (_WAITS,)),
        ],
    )


async def _review(on: _Reading, sent: _Review) -> ConnectionCard | Refused:
    if not on.actor.admin:
        return Refused(ADMIN_ONLY)
    conn = await on.connection(sent.connection)
    if isinstance(conn, Refused):
        return conn
    async with on.sessions() as session:
        found = await requests.reviewed(
            session, conn, reads=sent.reads, changes=sent.changes, off=sent.off, skills=sent.skills
        )
    if isinstance(found, Refused):
        return found
    name = _name(conn.name)
    return _card(
        f"Review {name}?",
        f"{name} not reviewed",
        [
            *_named("Tools that read", found.named("read")),
            *_named("Tools that change things", found.named("change")),
            *_named("Tools turned off", found.named("off")),
            *_named("Skills approved", [skill.name for skill in found.skills]),
            _can(conn),
            await on.holders(conn),
        ],
    )


def _everyone_there(agent: str) -> str:
    return f"Everyone who can use {agent} can use it there, also after it is no longer shared."


async def _give(on: _Reading, sent: _Give) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    agent = await on.agent(sent.agent, sent.expected_ma_agent_id)
    if isinstance(agent, Refused):
        return agent
    approved = [t for t in await on.tools(conn) if t.state == "approved"]
    name, to = _name(conn.name), _name(agent_name_of(agent))
    return _card(
        f"Give {name} to {to}?",
        f"{name} not given to {to}",
        [
            _everyone_there(to),
            _can(conn),
            f"Its tools: {_words(inbox.tool_list(approved))}."
            if approved
            else "Its tools stay off until an admin approves them.",
        ],
    )


async def _decide(on: _Reading, sent: _Decide) -> ConnectionCard | Refused:
    if not on.actor.admin:
        return Refused(ADMIN_ONLY)
    lines = [] if sent.approve else ["Nothing of what was asked applies:"]
    names: list[str] = []
    for request_id in dict.fromkeys(sent.requests):
        asked = await inbox.asked(on.sessions, on.tenant_id, request_id)
        if asked is None:
            return Refused(requests.REQUEST_GONE)
        if asked.request.state != "open":
            return Refused(requests.DECIDED)
        said = await _asks(on, sent, asked)
        if isinstance(said, Refused):
            return said
        names.append(_name(asked.name))
        lines += said
    if not names:
        return Refused(UNREADABLE)
    verb = "Approve" if sent.approve else "Decline"
    what = f"the request about {names[0]}" if len(names) == 1 else f"{len(names)} requests"
    return _card(f"{verb} {what}?", f"{what[:1].upper()}{what[1:]} not decided", lines)


async def _asks(on: _Reading, sent: _Decide, asked: inbox.Asked) -> list[str] | Refused:
    """What one request asks, and what its approval sets off."""
    name, conn = _name(asked.name), asked.connection
    lines: list[str] = [] if conn is None else [_can(conn)]
    match asked.request.kind:
        case "share":
            who = await _shared_with(on, asked)
            what = name if conn else f"the agent {name}"
            lines = [f"Share {what} with {who}.", *(lines or [_FROM_A_CODING_TOOL])]
        case "changes":
            wanted = asked.request.payload.get("changes")
            if conn is None or wanted not in inbox.CHANGES_WORDS:
                return Refused(UNREADABLE)
            lines = [f"{_can(conn, wanted)} Today it can {_today(conn)}."]
        case "agent":
            to = _name(asked.agent)
            lines = [f"Give {name} to {to}. {_everyone_there(to)}", *lines]
        case "tools" | "skills":
            pass
    if asked.tools:
        label = inbox.TOOLS_IT_APPROVES if sent.approve else "Tools asked about"
        lines.append(f"{label}: {_words(inbox.tool_list(asked.tools))}.")
    label = "Skills approved" if sent.approve else "Skills asked about"
    lines += _named(label, [s.name for s in asked.skills])
    if sent.approve and asked.first_share and sent.skills == "free":
        lines.append(_FREE_SKILLS)
    if by := asked.request.requester_platform_user_id:
        lines.append(f"Asked by: {(await on.people([by]))[0]}.")
    if conn is not None:
        lines.append(await on.holders(conn))
    return lines


async def _shared_with(on: _Reading, asked: inbox.Asked) -> str:
    share = asked.share
    if share is None or share.person_id is None:
        said = inbox.audience(asked)
        return "everyone here" if said == "Everyone" else f"the Space {_words(said)}"
    async with on.sessions() as session:
        users = await platform_external_ids(
            session,
            tenant_id=on.tenant_id,
            platform=on.platform,
            account_ids={share.person_id},
        )
    user_id = users.get(share.person_id)
    if user_id is None:
        return "one person, who uses only the web app"
    return (await on.people([user_id]))[0]


async def _share_agent(on: _Reading, sent: _ShareAgent) -> ConnectionCard | Refused:
    agent = await on.agent(sent.agent, sent.expected_ma_agent_id)
    if isinstance(agent, Refused):
        return agent
    who = await on.audience(sent)
    if isinstance(who, Refused):
        return who
    name = _name(agent_name_of(agent))
    return _card(
        f"Share the agent {name}?",
        f"{name} not shared",
        [
            f"With: {', '.join(who)}.",
            _FROM_A_CODING_TOOL,
            *(() if on.actor.admin else (_WAITS,)),
        ],
    )


async def _written(on: _Reading, call: ToolCall) -> ConnectionCard | Refused:
    match call.tool_name:
        case "add_connection":
            return await _add(on, _Add.model_validate(call.input))
        case "change_connection":
            return await _change(on, _Change.model_validate(call.input))
        case "remove_connection":
            return await _remove(on, _Remove.model_validate(call.input))
        case "share_connection":
            return await _share(on, _Share.model_validate(call.input))
        case "review_connection":
            return await _review(on, _Review.model_validate(call.input))
        case "give_connection_to_agent":
            return await _give(on, _Give.model_validate(call.input))
        case "decide_connection_request":
            return await _decide(on, _Decide.model_validate(call.input))
        case "share_agent":
            return await _share_agent(on, _ShareAgent.model_validate(call.input))
        case _:
            return Refused(UNREADABLE)


async def manage_card(
    sessions: Sessions, client: AsyncAnthropic | None, actor: Actor, call: ToolCall
) -> ConnectionCard | Refused:
    """The card for one call of a tool that manages connections, for the person who asks, or
    why there is none. A connection they do not see gets the answer of one that is not there."""
    try:
        card = await _written(_Reading(sessions, client, actor), call)
    except ValidationError:
        return Refused(UNREADABLE)
    if isinstance(card, ConnectionCard) and len(headline_words(card.note)) > CHANGE_VALUES_LIMIT:
        return Refused(TOO_LONG)
    return card


__all__ = ["CHOOSE", "NOTHING_NAMED", "NO_SPACE", "TOO_LONG", "manage_card"]
