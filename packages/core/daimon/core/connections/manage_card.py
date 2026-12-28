"""What the approval card says before an agent changes who reaches a connection or what it may
do.

Each card says in plain words all that the press sets off. Names, settings and audiences are
read from the database and the call only picks among them; a new connection's name and address
are the call's own, written out in full. Where something cannot be read, or does not fit, there
is no card and the call does not run.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Final

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_github import agent_name_of
from daimon.core.channel_ids import InvalidChannelId, normalize_channel_id
from daimon.core.config import McpIdentitySettings
from daimon.core.confirmation import CHANGE_VALUES_LIMIT, ConnectionCard, card_words
from daimon.core.connections import manage, views
from daimon.core.connections.access import Sessions, agent_share_refusal, shares_of
from daimon.core.connections.model import (
    ADMIN_ONLY,
    MESSAGE_LABELS,
    NOT_YOURS,
    Actor,
    AdminKind,
    Refused,
    manages,
    power_refusal,
)
from daimon.core.connections.people import (
    NO_SPACE_MEMBERS,
    SPACE_MEMBERS,
    can_name,
    is_id,
    with_asker,
)
from daimon.core.connections.words import LEVEL
from daimon.core.defaults.ma_index import find_agents_by_daimon_tag
from daimon.core.host_calls import headline_words
from daimon.core.stores.connections import ConnectionRow, Level
from daimon.core.stores.platform_names import KnownName, get_channel_names, get_user_names
from daimon.core.stores.spaces import space_ids
from daimon.core.tool_safety import ToolCall
from pydantic import BaseModel, ConfigDict, ValidationError

UNREADABLE: Final = "These arguments cannot be shown on a card, so nothing was done."
TOO_LONG: Final = "This is too long to show on a card, so nothing was done. Make it shorter."
WHICH_AGENT: Final = (
    "Pass the agent's name and its id as expected_ma_agent_id, both from list_agents. "
    "Nothing was done."
)
NO_SPACE: Final = "No Space has that name. Check the name."
NOTHING_NAMED: Final = (
    "Say what to change: tools, preapproved, paused, outside, channels or anywhere."
)
BOTH_WAYS: Final = "Name the channels, or say anywhere, not both."
NOT_A_CHANNEL: Final = "That is not a channel id. Name the channels by their ids."
CHOOSE: Final = "Choose who to share with."
WHICH_ADMINS: Final = "Say which admins."
_FROM_A_CODING_TOOL: Final = "They can use it from their coding tool."
_OUTSIDE: Final = (
    "It also works in rooms that people from outside read, for the people who have it."
)
_OUTSIDE_EVERYONE: Final = " Everyone here has it, so people from outside can use it there too."
_ANYWHERE: Final = "It works in every channel again."
_NO_CHANNEL: Final = "It works in no channel."
_NOT_OUTSIDE: Final = "It stops working in rooms that people from outside read."
_PREAPPROVED: Final = "Nobody is asked before it is used for them."
_NOT_PREAPPROVED: Final = "Each person is asked once before it is used for them."
_TITLE_NAME: Final = 80


class _Input(BaseModel):
    """A call's arguments, read as the tool itself reads them."""

    model_config = ConfigDict(extra="forbid")

    origin_context_id: str | None = None


class _Change(_Input):
    connection: str
    tools: dict[str, Level] | None = None
    preapproved: bool | None = None
    paused: bool | None = None
    outside: bool | None = None
    channels: tuple[str, ...] | None = None
    anywhere: bool = False


class _Remove(_Input):
    connection: str


class _Audience(_Input):
    people: tuple[str, ...] = ()
    everyone: bool = False
    space: str | None = None


class _Share(_Audience):
    connection: str


class _PickAdmins(_Input):
    kind: AdminKind
    people: tuple[str, ...]
    stop: bool = False


class _ShareAgent(_Audience):
    agent: str
    expected_ma_agent_id: str | None = None


class _Reading:
    """One card being written: who asks, and what the workspace holds."""

    def __init__(
        self,
        sessions: Sessions,
        identity: McpIdentitySettings,
        client: AsyncAnthropic | None,
        actor: Actor,
    ) -> None:
        self.sessions, self.identity, self.client, self.actor = sessions, identity, client, actor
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
        """Each person by the names Daimon knows them by; anyone it has not met, by their id.
        One named by a name stays that name: the tool finds the one person who has it."""
        async with self.sessions() as session:
            names = await get_user_names(
                session, tenant_id=self.tenant_id, platform=self.platform, user_ids=set(user_ids)
            )
        return [
            _person(user_id, names.get(user_id))
            if is_id(self.platform, user_id)
            else _words(user_id)
            for user_id in dict.fromkeys(user_ids)
        ]

    async def audience(self, sent: _Audience) -> list[str] | Refused:
        """The new audience of a share, in words."""
        if not all(can_name(self.platform, person) for person in sent.people):
            return Refused(UNREADABLE)
        said = await self.people(sent.people)
        if sent.everyone:
            said.append("everyone here")
        if sent.space is not None:
            if self.platform not in SPACE_MEMBERS:
                return Refused(NO_SPACE_MEMBERS)
            async with self.sessions() as session:
                named = (await space_ids(session, tenant_id=self.tenant_id)).named
            if sent.space not in named:
                return Refused(NO_SPACE)
            said.append(f"the Space {_words(sent.space)}")
        return said or Refused(CHOOSE)

    async def is_for_everyone(self, conn: ConnectionRow) -> bool:
        async with self.sessions() as session:
            return any(s.audience == "everyone" for s in await shares_of(session, conn))

    async def channels(self, ids: Sequence[str]) -> list[str] | Refused:
        """The channels by the names Daimon knows them by, or by their ids."""
        try:
            wanted = [normalize_channel_id(self.platform, each) for each in ids]
        except InvalidChannelId:
            return Refused(NOT_A_CHANNEL)
        async with self.sessions() as session:
            names = await get_channel_names(
                session, tenant_id=self.tenant_id, platform=self.platform, channel_ids=wanted
            )
        return [_words(names.get(each) or each) for each in dict.fromkeys(wanted)]

    async def holders(self, conn: ConnectionRow) -> str:
        """Who has the connection today: what a change to it changes for them."""
        async with self.sessions() as session:
            shares = await shares_of(session, conn)
            spaces = {
                id_: name
                for name, id_ in (await space_ids(session, tenant_id=conn.tenant_id)).named.items()
            }
        people = sum(s.audience == "person" for s in shares)
        who = ["everyone here"] if any(s.audience == "everyone" for s in shares) else []
        who += [f"the Space {_words(spaces.get(s.space_id, ''))}" for s in shares if s.space_id]
        who += [_count(people, "person", "people")] if people else []
        nobody = "nobody yet" if conn.added_by is None else "only the person who added it"
        return f"Who has it: {', '.join(who) or nobody}."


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


def _card(title: str, denied: str, lines: Sequence[str]) -> ConnectionCard:
    return ConnectionCard(title=title, note="\n".join(lines), denied=denied)


async def _change(on: _Reading, sent: _Change) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    powers = (sent.tools, sent.preapproved, sent.outside, sent.channels, sent.anywhere or None)
    if powers != (None,) * 5 and (refusal := power_refusal(on.actor, conn)) is not None:
        return refusal
    if (*powers, sent.paused) == (None,) * 6:
        return Refused(NOTHING_NAMED)
    if sent.anywhere and sent.channels is not None:
        return Refused(BOTH_WAYS)
    if sent.outside is not None and conn.kept_to_spaces:
        return Refused(manage.SPACES_ONLY)
    lines: list[str] = []
    if sent.tools is not None:
        async with on.sessions() as session:
            refusal = await manage.tools_refusal(session, on.identity, conn, sent.tools)
        if refusal is not None:
            return refusal
        for level, label in LEVEL.items():
            if names := [_words(name) for name in sorted(sent.tools) if sent.tools[name] == level]:
                lines.append(f"{label}: {', '.join(names)}.")
    if sent.preapproved is not None:
        lines.append(_PREAPPROVED if sent.preapproved else _NOT_PREAPPROVED)
    if sent.paused is not None:
        lines.append(
            "Nobody can use it until it is resumed." if sent.paused else "It can be used again."
        )
    if sent.outside is not None:
        everyone = sent.outside and await on.is_for_everyone(conn)
        lines.append(
            _OUTSIDE + _OUTSIDE_EVERYONE if everyone else _OUTSIDE if sent.outside else _NOT_OUTSIDE
        )
    if sent.anywhere:
        lines.append(_ANYWHERE)
    if sent.channels is not None:
        said = await on.channels(sent.channels)
        if isinstance(said, Refused):
            return said
        lines.append(f"It works only in: {', '.join(said)}." if said else _NO_CHANNEL)
    name = _name(conn.name)
    return _card(f"Change {name}?", f"{name} not changed", [*lines, await on.holders(conn)])


async def _remove(on: _Reading, sent: _Remove) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    if (refusal := manage.remove_refusal(on.actor, conn)) is not None:
        return refusal
    name = _name(conn.name)
    lines = ["It is deleted for everyone, with people's sign-ins to it.", await on.holders(conn)]
    return _card(f"Remove {name}?", f"{name} not removed", lines)


async def _share(on: _Reading, sent: _Share) -> ConnectionCard | Refused:
    conn = await on.managed(sent.connection)
    if isinstance(conn, Refused):
        return conn
    if conn.kept_to_spaces and (sent.people or sent.everyone):
        return Refused(manage.SPACES_ONLY)
    who = await on.audience(sent)
    if isinstance(who, Refused):
        return who
    name = _name(conn.name)
    lines = [f"With: {', '.join(who)}."]
    if conn.outside and sent.everyone:
        lines.append("People from outside can use it too, where they read.")
    return _card(f"Share {name}?", f"{name} not shared", lines)


async def _share_agent(on: _Reading, sent: _ShareAgent) -> ConnectionCard | Refused:
    agent = await on.agent(sent.agent, sent.expected_ma_agent_id)
    if isinstance(agent, Refused):
        return agent
    async with on.sessions() as session:
        refusal = await agent_share_refusal(session, on.tenant_id, agent)
    if refusal is not None:
        return Refused(refusal)
    who = await on.audience(sent)
    if isinstance(who, Refused):
        return who
    name = _name(agent_name_of(agent))
    return _card(
        f"Share the agent {name}?",
        f"{name} not shared",
        [f"With: {', '.join(who)}.", _FROM_A_CODING_TOOL],
    )


async def _pick_admins(on: _Reading, sent: _PickAdmins) -> ConnectionCard | Refused:
    if not on.actor.admin:
        return Refused(ADMIN_ONLY)
    if not sent.people:
        return Refused(WHICH_ADMINS)
    people = with_asker(sent.people, on.actor.person.platform_user_id)
    if not all(can_name(on.platform, person) for person in people):
        return Refused(UNREADABLE)
    label = MESSAGE_LABELS[sent.kind]
    says = "They stop getting these" if sent.stop else "They get these by private message"
    return _card(
        f"Change who gets messages about {label[:1].lower()}{label[1:]}?",
        f"{label}: not changed",
        [f"{says}: {', '.join(await on.people(people))}."],
    )


async def _written(on: _Reading, call: ToolCall) -> ConnectionCard | Refused:
    match call.tool_name:
        case "change_connection":
            return await _change(on, _Change.model_validate(call.input))
        case "remove_connection":
            return await _remove(on, _Remove.model_validate(call.input))
        case "share_connection":
            return await _share(on, _Share.model_validate(call.input))
        case "pick_message_admins":
            return await _pick_admins(on, _PickAdmins.model_validate(call.input))
        case "share_agent":
            return await _share_agent(on, _ShareAgent.model_validate(call.input))
        case _:
            return Refused(UNREADABLE)


async def manage_card(
    sessions: Sessions,
    identity: McpIdentitySettings,
    client: AsyncAnthropic | None,
    actor: Actor,
    call: ToolCall,
) -> ConnectionCard | Refused:
    """The card for one call of a tool that manages connections, for the person who asks, or
    why there is none. A connection they do not see gets the answer of one that is not there."""
    try:
        card = await _written(_Reading(sessions, identity, client, actor), call)
    except ValidationError:
        return Refused(UNREADABLE)
    if isinstance(card, ConnectionCard) and len(headline_words(card.note)) > CHANGE_VALUES_LIMIT:
        return Refused(TOO_LONG)
    return card


__all__ = ["CHOOSE", "NOTHING_NAMED", "NO_SPACE", "TOO_LONG", "WHICH_ADMINS", "manage_card"]
