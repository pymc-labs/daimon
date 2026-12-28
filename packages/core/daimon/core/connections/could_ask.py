"""Who could ask an agent on the day its servers become connections (`connections.move`).

Read from the rules that let a turn start and from what the chat platform says that day: the
channels the agent is kept to, the roles that may ask it, and the workspace's own list. Only
people on the team count. What cannot be read to its end is never guessed: the agent keeps its
servers for the days the move has, and then an admin picks.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Protocol
from urllib.parse import quote

import httpx
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy, agent_invoker_roles, is_invoker_allowed
from daimon.core.agent_pins import agent_pin_names
from daimon.core.channel_audience import connection_audience
from daimon.core.channel_post_check import (
    SLACK_API,
    PlatformUnreadable,
    as_dict,
    as_dicts,
    response_json,
    slack_token,
)
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_GUILD,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_can_view,
)
from daimon.core.config import TeamsSettings
from daimon.core.connections.calls import CallDeps
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.member_reloads import MemberState
from daimon.core.permissions import (
    WEB_PLACE_ID,
    AgentPermissions,
    agent_permissions,
    channel_permissions,
    run_refusal,
)
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import turn_outcomes, workspace_members
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.accounts import list_platform_user_ids
from daimon.core.stores.audience_facts import settle_facts
from daimon.core.stores.discord_raw_facts import RawFacts, raw_facts_in
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.platform_names import get_channel_row
from daimon.core.stores.scoped_config_read import list_propagations_for_tenant
from daimon.core.stores.tenants import get_tenant
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.teams_destination import BOT_SCOPE
from daimon.core.teams_graph import app_token
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: How long the platform may take to say who reads the channels, all in all.
_FOR_S: Final = 15.0
_PAGES: Final = 50
_THREADS: Final = frozenset({10, 11, 12})
_PRIVATE_THREAD: Final = 12
_TEAMS_THREAD: Final = ";messageid="


class NotRead(Exception):
    """Who reads a channel, or holds a role, cannot be said now."""


@dataclass(frozen=True, slots=True)
class CouldAsk:
    """`people` (platform user ids) could ask the agent; None is everyone here. `ready` False
    says that this may still change: something could not be read, and then `people` is nobody, or
    the member list that "everyone here" is read from was never loaded. `channels` are those the
    agent is kept to, each with the people who read it (None: everyone here). Where people from
    outside read one of the channels it goes on in (`outside`), what it uses stays in `only_in`:
    those it is kept to, or, where it can be asked anywhere, those it answered in before and is
    the one that answers today, team channels too; None is anywhere. `left_out` are channels
    people from outside read where it answered and another agent answers now: they are not in
    `only_in`. They ask it themselves in `guest_channels`."""

    people: frozenset[str] | None = None
    ready: bool = True
    channels: Mapping[str, frozenset[str] | None] = field(
        default_factory=dict[str, frozenset[str] | None]
    )
    guest_channels: frozenset[str] = frozenset()
    outside: bool = False
    only_in: frozenset[str] | None = None
    left_out: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class _Room:
    """A place a rule can name: a channel, or a thread in the channel `parent`."""

    id: str
    parent: str | None = None
    category: str | None = None
    public_thread: bool = False

    @property
    def channel(self) -> str:
        return self.parent or self.id


class _Chat(Protocol):
    """What one platform says about the workspace. Each raises `NotRead` for what it cannot."""

    async def room(self, place_id: str) -> _Room: ...

    async def team(self) -> Mapping[str, MemberState]:
        """Everyone on the team, by platform user id."""
        ...

    async def readers(self, room: _Room) -> frozenset[str] | None:
        """Who on the team reads the room; None where all of it can."""
        ...


async def who_could_ask(
    deps: CallDeps, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> CouldAsk:
    try:
        async with (
            asyncio.timeout(_FOR_S),
            httpx.AsyncClient(transport=deps.upstream.wire, timeout=10) as http,
        ):
            return await _read(deps, http, tenant_id, agent)
    except (
        NotRead,
        PlatformUnreadable,
        AccessPolicyUnreadable,
        httpx.HTTPError,
        TimeoutError,
        ValueError,
    ) as err:
        log.warning(
            "connection.askers_read_failed", agent_id=str(agent.id), error=f"{type(err).__name__}"
        )
        return CouldAsk(frozenset(), ready=False)


async def _read(
    deps: CallDeps, http: httpx.AsyncClient, tenant_id: uuid.UUID, agent: BetaManagedAgentsAgent
) -> CouldAsk:
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id, report_shadow=False)
        if tenant is None:
            raise NotRead("no workspace")
        ready = await _list_loaded(session, tenant, policy)
    names = agent_pin_names(agent.name, agent.metadata)
    rights, roles = agent_permissions(policy, names), agent_invoker_roles(policy, names)
    limited = bool(roles or policy.invoker_user_ids or policy.invoker_role_ids)
    chat = _chat_of(deps, http, tenant, policy, now)
    rooms: list[_Room] = []
    channels: dict[str, frozenset[str] | None] = {}
    people: frozenset[str] | None = None
    # A rule that names the web app lets anyone here ask there; one's home is never the web app.
    kept = rights.home is not None or rights.keeps_off_web
    if kept:
        named = {place for rule in rights.runs_in for place in rule} - {WEB_PLACE_ID}
        rooms = [
            room for place in sorted(named) if _runs(policy, rights, room := await chat.room(place))
        ]
        people = frozenset()
        for room in rooms:
            readers = await chat.readers(room)
            had = channels.get(room.channel, frozenset())
            channels[room.channel] = None if readers is None or had is None else had | readers
            people = None if readers is None or people is None else people | readers
        if people is not None and rights.home is None:  # an admin may ask it anywhere
            async with sessions() as session:
                people |= await _admins(session, tenant)
    if limited:
        team = await chat.team()
        people = _within_limits(policy, roles, team, team.keys() if people is None else people)
    left_out: frozenset[str] = frozenset()
    async with sessions() as session:
        if not kept:
            answered = [
                room
                for room in await _answered_in(session, tenant, str(agent.id))
                if _runs(policy, rights, room)
            ]
            # Where another agent answers now, an old answer opens nothing: the channel may be
            # another client's.
            default = parse_deployment_default(deps.settings.defaults_root)
            rooms = await _still_answering(session, tenant, answered, names, default)
            left_out = await _with_outsiders(
                session, tenant, [room for room in answered if room not in rooms]
            )
        outsiders = await _with_outsiders(session, tenant, rooms)
    return CouldAsk(
        people,
        ready,
        channels={
            channel: readers if people is None else people if readers is None else readers & people
            for channel, readers in channels.items()
        },
        guest_channels=outsiders if kept and not limited else frozenset(),
        outside=bool(outsiders),
        only_in=frozenset(room.channel for room in rooms) if outsiders else None,
        left_out=left_out,
    )


def _runs(policy: TenantAccessPolicy, rights: AgentPermissions, room: _Room) -> bool:
    """Whether a member's turn starts there with this agent."""
    here = channel_permissions(
        policy, channel_id=room.id, parent_channel_id=room.parent, category_id=room.category
    )
    return here.writers != "none" and run_refusal(rights, here) is None


def _within_limits(
    policy: TenantAccessPolicy,
    roles: Sequence[Collection[str]],
    team: Mapping[str, MemberState],
    people: Collection[str],
) -> frozenset[str]:
    """Those of `people` whom the agent's role limits and the workspace's own list let ask."""
    found: set[str] = set()
    for user_id in people:
        state = team.get(user_id)
        if state is None:
            continue
        if state.role_ids is None and (roles or policy.invoker_role_ids):
            raise NotRead("roles are not recorded")
        held = state.role_ids or ()
        if all(set(held) & set(wanted) for wanted in roles) and is_invoker_allowed(
            policy,
            external_user_id=user_id,
            is_admin=state.is_admin,
            role_ids=held,
            verified_membership=True,
        ):
            found.add(user_id)
    return frozenset(found)


async def _list_loaded(
    session: AsyncSession, tenant: TenantRow, policy: TenantAccessPolicy
) -> bool:
    """Whether the member list was loaded once, with what tells the team apart in it: until then
    "everyone here" reaches nobody (`access.on_the_team`)."""
    synced = bool(await workspace_members.list_synced(session, tenant_ids=[tenant.id]))
    match tenant.platform:
        case "slack":
            states = await workspace_members.list_states(session, tenant_id=tenant.id)
            return synced and all(state.is_guest is not None for state in states.values())
        case "teams":  # never loaded in full: people who are in no team are not in it
            states = await workspace_members.list_states(session, tenant_id=tenant.id)
            return any(state.is_guest is not None for state in states.values())
        case "discord":
            return synced or not policy.internal_role_ids
        case _:
            return True


async def _admins(session: AsyncSession, tenant: TenantRow) -> frozenset[str]:
    """The admins. Teams' member list names none, so there it is who has the stored role."""
    if tenant.platform == "teams":
        return frozenset(
            await list_platform_user_ids(
                session, tenant_id=tenant.id, platform="teams", limit=None, admins=True
            )
        )
    states = await workspace_members.list_states(session, tenant_id=tenant.id)
    return frozenset(user_id for user_id, state in states.items() if state.is_admin)


async def _answered_in(session: AsyncSession, tenant: TenantRow, agent_id: str) -> list[_Room]:
    """The channels the agent answered somebody in, as far back as turns are kept."""
    ours = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id)
    rooms: list[_Room] = []
    for channel_id in await turn_outcomes.list_channels_answered_in(
        session,
        tenant_id=tenant.id,
        platform=tenant.platform,
        agent_ids=(agent_id, str(ours)),
    ):
        row = await get_channel_row(
            session, tenant_id=tenant.id, platform=tenant.platform, channel_id=channel_id
        )
        # In Teams the parent is a team, which no rule names.
        category = row.parent_id if row and tenant.platform == "discord" else None
        rooms.append(_Room(channel_id, category=category))
    return rooms


async def _still_answering(
    session: AsyncSession,
    tenant: TenantRow,
    rooms: Sequence[_Room],
    names: Collection[str | None],
    default: DeploymentDefault,
) -> list[_Room]:
    """The rooms where the agent, by any of its names, is the one that answers today."""
    workspace, channels = await list_propagations_for_tenant(session, tenant_id=tenant.id)
    rows = {row.channel_id: row for row in channels}
    from daimon.core.stores.answering import answering
    from daimon.core.who_answers import Answers, Place, Setup

    wanted = {name for name in names if name}
    found: list[_Room] = []
    for room in rooms:
        channel = rows.get(room.channel)
        answer = await answering(
            session,
            tenant_id=tenant.id,
            place=Place("room", tenant.platform, room.channel),
            person=None,
            setup=Setup(
                room_agent=channel.agent_name
                if channel is not None and channel.mode == "agent"
                else None,
                workspace_agent=workspace.agent_name
                if workspace is not None and workspace.mode == "agent"
                else None,
                deployment_agent=default.agent_name,
            ),
        )
        if isinstance(answer, Answers) and answer.agent_name in wanted:
            found.append(room)
    return found


async def _with_outsiders(
    session: AsyncSession, tenant: TenantRow, rooms: Sequence[_Room]
) -> frozenset[str]:
    """The channels of `rooms` that people from outside read. One whose readers cannot be told yet
    (`NotRead`) puts the whole read off, so a move never goes by part of the channels."""
    found = set[str]()
    for room in rooms:
        audience = await connection_audience(
            session,
            tenant_id=tenant.id,
            platform=tenant.platform,
            channel_id=room.channel,
            thread_id=room.id if room.parent else None,
            public_thread=room.public_thread,
        )
        if audience.contained and not audience.known:
            raise NotRead("who reads a channel is not known yet")  # the move waits
        if audience.contained:
            found.add(room.channel)
    return frozenset(found)


def _chat_of(
    deps: CallDeps,
    http: httpx.AsyncClient,
    tenant: TenantRow,
    policy: TenantAccessPolicy,
    now: datetime,
) -> _Chat:
    match tenant.platform:
        case "discord":
            return _Discord(deps.upstream.sessions, tenant.id, policy.internal_role_ids, now)
        case "slack":
            return _Slack(deps, http, tenant)
        case "teams":
            return _Teams(deps, http, tenant, deps.settings.teams)
        case _:
            return _Listed(deps, http, tenant)


@dataclass
class _Discord:
    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    internal: Collection[str]
    now: datetime
    _facts: RawFacts | None = None

    async def facts(self) -> RawFacts:
        if self._facts is None:
            async with self.sessions() as session:
                await settle_facts(session, tenant_id=self.tenant_id)
                stored = await raw_facts_in(session, self.tenant_id)
            if stored is None or not stored.usable(self.now):
                raise NotRead("the server's facts are not fresh")
            self._facts = stored.facts
        return self._facts

    async def room(self, place_id: str) -> _Room:
        channels = {channel.id: channel for channel in (await self.facts()).channels}
        if (found := channels.get(place_id)) is None:
            raise NotRead("a channel is not listed")
        if found.type not in _THREADS:
            return _Room(found.id, category=found.parent_id)
        parent = channels.get(found.parent_id or "")
        if found.type == _PRIVATE_THREAD or parent is None:
            raise NotRead("who is in a private thread is not listed")
        return _Room(found.id, parent.id, parent.parent_id, public_thread=True)

    async def _members(self) -> dict[str, tuple[DiscordMember, int]]:
        facts = await self.facts()
        found: dict[str, tuple[DiscordMember, int]] = {}
        for member in facts.members:
            if member.is_bot or (self.internal and not set(self.internal) & set(member.role_ids)):
                continue
            who = DiscordMember(member.id, frozenset(member.role_ids), member.id == facts.owner_id)
            base = discord_base_permissions(
                who, guild_id=facts.guild_id, role_permissions=facts.roles
            )
            found[member.id] = (who, base)
        return found

    async def team(self) -> Mapping[str, MemberState]:
        manages = DISCORD_ADMINISTRATOR | DISCORD_MANAGE_GUILD
        return {
            user_id: MemberState(who.is_owner or bool(base & manages), tuple(who.role_ids))
            for user_id, (who, base) in (await self._members()).items()
        }

    async def readers(self, room: _Room) -> frozenset[str] | None:
        facts, members = await self.facts(), await self._members()
        [channel] = [channel for channel in facts.channels if channel.id == room.channel]
        overwrites = [
            DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
            for o in channel.overwrites
        ]
        found = frozenset(
            user_id
            for user_id, (who, base) in members.items()
            if discord_can_view(
                who, guild_id=facts.guild_id, base_permissions=base, overwrites=overwrites
            )
        )
        return None if found == members.keys() else found


@dataclass
class _Listed:
    """A platform whose member list Daimon keeps (`workspace_members`)."""

    deps: CallDeps
    http: httpx.AsyncClient
    tenant: TenantRow

    async def room(self, place_id: str) -> _Room:
        raise NotRead("no channels")

    async def readers(self, room: _Room) -> frozenset[str] | None:
        raise NotRead("no channels")

    async def team(self) -> Mapping[str, MemberState]:
        async with self.deps.upstream.sessions() as session:
            if not await workspace_members.list_synced(session, tenant_ids=[self.tenant.id]):
                raise NotRead("the member list was never loaded in full")
            return await workspace_members.list_states(session, tenant_id=self.tenant.id)


@dataclass
class _Slack(_Listed):
    async def room(self, place_id: str) -> _Room:
        channel, _, thread = place_id.partition(":")
        return _Room(place_id, channel) if thread else _Room(channel)

    async def team(self) -> Mapping[str, MemberState]:
        states = await super().team()
        if any(state.is_guest is None for state in states.values()):
            raise NotRead("guests are not recorded")
        return {user_id: state for user_id, state in states.items() if not state.is_guest}

    async def readers(self, room: _Room) -> frozenset[str] | None:
        info = await self._get("conversations.info", channel=room.channel)
        if as_dict(info.get("channel")).get("is_private") is False:
            return None
        team, found, cursor = await self.team(), set[str](), ""
        for _ in range(_PAGES):
            body = await self._get(
                "conversations.members", channel=room.channel, limit="1000", cursor=cursor
            )
            members = body.get("members")
            if not isinstance(members, list):
                raise NotRead("no member list")
            found |= {str(member) for member in members}  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]  # JSON
            cursor = str(as_dict(body.get("response_metadata") or {}).get("next_cursor") or "")
            if not cursor:
                return frozenset(found & team.keys())
        raise NotRead("too many pages")

    async def _get(self, method: str, **params: str) -> dict[str, object]:
        upstream = self.deps.upstream
        token = await slack_token(upstream.sessions, upstream.fernet, self.tenant.external_id)
        body = as_dict(
            response_json(
                await self.http.get(
                    f"{SLACK_API}/{method}",
                    params=params,
                    headers={"Authorization": f"Bearer {token}"},
                )
            )
        )
        if body.get("ok") is not True:
            raise NotRead(f"{method} was refused")
        return body


@dataclass
class _Teams(_Listed):
    settings: TeamsSettings | None

    async def team(self) -> Mapping[str, MemberState]:
        """Those in a team or a private chat with the bot, whom Teams calls no guest."""
        async with self.deps.upstream.sessions() as session:
            states = await workspace_members.list_states(session, tenant_id=self.tenant.id)
            admins = await _admins(session, self.tenant)
        found = {
            user_id: replace(state, is_admin=user_id in admins)
            for user_id, state in states.items()
            if state.is_guest is False
        }
        if not found:
            raise NotRead("nobody is listed yet")
        return found

    async def room(self, place_id: str) -> _Room:
        channel, _, thread = place_id.partition(_TEAMS_THREAD)
        return _Room(place_id, channel) if thread else _Room(channel)

    async def readers(self, room: _Room) -> frozenset[str] | None:
        """A channel's own list: Teams names no channel that everyone here can open."""
        if (own := self.settings) is None:
            raise NotRead("the app is not set up")
        bot = await app_token(
            self.http,
            scope=BOT_SCOPE,
            tenant_id=own.tenant_id,
            client_id=own.client_id,
            client_secret=own.client_secret.get_secret_value(),
        )()
        at = f"{SERVICE_URL}/v3/conversations/{quote(room.channel, safe=':@')}/pagedmembers"
        found, token = set[str](), ""
        for _ in range(_PAGES):
            page = as_dict(
                response_json(
                    await self.http.get(
                        at,
                        params={"pageSize": "500"}
                        | ({"continuationToken": token} if token else {}),
                        headers={"Authorization": f"Bearer {bot}"},
                    )
                )
            )
            if not isinstance(page.get("members"), list):
                raise NotRead("no member list")
            for member in as_dicts(page.get("members")):
                home = member.get("tenantId")
                if not member.get("aadObjectId"):
                    raise NotRead("a member has no id")
                guest = str(member.get("userRole") or "").lower() in ("guest", "anonymous")
                if (home is None or home == own.tenant_id) and not guest:
                    found.add(str(member["aadObjectId"]))
            token = str(page.get("continuationToken") or "")
            if not token:
                return frozenset(found)
        raise NotRead("too many pages")


__all__ = ["CouldAsk", "NotRead", "who_could_ask"]
