"""Outside servers in agents' definitions become connections given to those agents.

`move_agent` does it for one agent, in an order that is safe to stop after any step and to run
twice: one transaction makes the connections, copies the key and the sign-ins as they are stored
and notes what the definition held (`connection_moves`), and only then does the server leave the
definition. Nobody else sees, uses or manages a server because of it.

`move_sweep` runs it for every agent when Daimon starts. `before_turn` runs it for an agent that
still holds one when a turn begins, without asking the server anything. `undo` puts all of it back.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final
from urllib.parse import urlsplit

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.fernet import InvalidToken, MultiFernet
from daimon.core.agent_editing import ma_tool_to_param
from daimon.core.agent_mcp_credentials import agent_mcp_write_lock
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.agent_servers import definition_may_hold
from daimon.core.channel_backend import agent_native_provider
from daimon.core.config import Settings
from daimon.core.connections import moved, review
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.deps import build
from daimon.core.connections.requests import free_key, is_door
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.features.model_input import is_isolated
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_oauth.connector_tokens import REFRESH_LEASE
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent, update_agent
from daimon.core.owner_notices import OwnerNotice
from daimon.core.stores import (
    agent_mcp_credentials,
    agent_owners,
    agent_tool_rules,
    connection_agent_people,
    connector_tokens,
    mcp_oauth_flows,
    routines,
)
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import ConnectionAgentRow, ConnectionRow, SignIn
from daimon.core.stores.domain import AgentMcpCredentialRow, ConnectorTokenRow
from daimon.core.tool_safety import get_mcp_server_name_rejection
from daimon.core.web_roles_rules import is_admin, role_of_account
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: How long a server that does not answer has until an admin reviews its tools.
APPROVE_FOR: Final = timedelta(days=7)
_GONE: Final = (anthropic.NotFoundError,)


@dataclass(frozen=True, slots=True)
class Server:
    """An outside server as a definition holds it. `entry` is all of it, to put it back."""

    name: str
    url: str
    entry: dict[str, Any]


def outside_servers(agent: BetaManagedAgentsAgent, settings: Settings) -> list[Server]:
    """The servers that move out of the agent's definition. None where Daimon has no public
    address, as nothing could reach a connection there, nor for an isolated agent, which has
    none of Daimon's tools."""
    public = settings.mcp.public_url
    if public is None or is_isolated(agent):
        return []
    found: list[Server] = []
    for server in agent.mcp_servers:
        name, url = str(server.name), str(server.url)
        if definition_may_hold(url, settings) or _reserved(name, url, settings, str(public)):
            continue
        toolsets = [
            dict(ma_tool_to_param(tool))
            for tool in agent.tools
            if tool.type == "mcp_toolset" and tool.mcp_server_name == name
        ]
        entry: dict[str, Any] = {
            "server": server.model_dump(mode="json", exclude_none=True),
            "toolsets": toolsets,
            "trusted_hints": name in settings.tool_safety.trusted_annotations,
        }
        found.append(Server(name, url, entry))
    return found


def _reserved(name: str, url: str, settings: Settings, public_url: str) -> bool:
    """A name or address that is Daimon's or the operator's, though the definition holds it
    wrongly: Daimon's own server, a door, or a relay of a public address used before."""
    path = urlsplit(url).path.rstrip("/")
    return (
        get_mcp_server_name_rejection(name) is not None
        or get_reserved_mcp_rejection(server_name=name, url=url, public_url=public_url) is not None
        or is_door(settings.mcp_identity, public_url, name, url)
        or any(
            path == urlsplit(relay_url(public_url, server.name)).path
            for server in settings.mcp_identity.ordinary_servers
        )
    )


async def before_turn(
    agent: BetaManagedAgentsAgent,
    *,
    tenant_id: uuid.UUID,
    settings: Settings | None,
    sessions: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    fernet: MultiFernet | None,
    cache: ResolverCache | None = None,
) -> BetaManagedAgentsAgent:
    """The agent a turn begins on: moved first where its definition still holds an outside server.
    The server is not asked, so a slow one holds up no turn. What cannot be moved now stays as
    it is and the turn goes on."""
    if settings is None or not outside_servers(agent, settings):
        return agent
    agent_id = str(agent.id)
    deps = build(sessions=sessions, client=client, fernet=fernet, settings=settings)
    try:
        moved_agent = await move_agent(deps, tenant_id, agent_id)
    except Exception:  # named boundary: a move that fails must not cost the person their turn
        log.warning("connections.move_failed", agent_id=agent_id, exc_info=True)
        return agent
    if cache is not None:
        cache.agents.pop((tenant_id, agent_id), None)
    return moved_agent or agent


async def move_agent(
    deps: CallDeps, tenant_id: uuid.UUID, agent_id: str, *, again: bool = False
) -> BetaManagedAgentsAgent | None:
    """Move every outside server of one agent, and answer with the agent as it is then; None when
    it is gone. One that `undo` put back is moved again only with `again`."""
    sessions, client = deps.upstream.sessions, deps.changes.client
    scope = resource_scope(tenant_id=str(tenant_id))
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    try:
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
            agent = await retrieve_agent(client, agent_id, scope=scope, records=sessions)
            if agent.archived_at is not None:
                await store.forget_agent(session, tenant_id=tenant_id, agent_id=agent_id)
                return None
            servers = outside_servers(agent, deps.settings)
            if servers and not again:
                rows = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
                back = {row.name for row in rows if row.undone_at is not None}
                servers = [server for server in servers if server.name not in back]
            if not servers:
                return agent
            place = await Place.read(session, deps, tenant_id, agent)
            lost: dict[uuid.UUID, list[str]] = {}
            for server in servers:
                for person in await place.connect(server):
                    lost.setdefault(person, []).append(server.name)
            await _tell_routine_owners(session, tenant_id, agent_id, lost)
        updated = await _take_out(deps, tenant_id, agent_id, servers)
    except _GONE:
        async with sessions.begin() as session:
            await store.forget_agent(session, tenant_id=tenant_id, agent_id=agent_id)
        return None
    log.info("connections.moved", agent_id=agent_id, servers=len(servers))
    return updated


async def _take_out(
    deps: CallDeps, tenant_id: uuid.UUID, agent_id: str, servers: Sequence[Server]
) -> BetaManagedAgentsAgent:
    """Take the servers out of the definition: only those that are still as they were moved, as
    someone may have edited the agent since. An edited one is moved the next time."""
    wanted = {server.name: server for server in servers}
    sessions, client = deps.upstream.sessions, deps.changes.client
    scope = resource_scope(tenant_id=str(tenant_id))

    async def apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        out = {s.name for s in outside_servers(fresh, deps.settings) if wanted.get(s.name) == s}
        if not out:
            return fresh
        return await update_agent(
            client,
            str(fresh.id),
            version=fresh.version,
            payload=_definition(fresh, without=out),
            scope=scope,
            records=sessions,
        )

    return await update_agent_with_version_retry(
        client, agent_id, apply, scope=scope, records=sessions
    )


def _definition(
    agent: BetaManagedAgentsAgent, *, without: Collection[str], plus: Sequence[MoveRow] = ()
) -> dict[str, object]:
    """The agent's servers and tools, without some servers and with some put back."""
    return {
        "mcp_servers": [
            *(
                s.model_dump(mode="json", exclude_none=True)
                for s in agent.mcp_servers
                if s.name not in without
            ),
            *(row.entry["server"] for row in plus),
        ],
        "tools": [
            *(
                ma_tool_to_param(tool)
                for tool in agent.tools
                if tool.type != "mcp_toolset" or tool.mcp_server_name not in without
            ),
            *(toolset for row in plus for toolset in row.entry["toolsets"]),
        ],
    }


def over_https(url: str) -> str:
    """The address over `https`, the only kind a connection has."""
    parts = urlsplit(url)
    if parts.scheme != "http":
        return url
    return parts._replace(scheme="https", netloc=parts.netloc.removesuffix(":80")).geturl()


@dataclass(frozen=True, slots=True)
class Saved:
    """What is kept for one server of an agent. `holders` are the people's own sign-ins Daimon
    renews, `lost` the people whose sign-in only the provider holds, and `personal` whether
    anyone in the workspace ever signed in to the server themselves."""

    key: AgentMcpCredentialRow | None
    holders: tuple[ConnectorTokenRow, ...]
    lost: frozenset[uuid.UUID]
    personal: bool

    @property
    def sign_in(self) -> SignIn:
        if self.key is not None:
            return "key"
        return "person" if self.holders or self.personal else "none"


async def read_saved(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: uuid.UUID, url: str
) -> Saved:
    keys = await agent_mcp_credentials.list_credentials(
        session, tenant_id=tenant_id, agent_id=agent_id
    )
    holders = await connector_tokens.list_holders(
        session, tenant_id=tenant_id, agent_id=agent_id, server_url=url
    )
    grants = await mcp_oauth_flows.list_completed_grants(
        session, tenant_id=tenant_id, server_urls=[url]
    )
    signed_in = {grant.account_id for grant in grants if grant.agent_id == agent_id}
    return Saved(
        next((key for key in keys if same_mcp_url(key.mcp_server_url, url)), None),
        holders,
        frozenset(signed_in - {row.account_id for row in holders}),
        bool(grants),
    )


@dataclass(frozen=True, slots=True)
class Place:
    """One agent, inside the transaction that moves its servers."""

    session: AsyncSession
    tenant_id: uuid.UUID
    agent_id: str
    agent_name: str
    ours: uuid.UUID
    manager: uuid.UUID | None
    """Who managed the agent's servers and so manages the connections; None for the admins."""
    late: bool
    """Found after the workspace's first sweep: an admin reviews the tools."""
    on_claude: bool
    fernet: MultiFernet | None
    now: datetime

    @classmethod
    async def read(
        cls,
        session: AsyncSession,
        deps: CallDeps,
        tenant_id: uuid.UUID,
        agent: BetaManagedAgentsAgent,
    ) -> Place:
        agent_id, now = str(agent.id), deps.upstream.clock()
        ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
        manager = await agent_owners.owner_of(session, tenant_id, ours)
        if manager is not None:
            role = await role_of_account(
                session, tenant_id=tenant_id, account_id=manager, chat_admin=False
            )
            manager = None if role is not None and is_admin(role) else manager
        until = await moves.open_until(session, tenant_id=tenant_id)
        provider = await agent_native_provider(
            session, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent.name
        )
        return cls(
            session,
            tenant_id,
            agent_id,
            agent.name,
            ours,
            manager,
            until is None or until <= now,
            provider is None and not agent_id.startswith(DAIMON_ID_PREFIXES),
            deps.upstream.fernet,
            now,
        )

    async def connect(self, server: Server) -> frozenset[uuid.UUID]:
        """Give the agent the server as a connection, with its key and each person's sign-in, and
        note what the definition held. What an earlier run did is found and kept. Answers with
        the people who have to sign in again, once."""
        session, tenant_id, url = self.session, self.tenant_id, over_https(server.url)
        agent_id = self.agent_id
        saved = await read_saved(session, tenant_id, self.ours, server.url)
        what = moved.said(server.entry)
        given = {
            conn.id: (conn, row)
            for conn, row in await store.agent_connections(
                session, tenant_id=tenant_id, agent_id=agent_id
            )
        }
        rows = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
        before = next((row for row in rows if row.name == server.name), None)
        first, own = (
            None if before is None or each is None else given.get(each)
            for each in (before and before.connection_id, before and before.own_connection_id)
        )
        if before is not None and before.url != server.url:  # another server took the name
            await self._leave_to_admins(first, own)
            first = own = None
        elif (
            before is not None and first is not None and await self._parted(first[0], before, what)
        ):
            await store.ungive_agent(
                session, tenant_id=tenant_id, connection_id=first[0].id, agent_id=agent_id
            )
            del given[first[0].id]
            first = None
        news = before is None or before.undone_at is not None or before.entry != server.entry
        lost: frozenset[uuid.UUID] = frozenset()
        if first is None:
            conn, name = await self._first(server, url, saved, [row for _, row in given.values()])
            lost = saved.lost if conn.sign_in == "person" else lost
        else:
            conn, name = first[0], first[1].name
            if before is not None and news:
                await self._tighten(conn, before, saved, what)
        mine = None if own is None else own[0]
        if mine is None and saved.holders and conn.sign_in != "person":
            mine = await self._add(server.name, url, "person", None, what)
            await self._give(mine, name, what, own_first=True)
        await self._hand_over(mine or conn, saved.holders)
        if url != server.url:
            await agent_tool_rules.follow_server(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                server_name=server.name,
                old_url=server.url,
                new_url=url,
            )
        if news or first is None:
            await moves.save(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                agent_name=self.agent_name,
                name=server.name,
                url=server.url,
                entry=server.entry,
                connection_id=conn.id,
                own_connection_id=None if mine is None else mine.id,
                now=self.now,
            )
        return lost

    async def _first(
        self, server: Server, url: str, saved: Saved, held: Sequence[ConnectionAgentRow]
    ) -> tuple[ConnectionRow, str]:
        """The connection everyone who talks to the agent uses, and what the agent calls it: the
        manager's own one for the same server, key and tools, else a new one."""
        what, names = moved.said(server.entry), {row.name for row in held}
        name = free_key(server.name, names) if server.name in names else server.name
        conn = await self._twin(url, saved, what, {row.connection_id for row in held})
        if conn is None:
            conn = await self._add(server.name, url, saved.sign_in, saved.key, what)
        await self._give(conn, name, what)
        return conn, name

    async def _add(
        self,
        name: str,
        url: str,
        sign_in: SignIn,
        key: AgentMcpCredentialRow | None,
        what: moved.Said,
    ) -> ConnectionRow:
        changes, _ = moved.terms(what, late=self.late, asked=not self.on_claude)
        rows = await store.list_connections(self.session, tenant_id=self.tenant_id)
        taken = {row.key for row in rows}
        while True:
            free = free_key(name, taken)
            try:
                conn = await store.create_connection(
                    self.session,
                    tenant_id=self.tenant_id,
                    key=free,
                    name=name,
                    url=url,
                    sign_in=sign_in,
                    signed_server=None,
                    changes=changes,
                    added_by=self.manager,
                    for_agents=True,
                    approve_until=self.now if self.late else self.now + APPROVE_FOR,
                )
            except store.ConnectionTaken:  # by another agent's move, at this moment
                taken.add(free)
                continue
            if key is not None:
                await self._copy_key(conn, key)
            return conn

    async def _copy_key(self, conn: ConnectionRow, key: AgentMcpCredentialRow) -> None:
        await store.set_key(
            self.session,
            tenant_id=self.tenant_id,
            connection_id=conn.id,
            ciphertext=key.encrypted_token,
        )

    async def _give(
        self, conn: ConnectionRow, name: str, what: moved.Said, *, own_first: bool = False
    ) -> None:
        """Outsiders read what the agent does with it only where they do today: on Claude."""
        _, asks = moved.terms(what, late=self.late, asked=not self.on_claude)
        await store.give_agent(
            self.session,
            tenant_id=self.tenant_id,
            connection_id=conn.id,
            agent_id=self.agent_id,
            name=name,
            given_by=None,
            outside=self.on_claude,
            own_first=own_first,
            asks=asks,
        )

    async def _twin(
        self, url: str, saved: Saved, what: moved.Said, held: Collection[uuid.UUID]
    ) -> ConnectionRow | None:
        """A connection an earlier move made, that this agent can use too with nothing changing
        for anyone: same manager, server, key and tools, and as the move left it."""
        if self.late or saved.sign_in == "person":
            return None
        key = None if saved.key is None else saved.key.encrypted_token
        for conn in await store.list_connections(self.session, tenant_id=self.tenant_id):
            if (
                conn.for_agents
                and conn.id not in held
                and (conn.added_by, conn.url, conn.sign_in) == (self.manager, url, saved.sign_in)
                and conn.changes == "allowed"
                and not conn.paused
                and _same_key(self.fernet, conn.key_ciphertext, key)
                and await self._as_moved(conn, what)
            ):
                return conn
        return None

    async def _as_moved(self, conn: ConnectionRow, what: moved.Said) -> bool:
        """Nobody shared it or decided on a tool since, and it leaves the same tools on."""
        session, tenant_id = self.session, self.tenant_id
        shares = await store.list_shares(session, tenant_id=tenant_id)
        tools = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        rows = await moves.list_moves(session, tenant_id=tenant_id, connection_id=conn.id)
        return (
            all(share.connection_id != conn.id for share in shares)
            and all(tool.reviewed_by is None and tool.state != "waiting" for tool in tools)
            and bool(rows)
            and all(moved.same_tools(moved.said(row.entry), what) for row in rows)
        )

    async def _tighten(
        self, conn: ConnectionRow, before: MoveRow, saved: Saved, what: moved.Said
    ) -> None:
        """The server is in the definition again. What is turned off there now is off here too,
        and a key entered there since `undo` is the key."""
        session, tenant_id = self.session, self.tenant_id
        _, asks = moved.terms(what, late=self.late, asked=not self.on_claude)
        await store.set_agent_asks(
            session, tenant_id=tenant_id, connection_id=conn.id, agent_id=self.agent_id, asks=asks
        )
        rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        for name in {row.name for row in rows} - {review.INSTRUCTIONS}:
            if what.level(name) == "off":
                await store.set_tool(
                    session,
                    tenant_id=tenant_id,
                    connection_id=conn.id,
                    name=name,
                    state="off",
                    kind=None,
                    by=None,
                    now=self.now,
                )
        key, undone = saved.key, before.undone_at
        if key is not None and undone is not None and key.updated_at > undone:
            await self._copy_key(conn, key)

    async def _parted(self, conn: ConnectionRow, before: MoveRow, what: moved.Said) -> bool:
        """Whether this agent's tools now differ from those of other agents on the connection."""
        if moved.same_tools(moved.said(before.entry), what):
            return False
        held = await store.list_agents(
            self.session, tenant_id=self.tenant_id, connection_id=conn.id
        )
        return len(held) > 1

    async def _leave_to_admins(
        self, *pairs: tuple[ConnectionRow, ConnectionAgentRow] | None
    ) -> None:
        """What says which tools were off is about to be written over, so an admin decides."""
        for pair in pairs:
            if pair is not None:
                await store.end_approve_until(
                    self.session, tenant_id=self.tenant_id, connection_id=pair[0].id
                )

    async def _hand_over(self, conn: ConnectionRow, holders: Sequence[ConnectorTokenRow]) -> None:
        """Each person's sign-in, still sealed, and their yes to this agent using it."""
        for held in holders:
            if held.account_id is None:
                continue
            await connector_tokens.hand_over(
                self.session,
                token_id=held.id,
                agent_id=conn.id,
                server_url=conn.url,
                stale_before=self.now - REFRESH_LEASE,
                now=self.now,
            )
            await connection_agent_people.allow(
                self.session,
                tenant_id=self.tenant_id,
                connection_id=conn.id,
                agent_id=self.agent_id,
                account_id=held.account_id,
            )


async def _tell_routine_owners(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: str, lost: dict[uuid.UUID, list[str]]
) -> None:
    """One message to each person who has to sign in again and has a routine of this agent, as
    nobody is there to see the sign-in card when it runs. Everyone else gets the card."""
    if not lost:
        return
    names: dict[str, list[str]] = {}
    for account_id, servers in lost.items():
        account = await get_account_with_tenant(session, account_id=account_id)
        if account is not None and account.platform_user_id is not None:
            names[account.platform_user_id] = servers
    for routine in await routines.list_routines_for_tenant(session, tenant_id=tenant_id):
        owner = routine.created_by_user_id
        if not routine.enabled or routine.agent_id != agent_id or owner not in names:
            continue
        servers = " and ".join(names[owner])
        notice = OwnerNotice(
            title="Sign in again",
            body=f"{routine.agent_name} uses {servers} with your sign-in, and Daimon can no "
            f"longer renew it. Before the next run, ask {routine.agent_name} for something "
            f"from {servers} and sign in when it asks you to.",
        )
        await routines.queue_owner_notice(session, routine.id, asdict(notice), owner=owner)


@dataclass(frozen=True, slots=True)
class Undone:
    """What `undo` did for one agent: the servers back in its definition, those it left as
    another server has the name now, and those whose key was changed since the move. `failed`:
    nothing was done, and running it again may."""

    agent_name: str
    back: tuple[str, ...]
    left: tuple[str, ...]
    new_keys: tuple[str, ...]
    failed: bool = False


async def undo(deps: CallDeps, tenant_id: uuid.UUID) -> list[Undone]:
    """Put every moved server of a workspace back into its agent's definition, with each
    person's sign-in, for going back to a version that knows no connections of agents. The
    connections stay. Safe to repeat."""
    async with deps.upstream.sessions() as session:
        rows = await moves.list_moves(session, tenant_id=tenant_id)
    done: list[Undone] = []
    for agent_id, name in {r.agent_id: r.agent_name for r in rows if r.undone_at is None}.items():
        try:
            undone = await _undo_agent(deps, tenant_id, agent_id)
        except Exception:  # named boundary: one agent must not stop the others
            log.warning("connections.undo_failed", agent_id=agent_id, exc_info=True)
            undone = Undone(name, (), (), (), failed=True)
        if undone is not None:
            done.append(undone)
    return done


async def _undo_agent(deps: CallDeps, tenant_id: uuid.UUID, agent_id: str) -> Undone | None:
    sessions, client, now = deps.upstream.sessions, deps.changes.client, deps.upstream.clock()
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    scope = resource_scope(tenant_id=str(tenant_id))
    async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
        found = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
        rows = [row for row in found if row.undone_at is None]
        if not rows:
            return None
        left: set[str] = set()

        async def apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
            held = {server.name: str(server.url) for server in fresh.mcp_servers}
            left.clear()
            left.update(row.name for row in rows if held.get(row.name, row.url) != row.url)
            plus = [row for row in rows if row.name not in held]
            if not plus:
                return fresh
            payload = _definition(fresh, without=(), plus=plus)
            return await update_agent(
                client,
                str(fresh.id),
                version=fresh.version,
                payload=payload,
                scope=scope,
                records=sessions,
            )

        fernet = deps.upstream.fernet
        new_keys = [row.name for row in rows if await _hand_back(session, fernet, ours, row, now)]
        try:
            await update_agent_with_version_retry(
                client, agent_id, apply, scope=scope, records=sessions
            )
        except _GONE:
            return None
        names = [row.name for row in rows]
        await moves.mark_undone(
            session, tenant_id=tenant_id, agent_id=agent_id, names=names, now=now
        )
    back = tuple(row.name for row in rows if row.name not in left)
    return Undone(rows[-1].agent_name, back, tuple(sorted(left)), tuple(new_keys))


async def _hand_back(
    session: AsyncSession,
    fernet: MultiFernet | None,
    ours: uuid.UUID,
    row: MoveRow,
    now: datetime,
) -> bool:
    """Give the agent its people's sign-ins and rules back; whether the key was changed since."""
    for connection_id in {row.connection_id, row.own_connection_id} - {None}:
        assert connection_id is not None, "None was taken out"
        ids = {"tenant_id": row.tenant_id, "connection_id": connection_id}
        conn = await store.get_connection(session, **ids)
        if conn is None:
            continue
        for held in await connector_tokens.list_holders(
            session, tenant_id=row.tenant_id, agent_id=conn.id, server_url=conn.url
        ):
            if held.account_id is None:
                continue
            yes = await connection_agent_people.allowed(
                session,
                tenant_id=row.tenant_id,
                agent_id=row.agent_id,
                account_id=held.account_id,
            )
            if connection_id not in yes:
                continue
            await connector_tokens.hand_over(
                session,
                token_id=held.id,
                agent_id=ours,
                server_url=row.url,
                stale_before=now - REFRESH_LEASE,
                now=now,
            )
    if (url := over_https(row.url)) != row.url:
        await agent_tool_rules.follow_server(
            session,
            tenant_id=row.tenant_id,
            agent_id=row.agent_id,
            server_name=row.name,
            old_url=url,
            new_url=row.url,
        )
    if row.connection_id is None:
        return False
    conn = await store.get_connection(
        session, tenant_id=row.tenant_id, connection_id=row.connection_id
    )
    if conn is None or conn.sign_in != "key":
        return False
    saved = await read_saved(session, row.tenant_id, ours, row.url)
    key = None if saved.key is None else saved.key.encrypted_token
    return not _same_key(fernet, conn.key_ciphertext, key)


def _same_key(fernet: MultiFernet | None, one: bytes | None, other: bytes | None) -> bool:
    """Whether two saved keys are one. They are opened in memory only."""
    if one is None or other is None or one == other:
        return one == other
    if fernet is None:
        return False
    try:
        return decrypt_token(fernet, one) == decrypt_token(fernet, other)
    except InvalidToken:
        return False
