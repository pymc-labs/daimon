"""Outside servers in agents' definitions become connections of the people who can ask those agents.

`move_agent` does it for one agent, in an order that is safe to stop after any step and to run
twice: one transaction makes the connections, copies the key and the sign-ins as they are stored,
shares them, writes the yeses that keep things working and notes what the definition held
(`connection_moves`), and only then does the server leave the definition. Nobody reaches a server
because of it whose agent they could not ask that day (`could_ask`). While that cannot be said
yet, and the workspace's days for it are not over, an agent keeps its servers (`NotYet`).

A new version moves nothing by itself: the workspaces it finds are held (`tenants.servers_held`)
and their agents go on as before, until an operator who read what would move starts it with
`daimon connections move`. Then `move_sweep` runs it for every agent, and `before_turn` for one that
still holds a server when a turn begins, without asking the server anything. `undo` puts all of it
back and holds the workspace again.

**Goes with the next release.** An install passes through this one and starts the move, so by then
no definition holds an outside server and no agent waits (`tenants.servers_held` is false and
`tenants.servers_open_until` empty everywhere):

- the move: this module, `move_sweep`, `move_runs`, `could_ask`, `definitions` and `move_notices`
  with `chat_cards.follow_connection_requests`' last line, the calls of `before_turn` (chat turns,
  runs with no chat, `agent_chat`, `daimon sessions`), the scheduler's `server_move`, the command
  `daimon connections move` with its docs, and `testing.room_readers`;
- the question who may use a moved server: `chat_cards._used_by` and all that reads `moved` in a
  request's payload, once no such request is open;
- the tools as they were: `review._approve_as_found` and `connections.approve_until`, with
  `moved.said`, `Safety`, `level`, `same_terms` and `rules_for`;
- the turns that were running that day: `moved.still_served` and `Connector.moved_to`;
- those two columns, and of `connection_moves` all but the names below.

**Stays:** the name an agent had for a server, which its instructions, rules and steps still say.
`agent_use` and `agent_servers` read it for a turn (`moved.handles`, `signed_in`), `agent_safety`
for a rule, `moved.taken_keys` for the key of another connection, and `turn.run` to ask before a
message only about what the agent had. To drop these reads, keep the name on its own as what one
agent calls one connection, and write each rule under the connection's key. Neither can be had
from the tables there are, so `connection_moves` holds it until then.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from functools import partial
from typing import Final

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.fernet import InvalidToken, MultiFernet
from daimon.core.agent_mcp_credentials import agent_mcp_write_lock
from daimon.core.channel_backend import agent_native_provider
from daimon.core.config import Settings, SignedIdentityServer
from daimon.core.connections import declared, definitions, move_runs, moved, review
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.could_ask import CouldAsk, who_could_ask
from daimon.core.connections.definitions import Server, is_record, outside_servers
from daimon.core.connections.deps import build
from daimon.core.connections.model import free_key, own_account
from daimon.core.connections.moved import Safety, over_https, rules_for
from daimon.core.connections.review import strictest
from daimon.core.github_credentials import decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.mcp_oauth.connector_tokens import REFRESH_LEASE
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.owner_notices import OwnerNotice
from daimon.core.stores import (
    agent_mcp_credentials,
    agent_owners,
    agent_tool_rules,
    connection_consents,
    connector_tokens,
    identity,
    mcp_oauth_flows,
    routines,
)
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.connection_moves import MoveRow
from daimon.core.stores.connections import (
    ConnectionRow,
    ConnectionToolRow,
    ShareRow,
    ShareState,
    SignIn,
)
from daimon.core.stores.domain import AgentMcpCredentialRow, ConnectorTokenRow, TenantRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import (
    SERVER_SEPARATOR,
    ResolvedAgentToolRule,
    stricter_agent_tool_rule,
)
from daimon.core.web_roles_rules import is_admin, role_of_account
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: How long a server that does not answer has until an admin reviews its tools.
APPROVE_FOR: Final = timedelta(days=7)
_ASK: Final = ResolvedAgentToolRule(rule="ask")


class NotYet(Exception):
    """Who could ask the agent cannot be said yet, and may be before the workspace's days are over
    (`tenants.servers_open_until`). Nothing was done."""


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
    """The agent a turn begins on: moved first where its definition still holds an outside server
    and the move was started. The server is not asked, so a slow one holds up no turn. What cannot
    be moved now stays as it is and the turn goes on."""
    if settings is None or not outside_servers(agent, tenant_id, settings):
        return agent
    agent_id = str(agent.id)
    deps = build(sessions=sessions, client=client, fernet=fernet, settings=settings)
    try:
        moved_agent = await move_agent(deps, tenant_id, agent_id)
    except NotYet:
        return agent
    except Exception:  # named boundary: a move that fails must not cost the person their turn
        log.warning("connection.move_failed", agent_id=agent_id, exc_info=True)
        return agent
    if cache is not None:
        cache.agents.pop((tenant_id, agent_id), None)
    return moved_agent or agent


async def move_agent(
    deps: CallDeps, tenant_id: uuid.UUID, agent_id: str
) -> BetaManagedAgentsAgent | None:
    """Move every outside server of one agent, and answer with the agent as it is then; None when
    it is gone, or its workspace is held. Raises `NotYet`."""
    sessions = deps.upstream.sessions
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    async with sessions() as session:
        if await moves.held(session, tenant_id=tenant_id):
            return None
        until = await moves.open_until(session, tenant_id=tenant_id)
    try:
        # Read before the lock, which holds a database connection this may need too.
        agent, servers = await definitions.read(deps, tenant_id, agent_id)
        if not servers:
            return agent
        asked = await who_could_ask(deps, tenant_id, agent)
        if waits(asked, until, deps.upstream.clock()):
            raise NotYet
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
            # Orders what two agents' moves make of one server, and an `undo`: it came between, or
            # waits and then finds what is written here.
            await lock_access_policy(session, tenant_id=tenant_id)
            if await moves.held(session, tenant_id=tenant_id):
                return agent
            place = await Place.read(session, deps, tenant_id, agent)
            place = await place.asked_by(asked, agent)
            lost: dict[uuid.UUID, list[str]] = {}
            for server in servers:
                for person in await place.connect(server):
                    lost.setdefault(person, []).append(server.name)
            await _tell_routine_owners(session, tenant_id, agent_id, lost)

        def still_there(_: BetaManagedAgentsAgent, now: list[Server]) -> definitions.Change:
            """Only those as they were moved: one edited since is moved the next time."""
            return {server.name for server in now if server in servers}, ()

        updated = await definitions.change(deps, tenant_id, agent_id, still_there)
        # The provider is asked outside the lock, so an `undo` may have come between: its servers
        # go back.
        names = {server.name for server in servers}
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
            rows = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
        if undone := [row for row in rows if row.undone_at is not None and row.name in names]:
            updated = await definitions.change(
                deps, tenant_id, agent_id, partial(_put_back, undone)
            )
    except definitions.AgentGone:
        return None
    log.info("connection.moved", agent_id=agent_id, servers=len(servers))
    return updated


def waits(asked: CouldAsk, until: datetime | None, now: datetime) -> bool:
    """Whether the move of an agent is put off: only a workspace still open at `until` waits."""
    return not asked.ready and until is not None and now < until


async def keep_data_servers(
    deps: CallDeps, tenant_id: uuid.UUID, agents: Sequence[BetaManagedAgentsAgent]
) -> None:
    """The data servers of a workspace are connections already, and their Spaces say who reaches
    them. For each agent their declaration lists, the tools of the day of the first sweep are let
    in as they are, and its routines, watches and workflows keep them."""
    async with deps.upstream.sessions.begin() as session:
        await lock_access_policy(session, tenant_id=tenant_id)
        found = {
            conn.signed_server: conn
            for conn in await store.list_connections(session, tenant_id=tenant_id)
            if conn.signed_server is not None and not conn.withdrawn
        }
        for server, reads, changes in declared.kinds_of(deps.settings.mcp_identity):
            if (conn := found.get(server.name)) is None:
                continue
            rows = await moves.list_moves(session, tenant_id=tenant_id, connection_id=conn.id)
            kept = {row.agent_id for row in rows}
            for agent in agents:
                # A data server's list takes names only.
                listed = server.lists_agent(name=agent.name, agent_id=None)
                if listed and str(agent.id) not in kept:
                    place = await Place.read(session, deps, tenant_id, agent)
                    if not place.late:
                        await place.keep(server, reads, changes, conn, agent)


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
class Askers:
    """`CouldAsk`, by account."""

    people: frozenset[uuid.UUID] | None
    """None is everyone here; nobody where it cannot be told, so an admin picks."""
    channels: Mapping[str, frozenset[uuid.UUID] | None]
    guest_channels: frozenset[str]
    outside: bool
    tasks: Sequence[move_runs.Task]


@dataclass(frozen=True, slots=True)
class Place:
    """One agent, inside the transaction that moves its servers."""

    session: AsyncSession
    settings: Settings
    tenant: TenantRow
    agent_id: str
    agent_name: str
    ours: uuid.UUID
    manager: uuid.UUID | None
    """Who managed the agent's servers and so manages the connections; None for the admins."""
    late: bool
    """Found once the workspace was closed (`move_sweep.sweep`): an admin reviews the tools."""
    on_claude: bool
    rules: Sequence[agent_tool_rules.AgentToolRule]
    fernet: MultiFernet | None
    now: datetime
    askers: Askers = Askers(frozenset(), {}, frozenset(), False, ())

    @property
    def tenant_id(self) -> uuid.UUID:
        return self.tenant.id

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
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None, "an agent's workspace"
        manager = await agent_owners.owner_of(session, tenant_id, ours)
        if manager is not None:
            role = await role_of_account(
                session, tenant_id=tenant_id, account_id=manager, chat_admin=False
            )
            manager = None if role is None or is_admin(role) else manager
        late = await moves.open_until(
            session, tenant_id=tenant_id
        ) is None and not await moves.held(session, tenant_id=tenant_id)
        provider = await agent_native_provider(
            session, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent.name
        )
        return cls(
            session,
            deps.settings,
            tenant,
            agent_id,
            agent.name,
            ours,
            manager,
            late,
            provider is None and not is_record(agent_id),
            await agent_tool_rules.list_rules(session, tenant_id=tenant_id, agent_id=agent_id),
            deps.upstream.fernet,
            now,
        )

    async def asked_by(self, asked: CouldAsk, agent: BetaManagedAgentsAgent) -> Place:
        """The same with the people who could ask the agent. The agent's owner manages what they
        could use through it; the admins do otherwise."""
        everyone = set(asked.people or ())
        for readers in asked.channels.values():
            everyone |= readers or frozenset[str]()
        known = {
            row.external_id: row.account_id
            for row in await identity.list_principals_by_external_ids(
                self.session, tenant_id=self.tenant_id, external_ids=everyone
            )
            if row.platform == self.tenant.platform
        }
        for user_id in sorted(everyone - known.keys()):
            made = await identity.get_or_create_platform_principal(
                self.session,
                tenant_id=self.tenant_id,
                platform=self.tenant.platform,
                external_id=user_id,
            )
            known[user_id] = made.account_id

        def accounts(people: frozenset[str] | None) -> frozenset[uuid.UUID] | None:
            return None if people is None else frozenset(known[each] for each in people)

        people = accounts(asked.people)
        tasks = await move_runs.tasks_of(
            self.session, self.settings, self.tenant, agent, now=self.now
        )
        return replace(
            self,
            manager=self.manager if people is None or self.manager in people else None,
            askers=Askers(
                people,
                {channel: accounts(readers) for channel, readers in asked.channels.items()},
                asked.guest_channels if self.on_claude else frozenset(),
                asked.outside and self.on_claude,
                tasks,
            ),
        )

    def said(self, server: Server) -> MoveRow:
        """What decides about the server's tools now, as the move notes it."""
        safety = self.settings.tool_safety
        return MoveRow(
            tenant_id=self.tenant_id,
            agent_id=self.agent_id,
            name=server.name,
            agent_name=self.agent_name,
            url=server.url,
            entry=server.entry,
            safety=Safety(
                asked=not self.on_claude,
                hints=server.name in safety.trusted_annotations,
                policy=safety,
                rules=rules_for(self.rules, server.name, server.url),
            ).model_dump(mode="json"),
            connection_id=None,
            own_connection_id=None,
            moved_at=self.now,
        )

    async def connect(self, server: Server) -> frozenset[uuid.UUID]:
        """Make the server a connection of the people who could ask the agent, with its key and
        each person's sign-in, and note what the definition held. What an earlier run did is
        found and kept. Answers with the people who have to sign in again, once."""
        session, tenant_id = self.session, self.tenant_id
        saved = await read_saved(session, tenant_id, self.ours, server.url)
        rows = await moves.list_moves(session, tenant_id=tenant_id, agent_id=self.agent_id)
        before, says = next((r for r in rows if r.name == server.name), None), self.said(server)
        conn = await self._get(before and before.connection_id)
        mine = await self._get(before and before.own_connection_id)
        if before is not None and before.url != server.url:  # another server took the name
            await self._leave_to_admins(conn, mine)
            conn = mine = None
        elif before is not None and conn is not None and await self._parted(conn, before, says):
            conn = None
        # Back in the definition after `undo`: its people get it again.
        again = before is not None and before.undone_at is not None
        new = {"conn": conn is None or again, "mine": mine is None or again}
        found, lost = conn, frozenset[uuid.UUID]()
        if conn is None:
            conn = await self._first(server, saved, says, {row.connection_id for row in rows})
            lost = saved.lost if conn.sign_in == "person" else lost
        if mine is None and saved.holders and conn.sign_in not in ("person", "signed"):
            url = over_https(server.url)
            mine = await self._twin(url, "person", None, says, frozenset()) or await self._add(
                f"{server.name} (own sign-in)", url, "person", None
            )
        now = says.model_copy(
            update={
                "connection_id": conn.id,
                "own_connection_id": mine and mine.id,
                "stopped": [] if conn.sign_in == "person" else self._stopped(),
            }
        )
        if again or before is None or _unlike(before, now):
            await moves.save(session, now)
        if found is not None and before is not None:
            await self._new_key(conn, before, saved)
        for each, share in ((conn, new["conn"]), (mine, new["mine"])):
            if each is not None:
                holds = each.sign_in == "person"
                await self._hand_over(each, saved.holders if holds else (), share=share)
                await self._relevel(each, loosen=found is None and not self.late)
        if conn.url != server.url:
            await agent_tool_rules.follow_server(
                session,
                tenant_id=tenant_id,
                agent_id=self.agent_id,
                server_name=server.name,
                old_url=server.url,
                new_url=conn.url,
            )
        return lost

    async def keep(
        self,
        server: SignedIdentityServer,
        reads: Collection[str],
        changes: Collection[str],
        conn: ConnectionRow,
        agent: BetaManagedAgentsAgent,
    ) -> None:
        """`keep_data_servers`, for one of them."""
        says = self.said(Server(server.name, server.url, {}))
        safety = Safety.model_validate(says.safety)
        only_read = {f"{server.name}{SERVER_SEPARATOR}{tool}": "read" for tool in reads}
        effects = {**safety.policy.effects, **only_read}
        policy = safety.policy.model_copy(update={"effects": effects})
        # What the declaration calls a change asks first, whatever its name says and also where
        # tool safety is off. A stricter rule of the agent's stays.
        rules = dict(safety.rules)
        for tool in changes:
            if (rule := stricter_agent_tool_rule(rules.get(tool), _ASK)) is not None:
                rules[tool] = rule
        safety = safety.model_copy(update={"policy": policy, "asked": False, "rules": rules})
        noted = {"entry": None, "connection_id": conn.id, "safety": safety.model_dump(mode="json")}
        await moves.save(self.session, says.model_copy(update=noted))
        await self._let_in(conn)
        tasks = await move_runs.tasks_of(
            self.session, self.settings, self.tenant, agent, now=self.now
        )
        await move_runs.allow(self.session, self.tenant_id, self.agent_id, tasks, conn.id, None)

    async def _get(self, connection_id: uuid.UUID | None) -> ConnectionRow | None:
        if connection_id is None:
            return None
        return await store.get_connection(
            self.session, tenant_id=self.tenant_id, connection_id=connection_id
        )

    async def _first(
        self,
        server: Server,
        saved: Saved,
        says: MoveRow,
        held: Collection[uuid.UUID | None],
    ) -> ConnectionRow:
        """The connection everyone who could ask the agent uses: the operator's own, one that an
        earlier move made where nothing differs, else a new one."""
        if server.declared is not None:
            conns = await store.list_connections(self.session, tenant_id=self.tenant_id)
            [conn] = [conn for conn in conns if conn.signed_server == server.declared]
            await self._let_in(conn)
            return conn
        url = over_https(server.url)
        return await self._twin(url, saved.sign_in, saved.key, says, held) or await self._add(
            server.name, url, saved.sign_in, saved.key
        )

    async def _let_in(self, conn: ConnectionRow) -> None:
        """The first listing of an operator's server that no admin looked at is approved as it
        is, as agents use it today."""
        if not self.late and not conn.reviewed and conn.approve_until is None:
            await store.set_approve_until(
                self.session,
                tenant_id=self.tenant_id,
                connection_id=conn.id,
                until=self.now + APPROVE_FOR,
            )

    async def _add(
        self, name: str, url: str, sign_in: SignIn, key: AgentMcpCredentialRow | None
    ) -> ConnectionRow:
        """A new connection, called as the server was; with the agent's name where agents had
        several servers of that name."""
        taken = await moved.taken_keys(self.session, self.tenant_id)
        rows = await store.list_connections(self.session, tenant_id=self.tenant_id)
        if free_key(name, ()) in {row.key for row in rows}:
            name = f"{name} ({self.agent_name})"
        else:
            taken.discard(free_key(name, ()))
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
                    added_by=self.manager,
                    approve_until=self.now if self.late else self.now + APPROVE_FOR,
                )
            except store.ConnectionTaken:  # by a person, at this moment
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

    async def _twin(
        self,
        url: str,
        sign_in: SignIn,
        saved: AgentMcpCredentialRow | None,
        says: MoveRow,
        held: Collection[uuid.UUID | None],
    ) -> ConnectionRow | None:
        """A connection an earlier move made that is this one too: the same server and key, for
        the same people, with every tool the same, and as the move left it. Where people sign in
        themselves only the server has to be the same. Two managers leave it to the admins."""
        session, tenant_id = self.session, self.tenant_id
        if self.late:
            return None
        key = None if saved is None else saved.encrypted_token
        shares = await store.list_shares(session, tenant_id=tenant_id)
        for conn in await store.list_connections(session, tenant_id=tenant_id):
            if conn.id in held or conn.paused or (conn.url, conn.sign_in) != (url, sign_in):
                continue
            rows = await moves.list_moves(session, tenant_id=tenant_id, connection_id=conn.id)
            tools = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
            if not rows or any(tool.reviewed_by is not None for tool in tools):
                continue
            theirs = [share for share in shares if share.connection_id == conn.id]
            if any(share.requested_by or share.decided_by for share in theirs):
                continue
            has = {share.person_id for share in theirs if share.state == "approved"}
            same = (
                has == ({None} if self.askers.people is None else self.askers.people)
                and _same_key(self.fernet, conn.key_ciphertext, key)
                and all(moved.same_terms(row, says) for row in rows)
            )
            if same or sign_in == "person":
                if conn.added_by != self.manager:
                    await store.leave_to_admins(session, tenant_id=tenant_id, connection_id=conn.id)
                return conn
        return None

    async def _relevel(self, conn: ConnectionRow, *, loosen: bool) -> None:
        """Tools that are listed already, by what every agent's server said of them now. What an
        admin decided, and all that would loosen where that is not asked, only gets stricter."""
        tenant_id = self.tenant_id
        rows = await moves.list_moves(self.session, tenant_id=tenant_id, connection_id=conn.id)
        listed: dict[str, list[ConnectionToolRow]] = {}
        for tool in await store.list_tools(
            self.session, tenant_id=tenant_id, connection_id=conn.id
        ):
            if tool.level is not None and tool.name != review.INSTRUCTIONS:
                listed.setdefault(tool.name, []).append(tool)
        for name, tools in listed.items():
            had = strictest(tool.level for tool in tools if tool.level is not None)
            level = strictest(
                moved.level(rows, name, review.hints_of(tool.snapshot)) for tool in tools
            )
            if not loosen or any(tool.reviewed_by is not None for tool in tools):
                level = strictest([level, had])
            if level != had:
                await store.set_tool(
                    self.session,
                    tenant_id=tenant_id,
                    connection_id=conn.id,
                    name=name,
                    level=level,
                    by=None,
                    now=self.now,
                )

    async def _new_key(self, conn: ConnectionRow, before: MoveRow, saved: Saved) -> None:
        """A key entered at the agent since `undo` is the key."""
        key, undone = saved.key, before.undone_at
        if key is not None and undone is not None and key.updated_at > undone:
            await self._copy_key(conn, key)

    async def _parted(self, conn: ConnectionRow, before: MoveRow, says: MoveRow) -> bool:
        """Whether this agent's tools now differ from those of other agents on the connection."""
        if conn.sign_in in ("person", "signed") or moved.same_terms(before, says):
            return False
        rows = await moves.list_moves(self.session, tenant_id=self.tenant_id, connection_id=conn.id)
        return any(row.agent_id != self.agent_id for row in rows)

    async def _leave_to_admins(self, *found: ConnectionRow | None) -> None:
        """What says which tools were off is about to be written over, so an admin decides."""
        for conn in found:
            if conn is not None:
                await store.end_approve_until(
                    self.session, tenant_id=self.tenant_id, connection_id=conn.id
                )

    async def _hand_over(
        self, conn: ConnectionRow, holders: Sequence[ConnectorTokenRow], *, share: bool
    ) -> None:
        """Each person's sign-in, still sealed: of two of one person the newest stays. Then, where
        `share`, who may use the connection and the yeses that keep what works working."""
        signed_in: set[uuid.UUID] = set()
        for held in holders:
            if held.account_id is None:
                continue
            signed_in.add(held.account_id)
            has = await connector_tokens.get_connector_token(
                self.session,
                tenant_id=self.tenant_id,
                account_id=held.account_id,
                agent_id=conn.id,
                server_url=conn.url,
            )
            if has is not None and has.updated_at > held.updated_at:
                continue
            await connector_tokens.hand_over(
                self.session,
                token_id=held.id,
                agent_id=conn.id,
                server_url=conn.url,
                stale_before=self.now - REFRESH_LEASE,
                now=self.now,
            )
        if conn.kept_to_spaces:
            return
        if share:
            await self._share(conn)
        if share or signed_in:
            await self._allow(conn, signed_in)

    async def _share(self, conn: ConnectionRow) -> None:
        """One share to everyone here, or one to each person; where nobody can tell who they are,
        a share that an admin has to approve."""
        people = self.askers.people

        async def share(person: uuid.UUID | None, state: ShareState) -> ShareRow:
            return await store.add_share(
                self.session,
                tenant_id=self.tenant_id,
                connection_id=conn.id,
                audience="everyone" if person is None else "person",
                person_id=person,
                state=state,
                requested_by=None,
            )

        for person in sorted(people or ()):
            await share(person, "approved")
        if people is None:
            await share(None, "approved")
        elif not people and (asked := await share(None, "pending")).state == "pending":
            await queue.open_request(
                self.session,
                tenant_id=self.tenant_id,
                connection_id=conn.id,
                kind="share",
                share_id=asked.id,
                payload={"moved": True},
                requested_by=None,
            )
        if self.askers.outside and not own_account(conn):
            await store.set_outside(
                self.session, tenant_id=self.tenant_id, connection_id=conn.id, outside=True
            )

    def _stopped(self) -> list[str]:
        """What runs for someone who may not use a connection that everyone who asks may."""
        people = self.askers.people
        if people is not None and not people:  # told by the card that asks an admin who may
            return []
        return [
            task.name
            for task in self.askers.tasks
            if task.owner is None or (people is not None and task.owner not in people)
        ]

    async def _allow(self, conn: ConnectionRow, signed_in: Collection[uuid.UUID]) -> None:
        """The channel yeses of an agent kept to channels, for its people and with no person for
        those from outside, each known person's for their private chats, and the standing yes of
        its routines, watches and workflows. What uses a person's own sign-in is allowed only for
        who had one."""
        own, askers = conn.sign_in == "person", self.askers

        async def allow(channel: str, account_id: uuid.UUID | None) -> None:
            key = ConsentKey(
                self.tenant_id, account_id, self.agent_id, self.tenant.platform, channel, "channel"
            )
            await connection_consents.allow(self.session, key, conn.id)

        for channel, readers in askers.channels.items():
            people = readers or ()
            if own:
                people = signed_in if readers is None else readers & set(signed_in)
            for account_id in sorted(people):
                await allow(channel, account_id)
        if not own_account(conn):
            for channel in sorted(askers.guest_channels):
                await allow(channel, None)
        # A yes opens nothing its person does not reach, so it also waits for the admin's pick.
        owners = signed_in if own else askers.people or None
        for account_id in sorted(owners or ()):
            key = connection_consents.private_key(
                tenant_id=self.tenant_id, account_id=account_id, agent_id=self.agent_id
            )
            await connection_consents.allow(self.session, key, conn.id)
        await move_runs.allow(
            self.session, self.tenant_id, self.agent_id, askers.tasks, conn.id, owners
        )


def _unlike(before: MoveRow, now: MoveRow) -> bool:
    ignored = {"moved_at", "stopped", "needs", "told_at", "agent_name"}
    return before.model_dump(exclude=ignored) != now.model_dump(exclude=ignored)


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
    person's sign-in, for going back to a version that knows no connections of agents, and hold
    the workspace, so nothing moves again by itself. The connections stay. Safe to repeat."""
    async with deps.upstream.sessions.begin() as session:
        await moves.hold(session, tenant_id=tenant_id)
        rows = await moves.list_moves(session, tenant_id=tenant_id)
    done: list[Undone] = []
    for agent_id, name in {r.agent_id: r.agent_name for r in rows if _in_place(r)}.items():
        try:
            undone = await _undo_agent(deps, tenant_id, agent_id)
        except Exception:  # named boundary: one agent must not stop the others
            log.warning("connection.undo_failed", agent_id=agent_id, exc_info=True)
            undone = Undone(name, (), (), (), failed=True)
        if undone is not None:
            done.append(undone)
    return done


def _in_place(row: MoveRow) -> bool:
    """Moved out of a definition, and not put back."""
    return row.undone_at is None and row.entry is not None


async def _undo_agent(deps: CallDeps, tenant_id: uuid.UUID, agent_id: str) -> Undone | None:
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    # The provider is asked under the lock here, as the move does not: marked first, an agent would
    # lose the server to a crash.
    # An agent gone at the provider rolls all of it back, so no sign-in goes to it. It has nothing
    # to put back: its rows are then marked undone in a transaction of their own.
    try:
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
            found = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
            rows = [row for row in found if _in_place(row)]
            if not rows:
                return None
            left: set[str] = set()

            def put_back(fresh: BetaManagedAgentsAgent, now: list[Server]) -> definitions.Change:
                held = {server.name: str(server.url) for server in fresh.mcp_servers}
                left.clear()
                left.update(row.name for row in rows if held.get(row.name, row.url) != row.url)
                return _put_back(rows, fresh, now)

            fernet = deps.upstream.fernet
            new_keys = [
                row.name for row in rows if await _hand_back(session, fernet, ours, row, now)
            ]
            await definitions.change(deps, tenant_id, agent_id, put_back)
            await _mark_undone(session, tenant_id, agent_id, rows, now)
    except definitions.AgentGone:
        async with agent_mcp_write_lock(sessions, tenant_id=tenant_id, agent_id=ours) as session:
            found = await moves.list_moves(session, tenant_id=tenant_id, agent_id=agent_id)
            rows = [row for row in found if _in_place(row)]
            await _mark_undone(session, tenant_id, agent_id, rows, now)
        return None
    back = tuple(row.name for row in rows if row.name not in left)
    return Undone(rows[-1].agent_name, back, tuple(sorted(left)), tuple(new_keys))


def _put_back(
    rows: Sequence[MoveRow], fresh: BetaManagedAgentsAgent, _: list[Server]
) -> definitions.Change:
    """The servers of `rows` the definition does not hold, as they were."""
    held = {server.name for server in fresh.mcp_servers}
    return (), [row.entry for row in rows if row.entry and row.name not in held]


async def _mark_undone(
    session: AsyncSession, tenant_id: uuid.UUID, agent_id: str, rows: list[MoveRow], now: datetime
) -> None:
    """Mark an agent's rows undone, then end what the move shared where none is left."""
    await moves.mark_undone(
        session, tenant_id=tenant_id, agent_id=agent_id, names=[row.name for row in rows], now=now
    )
    for connection_id in {c for r in rows for c in (r.connection_id, r.own_connection_id)}:
        if connection_id is not None:
            await _take_back(session, tenant_id, connection_id)


async def _take_back(session: AsyncSession, tenant_id: uuid.UUID, connection_id: uuid.UUID) -> None:
    """End what the move shared, once every agent has the server back. What a person asked for
    or an admin approved stays."""
    rows = await moves.list_moves(session, tenant_id=tenant_id, connection_id=connection_id)
    if any(row.undone_at is None for row in rows):
        return
    for share in await store.list_shares(session, tenant_id=tenant_id):
        if share.connection_id == connection_id and not (share.requested_by or share.decided_by):
            await store.drop_share(session, tenant_id=tenant_id, share_id=share.id)
    await store.set_outside(
        session, tenant_id=tenant_id, connection_id=connection_id, outside=False
    )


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
            await connector_tokens.hand_over(
                session,
                token_id=held.id,
                agent_id=ours,
                server_url=row.url,
                stale_before=now - REFRESH_LEASE,
                now=now,
            )
    conn = row.connection_id and await store.get_connection(
        session, tenant_id=row.tenant_id, connection_id=row.connection_id
    )
    if not conn:
        return False
    if conn.url != row.url:
        await agent_tool_rules.follow_server(
            session,
            tenant_id=row.tenant_id,
            agent_id=row.agent_id,
            server_name=row.name,
            old_url=conn.url,
            new_url=row.url,
        )
    if conn.sign_in != "key":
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
