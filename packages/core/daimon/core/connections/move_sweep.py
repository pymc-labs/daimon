"""Moving every agent's outside servers once an operator started it, and showing beforehand what
would move (`connections.move` moves one agent)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any, Final, Literal
from urllib.parse import urlsplit

import httpx
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.fernet import InvalidToken
from daimon.core.connections import declared, definitions, moved, review
from daimon.core.connections.calls import LISTING_LIMITS, CallDeps
from daimon.core.connections.could_ask import CouldAsk, who_could_ask
from daimon.core.connections.definitions import AgentGone, Server, outside_servers
from daimon.core.connections.model import Person, Refused, SignIn, ToolKind
from daimon.core.connections.move import (
    APPROVE_FOR,
    NotYet,
    Place,
    Saved,
    keep_data_servers,
    move_agent,
    read_saved,
    waits,
)
from daimon.core.connections.moved import over_https
from daimon.core.connections.upstream import NeedsSignIn, open_upstream
from daimon.core.db import allow_provider_transaction_idle
from daimon.core.defaults.ma_index import list_agents_by_tenants
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_oauth.discovery import (
    McpOAuthDiscoveryError,
    discover_authorization_server,
    probe_mcp_server,
)
from daimon.core.mcp_oauth.urls import McpUrlError
from daimon.core.mcp_tool_call import McpCallError, pinned_http_client
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens, identity, routines, watches, workflows
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.connections import ConnectionRow, Level
from daimon.core.stores.platform_names import get_channel_names
from daimon.core.stores.tenants import background_tenant_ids
from daimon.core.workflows.catalog import agent_key
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.preflight import default_agent_name
from daimon.core.workflows.spec import (
    ActionNode,
    AgentNode,
    ForEachNode,
    PollTrigger,
    WaitNode,
    parse_spec,
    slug,
)
from pydantic import JsonValue, ValidationError
from sqlalchemy import text

log = structlog.get_logger(__name__)

Need = Literal["https", "key"]
"""What an admin has to do: the server has no `https` address, or its key has to be entered."""

#: Between two agents of a sweep, so it never uses up what the provider allows a minute.
PACE_S: Final = 0.5
#: Servers listed at once by a sweep, how long one may take, and how many people's own listings
#: are read where each person signs in, as a server may word its tools for each.
_AT_ONCE: Final = 8
_LIST_FOR_S: Final = 60.0
_LISTERS: Final = 5
#: How long the start of the MCP service may wait for `open_data_servers`.
_OPEN_FOR_S: Final = 30.0


def _plain(url: str) -> bool:
    return urlsplit(url).scheme == "http"


@dataclass(frozen=True, slots=True)
class Look:
    """What asking a server for its tools found. `listed` is None where it did not answer, or
    nobody's sign-in could ask it; then `needs` says what an admin has to do, if anything."""

    listed: tuple[dict[str, JsonValue], ...] | None
    sign_in: SignIn
    needs: Need | None = None


async def _look(
    deps: CallDeps, conn: ConnectionRow, accounts: Sequence[uuid.UUID], *, plain: bool
) -> Look:
    """Ask the server for its tools, as the agent does, or as each of a few people signed in, as
    it may word them for each. `plain`: the definition had it on `http`."""
    askers: Sequence[Person | None] = [None]
    if conn.sign_in == "person":
        askers = await _people(deps, accounts[:_LISTERS])
    found: list[dict[str, JsonValue]] = []
    refused = answered = False
    for asker in askers:
        try:
            async with asyncio.timeout(_LIST_FOR_S), AsyncExitStack() as stack:
                opened = await open_upstream(
                    deps.upstream, asker, conn, stack=stack, limits=LISTING_LIMITS
                )
                if isinstance(opened, NeedsSignIn | Refused):
                    refused = True
                    continue
                tools = review.one_per_name(await opened.list_tools())
                found += review.with_instructions(tools, opened.instructions)
                answered = True
        except (McpCallError, TimeoutError, InvalidToken):
            return Look(None, conn.sign_in, "https" if plain else None)
    if answered:
        return Look(tuple(found), conn.sign_in)
    if conn.sign_in == "key" and conn.key_ciphertext is None:
        return Look(None, "key", "key")
    if conn.sign_in != "none" or not refused:
        return Look(None, conn.sign_in)
    if await _people_sign_in(deps, conn.url):
        return Look(None, "person")
    return Look(None, "key", "key")


async def _people(deps: CallDeps, accounts: Sequence[uuid.UUID]) -> list[Person]:
    people: list[Person] = []
    async with deps.upstream.sessions() as session:
        for account_id in accounts:
            row = await get_account_with_tenant(session, account_id=account_id)
            if row is not None and row.platform_user_id is not None:
                people.append(
                    Person(
                        row.tenant_id,
                        account_id,
                        row.platform,
                        row.platform_user_id,
                        row.external_id,
                    )
                )
    return people


async def _people_sign_in(deps: CallDeps, url: str) -> bool:
    """Whether the server that wants a sign-in is one people can sign in to themselves."""
    upstream = deps.upstream
    try:
        async with pinned_http_client(resolve=upstream.resolve, transport=upstream.wire) as http:
            probe = await probe_mcp_server(http, mcp_server_url=url)
            await discover_authorization_server(
                http, mcp_server_url=url, resource_metadata_url=probe.resource_metadata_url
            )
    except (McpOAuthDiscoveryError, McpUrlError, McpCallError, httpx.HTTPError):
        return False
    return True


async def list_moved(deps: CallDeps) -> bool:
    """Ask each moved server that gave no listing yet for its tools; `review.note_listing`
    keeps what each could do. Answers whether every server did."""
    now, sessions = deps.upstream.clock(), deps.upstream.sessions
    async with sessions() as session:
        left = await moves.unlisted(session, now=now)
    slots = asyncio.Semaphore(_AT_ONCE)

    async def one(tenant_id: uuid.UUID, connection_id: uuid.UUID) -> Look | None:
        async with slots:
            try:
                async with sessions() as session:
                    conn = await store.get_connection(
                        session, tenant_id=tenant_id, connection_id=connection_id
                    )
                    if conn is None:
                        return None
                    rows = await moves.list_moves(
                        session, tenant_id=tenant_id, connection_id=connection_id
                    )
                    holders = await connector_tokens.list_holders(
                        session, tenant_id=tenant_id, agent_id=conn.id, server_url=conn.url
                    )
                look = await _look(
                    deps,
                    conn,
                    [row.account_id for row in holders if row.account_id is not None],
                    plain=any(_plain(row.url) for row in rows),
                )
                async with sessions.begin() as session:
                    if look.sign_in != conn.sign_in:
                        await store.set_sign_in(
                            session,
                            tenant_id=tenant_id,
                            connection_id=connection_id,
                            sign_in=look.sign_in,
                        )
                        if look.sign_in == "person":  # nobody's own account is opened by the move
                            await store.set_outside(
                                session, tenant_id=tenant_id, connection_id=conn.id, outside=False
                            )
                            await store.set_only_in(
                                session, tenant_id=tenant_id, connection_id=conn.id, channels=None
                            )
                    if look.listed is not None:
                        await review.note_listing(session, conn, look.listed, now=now)
                if look.needs is not None:
                    log.warning(
                        "connection.move_needs",
                        connection_id=str(connection_id),
                        connection=conn.name,
                        needs=look.needs,
                    )
                return look
            except Exception:  # named boundary: one server must not stop the others
                log.warning(
                    "connection.move_listing_failed",
                    connection_id=str(connection_id),
                    exc_info=True,
                )
                return Look(None, "none")

    looks = await asyncio.gather(*(one(*each) for each in left))
    return all(look is None or look.listed is not None for look in looks)


async def open_data_servers(deps: CallDeps) -> None:
    """`keep_data_servers` where nothing did it yet, before the MCP service takes its first call: a
    release replaces that service minutes before the scheduler, and a tool would ask first that
    did not. Trouble leaves a workspace to the scheduler and never stops the start."""
    sessions = deps.upstream.sessions
    try:
        async with asyncio.timeout(_OPEN_FOR_S):
            async with sessions() as session:
                tenants = await moves.unopened(session)
            if not tenants:
                return
            found = await list_agents_by_tenants(
                deps.changes.client, tenant_ids=tenants, records=sessions
            )
            for tenant_id, agents in found.items():
                try:
                    await keep_data_servers(deps, tenant_id, agents)
                except Exception:  # named boundary: one workspace must not stop the others
                    log.warning(
                        "connection.data_servers_not_opened",
                        tenant_id=str(tenant_id),
                        exc_info=True,
                    )
    except Exception:  # named boundary: every other tool of the service works without it
        log.warning("connection.data_servers_not_opened", exc_info=True)


async def sweep(deps: CallDeps, *, pace_s: float = PACE_S) -> bool | None:
    """Move the servers of every agent of the workspaces that were started, then list them, and
    answer whether something of them is left. One process at a time does it: None where another
    one is at it. In a workspace that is held only the data servers go on, which this version
    reaches as connections alone.

    A workspace is closed once no agent of it is left, or its days are over: from then on nobody
    waits, and the tools of what is found in a definition take the defaults."""
    sessions, now = deps.upstream.sessions, deps.upstream.clock()
    if deps.settings.mcp.public_url is None:
        log.warning("connection.move_skipped", reason="DAIMON_MCP__PUBLIC_URL is not set")
        async with sessions() as session:
            return await moves.any_left(session, now=now)
    async with sessions() as lock, lock.begin():
        await allow_provider_transaction_idle(lock)
        alone = await lock.scalar(
            text(
                "SELECT pg_try_advisory_xact_lock("
                "hashtextextended(current_schema() || ':' || :key, 0))"
            ),
            {"key": "connections-move"},
        )
        if not alone:
            return None
        async with sessions() as session:
            tenants = list(await session.scalars(background_tenant_ids()))
        by_tenant = await list_agents_by_tenants(
            deps.changes.client, tenant_ids=tenants, records=sessions
        )
        any_left, waiting, over = False, dict[str, int](), list[uuid.UUID]()
        for tenant_id, agents in by_tenant.items():
            until, left = None, 1
            try:
                async with sessions() as session:
                    held = await moves.held(session, tenant_id=tenant_id)
                    until = await moves.open_until(session, tenant_id=tenant_id)
                await keep_data_servers(deps, tenant_id, agents)
                if held:
                    waiting[str(tenant_id)] = sum(
                        bool(outside_servers(agent, tenant_id, deps.settings)) for agent in agents
                    )
                    continue
                left = await _move_all(deps, tenant_id, agents, pace_s=pace_s)
            except Exception:  # named boundary: one workspace must not stop the others
                log.warning("connection.move_failed", tenant_id=str(tenant_id), exc_info=True)
            any_left = any_left or bool(left)
            if not left or (until is not None and until <= now):
                over.append(tenant_id)
        listed = await list_moved(deps)
        async with sessions.begin() as session:
            for tenant_id in over:
                await moves.close(session, tenant_id=tenant_id)
        if agents_waiting := {each: count for each, count in waiting.items() if count}:
            log.info(
                "connection.move_waits", agents=agents_waiting, start="daimon connections move"
            )
        return any_left or not listed


async def _move_all(
    deps: CallDeps,
    tenant_id: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    *,
    pace_s: float,
) -> int:
    """Move the agents of one workspace; how many failed or wait."""
    left = 0
    for agent in agents:
        if not outside_servers(agent, tenant_id, deps.settings):
            continue
        try:
            await move_agent(deps, tenant_id, str(agent.id))
        except NotYet:
            left += 1
        except Exception:  # named boundary: one agent must not stop the others
            log.warning("connection.move_failed", agent_id=str(agent.id), exc_info=True)
            left += 1
        await asyncio.sleep(pace_s)
    return left


@dataclass(frozen=True, slots=True)
class Planned:
    """What the move would do with one server, for `daimon connections move --dry-run`."""

    tenant_id: uuid.UUID
    agent_name: str
    server: str
    url: str
    sign_in: SignIn
    """How everyone gets in; `own` says that some people's own sign-ins move beside a key."""
    own: bool
    tools: tuple[tuple[str, ToolKind, Level], ...] | None
    """Each tool, read or change, and what it may do; None with no answer."""
    people: frozenset[str] | None
    """Who may use it, by platform user id: those who could ask the agent. None is everyone
    here; nobody where it cannot be told, so an admin shares it."""
    only_in: tuple[str, ...] | None
    """The channels it would be kept to where people from outside read, by name, or by id where
    Daimon knows none; None is anywhere, and then nobody from outside reads where it works."""
    left_out: tuple[str, ...]
    """The channels people from outside read where it answered before and another agent answers
    now, named as `only_in` is: it is not kept to them, and so does not work there."""
    waits: bool
    """The agent keeps it for now: who could ask the agent cannot be said yet."""
    sign_in_again: tuple[str, ...]
    """The people, by platform user id, whose sign-in only the provider holds."""
    needs: Need | None
    stops: tuple[str, ...]
    """The routines, watches and workflows that lose it: who they run for may not use it, or
    never signed in to it."""


async def plan(deps: CallDeps, tenants: Collection[uuid.UUID]) -> list[Planned]:
    """What `sweep` would move in these workspaces, one that is held as if started now. Changes
    nothing."""
    by_tenant = await list_agents_by_tenants(
        deps.changes.client, tenant_ids=tenants, records=deps.upstream.sessions
    )
    slots = asyncio.Semaphore(_AT_ONCE)

    now = deps.upstream.clock()

    async def one(tenant_id: uuid.UUID, agent_id: str) -> list[Planned]:
        async with slots:
            try:
                agent, servers = await definitions.read(deps, tenant_id, agent_id)
            except AgentGone:
                return []
            asked = await who_could_ask(deps, tenant_id, agent)
            async with deps.upstream.sessions() as session:
                held = await moves.held(session, tenant_id=tenant_id)
                until = await moves.open_until(session, tenant_id=tenant_id)
            wait = waits(asked, now + APPROVE_FOR if held else until, now)
            return [
                await _planned(deps, tenant_id, agent, server, asked, wait=wait)
                for server in servers
            ]

    found = await asyncio.gather(
        *(
            one(tenant_id, str(agent.id))
            for tenant_id, agents in by_tenant.items()
            for agent in agents
            if outside_servers(agent, tenant_id, deps.settings)
        )
    )
    return [each for planned in found for each in planned]


async def _stops(
    place: Place, agent: BetaManagedAgentsAgent, asked: CouldAsk, saved: Saved
) -> tuple[str, ...]:
    """What runs for someone who may not use the server once it moved, or never signed in to one
    where each person does (`connector_tokens`). An agent whose people cannot be told loses nothing
    yet."""
    if asked.people is not None and not asked.people:
        return ()
    tasks = await _tasks(place, agent)
    may = {
        row.account_id
        for row in await identity.list_principals_by_external_ids(
            place.session, tenant_id=place.tenant_id, external_ids=set(asked.people or ())
        )
        if row.platform == place.tenant.platform
    }
    signed_in = {*saved.lost, *(row.account_id for row in saved.holders)}
    return tuple(
        name
        for name, owner in tasks
        if owner is None
        or (asked.people is not None and owner not in may)
        or (saved.sign_in == "person" and owner not in signed_in)
    )


async def _tasks(place: Place, agent: BetaManagedAgentsAgent) -> list[tuple[str, uuid.UUID | None]]:
    """The routines, watches and workflows that run on the agent, each with whom it runs for."""
    session, tenant_id, agent_id = place.session, place.tenant_id, str(agent.id)
    found = await routines.list_routines_for_tenant(session, tenant_id=tenant_id)
    mine = [routine for routine in found if routine.agent_id == agent_id]
    owners = {
        each.external_id: each.account_id
        for each in await identity.list_principals_by_external_ids(
            session,
            tenant_id=tenant_id,
            external_ids={r.created_by_user_id for r in mine if r.created_by_user_id},
        )
        if each.platform == place.tenant.platform
    }
    tasks = [(r.name or r.agent_name, owners.get(r.created_by_user_id or "")) for r in mine]
    for each in await watches.list_tenant_watches(session, tenant_id=tenant_id, now=place.now):
        if each.watch.agent_id == agent_id:
            tasks.append(("A watch", each.watch.owner_account_id))
    default = slug(default_agent_name(place.settings))
    for flow in await workflows.list_workflows(session, tenant_id=tenant_id):
        live = flow.live_version and await workflows.get_version(
            session, tenant_id=tenant_id, workflow_id=flow.id, number=flow.live_version
        )
        if live and _runs_on(live.spec, agent_key(agent), default):
            tasks.append((flow.name, live.published_by_account_id))
    return tasks


def _runs_on(stored: dict[str, Any], key: str, default: str) -> bool:
    """Whether a step, a wait or a poll trigger of the workflow runs on the agent `key`."""
    try:
        spec = parse_spec(stored)
    except ValidationError:
        return False
    names: list[str | None] = [t.agent for t in spec.triggers or [] if isinstance(t, PollTrigger)]
    for node in spec.nodes.values():
        step = node.do if isinstance(node, ForEachNode) else node
        if isinstance(step, AgentNode | ActionNode):
            names.append(agent_of(spec, step))
        elif isinstance(step, WaitNode) and step.poll is not None:
            names.append(step.poll.agent)
    return key in {slug(name) if name else default for name in names}


async def _planned(
    deps: CallDeps,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    server: Server,
    asked: CouldAsk,
    *,
    wait: bool,
) -> Planned:
    ours = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id))
    async with deps.upstream.sessions() as session:
        saved = await read_saved(session, tenant_id, ours, server.url)
        place = await Place.read(session, deps, tenant_id, agent)
        says = place.said(server)
        lost = [
            (await get_account_with_tenant(session, account_id=account_id), account_id)
            for account_id in (saved.lost if saved.sign_in == "person" else ())
        ]
        stops = await _stops(place, agent, asked, saved)
        names = await get_channel_names(
            session,
            tenant_id=tenant_id,
            platform=place.tenant.platform,
            channel_ids=sorted((asked.only_in or frozenset()) | asked.left_out),
        )
    if server.declared is not None:  # only a call for a person can ask it
        look = Look(None, "signed")
    else:
        # As the agent holds it now: people's sign-ins are kept under the agent's own id.
        conn = ConnectionRow(
            id=ours,
            tenant_id=tenant_id,
            key=server.name,
            name=server.name,
            url=saved.holders[0].server_url if saved.holders else over_https(server.url),
            sign_in=saved.sign_in,
            signed_server=None,
            key_ciphertext=None if saved.key is None else saved.key.encrypted_token,
            paused=False,
            added_by=None,
            created_at=deps.upstream.clock(),
        )
        people = [row.account_id for row in saved.holders if row.account_id is not None]
        look = await _look(deps, conn, people, plain=_plain(server.url))
    tools: tuple[tuple[str, ToolKind, Level], ...] | None = None
    if look.listed is not None:
        tools = tuple(
            (note.name, note.kind, moved.level([says], note.name, review.hints_of(note.snapshot)))
            for note in review.tool_notes(review.one_per_name(look.listed))
        )
    # Spaces say who reaches a data server, and nobody could use one that wants a sign-in nobody
    # ever made.
    in_spaces = {kept.name for kept, *_ in declared.kinds_of(deps.settings.mcp_identity)}
    loses_nothing = server.declared in in_spaces or (
        look.sign_in == "person" and saved.sign_in != "person"
    )
    # Nobody's own account, and nothing that is kept to its Spaces, is kept to channels.
    signed = {each.name: each for each in deps.settings.mcp_identity.servers}
    never_kept = look.sign_in == "person" or (
        server.declared is not None
        and (server.declared in in_spaces or signed[server.declared].answers_per_person)
    )
    named = [names.get(channel) or channel for channel in asked.only_in or ()]
    left = [names.get(channel) or channel for channel in asked.left_out]
    return Planned(
        tenant_id=tenant_id,
        agent_name=agent.name,
        server=server.name,
        url=server.url,
        sign_in=look.sign_in,
        own=bool(saved.holders) and look.sign_in not in ("person", "signed"),
        tools=tools,
        people=asked.people,
        only_in=None
        if never_kept or not place.on_claude or asked.only_in is None
        else tuple(sorted(named)),
        left_out=() if never_kept or not place.on_claude else tuple(sorted(left)),
        waits=wait,
        sign_in_again=tuple(
            sorted((row and row.platform_user_id) or str(each) for row, each in lost)
        ),
        needs=look.needs,
        stops=() if loses_nothing else stops,
    )
