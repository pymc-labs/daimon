"""The connections an operator declares, in `DAIMON_MCP_IDENTITY__SERVERS`.

Each signed server that asks for it (`connection`), and each data server (`door`), is one
connection in every workspace it names. Nobody added it, so the admins manage it; what they
decide about it lives in its row, and so do the two properties the rules read
(`answers_per_person`, `kept_to_spaces`). The rest is read from the declaration when it is
needed: its address, and which tools always need a person's yes. A server the settings name no
more is `withdrawn`: its row keeps what was decided, and nobody reaches it.
"""

from __future__ import annotations

import re
import unicodedata
import uuid
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from itertools import product
from typing import Final, Literal

import structlog
from daimon.core.config import DoorServer, McpIdentitySettings, Settings, SignedIdentityServer
from daimon.core.connections.model import Level, free_key, lists_per_person
from daimon.core.connections.moved import taken_keys
from daimon.core.connections.review import INSTRUCTIONS, Listed, level_of, strictest
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.door_selection import (
    CallWhere,
    ToolFit,
    has_own_card,
    operator_permits_door_read,
    tool_fit,
    unsupported_hosted_run_personal_google,
)
from daimon.core.errors import StoreError
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import same_receiver_endpoint
from daimon.core.stores import agent_tool_rules, connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow
from daimon.core.stores.tenants import get_tenant, tenant_by_workspace
from daimon.core.tool_safety import (
    CompanyServer,
    DeclaredPolicy,
    StepUse,
    ToolSafetyPolicy,
    operator_denied_key,
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_NEEDS_A_YES: Final = frozenset({"needs_a_person", "file_edit"})
"""The kinds of tool that never run without a person's yes, whatever level an admin gives."""


def every(identity: McpIdentitySettings) -> list[SignedIdentityServer]:
    """Every server the operator declared, a connection or not."""
    return [*identity.doors, *identity.ordinary_servers]


def _signed(identity: McpIdentitySettings) -> list[SignedIdentityServer]:
    return [*identity.doors, *(s for s in identity.ordinary_servers if s.auth == "signed")]


def servers(identity: McpIdentitySettings) -> list[SignedIdentityServer]:
    """The declared servers that are connections."""
    return [s for s in _signed(identity) if s.connection or isinstance(s, DoorServer)]


def server_of(identity: McpIdentitySettings, conn: ConnectionRow) -> SignedIdentityServer | None:
    """The declaration behind a signed connection; None where the settings have none."""
    return next((s for s in servers(identity) if s.name == conn.signed_server), None)


def serving(
    identity: McpIdentitySettings, conn: ConnectionRow, workspace: str
) -> SignedIdentityServer | None:
    """The declaration behind a signed connection while it names this `platform:id` workspace; a row
    outlives that until the next `refresh`."""
    server = server_of(identity, conn)
    here = server is not None and not conn.withdrawn and workspace in (server.workspaces or ())
    return server if here else None


def _door_of(identity: McpIdentitySettings, conn: ConnectionRow) -> DoorServer | None:
    """The declaration behind a signed connection when it describes the server's tools."""
    server = server_of(identity, conn)
    return server if isinstance(server, DoorServer) else None


def _kept_to_spaces(server: SignedIdentityServer) -> bool:
    return isinstance(server, DoorServer)


def kinds_of(
    identity: McpIdentitySettings,
) -> list[tuple[SignedIdentityServer, frozenset[str], frozenset[str]]]:
    """The servers kept to Spaces, each with the tools its declaration says only read, and with
    those it says change something."""
    return [
        (
            server,
            frozenset(name for name, kind in server.door.tools if kind == "read"),
            frozenset(name for name, kind in server.door.tools if kind != "read"),
        )
        for server in identity.doors
    ]


def agrees(server: SignedIdentityServer, conn: ConnectionRow) -> bool:
    """Whether the row says of the server what this process's settings say. They differ for a
    moment in a deploy, and then the stricter of the two is not known."""
    return (
        conn.answers_per_person == server.answers_per_person
        and conn.kept_to_spaces == _kept_to_spaces(server)
    )


@dataclass(frozen=True, slots=True)
class Limit:
    """What a declaration says about one tool: the highest level an admin may give it, and
    whether it works only in chat, never from a person's own app."""

    highest: Level
    chat_only: bool


def limits(identity: McpIdentitySettings, conn: ConnectionRow) -> dict[str, Limit]:
    """The declared limits of a signed connection's tools, by name; none for any other."""
    server = _door_of(identity, conn)
    if server is None:
        return {}
    return {
        name: Limit(
            highest="ask" if kind in _NEEDS_A_YES else "full",
            chat_only=server.door.from_apps.get(name) == "chat_only",
        )
        for name, kind in server.door.tools
    }


def within(
    identity: McpIdentitySettings, conn: ConnectionRow, tools: Sequence[ConnectionToolRow]
) -> list[ConnectionToolRow]:
    """The connection's tools, each with its level: what an admin set for its name, else the
    default for what it does, and at most the highest its declaration allows."""
    found = limits(identity, conn)

    def level(tool: ConnectionToolRow) -> Level:
        limit = found.get(tool.name)
        return strictest([level_of(tool), *([] if limit is None else [limit.highest])])

    return [tool.model_copy(update={"level": level(tool)}) for tool in tools]


def fit(identity: McpIdentitySettings, conn: ConnectionRow, tool: str, where: CallWhere) -> ToolFit:
    """Whether a tool of the connection works where it is used: anywhere, unless the operator
    describes the server's tools. Listing and calling both ask this."""
    server = _door_of(identity, conn)
    return tool_fit(server.door, tool, where) if server is not None else "runs"


def hosted_personal_google_refusal(
    identity: McpIdentitySettings,
    conn: ConnectionRow,
    tool: str,
    *,
    hosted_dm_run: bool,
) -> bool:
    """Whether this declared connection needs the hosted run's personal Google refusal."""
    server = _door_of(identity, conn)
    return server is not None and unsupported_hosted_run_personal_google(
        server.door, tool, hosted_dm_run=hosted_dm_run
    )


def shown(
    identity: McpIdentitySettings, conn: ConnectionRow, tools: Sequence[ConnectionToolRow]
) -> list[ConnectionToolRow]:
    """The stored tools a screen may show: of a company data server only what it declares. A row
    from before keeps its level, and is of no use to anyone."""
    server = _door_of(identity, conn)
    if server is None:
        return list(tools)
    declared = {INSTRUCTIONS, *dict(server.door.tools)}
    return [tool for tool in tools if tool.name in declared]


def own_card_server(identity: McpIdentitySettings, conn: ConnectionRow, tool: str) -> str | None:
    """The name of the connection's server when it declares a card of its own for this tool."""
    server = _door_of(identity, conn)
    return server.name if server is not None and has_own_card(server.door, tool) else None


def step_listing(
    identity: McpIdentitySettings, conn: ConnectionRow, workspace: str, names: Collection[str]
) -> tuple[Listed, ...]:
    """A contained step's tools `names` of this connection, as its declaration has them: the
    reviewed words and arguments, never the server's own listing. None for any other tool."""
    server = serving(identity, conn, workspace)
    if not isinstance(server, DoorServer):
        return ()
    return tuple(
        {
            "name": name,
            "description": tool.description,
            "inputSchema": tool.input_schema,
            "annotations": {"readOnlyHint": tool.kind == "read"},
        }
        for name, tool in server.door.step_tools.items()
        if name in names
    )


def step_may_use(level: Level | None) -> bool:
    """Whether a contained step may use a tool it lists, by what an admin set for it: None where
    none did. Nobody is there to say yes, so it may not where a person must; publishing said yes
    only to a change that no admin made ask. Publishing and each call ask this."""
    return level not in ("ask", "none")


async def declared_policy(
    session: AsyncSession, settings: Settings, tenant_id: uuid.UUID
) -> DeclaredPolicy:
    """The tool policy, reading each data server tool as its server declares it, not by its
    name, under every name the workspace's agents have for the server. An operator's write pin
    still makes a write of a read. The tools for contained steps come only from the workspace's own
    signed connections."""
    policy, doors = settings.tool_safety, settings.mcp_identity.doors
    effects = dict(policy.effects)
    usable: dict[str, Literal["read", "write", "unusable"]] = {}
    company: dict[str, CompanyServer] = {}
    names = {door.name: {door.name} for door in doors}
    if doors:
        conns = await store.list_connections(session, tenant_id=tenant_id)
        tenant = await get_tenant(session, tenant_id)
        workspace = "" if tenant is None else f"{tenant.platform}:{tenant.external_id}"
        signed = {conn.id: names.get(conn.signed_server or "") for conn in conns}
        called = {conn.id: {conn.key, conn.signed_server or conn.key} for conn in conns}
        moves = await connection_moves.list_moves(session, tenant_id=tenant_id)
        for move in moves:
            conn_id = move.connection_id
            if conn_id is None or conn_id not in called:
                continue
            called[conn_id].add(move.name)
            if move.undone_at is None and (known := signed[conn_id]) is not None:
                known.add(move.name)
        for conn in conns:
            if (own := _door_of(settings.mcp_identity, conn)) is None:
                continue
            if serving(settings.mcp_identity, conn, workspace) is None:
                # Still a company server, which offers nothing here.
                company[own.name] = CompanyServer(tools=frozenset(), steps={})
                continue
            rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
            levels: dict[str, Level | None] = {row.name: row.level for row in rows}
            company[own.name] = CompanyServer(
                tools=frozenset(dict(own.door.tools)),
                steps={
                    name: step_use(policy, called[conn.id], name, tool.kind)
                    if step_may_use(levels.get(name))
                    else "unusable"
                    for name, tool in own.door.step_tools.items()
                },
            )
    for server in doors:
        for (tool, kind), name in product(server.door.tools, sorted(names[server.name])):
            both, key = (server.name, name), f"{name}/{tool}"
            runs = tool_fit(server.door, tool, "step") == "runs"
            if kind == "read":
                pinned = any(
                    policy.effects.get(f"{n}/{tool}", policy.effects.get(n)) == "write"
                    for n in both
                )
                effects[key] = "write" if pinned else "read"
                runs = runs and all(
                    operator_permits_door_read(policy, server=n, tool=tool, arguments=None)
                    for n in both
                )
                usable[key] = "read" if runs else "unusable"
            else:
                effects[key] = "write"
                denied = any(
                    operator_denied_key(policy, server_name=n, tool_name=tool) for n in both
                )
                usable[key] = "write" if runs and not denied else "unusable"
    return DeclaredPolicy.model_validate(
        {**policy.model_dump(), "effects": effects, "data_tools": usable, "company": company}
    )


def step_use(policy: ToolSafetyPolicy, names: Collection[str], tool: str, use: StepUse) -> StepUse:
    """What the operator, under any of the server's `names`, leaves a contained step of `use`. A
    call is judged by its declared name and by every name the connection has or had
    (`agent_safety.step_verdict`)."""
    # A read that the operator has asked about: nobody is there to say yes.
    asks = use == "read" and any(
        policy.effects.get(f"{n}/{tool}", policy.effects.get(n)) == "write" for n in names
    )
    denied = any(operator_denied_key(policy, server_name=n, tool_name=tool) for n in names)
    return "unusable" if asks or denied else use


def _plain(name: str) -> str:
    """A name without case, spaces and marks, so two that read alike are equal."""
    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKD", name).casefold())


#: Alphabets with letters that look the same, by the first word of a letter's Unicode name.
_ALIKE: Final = frozenset({"LATIN", "CYRILLIC", "GREEK", "ARMENIAN", "CHEROKEE", "COPTIC"})


def mixes_alphabets(name: str) -> bool:
    """Whether a name mixes alphabets whose letters look the same, as in a Latin name with one
    Cyrillic letter, which reads like another server's name and is not equal to it."""
    kinds = {unicodedata.name(c, "?").split()[0] for c in unicodedata.normalize("NFKC", name)}
    return len(kinds & _ALIKE) > 1


def looks_declared(
    identity: McpIdentitySettings, public_url: str | None, *, name: str, key: str, url: str
) -> bool:
    """Whether a connection a person adds would pass for a signed server the operator declared,
    in any workspace: by its key, by the name people read, or by its address, which is the
    server's own or either address Daimon relays it at."""
    declared = _signed(identity)
    addresses = [server.url for server in declared]
    if public_url is not None:
        addresses += [at(public_url, s.name) for s in declared for at in (relay_url, connector_url)]
    return (
        key in {server.name for server in declared}
        or _plain(name) in {_plain(server.name) for server in declared}
        # An address that cannot be compared is not proved to be another one.
        or any(same_receiver_endpoint(url, address) is not False for address in addresses)
    )


async def refresh(
    sessions: async_sessionmaker[AsyncSession], identity: McpIdentitySettings
) -> None:
    """Make every workspace's signed connections what this process's settings say. One that
    fails is logged and keeps its rows until the next start, and the others go on: nothing is
    sent for a row the settings do not agree with."""
    named = {(workspace, s.name) for s in servers(identity) for workspace in s.workspaces or ()}
    for workspace in sorted({workspace for workspace, _ in named}):
        platform, _, external_id = workspace.partition(":")
        try:
            async with sessions.begin() as session:
                tenant = await tenant_by_workspace(
                    session, platform=platform, external_id=external_id
                )
                if tenant is not None:
                    await _put(session, tenant.id, _named_in(identity, workspace))
        except (SQLAlchemyError, StoreError, OSError):
            log.exception("connection.refresh_failed", workspace=workspace)
    try:
        async with sessions.begin() as session:
            if withdrawn := await store.withdraw_signed(session, declared=named):
                log.info("connection.withdrawn", count=withdrawn)
    except (SQLAlchemyError, StoreError, OSError):
        log.exception("connection.withdraw_failed")


async def add_new(
    session: AsyncSession, identity: McpIdentitySettings, *, tenant_id: uuid.UUID, workspace: str
) -> None:
    """Make the signed connections a workspace that was just made does not have yet. One it has
    stays as it is: only `refresh` changes a row."""
    if not (named := _named_in(identity, workspace)):
        return
    rows = await store.list_connections(session, tenant_id=tenant_id)
    had = {conn.signed_server for conn in rows}
    await _put(session, tenant_id, [s for s in named if s.name not in had])


def _named_in(identity: McpIdentitySettings, workspace: str) -> list[SignedIdentityServer]:
    return [s for s in servers(identity) if workspace in (s.workspaces or ())]


async def _put(
    session: AsyncSession, tenant_id: uuid.UUID, found: Iterable[SignedIdentityServer]
) -> None:
    """The row of each server, made or put back. A person's connection that has its key gets
    another one, and the rules agents keep under the old key go with it."""
    await lock_access_policy(session, tenant_id=tenant_id)
    for server in found:
        rows = await store.list_connections(session, tenant_id=tenant_id)
        holder = next(
            (c for c in rows if c.key == server.name and c.signed_server != server.name), None
        )
        if holder is not None:
            taken = await taken_keys(session, tenant_id)
            taken |= await agent_tool_rules.rule_servers(session, tenant_id=tenant_id)
            key = free_key(holder.key, taken)
            await store.rename_key(session, tenant_id=tenant_id, connection_id=holder.id, key=key)
            await agent_tool_rules.copy_server_rules(
                session,
                tenant_id=tenant_id,
                server=holder.key,
                server_url=holder.url,
                to=key,
                set_by="daimon",
            )
            log.info("connection.key_changed", connection_id=str(holder.id), key=key)
        await store.upsert_signed(
            session,
            tenant_id=tenant_id,
            server=server.name,
            url=server.url,
            answers_per_person=server.answers_per_person,
            kept_to_spaces=_kept_to_spaces(server),
        )
        had = next((row for row in rows if row.signed_server == server.name), None)
        stays = server.answers_per_person and not _kept_to_spaces(server)
        if had is not None and lists_per_person(had) and not stays:
            # What one person's listing left is not for everyone the server answers alike.
            await store.forget_listed(session, tenant_id=tenant_id, connection_id=had.id)


__all__ = [
    "Limit",
    "add_new",
    "agrees",
    "declared_policy",
    "every",
    "fit",
    "hosted_personal_google_refusal",
    "kinds_of",
    "limits",
    "looks_declared",
    "mixes_alphabets",
    "own_card_server",
    "refresh",
    "server_of",
    "servers",
    "shown",
    "step_listing",
    "step_use",
    "within",
]
