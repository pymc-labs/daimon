"""List which agents reach which signed-identity server off Claude. Reads only."""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.config import load_settings
from daimon.core.connector_relay import connectors_of
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.ma_index import list_agents_by_tenants
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, MA_METADATA_KEY_NAME
from daimon.core.errors import ConfigError
from daimon.core.features.snapshot import deployment_on
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import relay_server_name
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import source_agent_record
from daimon.core.relay_scope import agent_has_identity_relay
from daimon.core.signed_server_access import list_refusal
from daimon.core.stores import agent_backends
from daimon.core.stores.tenants import list_tenants_by_platform
from rich.console import Console
from rich.table import Table
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.config import SignedIdentityServer
    from daimon.core.stores.domain import AgentBackendRevision, TenantRow

#: Why a pair stays closed, in the operator's words.
_WHY = {
    "agent_list_missing": "the server names no agents",
    "agent_not_allowed": "the server does not name this agent",
    "workspace_not_allowed": "the server does not serve this workspace",
    "relay_off": "the connector relay is off here",
    "unknown_server": "this deployment has no such server",
}


@dataclass(frozen=True)
class SignedPair:
    """One agent with one signed address attached. `closed` is None when a turn of a person
    who may use the server opens it off Claude. `private_only`: in rooms, threads and
    group chats the agent runs held to the channel, and a held turn there opens no server."""

    workspace: str
    agent: str
    agent_id: str
    # The id to put in a server's `agents` list: it survives a rename, and `agent_id` (the
    # provider's) is not accepted there.
    list_id: str
    answers_on: str
    server: str
    auth: str
    closed: str | None
    private_only: bool


async def signed_pairs(rt: CliRuntime) -> list[SignedPair]:
    """Every pair, from settings, the agents and the database, judged by the relay's own rule
    (`list_refusal`). Nothing is written, and no signed server is called."""
    settings = rt.settings
    if settings.mcp.public_url is None:
        raise ConfigError("DAIMON_MCP__PUBLIC_URL is unset, so no signed address can be told.")
    public_url = str(settings.mcp.public_url)
    tenants = [
        tenant
        for tenant in await list_tenants_by_platform(rt.sessionmaker)
        if tenant.archived_at is None and tenant.retired_at is None
    ]
    agents = await list_agents_by_tenants(
        rt.anthropic, tenant_ids=[tenant.id for tenant in tenants], records=rt.sessionmaker
    )
    pairs: list[SignedPair] = []
    for tenant in tenants:
        attached = [agent for agent in agents[tenant.id] if _attached(agent, public_url)]
        ids = {
            agent.id: derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
            for agent in attached
        }
        async with read_only_snapshot(rt.sessionmaker) as session:
            chosen = await agent_backends.current_many(session, tenant.id, list(ids.values()))
            for agent in attached:
                pairs.extend(await signed_pairs_for_agent(rt, tenant, agent, revisions=chosen))
    return sorted(pairs, key=lambda p: (p.closed is not None, p.workspace, p.agent, p.server))


async def signed_pairs_for_agent(
    rt: CliRuntime,
    tenant: TenantRow,
    agent: BetaManagedAgentsAgent,
    *,
    session: AsyncSession | None = None,
    revisions: Mapping[uuid.UUID, AgentBackendRevision] | None = None,
) -> list[SignedPair]:
    """Inventory one agent's signed servers in the caller's snapshot, or open one for a lone read.

    `revisions` is a bulk read from that same snapshot; absent it, read this agent there.
    """
    if session is not None and revisions is not None:
        raise ValueError("session and revisions cannot be combined")
    settings = rt.settings
    if settings.mcp.public_url is None:
        raise ConfigError("DAIMON_MCP__PUBLIC_URL is unset, so no signed address can be told.")
    public_url = str(settings.mcp.public_url)
    names = _attached(agent, public_url)
    if not names:
        return []
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    if revisions is not None:
        revision = revisions.get(agent_id)
    elif session is not None:
        revision = await agent_backends.current(session, tenant.id, agent_id)
    else:
        async with read_only_snapshot(rt.sessionmaker) as own_session:
            revision = await agent_backends.current(own_session, tenant.id, agent_id)
    # Admission's own rule: one channel-scoped server holds the agent for all of them.
    held_in_rooms = agent_has_identity_relay(
        (server.url for server in agent.mcp_servers),
        public_url=public_url,
        unscoped=settings.mcp_identity.unscoped_names,
    )
    servers = {server.name: server for server in settings.mcp_identity.ordinary_servers}
    doors = {door.name for door in settings.mcp_identity.doors}
    pairs: list[SignedPair] = []
    for name in names:
        if name in doors:
            continue  # An attached server has its own route and check.
        server = servers.get(name)
        closed = await _closed(rt, tenant, agent, server)
        pairs.append(
            SignedPair(
                workspace=f"{tenant.platform}:{tenant.external_id}",
                agent=agent.name,
                agent_id=agent.id,
                list_id=str(agent_id),
                answers_on=(revision.backend if revision else None) or "default",
                server=name,
                auth="unknown" if server is None else server.auth,
                closed=closed,
                private_only=closed is None and held_in_rooms,
            )
        )
    return sorted(pairs, key=lambda p: (p.closed is not None, p.workspace, p.agent, p.server))


def _attached(agent: BetaManagedAgentsAgent, public_url: str) -> list[str]:
    """The servers whose signed address the agent mounts with a toolset."""
    record = source_agent_record(agent, resource_scope(tenant_id="signed-pairs"))
    if record is None:
        raise ConfigError(f"Agent {agent.id} could not be read, so the list would be incomplete.")
    found = {relay_server_name(c.url, public_url) for c in connectors_of(record.spec).values()}
    return sorted(name for name in found if name is not None)


async def _closed(
    rt: CliRuntime,
    tenant: TenantRow,
    agent: BetaManagedAgentsAgent,
    server: SignedIdentityServer | None,
) -> str | None:
    if server is None:
        return "unknown_server"
    if not deployment_on(rt.settings, "mcp_connector_relay", tenant.platform):
        return "relay_off"

    async def is_seeded() -> bool:
        return agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"

    # An agent answers under its own name or the one it was made with: open if either is.
    refused: str | None = None
    for name in dict.fromkeys((agent.name, agent.metadata.get(MA_METADATA_KEY_NAME, agent.name))):
        refused = await list_refusal(
            server,
            workspace=f"{tenant.platform}:{tenant.external_id}",
            agent_name=name,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id),
            is_seeded=is_seeded,
            must_be_named=True,
        )
        if refused is None:
            return None
    return refused


def _says(pair: SignedPair) -> str:
    if pair.closed is not None:
        return f"closed: {_WHY[pair.closed]}"
    return "private chats only" if pair.private_only else "opens"


def show_pairs(pairs: Sequence[SignedPair], *, console: Console, as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps([asdict(pair) for pair in pairs], ensure_ascii=False, indent=2))
        return
    table = Table("workspace", "agent")
    # An operator copies this one: whole, on one line, however narrow the terminal is.
    table.add_column("id to list", no_wrap=True, min_width=36)
    for heading in ("answers on", "server", "auth", "off Claude"):
        table.add_column(heading)
    for pair in pairs:
        table.add_row(
            pair.workspace,
            pair.agent,
            pair.list_id,
            pair.answers_on,
            pair.server,
            pair.auth,
            _says(pair),
        )
    console.print(table)
    opens = sum(pair.closed is None for pair in pairs)
    private = sum(pair.private_only for pair in pairs)
    console.print(
        f"{opens} of {len(pairs)} pairs open, {private} of them in private chats only. "
        "Nothing was changed."
    )
    if private:
        console.print(
            "Private chats only: the agent has a server with `channel_scoped` on, or one this "
            "deployment has not, which holds its replies in rooms to that room."
        )
    console.print(
        "An agent on Claude is listed too, because a channel or thread can pick another "
        "provider. The room, the person and the server's own rules still decide each call."
    )


def register_signed_pairs_command(app: typer.Typer) -> None:
    @app.command("signed-pairs")
    def signed_pairs_command(  # pyright: ignore[reportUnusedFunction]
        as_json: bool = typer.Option(False, "--json", help="Print the pairs as JSON."),
    ) -> None:
        """List each agent and signed server, and whether it opens off Claude."""
        settings = load_settings()
        console = Console(highlight=False)

        async def run() -> None:
            async with build_runtime(settings) as rt:
                show_pairs(await signed_pairs(rt), console=console, as_json=as_json)

        run_cli(run(), console=console)


__all__ = [
    "SignedPair",
    "register_signed_pairs_command",
    "show_pairs",
    "signed_pairs",
    "signed_pairs_for_agent",
]
