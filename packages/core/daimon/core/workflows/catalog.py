"""What the editor offers: agents, tools, people and channels of the workspace.

The web route builds one `Options` per request (it reaches the agent platform). Every
validation reads the caller's agents as a `taint.Catalog` through `tool_catalog`.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from typing import Literal, cast

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_servers import AgentServer, definition_servers
from daimon.core.config import Settings
from daimon.core.connections.agent_safety import connection_rule
from daimon.core.connections.declared import step_use
from daimon.core.defaults.loader import load_environment_specs
from daimon.core.defaults.ma_index import (
    list_agents_by_tenant,
    list_environments_by_tenant,
    list_skills_strict,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, strip_tenant_prefix
from daimon.core.stores import web_people
from daimon.core.stores import workflow_reads as reads
from daimon.core.tool_safety import (
    CompanyServer,
    DeclaredPolicy,
    ToolCall,
    ToolSafetyPolicy,
    is_daimon_server,
)
from daimon.core.turn.approvals import RuleLookup, rule_for
from daimon.core.workflows.lanes import agent_of
from daimon.core.workflows.spec import ActionNode, AgentNode, ForEachNode, Spec, parse_spec, slug
from daimon.core.workflows.taint import (
    ANY_TOOL,
    Catalog,
    SkillPin,
    catalog_of,
    named_tools,
)
from daimon.core.workflows.views import Person
from pydantic import BaseModel, JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The agents a caller may build with; every validation reads them through `tool_catalog`.
AgentLister = Callable[[], Awaitable[Sequence[BetaManagedAgentsAgent]]]
#: The workspace library's skills by name, at their latest versions.
SkillLister = Callable[[], Awaitable[Mapping[str, SkillPin]]]
#: The names of the workspace's environments (cloud computers), as a step resolves them.
EnvironmentLister = Callable[[], Awaitable[Collection[str]]]
#: An agent's tool rules, as its runs read them (`agent_rule_lookup`).
RulesOf = Callable[[BetaManagedAgentsAgent], RuleLookup]
#: What each agent has for one person, by agent id (`agent_servers.usable_by`); an agent not in
#: it has its definition's servers.
Servers = Mapping[str, Sequence[AgentServer]]


class AgentOption(BaseModel):
    key: str
    id: str
    name: str
    #: The tools it may call, as `server/tool`.
    tool_ids: list[str]


class ToolOption(BaseModel):
    id: str
    label: str
    writes: bool


class PersonOption(Person):
    platforms: list[str]


class ChannelOption(BaseModel):
    id: str
    name: str
    platform: str
    shared: bool


class Options(BaseModel):
    agents: list[AgentOption]
    tools: list[ToolOption]
    people: list[PersonOption]
    channels: list[ChannelOption]


def agent_key(agent: BetaManagedAgentsAgent) -> str:
    """The key a spec names the agent by."""
    return slug(agent_name(agent))


def agent_name(agent: BetaManagedAgentsAgent) -> str:
    return str(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name)


def agent_tool_ids(
    agent: BetaManagedAgentsAgent,
    servers: Sequence[AgentServer] = (),
    policy: ToolSafetyPolicy | None = None,
) -> list[str]:
    """The `server/tool` ids of the agent's enabled MCP tools, those of the connections among
    its `servers` included. A toolset on by default enables tools it does not list, as run time
    reads it (`tool_client._enabled`), and Managed Agents lists only the configured ones, so it adds
    `server/*`, as a connection whose tools are not known here does (`AgentServer.others`). Of a
    company data server (`company_servers`) it has only what `policy` says is declared for everyone,
    not what a listing from before named."""
    company = company_servers(policy, servers)
    ids: list[str] = []
    for t in agent.tools:
        if t.type != "mcp_toolset":
            continue
        ids += [f"{t.mcp_server_name}/{c.name}" for c in t.configs if c.enabled is not False]
        if t.default_config.enabled is not False:
            ids.append(f"{t.mcp_server_name}/{ANY_TOOL}")
    return ids + [
        f"{s.name}/{name}"
        for s in servers
        if s.connection is not None
        for name, on in [*s.tools.items(), (ANY_TOOL, s.others)]
        if on and (s.name not in company or name in company[s.name].tools)
    ]


def company_servers(
    policy: ToolSafetyPolicy | None, servers: Sequence[AgentServer]
) -> dict[str, CompanyServer]:
    """The company data servers among an agent's `servers`, by its name for each. Only a connection
    signed under the declared name is one: a name alone is anybody's, and a name that the agent's
    own definition uses is that server's (`agent_servers.usable_by`)."""
    known = policy.company if isinstance(policy, DeclaredPolicy) else {}
    return {
        s.name: known[s.connection.signed_server]
        for s in servers
        if s.connection is not None and s.connection.signed_server in known
    }


def _held(agent: BetaManagedAgentsAgent, servers: Servers) -> Sequence[AgentServer]:
    found = servers.get(agent.id)
    return definition_servers(agent) if found is None else found


def names_skills(spec: object) -> bool:
    """A raw spec where some step (a loop's included) names library skills."""
    if isinstance(spec, Mapping):
        items = cast("Mapping[str, object]", spec).items()
        return any((k == "skills" and bool(v)) or names_skills(v) for k, v in items)
    return isinstance(spec, list) and any(names_skills(v) for v in cast("list[object]", spec))


async def tool_catalog(
    policy: ToolSafetyPolicy,
    agents: AgentLister | None,
    skills: SkillLister | None,
    *,
    spec: object,
    rules_of: RulesOf | None = None,
    default_agent: str | None = None,
    servers: Servers | None = None,
) -> Catalog:
    """The catalog validating `spec` reads; no lister means no agents or skills (fails
    closed). `servers` are what its agents have. The skills are listed only when the
    spec names some, so a skills outage never blocks a workflow that uses none."""
    listed: Sequence[BetaManagedAgentsAgent] = await agents() if agents is not None else ()
    wanted = skills is not None and names_skills(spec)
    pins: Mapping[str, SkillPin] = await skills() if wanted and skills is not None else {}
    held = {agent_key(a): frozenset(s.skill_id for s in a.skills) for a in listed}
    held_by = servers or {}
    tools = {agent_key(a): agent_tool_ids(a, held_by.get(a.id, ()), policy) for a in listed}
    rules = {} if rules_of is None else await _rules(policy, listed, spec, rules_of, held_by)
    return catalog_of(
        policy,
        tools,
        pins,
        held,
        rules,
        default_agent=default_agent,
        duplicate_servers={
            agent_key(a): d for a in listed if (d := _duplicates(_held(a, held_by)))
        },
        company={
            agent_key(a): {
                name: {
                    tool: step_use(policy, [name], tool, use) for tool, use in server.steps.items()
                }
                for name, server in company_servers(policy, _open(held_by.get(a.id, ()))).items()
            }
            for a in listed
        },
    )


def _open(servers: Sequence[AgentServer]) -> list[AgentServer]:
    return [
        s for s in servers if s.connection is not None and not (s.needs_yes or s.connection.paused)
    ]


def _duplicates(servers: Sequence[AgentServer]) -> frozenset[str]:
    """The server names the agent has twice, which `ToolClient.server_url` cannot pick."""
    names = [s.name for s in servers]
    return frozenset(n for n in names if names.count(n) > 1)


async def _rules(
    policy: ToolSafetyPolicy,
    listed: Sequence[BetaManagedAgentsAgent],
    spec: object,
    of: RulesOf,
    servers: Servers,
) -> dict[str, dict[str, Literal["ask", "deny"]]]:
    """The agent-wide rules that refuse or ask about a tool a step names, read as its run
    reads them (`rule_for`, for a connection `connection_rule`); a spec that does not parse
    names none."""
    try:
        parsed = parse_spec(cast("JsonValue", spec))
    except ValidationError:
        return {}
    agents = {agent_key(a): a for a in listed}
    named: dict[str, set[str]] = {}
    for node in parsed.nodes.values():
        step = node.do if isinstance(node, ForEachNode) else node
        if isinstance(step, AgentNode | ActionNode) and (key := agent_of(parsed, step)) in agents:
            named.setdefault(key, set()).update(named_tools(step))
    data = policy.data_tools if isinstance(policy, DeclaredPolicy) else {}
    found: dict[str, dict[str, Literal["ask", "deny"]]] = {}
    for key, tools in named.items():
        lookup = of(agents[key])
        theirs = {s.name: s for s in servers.get(agents[key].id, ()) if s.connection is not None}
        for tool in sorted(tools):
            server, _, name = tool.rpartition("/")
            call = ToolCall(tool_use_id="", server_name=server, tool_name=name)
            read = connection_rule if server in theirs else rule_for
            rule, _ = await read(policy, call, lookup)
            if rule is not None and rule.rule != "allow":
                found.setdefault(key, {})[tool] = rule.rule
            elif data.get(tool) == "read" and server in theirs and name in theirs[server].asks:
                # No run gets a read of company data that waits for a person.
                found.setdefault(key, {})[tool] = "ask"
    return found


def tenant_skills(client: AsyncAnthropic | None, tenant_id: uuid.UUID) -> SkillLister | None:
    """The workspace's library skills (not an agent's own uploads), newest of a name."""
    if client is None:
        return None

    async def listed() -> Mapping[str, SkillPin]:
        newest: dict[str, tuple[str, SkillPin]] = {}
        for row in await list_skills_strict(client):
            title = (row.display_title or "") if row.source == "custom" else ""
            name = strip_tenant_prefix(tenant_id=tenant_id, display_title=title)
            if not name or "/" in name or not row.latest_version:
                continue
            if name not in newest or newest[name][0] < row.created_at:
                newest[name] = (row.created_at, SkillPin(id=row.id, version=row.latest_version))
        return {name: pin for name, (_, pin) in newest.items()}

    return listed


def tenant_agents(
    client: AsyncAnthropic | None,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> AgentLister | None:
    """The workspace's agents, for a path with no narrower list (chat, MCP, CLI); `records`
    adds the Daimon-owned ones."""
    if client is None:
        return None

    async def listed() -> Sequence[BetaManagedAgentsAgent]:
        return await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)

    return listed


def tenant_environments(
    client: AsyncAnthropic | None,
    tenant_id: uuid.UUID,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> EnvironmentLister | None:
    """The workspace's environment names, by the tag a step's `environment` resolves
    (`ma_resolver.resolve_environment`)."""
    if client is None:
        return None

    async def listed() -> Collection[str]:
        found = await list_environments_by_tenant(client, tenant_id=tenant_id, records=records)
        return {str(name) for e in found if (name := e.metadata.get(MA_METADATA_KEY_NAME))}

    return listed


def seeded_environments(settings: Settings) -> set[str]:
    """The environments Daimon seeds, which a step resolving one that is missing creates."""
    root = settings.defaults_root / "environments"
    return {e.name for e in load_environment_specs(root)} if root.exists() else set()


def spec_skills(spec: Spec, catalog: Catalog) -> dict[str, dict[str, str]]:
    """The library skills `spec`'s steps load, pinned as a published version keeps them."""
    nodes = [n.do if isinstance(n, ForEachNode) else n for n in spec.nodes.values()]
    names = {s for n in nodes if isinstance(n, AgentNode) for s in n.skills or []}
    pins = catalog.skill_pins
    return {name: pins[name].model_dump() for name in sorted(names) if name in pins}


def spec_agent_tools(spec: Spec, catalog: Catalog) -> dict[str, list[str]]:
    """The tools of the agents `spec` uses, as a published version keeps them for its runs."""
    nodes = [n.do if isinstance(n, ForEachNode) else n for n in spec.nodes.values()]
    keys = {agent_of(spec, n) for n in nodes if isinstance(n, AgentNode | ActionNode)}
    return {k: sorted(catalog.agents[k]) for k in keys if k is not None and k in catalog.agents}


async def people(session: AsyncSession, tenant_id: uuid.UUID) -> list[PersonOption]:
    """Everyone in the workspace, with the chat platforms they can be reached on."""
    reachable = await reads.platforms_by_account(session, tenant_id=tenant_id)
    rows = await web_people.list_people(session, tenant_id=tenant_id)
    return [
        PersonOption(
            id=str(r.account_id), name=r.display_name, platforms=reachable.get(r.account_id, [])
        )
        for r in rows
    ]


async def live_listing(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    tenant_id: uuid.UUID,
    agents: Sequence[BetaManagedAgentsAgent],
    spec: Spec,
    default_agent: str | None,
    servers: Servers,
) -> tuple[frozenset[str], dict[str, dict[str, JsonValue]], frozenset[str]]:
    """The live tools, their input schemas and the servers needing a sign-in, for the
    `Catalog`: each server an Action calls, listed with its agent's credential as the call
    sends it (`tool_client.agent_token`). A server that can't be listed now leaves its
    Actions unchecked; one that refuses the credential needs a sign-in. A connection answers
    with the tools the person has, as they were last listed: the call itself checks for a change.
    One whose tools are not known here is unchecked too."""
    from daimon.core.mcp_server_url import ascii_mcp_url
    from daimon.core.mcp_tool_call import McpCallError, mcp_tool_session
    from daimon.core.workflows.action_step import ToolFailed
    from daimon.core.workflows.tool_client import agent_token

    by_key = {agent_key(a): a for a in agents}
    listings: dict[tuple[str, str], tuple[dict[str, JsonValue], ...] | None] = {}
    live: set[str] = set()
    inputs: dict[str, dict[str, JsonValue]] = {}
    sign_in: set[str] = set()
    for node in spec.nodes.values():
        step = node.do if isinstance(node, ForEachNode) else node
        if not isinstance(step, ActionNode):
            continue
        server = step.tool.rpartition("/")[0]
        agent = by_key.get(agent_of(spec, step) or default_agent or "")
        held: Sequence[AgentServer] = _held(agent, servers) if agent else ()
        urls = [s.address for s in held if s.name == server]
        conn = next((s for s in held if s.name == server and s.connection), None)
        if agent is None or len(urls) != 1 or is_daimon_server(server):
            live.add(step.tool)  # the validator names a tool the agent lacks
            continue
        if (agent.id, server) not in listings:
            listing: tuple[dict[str, JsonValue], ...] | None = None
            try:
                if conn is not None:
                    known = tuple(dict(tool) for tool in conn.listed)
                    listing = None if conn.others else known
                else:
                    token = await agent_token(sm, settings, tenant_id, agent.id, urls[0])
                    async with mcp_tool_session(ascii_mcp_url(urls[0]), token) as session:
                        listing = await session.list_tools()
            except McpCallError as err:
                if err.asks_sign_in:
                    sign_in.add(server)
            except (ToolFailed, ValueError):
                pass  # unreadable now: the call says so at run time
            listings[agent.id, server] = listing
        if (listing := listings[agent.id, server]) is None:
            live.add(step.tool)
            continue
        for entry in listing:
            if isinstance(name := entry.get("name"), str):
                live.add(f"{server}/{name}")
                if isinstance(schema := entry.get("inputSchema"), dict):
                    inputs[f"{server}/{name}"] = schema
    return frozenset(live), inputs, frozenset(sign_in)
