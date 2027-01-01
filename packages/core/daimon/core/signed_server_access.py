"""Which agents a signed-identity server's own settings let in.

One rule for both relays (`daimon.adapters.mcp.identity_relay`), for the tool catalogues
(`daimon.core.mcp_tool_annotations`) and for the operator's list of pairs
(`daimon mcp signed-pairs`): the server's workspaces, then its agents. An entry in `agents` is an
agent name or an agent id. An entry that parses as a uuid is an id and matches only ids, so an
agent named like a listed id gains nothing; any other entry is a name and matches only names. A
name entry does not follow a rename, an id entry does. A Claude session may use a server that
names no agents. A turn on another provider may not: there, a pair nobody listed stays closed.

`rename_refusal` keeps `daimon agents rename` from changing who a list lets in.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable
from typing import Final, Literal

import structlog
from anthropic import AsyncAnthropic
from daimon.core.agent_names import normalize_agent_name
from daimon.core.config import Settings, SignedIdentityServer, agent_entry_id
from daimon.core.defaults.builtin_agent import find_agent_or_builtin
from daimon.core.defaults.metadata import BUILTIN_AGENT_NAMES, MA_METADATA_KEY_MANAGED
from daimon.core.ma_identity import derive_agent_uuid
from mux.contracts.resources import AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

ListRefusal = Literal["workspace_not_allowed", "agent_list_missing", "agent_not_allowed"]
LIST_REFUSALS: Final[frozenset[str]] = frozenset(
    {"workspace_not_allowed", "agent_list_missing", "agent_not_allowed"}
)


def _names(server: SignedIdentityServer) -> frozenset[str]:
    return frozenset(entry for entry in server.agents if agent_entry_id(entry) is None)


def names_builtin(agent_name: str, server: SignedIdentityServer) -> bool:
    """Whether the agent and the server's list each carry a built-in agent's name. Its rename
    changes the name an agent carries, so the two may differ for the same seeded agent."""
    return normalize_agent_name(agent_name) in BUILTIN_AGENT_NAMES and any(
        normalize_agent_name(name) in BUILTIN_AGENT_NAMES for name in server.agents
    )


async def list_refusal(
    server: SignedIdentityServer,
    *,
    workspace: str,
    agent_name: str,
    agent_id: uuid.UUID | None,
    is_seeded: Callable[[], Awaitable[bool]],
    must_be_named: bool,
) -> ListRefusal | None:
    """Why the server's settings keep this agent out, or None when they let it in.

    `workspace` is `platform:id`; `agent_id` is the agent's id (None when unknown, which no id
    entry matches). `is_seeded` says whether the agent is the one Daimon seeded;
    it is asked only when a built-in name could stand for another (`names_builtin`).
    `must_be_named` closes a server that names no agents.
    """
    if server.workspaces is not None and workspace not in server.workspaces:
        return "workspace_not_allowed"
    if not server.agents:
        return "agent_list_missing" if must_be_named else None
    if server.lists_agent(name=agent_name, agent_id=agent_id) or (
        names_builtin(agent_name, server) and await is_seeded()
    ):
        return None
    return "agent_not_allowed"


async def caller_refusal(
    server: SignedIdentityServer,
    *,
    anthropic: AsyncAnthropic | None,
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    workspace: str,
    agent_name: str,
    agent_id: uuid.UUID,
    must_be_named: bool,
) -> ListRefusal | None:
    """`list_refusal` of a caller, by the one name its turn calls the agent: for each request, and
    for what a contained run is given and shown before it makes one."""

    async def is_seeded() -> bool:
        """A list naming the seeded agent by its other built-in name still counts; a workspace's
        own agent of either name never passes this way."""
        try:
            agent = await find_agent_or_builtin(
                anthropic,
                tenant_id=tenant_id,
                name=agent_name,
                records=sessions,
                surface="identity_relay",
            )
        except Exception as exc:  # boundary: an unverified agent is refused
            log.warning("mcp_identity.relay_builtin_lookup_failed", error_type=type(exc).__name__)
            return False
        return (
            agent is not None
            and agent.metadata.get(MA_METADATA_KEY_MANAGED) == "true"
            and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id) == agent_id
        )

    return await list_refusal(
        server,
        workspace=workspace,
        agent_name=agent_name,
        agent_id=agent_id,
        is_seeded=is_seeded,
        must_be_named=must_be_named,
    )


async def dialled_servers(
    sessions: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic | None,
    settings: Settings,
    spec: AgentSpec,
    *,
    tenant_id: uuid.UUID,
    workspace: str,
    agent_id: uuid.UUID,
    agent_name: str,
    thread_id: str,
    public_url: str,
) -> frozenset[str]:
    """Those of its agent's own servers that a contained run in `thread_id` may use, in the
    `workspace` (`platform:id`).

    At an address where Daimon signs: only a server that this deployment serves to this agent,
    by the name its turn calls it (`caller_refusal`, as the relay decides each request), and not
    in a direct message, where no provider's turn is signed for a watch (`provider_caller`). Never
    the App's GitHub router, which calls under a key of its own, whether the agent has its address
    or GitHub's, which the relay then takes there.
    """
    from daimon.core.connector_relay import connectors_of
    from daimon.core.mcp_identity import identity_relay_urls, relay_server_name
    from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url, same_mcp_url
    from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX

    app = settings.github_app
    routed = app.app_id is not None and app.private_key is not None
    ordinary = {server.name: server for server in settings.mcp_identity.ordinary_servers}

    async def dials(url: str) -> bool:
        if not identity_relay_urls((url,), public_url=public_url):
            return not same_mcp_url(url, github_router_url(public_url)) and not (
                routed and same_mcp_url(url, GITHUB_COPILOT_MCP_URL)
            )
        server = ordinary.get(relay_server_name(url, public_url) or "")
        if server is None or thread_id.startswith(DM_SCOPE_PREFIX):
            return False
        refused = await caller_refusal(
            server,
            anthropic=anthropic,
            sessions=sessions,
            tenant_id=tenant_id,
            workspace=workspace,
            agent_name=agent_name,
            agent_id=agent_id,
            must_be_named=True,
        )
        return refused is None

    return frozenset([key for key, own in connectors_of(spec).items() if await dials(own.url)])


def applying_lists(
    servers: Iterable[SignedIdentityServer], workspace: str
) -> list[SignedIdentityServer]:
    """The servers that carry an `agents` list and serve this workspace (`platform:id`)."""
    return [
        server
        for server in servers
        if server.agents and (server.workspaces is None or workspace in server.workspaces)
    ]


def rename_refusal(
    servers: Iterable[SignedIdentityServer],
    *,
    workspace: str,
    old: Collection[str],
    new: str,
    agent_id: uuid.UUID,
) -> str | None:
    """Why renaming an agent to `new` would change who a server's list lets in, or None.

    The lists are deployment settings, so a rename cannot move them. Two changes are refused:
    - The list names the agent. It would be locked out under `new`, and the name would stay
      open for whichever agent takes it next (the rename frees it; an archived agent's name is
      free too). The owner lists the id instead, and takes the name out.
    - The list names `new`, and not this agent's id. The agent would be let in on a name the
      owner gave to someone else.
    `old` is every name the agent answers to, as stored: the relay compares the stored name,
    case and all, not what an operator typed. Only servers that apply to the workspace and
    carry a list are read (`applying_lists`).
    """
    for server in applying_lists(servers, workspace):
        names = _names(server)
        if listed := sorted(name for name in old if name in names):
            return (
                f"The server {server.name!r} lists {listed[0]!r} by name. After this rename the "
                f"agent would be refused there, and the next agent named {listed[0]!r} would be "
                f"let in. In the agents of {server.name!r} in DAIMON_MCP_IDENTITY__SERVERS, "
                f"replace {listed[0]!r} with {str(agent_id)!r}, restart Daimon with the "
                "new setting, then rename again."
            )
        if new in names and not server.lists_agent(name="", agent_id=agent_id):
            return (
                f"The server {server.name!r} lists {new!r} by name, for the agent that holds or "
                f"held that name. This rename would let this agent in there. If that is meant, "
                f"add {str(agent_id)!r} to the agents of {server.name!r} in "
                f"DAIMON_MCP_IDENTITY__SERVERS and take {new!r} out, restart Daimon with the "
                "new setting, then rename again."
            )
    return None


__all__ = [
    "LIST_REFUSALS",
    "ListRefusal",
    "applying_lists",
    "caller_refusal",
    "dialled_servers",
    "list_refusal",
    "names_builtin",
    "rename_refusal",
]
