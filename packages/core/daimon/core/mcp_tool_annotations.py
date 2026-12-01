"""Read third-party MCP tools' own annotations for the tool-safety deciders.

Managed Agents runs attached MCP servers itself and does not forward their
`tools/list` annotations, so `classify_tool` only saw the tool's name: a read
named noun-first (`memory_flag_list`) counted as a write and asked for
approval. `mcp_annotation_lookup` closes that gap the way `agent_rule_lookup`
closes the rule one: the approval decider asks it for the blocked call's
`ToolAnnotations`, and it lists that server's tools once per turn.

The read uses the agent-wide credential stored for that URL
(`agent_mcp_credentials`), or no credential when none is stored. A server
attached through this deployment's identity relay is read by its auth
(`relay_catalogues`). A bearer server is read at its upstream URL with the
operator's bearer key, as the relay reaches it. A signed server answers only
the relay, so it is read at the relay URL with a short-lived twin of the
session's own relay credential (`mcp_vault.relay_read_token`), revoked when
the read ends, and within `RELAY_CATALOGUE_TIMEOUT_S`: the relay
signs the read as that session's turn, and the list is the one the session was
given. With no such credential the server is not read at all. A personal
sign-in lives only in a write-only MA vault, so such a server usually refuses
the read. Any failure (refusal, timeout, malformed page, a server that sends
no hints) answers `None`, and the name decides as before: the lookup can
only make a tool a read when its own server says `readOnlyHint: true`, and
`classify_tool` still treats `destructiveHint: true` as a write.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from enum import Enum
from typing import TYPE_CHECKING

import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials
from daimon.core.mcp_identity import relay_base
from daimon.core.mcp_oauth.discovery import read_mcp_catalogue
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.mcp_vault import relay_read_token
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ToolAnnotations, ToolCall
from mux.contracts.ids import Scope
from pydantic import JsonValue, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    # Type only: `daimon.core.turn` imports this module through `turn.run`.
    from daimon.core.config import McpIdentitySettings, SignedIdentityServer
    from daimon.core.turn.approvals import AnnotationLookup

__all__ = [
    "RelayCatalogues",
    "RelayRead",
    "RelayToken",
    "agent_mcp_token_for",
    "annotations_from_mcp",
    "mcp_annotation_lookup",
    "no_mcp_token",
    "relay_catalogues",
    "session_relay_token",
    "tenant_relay_catalogues",
]

log = structlog.get_logger(__name__)

CatalogueReader = Callable[[str, str | None], Awaitable[Sequence[Mapping[str, JsonValue]]]]
TokenFor = Callable[[str], Awaitable[str | None]]
RelayToken = Callable[[str], AbstractAsyncContextManager[str | None]]
"""The credential for the session's own read at a relay URL, or None: a context that ends
the credential when the read does, so no reader can keep one."""


class RelayRead(Enum):
    """How a relay server's catalogue is read when no operator key reaches it."""

    #: At the relay URL itself, with the session's own relay credential (`RelayToken`).
    SESSION = "session"


RelayCatalogues = Mapping[str, tuple[str, str | None | RelayRead]]
"""A relay URL (canonical) to where its catalogue is read: a bearer server's upstream URL
and operator key, or a signed server's relay URL and `RelayRead.SESSION`."""

#: Ceiling on one server's catalogue read, so a slow server delays the first
#: approval decision for its tools by at most this long.
CATALOGUE_TIMEOUT_S = 10.0

#: Ceiling on a signed server's read through the relay. The relay holds a listing whose
#: turn is not bound for as long as `CATALOGUE_TIMEOUT_S`; a read made mid-turn is
#: answered at once, so a slower one fails closed here instead of waiting that out.
RELAY_CATALOGUE_TIMEOUT_S = 3.0

# Server URLs whose catalogue read already failed loudly in this process. A
# server that refuses the read (a personal sign-in, no hints served) refuses it
# every turn, so later failures log at info.
_warned_urls: set[str] = set()


def annotations_from_mcp(tool: Mapping[str, JsonValue]) -> ToolAnnotations | None:
    """The two hints `classify_tool` reads, from one `tools/list` entry.

    A hint that is absent or not a boolean is `None`; a tool with neither
    hint answers `None`, which leaves the name to decide.
    """
    raw = tool.get("annotations")
    if not isinstance(raw, dict):
        return None
    read_only = raw.get("readOnlyHint")
    destructive = raw.get("destructiveHint")
    hints = ToolAnnotations(
        read_only_hint=read_only if isinstance(read_only, bool) else None,
        destructive_hint=destructive if isinstance(destructive, bool) else None,
    )
    if hints.read_only_hint is None and hints.destructive_hint is None:
        return None
    return hints


def agent_mcp_token_for(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> TokenFor:
    """The agent-wide credential for a server URL, or `None` when none is stored."""

    async def _token_for(url: str) -> str | None:
        if fernet is None:
            return None
        credentials = await resolve_agent_mcp_credentials(
            sessionmaker=sessionmaker, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
        )
        return next(
            (c.token for c in credentials if same_mcp_url(c.mcp_server_url, url)),
            None,
        )

    return _token_for


def relay_catalogues(
    identity: McpIdentitySettings,
    *,
    public_url: str | None,
    workspace: str | None,
    agent_name: str,
) -> RelayCatalogues:
    """Where each identity relay server's catalogue is read. A bearer server: its upstream
    URL with its bearer key (none when no key is set). A signed server: the relay URL
    itself, as only the relay signs callers (`RelayRead.SESSION`).
    A server the relay would refuse this workspace (`<platform>:<id>`) or agent is left
    out, as the relay route applies the same allowlists."""
    if public_url is None:
        return {}
    base = relay_base(public_url)

    def read_at(server: SignedIdentityServer) -> tuple[str, str | None | RelayRead]:
        if server.auth == "signed":
            return base + server.name, RelayRead.SESSION
        key = identity.bearers.get(server.name)
        return server.url, key.get_secret_value() if key else None

    return {
        canonical_mcp_url(base + server.name): read_at(server)
        for server in identity.servers
        if (server.workspaces is None or workspace in server.workspaces)
        and (not server.agents or agent_name in server.agents)
    }


async def tenant_relay_catalogues(
    identity: McpIdentitySettings,
    *,
    public_url: str | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_name: str,
) -> RelayCatalogues:
    """`relay_catalogues` for a tenant's workspace, read only when a relay server exists."""
    if not identity.servers:
        return {}
    async with sessionmaker() as db:
        tenant = await get_tenant(db, tenant_id)
    workspace = f"{tenant.platform}:{tenant.external_id}" if tenant is not None else None
    return relay_catalogues(
        identity, public_url=public_url, workspace=workspace, agent_name=agent_name
    )


def session_relay_token(
    client: AsyncAnthropic,
    *,
    vault_ids: Sequence[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: SecretStr | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: Scope,
) -> RelayToken | None:
    """The `relay_token` of one session: a twin of the relay credential among the vaults
    it mounts (`vault_ids`), for its account and executing agent, revoked when the read
    ends (`mcp_vault.relay_read_token`). None without a signing secret, so no signed
    server is read."""
    if jwt_secret is None:
        return None
    secret = jwt_secret.get_secret_value().encode()

    def _token(relay_url: str) -> AbstractAsyncContextManager[str | None]:
        return relay_read_token(
            client,
            vault_ids=vault_ids,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=secret,
            relay_url=relay_url,
            clock=lambda: dt.datetime.now(dt.UTC),
            session_factory=sessionmaker,
            scope=scope,
        )

    return _token


async def no_mcp_token(url: str) -> str | None:
    """Read every catalogue anonymously: no stored credential can be resolved."""
    return None


def mcp_annotation_lookup(
    *,
    server_urls: Mapping[str, str],
    token_for: TokenFor,
    read_catalogue: CatalogueReader | None = None,
    relays: RelayCatalogues | None = None,
    relay_token: RelayToken | None = None,
) -> AnnotationLookup:
    """Capture a session's server URLs; list each server's tools at most once.

    `relay_token` gives the credential a signed relay server is read with, for that read
    alone; without it, or when it gives None, that server is not read and the name decides."""
    catalogues: dict[str, asyncio.Task[Mapping[str, ToolAnnotations]]] = {}

    async def _catalogue(server_name: str, url: str) -> Mapping[str, ToolAnnotations]:
        try:
            async with asyncio.timeout(CATALOGUE_TIMEOUT_S):
                reader = read_catalogue or read_mcp_catalogue
                # Trust is by attached name: a relay URL under another name is not this server.
                canonical = canonical_mcp_url(url)
                relayed = (relays or {}).get(canonical)
                if canonical.rsplit("/", 1)[-1] != server_name:
                    relayed = None
                if relayed is None:
                    tools = await reader(url, await token_for(url))
                else:
                    target, key = relayed
                    if not isinstance(key, RelayRead):
                        tools = await reader(target, key)
                    elif relay_token is None:
                        raise ValueError("no relay credential for this session")
                    else:
                        # Only at Daimon's own relay URL, from settings, and only with the
                        # session's own credential: never anonymously, never upstream.
                        # The credential ends when this block does.
                        async with relay_token(target) as twin:
                            if twin is None:
                                raise ValueError("no relay credential for this session")
                            async with asyncio.timeout(RELAY_CATALOGUE_TIMEOUT_S):
                                tools = await reader(target, twin)
        except Exception as err:
            first = url not in _warned_urls
            _warned_urls.add(url)
            (log.warning if first else log.info)(
                "tool_safety.annotations_unavailable", server=server_name, error=str(err)
            )
            return {}
        out: dict[str, ToolAnnotations] = {}
        for tool in tools:
            name = tool.get("name")
            hints = annotations_from_mcp(tool)
            if isinstance(name, str) and hints is not None:
                out[name] = hints
        return out

    async def _lookup(call: ToolCall) -> ToolAnnotations | None:
        name = call.server_name or ""
        url = server_urls.get(name)
        if url is None:
            return None
        if name not in catalogues:
            catalogues[name] = asyncio.ensure_future(_catalogue(name, url))
        return (await asyncio.shield(catalogues[name])).get(call.tool_name)

    return _lookup
