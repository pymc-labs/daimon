"""Read third-party MCP tools' own annotations for the tool-safety deciders.

Managed Agents runs attached MCP servers itself and does not forward their
`tools/list` annotations, so `classify_tool` only saw the tool's name: a read
named noun-first (`memory_flag_list`) counted as a write and asked for
approval. `mcp_annotation_lookup` closes that gap the way `agent_rule_lookup`
closes the rule one: the approval decider asks it for the blocked call's
`ToolAnnotations`, and it lists that server's tools once per turn.

Which servers count is one rule, `annotation_source`: a server attached at this
deployment's identity relay is trusted by the relay entry its URL names, whatever name
it is attached under, and any other server by its attached name, which an entry's
name never is. The deciders ask only
for the servers that rule passed (`SessionAnnotationLookup.servers`).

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
the read. Where no usable hint comes back for a tool (a failed read, a list silent
on the tool, a hint set aside for a pin under the relay entry's name),
`mcp_annotation_lookup`'s rule decides: the name, when the read was the one a listed
name always had or no earlier read could have answered; a write, when another
reader was used or none and an earlier read could have. The lookup can only make a
tool a read when its own server says `readOnlyHint: true`, and `classify_tool` still
treats `destructiveHint: true` as a write.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Literal

import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials
from daimon.core.mcp_identity import relay_base
from daimon.core.mcp_oauth.discovery import read_mcp_catalogue
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.mcp_vault import relay_read_token
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import (
    WITHHELD_ANNOTATIONS,
    SessionAnnotationLookup,
    ToolAnnotations,
    ToolCall,
)
from mux.contracts.ids import Scope
from pydantic import JsonValue, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    # Type only: `daimon.core.turn` imports this module through `turn.run`.
    from daimon.core.config import McpIdentitySettings, SignedIdentityServer

__all__ = [
    "RelayCatalogues",
    "RelayEntry",
    "RelayRead",
    "RelayToken",
    "agent_mcp_token_for",
    "annotation_source",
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


@dataclass(frozen=True)
class RelayEntry:
    """One identity relay server, and where its catalogue is read: a bearer server's
    upstream URL and operator key, or a signed server's relay URL and `RelayRead.SESSION`."""

    name: str
    url: str
    key: str | None | RelayRead = field(repr=False)


@dataclass(frozen=True)
class RelayCatalogues:
    """This deployment's identity relay, from settings: its base URL (canonical, ending
    `/`; None without a public URL), the entries this workspace and agent may use, by
    canonical relay URL, and the name of every configured entry, usable or not.

    `own_reads` is whether this path read a listed entry at the entry's own catalogue
    before trust went by relay entry. A path that passed no relay context then (the
    hand-over checkpoint, `daimon run`) read every listed server at its attached URL with
    the stored agent-wide credential; for it an entry's own catalogue is another reader."""

    base: str | None = None
    entries: Mapping[str, RelayEntry] = field(default_factory=dict[str, RelayEntry])
    names: frozenset[str] = frozenset()
    own_reads: bool = True


def annotation_source(
    name: str, url: str, *, trusted: Collection[str], relays: RelayCatalogues | None
) -> RelayEntry | Literal["direct"] | None:
    """Whether the server attached as `name` at `url` is trusted for annotations
    (`ToolSafetyPolicy.trusted_annotations`), and how its catalogue is read; None when not.

    A server attached at this deployment's relay is the relay entry its URL names, so the
    entry decides, never the attached name: trusted only when its canonical URL is exactly
    a usable entry's and that entry's name is listed. A listed name at a relay URL that
    names another entry, an unknown one, or none is not trusted, so a name cannot borrow
    an entry's trust or its credential. Any URL under the relay base counts as a relay
    URL here: the prefix only ever refuses.

    Any other server is trusted by its attached name and read at its own URL, unless that
    name is a configured relay entry's: an entry's name gives trust only through the
    entry's own relay URL, so a server attached elsewhere under it (another form of the
    relay URL included, or any URL where no public URL says where the relay is) borrows
    nothing. With no `relays` the deployment's entries are unknown, so no server is
    trusted: a name that could be an entry's never decides. A caller that knows there
    are none passes an empty `RelayCatalogues()`.
    """
    if relays is None:
        return None
    canonical = canonical_mcp_url(url)
    if relays.base is not None and (canonical + "/").startswith(relays.base):
        entry = relays.entries.get(canonical)
        return entry if entry is not None and entry.name in trusted else None
    if name in relays.names:
        return None
    return "direct" if name in trusted else None


#: Ceiling on one server's catalogue read, so a slow server delays the first
#: approval decision for its tools by at most this long.
CATALOGUE_TIMEOUT_S = 10.0

#: Ceiling on a signed server's read through the relay. The relay holds a listing whose
#: turn is not bound for as long as `CATALOGUE_TIMEOUT_S`; a read made mid-turn is
#: answered at once, so a slower one fails closed here instead of waiting that out.
RELAY_CATALOGUE_TIMEOUT_S = 3.0

#: Ceiling on the look for a stored agent-wide credential that decides a tool when no
#: list was got; past it one is taken to be stored, and the tool is a write.
STORED_CREDENTIAL_TIMEOUT_S = 3.0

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
    agent_id: uuid.UUID | None = None,
    own_reads: bool = True,
    _ordinary: tuple[SignedIdentityServer, ...] | None = None,
) -> RelayCatalogues:
    """This deployment's relay and where each of its servers' catalogues is read. A bearer
    server: its upstream URL with its bearer key (none when no key is set). A signed
    server: the relay URL itself, as only the relay signs callers (`RelayRead.SESSION`).
    A server the relay would refuse this workspace (`<platform>:<id>`) or agent is left
    out, as the relay route applies the same allowlists (`signed_server_access`: an entry is the
    agent's name or its id, and with no `agent_id` only a name can match); its name is still
    recorded."""
    ordinary = _ordinary if _ordinary is not None else identity.ordinary_servers
    names = frozenset(server.name for server in ordinary) | identity.door_names
    if public_url is None:
        return RelayCatalogues(names=names, own_reads=own_reads)
    base = relay_base(public_url)

    def entry(server: SignedIdentityServer) -> RelayEntry:
        if server.auth == "signed":
            return RelayEntry(server.name, base + server.name, RelayRead.SESSION)
        key = identity.bearers.get(server.name)
        return RelayEntry(server.name, server.url, key.get_secret_value() if key else None)

    return RelayCatalogues(
        base=base,
        names=names,
        own_reads=own_reads,
        entries={
            canonical_mcp_url(base + server.name): entry(server)
            for server in ordinary
            if (server.workspaces is None or workspace in server.workspaces)
            and (not server.agents or server.lists_agent(name=agent_name, agent_id=agent_id))
        },
    )


async def tenant_relay_catalogues(
    identity: McpIdentitySettings,
    *,
    public_url: str | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_name: str,
    agent_id: uuid.UUID | None = None,
) -> RelayCatalogues:
    """`relay_catalogues` for a tenant's workspace, read only when a relay server exists."""
    ordinary = identity.ordinary_servers
    if not ordinary:
        return relay_catalogues(
            identity, public_url=public_url, workspace=None, agent_name="", _ordinary=ordinary
        )
    async with sessionmaker() as db:
        tenant = await get_tenant(db, tenant_id)
    workspace = f"{tenant.platform}:{tenant.external_id}" if tenant is not None else None
    return relay_catalogues(
        identity,
        public_url=public_url,
        workspace=workspace,
        agent_name=agent_name,
        agent_id=agent_id,
        _ordinary=ordinary,
    )


def _decides(hint: ToolAnnotations | None) -> bool:
    """Whether a hint classifies its tool (`classify_tool`): it says the tool writes, or
    that it only reads."""
    return hint is not None and (hint.destructive_hint is True or hint.read_only_hint is not None)


def session_relay_token(
    client: AsyncAnthropic,
    *,
    vault_ids: Sequence[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: SecretStr | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: Scope,
    receiver_vault_id: str | None = None,
    receiver_urls: Sequence[str] = (),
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
            receiver_vault_id=receiver_vault_id,
            receiver_urls=receiver_urls,
        )

    return _token


async def no_mcp_token(url: str) -> str | None:
    """Read every catalogue anonymously: no stored credential can be resolved."""
    return None


def mcp_annotation_lookup(
    *,
    server_urls: Mapping[str, str],
    trusted: Collection[str],
    token_for: TokenFor,
    relays: RelayCatalogues | None,
    read_catalogue: CatalogueReader | None = None,
    relay_token: RelayToken | None = None,
) -> SessionAnnotationLookup:
    """Capture a session's attached servers (name to URL); list each trusted server's
    tools at most once. `trusted` is the operator's list; `annotation_source` says which
    attached servers it covers, and the lookup answers for no other. `relays` is the
    deployment's relay from settings; None, where no settings are at hand, trusts none.
    `relay_token` gives the credential a signed relay server is read with, for that read
    alone.

    One rule decides a tool when no usable hint comes back for it from its server, which
    is on the operator's list or trusted through its relay entry. Before trust went by relay entry,
    a listed attached name was read like this: a usable relay
    entry attached under its own name at its own catalogue (a bearer entry upstream with
    the operator key, a signed one through the relay as the session); any other server at
    its attached URL with the agent-wide credential stored for it.

    - That same read was made here: its word stands. A hint decides; a list with no
      hint for the tool, or a failed read (a refusal, a timeout, a bad page), leaves
      the name to decide, as it did then.
    - Otherwise another reader was used, or none: the server is not trusted here, a
      signed entry has no session credential on this path, the server is trusted under
      another name than its entry's, or the path read no entry's own catalogue then
      (`RelayCatalogues.own_reads`). A hint another reader does give still counts: one
      that holds the tool back always, a read-only one as `annotation_use` allows. But
      where it gives none for the tool (no list, or a list silent on it, as a server
      may list per asker) the question is whether the old read could have got a list,
      and so a hint that held the tool back (`_old_read_could_answer`). It could: the
      tool is a write. It could not: the name decides, as it did then.

    The second case only concerns a server the operator listed by its attached name:
    an unlisted one had no read then, and with no hint its name decides."""
    sources = {
        name: source
        for name, url in server_urls.items()
        if (source := annotation_source(name, url, trusted=trusted, relays=relays)) is not None
    }
    answers: dict[str, asyncio.Task[bool]] = {}

    async def _old_read_could_answer(server_name: str) -> bool:
        """Whether the read made before trust went by relay entry could have got a list
        from this server. A server of its own answers whoever asks, so: yes, as with no
        relay context to say the URL is this deployment's relay. At the relay only the
        relay answers, and only a credential it takes, so: only if an agent-wide
        credential is stored for the URL. A store that fails or stalls counts as one
        stored. Asked at most once a server, and only when another reader than the old
        one gave no hint for a tool."""
        if server_name not in answers:
            url = server_urls[server_name]

            async def _could() -> bool:
                at_relay = (
                    relays is not None
                    and relays.base is not None
                    and (canonical_mcp_url(url) + "/").startswith(relays.base)
                )
                if not at_relay:
                    return True
                try:
                    async with asyncio.timeout(STORED_CREDENTIAL_TIMEOUT_S):
                        return await token_for(url) is not None
                except Exception:  # boundary: an unreadable store is "may exist"
                    return True

            answers[server_name] = asyncio.ensure_future(_could())
        return await asyncio.shield(answers[server_name])

    catalogues: dict[str, asyncio.Task[tuple[Mapping[str, ToolAnnotations], bool]]] = {}

    async def _catalogue(server_name: str, url: str) -> tuple[Mapping[str, ToolAnnotations], bool]:
        """The server's hints by tool, and whether the reader was the old one: a direct
        server's, or a relay entry's under its own name, once the request is sent, on a
        path that read entries so then. A failed read gives no hints."""
        source = sources[server_name]
        own = relays is not None and relays.own_reads
        as_before = not isinstance(source, RelayEntry)
        try:
            async with asyncio.timeout(CATALOGUE_TIMEOUT_S):
                reader = read_catalogue or read_mcp_catalogue
                if not isinstance(source, RelayEntry):
                    tools = await reader(url, await token_for(url))
                elif not isinstance(source.key, RelayRead):
                    as_before = own and source.name == server_name
                    tools = await reader(source.url, source.key)
                elif relay_token is None:
                    raise ValueError("no relay credential for this session")
                else:
                    # Only at Daimon's own relay URL, from settings, and only with the
                    # session's own credential: never anonymously, never upstream.
                    # The credential ends when this block does.
                    async with relay_token(source.url) as twin:
                        if twin is None:
                            raise ValueError("no relay credential for this session")
                        as_before = own and source.name == server_name
                        async with asyncio.timeout(RELAY_CATALOGUE_TIMEOUT_S):
                            tools = await reader(source.url, twin)
        except Exception as err:
            first = url not in _warned_urls
            _warned_urls.add(url)
            (log.warning if first else log.info)(
                "tool_safety.annotations_unavailable", server=server_name, error=str(err)
            )
            return {}, as_before
        out: dict[str, ToolAnnotations] = {}
        for tool in tools:
            name = tool.get("name")
            hints = annotations_from_mcp(tool)
            if isinstance(name, str) and hints is not None:
                out[name] = hints
        return out, as_before

    async def _lookup(call: ToolCall) -> ToolAnnotations | None:
        name = call.server_name or ""
        if name not in sources:
            return None
        if name not in catalogues:
            catalogues[name] = asyncio.ensure_future(_catalogue(name, server_urls[name]))
        listed, as_before = await asyncio.shield(catalogues[name])
        hint = listed.get(call.tool_name)
        if as_before or name not in trusted or _decides(hint):
            return hint
        # Another reader than the old one, with no word on this tool.
        return WITHHELD_ANNOTATIONS if await _old_read_could_answer(name) else hint

    return SessionAnnotationLookup(
        servers=frozenset(sources),
        trusted=frozenset(trusted),
        read=_lookup,
        unlisted=_old_read_could_answer,
        # The entry each relay server was trusted through: a pin or a denial under that
        # name stops the tool's read-only hint from counting (`annotation_use`), no more.
        entries={
            name: source.name for name, source in sources.items() if isinstance(source, RelayEntry)
        },
    )
