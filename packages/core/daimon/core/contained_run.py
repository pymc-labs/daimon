"""The ceiling and frozen grant for an unattended contained run.

Connector reads are supplied by the live declaration when the ceiling is built.
The prepared grant freezes its reads and hashes them with every other allowance.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

from daimon.core.agent_record_facts import server_rules
from daimon.core.agent_record_ids import is_record
from daimon.core.capability_tools import ISOLATED_AGENT_TOOLS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_daimon_tools import get_enabled_daimon_tools
from daimon.core.stores.contained_run import (
    connection_for_server,
    connector_allows,
    consent_for_server,
    private_fire_routine_id,
    record_definition,
    watch_row,
)
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    operator_denied_key,
)
from mux.contracts.resources import AgentSpec, MCPConnection
from sqlalchemy.exc import SQLAlchemyError

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
MAX_GRANT_BYTES = 65536

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.stores.domain import McpTokenRow
    from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class RunIdentity:
    kind: str
    id: uuid.UUID
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: str
    channel_id: str | None = None
    platform: str | None = None


@dataclass(frozen=True)
class AgentIdentity:
    tenant_id: uuid.UUID
    id: str


@dataclass(frozen=True)
class KeptElsewhere:
    """The admitted agent id belongs to the provider that keeps its definition."""


KEPT_ELSEWHERE = KeptElsewhere()


async def definition_now(
    session: AsyncSession, agent: AgentIdentity
) -> AgentSpec | KeptElsewhere | None:
    """Read an exact live local definition; never turn a missing record into a provider agent."""
    if agent.id.startswith("agent_"):
        return KEPT_ELSEWHERE
    if not is_record(agent.id):
        return None
    return await record_definition(session, tenant_id=agent.tenant_id, agent_id=agent.id)


@dataclass(frozen=True)
class ContainedRun:
    kind: str
    daimon_tools: frozenset[str]
    builtins: frozenset[str]
    skills: tuple[tuple[str, str], ...]
    servers: tuple[tuple[str, str], ...]
    connector_reads: tuple[tuple[str, frozenset[str]], ...] = ()
    agent_id: str = ""
    own_url: str | None = None
    definition_urls: tuple[tuple[str, str], ...] = ()
    definition_skills: tuple[tuple[str, str], ...] = ()
    consent_servers: tuple[str, ...] = ()
    connection_servers: tuple[str, ...] = ()
    agent_name: str | None = None

    def __post_init__(self) -> None:
        names = [name for name, _ in self.servers]
        if (
            not self.kind
            or DAIMON_SERVER_NAME in names
            or len(names) != len(set(names))
            or len(self.connector_reads) != len({name for name, _ in self.connector_reads})
            or any(name not in names for name, _ in self.connector_reads)
            or len(self.definition_urls) != len({name for name, _ in self.definition_urls})
            or any(name not in names for name, _ in self.definition_urls)
            or any(name not in dict(self.definition_urls) for name, _ in self.connector_reads)
            or any(pin not in self.skills for pin in self.definition_skills)
            or len(self.consent_servers) != len(set(self.consent_servers))
            or any(name not in names for name in self.consent_servers)
            or len(self.connection_servers) != len(set(self.connection_servers))
            or any(name not in names for name in self.connection_servers)
        ):
            raise ValueError("invalid contained run policy")

    def granted(self, target: AgentSpec) -> ContainedGrant:
        """Freeze only tools the prepared target offers with no pending approval."""
        servers = target.mcp_servers or ()
        by_name = {server.name: server for server in servers}
        if len(by_name) != len(servers):
            raise ValueError("duplicate prepared server")

        def allowed(name: str, url: str | None = None) -> frozenset[str]:
            server = by_name.get(name)
            if server is None or (url is not None and server.url != url):
                return frozenset[str]()
            names = server.tool_policy.get("allowed_tools")
            if not isinstance(names, list) or not all(isinstance(item, str) for item in names):
                return frozenset[str]()
            return frozenset(cast(list[str], names))

        own = (
            self.daimon_tools & allowed(DAIMON_SERVER_NAME, self.own_url)
            if self.own_url
            else frozenset[str]()
        )
        reads = tuple(
            (name, declared & allowed(name, url))
            for name, url in self.servers
            for listed_name, declared in self.connector_reads
            if listed_name == name
        )
        reads = tuple((name, tools) for name, tools in reads if tools)
        kept_names = {name for name, _ in reads}
        target_skills = {(skill.id, skill.version) for skill in target.skills or ()}
        granted_skills = tuple(pin for pin in self.skills if pin in target_skills)
        target_builtins = {
            tool.name
            for tool in target.tools or ()
            if tool.kind == "builtin" and tool.permission == "auto"
        }
        return ContainedGrant(
            kind=self.kind,
            daimon_tools=own,
            builtins=self.builtins & target_builtins,
            skills=granted_skills,
            servers=tuple(pair for pair in self.servers if pair[0] in kept_names),
            connector_reads=reads,
            agent_id=self.agent_id,
            own_url=self.own_url,
            definition_urls=tuple(pair for pair in self.definition_urls if pair[0] in kept_names),
            definition_skills=tuple(pin for pin in self.definition_skills if pin in granted_skills),
            consent_servers=tuple(name for name in self.consent_servers if name in kept_names),
            connection_servers=tuple(
                name for name in self.connection_servers if name in kept_names
            ),
            agent_name=target.name,
        )


@dataclass(frozen=True)
class ContainedGrant:
    kind: str
    daimon_tools: frozenset[str]
    builtins: frozenset[str]
    skills: tuple[tuple[str, str], ...]
    servers: tuple[tuple[str, str], ...]
    connector_reads: tuple[tuple[str, frozenset[str]], ...]
    agent_id: str = ""
    own_url: str | None = None
    definition_urls: tuple[tuple[str, str], ...] = ()
    definition_skills: tuple[tuple[str, str], ...] = ()
    consent_servers: tuple[str, ...] = ()
    connection_servers: tuple[str, ...] = ()
    agent_name: str | None = None
    binding: RunIdentity | None = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        names = [name for name, _ in self.servers]
        read_names = [name for name, _ in self.connector_reads]
        if (
            not self.kind
            or DAIMON_SERVER_NAME in names
            or len(names) != len(set(names))
            or len(read_names) != len(set(read_names))
            or any(name not in names for name in read_names)
            or len(self.definition_urls) != len({name for name, _ in self.definition_urls})
            or any(name not in names for name, _ in self.definition_urls)
            or any(name not in dict(self.definition_urls) for name in read_names)
            or any(pin not in self.skills for pin in self.definition_skills)
            or len(self.consent_servers) != len(set(self.consent_servers))
            or any(name not in names for name in self.consent_servers)
            or len(self.connection_servers) != len(set(self.connection_servers))
            or any(name not in names for name in self.connection_servers)
        ):
            raise ValueError("invalid contained grant")

    def to_record(self) -> dict[str, object]:
        return {
            "kind": self.kind,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "own_url": self.own_url,
            "definition_urls": [list(pair) for pair in sorted(self.definition_urls)],
            "definition_skills": [list(pin) for pin in sorted(self.definition_skills)],
            "consent_servers": sorted(self.consent_servers),
            "connection_servers": sorted(self.connection_servers),
            "daimon_tools": sorted(self.daimon_tools),
            "builtins": sorted(self.builtins),
            "skills": [list(pin) for pin in sorted(self.skills)],
            "servers": [list(pair) for pair in sorted(self.servers)],
            "connector_reads": [
                [name, sorted(reads)] for name, reads in sorted(self.connector_reads)
            ],
        }

    def _encoded(self) -> bytes:
        encoded = json.dumps(self.to_record(), sort_keys=True, separators=(",", ":")).encode()
        if len(encoded) > MAX_GRANT_BYTES:
            raise ValueError("contained grant exceeds size limit")
        return encoded

    def digest(self, run: RunIdentity) -> str:
        """Bind every allowance to the run and its credential's own place."""
        self._encoded()
        payload = {
            "grant": self.to_record(),
            "run": {
                "kind": run.kind,
                "id": str(run.id),
                "tenant_id": str(run.tenant_id),
                "account_id": str(run.account_id),
                "agent_id": run.agent_id,
                "platform": run.platform,
                "channel_id": run.channel_id,
            },
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    @classmethod
    def from_record(cls, value: object) -> ContainedGrant | None:
        """Read only the canonical bounded row shape; malformed rows refuse."""
        if not isinstance(value, dict):
            return None
        row = cast(dict[str, object], value)
        if set(row) != {
            "kind",
            "agent_id",
            "agent_name",
            "own_url",
            "definition_urls",
            "definition_skills",
            "consent_servers",
            "connection_servers",
            "daimon_tools",
            "builtins",
            "skills",
            "servers",
            "connector_reads",
        }:
            return None

        def strings(raw: object) -> tuple[str, ...] | None:
            if not isinstance(raw, list) or not all(
                isinstance(item, str) for item in cast(list[object], raw)
            ):
                return None
            return tuple(cast(list[str], raw))

        def pairs(raw: object) -> tuple[tuple[str, str], ...] | None:
            if not isinstance(raw, list):
                return None
            result: list[tuple[str, str]] = []
            for item in cast(list[object], raw):
                if not isinstance(item, list) or len(cast(list[object], item)) != 2:
                    return None
                left, right = cast(list[object], item)
                if not isinstance(left, str) or not isinstance(right, str):
                    return None
                result.append((left, right))
            return tuple(result)

        try:
            kind = row["kind"]
            agent_id = row["agent_id"]
            agent_name = row["agent_name"]
            own_url = row["own_url"]
            own, builtins = strings(row["daimon_tools"]), strings(row["builtins"])
            skills, servers = pairs(row["skills"]), pairs(row["servers"])
            definition_urls = pairs(row["definition_urls"])
            definition_skills = pairs(row["definition_skills"])
            consent_servers = strings(row["consent_servers"])
            connection_servers = strings(row["connection_servers"])
            raw_reads = row["connector_reads"]
            if (
                not isinstance(kind, str)
                or not kind
                or not isinstance(agent_id, str)
                or (agent_name is not None and not isinstance(agent_name, str))
                or (own_url is not None and not isinstance(own_url, str))
            ):
                return None
            if (
                own is None
                or builtins is None
                or skills is None
                or servers is None
                or definition_urls is None
                or definition_skills is None
                or consent_servers is None
                or connection_servers is None
            ):
                return None
            if not isinstance(raw_reads, list):
                return None
            reads: list[tuple[str, frozenset[str]]] = []
            for item in cast(list[object], raw_reads):
                if not isinstance(item, list) or len(cast(list[object], item)) != 2:
                    return None
                name, raw_tools = cast(list[object], item)
                tools = strings(raw_tools)
                if not isinstance(name, str) or tools is None:
                    return None
                reads.append((name, frozenset(tools)))
            grant = cls(
                kind,
                frozenset(own),
                frozenset(builtins),
                skills,
                servers,
                tuple(reads),
                agent_id,
                own_url,
                definition_urls,
                definition_skills,
                consent_servers,
                connection_servers,
                agent_name,
            )
            if grant.to_record() != row:
                return None
            grant._encoded()
            return grant
        except (TypeError, ValueError):
            return None


@dataclass(frozen=True)
class ContainedClaim:
    kind: str
    digest: str
    id: uuid.UUID

    @classmethod
    def of(cls, grant: ContainedGrant, run: RunIdentity) -> ContainedClaim:
        return cls(grant.kind, grant.digest(run), run.id)

    def as_dict(self) -> dict[str, str | bool]:
        return {"kind": self.kind, "digest": self.digest, "id": str(self.id)}


def parse_contained_claim(value: object) -> ContainedClaim | None:
    """Accept only the signed claim's exact shape, for any nonempty kind."""
    if not isinstance(value, Mapping):
        return None
    claim = cast(Mapping[str, object], value)
    if set(claim) != {"kind", "digest", "id"}:
        return None
    kind, digest, run_id = claim["kind"], claim["digest"], claim["id"]
    if not isinstance(kind, str) or not kind or not isinstance(digest, str):
        return None
    if _DIGEST.fullmatch(digest) is None or not isinstance(run_id, str):
        return None
    try:
        return ContainedClaim(kind, digest, uuid.UUID(run_id))
    except ValueError:
        return None


def verified_grant(claim: ContainedClaim, row: McpTokenRow) -> ContainedGrant | None:
    """The signed digest must cover the exact grant on this provider credential."""
    if row.kind != "agent" or row.surface != "provider_turn":
        return None
    grant = ContainedGrant.from_record(row.contained)
    if grant is None:
        return None
    if (
        row.agent_id is None
        or not grant.agent_id
        or str(derive_agent_uuid(tenant_id=row.tenant_id, ma_agent_id=grant.agent_id))
        != row.agent_id
    ):
        return None
    run = RunIdentity(
        claim.kind,
        claim.id,
        row.tenant_id,
        row.account_id,
        grant.agent_id,
        row.channel_id,
        row.platform,
    )
    if (grant.kind, grant.digest(run)) != (claim.kind, claim.digest):
        return None
    return replace(grant, binding=run)


async def _private_authority(
    session: AsyncSession, settings: Settings | None, run: RunIdentity, session_id: str | None
) -> bool:
    del session_id
    from daimon.core.routine_approval import private_run_authority
    from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
    from daimon.core.stores.identity import find_platform_principal
    from daimon.core.stores.routines import get_routine
    from daimon.core.stores.tenants import get_tenant

    routine_id = await private_fire_routine_id(session, tenant_id=run.tenant_id, fire_id=run.id)
    if routine_id is None:
        return False
    routine = await get_routine(session, routine_id, tenant_id=run.tenant_id)
    tenant = await get_tenant(session, run.tenant_id)
    owner = (
        await find_platform_principal(
            session,
            tenant_id=run.tenant_id,
            platform=run.platform,
            external_id=routine.created_by_user_id,
        )
        if routine is not None
        and routine.created_by_user_id is not None
        and run.platform is not None
        else None
    )
    return (
        routine is not None
        and tenant is not None
        and tenant.platform == run.platform
        and run.channel_id is not None
        and run.channel_id.startswith(DM_SCOPE_PREFIX)
        and owner is not None
        and owner.account_id == run.account_id
        and routine.agent_id == run.agent_id
        and await private_run_authority(session, settings, routine, run.id)
    )


async def _watch_authority(
    session: AsyncSession, settings: Settings | None, run: RunIdentity, session_id: str | None
) -> bool:
    del settings
    from daimon.core.continuity.watch_turn import watch_delivery_place
    from daimon.core.errors import WatchFeatureUnreadable
    from daimon.core.stores.turn_origins import get_session_origin
    from daimon.core.stores.watches import live_conversation, watch_runs

    wake = await watch_row(session, tenant_id=run.tenant_id, watch_id=run.id)
    if wake is None:
        return False
    if (
        run.platform is None
        or wake.platform != run.platform
        or wake.target_ma_agent_id != run.agent_id
        or wake.requester_account_id != run.account_id
    ):
        return False
    try:
        active = await watch_runs(session, wake, now=datetime.now(UTC))
    except WatchFeatureUnreadable:
        return False
    if active is None:
        return False
    if session_id is None:
        return run.channel_id == wake.parent_channel_id
    if run.channel_id is None:
        return False
    if active.watch.delivery == "dm":
        from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX

        if run.channel_id != f"{DM_SCOPE_PREFIX}{wake.idempotency_key}":
            return False
    origin = await get_session_origin(
        session,
        tenant_id=run.tenant_id,
        account_id=run.account_id,
        platform=run.platform,
        chat_session_id=session_id,
        now=datetime.now(UTC),
    )
    if (
        origin is None
        or origin.attended
        or origin.responder_ma_agent_id != run.agent_id
        or origin.thread_id != run.channel_id
    ):
        return False
    live = await live_conversation(
        session,
        tenant_id=run.tenant_id,
        platform=run.platform,
        channel_id=origin.parent_channel_id,
        thread_id=run.channel_id,
        account_id=run.account_id,
        agent_id=run.agent_id,
    )
    return (
        live is not None
        and live.session_id == session_id
        and (live.selfhosted or live.chat_session_id == origin.chat_session_id)
        and watch_delivery_place(
            wake,
            active.watch,
            active.firing,
            origin,
            session_id=session_id,
            thread_id=run.channel_id,
        )
    )


def _private_policy(
    settings: Settings | None, source: ContainedRun | ContainedGrant
) -> tuple[frozenset[str], Mapping[str, frozenset[str]]]:
    del source
    from daimon.core.private_job import PRIVATE_DAIMON_TOOLS, attached_reads

    return PRIVATE_DAIMON_TOOLS, attached_reads(settings)


def _watch_policy(
    settings: Settings | None, source: ContainedRun | ContainedGrant
) -> tuple[frozenset[str], Mapping[str, frozenset[str]]] | None:
    from daimon.core.continuity.watch_turn import read_report_policy
    from daimon.core.tool_safety import classify_tool

    if settings is None:
        return None
    policy = read_report_policy(settings.tool_safety)
    declared = {
        name: frozenset(
            tool
            for tool in tools
            if classify_tool(policy, server_name=name, tool_name=tool) == "read"
        )
        for name, tools in source.connector_reads
    }
    return frozenset[str](), declared


@dataclass(frozen=True)
class _Kind:
    authority: Callable[[AsyncSession, Settings | None, RunIdentity, str | None], Awaitable[bool]]
    policy: Callable[
        [Settings | None, ContainedRun | ContainedGrant],
        tuple[frozenset[str], Mapping[str, frozenset[str]]] | None,
    ]


_KINDS: Mapping[str, _Kind] = {
    "private_job": _Kind(_private_authority, _private_policy),
    "watch_report": _Kind(_watch_authority, _watch_policy),
}


async def authority(
    session: AsyncSession,
    settings: Settings | None,
    run: RunIdentity,
    *,
    session_id: str | None = None,
) -> bool:
    """Check only the live run, without using its prepared tool grant."""
    kind = _KINDS.get(run.kind)
    if kind is None:
        return False
    try:
        return await kind.authority(session, settings, run, session_id)
    except (SQLAlchemyError, ValueError):
        return False


def _contains(run: ContainedRun | ContainedGrant, server: str, tool: str) -> bool:
    if server == DAIMON_SERVER_NAME:
        return tool in run.daimon_tools
    return any(name == server and tool in reads for name, reads in run.connector_reads)


async def _row_allows(
    session: AsyncSession,
    settings: Settings | None,
    run: RunIdentity,
    source: ContainedRun | ContainedGrant,
    server: str,
    tool: str,
    *,
    require_consent: bool = False,
    require_connection: bool = False,
) -> bool:
    if settings is None:
        return False
    safety = settings.tool_safety
    if (server == DAIMON_SERVER_NAME or safety.enabled) and operator_denied_key(
        safety, server_name=server, tool_name=tool, own=server == DAIMON_SERVER_NAME
    ) is not None:
        return False
    if server != DAIMON_SERVER_NAME and not await connector_allows(
        session,
        tenant_id=run.tenant_id,
        account_id=run.account_id,
        server=server,
        tool=tool,
        prepared_url=dict(source.definition_urls).get(server),
        agent_id=run.agent_id,
        platform=run.platform,
        channel_id=run.channel_id,
        require_consent=require_consent,
        require_connection=require_connection,
        run_kind=run.kind,
        run_id=run.id,
    ):
        return False
    if safety.enabled and safety.agent_rules:
        from daimon.core.stores.agent_tool_rules import get_for_call
        from daimon.core.turn.approvals import channel_for_tool_rules, resolve_bound_rule

        async def read_key(
            key: str, url: str, channel: str | None
        ) -> tuple[ResolvedAgentToolRule | None, tuple[None, ...]]:
            found = await get_for_call(
                session,
                tenant_id=run.tenant_id,
                agent_id=run.agent_id,
                tool_key=key,
                server_url=url,
                channel_id=channel,
            )
            return found, ()

        urls = dict(source.servers)
        if source.own_url is not None:
            urls[DAIMON_SERVER_NAME] = source.own_url
        also = dict(source.definition_urls)
        if source.own_url is not None:
            also[DAIMON_SERVER_NAME] = source.own_url
        channel = (
            channel_for_tool_rules(
                platform=run.platform,
                channel_id=run.channel_id,
                private_dm_id=run.channel_id if run.channel_id.startswith("dm:") else None,
            )
            if run.platform is not None and run.channel_id is not None
            else None
        )
        rule, _ = await resolve_bound_rule(
            ToolCall(tool_use_id="contained", server_name=server, tool_name=tool),
            read_key,
            server_urls=urls,
            also_urls=also,
            channel_id=channel,
        )
        if rule is not None and rule.rule != "allow":
            return False
    return True


async def ceiling(
    session: AsyncSession,
    settings: Settings | None,
    run: RunIdentity,
    source: ContainedRun | ContainedGrant,
) -> ContainedRun | None:
    """The same row-backed ceiling at preparation and at a later tool call."""
    if source.kind != run.kind or source.agent_id != run.agent_id:
        return None
    try:
        definition = await definition_now(session, AgentIdentity(run.tenant_id, run.agent_id))
        if definition is None:
            return None
        kind = _KINDS.get(run.kind)
        narrowed = None if kind is None else kind.policy(settings, source)
        if narrowed is None:
            return None
        own, declared = narrowed
        saved = await get_enabled_daimon_tools(
            session,
            tenant_id=run.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=run.tenant_id, ma_agent_id=run.agent_id),
        )
        if saved is not None:
            own &= saved
        if settings is None or str(settings.mcp.public_url) != source.own_url:
            own = frozenset[str]()
        current_servers = source.servers
        agent_pins = set(source.definition_skills)
        by_name: dict[str, MCPConnection] = {}
        if isinstance(definition, AgentSpec):
            from daimon.core.connector_relay import relay_url
            from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED

            if (definition.metadata or {}).get(MA_METADATA_KEY_ISOLATED) == "true":
                own &= ISOLATED_AGENT_TOOLS
            by_name = {server.name: server for server in definition.mcp_servers or ()}
            prepared_urls = dict(source.definition_urls)
            current_servers = tuple(
                (name, url)
                for name, url in source.servers
                if name in by_name
                and by_name[name].url == prepared_urls.get(name)
                and settings is not None
                and settings.mcp.public_url is not None
                and url == str(relay_url(str(settings.mcp.public_url), name))
            )
            agent_pins = {(skill.id, skill.version) for skill in definition.skills or ()}
        from daimon.core.channel_skills import channel_pin_applies
        from daimon.core.stores.channel_skills import list_channel_skills

        agent_name = definition.name if isinstance(definition, AgentSpec) else source.agent_name
        channel_pins = (
            {
                (pin.skill_id, pin.version)
                for pin in await list_channel_skills(
                    session,
                    tenant_id=run.tenant_id,
                    platform=run.platform,
                    channel_id=run.channel_id,
                )
                if channel_pin_applies(pin, agent_names=(agent_name,))
            }
            if run.platform is not None and run.channel_id is not None
            else set[tuple[str, str]]()
        )
        current_skills = tuple(
            pin for pin in source.skills if pin in agent_pins or pin in channel_pins
        )
        live_own: set[str] = set()
        for tool in own & source.daimon_tools:
            if await _row_allows(session, settings, run, source, DAIMON_SERVER_NAME, tool):
                live_own.add(tool)
        own = frozenset(live_own)
        reads: list[tuple[str, frozenset[str]]] = []
        current = dict(current_servers)
        consent_servers = set(source.consent_servers)
        connection_servers = set(source.connection_servers)
        if not isinstance(source, ContainedGrant):
            for name in current:
                if await connection_for_server(session, tenant_id=run.tenant_id, server=name):
                    connection_servers.add(name)
                if await consent_for_server(
                    session,
                    tenant_id=run.tenant_id,
                    account_id=run.account_id,
                    agent_id=run.agent_id,
                    server=name,
                    platform=run.platform,
                    channel_id=run.channel_id,
                ):
                    consent_servers.add(name)
        for name, frozen in source.connector_reads:
            if name not in current:
                continue
            allowed = frozen & declared.get(name, frozenset())
            if isinstance(definition, AgentSpec):
                server = by_name[name]
                toolset = next(
                    (
                        item
                        for item in definition.tools or ()
                        if item.kind == "mcp_toolset" and item.name == name
                    ),
                    None,
                )
                if toolset is None:
                    allowed = frozenset[str]()
                else:
                    default, rules = server_rules(server, toolset.permission)
                    allowed = frozenset(
                        tool for tool in allowed if rules.get(tool, default) == "auto"
                    )
            live_reads: set[str] = set()
            for tool in allowed:
                if await _row_allows(
                    session,
                    settings,
                    run,
                    source,
                    name,
                    tool,
                    require_consent=name in consent_servers,
                    require_connection=name in connection_servers,
                ):
                    live_reads.add(tool)
            allowed = frozenset(live_reads)
            if allowed:
                reads.append((name, allowed))
        return ContainedRun(
            run.kind,
            own,
            frozenset(),
            current_skills,
            tuple(pair for pair in current_servers if pair[0] in dict(reads)),
            tuple(reads),
            run.agent_id,
            source.own_url,
            tuple(pair for pair in source.definition_urls if pair[0] in dict(reads)),
            tuple(pin for pin in current_skills if pin in agent_pins),
            tuple(name for name in consent_servers if name in dict(reads)),
            tuple(name for name in connection_servers if name in dict(reads)),
            agent_name,
        )
    except (SQLAlchemyError, ValueError):
        return None


async def ceiling_now(
    session: AsyncSession, settings: Settings | None, grant: ContainedGrant
) -> ContainedRun | None:
    """Rebuild a verified grant's ceiling without consulting an external agent definition."""
    if grant.binding is None:
        return None
    return await ceiling(session, settings, grant.binding, grant)


async def admits(
    session: AsyncSession,
    settings: Settings | None,
    grant: ContainedGrant,
    server: str,
    tool: str,
) -> bool:
    """Admit only a frozen tool still inside the live ceiling."""
    if not _contains(grant, server, tool):
        return False
    ceiling = await ceiling_now(session, settings, grant)
    return ceiling is not None and _contains(ceiling, server, tool)


def contained_tool_policy(run: ContainedGrant) -> dict[str, list[str]]:
    """Per-server allowlists; a server without a tool is absent."""
    policy: dict[str, list[str]] = {}
    if run.daimon_tools:
        policy[DAIMON_SERVER_NAME] = sorted(run.daimon_tools)
    reads_by_name = dict(run.connector_reads)
    for name, _ in run.servers:
        reads = sorted(reads_by_name.get(name, frozenset()))
        if reads:
            policy[name] = reads
    return policy


__all__ = [
    "ContainedClaim",
    "ContainedGrant",
    "ContainedRun",
    "AgentIdentity",
    "KeptElsewhere",
    "RunIdentity",
    "authority",
    "ceiling",
    "ceiling_now",
    "definition_now",
    "admits",
    "contained_tool_policy",
    "parse_contained_claim",
    "verified_grant",
]
