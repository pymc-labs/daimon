"""Frozen grants and live run authority for unattended contained runs."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, Literal, cast, get_args

from daimon.core.agent_record_ids import is_record
from daimon.core.capability_tools import SKILL_LOADER_TOOLS
from daimon.core.errors import WatchFeatureUnreadable
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.contained_run import (
    private_fire_routine_id,
    watch_row,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.errors import ProviderError
from mux.contracts.resources import Agent, AgentSpec
from sqlalchemy.exc import SQLAlchemyError

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
MAX_GRANT_BYTES = 65536

type Undecided = Literal["grant", "run", "turn", "place", "agent", "read"]
"""Why the server could not say what a contained run may use now: its grant, its fire, its live
turn or private place, or its agent was not found, or a read failed."""
UNDECIDED: Final[frozenset[str]] = frozenset(get_args(Undecided.__value__))
LISTING_UNDECIDED: Final = "daimon/undecided"
"""The `_meta` key of a tool list that answers with an `Undecided`, and then names no tool. A list
without it is what the run may use, also when that is nothing."""
# What `authority_or_unread` raises where it cannot read what decides the run.
AUTHORITY_UNREAD: Final = (SQLAlchemyError, ValueError, WatchFeatureUnreadable)

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.stores.domain import McpTokenRow
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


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
    sessions: async_sessionmaker[AsyncSession], agent: AgentIdentity
) -> Agent | KeptElsewhere | None:
    """The agent's live record where Daimon keeps it, as an ordinary turn's relay reads it;
    never turn a missing record into a provider agent."""
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents

    if agent.id.startswith("agent_"):
        return KEPT_ELSEWHERE
    if not is_record(agent.id):
        return None
    scope = resource_scope(tenant_id=str(agent.tenant_id))
    try:
        return await SelfHostedAgents(sessions).resolve(scope, agent.id)
    except ProviderError:
        return None


def declares_servers(kind: str) -> bool:
    """Whether a run of this kind may use its agent's own servers. A private job has only
    workspace connections, contained or not, so a relay address would refuse every call."""
    return kind != "private_job"


def _check_servers(policy: ContainedRun | ContainedGrant) -> None:
    """The one rule for both: each server that is named has its address and its reads, and
    nothing else has either. A server without one is refused here, never left out later."""
    servers, connections = [name for name, _ in policy.servers], policy.connection_servers
    reads = [name for name, _ in policy.connector_reads]
    urls = [name for name, _ in policy.definition_urls]
    named = {*servers, *connections}
    if (
        not policy.kind
        or DAIMON_SERVER_NAME in named
        or any(len(each) != len(set(each)) for each in (servers, connections, reads, urls))
        or not named == set(reads) == set(urls)
    ):
        raise ValueError(f"invalid {type(policy).__name__}")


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
    connection_servers: tuple[str, ...] = ()
    agent_name: str | None = None
    skills_left_out: tuple[str, ...] = ()
    """The skills its agent has and the run goes without, which it is told of."""

    def __post_init__(self) -> None:
        _check_servers(self)

    def granted(self, target: AgentSpec) -> ContainedGrant:
        """Freeze only what the prepared target offers with no pending approval."""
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
        # A server of the agent's own is offered at its relay address, a workspace connection
        # by the own server's `use_tool`.
        mounted = {
            name: tools & allowed(name, dict(self.servers).get(name, ""))
            for name, tools in self.connector_reads
        }
        by_use_tool = self.connection_servers if "use_tool" in own else ()
        reads = tuple(
            (name, kept)
            for name, tools in self.connector_reads
            if (kept := mounted[name] or (tools if name in by_use_tool else frozenset[str]()))
        )
        kept_names = {name for name, _ in reads}
        # The loader serves the agent's own versions, and the target holds only what the
        # provider would install: with both of its tools, the run's pins stand as they are.
        target_skills = {(skill.id, skill.version) for skill in target.skills or ()}
        granted_skills = (
            self.skills
            if own >= SKILL_LOADER_TOOLS
            else tuple(pin for pin in self.skills if pin in target_skills)
        )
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
            servers=tuple(pair for pair in self.servers if mounted.get(pair[0])),
            connector_reads=reads,
            agent_id=self.agent_id,
            own_url=self.own_url,
            definition_urls=tuple(pair for pair in self.definition_urls if pair[0] in kept_names),
            connection_servers=tuple(name for name in by_use_tool if name in kept_names),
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
    connection_servers: tuple[str, ...] = ()
    agent_name: str | None = None
    binding: RunIdentity | None = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        _check_servers(self)

    def to_record(self) -> dict[str, object]:
        return {
            "kind": self.kind,
            "agent_id": self.agent_id,
            "agent_name": self.agent_name,
            "own_url": self.own_url,
            "definition_urls": [list(pair) for pair in sorted(self.definition_urls)],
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


async def _prove_private(
    session: AsyncSession, settings: Settings | None, run: RunIdentity, grant: ContainedGrant
) -> bool:
    """The proof names the private list, so a request that holds anything else has none."""
    from daimon.core.private_job import is_private_surface
    from daimon.core.routine_approval import note_private_tools

    if not is_private_surface(settings, grant):
        return False
    routine_id = await private_fire_routine_id(session, tenant_id=run.tenant_id, fire_id=run.id)
    return routine_id is not None and await note_private_tools(
        session,
        settings,
        tenant_id=run.tenant_id,
        routine_id=routine_id,
        execution_id=run.id,
    )


async def _watch_authority(
    session: AsyncSession, settings: Settings | None, run: RunIdentity, session_id: str | None
) -> bool:
    del settings
    from daimon.core.continuity.watch_turn import watch_delivery_place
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
    active = await watch_runs(session, wake, now=datetime.now(UTC))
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
        and (live.selfhosted or live.chat_session_id == session_id)
        and watch_delivery_place(
            wake,
            active.watch,
            active.firing,
            origin,
            session_id=live.session_id,
            thread_id=run.channel_id,
        )
    )


@dataclass(frozen=True)
class KindRules:
    """What a kind of contained run may do besides hold its grant."""

    # May send the stand-in without tools when the grant holds no tool.
    stand_in: bool = True
    # May continue its own conversation; otherwise one request in the whole run.
    continued: bool = True
    # Its runs may be sent to a provider whose driver asks a check before each call.
    dispatched: bool = False


@dataclass(frozen=True)
class _Kind:
    authority: Callable[[AsyncSession, Settings | None, RunIdentity, str | None], Awaitable[bool]]
    rules: KindRules = KindRules()
    # What a checked request proves of its run, written before the send; None proves nothing.
    prove: (
        Callable[
            [AsyncSession, Settings | None, RunIdentity, ContainedGrant],
            Awaitable[bool],
        ]
        | None
    ) = None


_KINDS: Mapping[str, _Kind] = {
    "private_job": _Kind(_private_authority, KindRules(dispatched=True), prove=_prove_private),
    "watch_report": _Kind(_watch_authority),
}


def kind_rules(kind: str) -> KindRules | None:
    """The rules of a registered kind; None for any other."""
    known = _KINDS.get(kind)
    return None if known is None else known.rules


async def authority_or_unread(
    session: AsyncSession,
    settings: Settings | None,
    run: RunIdentity,
    *,
    session_id: str | None = None,
) -> bool:
    """Check only the live run, without using its prepared tool grant. A read that fails raises
    `AUTHORITY_UNREAD`: it is not a no, and a list of what the run may use must say so."""
    kind = _KINDS.get(run.kind)
    return kind is not None and await kind.authority(session, settings, run, session_id)


async def authority(
    session: AsyncSession,
    settings: Settings | None,
    run: RunIdentity,
    *,
    session_id: str | None = None,
) -> bool:
    """`authority_or_unread` for whoever only lets a run go on: a read that fails stops it too."""
    try:
        return await authority_or_unread(session, settings, run, session_id=session_id)
    except AUTHORITY_UNREAD:
        return False


async def prove_checked(
    session: AsyncSession, settings: Settings | None, run: RunIdentity, grant: ContainedGrant
) -> bool:
    """Write what a request of `run` proves once its tools were found to be exactly `grant`'s,
    in the caller's transaction. False when it may not be sent."""
    kind = _KINDS.get(run.kind)
    if kind is None:
        return False
    return kind.prove is None or await kind.prove(session, settings, run, grant)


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


def outside_grant(grant: ContainedGrant, server: str, tools: Collection[str]) -> frozenset[str]:
    """Those of `tools` that the run was not granted on `server`; all, on one it was not."""
    return frozenset(tools) - frozenset(contained_tool_policy(grant).get(server, ()))


def admits(
    grant: ContainedGrant,
    live: Mapping[str, frozenset[str]],
    server: str,
    tool: str,
) -> bool:
    """The frozen grant may only remove a tool from the live turn's allowance."""
    return not outside_grant(grant, server, {tool}) and tool in live.get(server, frozenset())


__all__ = [
    "LISTING_UNDECIDED",
    "UNDECIDED",
    "ContainedClaim",
    "ContainedGrant",
    "ContainedRun",
    "AgentIdentity",
    "KeptElsewhere",
    "KindRules",
    "RunIdentity",
    "Undecided",
    "authority",
    "admits",
    "declares_servers",
    "definition_now",
    "contained_tool_policy",
    "kind_rules",
    "outside_grant",
    "parse_contained_claim",
    "prove_checked",
    "verified_grant",
]
