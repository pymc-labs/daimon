"""Select declared reads and the writes a person may be asked about for a personal session."""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final, Literal, TypeGuard, cast

from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsCustomTool,
    BetaManagedAgentsMCPServerURLDefinition,
    BetaManagedAgentsMCPToolset,
)
from anthropic.types.beta.vaults.beta_managed_agents_credential import BetaManagedAgentsCredential
from daimon.core import spaces
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.call_place import UNATTENDED_ROOMS, CallPlace
from daimon.core.config import DoorCard, DoorServer, DoorSettings, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.door_approval import Decision, decide
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_teams import CONNECTED_TEAMS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.mcp_auth import SessionCredential
from daimon.core.mcp_identity import PRIVATE_DRAFT as PRIVATE_DRAFT
from daimon.core.mcp_identity import session_kind_for_thread
from daimon.core.mcp_server_url import same_receiver_endpoint
from daimon.core.mcp_vault import lock_agent_vault
from daimon.core.mux_compat import list_credentials, retrieve_agent
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.place_decision import (
    Operation,
    Placed,
    PlaceDecision,
    Restriction,
    Unreadable,
    decide_operation,
    is_receiver_tool_restricted,
    receiver_restriction,
)
from daimon.core.relay_scope import scoped_relay_names
from daimon.core.session_snapshot import MaTool
from daimon.core.stores import agent_mcp_credentials, connector_tokens, mcp_oauth_flows
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.stores.thread_sessions import read_execution_mapping, thread_id_for_chat_grant
from daimon.core.stores.turn_origins import read_execution_origin
from daimon.core.tool_safety import DeclaredPolicy, ToolSafetyPolicy, operator_denied_key
from daimon_door import ToolKind, may_run_under_sitting
from mux.contracts.ids import Scope
from mux.profiles import DAIMON_RECORD_PROVIDERS, MANAGED_AGENTS
from pydantic import BaseModel, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SERVER: TypeAdapter[BetaManagedAgentsMCPServerURLDefinition] = TypeAdapter(
    BetaManagedAgentsMCPServerURLDefinition
)
_TOOL: TypeAdapter[MaTool] = TypeAdapter(MaTool)


@dataclass(frozen=True, slots=True)
class DoorRequest:
    settings: Settings = field(repr=False)
    candidates: tuple[DoorRegistration, ...]
    caller: CallPlace
    run_account: uuid.UUID | None = None
    room_writes: bool = True
    granted: frozenset[str] = frozenset()
    """The `server/tool` writes a workflow step's `writes_to` names."""


@dataclass(frozen=True, slots=True)
class DoorChoice:
    registration: DoorRegistration
    reads: tuple[str, ...]
    writes: tuple[str, ...] = ()

    @property
    def names(self) -> tuple[str, ...]:
        return self.reads + self.writes

    def subset(self, selected: Collection[str]) -> DoorChoice:
        return DoorChoice(
            self.registration,
            tuple(name for name in self.reads if name in selected),
            tuple(name for name in self.writes if name in selected),
        )


@dataclass(frozen=True, slots=True)
class DoorConnections:
    names: frozenset[str]
    urls: frozenset[str]


def door_declaration(settings: Settings, registration: DoorRegistration) -> DoorServer | None:
    eligible = eligible_door_registrations(settings)
    root = settings.mcp.public_url
    if registration not in eligible and (
        root is None or all(registration != entry.for_session(str(root)) for entry in eligible)
    ):
        return None
    return next(
        (door for door in settings.mcp_identity.doors if door.name == registration.name), None
    )


def routine_read_receivers(
    settings: Settings, candidates: Collection[DoorRegistration], agent_name: str
) -> tuple[tuple[DoorRegistration, DoorServer], ...]:
    """A private routine can discover only declared, unscoped reads for its agent."""
    return tuple(
        (registration, door)
        for registration in candidates
        if (door := door_declaration(settings, registration)) is not None
        and door.channel_scoped is False
        and agent_name in door.agents
        and any(kind == "read" for _, kind in door.door.tools)
    )


def personal_google(door: DoorSettings, tool: str) -> bool:
    """Recognize personal Google tools from the entry and the existing names."""
    return tool in PERSONAL_GOOGLE_TOOLS or door.from_apps.get(tool) in ("file", "facts")


def run_writes(declaration: DoorServer) -> frozenset[str]:
    """The writes a workflow step may be granted: plain ones, never one that needs a person,
    edits a file or touches somebody's own Google account."""
    door = declaration.door
    return frozenset(
        tool for tool, kind in door.tools if kind == "write" and not personal_google(door, tool)
    )


def declared_policy(settings: Settings) -> DeclaredPolicy:
    """The tool policy, reading each data server tool as its server declares it, not by its
    name. An operator's write pin still makes a write of a read."""
    policy = settings.tool_safety
    effects = dict(policy.effects)
    usable: dict[str, Literal["read", "write", "unusable"]] = {}
    for server in settings.mcp_identity.doors:
        writes = run_writes(server)
        for tool, kind in server.door.tools:
            key = f"{server.name}/{tool}"
            read = kind == "read" and operator_permits_door_read(
                policy, server=server.name, tool=tool, arguments=None
            )
            write = tool in writes and run_write_permitted(policy, server=server.name, tool=tool)
            shown = _read_shown(server.door, tool, private=False)
            pinned = policy.effects.get(key, policy.effects.get(server.name))
            effects[key] = "read" if kind == "read" and pinned != "write" else "write"
            usable[key] = "read" if read and shown else "write" if write else "unusable"
    return DeclaredPolicy.model_validate(
        {**policy.model_dump(), "effects": effects, "data_tools": usable}
    )


def _tool_fits_place(door: DoorSettings, tool: str, *, private: bool) -> bool:
    return private or not personal_google(door, tool)


def _read_shown(door: DoorSettings, tool: str, *, private: bool, hosted: bool = False) -> bool:
    return (
        tool != PRIVATE_DRAFT
        and (tool != CONNECTED_TEAMS or (private and not hosted))
        and door.from_apps.get(tool) != "facts"
        and _tool_fits_place(door, tool, private=private)
    )


def _card_shown(door: DoorSettings, tool: str, *, private: bool) -> DoorCard | None:
    """The words a card for this write may show here. A personal Google write is never a room's,
    whatever the server's entry says."""
    if not _tool_fits_place(door, tool, private=private):
        return None
    return door.card_in(tool, private=private)


def _private_write(tool: str, kind: ToolKind | None) -> bool:
    return kind == "write" if tool == PRIVATE_DRAFT else may_run_under_sitting(kind)


def _write_shown(door: DoorSettings, tool: str, kind: ToolKind, *, private: bool) -> bool:
    if tool == PRIVATE_DRAFT or may_run_under_sitting(kind):
        return (tool == PRIVATE_DRAFT or private) and _private_write(tool, kind)
    return kind != "read" and _card_shown(door, tool, private=private) is not None


def declared_door_choice(
    registration: DoorRegistration,
    declaration: DoorServer,
    *,
    private: bool = False,
    hosted: bool = False,
    granted: frozenset[str] | None = None,
) -> DoorChoice:
    """Every operation of this declaration that a session in this kind of place may be offered.
    An unattended run in a room is offered only its `granted` writes; None is a person's."""
    door = declaration.door
    tools = door.tools
    unattended = run_writes(declaration)
    return DoorChoice(
        registration,
        tuple(
            name
            for name, kind in tools
            if kind == "read" and _read_shown(door, name, private=private, hosted=hosted)
        ),
        tuple(
            name
            for name, kind in tools
            if (
                _write_shown(door, name, kind, private=private)
                if granted is None
                else name in unattended and f"{declaration.name}/{name}" in granted
            )
        ),
    )


def private_writes(choice: DoorChoice, declaration: DoorServer) -> tuple[str, ...]:
    """The Gmail draft and edits of one file offered to a live private chat."""
    kinds = dict(declaration.door.tools)
    return tuple(name for name in choice.writes if _private_write(name, kinds.get(name)))


def write_may_be_asked(
    declaration: DoorServer,
    *,
    caller: CallPlace,
    tool: str,
    policy: ToolSafetyPolicy,
    restrictions: tuple[Restriction, ...],
) -> bool:
    """Whether a person may be asked to approve this write. Nothing makes it automatic."""
    if tool == PRIVATE_DRAFT:
        return False
    server, door = declaration.name, declaration.door
    private = _private_person(caller)
    rule = receiver_restriction(restrictions, server=server, tool=tool)
    decision = decide(
        reserved=True,
        verified=declaration.channel_scoped is False,
        declared=(dict(door.tools).get(tool) if _card_shown(door, tool, private=private) else None),
        denied=rule == "deny"
        or operator_denied_key(policy, server_name=server, tool_name=tool) is not None,
        read_only=caller.held is not None,
        explicit_ask=rule == "ask",
        operator_write=False,
        attended_write=_personal_caller(caller) or private,
        automatic=False,
    )
    return decision is Decision.ASK


def checked_door_arrays(
    *, servers: object, tools: object
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, ...], tuple[MaTool, ...]]:
    try:
        if type(servers) not in (list, tuple) or type(tools) not in (list, tuple):
            raise ValueError
        checked_servers: list[BetaManagedAgentsMCPServerURLDefinition] = []
        for entry in cast("Sequence[object]", servers):
            raw = _plain(entry)
            if not isinstance(raw, dict) or raw.keys() != {"type", "name", "url"}:
                raise ValueError
            server = _SERVER.validate_python(raw, strict=True)
            if not _nonblank(server.name) or not _endpoint(server.url):
                raise ValueError
            checked_servers.append(server)

        checked_tools: list[MaTool] = []
        for entry in cast("Sequence[object]", tools):
            raw = _plain(entry)
            if not isinstance(raw, dict):
                raise ValueError
            fields = cast("dict[str, object]", raw)
            if fields.get("type") not in (
                "agent_toolset_20260401",
                "mcp_toolset",
                "custom",
            ):
                raise ValueError
            tool = _TOOL.validate_python(fields, strict=True)
            if isinstance(tool, BetaManagedAgentsMCPToolset):
                names = [config.name for config in tool.configs]
                if (
                    not _nonblank(tool.mcp_server_name)
                    or any(not _nonblank(name) for name in names)
                    or len(set(names)) != len(names)
                ):
                    raise ValueError
            elif isinstance(tool, BetaManagedAgentsCustomTool) and not _nonblank(tool.name):
                raise ValueError
            checked_tools.append(tool)
        return tuple(checked_servers), tuple(checked_tools)
    except (AttributeError, RecursionError, TypeError, ValueError):
        raise ValueError("invalid receiver array evidence") from None


def door_pair(
    choice: DoorChoice,
) -> tuple[BetaManagedAgentsMCPServerURLDefinition, BetaManagedAgentsMCPToolset]:
    name = choice.registration.name
    return (
        BetaManagedAgentsMCPServerURLDefinition.model_validate(
            {"type": "url", "name": name, "url": choice.registration.local_url}
        ),
        BetaManagedAgentsMCPToolset.model_validate(
            {
                "type": "mcp_toolset",
                "mcp_server_name": name,
                "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
                "configs": [
                    {"name": tool, "enabled": True, "permission_policy": {"type": "always_ask"}}
                    for tool in choice.names
                ],
            }
        ),
    )


def _installed_pair(
    choice: DoorChoice,
    *,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    tool_name: str | None,
) -> DoorChoice | None:
    try:
        checked_servers, checked_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return None

    name = choice.registration.name
    matching_servers = [server for server in checked_servers if server.name == name]
    matching_toolsets = [
        tool
        for tool in checked_tools
        if isinstance(tool, BetaManagedAgentsMCPToolset) and tool.mcp_server_name == name
    ]
    if len(matching_servers) != 1 or len(matching_toolsets) != 1:
        return None
    (server,) = matching_servers
    (toolset,) = matching_toolsets
    configs = sorted(toolset.configs, key=lambda config: config.name)
    selected = tuple(config.name for config in configs)
    installed = choice.subset(selected)
    if not installed.names or (tool_name is not None and tool_name not in installed.names):
        return None

    # Generated permissions have the same shape for every tool, including stale names.
    expected_server, expected_toolset = door_pair(DoorChoice(choice.registration, selected))
    ordered_toolset = toolset.model_copy(update={"configs": configs})
    if (
        server != expected_server
        or ordered_toolset != expected_toolset
        or _plain(server) != _plain(expected_server)
        or _plain(ordered_toolset) != _plain(expected_toolset)
    ):
        return None
    return installed


def installed_door_choice(
    registration: DoorRegistration,
    declaration: DoorServer,
    *,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    tool_name: str | None = None,
    private: bool = False,
) -> DoorChoice | None:
    """Recover the nonempty intersection of a generated toolset and the live declaration.

    For a call, require its tool to be in that intersection.
    """
    if declaration.name != registration.name or declaration.channel_scoped is not False:
        return None
    return _installed_pair(
        declared_door_choice(registration, declaration, private=private),
        servers=servers,
        tools=tools,
        tool_name=tool_name,
    )


def door_pair_present(
    choice: DoorChoice,
    *,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    tool_name: str,
) -> bool:
    return _installed_pair(choice, servers=servers, tools=tools, tool_name=tool_name) is not None


async def door_connections(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, account_id: uuid.UUID
) -> DoorConnections:
    revisions = await agent_mcp_credentials.list_credential_revisions(
        session, tenant_id=tenant_id, agent_id=agent_id
    )
    sign_ins = await mcp_oauth_flows.list_account_sign_ins(
        session, tenant_id=tenant_id, account_id=account_id
    )
    connector_urls = await connector_tokens.list_mount_token_urls(
        session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
    )
    applicable = [entry for entry in sign_ins if entry.agent_id == agent_id]
    return DoorConnections(
        frozenset(entry.server_name for entry in applicable),
        connector_urls.union(
            (url for _, url, _ in revisions), (entry.mcp_server_url for entry in applicable)
        ),
    )


def door_conflicts(
    registration: DoorRegistration,
    *,
    saved: BetaManagedAgentsAgent,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    connections: DoorConnections,
    hidden: frozenset[str] = frozenset(),
    vault_urls: Collection[str] = (),
    normalize_name: Callable[[str], str] = str,
    other_receiver_urls: Collection[str] = (),
    on_name_conflict: Callable[[str], None] | None = None,
) -> bool:
    try:
        saved_servers, saved_tools = agent_arrays(saved)
        effective_servers, effective_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return True

    ordinary_servers = (*saved_servers, *effective_servers)
    names = set(connections.names | hidden)
    names.update(server.name for server in ordinary_servers)
    names.update(
        tool.mcp_server_name
        for tool in (*saved_tools, *effective_tools)
        if isinstance(tool, BetaManagedAgentsMCPToolset)
    )
    if normalize_name(registration.name) in {normalize_name(name) for name in names}:
        if on_name_conflict is not None:
            on_name_conflict(registration.name)
        return True
    urls = connections.urls.union(vault_urls, (server.url for server in ordinary_servers))
    return any(
        same_receiver_endpoint(address, url) is not False
        for address in (registration.local_url, registration.upstream_url, *other_receiver_urls)
        for url in urls
    )


def report_receiver_name_conflict(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, agent_id: str, name: str
) -> None:
    report_ops_event(
        sessions,
        OpsEvent(
            "connector.receiver_name_conflict", tenant_id, agent_id=agent_id, subject_key=name
        ),
    )


def _receiver_declared_for(
    declaration: DoorServer, *, agent_name: str, workspace: str | None = None
) -> bool:
    """Whether a declared receiver offers reads to this agent in the given workspace."""
    return (
        declaration.channel_scoped is False
        and any(kind == "read" for _, kind in declaration.door.tools)
        and agent_name in declaration.agents
        and (workspace is None or declaration.workspaces == frozenset({workspace}))
    )


def receiver_record_allowed(agent: BetaManagedAgentsAgent, *, provider: str) -> bool:
    """Keep local records off Claude's lookup and allow hosted agent records on hosted turns."""
    if not agent.id.startswith(DAIMON_ID_PREFIXES):
        return True
    return (
        provider in DAIMON_RECORD_PROVIDERS
        and agent.id.startswith("dm_agent_")
        and "model" in agent.model_fields_set
        and (agent.model.model_extra or {}).get("provider") in DAIMON_RECORD_PROVIDERS
    )


def relays_allow_receivers(settings: Settings, server_urls: Iterable[str]) -> bool:
    root = settings.mcp.public_url
    return root is not None and not scoped_relay_names(
        server_urls, public_url=str(root), unscoped=settings.mcp_identity.unscoped_names
    )


def eligible_agent_doors(
    settings: Settings,
    agent: BetaManagedAgentsAgent,
    *,
    candidates: Collection[DoorRegistration] | None = None,
    workspace: str | None = None,
    provider: str = MANAGED_AGENTS.provider,
) -> list[tuple[DoorRegistration, DoorServer]]:
    """The eligible registrations this agent may read, before checking the room."""
    eligible = eligible_door_registrations(settings)
    declarations = {door.name: door for door in settings.mcp_identity.doors}
    public_url = settings.mcp.public_url
    if (
        public_url is None
        or not {"id", "name", "version"} <= agent.model_fields_set
        or not _nonblank(agent.id)
        or not receiver_record_allowed(agent, provider=provider)
        or not _nonblank(agent.name)
        or type(agent.version) is not int
        or agent.archived_at is not None
    ):
        return []
    try:
        servers, _ = agent_arrays(agent)
    except ValueError:
        return []
    if not relays_allow_receivers(settings, (server.url for server in servers)):
        return []
    return [
        (registration, declaration)
        for registration in eligible
        if (candidates is None or registration in candidates)
        and _receiver_declared_for(
            declaration := declarations[registration.name],
            agent_name=agent.name,
            workspace=workspace,
        )
    ]


def is_unattended_room(caller: CallPlace) -> bool:
    """A routine or a workflow's agent step that works in a Discord room."""
    return (
        caller.path in UNATTENDED_ROOMS
        and (caller.run_id if caller.entry == "run" else caller.routine_id) is not None
        and caller.person is None
        and caller.held is None
        and not caller.attended
        and not caller.reach
        and _nonblank(caller.asker_user_id)
        and _nonblank(caller.room_id)
    )


def unattended_room_request(
    settings: Settings,
    caller: CallPlace,
    *,
    agent: BetaManagedAgentsAgent,
    account_id: uuid.UUID,
    granted: frozenset[str] = frozenset(),
) -> DoorRequest | None:
    """What the run may mount. Only a workflow step is ever `granted` a write."""
    candidates = eligible_door_registrations(settings)
    if is_unattended_room(caller) and eligible_agent_doors(settings, agent, candidates=candidates):
        writes = granted if caller.entry == "run" else frozenset[str]()
        return DoorRequest(settings, candidates, caller, run_account=account_id, granted=writes)
    return None


async def placed_doors(
    sessions: async_sessionmaker[AsyncSession],
    request: DoorRequest,
    *,
    agent: BetaManagedAgentsAgent,
    policy: ToolSafetyPolicy,
    clock: Callable[[], dt.datetime],
) -> tuple[DoorChoice, ...]:
    private_listing = _private_catalogue_caller(request.caller)
    unattended_room = is_unattended_room(request.caller)
    if not request.candidates or not (
        _personal_caller(request.caller) or private_listing or unattended_room
    ):
        return ()
    requested = eligible_agent_doors(request.settings, agent, candidates=request.candidates)
    if private_listing and requested:
        from daimon.core.stores.tenants import get_tenant

        async with read_only_snapshot(sessions) as db:
            tenant = await get_tenant(db, request.caller.tenant_id)
        if tenant is None:
            return ()
        workspace = f"discord:{tenant.external_id}"
        requested = [
            (registration, door)
            for registration, door in requested
            if door.workspaces and workspace in door.workspaces
        ]
    choices: list[DoorChoice] = []
    for registration, declaration in requested:
        if unattended_room:
            choice = declared_door_choice(registration, declaration, granted=request.granted)
            if choice.reads:
                choices.append(choice)
            continue
        if private_listing:
            private = _private_person(request.caller)
            declared = declared_door_choice(registration, declaration, private=private)
            writes = declared.writes if private else ()
            if declared.reads or writes:
                choices.append(DoorChoice(registration, declared.reads, writes))
            continue
        name = registration.name
        decision = await decide_operation(
            sessions,
            request.caller,
            Operation(agent.id, name, registration.local_url, listing=True),
            clock=clock,
        )
        if not door_space_allows(decision, name):
            continue
        declared = declared_door_choice(registration, declaration)
        reads = tuple(
            tool for tool in declared.reads if _read_permitted(decision, policy, name, tool)
        )
        writes = (
            _room_writes(request.caller, declared, declaration, policy, decision.restrictions)
            if request.room_writes and decision.all_readers_internal is True
            else ()
        )
        # A receiver must already be available for reads before offering approvals.
        if reads:
            choices.append(DoorChoice(registration, reads, writes))
    return tuple(choices)


def _room_writes(
    caller: CallPlace,
    choice: DoorChoice,
    declaration: DoorServer,
    policy: ToolSafetyPolicy,
    restrictions: tuple[Restriction, ...],
) -> tuple[str, ...]:
    return tuple(
        tool
        for tool in choice.writes
        if write_may_be_asked(
            declaration, caller=caller, tool=tool, policy=policy, restrictions=restrictions
        )
    )


PERSONAL_GOOGLE_TOOLS: Final = frozenset(
    {
        PRIVATE_DRAFT,
        "google_mail_find",
        "google_mail_labels",
        "google_mail_read",
        "google_mail_settings",
        "google_calendar_events",
        "google_calendar_event",
        "google_calendar_free_busy",
        "google_calendar_create",
        "google_calendar_create_with_guests",
        "google_calendar_change",
        "google_calendar_change_with_guests",
        "google_tasks_read",
        "google_tasks_add",
        "google_tasks_change",
        "google_doc_outline",
        "google_doc_edit",
        "google_file_facts",
        "google_file_create",
        "google_file_copy",
        "google_sheet_read",
        "google_sheet_edit",
        "google_slides_outline",
        "google_slides_edit",
    }
)


async def listed_session_tools(
    sessions: async_sessionmaker[AsyncSession],
    *,
    settings: Settings,
    declaration: DoorServer,
    credential: SessionCredential,
    registration: DoorRegistration,
    policy: ToolSafetyPolicy,
    clock: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
) -> tuple[str, ...]:
    """Filter the declaration using the stored conversation or the pre-create claim."""
    if credential.workflow_execution is not None:
        from daimon.core.workflows.step_data import listed_step_tools

        return await listed_step_tools(sessions, settings, credential, registration, declaration)
    from daimon.core.door_comparison import installed_door_registration

    mapping: ThreadSessionRow | str | None = None
    origin: TurnOriginRow | str = "missing"
    async with read_only_snapshot(sessions) as db:
        thread_id = await thread_id_for_chat_grant(
            db,
            tenant_id=credential.tenant_id,
            account_id=credential.account_id,
            grant=credential.grant,
        )
        kind = credential.session_kind if thread_id is None else session_kind_for_thread(thread_id)
        private = kind == "private" and credential.routine_execution is None
        room_eligible = (
            credential.session_kind == "room"
            and credential.hold is None
            and credential.routine_execution is None
        )
        if thread_id is not None and (room_eligible or (private and credential.hold is None)):
            mapping = await read_execution_mapping(
                db,
                tenant_id=credential.tenant_id,
                account_id=credential.account_id,
                thread_id=thread_id,
                lock=False,
            )
            if room_eligible and isinstance(mapping, ThreadSessionRow):
                origin = await read_execution_origin(
                    db,
                    tenant_id=credential.tenant_id,
                    account_id=credential.account_id,
                    grant=credential.grant,
                    lock="none",
                )
    reads = tuple(
        name
        for name, tool_kind in declaration.door.tools
        if tool_kind == "read"
        and _read_shown(declaration.door, name, private=private)
        and (name != CONNECTED_TEAMS or credential.hold is None)
        and operator_permits_door_read(policy, server=declaration.name, tool=name, arguments=None)
    )

    choice = declared_door_choice(registration, declaration, private=True)
    offered = tuple(
        name
        for name in private_writes(choice, declaration)
        if private_write_permitted(policy, server=declaration.name, tool=name)
    )
    if private and credential.hold is None and choice.writes:
        agent_id = ""
        if isinstance(mapping, ThreadSessionRow) and mapping.ma_agent_id is not None:
            agent_id = mapping.ma_agent_id
            if credential.agent_id != derive_agent_uuid(
                tenant_id=mapping.tenant_id, ma_agent_id=agent_id
            ):
                return reads
        # Before the session row exists, the pause and claim enforce the agent's rules.
        caller = CallPlace(
            credential.tenant_id,
            "turn",
            "discord",
            "dm",
            credential.account_id,
            credential.asker_user_id,
            None,
            thread_id,
            attended=True,
        )
        permitted = [
            name
            for name in offered
            if await private_write_place_permits(
                sessions, caller, registration, agent_id=agent_id, tool=name, clock=clock
            )
            is True
        ]
        carded = await _carded_private_writes(
            sessions, caller, choice, declaration, agent_id=agent_id, policy=policy, clock=clock
        )
        return (*reads, *permitted, *carded)
    room = mapping if room_eligible else None
    if (
        reads
        and isinstance(room, ThreadSessionRow)
        and (
            origin == "missing"
            or isinstance(origin, TurnOriginRow)
            and origin.direct_mention_message_id is not None
            and origin.thread_id == room.thread_id
            and origin.public_thread
            and origin.attended
            and origin.human_invocation
            and origin.helper_of is None
            and not origin.shared_channel
            and not origin.sender_foreign
        )
        and room.place is not None
        and room.place.public_thread
        and room.ma_agent_id is not None
        and credential.agent_id
        == derive_agent_uuid(tenant_id=room.tenant_id, ma_agent_id=room.ma_agent_id)
        and (snapshot := room.effective_config) is not None
        and snapshot.agent_name in declaration.agents
        and snapshot.chat_session_id == credential.grant
        and snapshot.mcp_hold is None
        and snapshot.memory_scope is None
        and installed_door_registration(settings, snapshot, registration) is not None
        and (
            slot := next(
                (slot for slot in snapshot.declared_receivers if slot.name == registration.name),
                None,
            )
        )
        is not None
        and slot.writes
    ):
        caller = CallPlace(
            room.tenant_id,
            "turn",
            "discord",
            "channel",
            credential.account_id,
            credential.asker_user_id,
            room.place.channel_id,
            room.thread_id,
            public_thread=True,
            attended=True,
        )
        placement = await decide_operation(
            sessions,
            caller,
            Operation(room.ma_agent_id, registration.name, registration.local_url, listing=True),
            clock=clock,
        )
        if (
            door_space_allows(placement, registration.name)
            and placement.all_readers_internal is True
        ):
            return reads + _room_writes(
                caller,
                declared_door_choice(registration, declaration).subset(slot.writes),
                declaration,
                policy,
                placement.restrictions,
            )
    return reads


async def _carded_private_writes(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    choice: DoorChoice,
    declaration: DoorServer,
    *,
    agent_id: str,
    policy: ToolSafetyPolicy,
    clock: Callable[[], dt.datetime],
) -> tuple[str, ...]:
    """The carded writes this private chat may ask about. Issue decides each one again."""
    other_writes = private_writes(choice, declaration)
    carded = tuple(tool for tool in choice.writes if tool not in other_writes)
    if not carded or declaration.channel_scoped or not _nonblank(caller.asker_user_id):
        return ()
    registration = choice.registration
    decision = await decide_operation(
        sessions,
        caller,
        Operation(agent_id, registration.name, registration.local_url, listing=True),
        clock=clock,
    )
    if not _private_write_space_allows(decision, registration.name):
        return ()
    # The verified private grant can list before its new session row exists. Placement can
    # read the person's Space rules without the thread ID that live approval requires.
    return tuple(
        tool
        for tool in carded
        if private_write_permitted(
            policy, server=declaration.name, tool=tool, restrictions=decision.restrictions
        )
    )


def private_draft_permitted(
    policy: ToolSafetyPolicy,
    *,
    server: str,
    restrictions: tuple[Restriction, ...] = (),
) -> bool:
    return private_write_permitted(
        policy, server=server, tool=PRIVATE_DRAFT, restrictions=restrictions
    )


def private_write_permitted(
    policy: ToolSafetyPolicy,
    *,
    server: str,
    tool: str,
    restrictions: tuple[Restriction, ...] = (),
) -> bool:
    """A draft has no approval to meet an "ask", so one refuses it. The person's press on the
    file meets an "ask" for an edit; a deny refuses both."""
    if tool == PRIVATE_DRAFT:
        # An explicit write pin requires review, even for the built-in draft permission.
        return operator_permits_door_read(
            policy, server=server, tool=tool, arguments=None
        ) and not is_receiver_tool_restricted(restrictions, server=server, tool=tool)
    return (
        operator_denied_key(policy, server_name=server, tool_name=tool) is None
        and receiver_restriction(restrictions, server=server, tool=tool) != "deny"
    )


def run_write_permitted(policy: ToolSafetyPolicy, *, server: str, tool: str) -> bool:
    """Whether the operator leaves a workflow step this write at all."""
    return operator_denied_key(policy, server_name=server, tool_name=tool) is None


async def private_write_place_permits(
    sessions: async_sessionmaker[AsyncSession],
    caller: CallPlace,
    registration: DoorRegistration,
    *,
    agent_id: str,
    tool: str,
    clock: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
) -> bool | Unreadable:
    """Keep a failed place read available to the pause checking the write. It is truthy, so
    compare the answer with True."""
    decision = await decide_operation(
        sessions,
        caller,
        Operation(agent_id, registration.name, registration.local_url, tool=tool),
        clock=clock,
    )
    if isinstance(decision, Unreadable):
        return decision
    if not (
        isinstance(decision, Placed)
        and decision.classification == "private"
        and (
            # The relay checks fresh Discord facts before allowing a draft or file edit.
            decision.reason == spaces.STALE
            or _private_write_space_allows(decision, registration.name)
        )
    ):
        return False
    rule = receiver_restriction(decision.restrictions, server=registration.name, tool=tool)
    return (
        rule != "deny"
        if tool != PRIVATE_DRAFT
        else not is_receiver_tool_restricted(
            decision.restrictions, server=registration.name, tool=tool
        )
    )


def _private_write_space_allows(decision: PlaceDecision, server: str) -> TypeGuard[Placed]:
    return (
        isinstance(decision, Placed)
        and decision.classification == "private"
        and decision.reason != spaces.STALE
        and any(server in space.servers for space in decision.spaces)
    )


def door_space_allows(decision: PlaceDecision, server: str) -> TypeGuard[Placed]:
    """The same positive placement is required for installation and for each call."""
    return (
        isinstance(decision, Placed)
        and decision.classification == "space"
        and decision.standing == "member"
        and decision.fits
        and decision.thread_confirmed
        and len(decision.spaces) == 1
        and decision.spaces[0].name != spaces.WORKSPACE
        and server in decision.spaces[0].servers
    )


def _nonblank(value: object) -> TypeGuard[str]:
    return type(value) is str and bool(value) and value == value.strip()


def _endpoint(value: object) -> bool:
    return _nonblank(value) and same_receiver_endpoint(value, value) is True


def _plain(value: object) -> object:
    if isinstance(value, BaseModel):
        fields: dict[str, object] = {
            name: getattr(value, name)
            for name in value.model_fields_set & type(value).model_fields.keys()
        }
        fields.update(value.model_extra or {})
        return _plain(fields)
    if isinstance(value, Mapping):
        plain: dict[str, object] = {}
        for key, child in cast("Mapping[object, object]", value).items():
            if type(key) is not str:
                raise ValueError
            plain[key] = _plain(child)
        return plain
    if type(value) is list:
        return [_plain(item) for item in cast("list[object]", value)]
    if value is None or type(value) in (str, bool, int, float):
        return value
    raise ValueError


def agent_arrays(
    agent: BetaManagedAgentsAgent,
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, ...], tuple[MaTool, ...]]:
    try:
        if (
            {"mcp_servers", "tools"} <= agent.model_fields_set
            and type(agent.mcp_servers) is list
            and type(agent.tools) is list
        ):
            return checked_door_arrays(servers=agent.mcp_servers, tools=agent.tools)
    except (AttributeError, RecursionError, TypeError, ValueError):
        pass
    raise ValueError("invalid receiver array evidence") from None


_agent_arrays = agent_arrays


def _personal_caller(caller: CallPlace) -> bool:
    return (
        caller.entry == "turn"
        and caller.platform == "discord"
        and caller.kind == "channel"
        and isinstance(caller.person, uuid.UUID)
        and _nonblank(caller.asker_user_id)
        and _nonblank(caller.room_id)
        and _nonblank(caller.thread_id)
        and caller.room_id != caller.thread_id
        and caller.public_thread is True
        and caller.attended is True
        and caller.routine_id is None
        and caller.reach is False
        and caller.held in (None, caller.room_id)
    )


def _private_person(caller: CallPlace) -> bool:
    """A person's own private chat, attended. A routine that reports there is neither."""
    return (
        caller.entry == "turn"
        and caller.platform == "discord"
        and caller.kind == "dm"
        and isinstance(caller.person, uuid.UUID)
        and _nonblank(caller.asker_user_id)
        and caller.room_id is None
        and caller.thread_id is not None
        and session_kind_for_thread(caller.thread_id) == "private"
        and caller.public_thread is False
        and caller.attended is True
        and caller.routine_id is None
        and caller.held is None
    )


def _private_catalogue_caller(caller: CallPlace) -> bool:
    """A private session can discover the catalogue. It has no room read authority."""
    return (
        caller.entry == "turn"
        and caller.platform == "discord"
        and caller.kind == "dm"
        and isinstance(caller.person, uuid.UUID)
        and _nonblank(caller.asker_user_id)
        and caller.room_id is None
        and caller.thread_id is not None
        and session_kind_for_thread(caller.thread_id) == "private"
        and caller.public_thread is False
        and (
            (caller.attended is True and caller.routine_id is None)
            or (caller.attended is False and isinstance(caller.routine_id, uuid.UUID))
        )
        and caller.reach is False
        and caller.held is None
    )


def operator_permits_door_read(
    policy: ToolSafetyPolicy,
    *,
    server: str,
    tool: str,
    arguments: Mapping[str, object] | None,
) -> bool:
    return (
        operator_denied_key(
            policy,
            server_name=server,
            tool_name=tool,
            arguments=arguments,
            own=False,
        )
        is None
        and policy.effects.get(f"{server}/{tool}", policy.effects.get(server)) != "write"
    )


def _read_permitted(decision: Placed, policy: ToolSafetyPolicy, server: str, tool: str) -> bool:
    return operator_permits_door_read(
        policy, server=server, tool=tool, arguments=None
    ) and not is_receiver_tool_restricted(decision.restrictions, server=server, tool=tool)


def saved_agent_matches(
    saved: BetaManagedAgentsAgent,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    agent_name: str,
    provider: str = MANAGED_AGENTS.provider,
) -> bool:
    try:
        if (
            not {"id", "name", "version", "metadata", "tools", "mcp_servers"}
            <= saved.model_fields_set
        ):
            return False
        metadata = cast("Mapping[object, object]", saved.metadata)
        return (
            _nonblank(saved.id)
            and receiver_record_allowed(saved, provider=provider)
            and saved.id == ma_agent_id
            and _nonblank(saved.name)
            and saved.name == agent_name
            and type(saved.version) is int
            and saved.archived_at is None
            and isinstance(cast("object", metadata), Mapping)
            and all(type(key) is str and type(value) is str for key, value in metadata.items())
            and metadata.get(MA_METADATA_KEY_TENANT) == str(tenant_id)
        )
    except (AttributeError, RecursionError, TypeError, ValueError):
        return False


def _saved_agent_matches(
    saved: BetaManagedAgentsAgent, *, agent: BetaManagedAgentsAgent, tenant_id: uuid.UUID
) -> bool:
    return (
        saved_agent_matches(saved, tenant_id=tenant_id, ma_agent_id=agent.id, agent_name=agent.name)
        and saved.version == agent.version
    )


def _credential_endpoint(
    credential: BetaManagedAgentsCredential, *, vault_id: str, seen: set[str]
) -> str | None:
    if (
        not {"id", "vault_id", "auth"} <= credential.model_fields_set
        or not _nonblank(credential.id)
        or not _nonblank(credential.vault_id)
        or credential.vault_id != vault_id
        or credential.id in seen
    ):
        raise ValueError("invalid receiver credential evidence")
    seen.add(credential.id)

    auth = credential.auth
    if (
        not isinstance(cast("object", auth), BaseModel)
        or "type" not in auth.model_fields_set
        or type(auth.type) is not str
    ):
        raise ValueError("invalid receiver credential evidence")

    top_level_url = "mcp_server_url" in credential.model_fields_set or "mcp_server_url" in (
        credential.model_extra or {}
    )
    if auth.type == "environment_variable":
        secret_name: object = getattr(auth, "secret_name", None)
        if (
            "secret_name" not in auth.model_fields_set
            or type(secret_name) is not str
            or not secret_name.strip()
            or top_level_url
            or "mcp_server_url" in auth.model_fields_set
            or "mcp_server_url" in (auth.model_extra or {})
        ):
            raise ValueError("invalid receiver credential evidence")
        return None

    if (
        auth.type not in ("static_bearer", "mcp_oauth")
        or "mcp_server_url" not in auth.model_fields_set
        or "secret_name" in auth.model_fields_set
        or "secret_name" in (auth.model_extra or {})
    ):
        raise ValueError("invalid receiver credential evidence")
    url = auth.mcp_server_url
    if not _endpoint(url):
        raise ValueError("invalid receiver credential evidence")
    if top_level_url:
        legacy_url: object = getattr(credential, "mcp_server_url", None)
        if type(legacy_url) is not str or legacy_url != url:
            raise ValueError("invalid receiver credential evidence")
    return url


async def _vault_endpoints(
    client: AsyncAnthropic, *, scope: Scope, vault_ids: tuple[str, ...]
) -> frozenset[str] | None:
    urls: set[str] = set()
    for vault_id in vault_ids:
        seen: set[str] = set()
        async for credential in list_credentials(
            client, vault_id, scope=scope, require_complete=True
        ):
            try:
                url = _credential_endpoint(credential, vault_id=vault_id, seen=seen)
            except ValueError:
                return None
            if url is not None:
                urls.add(url)
    return frozenset(urls)


async def select_door_mount(
    session: AsyncSession,
    client: AsyncAnthropic,
    *,
    request: DoorRequest,
    choices: tuple[DoorChoice, ...],
    agent: BetaManagedAgentsAgent,
    agent_id: uuid.UUID,
    scope: Scope,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    hidden: frozenset[str],
    vault_ids: tuple[str, ...],
    on_name_conflict: Callable[[str], None] | None = None,
) -> tuple[DoorChoice, ...]:
    """Verify placed operations while the caller holds the agent writer transaction."""
    if not choices or not request.candidates:
        return ()

    public_url = request.settings.mcp.public_url
    caller = request.caller
    unattended_room = is_unattended_room(caller)
    tenant_id = caller.tenant_id
    account_id = request.run_account if unattended_room else caller.person
    if (
        public_url is None
        or not (_personal_caller(caller) or unattended_room or _private_catalogue_caller(caller))
        or not isinstance(cast(object, tenant_id), uuid.UUID)
        or not isinstance(account_id, uuid.UUID)
        or not isinstance(cast(object, agent_id), uuid.UUID)
        or scope.is_platform
        or scope.is_legacy_host_authorized
        or type(scope.tenant_id) is not str
        or scope.tenant_id != str(tenant_id)
        or type(scope.account_id) is not str
        or scope.account_id != str(account_id)
    ):
        return ()
    if (
        not {"id", "name", "version", "tools", "mcp_servers"} <= agent.model_fields_set
        or not _nonblank(agent.id)
        or agent.id.startswith(DAIMON_ID_PREFIXES)
        or not _nonblank(agent.name)
        or type(agent.version) is not int
        or agent_id != derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    ):
        return ()
    if (
        type(vault_ids) is not tuple
        or not 1 <= len(vault_ids) <= 3
        or any(not _nonblank(vault_id) for vault_id in vault_ids)
        or len(set(vault_ids)) != len(vault_ids)
    ):
        return ()

    try:
        admitted_servers, admitted_tools = agent_arrays(agent)
        effective_servers, effective_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return ()
    if not relays_allow_receivers(
        request.settings, (server.url for server in (*admitted_servers, *effective_servers))
    ):
        return ()

    eligible = eligible_door_registrations(request.settings)
    declarations = {door.name: door for door in request.settings.mcp_identity.doors}
    selected: dict[str, DoorChoice] = {}
    for registration in eligible:
        declaration = declarations[registration.name]
        if (
            registration not in request.candidates
            or declaration.channel_scoped is not False
            or agent.name not in declaration.agents
        ):
            continue
        declared = declared_door_choice(
            registration,
            declaration,
            private=_private_catalogue_caller(caller) and caller.attended,
            granted=request.granted if unattended_room else None,
        )
        for choice in choices:
            if (
                choice.registration != registration
                or not choice.reads
                or choice != declared.subset(choice.names)
                or (
                    choice.writes
                    and caller.entry != "run"
                    and (
                        not caller.attended
                        or caller.routine_id is not None
                        or caller.held is not None
                    )
                )
            ):
                continue
            if selected.setdefault(registration.name, choice) != choice:
                return ()
    if not selected:
        return ()

    saved = await retrieve_agent(client, agent.id, scope=scope, records=None)
    if not _saved_agent_matches(saved, agent=agent, tenant_id=tenant_id):
        return ()
    try:
        saved_servers, _ = agent_arrays(saved)
    except ValueError:
        return ()
    if not relays_allow_receivers(request.settings, (server.url for server in saved_servers)):
        return ()

    await lock_agent_vault(session, account_id=account_id, agent_id=agent_id)
    identity = await get_account_with_tenant(session, account_id=account_id)
    if (
        identity is None
        or identity.account_id != account_id
        or identity.tenant_id != tenant_id
        or identity.platform != caller.platform
        or identity.platform_user_id != caller.asker_user_id
        or identity.foreign_home_id is not None
        or not _nonblank(identity.external_id)
    ):
        return ()
    workspace = f"{identity.platform}:{identity.external_id}"
    applicable = tuple(
        choice
        for name, choice in selected.items()
        if _receiver_declared_for(declarations[name], agent_name=agent.name, workspace=workspace)
    )
    if not applicable:
        return ()

    connections = await door_connections(
        session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
    )
    connections = DoorConnections(
        connections.names.union(
            (server.name for server in admitted_servers),
            (
                tool.mcp_server_name
                for tool in admitted_tools
                if isinstance(tool, BetaManagedAgentsMCPToolset)
            ),
        ),
        connections.urls.union(server.url for server in admitted_servers),
    )
    vault_urls = await _vault_endpoints(client, scope=scope, vault_ids=vault_ids)
    if vault_urls is None:
        return ()

    return tuple(
        choice
        for choice in applicable
        if not door_conflicts(
            choice.registration.for_session(str(public_url)),
            saved=saved,
            servers=effective_servers,
            tools=effective_tools,
            connections=connections,
            hidden=hidden,
            vault_urls=vault_urls,
            on_name_conflict=on_name_conflict,
        )
    )
