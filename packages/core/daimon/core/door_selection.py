"""Select declared reads and the writes a person may be asked about for a personal session."""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal, TypeGuard, cast

from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsCustomTool,
    BetaManagedAgentsMCPServerURLDefinition,
    BetaManagedAgentsMCPToolset,
)
from daimon.core import spaces
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.call_place import CallPlace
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
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.stores.selfhosted_resources import OWNED_PROVIDERS
from daimon.core.stores.thread_sessions import read_execution_mapping, thread_id_for_chat_grant
from daimon.core.stores.turn_origins import read_execution_origin
from daimon.core.tool_safety import ToolSafetyPolicy, operator_denied_key
from daimon_door import ToolKind, may_run_under_sitting, needs_exact_card
from mux.profiles import DAIMON_RECORD_PROVIDERS, MANAGED_AGENTS
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.selfhosted import LOOP
from pydantic import BaseModel, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SERVER: TypeAdapter[BetaManagedAgentsMCPServerURLDefinition] = TypeAdapter(
    BetaManagedAgentsMCPServerURLDefinition
)
_TOOL: TypeAdapter[MaTool] = TypeAdapter(MaTool)


CallWhere = Literal[
    "private",
    "hosted",
    "room",
    "hosted_room",
    "run",
    "own_run",
    "step",
    "closed",
    "app",
    "own_app",
    "nowhere",
]
"""Where a connection is used: a private chat or a room (`hosted`, `hosted_room`: with an agent
another provider runs, which changes nothing there), a routine's run (`own_run`: a private job's,
with its proof), a workflow's test run or its Action, an agent step of a workflow's live run
(`closed`: a contained one), a conversation with an agent asked from an app, or a
person's own app."""
ToolFit = Literal["runs", "prepared", "in_chat", "no"]
"""`prepared`: listed, for its inputs, though only the tools that prepare a change start it.
`in_chat`: a change that is made only in a chat, never from an app."""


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
    settings: Settings, candidates: Collection[DoorRegistration]
) -> tuple[tuple[DoorRegistration, DoorServer], ...]:
    """A private routine can use only declared, unscoped reads."""
    return tuple(
        (registration, door)
        for registration in candidates
        if (door := door_declaration(settings, registration)) is not None
        and door.channel_scoped is False
        and any(kind == "read" for _, kind in door.door.tools)
    )


def personal_google(door: DoorSettings, tool: str) -> bool:
    """Recognize personal Google tools from the entry and the existing names."""
    return tool in PERSONAL_GOOGLE_TOOLS or door.from_apps.get(tool) in ("file", "facts")


def unsupported_hosted_run_personal_google(
    door: DoorSettings, tool: str, *, hosted_dm_run: bool
) -> bool:
    """The same personal-data refusal before a connection call and at the door."""
    kind = dict(door.tools).get(tool)
    return hosted_dm_run and (may_run_under_sitting(kind) or personal_google(door, tool))


def hosted_saved_agent_allowed(
    settings: Settings,
    saved: BetaManagedAgentsAgent,
    *,
    tenant_id: uuid.UUID,
    credential_agent_id: uuid.UUID,
    record_agent_id: str,
    record_agent_name: str,
    provider: str | None,
) -> bool:
    """The saved hosted agent is the one the execution names and may relay receivers."""
    return (
        provider in DAIMON_RECORD_PROVIDERS
        and saved.id == record_agent_id
        and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=record_agent_id)
        == credential_agent_id
        and saved_agent_matches(
            saved,
            tenant_id=tenant_id,
            ma_agent_id=record_agent_id,
            agent_name=record_agent_name,
            provider=provider,
        )
        and relays_allow_receivers(settings, (server.url for server in saved.mcp_servers))
    )


def run_may_read(door: DoorSettings, tool: str) -> bool:
    """Whether a private job's proven run may use this personal tool: only a read that is both
    named in `PERSONAL_GOOGLE_READS` and declared as a read the agent may see."""
    return (
        tool in PERSONAL_GOOGLE_READS
        and dict(door.tools).get(tool) == "read"
        and door.from_apps.get(tool) != "facts"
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


def tool_fit(door: DoorSettings, tool: str, where: CallWhere) -> ToolFit:
    """Whether a declared tool works where a connection is used."""
    kind, app = dict(door.tools).get(tool), where in ("app", "own_app")
    if where == "closed":
        return "runs" if tool in door.step_tools else "no"
    if kind is None or where == "nowhere" or (app and not door.personal_claims):
        return "no"
    use = door.from_apps.get(tool)
    if app and use == "chat_only":
        return "in_chat"
    if app and use in ("file", "everyday", "sensitive"):
        # Without a card there are no words for what the change does.
        if use != "file" and tool not in door.cards:
            return "no"
        return "prepared" if where == "app" and kind != "read" else "runs"
    if app and use is not None:
        return "no"
    if where == "step" and kind != "read":
        # Nobody is there for a card or an exact yes: the step's published scope allows it.
        return "runs" if kind == "write" and not personal_google(door, tool) else "no"
    if kind != "read":
        private = where == "private"
        shown = where in ("room", "private") and _write_shown(door, tool, kind, private=private)
        # A room's draft would be read by everyone there.
        return "runs" if shown and (private or tool != PRIVATE_DRAFT) else "no"
    if where == "own_run" and run_may_read(door, tool):
        return "runs"
    private = where in ("private", "hosted") or (app and not personal_google(door, tool))
    hosted = where in ("hosted", "hosted_room")
    return "runs" if _read_shown(door, tool, private=private, hosted=hosted) else "no"


def has_own_card(door: DoorSettings, tool: str) -> bool:
    """Whether a person allows this tool on a card of the server's own: each change with its
    exact values, or edits to one file. A Gmail draft has none."""
    kind = dict(door.tools).get(tool)
    return tool != PRIVATE_DRAFT and (needs_exact_card(kind) or may_run_under_sitting(kind))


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
    own_run: bool = False,
) -> DoorChoice:
    """Every operation of this declaration that a session in this kind of place may be offered.
    `own_run` adds what only a private job's proven run may read."""
    door = declaration.door
    tools = door.tools
    return DoorChoice(
        registration,
        tuple(
            name
            for name, kind in tools
            if (kind == "read" and _read_shown(door, name, private=private, hosted=hosted))
            or (own_run and run_may_read(door, name))
        ),
        tuple(name for name, kind in tools if _write_shown(door, name, kind, private=private)),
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
            if (
                not _nonblank(server.name)
                or same_receiver_endpoint(server.url, server.url) is not True
            ):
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
    normalize_name: Callable[[str], str] = str,
    other_receiver_urls: Collection[str] = (),
) -> bool:
    try:
        saved_servers, saved_tools = agent_arrays(saved)
        effective_servers, effective_tools = checked_door_arrays(servers=servers, tools=tools)
    except ValueError:
        return True

    ordinary_servers = (*saved_servers, *effective_servers)
    names = set(connections.names)
    names.update(server.name for server in ordinary_servers)
    names.update(
        tool.mcp_server_name
        for tool in (*saved_tools, *effective_tools)
        if isinstance(tool, BetaManagedAgentsMCPToolset)
    )
    if normalize_name(registration.name) in {normalize_name(name) for name in names}:
        return True
    urls = connections.urls.union(server.url for server in ordinary_servers)
    return any(
        same_receiver_endpoint(address, url) is not False
        for address in (registration.local_url, registration.upstream_url, *other_receiver_urls)
        for url in urls
    )


def hosted_receiver_conflicts(
    settings: Settings,
    registration: DoorRegistration,
    *,
    saved: BetaManagedAgentsAgent,
    provider: str,
    connections: DoorConnections,
) -> bool:
    """The connection conflicts checked for hosted reads, whether live or a DM fire."""
    root = settings.mcp.public_url
    if root is None:
        return True
    normalize_name: Callable[[str], str] = str
    if provider == INLINE_REUSE.provider:
        from mux.drivers.gemini import native_server_name

        normalize_name = native_server_name
    return door_conflicts(
        registration,
        saved=saved,
        servers=(),
        tools=(),
        connections=connections,
        other_receiver_urls=(registration.for_session(str(root)).local_url,),
        normalize_name=normalize_name,
    )


def _receiver_declared_for(declaration: DoorServer, workspace: str | None) -> bool:
    """Whether a declared receiver offers reads in the workspace."""
    return (
        declaration.channel_scoped is False
        and any(kind == "read" for _, kind in declaration.door.tools)
        and (workspace is None or declaration.workspaces == frozenset({workspace}))
    )


def receiver_record_allowed(agent: BetaManagedAgentsAgent, *, provider: str) -> bool:
    """Keep Daimon's records off Claude's lookup and allow them on the hosts that run them,
    when the record's id is the kind its own provider gets."""
    if not agent.id.startswith(DAIMON_ID_PREFIXES):
        return True
    if provider not in OWNED_PROVIDERS or "model" not in agent.model_fields_set:
        return False
    saved = (agent.model.model_extra or {}).get("provider")
    return saved in OWNED_PROVIDERS and agent.id.startswith(
        "sh_agent_" if saved == LOOP.provider else "dm_agent_"
    )


def record_provider(agent: BetaManagedAgentsAgent) -> str:
    """The provider that runs a saved agent, as its record says."""
    if not agent.id.startswith(DAIMON_ID_PREFIXES):
        return MANAGED_AGENTS.provider
    return str((agent.model.model_extra or {}).get("provider"))


def relays_allow_receivers(settings: Settings, server_urls: Iterable[str]) -> bool:
    root = settings.mcp.public_url
    return root is not None and not scoped_relay_names(
        server_urls, public_url=str(root), unscoped=settings.mcp_identity.unscoped_names
    )


def eligible_agent_doors(
    settings: Settings,
    agent: BetaManagedAgentsAgent,
    *,
    workspace: str | None = None,
    provider: str = MANAGED_AGENTS.provider,
) -> list[tuple[DoorRegistration, DoorServer]]:
    """The eligible registrations an agent like this may read, before checking the room."""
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
        if _receiver_declared_for(declaration := declarations[registration.name], workspace)
    ]


def is_room_routine(caller: CallPlace) -> bool:
    return (
        caller.path in (("routine", "discord", "channel"), ("routine", "discord", "thread"))
        and caller.routine_id is not None
        and caller.person is None
        and caller.held is None
        and not caller.attended
        and not caller.reach
        and _nonblank(caller.asker_user_id)
        and _nonblank(caller.room_id)
    )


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


#: The personal reads. A private job's proven run may be signed for these and for no other
#: tool this module knows as personal (`run_may_read`), so adding a name here gives it to
#: those runs. A personal tool that is neither named in `PERSONAL_GOOGLE_TOOLS` nor declared
#: as a file is not known as personal here: name it there before a server offers it.
PERSONAL_GOOGLE_READS: Final = frozenset(
    {
        "google_mail_find",
        "google_mail_labels",
        "google_mail_read",
        "google_mail_settings",
        "google_calendar_events",
        "google_calendar_event",
        "google_calendar_free_busy",
        "google_tasks_read",
        "google_doc_outline",
        "google_sheet_read",
        "google_slides_outline",
    }
)
PERSONAL_GOOGLE_TOOLS: Final = PERSONAL_GOOGLE_READS | frozenset(
    {
        PRIVATE_DRAFT,
        "google_calendar_create",
        "google_calendar_create_with_guests",
        "google_calendar_change",
        "google_calendar_change_with_guests",
        "google_tasks_add",
        "google_tasks_change",
        "google_doc_edit",
        "google_file_facts",
        "google_file_create",
        "google_file_copy",
        "google_sheet_edit",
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
    from daimon.core.door_comparison import installed_door_registration
    from daimon.core.routine_approval import proven_private_run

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
        own_run = kind == "private" and await proven_private_run(db, settings, credential)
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
        and (
            _read_shown(declaration.door, name, private=private)
            or (own_run and run_may_read(declaration.door, name))
        )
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
    """The positive placement each call in a room needs."""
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
