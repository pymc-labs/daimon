"""What a private job may use: the one list its session, its connections and its proof share.

A private job is a routine of one person that reads what they can read and, from its first
step, can send to nobody but them. Everything here is an allow-list: a tool that is not on it
cannot send, write or search the web, because the session never has it and each call to it is
refused (`turn.unattended_capabilities`). Its reads as its owner need the proof that its
session took this list (`routine_approval.private_run`).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Final

from daimon.core.capability_tools import SKILL_LOADER_TOOLS
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import declared_door_choice, routine_read_receivers
from daimon.core.own_tools import ROOM_WINDOW_TOOLS
from daimon.core.private_job_words import (
    ONLY_TO_OWNER,
    PRIVATE_DESTINATION_REFUSAL,
    PRIVATE_JOB_CONFIRMATION,
    PRIVATE_PROVIDER_REFUSAL,
    SHARED_JOB_HINT,
    private_destination_refusal,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.core.turn.unattended_capabilities import (
    ServerTool,
    SessionToolConfig,
    StepTools,
    recorded_offers,
    step_daimon_names,
    unattended_tools,
)

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.config import Settings
    from daimon.core.connections.agent_use import AgentUse
    from daimon.core.connections.model import Reach
    from daimon.core.contained_run import ContainedGrant
    from daimon.core.features.model_input import SessionToolset

#: Daimon's own tools it keeps. None sends, writes, or runs another tool by name, and
#: `use_tool` reaches only `attached_reads`.
PRIVATE_DAIMON_TOOLS: Final = frozenset(
    {
        "where_am_i", "now", "convert", "parse_link", "list_channels", "list_threads",
        "read_channel", "read_thread", "read_window", "get_message", "search_messages",
        "get_session", "list_sessions", "list_session_events", "memory_view",
        "search_daimon_docs", "read_daimon_docs", "list_loadable_skills", "load_skill",
        "what_can_i_use", "use_tool", "get_long_job",
    }
)  # fmt: skip
#: The built-ins it keeps where its agent has the sandbox opt-in: they read its own files.
_BUILTINS: Final = frozenset({"read", "glob", "grep"})

NEEDS_OWNER_YES: Final = (
    "This connection needs the owner's yes before this private job can use it. "
    "Ask the owner to open it in a private chat with Daimon and say yes once, "
    "then run the job again."
)


def private_tools(*, builtins: bool) -> StepTools:
    """All a private job's session may use. Its agent's own tool list still applies: a tool the
    agent does not offer is not added."""
    return StepTools(
        builtins=_BUILTINS if builtins else frozenset(),
        tool_allowlist=frozenset(ServerTool(DAIMON_SERVER_NAME, t) for t in PRIVATE_DAIMON_TOOLS),
        refusal=ONLY_TO_OWNER,
    )


def private_run_names(offers: Callable[[str], bool], *, windows: frozenset[str]) -> frozenset[str]:
    """Daimon's tools that its server lists by name to a private job's session, from what its
    agent `offers`. `windows` are the tools that read a whole period of a room, which a
    routine's run is given beside a reader."""
    return step_daimon_names(private_tools(builtins=False), offers, windows=windows) or frozenset()


def private_tool_names(
    agent: BetaManagedAgentsAgent,
    policy: ToolSafetyPolicy,
    *,
    public_url: str,
    toolset: SessionToolset,
    loads_skills: bool,
    saved: frozenset[str] | None,
) -> frozenset[str]:
    """Daimon's tools a contained private run of `agent` has, asked when it is prepared and at
    each call: those its session would be made with here (`session_tools`), cut as a job's
    session is (`unattended_tools`). Each call is still decided by the rules, so none of them
    is a promise. A server hidden from a person is another than Daimon's own.

    `saved` is the agent's recorded list (`stores.agent_daimon_tools`), which cuts them as it
    does an ordinary job's (`private_run_names`): None where its tools are all on, and while the
    run is prepared, which records the list anew from this same `agent`. An isolated agent's are
    its place's, whatever it names itself, so its list does not count.

    A run that `loads_skills` has their loader too, whatever its agent names: none is attached,
    and a session that has them attached needs no loader."""
    from daimon.core.session_snapshot import session_tools

    made = session_tools(
        agent,
        frozenset(),
        tool_safety=policy,
        public_url=public_url,
        toolset=toolset,
        has_skills=False,  # None is attached.
    )
    held = unattended_tools(
        SessionToolConfig(
            tools=[tool.model_dump(mode="json", exclude_none=True) for tool in made],
            mcp_servers=[{"type": "url", "name": DAIMON_SERVER_NAME, "url": public_url}],
        ),
        policy,
        public_url=public_url,
        step_tools=private_tools(builtins=False),
        reads_windows=True,
    )
    names = {
        str(config["name"])
        for tool in held.tools
        if tool.get("mcp_server_name") == DAIMON_SERVER_NAME
        for config in tool["configs"]
        if config["enabled"]
    }
    if toolset.daimon_tools:
        names &= private_run_names(recorded_offers(saved), windows=ROOM_WINDOW_TOOLS)
    else:
        names &= toolset.isolated_tools
    return frozenset(names) | (SKILL_LOADER_TOOLS if loads_skills else frozenset[str]())


def attached_reads(
    settings: Settings | None, *, proven_private_run: bool = True
) -> Mapping[str, frozenset[str]]:
    """The reads each attached data server declares, by its registered name: all that a private
    job may use of any connection. The personal ones among them also need the run's proof when
    they are called, and without it are hidden as in a shared job."""
    if settings is None:
        return {}
    receivers = routine_read_receivers(settings, eligible_door_registrations(settings))
    return {
        registration.name: frozenset(
            declared_door_choice(registration, door, own_run=proven_private_run).reads
        )
        for registration, door in receivers
    }


def is_private_surface(settings: Settings | None, grant: ContainedGrant) -> bool:
    """Whether all that a contained run was given is within what `tools_digest` names: Daimon's
    tools and built-ins on the list, no server dialled directly, and only attached servers
    through `use_tool`. Which reads of a server it has is not part of the digest: each is
    checked against the declaration when it is called."""
    return (
        grant.daimon_tools <= PRIVATE_DAIMON_TOOLS
        and grant.builtins <= _BUILTINS
        and not grant.servers
        and frozenset(grant.connection_servers) <= attached_reads(settings).keys()
    )


def private_use(use: AgentUse, attached: Mapping[str, frozenset[str]]) -> AgentUse:
    """What a private job is told of and may reach of `use`: the `attached_reads` servers with a
    read, by registered name. A handle can be an older name, or a person's own."""

    def allowed(reach: Reach) -> bool:
        return bool(attached.get(reach.connection.signed_server or "")) and not reach.needs_yes

    return replace(
        use,
        usable=tuple(r for r in use.usable if allowed(r)),
        waiting=(),  # nobody is present to answer a first-use question
        by_name=tuple(r for r in use.by_name if allowed(r)),
        elsewhere=(),
    )


def tools_digest(settings: Settings | None) -> str:
    """What containment rests on, as one value: Daimon's names, the built-ins and the attached
    servers' names. A read a server adds or drops does not change it; each is checked against
    the declaration when it is called."""
    held = [sorted(PRIVATE_DAIMON_TOOLS), sorted(_BUILTINS), sorted(attached_reads(settings))]
    return hashlib.sha256(json.dumps(held).encode()).hexdigest()


__all__ = [
    "ONLY_TO_OWNER",
    "NEEDS_OWNER_YES",
    "PRIVATE_DAIMON_TOOLS",
    "SHARED_JOB_HINT",
    "PRIVATE_DESTINATION_REFUSAL",
    "PRIVATE_JOB_CONFIRMATION",
    "PRIVATE_PROVIDER_REFUSAL",
    "private_destination_refusal",
    "attached_reads",
    "is_private_surface",
    "private_run_names",
    "private_tool_names",
    "private_tools",
    "private_use",
    "tools_digest",
]
