"""One private job as both providers run it.

Each row is one agent and what its private job has. `test_dm_routine_real_path` fires it on
Claude and `test_private_fire` on hosted Gemini, each from the scheduler's tick, so the two
routes are compared through one literal answer. A row says where they may differ, and why.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any, Final

import httpx
from daimon.core.capability_tools import SKILL_LOADER_TOOLS
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

GUIDE: Final = "skill_guide"
"""The skill that Daimon adds to its default agent on Discord, beside the agent's own."""
GUIDE_NAME: Final = "workflow-authoring"


def daimon_tools(
    default: bool = False, *, asks: Collection[str] = (), **configs: bool
) -> dict[str, Any]:
    """An agent's own setup of Daimon's server."""
    allow = {"type": "always_allow"}
    return {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": default, "permission_policy": allow},
        "configs": [
            {
                "name": name,
                "enabled": on,
                "permission_policy": {"type": "always_ask"} if name in asks else allow,
            }
            for name, on in configs.items()
        ],
    }


@dataclass(frozen=True)
class ToolRow:
    tools: dict[str, Any]
    used: frozenset[str]
    """Daimon's tools in the list of the job's session on Claude."""
    denied: str | None = None
    """An admin's rule denies it in routines. Claude's session lists it and the call is
    refused; the contained run is not given it."""
    saved: frozenset[str] | None = None
    """The list an earlier session of the agent recorded, before its admin changed the agent to
    `tools`. Each provider's run is made from the agent as it is, and records its list anew."""
    isolated: bool = False
    """Its admin marked the agent isolated. Claude's session still lists `get_long_job`, and each
    call is refused; the contained run is not given it."""
    features: Mapping[str, str] = field(default_factory=dict[str, str])
    """What the workspace, or for `agent_connections` the agent, has set."""

    @property
    def metadata(self) -> dict[str, str]:
        return {MA_METADATA_KEY_ISOLATED: "true"} if self.isolated else {}

    @property
    def named(self) -> frozenset[str]:
        """What a contained run with a skill is made with: a session's, with the loader, as it
        has no other way to read a skill."""
        return (self.used - _ALWAYS if self.isolated else self.used) | SKILL_LOADER_TOOLS

    @property
    def given(self) -> frozenset[str]:
        """What the contained run's server lists of them."""
        return self.named - CLOSED_HERE


async def set_row_features(
    session: AsyncSession, row: ToolRow, tenant_id: uuid.UUID, agent_id: str
) -> None:
    for key, value in row.features.items():
        of_agent = key == "agent_connections"
        target = FeatureTarget("agent", agent_id) if of_agent else FeatureTarget("workspace")
        await set_feature_value(
            session, tenant_id=tenant_id, target=target, key=key, value=value, set_by=None,
            surface="cli",
        )  # fmt: skip


async def record_saved_list(
    sessions: async_sessionmaker[AsyncSession], row: ToolRow, tenant_id: uuid.UUID, agent_id: str
) -> None:
    """Record `row.saved` as an earlier session of the agent did, in place of any other list."""
    if row.saved is None:
        return
    named: dict[str, Any] = dict.fromkeys(row.saved, True)
    await record_enabled_daimon_tools(
        sessions,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id),
        tools=[daimon_tools(**named)],
    )


CLOSED_HERE: Final = frozenset({"memory_view", "use_tool"})
"""Claude's session lists these and each call is refused: memory needs a person in the
conversation, and this job has no connection. A contained run's server does not list them."""

_ALWAYS: Final = frozenset({"get_long_job"})
"""Whatever its agent names, and with long jobs off, which leaves a running one to be read."""
EVERY_READ: Final = _ALWAYS | frozenset(
    {
        "convert", "get_message", "get_session", "list_channels", "list_session_events",
        "list_sessions", "list_threads", "memory_view", "now", "parse_link", "read_channel",
        "read_daimon_docs", "read_thread", "read_window", "search_daimon_docs",
        "search_messages", "use_tool", "what_can_i_use", "where_am_i", "list_loadable_skills",
        "load_skill",
    }
)  # fmt: skip
_ROOM: Final = _ALWAYS | {"now", "read_channel", "read_window"}
_CONNECTIONS_ON: Final = {"connections": "on", "agent_connections": "on"}

TOOL_ROWS: Final[Mapping[str, ToolRow]] = {
    "named": ToolRow(daimon_tools(now=True, read_channel=True), _ROOM),
    "named-and-denied": ToolRow(
        daimon_tools(now=True, read_channel=True), _ROOM - {"read_channel"}, "read_channel"
    ),
    # Nobody is there to ask: Daimon decides for such a run, whatever the agent asks a person.
    "asks-first": ToolRow(daimon_tools(now=True, read_channel=True, asks=["read_channel"]), _ROOM),
    "asks-first-and-denied": ToolRow(
        daimon_tools(now=True, read_channel=True, asks=["read_channel"]),
        _ROOM - {"read_channel"},
        "read_channel",
    ),
    "window-named": ToolRow(daimon_tools(now=True, read_channel=True, read_window=True), _ROOM),
    "window-alone": ToolRow(
        daimon_tools(now=True, read_window=True), _ALWAYS | {"now", "read_window"}
    ),
    "window-off": ToolRow(
        daimon_tools(now=True, read_channel=True, read_window=False), _ROOM - {"read_window"}
    ),
    # No chat is listed the first, and no server has the second any more.
    "unlisted-names": ToolRow(
        daimon_tools(now=True, read_channel=True, report_routine_problem=True, gone_tool=True),
        _ROOM,
    ),
    "reader-off": ToolRow(daimon_tools(now=True), _ALWAYS | {"now"}),
    "every-tool": ToolRow(daimon_tools(True), EVERY_READ),
    "every-tool-asks-first": ToolRow(
        daimon_tools(True, read_channel=True, asks=["read_channel"]), EVERY_READ
    ),
    "every-tool-window-off": ToolRow(
        daimon_tools(True, read_window=False), EVERY_READ - {"read_window"}
    ),
    "every-tool-thread-off": ToolRow(
        daimon_tools(True, read_thread=False), EVERY_READ - {"read_thread"}
    ),
    # Of Daimon's own tools it names one of the older set, then one of the newer.
    "older-set-named": ToolRow(
        daimon_tools(now=True, read_channel=True, create_routine=True), _ROOM
    ),
    "newer-set-named": ToolRow(daimon_tools(now=True, read_channel=True, schedule=True), _ROOM),
    "saved-nothing-it-may-use": ToolRow(
        daimon_tools(now=True, read_channel=True), _ROOM, saved=frozenset({"list_agents"})
    ),
    "saved-one-read": ToolRow(
        daimon_tools(now=True, read_channel=True), _ROOM, saved=frozenset({"now"})
    ),
    "saved-the-older-set": ToolRow(
        daimon_tools(now=True, read_channel=True, schedule=True),
        _ROOM,
        saved=frozenset({"now", "create_routine"}),
    ),
    # It names one tool, and no private job may use that one.
    "another-tool-alone": ToolRow(daimon_tools(list_agents=True), _ALWAYS),
    "long-jobs-off": ToolRow(
        daimon_tools(now=True, read_channel=True), _ROOM, features={"long_jobs": "off"}
    ),
    # Its tools are its place's, whatever it names itself, but for one that it turns off.
    "isolated": ToolRow(
        daimon_tools(now=True),
        _ALWAYS | {"use_tool", "what_can_i_use"},
        isolated=True,
        features=_CONNECTIONS_ON,
    ),
    "isolated-turned-one-off": ToolRow(
        daimon_tools(now=True, use_tool=False),
        _ALWAYS | {"what_can_i_use"},
        isolated=True,
        features=_CONNECTIONS_ON,
    ),
}


@dataclass(frozen=True)
class SkillRow:
    own: int
    """How many skills the agent has itself (`own_skills`); the guide comes beside them."""
    held: frozenset[str]
    left_out: frozenset[str] = frozenset()
    """Past the attached limit. A contained run names them to its agent; a routine's session on
    Claude is not told."""
    dynamic: bool = False
    """The agent's skills are left to the loader (`agent_skills` at Dynamic)."""
    tools: dict[str, Any] = field(default_factory=lambda: daimon_tools(True))
    deleted: str | None = None
    """One of them is pinned to a version that is gone. Claude refuses the session, so the run
    fails; the contained run goes without it and its agent is told."""

    @property
    def skills(self) -> list[dict[str, Any]]:
        return [
            {"type": "custom", "skill_id": skill, "version": "9" if skill == self.deleted else "1"}
            for skill in own_skills(self.own)
        ]


def own_skills(count: int) -> list[str]:
    return [f"skill_{n:02}" for n in range(1, count + 1)]


def _all(count: int) -> frozenset[str]:
    return frozenset(own_skills(count))


SKILL_ROWS: Final[Mapping[str, SkillRow]] = {
    "49-and-a-guide": SkillRow(49, _all(49) | {GUIDE}),
    "50-and-a-guide": SkillRow(50, _all(50), frozenset({GUIDE})),
    # The loader has a limit of its own, so the guide keeps its attached place.
    "50-loaded-and-a-guide": SkillRow(50, _all(50) | {GUIDE}, dynamic=True),
    # An agent that names its tools one by one may not reach the loader, so all are attached.
    "50-dynamic-without-the-loader": SkillRow(
        50, _all(50), frozenset({GUIDE}), dynamic=True,
        tools=daimon_tools(now=True, read_channel=True),
    ),
    "pinned-to-a-deleted-version": SkillRow(
        2, frozenset({"skill_01", GUIDE}), deleted="skill_02"
    ),
}  # fmt: skip

#: An agent edited while its job runs: the row it began as | the row it is now. Of tools a run
#: only loses by it; its skills stay, as a session keeps those it was made with. A session
#: made now has what the second row says.
TOOL_EDITS: Final = (
    ("named", "window-off"),
    ("named", "reader-off"),
    ("window-off", "named"),
    ("every-tool", "every-tool-window-off"),
    ("every-tool", "every-tool-thread-off"),
    ("every-tool", "another-tool-alone"),
    ("named", "named"),
    ("named", "isolated"),
)
SKILL_EDITS: Final = (
    ("49-and-a-guide", "50-and-a-guide"),
    ("50-loaded-and-a-guide", "pinned-to-a-deleted-version"),
)


def skill_list(title: str) -> httpx.Response:
    """The provider's list of skills: the guide alone, under the title Daimon seeded it by."""
    when = "2026-10-14T00:00:00Z"
    guide = {
        "id": GUIDE, "type": "skill", "source": "custom", "latest_version": "1",
        "display_title": title, "created_at": when, "updated_at": when,
    }  # fmt: skip
    return httpx.Response(200, json={"data": [guide], "has_more": False, "next_page": None})


def skill_versions(skill: str) -> httpx.Response:
    """A skill's versions: the first alone."""
    about = {
        "type": "skill_version", "id": f"v-{skill}-1", "version": "1", "skill_id": skill,
        "name": skill, "directory": skill, "description": f"About {skill}",
        "created_at": "2026-10-14T00:00:00Z",
    }  # fmt: skip
    return httpx.Response(200, json={"data": [about], "has_more": False, "next_page": None})
