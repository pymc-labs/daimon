"""Pure answers of the model-input features: guidance, the session toolset, history depth."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Final, cast

from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.agent_create_params import Tool
from daimon.core.capability_tools import CAPABILITY_KEYS, listed_by_name
from daimon.core.described.asks import (
    NO_OWNER_TOOLS,
    OwnerTools,
    chat_session_path,
    owner_tools_on,
    server_asked,
)
from daimon.core.described.shape import Described
from daimon.core.described.table import OWNER_FEATURES, TABLE
from daimon.core.features.registry import BUILTIN_TOOLS, limit_int
from daimon.core.features.snapshot import FeatureSnapshot
from daimon.core.features.tool_gate import gated_tools, hides_tools

TOOL_KEYS: Final[tuple[str, ...]] = tuple(f"tool.{tool}" for tool in BUILTIN_TOOLS)
SESSION_KEYS: Final[tuple[str, ...]] = (
    *TOOL_KEYS,
    "agent_env_file",
    *CAPABILITY_KEYS,
    # Changes a Managed Agents session's pause list (`SessionToolset.server_asked`).
    "notebook_approval",
)
_TURN_HIDING: Final[tuple[str, ...]] = ("repo_memory", "web_awareness", "self_knowledge")
TOOLSET_KEYS: Final[tuple[str, ...]] = tuple(
    dict.fromkeys((*SESSION_KEYS, *_TURN_HIDING, *sorted(OWNER_FEATURES)))
)
"""What `SessionToolset.of` reads: `repo_memory`, `web_awareness` and `self_knowledge` also
hide their tools, while they bind per turn; the owner features say which tools the owner's
rule decides (`SessionToolset.owner`)."""
HIDING_KEYS: Final[tuple[str, ...]] = (*CAPABILITY_KEYS, *_TURN_HIDING)
"""What `hidden_daimon_tools` reads; no backend narrows any of them."""
TURN_KEYS: Final[tuple[str, ...]] = ("web_awareness", "self_knowledge")
PER_TURN_KEYS: Final[tuple[str, ...]] = (
    "mcp_briefing", "repo_memory", "context_provider", "origin_fragments",
    "monitor_direct_messages",
)  # fmt: skip
"""Turn-bound switches each turn checks with `Admission.feature_on`."""
MODEL_INPUT_KEYS: Final[tuple[str, ...]] = ("guidance", *SESSION_KEYS, *TURN_KEYS)

HISTORY_KEYS: Final[tuple[str, ...]] = ("history_depth", "dm_history_depth", "channel_history")
LIMIT_KEYS: Final[tuple[str, ...]] = ("turn_time_limit", "unattended_time_limit", "answer_messages")
"""Limits every admitted turn reads."""
ANSWER_MESSAGES: Final = 5
"""Messages one answer may post before it becomes a file, until a setting says otherwise."""
CHAT_KEYS: Final[tuple[str, ...]] = (
    "completion_pings",
    "dm_completion_pings",
    "dm_approvals",
    "table_rendering",
    "model_reactions",
    "status_reactions",
    "pre_tool_messages",
    "card_timer",
    "display_name",
    "tool_server_names",
    "message_feedback",
    "support_escalation",
    "outbound_people",
    "reach_budget",
    "daily_model_cap",
    "progress_plans",
)
"""Chat display settings the adapters read from the turn's admission."""
CHANNEL_BACKFILL: Final[int] = 25
"""The channel messages around a new thread a chat adapter reads by default."""

TOOLSET_TYPE: Final[str] = "agent_toolset_20260401"


def guidance_applies(*, isolated: bool, features: FeatureSnapshot) -> bool:
    """The one predicate every guidance writer asks; an isolated agent never gets guidance."""
    return not isolated and features.on("guidance")


@dataclass(frozen=True)
class HistoryDepth:
    """How many earlier messages a chat adapter reads: the thread's, and the channel's."""

    replay: int = 100
    channel: int = CHANNEL_BACKFILL

    @property
    def backfill(self) -> int:
        """The channel messages read: the channel setting, never past the thread's depth."""
        return min(self.channel, self.replay)

    @classmethod
    def of(cls, features: FeatureSnapshot | None) -> HistoryDepth:
        """From a snapshot; none, or one without a key (a hand-built admission), reads defaults."""
        if features is None:
            return cls()
        replay = features.features.get("history_depth")
        channel = features.features.get("channel_history")
        return cls(
            replay=cls.replay if replay is None else limit_int(replay.value),
            channel=cls.channel if channel is None else limit_int(channel.value),
        )


FULL_HISTORY: Final[HistoryDepth] = HistoryDepth()

DM_CHARS_PER_TURN: Final[int] = 1_000
DM_MIN_CHARS: Final[int] = 16_000


@dataclass(frozen=True)
class DmHistoryCap:
    """How much of a DM conversation each reply carries: messages, and the characters they fill."""

    turns: int = 12

    @property
    def chars(self) -> int:
        return max(DM_MIN_CHARS, self.turns * DM_CHARS_PER_TURN)

    @classmethod
    def of(cls, features: FeatureSnapshot | None) -> DmHistoryCap:
        """From a snapshot; none, or one without the key (a hand-built admission), reads 12."""
        found = features.features.get("dm_history_depth") if features is not None else None
        return cls() if found is None else cls(limit_int(found.value))


DEFAULT_DM_HISTORY: Final[DmHistoryCap] = DmHistoryCap()


def answer_message_cap(features: FeatureSnapshot | None) -> int:
    """The most messages one answer may post; the built-in 5 for a hand-built admission."""
    found = features.features.get("answer_messages") if features is not None else None
    return ANSWER_MESSAGES if found is None else limit_int(found.value)


def turn_limit_minutes(features: FeatureSnapshot | None, *, unattended: bool = False) -> int | None:
    """The turn time limit in minutes (the unattended run limit when `unattended`); None, for a
    hand-built admission or a snapshot without the key, leaves the built-in ceiling."""
    key = "unattended_time_limit" if unattended else "turn_time_limit"
    found = features.features.get(key) if features is not None else None
    return None if found is None else limit_int(found.value)


@dataclass(frozen=True)
class SessionToolset:
    """What a session's features change in the agent's tools. The default changes nothing.

    `builtins` holds only the places' overrides: a builtin's agent tier is the agent's own
    tool config, so a broader tier decides only when the agent left that tool unset."""

    daimon_tools: bool = True
    builtins: Mapping[str, bool] = field(default_factory=dict[str, bool])
    repo_memory: bool = True
    memory_on: bool = True
    """Repository memory is on here, not off or missing its setup: legacy readers step aside."""
    env_file: bool = True
    """`agent_env_file`: the agent's keys are mounted as `.env`."""
    web_app: bool = True
    """`web_awareness`: the web app's own tools (`WEB_APP_TOOLS`) are offered."""
    self_knowledge: bool = True
    """`self_knowledge`: the docs and source tools (`SELF_KNOWLEDGE_TOOLS`) are offered."""
    off_capabilities: frozenset[str] = frozenset()
    """Capabilities that are Off (a tier or their default), whose setup is missing, or whose spec
    leaves this platform out: their tools are not offered. Backend and dependency gaps at the
    default tier hide nothing."""
    owner: OwnerTools = NO_OWNER_TOOLS
    """Daimon's tools the owner's rule decides here. Where the server can ask, it asks each
    on its stored card; where it cannot, it refuses them (`described.asks`)."""
    names_conversation: bool = False
    """The session's credential names its conversation, so the server can ask (`for_grant`)."""
    listed: frozenset[str] = frozenset()
    """Daimon tools the server shows this place's chat by name (`listed_by_name`). The session
    names them on, so one begun before a tool was listed updates in place (`session_compat`)."""

    @classmethod
    def of(
        cls,
        features: FeatureSnapshot,
        agent_builtins: Mapping[str, bool | None],
        *,
        isolated: bool = False,
    ) -> SessionToolset:
        """From a snapshot holding `TOOLSET_KEYS`; an isolated agent's tools only ever shrink."""
        builtins: dict[str, bool] = {}
        for tool in BUILTIN_TOOLS:
            found = features.features.get(f"tool.{tool}")
            if found is None or found.tier in ("default", "agent"):
                continue
            broad = found.tier in ("deployment", "workspace")
            if broad and not found.locked and agent_builtins.get(tool) is not None:
                continue
            if found.on and isolated:
                continue
            builtins[tool] = found.on
        memory = features.features.get("repo_memory")
        env = features.features.get("agent_env_file")
        web = features.features.get("web_awareness")
        knows = features.features.get("self_knowledge")
        toolset = cls(
            daimon_tools=not isolated,
            builtins=builtins,
            repo_memory=memory is None or not hides_tools(memory),
            memory_on=memory is not None and memory.on,
            env_file=env is None or env.on,
            web_app=web is None or not hides_tools(web),
            self_knowledge=knows is None or not hides_tools(knows),
            off_capabilities=frozenset(
                key
                for key in CAPABILITY_KEYS
                if (cap := features.features.get(key)) is not None and hides_tools(cap)
            ),
            owner=owner_tools_at(features),
        )
        if isolated:
            return toolset
        listed = listed_by_name(features.place.platform, toolset.hidden_daimon_tools)
        return replace(toolset, listed=listed)

    def for_grant(self, chat_session_id: str | None) -> SessionToolset:
        """This toolset for a session whose credential names its conversation
        (`chat_session_id`), or does not: the server can only ask a person for a call it
        can tie to a conversation, and refuses the rest."""
        named = chat_session_id is not None
        if not self.owner or named == self.names_conversation:
            return self
        return replace(self, names_conversation=named)

    @property
    def server_asked(self) -> frozenset[str]:
        """The tools the server's stored card asks for here, left off the pause list
        (`described.asks.server_asked`, on a chat session's path)."""
        path = chat_session_path(names_conversation=self.names_conversation)
        return server_asked(self.owner, path)

    @property
    def changes(self) -> bool:
        return (
            not self.daimon_tools
            or bool(self.builtins)
            or not self.repo_memory
            or not self.env_file
            or not self.web_app
            or not self.self_knowledge
            or bool(self.off_capabilities)
            or bool(self.owner)
        )

    def legacy_memory_servers(self, names: tuple[str, ...]) -> tuple[str, ...]:
        """`names` (already limited to a set-up deployment) while native memory is on here."""
        return names if self.memory_on else ()

    @property
    def hidden_daimon_tools(self) -> frozenset[str]:
        """Daimon tools this place turns off on the session's `daimon-mcp` toolset."""
        memory = () if self.repo_memory else ("repo_memory",)
        web = () if self.web_app else ("web_awareness",)
        knows = () if self.self_knowledge else ("self_knowledge",)
        return gated_tools((*self.off_capabilities, *memory, *web, *knows))

    def apply_builtins(self, tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """`tools` with the overrides applied; turning off a tool the agent lacks adds nothing."""
        typed = cast(list[Tool], tools)
        for tool, enabled in sorted(self.builtins.items()):
            had = builtin_enabled(typed, tool)
            if had is not enabled and (enabled or had is not None):
                typed = with_builtin(typed, tool, enabled)
        return [_with_policies(cast(dict[str, Any], entry)) for entry in typed]


def owner_tools_at(
    features: FeatureSnapshot | None, *, table: Mapping[str, Described] = TABLE
) -> OwnerTools:
    """The tools of `table` the owner's rule decides where `features` were resolved; a
    snapshot without an owner feature reads it Off. `table` is where Daimon's own tools
    are described; only a test passes its own."""
    if features is None:
        return NO_OWNER_TOOLS
    on = frozenset(
        key
        for described in table.values()
        if (key := described.owner_feature) is not None
        and (found := features.features.get(key)) is not None
        and found.on
    )
    return owner_tools_on(on, table=table)


def _with_policies(entry: dict[str, Any]) -> dict[str, Any]:
    """A toolset whose added configs carry its default permission policy, as MA reports them."""
    if not str(entry.get("type", "")).startswith("agent_toolset"):
        return entry
    default: dict[str, Any] = dict(entry.get("default_config") or {"enabled": False})
    policy = default.setdefault("permission_policy", {"type": "always_allow"})
    configs = [{"permission_policy": policy, **c} for c in entry.get("configs") or ()]
    return {**entry, "default_config": default, "configs": configs}


def agent_builtins(tools: list[Tool]) -> dict[str, bool | None]:
    """The agent tier of every `tool.*` key: the tool's own config entry, or Off when the
    agent's toolset is off by default and does not list it; None (Default) otherwise."""
    return {tool: _own_builtin(tools, tool) for tool in BUILTIN_TOOLS}


def _own_builtin(tools: list[Tool], tool: str) -> bool | None:
    found: bool | None = None
    for entry in tools:
        if not str(entry.get("type", "")).startswith("agent_toolset"):
            continue
        raw = cast(dict[str, Any], entry)
        default = cast(dict[str, Any], raw.get("default_config") or {}).get("enabled")
        config = next((c for c in raw.get("configs") or () if c.get("name") == tool), None)
        if config is None and default is not False:
            continue
        enabled = None if config is None else config.get("enabled")
        on = bool(enabled) if enabled is not None else default is not False
        found = on or bool(found)
    return found


def builtins_of(agent: BetaManagedAgentsAgent) -> dict[str, bool | None]:
    """The agent tier of every `tool.*` key, from `agent`'s own tool config."""
    return agent_builtins(cast(list[Tool], [tool.model_dump(mode="json") for tool in agent.tools]))


def agent_toolset(
    features: FeatureSnapshot | None, agent: BetaManagedAgentsAgent
) -> SessionToolset:
    """The toolset a session of `agent` runs with at the place `features` was resolved."""
    if features is None:
        return DEFAULT_TOOLSET
    return SessionToolset.of(features, builtins_of(agent), isolated=is_isolated(agent))


def is_isolated(agent: BetaManagedAgentsAgent) -> bool:
    """Whether `agent` is isolated (`daimon_isolated`): it gets no Daimon tools."""
    # Imported here: `defaults` reaches the session snapshot, which imports this module.
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED

    return (agent.metadata or {}).get(MA_METADATA_KEY_ISOLATED) == "true"


DEFAULT_TOOLSET: Final = SessionToolset()


def builtin_enabled(tools: list[Tool], tool: str) -> bool | None:
    """Whether any of the agent's toolsets turns `tool` on; None when it has none."""
    found: bool | None = None
    for entry in tools:
        if not str(entry.get("type", "")).startswith("agent_toolset"):
            continue
        raw = cast(dict[str, Any], entry)
        default = cast(dict[str, Any], raw.get("default_config") or {}).get("enabled")
        on = default is not False
        for config in raw.get("configs") or ():
            if config.get("name") == tool:
                enabled = config.get("enabled")
                on = bool(enabled) if enabled is not None else default is not False
                break
        found = on or bool(found)
    return found


def with_read_kept(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`tools` with the read tool on where a built-in toolset has it off; unchanged when it
    is on or there is no built-in toolset. Skills need read, and Managed Agents refuses a
    session, or an update, that has skills and no read."""
    if builtin_enabled(cast(list[Tool], tools), "read") is not False:
        return tools
    return SessionToolset(builtins={"read": True}).apply_builtins(tools)


def with_builtin(tools: list[Tool], tool: str, enabled: bool | None) -> list[Tool]:
    """`tools` with `tool` turned on or off, or (None) its own entry removed; any
    permission policy it had is kept.

    An agent with no toolset gains one holding only `tool`, never the defaults.
    """
    if enabled is None:
        return [_without(entry, tool) for entry in tools]
    if builtin_enabled(tools, tool) is None:
        only: Tool = cast(
            Tool,
            {
                "type": TOOLSET_TYPE,
                "default_config": {"enabled": False},
                "configs": [{"name": tool, "enabled": enabled}],
            },
        )
        return [*tools, only]
    updated: list[Tool] = []
    for entry in tools:
        if not str(entry.get("type", "")).startswith("agent_toolset"):
            updated.append(entry)
            continue
        raw = dict(cast(dict[str, Any], entry))
        configs = [dict(config) for config in raw.get("configs") or ()]
        for config in configs:
            if config.get("name") == tool:
                config["enabled"] = enabled
                break
        else:
            configs.append({"name": tool, "enabled": enabled})
        raw["configs"] = configs
        updated.append(cast(Tool, raw))
    return updated


def _without(entry: Tool, tool: str) -> Tool:
    if not str(entry.get("type", "")).startswith("agent_toolset"):
        return entry
    raw = dict(cast(dict[str, Any], entry))
    raw["configs"] = [c for c in raw.get("configs") or () if c.get("name") != tool]
    return cast(Tool, raw)
