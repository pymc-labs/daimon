"""Which Daimon tools a capability feature turns off, for session toolsets and the server."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Final, Literal

from daimon.core.capability_tools import CAPABILITY_KEYS, CAPABILITY_TOOLS
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.repo_memory_tools import REPO_MEMORY_TOOLS

ALSO_GATED: Final[dict[str, str]] = {"agent_connections": "connections"}
"""A second feature on all of another's tools: Off for either takes them. Refusals and
`server_gate_key` name the first feature; `second_gate` finds the other."""

GATED_KEYS: Final[tuple[str, ...]] = (
    *CAPABILITY_KEYS, *ALSO_GATED, "repo_memory", "web_awareness", "self_knowledge",
)  # fmt: skip

WEB_APP_TOOLS: Final[frozenset[str]] = frozenset(
    {
        "list_web_invites",
        "create_web_invite",
        "set_web_invite_files",
        "issue_visitor_link",
        "revoke_web_link",
        "update_web_person",
        "list_agent_web_access",
        "set_agent_web_access",
    }
)
"""Tools that exist only for the web app: `web_awareness` Off hides and refuses them. The
people and group lookups stay: allowances, owners and turn rules take their ids."""

SELF_KNOWLEDGE_TOOLS: Final[frozenset[str]] = frozenset(
    {"read_daimon_docs", "search_daimon_docs", "read_daimon_source", "search_daimon_source"}
)
"""This release's docs and source: `self_knowledge` Off hides and refuses them. They stay behind
`search_tools`, never pinned, so a pinned provider install's exact allowlist still reaches them
through `call_tool` and its catalogue does not change."""

STOP_TOOLS: Final[frozenset[str]] = frozenset(
    {
        "compute_stop_session",
        "compute_list_sessions",
        "list_long_jobs",
        "get_long_job",
        "cancel_long_job",
    }
)
"""The server keeps these callable while their feature is Off: Off leaves running work running,
so it must stay findable and stoppable."""

SESSION_KEPT_TOOLS: Final[frozenset[str]] = frozenset(
    {"compute_stop_session", "compute_list_sessions"}
)
"""Compute Off hides the rest of its tools from a session but not these two: a running sandbox
session must stay stoppable from chat. Long jobs have no such exception; their tools all go."""

CONNECTION_KEYS: Final = ("connections", "agent_connections")

_TOOLS: Final[dict[str, frozenset[str]]] = {
    **CAPABILITY_TOOLS,
    "repo_memory": REPO_MEMORY_TOOLS,
    "web_awareness": WEB_APP_TOOLS,
    "self_knowledge": SELF_KNOWLEDGE_TOOLS,
}
_FEATURE_OF: Final[dict[str, str]] = {tool: key for key, tools in _TOOLS.items() for tool in tools}
_TOOLS.update({second: _TOOLS[first] for second, first in ALSO_GATED.items()})


def connections_open(features: Mapping[str, ResolvedFeature]) -> bool:
    """Whether the workspace has connections on and the agent is not blocked from them. One
    that was not read counts as Off."""
    found = [features.get(key) for key in CONNECTION_KEYS]
    return all(each is not None and each.on for each in found)


def connections_told(features: Mapping[str, ResolvedFeature]) -> Literal["on", "off"] | None:
    """What a turn's controls say of connections: open here, off for the whole workspace, or
    nothing, for a blocked agent and where the setting was not read."""
    whole = features.get("connections")
    if whole is not None and not whole.on:
        return "off"
    return "on" if connections_open(features) else None


def hides_tools(found: ResolvedFeature) -> bool:
    """Off here hides the feature's tools. Platform, backend and dependency gaps at the
    default tier hide nothing. Memory's tools are registered only once it is set up and not
    locked Off, so a gap or a lock there leaves nothing to hide; any other Off hides them.
    A staged switch's Report only (`shadow`) hides them too: it changes nothing people see."""
    if found.on and found.value != "shadow":
        return False
    if found.key == "repo_memory":
        return found.unavailable is None and not (found.tier == "deployment" and found.locked)
    return found.tier != "default" or found.unavailable in (None, "requires", "workspace")


#: A new own tool that does the jobs of several features' tools, by those features. It
#: leaves a session only when all of them are Off; each call is gated by the part it is.
MERGED_TOOL_FEATURES: Final[dict[str, frozenset[str]]] = {
    "publish": frozenset({"notebooks", "report_publish"}),
}


def gated_tools(keys: Iterable[str]) -> frozenset[str]:
    """The Daimon tools a session loses when `keys` (from `GATED_KEYS`) are Off."""
    off = frozenset(keys)
    merged = {tool for tool, parts in MERGED_TOOL_FEATURES.items() if parts <= off}
    return (frozenset[str]().union(*(_TOOLS[key] for key in off)) | merged) - SESSION_KEPT_TOOLS


def server_gate_key(tool: str) -> str | None:
    """The feature whose Off makes the server refuse `tool`; None when nothing gates it."""
    return None if tool in STOP_TOOLS else _FEATURE_OF.get(tool)


def second_gate(key: str) -> str | None:
    """The feature that must be on besides `key` for `key`'s tools (`ALSO_GATED`)."""
    return next((second for second, first in ALSO_GATED.items() if first == key), None)
