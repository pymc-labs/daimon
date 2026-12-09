"""Which Daimon tools a capability feature turns off, for session toolsets and the server.

Daimon's own tools are mapped here by name. An add-on's tools are Demo chat's
(`ADDON_FEATURE`), taken from the accepted catalogue the caller passes in
(`daimon.core.features.addon_catalogue.accepted`), which never holds a name mapped here or
registered by Daimon. A caller with no catalogue gates no add-on tool.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

from daimon.core.capability_tools import CAPABILITY_KEYS, CAPABILITY_TOOLS
from daimon.core.extend import Loaded
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.repo_memory_tools import REPO_MEMORY_TOOLS

GATED_KEYS: Final[tuple[str, ...]] = (
    *CAPABILITY_KEYS, "repo_memory", "web_awareness", "self_knowledge",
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

_TOOLS: Final[dict[str, frozenset[str]]] = {
    **CAPABILITY_TOOLS,
    "repo_memory": REPO_MEMORY_TOOLS,
    "web_awareness": WEB_APP_TOOLS,
    "self_knowledge": SELF_KNOWLEDGE_TOOLS,
}
_FEATURE_OF: Final[dict[str, str]] = {tool: key for key, tools in _TOOLS.items() for tool in tools}

ADDON_FEATURE: Final = "demo_workspace"
"""The feature every add-on tool belongs to: Demo chat."""
NO_ADDONS: Final = Loaded()
"""The catalogue of a process that registers no tools: no add-on tool is gated."""


def hides_tools(found: ResolvedFeature) -> bool:
    """Off here hides the feature's tools. Platform, backend and dependency gaps at the
    default tier hide nothing. Memory's tools are registered only once it is set up and not
    locked Off, so a gap or a lock there leaves nothing to hide; any other Off hides them."""
    if found.on:
        return False
    if found.key == "repo_memory":
        return found.unavailable is None and not (found.tier == "deployment" and found.locked)
    return found.tier != "default" or found.unavailable in (None, "requires")


#: A new own tool that does the jobs of several features' tools, by those features. It
#: leaves a session only when all of them are Off; each call is gated by the part it is.
MERGED_TOOL_FEATURES: Final[dict[str, frozenset[str]]] = {
    "publish": frozenset({"notebooks", "report_publish"}),
}


GATE_NAMES: Final = frozenset(_FEATURE_OF) | STOP_TOOLS | frozenset(MERGED_TOOL_FEATURES)
"""Every tool name the gate maps itself: Daimon's, so never an add-on's."""


def gated_tools(keys: Iterable[str], addons: Loaded = NO_ADDONS) -> frozenset[str]:
    """The Daimon tools a session loses when `keys` (from `GATED_KEYS`) are Off, with the
    accepted add-on tools of `addons` when Demo chat is among them."""
    off = frozenset(keys)
    merged = {tool for tool, parts in MERGED_TOOL_FEATURES.items() if parts <= off}
    own = frozenset[str]().union(*(_TOOLS[key] for key in off)) | merged
    added = frozenset(addons.owners) if ADDON_FEATURE in off else frozenset[str]()
    return (own | added) - SESSION_KEPT_TOOLS


def server_gate_key(tool: str, addons: Loaded = NO_ADDONS) -> str | None:
    """The feature whose Off makes the server refuse `tool`; None when nothing gates it. An
    accepted add-on tool of `addons` is Demo chat's."""
    if tool in STOP_TOOLS:
        return None
    return _FEATURE_OF.get(tool) or (ADDON_FEATURE if tool in addons.owners else None)
