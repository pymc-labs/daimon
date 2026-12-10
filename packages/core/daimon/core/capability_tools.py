"""The `daimon-mcp` tools each capability feature offers; off, a session is not offered them."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from daimon.core.described.views import (
    FEATURE_TOOLS,
)
from daimon.core.described.views import (
    WORKFLOW_AUTHORING_TOOLS as WORKFLOW_AUTHORING_TOOLS,
)
from daimon.core.described.views import (
    WORKFLOW_STEP_TOOLS as WORKFLOW_STEP_TOOLS,
)
from daimon.core.features.registry import FEATURES

# `WORKFLOW_AUTHORING_TOOLS` is what a person's chat uses to build and run workflows; a
# workflow step never calls them. `WORKFLOW_STEP_TOOLS` is what a running workflow step's
# agent finishes its step with. Both are computed from each tool's description.

CAPABILITY_KEYS: Final[tuple[str, ...]] = (
    "watches",
    "routines",
    "workflows",
    "long_jobs",
    "compute",
    "server_history",
    "addon_tools",
    "notebooks",
    "report_publish",
    "secret_sharing",
    "media",
    "microsoft_365",
    "github",
    "lead_intake",
)
"""The capability features, in the order they are listed."""

CAPABILITY_TOOLS: Final[dict[str, frozenset[str]]] = {
    key: FEATURE_TOOLS.get(key, frozenset()) for key in CAPABILITY_KEYS
}
"""Feature key to the tools it switches, computed from each tool's description
(`daimon.core.described`). Every one binds to the session, so a tier's Off takes the tools
from the next message on; a test keeps these names equal to what the server registers.
`addon_tools` has none of Daimon's own: its tools are the add-ons' accepted catalogue
(`daimon.core.features.tool_gate.ADDON_FEATURE`)."""

LISTED_BY_NAME: Final[Mapping[str, str]] = MappingProxyType(
    {"search_server_history": "server_history"}
)
"""Daimon's tools a chat is shown by name beside the tool search, not only found by it, each
with its feature. Asked what was said in the server, a model searches for words like
"messages" and "channel", and Server history's search shares none of them. Each is listed
only on the platforms its feature's spec declares (`listed_by_name`); its feature still
decides at the place: Off, the session's toolset turns the tool off and the server leaves it
off a caller's list."""


def listed_by_name(platform: str | None, hidden: frozenset[str] = frozenset()) -> frozenset[str]:
    """The tools of `LISTED_BY_NAME` whose feature runs on `platform`, less `hidden`, the
    tools a place turns off. The server's tool search and a session's toolset both read this."""
    return (
        frozenset(
            tool
            for tool, key in LISTED_BY_NAME.items()
            if platform and FEATURES[key].on_platform(platform)
        )
        - hidden
    )
