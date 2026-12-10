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

LISTED_ON_PLATFORM: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {"discord": frozenset({"search_server_history"})}
)
"""Daimon's tools a chat on a platform is shown by name beside the tool search, not only found
by it. Asked what was said in the server, a model searches for words like "messages" and
"channel", and Server history's search shares none of them, so it is listed where a copy can
exist: Discord. Its feature still decides: Off at a place, the session's toolset turns the
tool off and the server leaves it off a caller's list (`listed_by_name`)."""


def listed_by_name(platform: str | None, hidden: frozenset[str] = frozenset()) -> frozenset[str]:
    """The tools listed by name on `platform` (`LISTED_ON_PLATFORM`) less `hidden`, the tools
    a place turns off. The server's tool search and a session's toolset both read this."""
    return LISTED_ON_PLATFORM.get(platform or "", frozenset()) - hidden
