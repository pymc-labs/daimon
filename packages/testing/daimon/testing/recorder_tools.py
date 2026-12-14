"""The meeting recorder's tools as its published tool list declares their arguments, for the
fakes that stand in for it.

A fake recorder answers a call only when its arguments fit the tool's declared schema, and
refuses it otherwise, as the recorder's own input validation does: a missing required
argument or one the tool does not declare is a tool error. So a client that names an
argument wrongly fails its tests instead of passing against a lenient fake. Each entry is
(required, declared); the declared names are the recorder's own.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

RECORDER_TOOLS: Final[Mapping[str, tuple[frozenset[str], frozenset[str]]]] = {
    "get_current_user": (frozenset(), frozenset()),
    "list_workspaces": (frozenset(), frozenset()),
    "get_workspace": (frozenset({"workspaceId"}), frozenset({"workspaceId"})),
    "list_participants": (frozenset(), frozenset({"workspaceId"})),
    "list_collections": (frozenset(), frozenset({"workspaceId"})),
    "list_meetings": (
        frozenset(),
        frozenset(
            {
                "collectionId",
                "hasParticipantEmail",
                "order",
                "pageNumber",
                "pageSize",
                "sortBy",
                "uploadedBy",
                "uploadedFrom",
                "uploadedTo",
                "workspaceId",
            }
        ),
    ),
    "get_meeting": (frozenset({"videoId"}), frozenset({"videoId"})),
}
PAGE_SIZE_MOST: Final = 16
"""The most meetings `list_meetings` gives in one page."""


def refused_arguments(tool: str, arguments: Mapping[str, object]) -> str | None:
    """The recorder's input validation error for a call of `tool` with `arguments`; None
    when they fit its declared schema."""
    declared = RECORDER_TOOLS.get(tool)
    if declared is None:
        return f"Unknown tool: {tool}"
    required, allowed = declared
    missing = sorted(required - arguments.keys())
    if missing:
        return f"Input validation error: '{missing[0]}' is a required property"
    unexpected = sorted(arguments.keys() - allowed)
    if unexpected:
        return f"Input validation error: '{unexpected[0]}' was unexpected"
    size = arguments.get("pageSize")
    if isinstance(size, int) and not 1 <= size <= PAGE_SIZE_MOST:
        return f"Input validation error: pageSize must be at most {PAGE_SIZE_MOST}"
    return None


__all__ = ["PAGE_SIZE_MOST", "RECORDER_TOOLS", "refused_arguments"]
