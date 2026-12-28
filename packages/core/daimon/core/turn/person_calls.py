"""Which exact tool calls require a person's own starting message before any card."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final, cast

PERSON_CALL_TOOLS: Final = frozenset(
    {
        "artifact_publish",
        "artifact_source",
        "artifact_delete",
        "artifact_transfer",
        "share_secret_with",
        "repo_memory_list",
        "repo_memory_view",
        "repo_memory_save",
        "repo_memory_delete",
    }
)

# A present private argument needs the person's call, including None on creates and schedules;
# only exactly False on creates and None on update keep the ordinary card path.
CONDITIONAL_PERSON_CALL_TOOLS: Final[dict[str, tuple[str, ...]]] = {
    "create_routine": ("private",),
    "update_routine": ("private",),
    "schedule": ("private",),
    "schedules": ("set", "private"),
}
SHARED_CREATE_TOOLS: Final = frozenset({"create_routine", "schedule"})


def needs_person_for_call(name: str, args: Mapping[str, Any]) -> bool:
    """Whether this exact call needs the person before a card can be posted."""
    if name not in CONDITIONAL_PERSON_CALL_TOOLS:
        return name in PERSON_CALL_TOOLS
    value: object = args
    for key in CONDITIONAL_PERSON_CALL_TOOLS[name]:
        if not isinstance(value, Mapping) or key not in value:
            return False
        value = cast("Mapping[str, object]", value)[key]
    return (name != "update_routine" or value is not None) and not (
        name in SHARED_CREATE_TOOLS and value is False
    )
