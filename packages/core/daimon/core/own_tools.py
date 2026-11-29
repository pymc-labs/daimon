"""Daimon's reshaped own tools, and the older tools each one replaces.

An agent has the new set when its daimon toolset turns its default off and enables at
least one of `NEW_OWN_TOOLS` by name. The MCP server then hides every replaced tool from
it; every other caller keeps the older tools and never sees the new ones. A caller has
one set or the other, so skills, rules and agent lists written for one set keep meaning
what they say.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

__all__ = [
    "NEW_OWN_TOOLS",
    "REPLACED_BY",
    "REPLACED_OWN_TOOLS",
    "ROUTINE_RUN_TOOLS",
    "has_new_own_tools",
    "hidden_for_set",
    "hidden_own_tools",
    "replacement_of",
]

#: Each new tool, and the older tools whose jobs it takes over.
REPLACED_BY: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {
        "post": frozenset({"send_message", "create_thread"}),
        "fix_post": frozenset({"edit_message", "rename_thread", "archive_thread"}),
        "delete_post": frozenset({"delete_message", "delete_reply", "delete_thread"}),
        "attach": frozenset({"create_file_upload_url"}),
        "publish": frozenset(
            {"publish_report", "create_notebook_upload_url", "create_attachment_upload_url"}
        ),
        "schedule": frozenset({"create_routine", "create_timer"}),
        "schedules": frozenset(
            {
                "get_routine",
                "list_routines",
                "update_routine",
                "run_routine",
                "delete_routine",
                "list_watches",
                "show_watch",
                "pause_watch",
                "list_timers",
                "cancel_timer",
            }
        ),
    }
)

NEW_OWN_TOOLS: Final[frozenset[str]] = frozenset(REPLACED_BY)
REPLACED_OWN_TOOLS: Final[frozenset[str]] = frozenset[str]().union(*REPLACED_BY.values())

#: Tools that work only inside a routine run: the new set is shown them only there.
ROUTINE_RUN_TOOLS: Final[frozenset[str]] = frozenset({"report_routine_problem"})

_REPLACEMENT: Final[Mapping[str, str]] = MappingProxyType(
    {old: new for new, olds in REPLACED_BY.items() for old in olds}
)


def has_new_own_tools(daimon_tools: frozenset[str] | None) -> bool:
    """Whether an agent enabling `daimon_tools` by name has the new set.

    `None` is a toolset whose default is on, or no daimon toolset at all: the older set,
    whatever that toolset also names.
    """
    return daimon_tools is not None and not daimon_tools.isdisjoint(NEW_OWN_TOOLS)


def hidden_own_tools(
    daimon_tools: frozenset[str] | None, *, in_routine_run: bool
) -> frozenset[str]:
    """The tools a caller with `daimon_tools` is neither listed nor finds nor may call.

    The older set keeps every tool it has today, so only the new set loses the tools
    that work only inside a routine run, and only outside one.
    """
    return hidden_for_set(has_new_own_tools(daimon_tools), in_routine_run=in_routine_run)


def hidden_for_set(new_set: bool, *, in_routine_run: bool) -> frozenset[str]:
    """`hidden_own_tools` for a caller whose set is already known."""
    if not new_set:
        return NEW_OWN_TOOLS
    return REPLACED_OWN_TOOLS if in_routine_run else REPLACED_OWN_TOOLS | ROUTINE_RUN_TOOLS


def replacement_of(tool_name: str) -> str | None:
    """The new tool that took over `tool_name`'s job, or None."""
    return _REPLACEMENT.get(tool_name)
