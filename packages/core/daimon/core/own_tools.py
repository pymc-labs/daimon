"""Daimon's reshaped own tools, and the older tools each one replaces.

The lists here are computed from each tool's description (`daimon.core.described`): which
set a tool is in, the older tools a new one replaces, and the older tools one call of it
may stand for.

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

from daimon.core.described.views import (
    LEAD_INTAKE_STEP_TOOLS as LEAD_INTAKE_STEP_TOOLS,
)
from daimon.core.described.views import (
    NEW_OWN_TOOLS as NEW_OWN_TOOLS,
)
from daimon.core.described.views import (
    PUBLISHED_PARTS as PUBLISHED_PARTS,
)
from daimon.core.described.views import (
    REPLACED_BY as REPLACED_BY,
)
from daimon.core.described.views import (
    REPLACED_OWN_TOOLS as REPLACED_OWN_TOOLS,
)
from daimon.core.described.views import (
    ROUTINE_RUN_TOOLS as ROUTINE_RUN_TOOLS,
)
from daimon.core.described.views import (
    candidate_old_names as candidate_old_names,
)

__all__ = [
    "NEW_OWN_TOOLS",
    "PUBLISHED_PARTS",
    "candidate_old_names",
    "REPLACED_BY",
    "REPLACED_OWN_TOOLS",
    "ROUTINE_RUN_TOOLS",
    "has_new_own_tools",
    "LEAD_INTAKE_STEP_TOOLS",
    "hidden_for_set",
    "hidden_own_tools",
    "replacement_of",
]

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
    daimon_tools: frozenset[str] | None, *, in_routine_run: bool, in_workflow_step: bool = False
) -> frozenset[str]:
    """The tools a caller with `daimon_tools` is neither listed nor finds nor may call.

    The older set keeps every tool it has today, so only the new set loses the tools
    that work only inside a routine run, and only outside one. Every caller but a lead
    intake workflow's step loses the tools only such a step can use.
    """
    return hidden_for_set(
        has_new_own_tools(daimon_tools),
        in_routine_run=in_routine_run,
        in_workflow_step=in_workflow_step,
    )


def hidden_for_set(
    new_set: bool, *, in_routine_run: bool, in_workflow_step: bool = False
) -> frozenset[str]:
    """`hidden_own_tools` for a caller whose set is already known."""
    if not new_set:
        hidden = NEW_OWN_TOOLS
    elif in_routine_run:
        hidden = REPLACED_OWN_TOOLS
    else:
        hidden = REPLACED_OWN_TOOLS | ROUTINE_RUN_TOOLS
    return hidden if in_workflow_step else hidden | LEAD_INTAKE_STEP_TOOLS


def replacement_of(tool_name: str) -> str | None:
    """The new tool that took over `tool_name`'s job, or None."""
    return _REPLACEMENT.get(tool_name)
