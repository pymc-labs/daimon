"""A contained step whose tools are on a company data server: what it may list and its item."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Final, Literal

from daimon.core.workflows.spec import AgentNode, held_tools
from daimon.core.workflows.tool_declarations import own_tool
from daimon_door import STEP_ITEM

ITEM_REFUSED: Final = "This step takes only an id from its server: each item is one, as text."
TEST_REFUSED: Final = "A test run can't use this step: its server records what the step does."


def signed_tools(node: object) -> frozenset[str]:
    """The company data tools a contained step holds; empty for every other node."""
    held = held_tools(node) if isinstance(node, AgentNode) else frozenset[str]()
    return frozenset(tool for tool in held if not own_tool(tool))


def signed_names(node: object) -> frozenset[str]:
    """Their names, as Daimon's own server lists them to the step."""
    return frozenset(tool.partition("/")[2] for tool in signed_tools(node))


def tools_problem(
    tools: Collection[str],
    known: Mapping[str, Literal["read", "write", "unusable"]],
    approved: Collection[str],
) -> str | None:
    """Why a contained step may not hold these company data tools, by code. `known` are all its
    servers declare for such steps (`taint.step_tools`), `approved` those of `tools` whose writes
    publishing approved (`unattended.preapproved`)."""
    kinds = {known.get(tool, "unusable") for tool in tools}
    if "unusable" in kinds:
        return "contained_tool"
    if len({tool.partition("/")[0] for tool in tools}) != 1:
        return "contained_server"
    # Only a write ends a step: a read passes no write approval.
    return None if any(known[tool] == "write" for tool in approved) else "contained_end"


def item_id(item: object) -> str | None:
    """The item, if it is one opaque id its server issued. Daimon stores an item and its label,
    so nothing else may be one: a field's name could carry text as well as its value."""
    return item if isinstance(item, str) and STEP_ITEM.fullmatch(item) else None
