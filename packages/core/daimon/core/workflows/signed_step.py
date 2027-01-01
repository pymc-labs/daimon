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
    """The company data tools a contained step lists, so whether it is such a step; empty for every
    other node. What it may use of them is for publishing (`unattended.company_tools`) and, as it
    runs, for the connections gate (`connected.tools_now`) to say."""
    if not isinstance(node, AgentNode) or not isinstance(node.tools, list):
        return frozenset()
    return frozenset(tool for tool in held_tools(node, node.tools) if not own_tool(tool))


def kept_tools(node: object) -> frozenset[str]:
    """Those of them that its own `writes` do not refuse: all that it asks the gate for."""
    writes = node.writes if isinstance(node, AgentNode) else None
    rules = writes if isinstance(writes, dict) else {}
    return frozenset(tool for tool in signed_tools(node) if rules.get(tool) != "refuse")


def signed_names(node: object) -> frozenset[str]:
    """Their names, for what is kept of a call: a listed name is the author's word, no content."""
    return frozenset(tool.partition("/")[2] for tool in signed_tools(node))


def tools_problem(
    tools: Collection[str],
    known: Mapping[str, Literal["read", "write", "unusable"]],
    held: Collection[str],
) -> str | None:
    """Why a contained step may not hold these company data tools, by code. `known` are all its
    servers declare for such steps (`taint.step_tools`), `held` those it may use of `tools`
    (`unattended.company_tools`)."""
    kinds = {known.get(tool, "unusable") for tool in tools}
    if "unusable" in kinds:
        return "contained_tool"
    if len({tool.partition("/")[0] for tool in tools}) != 1:
        return "contained_server"
    # Only a write ends a step.
    return None if any(known[tool] == "write" for tool in held) else "contained_end"


def item_id(item: object) -> str | None:
    """The item, if it is one opaque id its server issued. Daimon stores an item and its label,
    so nothing else may be one: a field's name could carry text as well as its value."""
    return item if isinstance(item, str) and STEP_ITEM.fullmatch(item) else None
