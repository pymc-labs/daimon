"""Known step kinds and file tools in a provider run."""

import re
from collections.abc import Mapping, Sequence
from typing import NamedTuple

from pydantic import JsonValue

from .transport import NO_TOOLS_FUNCTION


class ProviderStepSurface(NamedTuple):
    step_types: frozenset[str]
    file_tools: frozenset[str]


PROVIDER_STEP_SURFACE = ProviderStepSurface(
    step_types=frozenset(
        {
            "function_call",
            "function_result",
            "mcp_server_tool_call",
            "mcp_server_tool_result",
            "model_output",
            "thought",
            "user_input",
        }
    ),
    file_tools=frozenset(
        {"view_file", "write_to_file", "replace_file_content", "list_dir", "find_by_name"}
    ),
)

_IDENTIFIER = re.compile(r"[A-Za-z0-9_./-]{1,128}")
# A call step names the tool it runs; one without a usable name is reported, not passed.
_CALL_STEP_TYPES = frozenset({"function_call", "mcp_server_tool_call"})


class Outside(NamedTuple):
    step_types: tuple[str, ...]
    tool_names: tuple[str, ...]


def _identifier(value: JsonValue) -> str:
    if isinstance(value, str) and _IDENTIFIER.fullmatch(value):
        return value
    return "other"


def outside(steps: Sequence[Mapping[str, JsonValue]], tools: frozenset[str]) -> Outside:
    """Report unexpected kinds and tool names using only the two metadata fields."""
    allowed_tools = tools | PROVIDER_STEP_SURFACE.file_tools | {NO_TOOLS_FUNCTION}
    step_types: set[str] = set()
    tool_names: set[str] = set()
    for step in steps:
        kind = step.get("type")
        if not isinstance(kind, str) or kind not in PROVIDER_STEP_SURFACE.step_types:
            step_types.add(_identifier(kind))
        name = step.get("name")
        is_call = isinstance(kind, str) and kind in _CALL_STEP_TYPES
        if (name is not None or is_call) and (
            not isinstance(name, str) or not name or name not in allowed_tools
        ):
            tool_names.add(_identifier(name))
    return Outside(tuple(sorted(step_types)), tuple(sorted(tool_names)))
