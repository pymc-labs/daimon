"""The storage boundary for a `closed` step.

The model sees the step's content in its own session. Workflow records never retain its
prose: each writer replaces content before its first database write, including live
activity.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Final

from daimon.core.workflows import engine
from daimon.core.workflows.spec import is_content_free
from daimon.core.workflows.tool_declarations import CLOSED_TOOLS
from pydantic import JsonValue

FIXED_BRIEF: Final = "Closed step started."
FIXED_NOTE: Final = "Closed step updated its plan."
FIXED_FAILURE: Final = "Closed step failed."
PATH_UNSUPPORTED_REASON: Final = "content_free_path_unsupported"
PATH_UNSUPPORTED_MESSAGE: Final = (
    "This closed step cannot run on its agent's current model provider. "
    "Ask an admin to choose a provider that limits the step to its listed tools. "
    "Nothing was read."
)


HELD_REASON: Final = "mail_step_held"
HELD_MESSAGE: Final = (
    "This step is closed, but its channel is limited to itself, so it can't run. "
    "Move it to another channel."
)
TOOLS_GONE_REASON: Final = "step_tools_refused"
TOOLS_GONE: Final = (
    "This step may no longer use its server here, or one of the tools it lists, so it did not "
    "start. Check the connection and its agent's tool rules, then publish the workflow again."
)
TOOLS_UNREAD_REASON: Final = "step_tools_unread"
TOOLS_UNREAD: Final = "Daimon could not check this step's server, so it did not start. Try again."
#: The failures whose own fixed sentence tells the owner what to do. Each is stored as the
#: sentence declared here, never as the text the failure arrived with.
OWNER_SENTENCES: Final = {
    PATH_UNSUPPORTED_REASON: PATH_UNSUPPORTED_MESSAGE,
    HELD_REASON: HELD_MESSAGE,
    TOOLS_GONE_REASON: TOOLS_GONE,
    TOOLS_UNREAD_REASON: TOOLS_UNREAD,
}


def stored[T](node: object, value: T, replacement: T) -> T:
    """Use `replacement` for a closed step, preserving other steps byte for byte."""
    return replacement if is_content_free(node) else value


def tool(node: object, name: str) -> str:
    """Keep a closed step's own tool names; a refused name may be model prose."""
    return name if not is_content_free(node) or name in CLOSED_TOOLS else "unlisted tool"


def recorded(node: object, data: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Cut tool result fields without adding keys to an ordinary step's event."""
    if not is_content_free(node):
        return data
    result = dict(data)
    if result["result"] == "fail":
        result["reason"] = FIXED_FAILURE
    else:
        for field in ("output", "summary", "reason", "route"):
            if field in result:
                result[field] = None
    return result


def outcome(node: object, value: engine.Outcome) -> engine.Outcome:
    """Keep the outcome's class and reason while removing model and mail content."""
    if not is_content_free(node):
        return value
    if isinstance(value, engine.Succeeded):
        return replace(
            value,
            output=None,
            route=None,
            summary=None,
            files=(),
            posted=(),
            state=None,
            dropped=(),
        )
    if isinstance(value, engine.Failed):
        return replace(
            value,
            message=OWNER_SENTENCES.get(value.reason or "", FIXED_FAILURE),
        )
    return replace(value, message=FIXED_FAILURE)
