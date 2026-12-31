"""The storage boundary for a step that decides one mail.

The model sees the mail in its own session. Workflow records never retain its prose:
each writer replaces content before its first database write, including live activity.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Final

from daimon.core.lead_intake_execution import DECIDE_STEP_TOOLS, is_decide_step
from daimon.core.workflows import engine
from pydantic import JsonValue

FIXED_BRIEF: Final = "Mail decision step started."
FIXED_NOTE: Final = "Mail decision step updated its plan."
FIXED_FAILURE: Final = "Mail decision failed."
PATH_UNSUPPORTED_REASON: Final = "content_free_path_unsupported"
PATH_UNSUPPORTED_MESSAGE: Final = (
    "This mail-deciding step cannot run on its agent's current model provider. "
    "Ask an admin to choose a provider that limits the step to its mail tools. "
    "The mail remains unread."
)


HELD_REASON: Final = "mail_step_held"
HELD_MESSAGE: Final = (
    "This step decides mail, but its channel is limited to itself, so it can't. "
    "Move it to another channel."
)
#: The failures whose own fixed sentence tells the owner what to do. Each is stored as the
#: sentence declared here, never as the text the failure arrived with.
OWNER_SENTENCES: Final = {
    PATH_UNSUPPORTED_REASON: PATH_UNSUPPORTED_MESSAGE,
    HELD_REASON: HELD_MESSAGE,
}


def stored[T](node: object, value: T, replacement: T) -> T:
    """Use `replacement` for a mail decision, preserving other steps byte for byte."""
    return replacement if is_decide_step(node) else value


def tool(node: object, name: str) -> str:
    """Keep the two fixed tool names; a refused name may be model prose."""
    return name if not is_decide_step(node) or name in DECIDE_STEP_TOOLS else "mail decision tool"


def recorded(node: object, data: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Cut tool result fields without adding keys to an ordinary step's event."""
    if not is_decide_step(node):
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
    if not is_decide_step(node):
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
