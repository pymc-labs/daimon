"""The one gate: whether a person's call to a connection runs.

Every direct path (a tool call, `use_tool`, a skill or knowledge read, what an agent is
given) decides here before anything leaves Daimon, so a guessed name, a paused connection
or a tool nobody approved is refused the same way on each. Pure.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.connections.model import Held, Offered, Reach, tool_permission

Code = Literal[
    "not_shared",
    "paused",
    "tool_waiting",
    "tool_off",
    "reads_only",
    "no_such_tool",
    "skill_waiting",
    "not_set_up",
    "sign_in_needed",
]
"""Why a call is refused. The last two come from dialing the server (no key yet, no
sign-in yet), not from this gate; they share the vocabulary the call record uses."""

Reason = Literal["ran"] | Code


@dataclass(frozen=True, slots=True)
class Decision:
    """`code` is `ran` when the call runs; `text` is what the person reads when it does not."""

    verdict: Literal["run", "refuse"]
    code: Reason
    text: str


RUN: Final = Decision("run", "ran", "")

_HELP: Final = "Ask an admin."


def _refuse(code: Code, text: str) -> Decision:
    return Decision("refuse", code, text)


def _reach_refusal(reach: Reach | None) -> Decision | None:
    if reach is None:
        return _refuse(
            "not_shared",
            "You cannot use this connection. Ask the person who added it, or an admin.",
        )
    if reach.connection.paused:
        return _refuse(
            "paused",
            f"{reach.connection.name} is paused, so nobody can use it for now. "
            "Ask an admin or the person who added it.",
        )
    return None


def decide_call(reach: Reach | None, tool: Offered | Held | None) -> Decision:
    """Whether `tool` (as `review` found it for this person) may be called through `reach`.
    `None` for `reach` is a connection the person does not reach; for `tool`, one the server
    does not list."""
    refused = _reach_refusal(reach)
    if refused is not None:
        return refused
    assert reach is not None, "a missing reach was refused above"
    name = reach.connection.name
    match tool:
        case None:
            return _refuse("no_such_tool", f"{name} has no tool with that name.")
        case Held(why="waiting"):
            return _refuse(
                "tool_waiting",
                f"This tool on {name} is waiting for an admin to check it. {_HELP}",
            )
        case Held():
            return _refuse(
                "tool_off", f"An admin turned this tool off on {name}. Ask an admin if you need it."
            )
        case Offered(kind=kind):
            if tool_permission(reach.connection.changes, kind) == "disabled":
                return _refuse(
                    "reads_only",
                    f"{name} only lets people read, and this tool would change something. "
                    "An admin can let it make changes.",
                )
            return RUN


def decide_read(reach: Reach | None, *, skill_approved: bool = True) -> Decision:
    """The same gate for a skill or knowledge read: `skill_approved` is False for a skill
    `review.skills_visible` held back."""
    refused = _reach_refusal(reach)
    if refused is not None:
        return refused
    assert reach is not None, "a missing reach was refused above"
    if not skill_approved:
        return _refuse(
            "skill_waiting",
            f"This skill on {reach.connection.name} is waiting for an admin to check it. {_HELP}",
        )
    return RUN


__all__ = ["RUN", "Code", "Decision", "Reason", "decide_call", "decide_read"]
