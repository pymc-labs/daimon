"""The one gate: whether a call to a connection runs.

Every path (a tool call, a skill or knowledge read, by a person or an agent) decides here
before anything leaves Daimon, so a guessed name, a paused connection or a tool nobody
approved is refused the same way on each. `decide_call` says whether the tool may run at all,
`decide_via` whether it may run by the tool it was called with. Pure.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.connections.model import Held, Offered, Reach, tool_permission

Code = Literal[
    "not_shared",
    "not_here",
    "paused",
    "tool_waiting",
    "tool_off",
    "reads_only",
    "no_such_tool",
    "skill_waiting",
    "not_set_up",
    "needs_make_change",
    "needs_use_tool",
    "nobody_here",
    "rule_denied",
    "sign_in_needed",
]
"""Why a call is refused. `not_here` comes from `agent_use`, `not_set_up` and `sign_in_needed`
from dialing the server (no key yet, no sign-in yet), not from this gate; they share the
vocabulary the call record uses."""

Reason = Literal["ran"] | Code

Via = Literal["use_tool", "make_change", "direct", "run", "read"]
"""How a tool was called: with `use_tool`, which only reads; with `make_change`, which a person
approves first; by its own name, which only a coding tool can; or by Daimon itself, in a
workflow's run (`run`), or where it only reads (`read`: a poll, a watch, a briefing)."""
Rule = Literal["allow", "ask", "deny"]
"""What tool safety says of one call an agent makes."""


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


def decide_via(
    reach: Reach, tool: Offered, via: Via, *, rule: Rule = "allow", attended: bool = True
) -> Decision:
    """Whether a tool `decide_call` lets run may run `via` the tool it was called with. A known
    read (`Offered.reads`) needs no approval, nor does a change on a shared connection that allows
    changes and uses nobody's own account, once its tools were reviewed; `rule` can only tighten
    that. `attended` is False where nobody is there to approve; for a `run`, it says a person
    approved this very call. A `read` runs a known read and nothing else.
    Every change with a person's own account is approved."""
    if rule == "deny":
        return _refuse("rule_denied", f"A rule stops this tool here. {_HELP}")
    if via == "direct":
        return RUN
    reads = tool.reads and rule == "allow"
    allowed = bool(reach.shares) and not reach.own_account and reach.connection.changes == "allowed"
    free = reads or (rule == "allow" and allowed)
    if (via == "use_tool" and free) or (via == "run" and (free or attended)):
        return RUN
    if via == "read":
        return RUN if reads else _refuse("nobody_here", f"This may change something. {_HELP}")
    if via != "run" and (reads or (free and not attended)):
        return _refuse(
            "needs_use_tool", "This needs no approval. Call use_tool with the same values."
        )
    if not attended:
        return _refuse(
            "nobody_here", f"This needs a person's approval and nobody is here to give it. {_HELP}"
        )
    if via == "make_change":
        return RUN
    why = (
        "A rule asks for approval first."
        if tool.reads
        else "This changes something."
        if tool.kind == "change"
        else "This may change something."
    )
    return _refuse("needs_make_change", f"{why} Call make_change with the same values.")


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


__all__ = [
    "RUN",
    "Code",
    "Decision",
    "Reason",
    "Rule",
    "Via",
    "decide_call",
    "decide_read",
    "decide_via",
]
