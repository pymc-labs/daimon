"""The one gate: whether a call to a connection runs.

Every path (a tool call, a skill or knowledge read, by a person or an agent) decides here
before anything leaves Daimon, so a guessed name, a paused connection or a tool nobody
approved is refused the same way on each. `decide_level` alone says what a tool's level lets
it do; `decide_call` puts the connection before it. Pure.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

from daimon.core.connections.model import Level, Offered, Reach

Code = Literal[
    "not_shared",
    "not_here",
    "paused",
    "tool_waiting",
    "tool_off",
    "no_such_tool",
    "skill_waiting",
    "not_set_up",
    "needs_make_change",
    "needs_own_name",
    "nobody_here",
    "rule_denied",
    "sign_in_needed",
]
"""Why a call is refused. `not_here` comes from `agent_use` too; `not_set_up` and `sign_in_needed`
from dialing the server (no key yet, no sign-in yet), not from this gate; they share the
vocabulary the call record uses."""

Reason = Literal["ran"] | Code

Via = Literal["use_tool", "make_change", "direct", "run", "read"]
"""How a tool was called: with `use_tool`; with `make_change`, which an agent's person approves
first; by its own name, which only a coding tool can; or by Daimon itself, in a
workflow's run (`run`), or where it only reads (`read`: a poll, a watch, a briefing)."""
Rule = Literal["alone", "allow", "ask", "deny"]
"""What tool safety says of one call an agent makes. `alone` allows it and lets a change that
asks first run where nobody is there to ask (`agent_safety.runs_alone`)."""


@dataclass(frozen=True, slots=True)
class Decision:
    """`code` is `ran` when the call runs; `text` is what the person reads when it does not."""

    verdict: Literal["run", "refuse"]
    code: Reason
    text: str


RUN: Final = Decision("run", "ran", "")

_HELP: Final = "Ask an admin."
NOT_IN_WRITES_TO: Final = (
    "This step's `writes_to` doesn't allow this change, so nothing was changed."
)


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


def decide_level(
    level: Level | None,
    rule: Rule,
    *,
    read: bool,
    via: Via,
    app: bool,
    attended: bool = True,
) -> Decision:
    """Whether a tool with this `level` (None: no admin has said yet) may run `via` the way it
    was called, by a coding tool (`app`) or by an agent or Daimon. `read` says it changes
    nothing. `rule` is tool safety with the agent's and the channel's rules: it only tightens the
    level, but for `alone` where nobody is there. `attended` is False where nobody is there to
    approve; for a `run`, it says a person approved this very call.

    A coding tool runs changes only by their own name or with `make_change`, as its `use_tool`
    is marked as a read. An agent runs with `use_tool` whatever has full access, and with
    `make_change`, which shows the person a card, what asks first."""
    if level is None:
        return _refuse(
            "tool_waiting", f"This tool is waiting for an admin to say what it may do. {_HELP}"
        )
    if level == "none":
        return _refuse(
            "tool_off", "An admin gave this tool no access. Ask an admin if you need it."
        )
    if rule == "deny":
        return _refuse("rule_denied", f"A rule stops this tool here. {_HELP}")
    asks = level == "ask" or rule == "ask"
    if app:
        if via != "use_tool" or read:
            return RUN
        if asks:
            return _refuse(
                "needs_make_change",
                "This changes something. Call make_change with the same values.",
            )
        return _refuse(
            "needs_own_name",
            "This changes something. Call it by its own name, or with make_change.",
        )
    if via == "read" and not read:
        return _refuse("nobody_here", f"This may change something. {_HELP}")
    if not asks or (rule == "alone" and not attended):
        return RUN
    if attended and via in ("make_change", "run"):
        return RUN
    if attended and via == "use_tool":
        return _refuse(
            "needs_make_change",
            "This asks the person first. Call make_change with the same values.",
        )
    if level == "ask":
        return _refuse(
            "nobody_here",
            "This tool asks a person first and nobody is here to say yes. "
            "An admin can give this tool full access.",
        )
    return _refuse(
        "nobody_here",
        f"A rule asks a person before this tool runs and nobody is here to say yes. {_HELP}",
    )


def decide_call(
    reach: Reach | None,
    tool: Offered | None,
    via: Via,
    *,
    app: bool,
    rule: Rule = "allow",
    attended: bool = True,
    step: bool = False,
) -> Decision:
    """Whether `tool` (as `review` found it for this person) runs through `reach`: the
    connection first, then `decide_level`. `None` for `reach` is a connection the person does not
    reach; for `tool`, one the server does not list. `step` is a workflow's live agent step, whose
    change to company data is refused in words of its own: full access would not let it."""
    refused = _reach_refusal(reach)
    if refused is not None:
        return refused
    assert reach is not None, "a missing reach was refused above"
    if tool is None:
        return _refuse("no_such_tool", f"{reach.connection.name} has no tool with that name.")
    if reach.reads_only and not tool.reads:
        return _refuse(
            "not_here",
            "Guests read this room, so nothing can be changed from here. Ask me in a private chat.",
        )
    decided = decide_level(tool.level, rule, read=tool.reads, via=via, app=app, attended=attended)
    company_change = reach.connection.kept_to_spaces and not tool.reads
    if step and company_change and rule == "allow" and decided.code == "nobody_here":
        return _refuse("nobody_here", NOT_IN_WRITES_TO)
    return decided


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
    "NOT_IN_WRITES_TO",
    "RUN",
    "Code",
    "Decision",
    "Reason",
    "Rule",
    "Via",
    "decide_call",
    "decide_level",
    "decide_read",
]
