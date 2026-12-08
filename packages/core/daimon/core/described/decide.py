"""Allow, ask or refuse one call of Daimon's own tool, from its description.

The tool safety check (`daimon.core.tool_safety`) is the one caller: it builds `CallFacts`
from what it already has and wraps the answer in its own rules (the operator's deny, agent
rules, owner tools). Nothing else calls `decide`; a runner has no backstop.

With `views`, this is one of the two readers of today's facts (`Described.today`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Final, Literal

from daimon.core.changes.decide import ask_classes
from daimon.core.described.shape import Described, Part, Rule
from daimon.core.described.verdicts import ToolEffect, VerdictReason
from daimon.core.described.views import always_confirmed_tools
from daimon.core.extend import OpDecl, OpDestination, OpEffect

Outcome = Literal["act", "ask", "refuse"]
"""What happens to the call: it runs, a person is asked first, or it does not run."""


@dataclass(frozen=True, slots=True)
class CallFacts:
    """One call, as the tool safety check sees it."""

    arguments: Mapping[str, object]
    """The call's arguments, as the agent sent them."""
    attended: bool
    """A person started this turn and can answer a card."""
    tool_safety: bool
    """Tool safety is on for the deployment (`ToolSafetyPolicy.enabled`)."""
    held: bool
    """The caller's set of confirmed tools holds the tool."""
    skipped: bool
    """An approval setting skips the tool's card (`tool_safety.approval_skipped_tools`)."""
    rule: Rule = "today"
    """The rule that decides the call (`Described.rule_for`)."""


@dataclass(frozen=True, slots=True)
class ToolDecision:
    """What `decide` answers, and the two facts of the call the check's own rules read."""

    outcome: Outcome
    whys: frozenset[str] = frozenset()
    """The classes of the owner's rule that made the call ask; empty otherwise."""
    reason: str = ""
    """Words for a person; empty, as the decision writes none."""
    basis: Rule = "today"
    """The rule that decided."""
    verdict: VerdictReason = "not_attached"
    effect: ToolEffect = "read"
    part: str | None = None
    """The part the call is; None for a tool with no parts."""
    confirmed_write: bool = False
    """The confirming argument is given, and the tool's card is always held or held by the
    caller. Worked out on either rule, whatever the outcome."""
    publish: bool = False
    """The tool puts content behind a link whoever holds it opens."""


_DESTINATIONS: Final[tuple[OpDestination, ...]] = ("anyone", "recipients", "target", "none")
_EFFECTS: Final[tuple[OpEffect, ...]] = ("publish", "send", "configure", "write", "read")


def _strictness(op: OpDecl) -> tuple[bool, int, int]:
    return (
        not ask_classes(op),
        _DESTINATIONS.index(op.destination),
        _EFFECTS.index(op.effect),
    )


def strictest(parts: Sequence[Part]) -> Part:
    """The part a call decides as when its arguments cannot tell, and whose op a tool with
    parts repeats as its own: first a part the owner's rule would ask on, then the widest
    destination (anyone, recipients, target), then the effect (publish, send, configure,
    write, read). Of equals, the first."""
    return min(parts, key=lambda part: _strictness(part.op))


def _effect(op: OpDecl) -> ToolEffect:
    return "read" if op.effect == "read" else "write"


def _todays(
    call: CallFacts, *, confirmed_write: bool, publish: bool
) -> tuple[Outcome, VerdictReason, ToolEffect]:
    """The decision on today's rule, in the steps of the safety check it replaces."""
    if publish:
        if call.attended:
            return "ask", "publish_needs_confirmation", "write"
        return "refuse", "unattended_publish", "write"
    if not call.tool_safety and confirmed_write and call.held:
        if call.attended:
            return "ask", "write_needs_confirmation", "write"
        return "refuse", "unattended_write", "write"
    if not call.tool_safety:
        return "act", "disabled", "read"
    if not confirmed_write:
        return "act", "not_attached", "read"
    if call.attended and call.skipped:
        return "act", "approval_skipped", "write"
    if call.attended:
        return "ask", "write_needs_confirmation", "write"
    return "refuse", "unattended_write", "write"


def _owners(op: OpDecl, call: CallFacts) -> ToolDecision | None:
    """The decision on the owner's rule; None for a call nobody watches that the rule would
    ask on, which today's steps decide."""
    whys = ask_classes(op)
    if not whys:
        return ToolDecision("act", basis="owner", verdict="not_attached", effect=_effect(op))
    if not call.attended:
        return None
    return ToolDecision(
        "ask", whys=whys, basis="owner", verdict="owner_rule_ask", effect=_effect(op)
    )


def decide(described: Described, call: CallFacts) -> ToolDecision:
    """Allow, ask or refuse `call` of the tool `described`."""
    today = described.today
    confirming = today.confirming
    confirmed_write = (
        confirming is not None
        and call.arguments.get(confirming) is not None
        and (described.tool.name in always_confirmed_tools() or call.held)
    )
    part = described.picked(call.arguments)
    name = None if part is None else part.name
    if call.rule == "owner":
        owners = _owners(described.tool.op if part is None else part.op, call)
        if owners is not None:
            return replace(
                owners, part=name, confirmed_write=confirmed_write, publish=today.publish
            )
    outcome, verdict, effect = _todays(call, confirmed_write=confirmed_write, publish=today.publish)
    return ToolDecision(
        outcome,
        verdict=verdict,
        effect=effect,
        part=name,
        confirmed_write=confirmed_write,
        publish=today.publish,
    )
