"""The safety check answers every call of Daimon's own tools as main's check did.

The oracle (`oracle_tool_safety`) is main's check at the stack's base, with today's lists
frozen. `CHECKED` is what each grid compares with it, on outcome, reason and effect. Before the
decision is computed from the description, `CHECKED` is the live `decide_tool_call`, with the
same logic: zero differences proves the oracle and the grids are right. After it, `CHECKED`
stays the live check, now calling the decision, and the two grids are the equality proof.
When the stack rebases onto main's deny fix, the oracle is taken again from the new base.

This file runs over 5 s, on purpose. Each grid calls both checks about 240,000 times, over
every tool the table holds, and each takes more than 5 s (most of it in the live check). They
stay whole: the count of zero is the proof, and a sample proves nothing about the calls it
leaves out.
"""

import itertools
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from functools import cache
from typing import Literal

from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.described.table import TABLE
from daimon.core.tool_safety import (
    ANY_KEY,
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    decide_tool_call,
)
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.testing.builders import plain_turn_deps
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import async_sessionmaker

from . import oracle_tool_safety as oracle
from .frozen_calls import OLD_NAMES
from .frozen_lists import COMPUTE_APPROVAL_TOOLS, CONFIRMED_DAIMON_TOOLS, WATCH_APPROVAL_TOOLS
from .frozen_old_names import REPLACED_BY

TRUSTED = frozenset({DAIMON_SERVER_NAME})
LEAD_INTAKE_CARD = frozenset({"lead_intake_resolve"})
"""What a workspace that set up lead intake adds to its chat turns' set."""

Answer = tuple[str, str, str]
Deny = Literal["none", "own", "older"]
"""What the operator's deny names: nothing, the called tool, or an older tool it replaces."""
DENIED: Answer = ("deny", "denied_by_operator", "write")


@dataclass(frozen=True, slots=True)
class Case:
    """One call of one own tool, with everything the safety check is given."""

    policy: ToolSafetyPolicy
    call: ToolCall
    attended: bool
    confirmed_tools: frozenset[str]
    agent_rule: ResolvedAgentToolRule | None = None
    owner_tools: frozenset[str] = frozenset()
    denied: Deny = "none"


Decider = Callable[[Case], ToolVerdict]


def mains_check(case: Case) -> ToolVerdict:
    """The oracle: main's check at the stack's base."""
    return oracle.decide_tool_call(
        case.policy,
        case.call,
        attended=case.attended,
        trusted_servers=TRUSTED,
        confirmed_tools=case.confirmed_tools,
        agent_rule=case.agent_rule,
        owner_tools=case.owner_tools,
    )


def the_check(case: Case) -> ToolVerdict:
    """The product's safety check, as every call site reaches it."""
    return decide_tool_call(
        case.policy,
        case.call,
        attended=case.attended,
        trusted_servers=TRUSTED,
        confirmed_tools=case.confirmed_tools,
        agent_rule=case.agent_rule,
        owner_tools=case.owner_tools,
    )


CHECKED: Decider = the_check
"""What both grids compare with the oracle."""


def answer(verdict: ToolVerdict) -> Answer:
    return verdict.outcome, verdict.reason, verdict.effect


@dataclass(frozen=True, slots=True)
class Compared:
    calls: int
    tools: int
    differences: list[tuple[Case, Answer, Answer]]
    by_answer: Counter[Answer]
    by_deny: Counter[tuple[Deny, Answer]]


def compare(cases: Iterator[Case], checked: Decider) -> Compared:
    """Every case through the oracle and through `checked`."""
    differences: list[tuple[Case, Answer, Answer]] = []
    by_answer: Counter[Answer] = Counter()
    by_deny: Counter[tuple[Deny, Answer]] = Counter()
    tools: set[str] = set()
    calls = 0
    for case in cases:
        calls += 1
        tools.add(case.call.tool_name)
        expected, got = answer(mains_check(case)), answer(checked(case))
        by_answer[expected] += 1
        by_deny[case.denied, expected] += 1
        if got != expected:
            differences.append((case, expected, got))
    return Compared(calls, len(tools), differences, by_answer, by_deny)


def described_case(case: Case) -> str:
    """One case on one line: the tool and every input that varies."""
    name, policy = case.call.tool_name, case.policy
    return (
        f"{name} attended={case.attended} tool_safety={policy.enabled} "
        f"agent_rules={policy.agent_rules} denied={policy.denied} "
        f"unattended_writes={bool(policy.unattended_writes)} "
        f"held={name in case.confirmed_tools} arguments={case.call.input} "
        f"permission={case.call.permission} "
        f"rule={None if case.agent_rule is None else case.agent_rule.rule} "
        f"owner_tools={name in case.owner_tools}"
    )


def report(name: str, compared: Compared, contexts: int) -> str:
    lines = [
        f"{name}: {compared.calls} calls, {compared.tools} tools, {contexts} contexts, "
        f"{len(compared.differences)} differences",
        *(f"  {count:>7} {answer}" for answer, count in sorted(compared.by_answer.items())),
        *(
            f"  differs: {described_case(case)} oracle={expected} checked={got}"
            for case, expected, got in compared.differences[:20]
        ),
    ]
    return "\n".join(lines)


Permission = Literal["allow", "ask", "deny"] | None


@cache
def _call(
    name: str, *, confirming: bool, permission: Permission = None, sample: int | None = None
) -> ToolCall:
    """A call of `name`, with its confirming argument given or not; with `sample`, also the
    arguments of that sample of `OLD_NAMES[name]`."""
    field = CONFIRMED_DAIMON_TOOLS.get(name)
    arguments: dict[str, object] = {field: "x"} if confirming and field is not None else {}
    if sample is not None:
        arguments.update(OLD_NAMES[name][sample][0] or {})
    return ToolCall(
        tool_use_id="t",
        server_name=DAIMON_SERVER_NAME,
        tool_name=name,
        input=arguments,
        permission=permission,
    )


@cache
def _policy(
    denied: str | None, *, tool_safety: bool, agent_rules: bool, unattended_writes: bool
) -> ToolSafetyPolicy:
    """The policy for a call, the operator's deny naming the tool `denied`, or none."""
    return ToolSafetyPolicy(
        enabled=tool_safety,
        agent_rules=agent_rules,
        denied=(f"{DAIMON_SERVER_NAME}/{denied}",) if denied is not None else (),
        unattended_writes=(ANY_KEY,) if unattended_writes else (),
    )


def _confirming_choices(name: str) -> tuple[bool, ...]:
    """A tool with no confirming argument skips the contexts that give one."""
    return (False, True) if name in CONFIRMED_DAIMON_TOOLS else (False,)


@cache
def turn_set(tool_safety: bool, backend: bool, microsoft: bool) -> frozenset[str]:
    """A chat turn's set before the workspace's own cards, through the real builder."""
    deps = plain_turn_deps(
        build_stub_anthropic(),
        async_sessionmaker(),
        tool_safety=ToolSafetyPolicy(enabled=tool_safety),
        channel_backends=backend,
        microsoft_send=microsoft,
    )
    return confirmed_tools_for_turn(deps)


# ---- the decision grid ---------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Context:
    """One context of the spike's grid. `runner` is the headless runner's set
    (`protected_tools`); otherwise a chat turn's (`confirmed_tools_for_tenant`)."""

    attended: bool
    runner: bool
    tool_safety: bool
    backend: bool
    microsoft: bool
    lead_intake: bool
    watch_skip: bool
    compute_skip: bool
    denied: Deny
    unattended_writes: bool
    confirming: bool

    def confirmed_tools(self) -> frozenset[str]:
        if self.runner:
            return protected_tools(ToolSafetyPolicy(enabled=self.tool_safety))
        found = turn_set(self.tool_safety, self.backend, self.microsoft)
        if self.watch_skip:
            found -= WATCH_APPROVAL_TOOLS
        if self.compute_skip:
            found -= COMPUTE_APPROVAL_TOOLS
        return found | LEAD_INTAKE_CARD if self.lead_intake else found

    def policy(self, denied: str | None) -> ToolSafetyPolicy:
        return _policy(
            denied,
            tool_safety=self.tool_safety,
            agent_rules=False,
            unattended_writes=self.unattended_writes,
        )


DENIES: tuple[Deny, ...] = ("none", "own", "older")
CONTEXTS: tuple[Context, ...] = tuple(
    Context(a, b, c, d, e, f, g, h, denied, i, j)
    for a, b, c, d, e, f, g, h, i, j in itertools.product((True, False), repeat=10)
    for denied in DENIES
    if not (a and b)
)
"""Every context but an attended run of the headless runner, which never happens. The
operator's deny (`DAIMON_TOOL_SAFETY__DENIED`) names nothing, the called tool, or an older
tool the called one replaces."""


def decision_cases(contexts: tuple[Context, ...]) -> Iterator[Case]:
    """Each context's calls: of every own tool, or, where the deny names an older tool, of
    each tool that replaces one, with each sample of its arguments, once per older tool."""
    for context in contexts:
        confirmed = context.confirmed_tools()
        for name, sample, denied in _calls_in(context.denied):
            if context.confirming not in _confirming_choices(name):
                continue
            yield Case(
                policy=context.policy(denied),
                call=_call(name, confirming=context.confirming, sample=sample),
                attended=context.attended,
                confirmed_tools=confirmed,
                denied=context.denied,
            )


@cache
def _calls_in(deny: Deny) -> tuple[tuple[str, int | None, str | None], ...]:
    """(tool, sample, the tool the deny names) for each call in a context denying `deny`."""
    if deny != "older":
        return tuple((name, None, name if deny == "own" else None) for name in sorted(TABLE))
    return tuple(
        (name, sample, old)
        for name in sorted(OLD_NAMES)
        for sample in range(len(OLD_NAMES[name]))
        for old in sorted(REPLACED_BY[name])
    )


def test_the_decision_equals_mains_check_on_every_call() -> None:
    """Every own tool in every context of the spike's grid answers as main's check did.

    The oracle is main's check at the stack's base. Every call the operator denies by its
    own name is refused by that deny. A deny of an older tool refuses a call of its
    replacement only where the arguments may stand for it, as the oracle's frozen mapping
    says. Over 5 s on purpose: the grid stays whole, as the count of zero is the proof.
    """
    assert len(CONTEXTS) == 3 * 768
    compared = compare(decision_cases(CONTEXTS), CHECKED)
    print(report("decision grid", compared, len(CONTEXTS)))
    assert compared.tools == len(TABLE)
    assert not compared.differences, report("decision grid", compared, len(CONTEXTS))
    own = {answer for (deny, answer) in compared.by_deny if deny == "own"}
    assert own == {DENIED}, "the operator's deny of the tool itself"
    older = {answer for (deny, answer) in compared.by_deny if deny == "older"}
    assert DENIED in older and len(older) > 1, "an older tool's deny refuses some calls only"


# ---- the wrapper grid ----------------------------------------------------------------------

RULES: tuple[ResolvedAgentToolRule | None, ...] = (
    None,
    *(ResolvedAgentToolRule(rule=rule) for rule in ("allow", "ask", "deny")),
)
PERMISSIONS: tuple[Permission, ...] = (None, "ask", "deny")
WRAPPER_CONTEXTS = 2 * 2 * 2 * len(RULES) * 2 * 2 * 2 * 2 * len(PERMISSIONS)
"""Attended, tool safety, agent rules, the rule, owner tools, held, confirming, deny, and the
provider's permission."""


def wrapper_cases() -> Iterator[Case]:
    """Agent rules, owner tools and the provider's permission around the decision.

    The set is a chat turn's with every setting on, with the tool added (held) or taken out.
    """
    for name in sorted(TABLE):
        for (
            attended,
            tool_safety,
            agent_rules,
            rule,
            owner,
            held,
            confirming,
            denied,
        ) in itertools.product(
            (True, False),
            (True, False),
            (True, False),
            RULES,
            (True, False),
            (True, False),
            _confirming_choices(name),
            (True, False),
        ):
            base = turn_set(tool_safety, True, True)
            policy = _policy(
                name if denied else None,
                tool_safety=tool_safety,
                agent_rules=agent_rules,
                unattended_writes=False,
            )
            for permission in PERMISSIONS:
                yield Case(
                    policy=policy,
                    call=_call(name, confirming=confirming, permission=permission),
                    attended=attended,
                    confirmed_tools=base | {name} if held else base - {name},
                    agent_rule=rule,
                    owner_tools=frozenset({name}) if owner else frozenset(),
                    denied="own" if denied else "none",
                )


def test_rules_and_owner_tools_wrap_the_decision_as_before() -> None:
    """Every own tool, attended or not, tool safety and agent rules on and off, each agent
    rule, in `owner_tools` or not, held or not, the confirming argument given or not, an
    operator deny or not, and each provider permission: as main's check answered. It covers
    the owner exception with tool safety off, which the decision grid cannot.

    Over 5 s on purpose: the grid stays whole, as the count of zero is the proof.
    """
    compared = compare(wrapper_cases(), CHECKED)
    print(report("wrapper grid", compared, WRAPPER_CONTEXTS))
    assert compared.tools == len(TABLE)
    assert not compared.differences, report("wrapper grid", compared, WRAPPER_CONTEXTS)
    reasons = {reason for _, reason, _ in compared.by_answer}
    assert {"agent_chat_owner", "agent_rule_deny", "agent_rule_ask", "agent_rule_allow"} <= reasons
