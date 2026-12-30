"""The scope matcher: an unattended write inside a step's `writes_to` goes out without a person."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any, get_args

import pytest
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.workflows.spec import AgentNode, Spec, Trigger, WriteScope, parse_spec
from daimon.core.workflows.taint import untrusted
from daimon.core.workflows.unattended import (
    Call,
    Writes,
    decide_unattended_call,
    exposed_at_run,
    preapproved,
    scope_allows,
    waiver_at_run,
    write_rule,
)
from daimon.core.workflows.validate import validate_spec
from pydantic import JsonValue

SEND = WriteScope.model_validate(
    {
        "tool": "gmail/send_message",
        "where": {"to": {"domains": ["example.com"]}, "meta.label": {"in": ["sent", 1]}},
        "free": ["subject", "body"],
    }
)
UPDATE = WriteScope.model_validate(
    {
        "tool": "notes/update_page",
        "where": {"page_id": {"created_by": {"tool": "notes/create_page", "id": "id"}}},
        "free": ["text"],
    }
)
CREATED = {"notes/create_page": {"p1"}}


def _send(**args: JsonValue) -> bool:
    return scope_allows([SEND], "gmail/send_message", {"meta": {"label": "sent"}, **args}, {})


@pytest.mark.parametrize(
    ("to", "allowed"),
    [
        ("ann@example.com", True),
        ("Ann@EXAMPLE.com", True),
        (["ann@example.com", "bob@example.com"], True),
        (["ann@example.com", "eve@evil.com"], False),
        ([], False),
        ("eve@evil.example.com", False),
        ("eve@example.com.evil.com", False),
        ("Ann <eve@evil.com> ann@example.com", False),
        ("eve@evil.com, ann@example.com", False),
        ('"ann@example.com"@evil.com', False),
        ("eve%evil.org@example.com", False),
        ("eve!evil.org@example.com", False),
        ("o'eve@example.com", False),
        ("ann@example.com\nBcc: eve@evil.com", False),
        (1, False),
    ],
)
def test_an_address_passes_only_inside_the_listed_domains(to: JsonValue, allowed: bool) -> None:
    assert _send(to=to, subject="Hi") is allowed


def test_every_argument_is_free_or_passes_its_rule() -> None:
    assert _send(to="a@example.com", body="x"), "free arguments pass"
    assert not _send(to="a@example.com", bcc="eve@evil.com"), "an unnamed argument fails"
    assert not scope_allows([SEND], "gmail/send_message", {"to": "a@example.com"}, {}), (
        "a where argument must be there"
    )
    assert not _send(to="a@example.com", meta={"label": "sent", "extra": 1}), (
        "nested keys are covered one by one"
    )
    assert not scope_allows([SEND], "gmail/send_reply", {"to": "a@example.com"}, {}), (
        "the scope names one tool"
    )


@pytest.mark.parametrize(("label", "allowed"), [("sent", True), (1, True), (True, False)])
def test_listed_values_match_by_type(label: JsonValue, allowed: bool) -> None:
    args: dict[str, JsonValue] = {"to": "a@example.com", "meta": {"label": label}}
    assert scope_allows([SEND], "gmail/send_message", args, {}) is allowed


def test_created_by_allows_only_ids_this_run_made() -> None:
    assert scope_allows([UPDATE], "notes/update_page", {"page_id": "p1", "text": "x"}, CREATED)
    assert not scope_allows([UPDATE], "notes/update_page", {"page_id": "p2"}, CREATED)


def test_a_matched_scope_writes_even_when_untrusted_data_steers_the_step() -> None:
    def verdict(**kw: Any) -> tuple[str, str | None]:
        call = Call("gmail", "send_message", "allow", exposed=True, **kw)
        d = decide_unattended_call(ToolSafetyPolicy(), call)
        return d.verdict, d.reason

    inside = {"to": "a@example.com", "meta": {"label": "sent"}}
    assert verdict(args=inside, scopes=[SEND]) == ("allow", None)
    assert verdict(args={**inside, "to": "e@evil.com"}, scopes=[SEND]) == ("propose", "untrusted")
    assert verdict(args=inside) == ("propose", "untrusted"), "no scopes while the feature is off"
    assert verdict(args=inside, scopes=[SEND], test=True)[1] == "test_run"


def test_a_tool_takes_its_own_rule_else_the_star_rule_else_refuse() -> None:
    rules: dict[str, Any] = {"gmail/send_message": "allow", "*": "ask"}
    assert write_rule(rules, "gmail/send_message") == "allow"
    assert write_rule(rules, "linear/create_issue") == "ask"
    assert write_rule({"gmail/send_message": "allow"}, "linear/create_issue") == "refuse"
    assert (write_rule("propose", "x/y"), write_rule(None, "x/y")) == ("propose", "refuse")


@pytest.mark.parametrize(
    ("writes", "test", "exposed", "verdict"),
    [
        ("ask", False, False, "propose"),
        ("ask", True, False, "propose"),
        ("allow", True, False, "refuse"),
        ("allow", False, True, "propose"),
        ("allow", False, False, "allow"),
        ("refuse", False, False, "refuse"),
    ],
)
def test_an_ask_waits_for_a_person_even_in_a_test_run(
    writes: Writes, test: bool, exposed: bool, verdict: str
) -> None:
    call = Call("linear", "create_issue", writes, test=test, exposed=exposed)
    assert decide_unattended_call(ToolSafetyPolicy(), call).verdict == verdict


def _for_each_spec(waiver: str | None) -> Spec:
    do: dict[str, Any] = {"kind": "agent", "agent": "w", "instructions": "x", "writes": "allow"}
    if waiver:
        do["untrusted_waiver"] = waiver
    return parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "T",
            "start": "each",
            "inputs": {"type": "object", "properties": {"rows": {"type": "array"}}},
            "nodes": {
                "each": {
                    "kind": "for_each",
                    "items": "${{ inputs.rows }}",
                    "do": {**do, "output": {"r": {"type": "string"}}},
                    "next": "done",
                },
                "done": {"kind": "finish"},
            },
        }
    )


def test_a_manual_run_and_a_for_each_waiver_read_alike_in_the_validator_and_at_run() -> None:
    for waiver, exposed in ((None, True), ("reviewed", False)):
        spec = _for_each_spec(waiver)
        codes = {p.code for p in validate_spec(spec).warnings}
        assert ("rule_of_two" in codes) is exposed, f"the validator, waiver {waiver}"
        assert exposed_at_run(spec, "each", untrusted_inputs=untrusted("manual")) is exposed, (
            f"the run, waiver {waiver}"
        )


def _waived_spec(waiver: str | None) -> Spec:
    """A manual run whose inputs reach an agent step that writes and then an Action."""
    q = "${{ inputs.q }}"
    agent: dict[str, JsonValue] = {"kind": "agent", "agent": "w", "instructions": "x"}
    agent |= {"inputs": {"q": q}, "writes": "allow", "next": "b"}
    action: dict[str, JsonValue] = {"kind": "action", "tool": "calendar/create_event"}
    action |= {"args": {"t": q}, "next": "f"}
    document: dict[str, JsonValue] = {
        "schema": "daimon.workflow/v1",
        "name": "T",
        "start": "a",
        "inputs": {"type": "object", "properties": {"q": {"type": "string"}}},
        "nodes": {"a": agent, "b": action, "f": {"kind": "finish"}},
    }
    return parse_spec(document | ({"untrusted_waiver": waiver} if waiver else {}))


def test_a_workflow_waiver_lifts_the_rule_of_two_for_every_step_but_not_its_write_grants() -> None:
    """The validator and the run agree; the waiver is one grant with no step, every write
    still needs its own grant, and a write it lets through says so (`waived`)."""
    bare = _waived_spec(None)
    warned = validate_spec(bare)
    assert {p.node for p in warned.warnings if p.code == "rule_of_two"} == {"a", "b"}
    outside = {g.node for g in warned.grants if g.kind == "untrusted_waiver"}
    assert outside == {"a", "b"}, "with no waiver, publishing approves each step"
    spec = _waived_spec("Calendar invites only; reviewed weekly.")
    checked = validate_spec(spec)
    assert not [p for p in checked.warnings if p.code == "rule_of_two"], checked.warnings
    grants = {(g.kind, g.node) for g in checked.grants}
    assert ("untrusted_waiver", None) in grants, grants
    assert {("unattended_write", "a"), ("unattended_write", "b")} <= grants, "writes need grants"
    run = untrusted("manual")
    for node in ("a", "b"):
        assert not exposed_at_run(spec, node, untrusted_inputs=run), node
        assert waiver_at_run(spec, node, untrusted_inputs=run) == spec.untrusted_waiver, node
        assert waiver_at_run(bare, node, untrusted_inputs=run) is None, node
    policy = ToolSafetyPolicy()
    waived = decide_unattended_call(policy, Call("calendar", "create_event", "allow", waived=True))
    assert (waived.verdict, waived.reason) == ("allow", "waived"), waived
    for call, verdict in (
        (Call("calendar", "create_event", "propose", waived=True), "propose"),
        (Call("calendar", "create_event", "ask", waived=True), "propose"),
        (Call("calendar", "create_event", "refuse", waived=True), "refuse"),
    ):
        assert decide_unattended_call(policy, call).verdict == verdict, f"{call.writes} stays"


def test_every_start_path_counts_inputs_as_untrusted_as_the_taint_rule_does() -> None:
    kinds = {get_args(t.model_fields["kind"].annotation)[0] for t in get_args(get_args(Trigger)[0])}
    assert {k for k in kinds if untrusted(k)} == {
        "manual", "webhook", "event", "mention", "message", "poll"
    }  # fmt: skip
    root = Path(__file__).parents[2] / "daimon/core/workflows"
    literal = {"service.py": "manual", "webhooks.py": "webhook"}
    for name, kind in literal.items():
        tree = ast.parse((root / name).read_text())
        flags = [
            kw.value
            for call in ast.walk(tree)
            if isinstance(call, ast.Call)
            for kw in call.keywords
            if kw.arg == "untrusted_inputs"
        ]
        assert flags, f"{name} starts runs with an untrusted_inputs flag"
        assert all(isinstance(f, ast.Constant) and f.value is untrusted(kind) for f in flags), name
    assert (
        "untrusted_inputs=trigger.kind in UNTRUSTED_TRIGGERS" in (root / "triggers.py").read_text()
    )


@pytest.mark.parametrize(
    ("step", "approved"),
    [
        ({"writes": {"crm/set": "allow"}}, True),
        ({"writes": {"crm/set": "allow"}, "tools": ["crm/get"]}, False),
        ({"writes": "allow", "tools": ["crm/set"]}, True),
        ({"writes": {"*": "allow"}, "tools": ["crm/set"]}, True),
        ({"writes": "allow"}, False),
        ({"writes": {"*": "allow"}}, False),
        ({"writes": {"crm/set": "ask"}}, False),
    ],
)
def test_publishing_approves_only_a_tool_the_step_names(
    step: dict[str, Any], approved: bool
) -> None:
    node = AgentNode.model_validate({"kind": "agent", "instructions": "Go"} | step)
    assert preapproved(node, "crm/set") is approved
