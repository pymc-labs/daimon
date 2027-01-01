"""One table of the validator's static rules: each case changes one value in a clean spec and
names the problems it must raise, none when the change is fine."""

from __future__ import annotations

import copy
from typing import Any, Literal

import pytest
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.workflows.spec import node_hash, parse_spec
from daimon.core.workflows.taint import catalog_of
from daimon.core.workflows.validate import validate_document
from pydantic import JsonValue

BASE: dict[str, Any] = {
    "schema": "daimon.workflow/v1",
    "name": "T",
    "start": "a",
    "inputs": {
        "type": "object",
        "required": ["q"],
        "properties": {"q": {"type": "string"}, "opt": {"type": "string"}},
    },
    "nodes": {
        "a": {"kind": "transform", "set": {"x": "${{ inputs.q }}"}, "next": "done"},
        "done": {"kind": "finish"},
    },
}


def _with(changes: dict[str, JsonValue]) -> dict[str, Any]:
    """BASE with each dotted path set to its value; a `None` removes the key."""
    spec = copy.deepcopy(BASE)
    for path, value in changes.items():
        *parents, last = path.split(".")
        target = spec
        for key in parents:
            target = target[key]
        if value is None:
            target.pop(last, None)
        else:
            target[last] = value
    return spec


def _codes(spec: dict[str, Any]) -> set[str]:
    result = validate_document(spec, None)
    return {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]}


_LATE_NO: dict[str, JsonValue] = {"after": "5d", "route": "no"}


def _ask_each(**ask: JsonValue) -> dict[str, JsonValue]:
    """A For each asking each item's person, 50 at once."""
    do: dict[str, JsonValue] = {
        "kind": "approval",
        "approvers": ["${{ item.person }}"],
        "show": "Sign off on ${{ item.name }}?",
        **ask,
    }
    return {"kind": "for_each", "items": "${{ [] }}", "do": do, "concurrency": 50, "next": "done"}


def _set(expression: str) -> dict[str, JsonValue]:
    return {"nodes.a.set.x": expression}


def _later(
    expression: str, output: dict[str, JsonValue] | None = None, **extra: JsonValue
) -> dict[str, JsonValue]:
    """A branch that may skip code step `c`, then a step `j` reading `expression`."""
    code: dict[str, JsonValue] = {"kind": "code", "source": "pass", "next": "j", **extra}
    code["output"] = output or {"f": {"type": "string"}}
    return {
        "start": "br",
        "nodes": {
            "br": {
                "kind": "branch",
                "cases": [{"when": "${{ inputs.q == 'x' }}", "to": "c"}],
                "else": "j",
            },
            "c": code,
            "j": {"kind": "transform", "set": {"x": expression}, "next": "done"},
            "done": {"kind": "finish"},
        },
    }


_APPROVAL: dict[str, JsonValue] = {
    "kind": "approval",
    "approvers": ["owner"],
    "allow_self_approval": True,
    "routes": {"approve": "done", "reject": "done"},
}


def _ask(**changes: JsonValue) -> dict[str, JsonValue]:
    return _after({**_APPROVAL, **changes}, "${{ steps.s.output.route }}")


def _finish(deliver: dict[str, Any]) -> dict[str, JsonValue]:
    return {"nodes.done": {"kind": "finish", "deliver": {"to": "run_as", **deliver}}}


_SEEN: dict[str, JsonValue] = {
    "id": "m",
    "kind": "message",
    "match": "message.mentions.exists(p, p.away != null)",
    "inputs": {"q": "x"},
}


#: Compares every two people a message tags, so its cost grows with their square.
_PAIRS = "message.mentions.all(a, message.mentions.exists(b, a.id == b.id))"


def _react(**extra: JsonValue) -> dict[str, JsonValue]:
    deliver: dict[str, JsonValue] = {"to": "origin", "react": "🐢", **extra}
    return {"nodes.done": {"kind": "finish", "deliver": deliver}}


def _asked(post: dict[str, Any], **ask: JsonValue) -> dict[str, JsonValue]:
    """A For each asks each item's person by DM, then a Finish posts with `post`."""
    return {"nodes.a": _ask_each(**ask), **_finish(post)}


def _after(node: dict[str, JsonValue], expression: str) -> dict[str, JsonValue]:
    """`node` as step `s`, then a Finish reading `expression`."""
    return {
        "start": "s",
        "nodes": {
            "s": {**node, "next": "done"},
            "done": {"kind": "finish", "output": expression},
        },
    }


_AGENT: dict[str, JsonValue] = {
    "kind": "agent",
    "agent": "w",
    "instructions": "x",
    "writes": "allow",
    "output": {"r": {"type": "string"}},
}
_FEED: JsonValue = {
    "a": {**_AGENT, "inputs": {"t": "${{ inputs.q }}"}, "next": "done"},
    "done": {"kind": "finish"},
}
_FEED_EACH: JsonValue = {
    "a": {
        "kind": "for_each",
        "items": "${{ [inputs.q] }}",
        "do": {**_AGENT, "untrusted_waiver": "reviewed"},
        "next": "done",
    },
    "done": {"kind": "finish"},
}


_OLD = "(has(workflow.state.seen) ? workflow.state.seen : [])"
_GROW = f"${{{{ {_OLD} + [1] }}}}"

CASES: list[tuple[str, dict[str, JsonValue], set[str]]] = [
    ("a known input", _set("${{ inputs.q }}"), set()),
    ("M52 a misspelled root", _set("${{ inptus.q }}"), {"error:unknown_name"}),
    ("M52 a macro variable is fine", _set("${{ [1, 2].map(v, v + 1) }}"), set()),
    ("L10 a bare key is an expression", {"concurrency": {"key": "inputs.q"}}, set()),
    (
        "L10 a bare key is checked like one",
        {"concurrency": {"key": "inptus.q"}},
        {"error:unknown_name"},
    ),
    (
        "L10 a bare start condition is checked",
        {"triggers": [{"id": "h", "kind": "webhook", "start_when": "payload.ok && inptus.q"}]},
        {"error:unknown_name", "warning:unmapped_webhook"},
    ),
    (
        "M53 a function that does not exist",
        _set("${{ split(inputs.q, ' ') }}"),
        {"error:unknown_function"},
    ),
    ("M53 the wrong number of values", _set("${{ last(inputs.q) }}"), {"error:unknown_function"}),
    ("M54 unguarded", _later("${{ steps.c.output.f }}"), {"error:unguarded_ref"}),
    ("M54 field guard", _later("${{ has(steps.c.output.f) ? steps.c.output.f : '' }}"), set()),
    (
        "M54 weak guard",
        _later("${{ has(steps.c) ? steps.c.output.f : '' }}"),
        {"warning:weak_guard"},
    ),
    (
        "M54 weak guard with a status check",
        _later("${{ has(steps.c) && steps.c.status == 'succeeded' ? steps.c.output.f : '' }}"),
        set(),
    ),
    ("M55 optional input", _set("${{ inputs.opt }}"), {"error:optional_ref"}),
    ("M55 guarded optional input", _set("${{ has(inputs.opt) ? inputs.opt : '' }}"), set()),
    (
        "M55 optional input with a default",
        {
            "inputs.properties": {"q": {"type": "string"}, "opt": {"default": "a"}},
            **_set("${{ inputs.opt }}"),
        },
        set(),
    ),
    ("M55 state key", _set("${{ workflow.state.k }}"), {"error:unguarded_state"}),
    ("M55 guarded state key", _set("${{ has(workflow.state.k) ? workflow.state.k : 0 }}"), set()),
    ("M55 last run field", _set("${{ workflow.last_run.output }}"), {"error:unguarded_state"}),
    ("M55 last run itself", _set("${{ workflow.last_run }}"), set()),
    (
        "M56 branch without else",
        {"nodes.a": {"kind": "branch", "cases": [{"when": "${{ true }}", "to": "done"}]}},
        {"warning:no_else"},
    ),
    (
        "M56 branch with else",
        {
            "nodes.a": {
                "kind": "branch",
                "cases": [{"when": "${{ true }}", "to": "done"}],
                "else": "done",
            }
        },
        set(),
    ),
    (
        "M56 a string as a condition",
        {
            "nodes.a": {
                "kind": "branch",
                "cases": [{"when": "${{ inputs.q }}", "to": "done"}],
                "else": "done",
            }
        },
        {"error:when_not_boolean"},
    ),
    (
        "M57 an agent without output",
        _after({"kind": "code", "source": "pass"}, "${{ steps.s.output.f }}"),
        {"error:unknown_ref"},
    ),
    (
        "M57 an action's fields",
        _after({"kind": "action", "tool": "a/b"}, "${{ steps.s.output.result }}"),
        set(),
    ),
    (
        "M57 an action's missing field",
        _after({"kind": "action", "tool": "a/b"}, "${{ steps.s.output.sentt }}"),
        {"error:unknown_ref"},
    ),
    (
        "M58 an approval has no decision field",
        _after(_APPROVAL, "${{ steps.s.output.decision }}"),
        {"error:unknown_ref"},
    ),
    (
        "M58 an approval's route",
        _after(_APPROVAL, "${{ steps.s.output.route }}"),
        set(),
    ),
    ("M60 files as text", _finish({"files": "report.pdf"}), {"error:bad_files"}),
    (
        "M60 a file ref from a step that makes none",
        _finish({"files": "${{ steps.a.files }}"}),
        {"warning:no_files"},
    ),
    (
        "M60 files that name no step",
        _finish({"files": ["${{ steps.zz.files }}"]}),
        {"error:unknown_ref"},
    ),
    (
        "M61 an error path reads the failed step's output",
        {
            "nodes": {
                "a": {"kind": "code", "source": "pass", "on_error": "h", "next": "done"},
                "h": {"kind": "transform", "set": {"x": "${{ steps.a.output }}"}, "next": "done"},
                "done": {"kind": "finish"},
            }
        },
        {"warning:error_path_output"},
    ),
    (
        "M61 a timeout route reads form answers",
        {
            "nodes": {
                "a": {
                    **_APPROVAL,
                    "answer": "form",
                    "form": {"n": {"type": "string"}},
                    "routes": {"answer": "done", "expire": "t"},
                    "timeout": {"after": "1h", "route": "expire"},
                },
                "t": {"kind": "transform", "set": {"x": "${{ steps.a.output.n }}"}, "next": "done"},
                "done": {"kind": "finish"},
            }
        },
        {"warning:timeout_form_output"},
    ),
    (
        "M62 a bound call that reads the clock",
        {
            "nodes": {
                "a": {**_APPROVAL, "binds": "b", "routes": {"approve": "b", "reject": "done"}},
                "b": {
                    "kind": "action",
                    "tool": "a/b",
                    "args": {"t": "${{ now() }}"},
                    "next": "done",
                },
                "done": {"kind": "finish"},
            }
        },
        {"error:bind_unresolvable"},
    ),
    (
        "M63 a wait until that is no time",
        {"nodes.a": {"kind": "wait", "until": "tomorrow", "next": "done"}},
        {"error:bad_until"},
    ),
    (
        "M63 a wait until a time",
        {"nodes.a": {"kind": "wait", "until": "2030-01-01T09:00:00Z", "next": "done"}},
        set(),
    ),
    (
        "M64 an agent per item without output",
        {
            "nodes.a": {
                "kind": "for_each",
                "items": "${{ [1] }}",
                "do": {"kind": "agent", "agent": "w", "instructions": "x"},
                "budget_usd": 1,
                "next": "done",
            }
        },
        {"error:for_each_output", "error:for_each_budget"},
    ),
    (
        "M64 an approval per item, many at once",
        {"nodes.a": _ask_each()},
        set(),
    ),
    (
        "M64 a choice per item lists its options and may time out to one",
        {"nodes.a": _ask_each(answer="choice", options=["yes", "no"], timeout=_LATE_NO)},
        set(),
    ),
    (
        "M64 an item has no steps to route to, bind or reply to",
        {"nodes.a": _ask_each(routes={"approve": "done"}, binds="done", otherwise="done")},
        {"error:item_routes", "error:item_binds"},
    ),
    (
        "M64 an item's choice needs two options and a timeout one of them",
        {"nodes.a": _ask_each(answer="choice", options=["yes"], timeout=_LATE_NO)},
        {"error:approval_routes", "error:unknown_route"},
    ),
    (
        "M64 an item's options are not named like the answers the engine gives",
        {"nodes.a": _ask_each(answer="choice", options=["reject", "later"])},
        {"error:approval_options"},
    ),
    (
        "a workflow waiver's reason is at most 300",
        {"untrusted_waiver": "x" * 301},
        {"error:waiver_too_long"},
    ),
    (
        "a step waiver's reason is at most 300",
        {"nodes.a": {**_AGENT, "untrusted_waiver": "x" * 301, "next": "done"}},
        {"error:waiver_too_long"},
    ),
    (
        "M64 options belong to an item's choice",
        {"nodes.a": _ask_each(options=["yes", "no"])},
        {"error:approval_options"},
    ),
    (
        "M64 a step's choice routes instead of listing options",
        {
            "nodes.a": {
                "kind": "approval",
                "approvers": ["owner"],
                "allow_self_approval": True,
                "answer": "choice",
                "routes": {"yes": "done", "no": "done"},
                "options": ["yes", "no"],
            }
        },
        {"error:approval_options"},
    ),
    (
        "M64 an agent per item runs at most 10 at once",
        {
            "nodes.a": {
                "kind": "for_each",
                "items": "${{ [1] }}",
                "do": {"kind": "agent", "agent": "w", "instructions": "x", "output": {}},
                "concurrency": 11,
                "next": "done",
            }
        },
        {"error:schema"},
    ),
    (
        "M64 a workflow per item runs at most 10 at once: each queues a run",
        {
            "nodes.a": {
                "kind": "for_each",
                "items": "${{ [1] }}",
                "do": {"kind": "workflow", "workflow": "00000000-0000-0000-0000-000000000001"},
                "concurrency": 11,
                "next": "done",
            }
        },
        {"error:schema"},
    ),
    (
        "M65 retry on a step that never retries",
        {"nodes.a.retry": {"attempts": 3}},
        {"warning:retry_ignored"},
    ),
    (
        "M65 a relative outputs path",
        {"nodes.a": {"kind": "code", "source": "open('outputs/a.txt', 'w')", "next": "done"}},
        {"warning:relative_outputs"},
    ),
    (
        "M65 the real outputs path",
        {
            "nodes.a": {
                "kind": "code",
                "source": "open('/mnt/session/outputs/a.txt', 'w')",
                "next": "done",
            }
        },
        set(),
    ),
    ("M66 a person that is no id", _ask(approvers=["person:abc"]), {"error:bad_person"}),
    ("M66 a person by chat user id", _ask(approvers=["person:slack:U0123ABC"]), set()),
    (
        "M66 the starter when only machines start runs",
        {**_ask(approvers=["triggered_by"]), "triggers": [{"id": "w", "kind": "webhook"}]},
        {"error:approver_triggered_by", "warning:unmapped_webhook"},
    ),
    (
        "M66 only the owner, with a manual trigger",
        _ask(allow_self_approval=None),
        {"warning:owner_only_approval"},
    ),
    ("M66 more approvals than people", _ask(min_approvals=2), {"error:min_approvals"}),
    ("M66 admins are not messaged", _ask(approvers=["admins"]), {"warning:approver_inbox_only"}),
    (
        "M67 an approval that may wait out the deadline",
        _ask(timeout={"after": "8d", "route": "fail"}),
        {"error:timeout_over_deadline", "warning:waits_over_deadline"},
    ),
    (
        "X12 a business-day deadline is refused alone, not as a timeout over the default",
        {**_ask(timeout={"after": "8d", "route": "fail"}), "limits": {"deadline": "10bd"}},
        {"error:business_days_here"},
    ),
    (
        "X12 a business-day wait that outlasts the default deadline",
        _ask(timeout={"after": "8bd", "route": "fail"}),
        {"error:timeout_over_deadline", "warning:waits_over_deadline"},
    ),
    (
        "M67 waits that add up past the deadline",
        {
            "nodes": {
                "a": {"kind": "wait", "for": "5d", "next": "b"},
                "b": {"kind": "wait", "for": "5d", "next": "done"},
                "done": {"kind": "finish"},
            }
        },
        {"warning:waits_over_deadline"},
    ),
    (
        "M67 a loop through an approval stops at the third lap",
        {
            "nodes": {
                "a": {"kind": "transform", "set": {"x": "1"}, "next": "p"},
                "p": {**_APPROVAL, "routes": {"approve": "done", "reject": "a"}},
                "done": {"kind": "finish"},
            }
        },
        {"warning:loop_default_visits"},
    ),
    ("M67 more steps than the limit", {"limits": {"max_steps": 1}}, {"warning:many_steps"}),
    (
        "M67 a budget under the steps every run takes",
        {
            "limits": {"budget_usd": 0.01},
            "nodes.a": {"kind": "code", "source": "pass", "next": "done"},
        },
        {"warning:budget_below_cost"},
    ),
    (
        "M68 a schedule that gives an unknown input and omits a required one",
        {"triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"zz": 1}}]},
        {"error:trigger_inputs"},
    ),
    (
        "M68 a schedule that fits the inputs",
        {"triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"q": "x"}}]},
        set(),
    ),
    (
        "M68 a mapping with an unknown key",
        {"triggers": [{"id": "w", "kind": "webhook", "inputs": {"q": "1", "zz": "2"}}]},
        {"error:trigger_inputs"},
    ),
    (
        "M68 a mapping without a required input",
        {"triggers": [{"id": "w", "kind": "webhook", "inputs": {"opt": "1"}}]},
        {"error:trigger_inputs"},
    ),
    (
        "M68 a webhook without a mapping",
        {"triggers": [{"id": "w", "kind": "webhook"}]},
        {"warning:unmapped_webhook"},
    ),
    (
        "M68 a mention without a mapping",
        {"triggers": [{"id": "m", "kind": "mention", "channels": ["C1"]}]},
        {"error:unmapped_mention"},
    ),
    (
        "M69 a message into a short input",
        {
            "inputs.properties": {"q": {"type": "string", "maxLength": 100}},
            "triggers": [
                {
                    "id": "m",
                    "kind": "mention",
                    "channels": ["C1"],
                    "inputs": {"q": "${{ message.text }}"},
                }
            ],
        },
        {"warning:short_input"},
    ),
    (
        "M70 a cron that is no cron",
        {"triggers": [{"id": "s", "kind": "schedule", "cron": "nonsense", "with": {"q": "x"}}]},
        {"error:bad_cron"},
    ),
    (
        "M70 a zone that does not exist",
        {
            "triggers": [
                {
                    "id": "s",
                    "kind": "schedule",
                    "cron": "0 9 * * *",
                    "timezone": "Mars/Base",
                    "with": {"q": "x"},
                }
            ]
        },
        {"error:bad_timezone"},
    ),
    (
        "M72 a run that may spend the trigger's daily limit",
        {
            "nodes.a": {"kind": "code", "source": "pass", "next": "done"},
            "limits": {"budget_usd": 5},
            "triggers": [{"id": "w", "kind": "webhook", "spend_cap_usd": 3, "inputs": {"q": "1"}}],
        },
        {"warning:spend_cap"},
    ),
    (
        "a message trigger with neither channels nor a match",
        {"triggers": [{"id": "m", "kind": "message", "inputs": {"q": "x"}}]},
        {"error:message_shape"},
    ),
    (
        "a message trigger whose match reads a field that is not there",
        {"triggers": [_SEEN | {"match": "message.mention.exists(p, p.away != null)"}]},
        {"warning:message_sample"},
    ),
    (
        "a message trigger whose match costs too much on many tags",
        {"triggers": [_SEEN | {"match": _PAIRS}]},
        {"warning:message_sample"},
    ),
    (
        "a message trigger whose inputs fail on a message without tags",
        {
            "triggers": [
                {
                    "id": "m",
                    "kind": "message",
                    "channels": ["1"],
                    "inputs": {"q": "${{ message.mentions[0].id }}"},
                }
            ]
        },
        {"warning:message_sample"},
    ),
    (
        "a message trigger whose inputs are of another type",
        {"triggers": [_SEEN | {"inputs": {"q": "${{ size(message.mentions) }}"}}]},
        {"warning:message_sample"},
    ),
    (
        "a message trigger whose match fails only on a message without tags",
        {"triggers": [_SEEN | {"match": "message.mentions[0].away == 'away'"}]},
        set[str](),
    ),
    ("a reaction to a chat message", {"triggers": [_SEEN], **_react()}, set[str]()),
    (
        "a reaction with more than the reaction",
        {"triggers": [_SEEN], **_react(message="Hi")},
        {"error:react_shape"},
    ),
    (
        "a reaction with no message to go on",
        {"triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"q": "x"}}]}
        | _react(),
        {"error:react_no_message"},
    ),
    ("M78 no reject route", _ask(routes={"approve": "done"}), {"warning:no_reject_route"}),
    (
        "M59 a nested output field",
        _later(
            "${{ has(steps.c.output.u.n) ? steps.c.output.u.n : '' }}",
            {"u": {"type": "object", "properties": {"n": {"type": "string"}}}},
        ),
        set(),
    ),
    (
        "M59 a nested output field that is not declared",
        _later(
            "${{ has(steps.c.output.u.m) ? steps.c.output.u.m : '' }}",
            {"u": {"type": "object", "properties": {"n": {"type": "string"}}}},
        ),
        {"error:unknown_ref"},
    ),
    (
        "X11 an optional output field read without has()",
        _later(
            "${{ has(steps.c.output.f) ? steps.c.output.g : '' }}",
            {"f": {"type": "string"}, "g": {"type": "string"}},
            output_required=["f"],
        ),
        {"error:optional_ref"},
    ),
    (
        "X11 an optional output field read under has()",
        _later(
            "${{ has(steps.c.output.g) ? steps.c.output.g : '' }}",
            {"f": {"type": "string"}, "g": {"type": "string"}},
            output_required=["f"],
        ),
        set(),
    ),
    (
        "X11 a required output field read next to an optional one",
        _later(
            "${{ has(steps.c.output.f) ? steps.c.output.f : '' }}",
            {"f": {"type": "string"}, "g": {"type": "string"}},
            output_required=["f"],
        ),
        set(),
    ),
    (
        "X11 a required list that names a field the output lacks",
        _later(
            "${{ has(steps.c.output.f) ? steps.c.output.f : '' }}",
            {"f": {"type": "string"}, "g": {"type": "string"}},
            output_required=["f", "h"],
        ),
        {"error:output_required"},
    ),
    (
        "X11 an optional nested field read without has()",
        _later(
            "${{ has(steps.c.output.u) ? steps.c.output.u.n : '' }}",
            {
                "u": {
                    "type": "object",
                    "properties": {"n": {"type": "string"}, "m": {"type": "string"}},
                    "required": ["m"],
                }
            },
        ),
        {"error:optional_ref"},
    ),
    (
        "M59 a nested input",
        {
            "inputs.properties": {"q": {"type": "object", "properties": {"n": {"type": "string"}}}},
            **_set("${{ inputs.q.m }}"),
        },
        {"error:unknown_ref"},
    ),
    (
        "M74 an Action on an unlisted Daimon tool",
        {"nodes.a": {"kind": "action", "tool": "daimon-mcp/memory_write", "next": "done"}},
        {"error:unknown_tool"},
    ),
    (
        "an Action on a listed Daimon tool",
        {"nodes.a": {"kind": "action", "tool": "daimon-mcp/read_window", "next": "done"}},
        set(),
    ),
    (
        "M78 a question on a schedule-only workflow goes to the owner",
        {
            "triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"q": "x"}}],
            "nodes.a": {**_AGENT, "writes": "refuse", "can_ask": True, "next": "done"},
        },
        {"warning:ask_owner_only"},
    ),
    (
        "M79 a state list grown by every run",
        {"nodes.done": {"kind": "finish", "state": {"seen": _GROW}}},
        {"warning:state_grows", "warning:state_race"},
    ),
    (
        "M79 a state list cut by last, runs not overlapping",
        {
            "nodes.done": {
                "kind": "finish",
                "state": {"seen": f"${{{{ last({_OLD} + [1], 50) }}}}"},
            },
            "concurrency": {"limit": 1},
        },
        set(),
    ),
    (
        "M79 a state value that does not read its old value",
        {"nodes.done": {"kind": "finish", "state": {"seen": "${{ inputs.q }}"}}},
        set(),
    ),
    (
        "M73 a schedule-only workflow still counts inputs as untrusted for an unbound write",
        {
            "triggers": [{"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"q": "x"}}],
            "nodes": _FEED,
        },
        {"warning:rule_of_two"},
    ),
    (
        "M73 a for_each agent with a waiver is exempt",
        {"nodes": _FEED_EACH, "start": "a"},
        set(),
    ),
    ("a sealed workflow is private", {"sealed": True, "visibility": "private"}, set()),
    ("a sealed workflow is never shared", {"sealed": True}, {"error:sealed_shared"}),
    (
        "a sealed workflow has no label",
        {"sealed": True, "visibility": "private", "label": "${{ inputs.q }}"},
        {"error:sealed_label"},
    ),
    (
        "a sealed workflow is never called",
        {"sealed": True, "visibility": "private", "triggers": [{"id": "c", "kind": "call"}]},
        {"error:sealed_call"},
    ),
    (
        "a sealed workflow keeps runs its own time",
        {"sealed": True, "visibility": "private", "retention_days": 7},
        set(),
    ),
    ("only a sealed one does", {"retention_days": 7}, {"error:retention_unsealed"}),
    (
        "a sealed workflow saves no state",
        {"sealed": True, "visibility": "private", "nodes.done.state": {"k": "1"}},
        {"error:sealed_state"},
    ),
]


@pytest.mark.parametrize(("changes", "expected"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_each_rule_raises_exactly_its_problems(
    changes: dict[str, JsonValue], expected: set[str]
) -> None:
    assert _codes(_with(changes)) == expected, "the problems a change raises"


def test_a_step_published_before_contained_does_not_stop_the_sample_checks() -> None:
    tool = "daimon-mcp/lead_intake_research_subject"
    spec = _with(
        {
            "nodes.a": {**_AGENT, "tools": [tool], "next": "done"},
            "triggers": [_SEEN | {"match": "message.mention.exists(p, p.away != null)"}],
        }
    )
    held = {("a", node_hash(parse_spec(spec).nodes["a"]))}

    def codes(published: set[tuple[str, str]]) -> set[str]:
        found = validate_document(spec, None, published=published)
        return {p.code for p in [*found.errors, *found.warnings]} & {
            "needs_contained",
            "message_sample",
        }

    assert codes(held) == {"message_sample"}
    assert codes(set()) == codes({("a", "other")}) == {"needs_contained"}


def test_a_for_each_name_exists_only_inside_its_loop() -> None:
    each: dict[str, JsonValue] = {
        "kind": "for_each",
        "items": "${{ [1, 2] }}",
        "as": "row",
        "do": {"kind": "post", "to": "home", "message": "${{ row }}"},
        "next": "done",
    }
    inside = _with({"nodes.a": each, "home": {"channel": "1"}})
    outside = _with({"nodes.a": {**each, "items": "${{ row }}"}, "home": {"channel": "1"}})

    assert "error:unknown_name" not in _codes(inside), "the item's own name"
    assert "error:unknown_name" in _codes(outside), "the loop's name outside the loop"


_ACTION: dict[str, JsonValue] = {"kind": "action", "tool": "crm/create_deal", "next": "done"}
_DONE: dict[str, JsonValue] = {"kind": "finish"}
_PLAIN: dict[str, JsonValue] = {"a": _ACTION, "done": _DONE}
_BOUND: dict[str, JsonValue] = {
    "a": {
        "kind": "approval",
        "approvers": ["owner"],
        "allow_self_approval": True,
        "binds": "b",
        "routes": {"approve": "b", "reject": "done"},
    },
    "b": _ACTION,
    "done": {"kind": "finish"},
}


@pytest.mark.parametrize(
    ("nodes", "rule", "dupes", "expected"),
    [
        (_PLAIN, None, (), set[str]()),
        (_PLAIN, "ask", (), {"error:agent_rule"}),
        (_PLAIN, "deny", (), {"error:agent_rule"}),
        (_BOUND, "ask", (), set[str]()),
        (_BOUND, "deny", (), {"error:agent_rule"}),
        (_PLAIN, None, ("crm",), {"error:duplicate_server"}),
    ],
    ids=["clean", "unbound ask", "unbound deny", "bound ask", "bound deny", "duplicate server"],
)
def test_an_action_is_checked_against_the_agents_rules_and_servers(
    nodes: dict[str, JsonValue],
    rule: Literal["ask", "deny"] | None,
    dupes: tuple[str, ...],
    expected: set[str],
) -> None:
    tool = "crm/create_deal"
    catalog = catalog_of(
        OPEN_TOOL_SAFETY,
        {"w": [tool]},
        rules={"w": {tool: rule}} if rule else None,
        duplicate_servers={"w": frozenset(dupes)},
    )
    raw = _with({"nodes": nodes, "start": "a", "defaults": {"agent": "w"}})
    result = validate_document(raw, catalog)
    found = {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]}
    assert found == expected, "the problems an Action raises"


_SCHEMA: dict[str, JsonValue] = {
    "type": "object",
    "required": ["name"],
    "additionalProperties": False,
    "properties": {"name": {"type": "string"}, "amount": {"type": "integer"}},
}


@pytest.mark.parametrize(
    ("args", "live", "signed_out", "expected"),
    [
        ({"name": "x", "amount": 3}, True, False, set[str]()),
        ({"name": "${{ 'a' + 'b' }}", "amount": "${{ 1 + 2 }}"}, True, False, set[str]()),
        ({"name": "x"}, False, False, {"error:tool_not_live"}),
        ({"name": "x"}, True, True, {"warning:no_sign_in"}),
        ({"amount": 3}, True, False, {"error:bad_args"}),
        ({"name": "x", "zz": 1}, True, False, {"error:bad_args"}),
        ({"name": "x", "amount": "3"}, True, False, {"error:bad_args"}),
        ({"name": "x", "amount": True}, True, False, {"error:bad_args"}),
    ],
    ids=["fits", "templated", "not live", "no sign-in", "missing", "unknown", "type", "bool"],
)
def test_an_action_is_checked_against_the_live_tool(
    args: dict[str, JsonValue], live: bool, signed_out: bool, expected: set[str]
) -> None:
    tool = "crm/create_deal"
    catalog = catalog_of(OPEN_TOOL_SAFETY, {"w": [tool]}).model_copy(
        update={
            "live_tools": frozenset([tool] if live else []),
            "tool_inputs": {tool: _SCHEMA},
            "needs_sign_in": frozenset(["crm"] if signed_out else []),
        }
    )
    node: dict[str, JsonValue] = {**_ACTION, "args": args}
    raw = _with({"nodes": {"a": node, "done": {"kind": "finish"}}, "defaults": {"agent": "w"}})
    result = validate_document(raw, catalog)
    found = {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]}
    assert found == expected, "the problems an Action raises"


_ME = "00000000-0000-4000-8000-000000000001"
_KID = "00000000-0000-4000-8000-000000000002"
_DEEP = ["00000000-0000-4000-8000-00000000000" + str(n) for n in (3, 4, 5)]


def _child(
    calls: str | None = None, *, output: JsonValue = None, **spec: JsonValue
) -> dict[str, JsonValue]:
    """A workflow that takes a required `n`, gives `output`, and calls `calls` first."""
    nodes: dict[str, JsonValue] = {"done": {"kind": "finish", "output": output}}
    start = "done"
    if calls:
        nodes["call"] = {"kind": "workflow", "workflow": calls, "next": "done"}
        start = "call"
    inputs: dict[str, JsonValue] = {
        "type": "object",
        "required": ["n"],
        "properties": {"n": {"type": "string"}, "m": {"type": "string"}},
    }
    return {**_with({"start": start, "inputs": inputs, "nodes": nodes}), **spec}


def _parent(
    inputs: dict[str, JsonValue] | None, read: str = "", workflow: str = _KID
) -> dict[str, JsonValue]:
    call: dict[str, JsonValue] = {"kind": "workflow", "workflow": workflow, "next": "t"}
    if inputs is not None:
        call["inputs"] = inputs
    after: dict[str, JsonValue] = {"kind": "transform", "set": {"x": read or "1"}, "next": "done"}
    return _with({"start": "call", "nodes": {"call": call, "t": after, "done": {"kind": "finish"}}})


_SEALED: dict[str, JsonValue] = {"sealed": True, "visibility": "private"}


@pytest.mark.parametrize(
    ("spec", "kids", "expected"),
    [
        (_parent({"n": "a"}), {_KID: _child(output={"r": "${{ inputs.n }}"})}, set[str]()),
        (_parent({"n": "a", "z": "b"}), {_KID: _child()}, {"error:child_inputs"}),
        (_parent({"m": "a"}), {_KID: _child()}, {"error:child_inputs"}),
        (_parent(None), {_KID: _child()}, {"error:child_inputs"}),
        (
            _parent({"n": "a"}, "${{ steps.call.output.r }}"),
            {_KID: _child(output={"r": "${{ inputs.n }}"})},
            set[str](),
        ),
        (
            _parent({"n": "a"}, "${{ steps.call.output.q }}"),
            {_KID: _child(output={"r": "${{ inputs.n }}"})},
            {"error:unknown_ref"},
        ),
        (
            _parent({"n": "a"}, "${{ steps.call.output.q }}"),
            {_KID: _child(output="${{ inputs }}")},
            set[str](),
        ),
        (
            _parent({"n": "a"}),
            {_KID: _child(concurrency={"limit": 1, "on_conflict": "skip"})},
            {"warning:child_concurrency"},
        ),
        (_parent({"n": "a"}), {_KID: _child(_ME)}, {"error:call_cycle"}),
        (_parent({"n": "a"}) | _SEALED, {_KID: _child()}, set[str]()),
        (_parent({"n": "a"}), {_KID: _child() | _SEALED}, {"error:sealed_call"}),
        (
            _parent({"n": "a"}),
            {
                _KID: _child(_DEEP[0]),
                _DEEP[0]: _child(_DEEP[1]),
                _DEEP[1]: _child(_DEEP[2]),
                _DEEP[2]: _child(),
            },
            {"error:call_depth"},
        ),
    ],
    ids=[
        "fits",
        "unknown",
        "missing",
        "none given",
        "known output",
        "unknown output",
        "open output",
        "concurrency",
        "cycle",
        "sealed caller",
        "sealed child",
        "too deep",
    ],
)
def test_a_call_is_checked_against_the_called_workflows_spec(
    spec: dict[str, JsonValue], kids: dict[str, dict[str, JsonValue]], expected: set[str]
) -> None:
    children = {k: parse_spec(v) for k, v in kids.items()}
    result = validate_document(spec, None, children=children, workflow_id=_ME)
    found = {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]}
    assert found == expected, "the problems a call raises"


def test_reading_a_calls_files_warns_when_the_child_posts_none() -> None:
    """L9: a call step's files are what the child's Finish posts."""
    spec = _parent({"n": "a"})
    nodes: Any = spec["nodes"]
    nodes["done"] = {
        "kind": "finish",
        "deliver": {"to": "run_as", "files": "${{ steps.call.files }}"},
    }
    plain = _child()
    posting = _child()
    posting["start"] = "c"
    posting["nodes"] = {
        "c": {"kind": "code", "source": "pass", "next": "done"},
        "done": {"kind": "finish", "deliver": {"to": "run_as", "files": "${{ steps.c.files }}"}},
    }

    def warnings(child: dict[str, JsonValue]) -> list[str]:
        result = validate_document(spec, None, children={_KID: parse_spec(child)}, workflow_id=_ME)
        return [p.code for p in result.warnings]

    assert "no_files" in warnings(plain), "the child posts no files"
    assert "no_files" not in warnings(posting), "the child's Finish posts its files"


def test_a_workflow_that_calls_itself_is_a_cycle() -> None:
    spec = _parent({"n": "a"}, workflow=_ME)
    assert {p.code for p in validate_document(spec, None, workflow_id=_ME).errors} == {"call_cycle"}


def test_limits_above_the_deployment_caps_and_the_agent_default_model_cost() -> None:
    from daimon.core.pricing import MODEL_PRICING
    from daimon.core.workflows.taint import Catalog
    from daimon.core.workflows.validate import Caps

    spec = _with({"limits": {"budget_usd": 50, "max_steps": 400, "deadline": "30d"}})
    caps = Caps(max_run_budget_usd=10, max_steps=100, max_deadline_days=7, max_active_runs=5)
    result = validate_document(spec, None, caps=caps)
    assert [p.code for p in result.warnings].count("over_cap") == 3, "budget, steps and deadline"

    agent: dict[str, JsonValue] = {
        "nodes.a": {"kind": "agent", "instructions": "x", "next": "done"},
        "limits": {"budget_usd": 0.06},
    }
    catalog = Catalog(
        agents={}, tools={}, default_agent="w", models={"w": next(iter(MODEL_PRICING))}
    )
    priced = validate_document(_with(agent), catalog)
    assert "budget_below_cost" in {p.code for p in priced.warnings}, "the agent's own model"


def test_the_mirrored_defaults_match_the_runtime() -> None:
    from daimon.core.workflows import runs, triggers, validate

    assert validate._DEFAULT_DEADLINE == runs.DEFAULT_DEADLINE, "the run deadline"  # pyright: ignore[reportPrivateUsage]
    assert float(triggers.DEFAULT_SPEND_CAP_USD) == validate._DEFAULT_SPEND_CAP_USD, "trigger cap"  # pyright: ignore[reportPrivateUsage]
    assert validate._MAX_CHAIN_DEPTH == runs.MAX_CHAIN_DEPTH, "the call depth"  # pyright: ignore[reportPrivateUsage]


_INBOX = {"warning:approver_inbox_only"}
_NAMED = {"to": "person:${{ inputs.q }}", "also": ["${{ inputs.q }}"]}
_FORM: JsonValue = {f"f{i}": {"type": "string"} for i in range(6)}


@pytest.mark.parametrize(
    ("changes", "platform", "expected"),
    [
        (_ask(answer="form", form=_FORM), "discord", {"error:platform_limit"}),
        (_ask(answer="form", form=_FORM), "slack", set[str]()),
        (
            _ask(answer="form", form={"t": {"type": "string", "maxLength": 3500}}),
            "slack",
            {"warning:platform_limit"},
        ),
        (
            _ask(answer="choice", routes={f"r{i}": "done" for i in range(6)}),
            "discord",
            {"error:platform_limit"},
        ),
        (_ask(), "teams", {"error:teams_dm_no_home"}),
        (_ask(deliver="thread", channel="19:a@thread.tacv2"), "teams", set[str]()),
        (_finish({}), "teams", {"error:teams_dm_no_home"}),
        (_finish({"mention": ["${{ inputs.q }}"]}), None, {"error:unlisted_target"}),
        (_finish({"to": "${{ inputs.q }}"}), None, {"warning:unlisted_target"}),
        (_finish({"also": ["${{ inputs.q }}"]}), None, {"warning:unlisted_target"}),
        (_finish({"to": "person:${{ inputs.q }}"}), None, {"warning:unlisted_target"}),
        (_asked({"to": "person:${{ inputs.q }}", "also": ["${{ inputs.q }}"]}), None, set[str]()),
        (_asked({"to": "${{ inputs.q }}"}), None, {"warning:unlisted_target"}),
        # Only people the runtime DMs count as asked; the inbox and thread answers do not.
        (_asked(_NAMED, approvers=["admins"]), None, _INBOX | {"warning:unlisted_target"}),
        (_asked(_NAMED, approvers=["role:ops"]), None, _INBOX | {"warning:unlisted_target"}),
        (_asked(_NAMED, deliver="inbox"), None, {"warning:unlisted_target"}),
        (_asked(_NAMED, deliver="thread", channel="home"), None, {"warning:unlisted_target"}),
        (_asked(_NAMED, approvers=["admins", "${{ item.person }}"]), None, _INBOX),
        (_asked(_NAMED, approvers=["editors"]), None, set[str]()),
        (_asked(_NAMED, approvers=None), None, {"warning:owner_only_approval"}),
        (_finish({"files": ["${{ inputs.q }}"] * 11}), None, {"warning:too_many_files"}),
        ({"triggers": [_SEEN], **_react()}, "slack", {"error:platform_limit"}),
    ],
)
def test_l8_platform_limits_and_templated_targets(
    changes: dict[str, JsonValue], platform: str | None, expected: set[str]
) -> None:
    result = validate_document(_with(changes), None, platform=platform)
    assert {f"{p.severity}:{p.code}" for p in [*result.errors, *result.warnings]} == expected


def test_a_seal_needs_an_admins_grant() -> None:
    spec = _with({"sealed": True, "visibility": "private"})
    assert [g.kind for g in validate_document(spec, None).grants] == ["sealed"]


def test_an_own_write_after_an_own_read_warns_of_the_rule_of_two(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import MappingProxyType

    from daimon.core import tool_safety
    from daimon.core.workflows import validate

    tools = MappingProxyType({"read_window": "read", "note_write": "write"})
    for module in (validate, tool_safety):
        monkeypatch.setattr(module, "ACTION_STEP_TOOLS", tools)
    read: dict[str, JsonValue] = {"kind": "action", "tool": "daimon-mcp/read_window", "next": "w"}
    write: dict[str, JsonValue] = {
        "kind": "action",
        "tool": "daimon-mcp/note_write",
        "args": {"text": "${{ steps.a.output }}"},
        "next": "done",
    }
    schedule: JsonValue = {"id": "s", "kind": "schedule", "cron": "0 9 * * *", "with": {"q": "x"}}
    nodes: JsonValue = {"a": read, "w": write, "done": {"kind": "finish"}}
    assert _codes(_with({"triggers": [schedule], "nodes": nodes})) == {"warning:rule_of_two"}
