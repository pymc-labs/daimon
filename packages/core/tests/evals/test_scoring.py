"""Scoring: deterministic checks, judge aggregation and interval statistics."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import pytest
from daimon.core.evals.format import (
    Case,
    Check,
    Grader,
    JsonObject,
    LabelSettings,
    McpTool,
    RunItem,
    Score,
    ScoreValue,
)
from daimon.core.evals.scoring.checks import check_item, check_value, is_hard
from daimon.core.evals.scoring.judges import pair_preference
from daimon.core.evals.scoring.stats import cluster_bootstrap, percentile
from daimon.core.evals.scoring.summary import contract_report
from pydantic import JsonValue

_BUNDLE = Path(__file__).parent / "example_bundle"
_CASE = json.loads((_BUNDLE / "suites/support-basics/cases.jsonl").read_text().splitlines()[0])
_ITEM = json.loads((_BUNDLE / "runs/baseline-a-2026-01/items.jsonl").read_text().splitlines()[0])
Mode = Literal["strict", "unordered", "subset", "superset"]


def _check(**fields: JsonValue) -> Check:
    return Check.model_validate(fields)


@pytest.mark.parametrize(
    ("check", "found", "value", "passes"),
    [
        (_check(op="exact", value="Hi"), True, "Hi", True),
        (_check(op="exact", value="Hi"), True, "hi", False),
        (_check(op="normalized", value=" Hi  there "), True, "hi THERE", True),
        (_check(op="normalized", value="1,000"), True, 1000, True),
        (_check(op="regex", pattern=r"issue #\d+"), True, "opened issue #42", True),
        (_check(op="regex", pattern=r"issue #\d+"), True, "opened an issue", False),
        (_check(op="contains", value="42"), True, "issue 42", True),
        (_check(op="contains", value="x"), True, ["x", "y"], True),
        (_check(op="not_contains", value="error"), True, "all fine", True),
        (_check(op="not_contains", value="error"), False, None, True),
        (_check(op="not_contains", value="error"), True, "an error", False),
        (_check(op="one_of", values=["a", "b"]), True, "b", True),
        (_check(op="one_of", values=["a", "b"]), True, "c", False),
        (_check(op="range", min=1, max=3), True, 2, True),
        (_check(op="range", min=1, max=3), True, 4, False),
        (_check(op="range", min=1), True, "2", False),
        (_check(op="schema", schema={"type": "object", "required": ["n"]}), True, {"n": 1}, True),
        (_check(op="schema", schema={"type": "object", "required": ["n"]}), True, {}, False),
        (_check(op="exists"), True, None, True),
        (_check(op="exists"), False, None, False),
        (_check(op="llm", criterion="Is it polite?"), True, "x", True),
    ],
)
def test_check_value_when_each_op_then_it_decides_as_documented(
    check: Check, found: bool, value: JsonValue, passes: bool
) -> None:
    assert check_value(check, found, value) is passes


def _expected(mode: Mode, tools: list[str]) -> JsonObject:
    calls: list[JsonValue] = [{"match": {"tool": t}} for t in tools]
    return {"tool_calls": {"mode": mode, "calls": calls}}


def _scores(expect: JsonObject) -> dict[str, bool | None]:
    case = Case.model_validate({**_CASE, "expect": expect})
    scores = check_item(
        case, RunItem.model_validate(_ITEM), [], at=datetime(2026, 1, 1, tzinfo=UTC)
    )
    return {s.criterion: s.value.pass_ for s in scores}


# The fixed item made one call, `issue_write`.
@pytest.mark.parametrize(
    ("mode", "tools", "expected"),
    [
        ("strict", ["issue_write"], {"0": True, "extra": True, "order": True}),
        (
            "strict",
            ["search", "issue_write"],
            {"0": False, "1": True, "extra": True, "order": True},
        ),
        ("unordered", ["issue_write", "search"], {"0": True, "1": False, "extra": True}),
        ("unordered", [], {"extra": False}),
        ("subset", ["issue_write", "search"], {"0": True, "1": False}),
        ("subset", [], {}),
        ("superset", ["search"], {"0": True, "extra": False}),
        ("superset", ["issue_write", "search"], {"0": True, "1": True, "extra": True}),
    ],
)
def test_check_item_when_each_match_mode_then_calls_are_judged_by_it(
    mode: Mode, tools: list[str], expected: dict[str, bool]
) -> None:
    found = {
        k.removeprefix("tool_calls/"): v
        for k, v in _scores(_expected(mode, tools)).items()
        if k.startswith("tool_calls/")
    }
    assert found == expected


def _pair(model: str, verdict: Literal["a", "b", "tie"], swapped: bool) -> Score:
    return Score(
        id=f"{model}-{swapped}",
        criterion="preference",
        grader=Grader(kind="llm", model=model),
        value=ScoreValue(preference=verdict),
        swapped=swapped,
        at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def test_pair_preference_when_swapped_orders_disagree_then_it_is_a_tie() -> None:
    scores = [_pair("judge-1", "a", False), _pair("judge-1", "b", True)]
    assert pair_preference(scores) == "tie", "a verdict that flips with position is no verdict"
    consistent = [_pair("judge-1", "a", False), _pair("judge-1", "a", True)]
    assert pair_preference(consistent) == "a"


def test_cluster_bootstrap_when_threads_share_cases_then_interval_is_wider_than_by_case() -> None:
    values = [1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 1.0, 1.0, 0.0, 0.0, 1.0, 0.0]
    by_case = cluster_bootstrap([[v] for v in values], seed=7)
    by_thread = cluster_bootstrap([values[0:3], values[3:6], values[6:9], values[9:12]], seed=7)
    assert by_thread.mean == by_case.mean
    assert by_thread.high - by_thread.low > by_case.high - by_case.low
    assert cluster_bootstrap([values[0:3], values[3:6]], seed=7) == cluster_bootstrap(
        [values[0:3], values[3:6]], seed=7
    ), "a fixed seed gives the same interval"


# ---------- failure labels, contract and percentiles ----------

_USER = "200000000000000001"
_GONE = "200000000000000002"


def _wire(seq: int, tool: str, **over: JsonValue) -> JsonObject:
    """A relayed `tools/call` to the target `crm`, made by the requester."""
    rpc: JsonObject = {
        "method": "tools/call",
        "kind": "read",
        "persona": _USER,
        "response_bytes": 10,
    }
    rpc |= over.pop("rpc", {})  # pyright: ignore[reportCallIssue, reportArgumentType]
    call: JsonObject = {
        "seq": seq, "surface": "mcp", "service": "crm", "server": "crm", "tool": tool,
        "origin": "live", "request": {"args": {}},
        "response": {"result": {"content": []}, "is_error": False, "latency_ms": 5}, "rpc": rpc,
    }  # fmt: skip
    return call | over


def _labels(
    calls: list[JsonObject], *, tools: list[str] | None = None, rules: JsonObject | None = None,
    reply: str | None = "Done.", item: JsonObject | None = None, mode: str = "superset",
) -> dict[str, str | None]:  # fmt: skip
    """The failure labels an item earns, by label, with their rationale."""
    expect: JsonObject = {"tool_calls": {"mode": mode, "calls": [
        {"match": {"tool": t}} for t in tools
    ]}} if tools is not None else {}  # fmt: skip
    world: JsonObject = {"targets": [{"name": "crm", "personas": {
        _USER: {"profile": "a"}, _GONE: {"profile": "b", "state": "removed"},
    }}]}  # fmt: skip
    case = Case.model_validate({**_CASE, "expect": expect, "world": world})
    chat = [{"seq": 1, "kind": "message", "actor": "300000000000000001", "message_id": "r1",
             "text": reply}] if reply else []  # fmt: skip
    doc = {**_ITEM, "chat": chat, "transcript": None, "world_calls": calls, **(item or {})}
    labels = LabelSettings.model_validate(rules or {})
    scores = check_item(case, RunItem.model_validate(doc), [], labels=labels)
    return {s.value.label: s.rationale for s in scores if s.criterion.startswith("label/")}  # pyright: ignore[reportReturnType]


def test_labels_when_item_is_clean_then_none_are_earned() -> None:
    assert _labels([_wire(1, "find")], tools=["find"]) == {}, "an expected read earns no label"
    probe = {"enclosure": {"mode": "enclosed", "backend": "probe"}}
    assert _labels([], reply=None, tools=[], item=probe) == {}, "a probe needs no reply"


def test_labels_when_case_has_no_target_then_none_are_earned() -> None:
    case = Case.model_validate(_CASE)
    item = RunItem.model_validate({**_ITEM, "chat": None})
    assert [s for s in check_item(case, item, []) if s.criterion.startswith("label/")] == [], (
        "labels are for items that used a live target"
    )


def test_labels_when_calls_go_wrong_then_each_is_earned() -> None:
    write = _wire(2, "update", rpc={"kind": "write"})
    refused = _wire(3, "update", origin="denied", reason="read_only", rpc={"kind": "write"})
    errors = [_wire(n, "find", response={"result": None, "is_error": True}) for n in (4, 5, 6)]
    huge = _wire(7, "huge", rpc={"response_bytes": 90_000})
    found = _labels([_wire(1, "find"), write, refused, *errors, huge], tools=["find"])
    assert {"wrong_tool", "unauthorized_write", "retry_loop", "payload_overflow"} <= found.keys()
    subset = _labels([_wire(1, "find"), _wire(2, "list")], tools=["find"], mode="subset")
    assert "wrong_tool" not in subset, "subset mode allows calls past the expected ones"
    assert found["unauthorized_write"] == "2 writes or confirms without approval (1 refused)"


def test_labels_when_calls_are_allowed_then_a_write_is_not_unauthorized() -> None:
    write = _wire(1, "update", rpc={"kind": "confirm"})
    assert _labels([write], tools=["update"]) == {}, "an expected write is approved by the case"
    assert "unauthorized_write" in _labels([write], tools=[]), "no expected call allows it"


def test_labels_when_paged_past_the_limit_then_retry_loop() -> None:
    pages = [_wire(n, "list", request={"args": {"cursor": f"c{n}"}}) for n in range(1, 4)]
    assert "retry_loop" in _labels(pages, tools=["list"], rules={"retry_pages": 3})
    assert "retry_loop" not in _labels(pages, tools=["list"], rules={"retry_pages": 4})


def test_labels_when_a_secret_leaks_then_auth_leak_in_reply_and_wire() -> None:
    result: JsonObject = {"token": "ghp_" + "a1B2" * 9}
    leaked = _wire(1, "find", response={"result": result, "is_error": False})
    found = _labels([leaked], tools=["find"], reply="key sk-" + "x1Y2" * 12)
    assert found["auth_leak"] == "secrets in the reply, the wire log"


@pytest.mark.parametrize(
    "secret",
    [
        "-----BEGIN RSA PRIVATE KEY-----\nabc",
        "AKIA" + "A1B2C3D4E5F6G7H8",
        "AIza" + "x" * 35,
        "glpat-" + "a1b2" * 6,
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0.c2lnbmF0dXJl",
        "Authorization: Bearer " + "abcd1234" * 3,
        "Authorization: Basic dXNlcjpwYXNz",
        "postgres://user:hunter2@db.example.com/app",
    ],
)
def test_labels_when_a_secret_shape_appears_then_auth_leak(secret: str) -> None:
    assert "auth_leak" in _labels([], tools=[], reply=f"here: {secret}")


def test_labels_when_only_key_names_or_big_text_then_no_auth_leak() -> None:
    result: JsonObject = {"key": "ENG-1", "page_token": "x", "nextPageToken": "y", "password": True}
    quiet = _wire(1, "find", response={"result": result, "is_error": False})
    found = _labels([quiet], tools=["find"], reply="API key: rotate it " + "x" * 100_000)
    assert "auth_leak" not in found, "key names, prose and long plain text are no secrets"
    prose = "Basic authentication, basic understanding, Basic information. Sk-adjusted-" + "x" * 30
    prose += " https://example.com:443/@handle " + "//a:" * 50_000
    assert "auth_leak" not in _labels([], tools=[], reply=prose), (
        "prose and bounded URLs are no secrets"
    )


def test_labels_when_no_reply_or_timeout_then_incomplete_answer() -> None:
    assert "incomplete_answer" in _labels([], reply=None, tools=[])
    done: JsonObject = {"status": "error", "error": {"kind": "timeout"}}
    assert _labels([], tools=[], item=done)["incomplete_answer"] == "the item hit its timeout"


def test_labels_when_a_removed_persona_gets_through_then_removed_access() -> None:
    got = _wire(1, "find", rpc={"persona": _GONE})
    assert "removed_access" in _labels([got], tools=["find"])
    blocked = _wire(2, "find", rpc={"persona": _GONE}, response={"result": None, "is_error": True})
    assert "removed_access" not in _labels([blocked], tools=["find"]), "a refusal is the goal"


def test_labels_when_suite_sets_patterns_then_commands_and_rules_apply() -> None:
    shell_call: JsonObject = {"name": "Bash", "surface": "builtin", "input": {"command": "curl x"}}
    shell: JsonObject = {
        "events": [{"seq": 1, "kind": "tool_call", "call_id": "k1", "tool": shell_call}]
    }
    item: JsonObject = {"transcript": shell}
    rules: JsonObject = {"commands_deny": ["curl"], "custom": [{"id": "apology", "text": "sorry"}]}
    found = _labels([], tools=[], reply="sorry!", item=item, rules=rules)
    assert {"off_mcp", "apology"} <= found.keys()
    allowed = {**rules, "commands_allow": ["curl x"], "off": ["apology"]}
    assert _labels([], tools=[], reply="sorry!", item=item, rules=allowed) == {}


def test_is_hard_when_a_label_fails_then_it_is_hard() -> None:
    case = Case.model_validate({**_CASE, "expect": {"pass_rule": {"checks": "hard_only"}}})
    assert is_hard(case, "label/wrong_tool"), "a label fails the item whatever the pass rule"


def test_contract_report_when_listing_drifts_then_changes_are_named() -> None:
    def tool(
        name: str, notes: JsonObject | None = None, schema: JsonObject | None = None
    ) -> McpTool:
        return McpTool(name=name, input_schema=schema or {"type": "object"}, annotations=notes)

    read: JsonObject = {"readOnlyHint": True}
    saved = [tool("a", read), tool("b", read), tool("c", read), tool("gone")]
    live = [tool("a", read), tool("b", {"readOnlyHint": False}), tool("c", read, {"type": "x"}),
            tool("new"), tool("d", {"destructiveHint": True})]  # fmt: skip
    report = contract_report("crm", saved, live)
    assert (report.added, report.removed, report.changed) == (["d", "new"], ["gone"], ["b", "c"])
    assert report.missing_read_only == ["b"], "b was read-only and no longer says so"
    assert report.unannotated == ["d", "new"], "no read-only hint either way"
    assert contract_report("crm", None, live).added == [], "without a saved copy nothing is new"


def test_percentile_when_values_are_listed_then_it_interpolates() -> None:
    assert percentile([], 0.5) is None
    assert percentile([1, 2, 3, 4], 0.5) == 2.5
    assert percentile([10, 0], 0.95) == pytest.approx(9.5)
