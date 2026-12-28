"""The one gate for a call to a connection, and the tools offered by that same rule.

The expected answers are written out by hand, row by row; `offered` is then checked to list
exactly the tools the gate lets run, so a listing and a call can never disagree.
"""

from __future__ import annotations

from typing import cast

import pytest
from daimon.core.connections.decide import (
    NOT_APPROVED,
    Rule,
    Via,
    decide_call,
    decide_level,
    decide_read,
)
from daimon.core.connections.model import Offered, Reach
from daimon.core.connections.review import (
    ASK_FIRST,
    ASK_FIRST_CHANGE,
    INSTRUCTIONS,
    as_listed,
    instructions,
    level_of,
    offered,
    tool_standing,
    usable,
)
from daimon.core.stores.connections import ConnectionToolRow, Level, ToolKind
from daimon.testing.shared_connections import LEVEL_TABLE, WAYS
from pydantic import JsonValue

from .support import NOW, connection, reach

READ = Offered("get", "reads", {}, "read", "full")
CHANGE = Offered("set", "changes", {}, "change", "full")


def _code(way: str, level: Level | None, kind: ToolKind, rule: Rule = "allow") -> str:
    who, via = way.split()
    return decide_level(
        level or level_of(_row(_tool("a"), None, kind)), rule, read=kind == "read", via=cast("Via", via), app=who == "app",
        attended=who != "alone",
    ).code  # fmt: skip


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_a_tool_s_level_decides_for_every_caller(level: Level | None, kind: ToolKind) -> None:
    assert {way: _code(way, level, kind) for way in WAYS} == LEVEL_TABLE[level, kind]


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_a_rule_only_ever_tightens_the_level(level: Level | None, kind: ToolKind) -> None:
    """Tool safety with the agent's and the channel's rules, on top of each level."""
    asked = LEVEL_TABLE["none" if level == "none" else "ask", kind]
    agents = [way for way in WAYS if not way.startswith("app")]
    for way in agents:
        assert _code(way, level, kind, "ask") == asked[way], way
        denied = _code(way, level, kind, "deny")
        assert denied == ("tool_off" if level == "none" else "rule_denied"), way


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_what_may_run_alone_runs_only_where_the_level_would_ask(
    level: Level | None, kind: ToolKind
) -> None:
    """Somebody who may say so let the change run where nobody is there to say yes."""
    let = LEVEL_TABLE["none" if level == "none" else "full", kind]
    for way in WAYS:
        expected = let if way.startswith("alone") else LEVEL_TABLE[level, kind]
        assert _code(way, level, kind, "alone") == expected[way], way


def test_where_nobody_can_say_yes_the_refusal_says_who_can_help() -> None:
    def text(level: Level, rule: Rule) -> str:
        return decide_level(level, rule, read=False, via="use_tool", app=False, attended=False).text

    assert text("ask", "allow").endswith("An admin can give this tool full access.")
    assert text("full", "ask").endswith("Ask an admin."), "the level is not what stops it"


def test_a_live_step_hears_that_its_scope_does_not_allow_a_change_to_company_data() -> None:
    def text(rule: Rule = "allow", *, company: bool = True, step: bool = True) -> str:
        at, asks = reach(kept_to_spaces=company), Offered("set", "", {}, "change", "ask")
        return decide_call(at, asks, "run", app=False, rule=rule, attended=False, step=step).text

    assert text() == NOT_APPROVED
    assert text("alone") == "", "a scoped change runs"
    others = {text("ask"), text(company=False), text(step=False)}
    assert NOT_APPROVED not in others, "every other refusal keeps its words"


@pytest.mark.parametrize(
    ("reach_", "tool", "code"),
    [
        (None, READ, "not_shared"),
        (reach(paused=True), READ, "paused"),
        (reach(paused=True, needs_yes=True), READ, "paused"),
        (reach(needs_yes=True), READ, "needs_yes"),
        (reach(), None, "no_such_tool"),
        (reach(), READ, "ran"),
        (reach(), CHANGE, "ran"),
    ],
)
def test_a_call_runs_only_when_every_rule_lets_it(
    reach_: Reach | None, tool: Offered | None, code: str
) -> None:
    decision = decide_call(reach_, tool, "direct", app=True)

    assert decision.code == code, decision
    assert (decision.verdict == "run") == (code == "ran"), "only a ran call runs"
    assert (decision.text == "") == (code == "ran"), "a refusal says why, a run says nothing"


@pytest.mark.parametrize(
    ("reach_", "code"),
    [
        (None, "not_shared"),
        (reach(paused=True), "paused"),
        (reach(needs_yes=True), "needs_yes"),
        (reach(), "ran"),
    ],
)
def test_a_read_of_a_skill_or_knowledge_meets_the_same_gate(
    reach_: Reach | None, code: str
) -> None:
    assert decide_read(reach_).code == code


def test_a_missing_yes_says_who_shared_it_and_how_it_is_given() -> None:
    waits = Reach(connection(), needs_yes=True, shared_by="Ana")
    text = decide_read(waits).text
    assert text.startswith("Ana shared Docs.") and "use_my_connections with 'docs'" in text


def _tool(name: str, description: str = "d", **hints: bool) -> dict[str, JsonValue]:
    tool: dict[str, JsonValue] = {
        "name": name, "description": description, "inputSchema": {"type": "object"},
    }  # fmt: skip
    return tool | ({"annotations": {**hints}} if hints else {})


def _row(
    tool: dict[str, JsonValue], level: Level | None, kind: ToolKind | None = None
) -> ConnectionToolRow:
    conn = connection()
    return ConnectionToolRow(
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        name=str(tool["name"]),
        kind=kind or ("read" if str(tool["name"]).startswith("get") else "change"),
        level=level,
        snapshot=tool,
        noted_at=NOW,
    )


def test_a_tool_has_the_level_of_its_name_else_the_default_for_what_it_does() -> None:
    """However the server words it now, and with nobody asked."""
    listed = [
        _tool("get_a"),
        _tool("put_b", "now says something else"),
        _tool("get_c", readOnlyHint=False),
        _tool("get_off", "now says something else"),
        _tool("put_full"),
        _tool("get_strict"),
    ]
    levels = {"get_off": "none", "put_full": "full", "get_strict": "ask"}
    rows = [_row(_tool(str(t["name"])), levels.get(str(t["name"]))) for t in listed]  # type: ignore[arg-type]
    rows = as_listed(reach().connection, rows, listed)

    for app in (True, False):
        found = {t.name: (t.kind, t.level) for t in offered(reach(), listed, rows, app=app)}
        assert found == {
            "get_a": ("read", "full"),
            "put_b": ("change", "ask"),
            "get_c": ("change", "ask"),
            "put_full": ("change", "full"),
            "get_strict": ("read", "ask"),
        }


@pytest.mark.parametrize("closed", [reach(paused=True), reach(needs_yes=True)])
def test_a_connection_that_is_paused_or_lacks_a_yes_offers_nothing(closed: Reach) -> None:
    said: list[dict[str, JsonValue]] = [{"name": INSTRUCTIONS, "description": "Search first."}]
    rows = [_row(_tool("get_a"), "full")]
    assert offered(closed, [_tool("get_a")], rows, app=True) == usable(closed, rows) == []
    assert instructions(closed, said, []) is None


def test_only_a_coding_tool_is_told_to_ask_and_only_where_the_level_is_ask() -> None:
    listed = [_tool("get_a"), _tool("put_b"), _tool("get_c"), _tool("put_d")]
    rows = [_row(t, level) for t, level in zip(listed, ("full", "full", "ask", "ask"), strict=True)]

    def told(*, app: bool) -> list[str]:
        return [t.description for t in offered(reach(), listed, rows, app=app)]

    assert told(app=False) == ["d"] * 4, "an agent's person is asked by Daimon itself"
    assert told(app=True) == ["d", "d", f"{ASK_FIRST} d", f"{ASK_FIRST_CHANGE} d"]
    assert ASK_FIRST == "Ask the user before using this."
    assert ASK_FIRST_CHANGE.endswith("It may change things outside this app.")


@pytest.mark.parametrize("app", [False, True])
def test_the_lists_and_a_call_by_name_never_disagree(app: bool) -> None:
    """A hidden tool called by its guessed name is refused; a listed one runs."""
    listed = [_tool("get_a"), _tool("put_b"), _tool("put_c"), _tool("get_new"), _tool("get_none")]
    rows = [
        _row(t, level)
        for t, level in zip(listed, ("full", "ask", "full", None, "none"), strict=True)
    ]

    def runs(name: str) -> bool:
        standing = tool_standing(listed, rows, name)
        return decide_call(reach(), standing, "make_change", app=app).verdict == "run"

    shown = {t.name for t in offered(reach(), listed, rows, app=app)}
    assert shown == {str(t["name"]) for t in listed if runs(str(t["name"]))}, "one rule"
    assert shown == {row.name for row in usable(reach(), rows)}, "also where no server is asked"
    missing = tool_standing(listed, rows, "unlisted")
    assert decide_call(reach(), missing, "make_change", app=app).code == "no_such_tool"
