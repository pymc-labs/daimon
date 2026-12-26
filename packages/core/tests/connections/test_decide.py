"""The one gate for a call to a connection, and the tools offered by that same rule.

The expected answers are written out by hand, row by row; `offered` is then checked to list
exactly the tools the gate lets run, so a listing and a call can never disagree.
"""

from __future__ import annotations

from typing import cast

import pytest
from daimon.core.connections.decide import (
    NOT_IN_WRITES_TO,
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
    digest,
    offered,
    skills_visible,
    tool_standing,
    usable,
)
from daimon.core.mcp_skills.manifest import SkillEntry
from daimon.core.stores.connections import ConnectionToolRow, Level, ToolKind
from daimon.testing.shared_connections import LEVEL_TABLE, WAYS
from pydantic import JsonValue

from .support import NOW, connection, reach

READ = Offered("get", "reads", {}, "read", "full")
CHANGE = Offered("set", "changes", {}, "change", "full")


def _code(way: str, level: Level | None, kind: ToolKind, rule: Rule = "allow") -> str:
    who, via = way.split()
    return decide_level(
        level, rule, read=kind == "read", via=cast("Via", via), app=who == "app",
        attended=who != "alone",
    ).code  # fmt: skip


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_a_tool_s_level_decides_for_every_caller(level: Level | None, kind: ToolKind) -> None:
    assert {way: _code(way, level, kind) for way in WAYS} == LEVEL_TABLE[level, kind]


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_a_rule_only_ever_tightens_the_level(level: Level | None, kind: ToolKind) -> None:
    """Tool safety with the agent's and the channel's rules, on top of each level."""
    asked = LEVEL_TABLE["ask" if level == "full" else level, kind]
    agents = [way for way in WAYS if not way.startswith("app")]
    for way in agents:
        assert _code(way, level, kind, "ask") == asked[way], way
        denied = _code(way, level, kind, "deny")
        assert denied == ("rule_denied" if level in ("ask", "full") else asked[way]), way


@pytest.mark.parametrize(("level", "kind"), LEVEL_TABLE)
def test_what_may_run_alone_runs_only_where_the_level_would_ask(
    level: Level | None, kind: ToolKind
) -> None:
    """Somebody who may say so let the change run where nobody is there to say yes."""
    let = LEVEL_TABLE["full" if level == "ask" else level, kind]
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

    assert text() == NOT_IN_WRITES_TO
    assert text("alone") == "", "a scoped change runs"
    others = {text("ask"), text(company=False), text(step=False)}
    assert NOT_IN_WRITES_TO not in others, "every other refusal keeps its words"


@pytest.mark.parametrize(
    ("reach_", "tool", "code"),
    [
        (None, READ, "not_shared"),
        (reach(paused=True), READ, "paused"),
        (reach(paused=True, tester=True), READ, "paused"),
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
    ("reach_", "approved", "code"),
    [
        (None, True, "not_shared"),
        (reach(paused=True), True, "paused"),
        (reach(), False, "skill_waiting"),
        (reach(), True, "ran"),
    ],
)
def test_a_read_of_a_skill_or_knowledge_meets_the_same_gate(
    reach_: Reach | None, approved: bool, code: str
) -> None:
    assert decide_read(reach_, skill_approved=approved).code == code


def _tool(name: str, description: str = "d", **hints: bool) -> dict[str, JsonValue]:
    tool: dict[str, JsonValue] = {
        "name": name, "description": description, "inputSchema": {"type": "object"},
    }  # fmt: skip
    return tool | ({"annotations": {**hints}} if hints else {})


def _row(tool: dict[str, JsonValue], level: Level | None) -> ConnectionToolRow:
    conn = connection()
    return ConnectionToolRow(
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        name=str(tool["name"]),
        digest=digest(tool),
        kind="read" if str(tool["name"]).startswith("get") else "change",
        level=level,
        snapshot=tool,
        reviewed_by=None,
        reviewed_at=None if level is None else NOW,
        noted_at=NOW,
    )


def test_a_person_is_offered_only_the_tools_with_a_level_as_they_are_now() -> None:
    listed = [
        _tool("get_a"),
        _tool("put_b"),
        _tool("get_waiting"),
        _tool("get_none"),
        _tool("get_unseen"),
        _tool("get_edited", "now says something else"),
        _tool("get_gone", "now says something else"),
        _tool("remove_c"),
    ]
    rows = [
        _row(_tool("get_a"), "full"),
        _row(_tool("put_b"), "ask"),
        _row(_tool("get_waiting"), None),
        _row(_tool("get_none"), "none"),
        _row(_tool("get_edited", "approved text"), "full"),
        _row(_tool("get_gone", "other text"), "none"),
        _row(_tool("get_gone", "now says something else"), "full"),
        _row(_tool("remove_c"), "full"),
    ]

    for app in (True, False):
        found = [t.name for t in offered(reach(), listed, rows, app=app)]
        assert found == ["get_a", "put_b", "remove_c"], "no access holds for every wording"


def test_the_tester_has_every_tool_but_one_an_admin_gave_no_access() -> None:
    listed = [_tool("get_a"), _tool("delete_b"), _tool("get_none")]
    rows = [_row(_tool("get_none"), "none")]

    found = offered(reach(tester=True), listed, rows, app=False)

    assert [(t.name, t.kind, t.level) for t in found] == [
        ("get_a", "change", "ask"),
        ("delete_b", "change", "ask"),
    ], "a name alone is no read"
    decided = [_row(listed[0], "full")]
    (get_a, _, _) = offered(reach(tester=True), listed, decided, app=False)
    assert (get_a.kind, get_a.level) == ("read", "full"), "an admin's level counts first"


@pytest.mark.parametrize(
    ("hints", "reads"),
    [
        ({"readOnlyHint": True}, True),
        ({"readOnlyHint": True, "destructiveHint": True}, False),
        ({"readOnlyHint": False}, False),
        ({}, False),
    ],
)
def test_a_server_s_own_mark_makes_a_read_for_the_tester_alone(
    hints: dict[str, bool], reads: bool
) -> None:
    tool = _tool("get_a", **hints)

    (tried,) = offered(reach(tester=True), [tool], [], app=False)

    assert (tried.reads, tried.level) == ((True, "full") if reads else (False, "ask"))
    assert offered(reach(), [tool], [], app=False) == [], "once shared an admin decides"


def test_a_paused_connection_offers_no_tool_and_no_skill() -> None:
    paused = reach(paused=True, tester=True, skills="free")
    skill = SkillEntry(uri="skill://a", name="a", frontmatter={}, files=())

    assert offered(paused, [_tool("get_a")], [], app=True) == []
    assert skills_visible(paused, [skill], []) == []


def test_only_a_coding_tool_is_told_to_ask_and_only_where_the_level_is_ask() -> None:
    listed = [_tool("get_a"), _tool("put_b"), _tool("get_c"), _tool("put_d")]
    rows = [_row(t, level) for t, level in zip(listed, ("full", "full", "ask", "ask"), strict=True)]

    def told(*, app: bool) -> list[str]:
        return [t.description for t in offered(reach(), listed, rows, app=app)]

    assert told(app=False) == ["d"] * 4, "an agent's person is asked by Daimon itself"
    assert told(app=True) == ["d", "d", f"{ASK_FIRST} d", f"{ASK_FIRST_CHANGE} d"]
    assert ASK_FIRST == "Ask the user before using this."
    assert ASK_FIRST_CHANGE.endswith("It may change things outside this app.")


@pytest.mark.parametrize("tester", [False, True])
@pytest.mark.parametrize("app", [False, True])
def test_the_lists_and_a_call_by_name_never_disagree(tester: bool, app: bool) -> None:
    """A hidden tool called by its guessed name is refused; a listed one runs."""
    r = reach(tester=tester)
    listed = [_tool("get_a"), _tool("put_b"), _tool("put_c"), _tool("get_new"), _tool("get_none")]
    rows = [
        _row(t, level)
        for t, level in zip(listed, ("full", "ask", "full", None, "none"), strict=True)
    ]

    def runs(name: str) -> bool:
        standing = tool_standing(r, listed, rows, name)
        return decide_call(r, standing, "make_change", app=app).verdict == "run"

    shown = {t.name for t in offered(r, listed, rows, app=app)}
    assert shown == {str(t["name"]) for t in listed if runs(str(t["name"]))}, "one rule"
    assert shown == {row.name for row in usable(r, rows)}, "also where the server is not asked"
    missing = tool_standing(r, listed, rows, "unlisted")
    assert decide_call(r, missing, "make_change", app=app).code == "no_such_tool"
