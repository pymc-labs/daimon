"""The one gate for a call to a connection, and the tools offered by that same rule.

The expected answers are written out by hand, row by row; `offered` is then checked to list
exactly the tools the gate lets run, so a listing and a call can never disagree.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from daimon.core.connections.decide import Rule, Via, decide_call, decide_read, decide_via
from daimon.core.connections.model import Held, Offered, Reach, tool_permission
from daimon.core.connections.review import (
    ASK_FIRST,
    digest,
    offered,
    skills_visible,
    tool_standing,
)
from daimon.core.mcp_skills.manifest import SkillEntry
from daimon.core.stores.connections import Changes, ConnectionToolRow, ToolKind, ToolState
from pydantic import JsonValue

from .support import NOW, connection, reach, share

READ = Offered("get", "reads", {}, "read")
CHANGE = Offered("set", "changes", {}, "change")


@pytest.mark.parametrize(
    ("reach_", "tool", "code"),
    [
        (None, READ, "not_shared"),
        (reach(paused=True), READ, "paused"),
        (reach(), None, "no_such_tool"),
        (reach(), Held("get", "waiting"), "tool_waiting"),
        (reach(), Held("get", "off"), "tool_off"),
        (reach(changes="reads"), READ, "ran"),
        (reach(changes="reads"), CHANGE, "reads_only"),
        (reach(changes="ask"), CHANGE, "ran"),
        (reach(changes="allowed"), CHANGE, "ran"),
        (reach(changes="allowed", tester=True), CHANGE, "ran"),
        (reach(changes="reads", tester=True), CHANGE, "reads_only"),
        (reach(paused=True, tester=True), READ, "paused"),
    ],
)
def test_a_call_runs_only_when_every_rule_lets_it(
    reach_: Reach | None, tool: Offered | Held | None, code: str
) -> None:
    decision = decide_call(reach_, tool)

    assert decision.code == code, decision
    assert (decision.verdict == "run") == (code == "ran"), "only a ran call runs"
    assert (decision.text == "") == (code == "ran"), "a refusal says why, a run says nothing"


GUESSED = replace(READ, known=False)
SHARED = {
    changes: replace(reach(changes=changes), shares=(share("everyone"),))
    for changes in ("ask", "allowed")
}
OWN = replace(
    SHARED["allowed"],
    connection=SHARED["allowed"].connection.model_copy(update={"sign_in": "person"}),
)


@pytest.mark.parametrize(
    ("reach_", "tool", "rule", "use_tool", "make_change"),
    [
        (reach(), READ, "allow", "ran", "needs_use_tool"),
        (reach(), READ, "ask", "needs_make_change", "ran"),
        (reach(), READ, "deny", "rule_denied", "rule_denied"),
        (reach(tester=True), GUESSED, "allow", "needs_make_change", "ran"),
        (reach(changes="ask"), CHANGE, "allow", "needs_make_change", "ran"),
        (reach(changes="allowed"), CHANGE, "allow", "needs_make_change", "ran"),
        (reach(changes="allowed"), CHANGE, "deny", "rule_denied", "rule_denied"),
        (SHARED["ask"], READ, "allow", "ran", "needs_use_tool"),
        (SHARED["ask"], CHANGE, "allow", "needs_make_change", "ran"),
        (SHARED["allowed"], CHANGE, "allow", "ran", "ran"),
        (SHARED["allowed"], CHANGE, "ask", "needs_make_change", "ran"),
        (SHARED["allowed"], CHANGE, "deny", "rule_denied", "rule_denied"),
        (OWN, CHANGE, "allow", "needs_make_change", "ran"),
    ],
)
def test_use_tool_runs_what_needs_no_approval_and_make_change_the_rest(
    reach_: Reach, tool: Offered, rule: Rule, use_tool: str, make_change: str
) -> None:
    def code(via: Via, *, attended: bool = True) -> str:
        return decide_via(reach_, tool, via, rule=rule, attended=attended).code

    assert (code("use_tool"), code("make_change")) == (use_tool, make_change)
    assert code("make_change", attended=False) != "ran", "nobody is there to approve it"
    alone = code("use_tool", attended=False)
    assert alone == ("nobody_here" if use_tool == "needs_make_change" else use_tool)
    assert code("direct") == ("rule_denied" if rule == "deny" else "ran"), "only by a person"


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


@pytest.mark.parametrize("changes", ["reads", "ask", "allowed"])
@pytest.mark.parametrize("kind", ["read", "change"])
def test_a_tool_s_permission_follows_its_kind_and_the_changes_setting(
    changes: Changes, kind: ToolKind
) -> None:
    expected = {
        ("reads", "read"): "auto",
        ("ask", "read"): "auto",
        ("allowed", "read"): "auto",
        ("reads", "change"): "disabled",
        ("ask", "change"): "ask",
        ("allowed", "change"): "auto",
    }
    assert tool_permission(changes, kind) == expected[(changes, kind)]


def _tool(name: str, description: str = "d") -> dict[str, JsonValue]:
    return {"name": name, "description": description, "inputSchema": {"type": "object"}}


def _row(tool: dict[str, JsonValue], state: ToolState, kind: ToolKind | None) -> ConnectionToolRow:
    conn = connection()
    return ConnectionToolRow(
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        name=str(tool["name"]),
        digest=digest(tool),
        suggested="read",
        kind=kind,
        state=state,
        snapshot={},
        reviewed_by=None,
        reviewed_at=NOW if state != "waiting" else None,
        noted_at=NOW,
    )


def test_a_person_is_offered_only_the_tools_approved_as_they_are_now() -> None:
    listed = [
        _tool("get_a"),
        _tool("put_b"),
        _tool("get_waiting"),
        _tool("get_off"),
        _tool("get_unseen"),
        _tool("get_edited", "now says something else"),
        _tool("remove_c"),
    ]
    rows = [
        _row(_tool("get_a"), "approved", "read"),
        _row(_tool("put_b"), "approved", "change"),
        _row(_tool("get_waiting"), "waiting", None),
        _row(_tool("get_off"), "off", "read"),
        _row(_tool("get_edited", "approved text"), "approved", "read"),
        _row(_tool("remove_c"), "approved", "read"),
    ]
    by_changes = {
        changes: [t.name for t in offered(reach(changes=changes), listed, rows)]
        for changes in ("reads", "ask", "allowed")
    }

    assert by_changes["reads"] == ["get_a", "remove_c"], "a change waits for `ask` or `allowed`"
    assert by_changes["ask"] == by_changes["allowed"] == ["get_a", "put_b", "remove_c"]


def _marked(name: str, **hints: bool) -> dict[str, JsonValue]:
    return {**_tool(name), "annotations": {**hints}}


def test_the_tester_is_offered_every_tool_but_one_an_admin_turned_off() -> None:
    listed = [_tool("get_a"), _tool("delete_b"), _tool("get_off")]
    rows = [_row(_tool("get_off"), "off", "read")]

    found = offered(reach(changes="allowed", tester=True), listed, rows)

    assert [(t.name, t.kind) for t in found] == [("get_a", "read"), ("delete_b", "change")]
    assert not any(t.reads for t in found), "a name alone is no read"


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
    tool = _marked("get_a", **hints)

    (tried,) = offered(reach(changes="allowed", tester=True), [tool], [])

    assert tried.reads is reads, f"the tester gets it as {tried}"
    assert offered(reach(changes="allowed"), [tool], []) == [], "once shared an admin decides"


def test_a_paused_connection_offers_no_tool_and_no_skill() -> None:
    paused = reach(paused=True, tester=True, skills="free")
    skill = SkillEntry(uri="skill://a", name="a", frontmatter={}, files=())

    assert offered(paused, [_tool("get_a")], []) == []
    assert skills_visible(paused, [skill], []) == []


def test_under_ask_a_change_tool_says_to_get_the_person_s_ok_first() -> None:
    listed = [_tool("get_a"), _tool("put_b")]
    rows = [_row(listed[0], "approved", "read"), _row(listed[1], "approved", "change")]

    found = {t.name: t.description for t in offered(reach(changes="ask"), listed, rows)}

    assert found["put_b"].startswith(ASK_FIRST), found
    assert found["get_a"] == "d", "a read is offered as the server wrote it"


@pytest.mark.parametrize("changes", ["reads", "ask", "allowed"])
@pytest.mark.parametrize("tester", [False, True])
def test_the_list_and_a_call_by_name_never_disagree(changes: Changes, tester: bool) -> None:
    """A hidden tool called by its guessed name is refused; a listed one runs."""
    r = reach(changes=changes, tester=tester)
    listed = [_tool("get_a"), _tool("put_b"), _tool("get_new"), _tool("get_off")]
    rows = [
        _row(listed[0], "approved", "read"),
        _row(listed[1], "approved", "change"),
        _row(listed[3], "off", "read"),
    ]

    shown = {t.name for t in offered(r, listed, rows)}
    ran = {
        str(tool["name"])
        for tool in listed
        if decide_call(r, tool_standing(r, listed, rows, str(tool["name"]))).verdict == "run"
    }

    assert shown == ran, "one rule decides both"
    assert decide_call(r, tool_standing(r, listed, rows, "unlisted")).code == "no_such_tool"
