"""`ask_classes`: what the owner's rule asks a person about; `Declarations`: the tools the
runner takes; `decide`: what a call of a tool does from its declaration, beside main's safety
check."""

from dataclasses import replace

import pytest
from daimon.core.changes.decide import (
    CHANGES_ACCESS,
    LEAVES_COMPANY,
    OWNER_RULE,
    Declarations,
    Undeclared,
    ask_classes,
    decide,
)
from daimon.core.extend import (
    NOT_UNDOABLE,
    OpDecl,
    OpDestination,
    OpEffect,
    ToolDecl,
    UndoDecl,
)
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
    trusted_servers_for,
)

_CHANGES: tuple[OpEffect, ...] = ("write", "send", "publish", "configure")


def test_a_read_asks_nothing() -> None:
    assert ask_classes(OpDecl("read", "look")) == frozenset()


@pytest.mark.parametrize("effect", _CHANGES)
def test_a_change_that_stays_inside_and_opens_nothing_asks_nothing(effect: OpEffect) -> None:
    assert ask_classes(OpDecl(effect, "change", NOT_UNDOABLE, destination="target")) == frozenset()


@pytest.mark.parametrize("effect", _CHANGES)
@pytest.mark.parametrize("destination", ["recipients", "anyone"])
def test_a_change_that_leaves_the_company_asks(
    effect: OpEffect, destination: OpDestination
) -> None:
    op = OpDecl(effect, "change", NOT_UNDOABLE, destination=destination)
    assert ask_classes(op) == {LEAVES_COMPANY}


@pytest.mark.parametrize("effect", _CHANGES)
def test_a_change_that_opens_access_asks_whatever_its_effect(effect: OpEffect) -> None:
    op = OpDecl(effect, "change", NOT_UNDOABLE, destination="target", opens_access=True)
    assert ask_classes(op) == {CHANGES_ACCESS}


def test_both_classes_are_found_together_and_are_the_whole_rule() -> None:
    op = OpDecl("publish", "change", NOT_UNDOABLE, destination="anyone", opens_access=True)
    assert ask_classes(op) == OWNER_RULE


UNDO = UndoDecl("restore")


def tool(op: OpDecl) -> ToolDecl:
    return ToolDecl("edit_note", "Edit a note.", op)


EDIT = tool(OpDecl("write", "edit", UNDO, destination="target"))


def test_a_change_inside_the_workspace_acts_first_with_an_undo() -> None:
    got = decide(EDIT)
    assert (got.outcome, got.basis, got.whys, got.words) == ("act", "act_first_undo", set(), "")


def test_a_read_acts_and_a_change_with_no_undo_still_acts_and_says_so() -> None:
    assert decide(tool(OpDecl("read", "look"))).basis == "read"
    no_undo = decide(tool(OpDecl("write", "edit", NOT_UNDOABLE, destination="target")))
    assert (no_undo.outcome, no_undo.basis) == ("act", "act_no_undo")


@pytest.mark.parametrize(
    ("op", "why"),
    [
        (OpDecl("write", "edit", UNDO, destination="recipients"), LEAVES_COMPANY),
        (OpDecl("write", "edit", UNDO, destination="anyone"), LEAVES_COMPANY),
        (OpDecl("send", "post", NOT_UNDOABLE, destination="recipients"), LEAVES_COMPANY),
        (
            OpDecl("configure", "grant", UNDO, destination="target", opens_access=True),
            CHANGES_ACCESS,
        ),
    ],
    ids=["recipients", "anyone", "send", "opens-access"],
)
def test_what_would_ask_is_refused_until_asking_is_built(op: OpDecl, why: str) -> None:
    """There is no ask yet: a change the owner's rule would ask about is refused, in two lines:
    that nothing ran and it needs someone to approve it, then who can help."""
    got = decide(tool(op))
    assert (got.outcome, got.basis, got.whys) == ("refuse", "owner_rule", {why})
    happened, step = got.words.split("\n\n")
    assert happened.startswith("Nothing ran.") and "approve" in happened
    assert step == "Ask an admin or an owner."


def test_a_tool_is_declared_once_by_its_name() -> None:
    """Declaring the same tool again is harmless; another declaration under its name is
    refused, the first stays, and only the tool as declared is taken."""
    declared = Declarations()
    assert declared.declare(EDIT) is EDIT and declared.declare(EDIT) is EDIT
    other = replace(EDIT, op=replace(EDIT.op, destination="anyone"))
    with pytest.raises(Undeclared):
        declared.declare(other)
    assert dict(declared.by_name()) == {EDIT.name: EDIT}
    declared.require(EDIT)
    with pytest.raises(Undeclared):
        declared.require(other)


@pytest.mark.parametrize("effect", ["send", "publish"])
def test_leaving_the_company_is_read_from_the_destination_not_the_operation(
    effect: OpEffect,
) -> None:
    """A send or a publish whose words stay with whoever may read what is written leaves
    nothing outside the company, so it acts."""
    inside = tool(OpDecl(effect, "post", UNDO, destination="target"))
    assert decide(inside).outcome == "act"


def test_main_safety_check_and_this_decision_agree_for_a_tool_that_acts() -> None:
    """Main's check reads names and the operator's policy: a built-in tool it does not list as
    a confirmed write is allowed, and the decision here acts too. Main's allow does not widen
    this decision: a declaration it refuses stays refused where main allows the tool's name."""
    trusted = trusted_servers_for("https://mcp.example.com/mcp")
    call = ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=EDIT.name)
    verdict = decide_tool_call(
        ToolSafetyPolicy(enabled=True), call, attended=True, trusted_servers=trusted
    )
    assert verdict.outcome == "allow" and decide(EDIT).outcome == "act"
    opens = tool(OpDecl("configure", "grant", UNDO, destination="target", opens_access=True))
    assert decide(opens).outcome == "refuse"
